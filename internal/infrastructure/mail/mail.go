// Package mail is the only code of Notifications that talks to the mail server (spec, "Modules").
// It reaches one configured server over TLS, through STARTTLS or implicitly, and verifies the
// server's certificate against the public roots that the image carries and, where smtp.ca names
// one, the installation's own authority. Plain SMTP happens only when smtp.tls says none. It
// submits one message to one envelope recipient for each send attempt, and it alone classifies
// what the mail server answered, as one of the four outcomes of a send attempt.
package mail

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/textproto"
	"os"
	"strings"
	"time"

	gomail "github.com/wneessen/go-mail"

	"github.com/ancyloce/contelys-cloud-notifications/internal/application/sending"
	"github.com/ancyloce/contelys-cloud-notifications/internal/domain/notifications"
)

// TLSMode is how the connection to the mail server is encrypted: smtp.tls.
type TLSMode string

const (
	StartTLS TLSMode = "starttls"
	Implicit TLSMode = "implicit"
	// None is plain SMTP, which a signal and the installation's checks report as a warning.
	None TLSMode = "none"
)

// ParseTLSMode reads smtp.tls. It has no default, so plain SMTP is only ever chosen explicitly.
func ParseTLSMode(s string) (TLSMode, error) {
	switch mode := TLSMode(s); mode {
	case StartTLS, Implicit, None:
		return mode, nil
	}
	return "", errors.New("smtp.tls must be starttls, implicit or none")
}

// The SMTP phases that a send attempt records as the one it reached.
const (
	// phaseMessage is a message that could not be composed, which no mail server ever saw.
	phaseMessage = "message"
	phaseConnect = "connect"
	// phaseAuth is the AUTH after TLS, whose refusal is temporary whatever its reply (design,
	// section 05): the credential is the configuration's fault, and the message never reached the
	// server.
	phaseAuth    = "auth"
	phaseMail    = "mail"
	phaseRcpt    = "rcpt"
	phaseData    = "data"
	phaseContent = "content"
	// phaseEndOfData is the final reply after the content, which alone decides acceptance.
	phaseEndOfData = "end-of-data"
	// phaseReset is the RSET after an acceptance.
	phaseReset = "reset"
)

// Server is the configured mail server.
type Server struct {
	Host string
	Port int
	TLS  TLSMode
	// Roots verify the server's certificate.
	Roots *x509.CertPool
	// From is the envelope sender and the From address: smtp.from.
	From string
	// Account is the account with which a send attempt authenticates after TLS, by go-mail's
	// strongest mechanism that the server offers. Without one nothing authenticates. The settings
	// allow an account only with TLS.
	Account *Account
	// Connect bounds the TCP connection, Command its greeting, EHLO, STARTTLS and AUTH, and Content
	// the submission of a message, from MAIL to the final reply and the QUIT after it.
	Connect, Command, Content time.Duration
}

// Deadline is the longest that one send attempt talks to the mail server: the send deadline, the
// sum of the three timeouts.
func (s Server) Deadline() time.Duration {
	return s.Connect + s.Command + s.Content
}

// Roots are the public roots of the image, with the authority in caFile added when it names one.
func Roots(caFile string) (*x509.CertPool, error) {
	roots, err := x509.SystemCertPool()
	if err != nil {
		return nil, fmt.Errorf("mail: the public roots: %w", err)
	}
	if caFile == "" {
		return roots, nil
	}
	authority, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("mail: smtp.ca: %w", err)
	}
	if !roots.AppendCertsFromPEM(authority) {
		return nil, errors.New("mail: smtp.ca holds no certificate")
	}
	return roots, nil
}

// Reachable connects to the mail server, negotiates TLS as its mode says, verifying the server's
// certificate, and quits without sending anything. It never authenticates, so that the probe of
// every few seconds neither sends the credential nor locks the account out with a wrong one.
func (s Server) Reachable(ctx context.Context) error {
	client, err := s.client(s.Command)
	if err != nil {
		return err
	}
	dial, cancel := context.WithTimeout(ctx, s.Connect+s.Command)
	defer cancel()
	if err := client.DialWithContext(dial); err != nil {
		return fmt.Errorf("mail: %w", err)
	}
	return client.Close()
}

// MessageID returns a new Message-ID, as go-mail makes one: a random part at the host's name, in
// angle brackets.
func (s Server) MessageID() string {
	message := gomail.NewMsg()
	message.SetMessageID()
	return message.GetMessageID()
}

// Send makes one submission of e: a fresh message from From to e.To alone, with e.MessageID, over a
// connection of its own with TLS as the mode requires, and reports what the mail server answered.
// go-mail gives a client one timeout, which it applies to the whole handshake after the TCP
// connection and again from MAIL on, and it ignores the context once connected. So one client of
// Command connects, and one of Content submits over the same connection: a submission takes at most
// Deadline. Neither this function nor go-mail sends again.
func (s Server) Send(ctx context.Context, e sending.Email) notifications.Submission {
	message := gomail.NewMsg()
	message.SetGenHeader(gomail.HeaderMessageID, e.MessageID)
	submission := notifications.Submission{MessageID: e.MessageID}
	// A message that cannot be composed reaches no mail server, which therefore refused nothing for
	// good: only a reply makes a refusal permanent.
	if err := message.From(s.From); err != nil {
		return refused(submission, phaseMessage, 0)
	}
	if err := message.To(e.To); err != nil {
		return refused(submission, phaseMessage, 0)
	}
	message.Subject(e.Subject)
	message.SetDate()
	message.SetBodyString(gomail.TypeTextPlain, e.Text)
	message.AddAlternativeString(gomail.TypeTextHTML, e.HTML)

	credential, err := s.credential()
	if err != nil {
		// The password's file cannot be read: no AUTH was sent, and nothing was refused for good.
		return refusedTemporarily(submission, phaseAuth, 0)
	}
	connecting, err := s.client(s.Command, credential...)
	if err != nil {
		return refused(submission, phaseMessage, 0)
	}
	submitting, err := s.client(s.Content)
	if err != nil {
		return refused(submission, phaseMessage, 0)
	}
	dial, cancel := context.WithTimeout(ctx, s.Connect)
	defer cancel()
	connection, err := connecting.DialToSMTPClientWithContext(dial)
	if err != nil {
		if authenticationFailed(err) {
			return refusedTemporarily(submission, phaseAuth, replyCode(err))
		}
		// Nothing of the message was sent, so only a 5xx reply makes the refusal permanent.
		return refused(submission, phaseConnect, replyCode(err))
	}
	// The QUIT after the submission decides nothing, so its failure is not reported.
	defer func() { _ = submitting.CloseWithSMTPClient(connection) }()
	return classify(submission, message, submitting.SendWithSMTPClient(connection, message))
}

// classify is what the submission of message came to, from the error that go-mail returned. Its
// phase is the reason of go-mail's SendError, and its code the reply's. go-mail's error text names
// the recipient, so it is never kept.
func classify(submission notifications.Submission, message *gomail.Msg, err error) notifications.Submission {
	if err == nil {
		return accepted(submission, phaseEndOfData, message)
	}
	var sendErr *gomail.SendError
	if !errors.As(err, &sendErr) {
		// No phase is known, so the message may have been received: only a reply decides.
		return uncertain(submission, phaseEndOfData)
	}
	switch sendErr.Reason {
	case gomail.ErrSMTPReset:
		// The final 250 after the content came before the RSET failed.
		return accepted(submission, phaseReset, message)
	case gomail.ErrSMTPDataClose:
		if code := sendErr.ErrorCode(); code != 0 {
			return refused(submission, phaseEndOfData, code)
		}
		// The content was sent and no reply came: a timeout or a disconnect.
		return uncertain(submission, phaseEndOfData)
	case gomail.ErrWriteContent:
		// The content ended before its final dot, which the mail server needs to accept it.
		return refused(submission, phaseContent, sendErr.ErrorCode())
	case gomail.ErrSMTPMailFrom:
		return refused(submission, phaseMail, sendErr.ErrorCode())
	case gomail.ErrSMTPRcptTo:
		return refused(submission, phaseRcpt, sendErr.ErrorCode())
	case gomail.ErrSMTPData:
		return refused(submission, phaseData, sendErr.ErrorCode())
	case gomail.ErrConnCheck:
		return refused(submission, phaseConnect, sendErr.ErrorCode())
	default:
		// go-mail could not compose the message for the server, which refused nothing by a reply.
		return refused(submission, phaseMessage, sendErr.ErrorCode())
	}
}

// refused is a refusal before the mail server accepted the message: permanent for a 5xx reply,
// and temporary for a 4xx reply or none.
func refused(s notifications.Submission, phase string, code int) notifications.Submission {
	if code >= 500 {
		return refusedPermanently(s, phase, code)
	}
	return refusedTemporarily(s, phase, code)
}

func refusedTemporarily(s notifications.Submission, phase string, code int) notifications.Submission {
	s.Outcome, s.Phase, s.ReplyCode = notifications.OutcomeRefusedTemporarily, phase, code
	return s
}

func refusedPermanently(s notifications.Submission, phase string, code int) notifications.Submission {
	s.Outcome, s.Phase, s.ReplyCode = notifications.OutcomeRefusedPermanently, phase, code
	return s
}

func accepted(s notifications.Submission, phase string, message *gomail.Msg) notifications.Submission {
	s.Outcome, s.Phase, s.ReplyCode, s.ReplyText = notifications.OutcomeAccepted, phase, 250, message.ServerResponse()
	return s
}

func uncertain(s notifications.Submission, phase string) notifications.Submission {
	s.Outcome, s.Phase = notifications.OutcomeUncertain, phase
	return s
}

// replyCode is the code of the SMTP reply that err carries, or 0 when it carries none.
func replyCode(err error) int {
	var reply *textproto.Error
	if errors.As(err, &reply) {
		return reply.Code
	}
	return 0
}

// Account is an account at the mail server: its username, and the file of its SMTP password, which
// is read for each connection as the database's is (ADR 0020).
type Account struct {
	Username, PasswordFile string
}

// Password reads the account's SMTP password from its file.
func (a Account) Password() (string, error) {
	password, err := os.ReadFile(a.PasswordFile)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(password)), nil
}

// credential is the options with which a send attempt authenticates, with the password read from
// its file now, or none without an account.
func (s Server) credential() ([]gomail.Option, error) {
	if s.Account == nil {
		return nil, nil
	}
	password, err := s.Account.Password()
	if err != nil {
		return nil, err
	}
	return []gomail.Option{
		gomail.WithSMTPAuth(gomail.SMTPAuthAutoDiscover),
		gomail.WithUsername(s.Account.Username),
		gomail.WithPassword(password),
	}, nil
}

// authenticationFailed reports whether err is go-mail's failure to authenticate after TLS: a server
// that offers no AUTH or no mechanism that go-mail supports, or one that refused the credential.
// go-mail v0.8.2 marks a refused AUTH by no type or sentinel, only by the text that wraps the
// server's reply, so this reads that text. The scenario of a refused credential fails if an
// upgrade of go-mail changes it.
func authenticationFailed(err error) bool {
	text := err.Error()
	return strings.HasPrefix(text, "SMTP AUTH failed: ") || text == "server does not support SMTP AUTH" ||
		errors.Is(err, gomail.ErrNoSupportedAuthDiscovered)
}

// client is a go-mail client of the server, whose connection allows timeout for each exchange,
// with the options of a credential, if any. go-mail never sends again on its own.
func (s Server) client(timeout time.Duration, credential ...gomail.Option) (*gomail.Client, error) {
	options := []gomail.Option{
		gomail.WithPort(s.Port),
		gomail.WithTimeout(timeout),
		gomail.WithTLSConfig(&tls.Config{RootCAs: s.Roots, ServerName: s.Host, MinVersion: tls.VersionTLS12}),
	}
	options = append(options, credential...)
	switch s.TLS {
	case StartTLS:
		options = append(options, gomail.WithTLSPolicy(gomail.TLSMandatory))
	case Implicit:
		options = append(options, gomail.WithSSL())
	case None:
		options = append(options, gomail.WithTLSPolicy(gomail.NoTLS))
	default:
		return nil, errors.New("mail: no TLS mode")
	}
	client, err := gomail.NewClient(s.Host, options...)
	if err != nil {
		return nil, fmt.Errorf("mail: %w", err)
	}
	return client, nil
}
