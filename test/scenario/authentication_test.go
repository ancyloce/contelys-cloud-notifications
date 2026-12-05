//go:build scenario

package scenario

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// The account with which an instance authenticates to the mail server (ticket T22), and the file
// of its SMTP password, which every instance receives whether its settings name it or not.
const (
	smtpUsername     = "notifications"
	smtpPassword     = "scenario-smtp-password"
	smtpPasswordFile = secretsDir + "/smtp-password"
	// wrongPassword is a password that the mail server refuses.
	wrongPassword = "scenario-wrong-smtp-password"
)

// lastAccountServer is the number of the last Mailpit that requires a credential, each a host of
// its own.
var lastAccountServer atomic.Int64

// accountServer is a Mailpit of the scenario's own that requires a credential, from a file of
// accounts that holds smtpUsername with smtpPassword, and TLS as mode says: STARTTLS before AUTH,
// or TLS from the connection's start. The run's Mailpit requires no credential, so that the other
// scenarios need none.
type accountServer struct {
	container  *testcontainers.DockerContainer
	host, mode string
}

// startAccountServer starts an accountServer with TLS as mode says, starttls or implicit.
func startAccountServer(t *testing.T, mode string) *accountServer {
	t.Helper()
	host := fmt.Sprintf("mailpit-account-%d", lastAccountServer.Add(1))
	certificate, err := env.ca.Issue(host)
	if err != nil {
		t.Fatal(err)
	}
	tlsMode := map[string]string{"starttls": "MP_SMTP_REQUIRE_STARTTLS", "implicit": "MP_SMTP_REQUIRE_TLS"}[mode]
	c, err := testcontainers.Run(context.Background(), mailpitImage,
		network.WithNetwork([]string{host}, env.network),
		testcontainers.WithExposedPorts("1025/tcp", "8025/tcp"),
		testcontainers.WithFiles(
			testcontainers.ContainerFile{Reader: bytes.NewReader(certificate.PEM), ContainerFilePath: "/certificates/mailpit.crt", FileMode: 0o644},
			testcontainers.ContainerFile{Reader: bytes.NewReader(certificate.KeyPEM), ContainerFilePath: "/certificates/mailpit.key", FileMode: 0o644},
			testcontainers.ContainerFile{Reader: strings.NewReader(smtpUsername + ":" + smtpPassword + "\n"), ContainerFilePath: "/accounts/smtp", FileMode: 0o644},
		),
		testcontainers.WithEnv(map[string]string{
			"MP_SMTP_TLS_CERT":  "/certificates/mailpit.crt",
			"MP_SMTP_TLS_KEY":   "/certificates/mailpit.key",
			tlsMode:             "true",
			"MP_SMTP_AUTH_FILE": "/accounts/smtp",
		}),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/livez").WithPort("8025/tcp")),
	)
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatalf("start a Mailpit that requires a credential: %v", err)
	}
	return &accountServer{container: c, host: host, mode: mode}
}

// credential is s with the account server as the mail server, and its account as the credential.
func (m *accountServer) credential(s settings) settings {
	return withCredential(s.set("smtp.host", m.host).set("smtp.port", 1025).set("smtp.tls", m.mode))
}

// withCredential is s with the account and the file of its SMTP password.
func withCredential(s settings) settings {
	return s.set("smtp.username", smtpUsername).set("smtp.password_file", smtpPasswordFile)
}

// Notifications authenticates to a mail server that requires a credential, after STARTTLS or with
// TLS from the start, by go-mail's strongest mechanism that the mail server offers, and the mail
// server receives one email (ticket T22).
func TestNotificationsAuthenticatesToTheMailServer(t *testing.T) {
	for _, mode := range []string{"starttls", "implicit"} {
		t.Run(mode, func(t *testing.T) {
			server := startAccountServer(t, mode)
			_, _, invitation := sendingScenario(t, server.credential(defaults(t)))

			publish(t, invitation.issued())

			waitMessagesIn(t, server.container, invitation.address, 1)
		})
	}
}

// A mail server that refuses the credential, with 535 to AUTH, gives a send attempt refused
// temporarily at the SMTP phase auth, not permanently: the fault is the configuration's, and the
// mail server never received the message (ticket T22, design, section 05). The notification
// delivery waits with backoff, and once the password's file holds the right password, which the
// instance reads for each connection, the next attempt is accepted.
func TestARefusedCredentialHoldsTheEmailBackUntilItIsCorrected(t *testing.T) {
	server := startAccountServer(t, "starttls")
	s := server.credential(defaults(t)).set("send.attempts", 30).set("send.backoff", map[string]any{"first": "1s", "longest": "2s"})
	n, _, invitation := sendingScenario(t, s)
	n.write(t, smtpPasswordFile, []byte(wrongPassword+"\n"))
	issued := invitation.issued()

	publish(t, issued)
	notificationDelivery := n.notificationDeliveryOf(t, issued)
	holdsAttempt(t, n.recorded(t, notificationDelivery, 1), "REFUSED_TEMPORARILY", "auth", 535, "READY")
	if got := len(messagesIn(t, server.container, invitation.address)); got != 0 {
		t.Fatalf("the mail server received %d emails from a refused credential", got)
	}
	n.write(t, smtpPasswordFile, []byte(smtpPassword+"\n"))

	waitMessagesIn(t, server.container, invitation.address, 1)
	accepted := n.waitLogged(t, "a send attempt was recorded", "notification_delivery", notificationDelivery, "outcome", "ACCEPTED")
	holdsAttempt(t, accepted, "ACCEPTED", "end-of-data", 250, "ACCEPTED")
	// Each attempt before the corrected password was refused at auth, and none ended the notification
	// delivery.
	for _, attempt := range n.logged(t, "a send attempt was recorded", "notification_delivery", notificationDelivery) {
		if attempt["outcome"] != "ACCEPTED" {
			holdsAttempt(t, attempt, "REFUSED_TEMPORARILY", "auth", 535, "READY")
		}
	}
}

// smtp.username and smtp.password_file are set both or neither, and never with smtp.tls: none
// (ticket T22). Such a configuration is refused at start, and as a live change, which leaves the
// configuration in force. The log names the keys without the password.
func TestAHalfCredentialOrOneWithoutTLSIsRefused(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(settings) settings
	}{
		{"a username without a password file", func(s settings) settings { return s.set("smtp.username", smtpUsername) }},
		{"a password file without a username", func(s settings) settings { return s.set("smtp.password_file", smtpPasswordFile) }},
		{"a credential with smtp.tls none", func(s settings) settings { return withCredential(s).set("smtp.tls", "none") }},
	} {
		t.Run(c.name+" at start", func(t *testing.T) {
			t.Parallel()
			code, log := refused(t, c.change(defaults(t)))
			if code == 0 {
				t.Fatalf("exit code 0, want a refusal")
			}
			if !strings.Contains(log, "smtp.username") {
				t.Errorf("the log does not name smtp.username:\n%s", log)
			}
			if strings.Contains(log, smtpPassword) {
				t.Errorf("the log carries the SMTP password:\n%s", log)
			}
		})
		t.Run(c.name+" as a live change", func(t *testing.T) {
			t.Parallel()
			s := defaults(t)
			n := start(t, s)
			n.ready(t)

			s["revision"] = "fedcba9876543210fedcba9876543210fedcba98"
			n.write(t, configDir+"/config.yaml", c.change(s).yaml(t))

			n.waitForLog(t, "a changed configuration was refused", "smtp.username")
			if got := n.revision(t); got != revision {
				t.Errorf("the revision in force is %s, want %s", got, revision)
			}
		})
	}
}

// A password file that cannot be read at start ends the start, with a log that names
// smtp.password_file, rather than an instance that refuses every send attempt at auth with no
// reason (ticket T22). The instance reads the file again for each connection.
func TestAPasswordFileThatCannotBeReadEndsTheStart(t *testing.T) {
	code, log := refused(t, withCredential(defaults(t)).set("smtp.password_file", secretsDir+"/no-smtp-password"))
	if code == 0 {
		t.Fatalf("exit code 0, want a refusal")
	}
	if !strings.Contains(log, "smtp.password_file") {
		t.Errorf("the log does not name smtp.password_file:\n%s", log)
	}
}

// plainCredential is what a mail server would receive of the credential by AUTH PLAIN, as the
// proxy records a command: in base64, upper-cased.
func plainCredential() string {
	return strings.ToUpper(base64.StdEncoding.EncodeToString([]byte("\x00" + smtpUsername + "\x00" + smtpPassword)))
}
