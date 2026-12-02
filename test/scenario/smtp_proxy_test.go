//go:build scenario

package scenario

import (
	"bufio"
	"crypto/tls"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

// smtpProxy stands between Notifications and Mailpit (Notifications ADR 0002, "Test seams"). It
// terminates STARTTLS with a certificate from the throwaway authority and speaks to Mailpit itself,
// so that it sees the final reply after the content, which it can withhold. It relays every other
// connection, so accepted messages, and Mailpit's chaos triggers, reach Notifications unchanged.
type smtpProxy struct {
	listener net.Listener
	target   string
	config   *tls.Config

	mu          sync.Mutex
	next        *smtpSession
	plain       *plainSession
	connections sync.WaitGroup
	closed      chan struct{}
}

// smtpSession is what the proxy does with one submission: withhold the final reply after the
// content, or fail the RSET after it.
type smtpSession struct {
	withhold  *withheld
	failReset bool
}

// withheld is a final reply that the proxy withholds once Mailpit has received the content. With
// close set, the proxy closes the connection at once. Otherwise it waits for release, and then
// relays Mailpit's reply, or sends the reply that release gives instead.
type withheld struct {
	close    bool
	received chan struct{}
	release  chan string
}

// plainSession is a mail server that offers no TLS and records each command it receives.
type plainSession struct {
	mu       sync.Mutex
	received []string
}

// withholdAndClose withholds the final reply after the content and closes the connection.
func withholdAndClose() *withheld {
	return &withheld{close: true, received: make(chan struct{})}
}

// withholdUntilReleased withholds the final reply after the content until the scenario releases it.
func withholdUntilReleased(t *testing.T) *withheld {
	h := &withheld{received: make(chan struct{}), release: make(chan string, 1)}
	t.Cleanup(func() { h.releaseWith("") })
	return h
}

// waitReceived waits until Mailpit has received the content whose final reply is withheld.
func (h *withheld) waitReceived(t *testing.T) {
	t.Helper()
	select {
	case <-h.received:
	case <-time.After(observeFor):
		t.Fatal("the mail server never received the content of a send attempt")
	}
}

// releaseWith sends reply as the final reply, or Mailpit's own when reply is empty. Only the first
// release counts.
func (h *withheld) releaseWith(reply string) {
	select {
	case h.release <- reply:
	default:
	}
}

func (s *plainSession) commands() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.received...)
}

func startSMTPProxy(target string, certificate tls.Certificate) (*smtpProxy, error) {
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		return nil, err
	}
	p := &smtpProxy{
		listener: listener,
		target:   target,
		config:   &tls.Config{Certificates: []tls.Certificate{certificate}},
		closed:   make(chan struct{}),
	}
	go p.accept()
	return p, nil
}

func (p *smtpProxy) port() int { return p.listener.Addr().(*net.TCPAddr).Port }

// serveNext makes the proxy serve the next submission as session says, and relay the ones after it.
// A submission is a connection that sends MAIL, which the instance's probe of the mail server never
// does, so the probe cannot take the session.
func (p *smtpProxy) serveNext(t *testing.T, session smtpSession) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.next = &session
	t.Cleanup(func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.next = nil
	})
}

// offerNoTLS makes the proxy a mail server that offers no TLS, for every connection until the
// scenario ends, and returns the record of the commands it receives.
func (p *smtpProxy) offerNoTLS(t *testing.T) *plainSession {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.plain = &plainSession{}
	t.Cleanup(func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.plain = nil
	})
	return p.plain
}

func (p *smtpProxy) session() smtpSession {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.next == nil {
		return smtpSession{}
	}
	s := *p.next
	p.next = nil
	return s
}

func (p *smtpProxy) plainSession() *plainSession {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.plain
}

func (p *smtpProxy) accept() {
	for {
		connection, err := p.listener.Accept()
		if err != nil {
			select {
			case <-p.closed:
				return
			default:
			}
			continue
		}
		p.connections.Add(1)
		go func() {
			defer p.connections.Done()
			p.serve(connection)
		}()
	}
}

func (p *smtpProxy) close() {
	close(p.closed)
	_ = p.listener.Close()
	p.connections.Wait()
}

func (p *smtpProxy) serve(client net.Conn) {
	defer client.Close()
	if plain := p.plainSession(); plain != nil {
		p.servePlain(client, plain)
		return
	}

	upstream, err := net.DialTimeout("tcp", p.target, 5*time.Second)
	if err != nil {
		return
	}
	defer upstream.Close()

	clientReader := bufio.NewReader(client)
	clientWriter := bufio.NewWriter(client)
	upstreamReader := bufio.NewReader(upstream)
	upstreamWriter := bufio.NewWriter(upstream)
	if !relayReply(upstreamReader, clientWriter) {
		return
	}

	var session smtpSession
	submitting := false
	for {
		line, err := clientReader.ReadString('\n')
		if err != nil {
			return
		}
		command := strings.ToUpper(strings.TrimSpace(line))
		if !submitting && strings.HasPrefix(command, "MAIL") {
			session, submitting = p.session(), true
		}
		if _, err = io.WriteString(upstreamWriter, line); err != nil || upstreamWriter.Flush() != nil {
			return
		}
		switch command {
		case "STARTTLS":
			if !relayReply(upstreamReader, clientWriter) {
				return
			}
			clientTLS := tls.Server(client, p.config.Clone())
			upstreamTLS := tls.Client(upstream, &tls.Config{ServerName: mailpitHost, RootCAs: env.ca.Pool(), MinVersion: tls.VersionTLS12})
			if clientTLS.Handshake() != nil || upstreamTLS.Handshake() != nil {
				return
			}
			client, upstream = clientTLS, upstreamTLS
			clientReader, clientWriter = bufio.NewReader(client), bufio.NewWriter(client)
			upstreamReader, upstreamWriter = bufio.NewReader(upstream), bufio.NewWriter(upstream)
		case "DATA":
			if !relayReply(upstreamReader, clientWriter) || relayContent(clientReader, upstreamWriter) != nil {
				return
			}
			if !p.finalReply(session, upstreamReader, clientWriter) {
				return
			}
			if session.failReset {
				failReset(clientReader, clientWriter)
				return
			}
		default:
			if !relayReply(upstreamReader, clientWriter) || command == "QUIT" {
				return
			}
		}
	}
}

// finalReply passes Mailpit's reply after the content to Notifications, unless the session
// withholds it. It reports whether the session goes on.
func (p *smtpProxy) finalReply(session smtpSession, upstream *bufio.Reader, client *bufio.Writer) bool {
	h := session.withhold
	if h == nil {
		return relayReply(upstream, client)
	}
	close(h.received)
	if h.close {
		return false
	}
	var reply string
	select {
	case reply = <-h.release:
	case <-p.closed:
		return false
	}
	if reply == "" {
		return relayReply(upstream, client)
	}
	// Mailpit's own reply is read and dropped, so that its next reply answers the next command.
	if !relayReply(upstream, bufio.NewWriter(io.Discard)) {
		return false
	}
	_, _ = io.WriteString(client, reply+"\r\n")
	return client.Flush() == nil
}

// servePlain is a mail server that offers no STARTTLS, records each command and accepts none.
func (p *smtpProxy) servePlain(client net.Conn, session *plainSession) {
	reader := bufio.NewReader(client)
	writer := bufio.NewWriter(client)
	_, _ = io.WriteString(writer, "220 scenario SMTP proxy\r\n")
	_ = writer.Flush()
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return
		}
		command := strings.ToUpper(strings.TrimSpace(line))
		session.mu.Lock()
		session.received = append(session.received, command)
		session.mu.Unlock()
		if strings.HasPrefix(command, "EHLO") {
			_, _ = io.WriteString(writer, "250-scenario SMTP proxy\r\n250 HELP\r\n")
		} else {
			_, _ = io.WriteString(writer, "221 closing\r\n")
		}
		if writer.Flush() != nil {
			return
		}
	}
}

// failReset answers go-mail's NOOP after the final 250, then refuses its RSET.
func failReset(reader *bufio.Reader, writer *bufio.Writer) {
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return
		}
		switch strings.ToUpper(strings.TrimSpace(line)) {
		case "NOOP":
			_, _ = io.WriteString(writer, "250 2.0.0 Ok\r\n")
			_ = writer.Flush()
		case "RSET":
			_, _ = io.WriteString(writer, "550 scenario reset refusal\r\n")
			_ = writer.Flush()
			return
		default:
			_, _ = io.WriteString(writer, "221 closing\r\n")
			_ = writer.Flush()
			return
		}
	}
}

func relayContent(reader *bufio.Reader, writer *bufio.Writer) error {
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return err
		}
		if _, err := io.WriteString(writer, line); err != nil {
			return err
		}
		if line == ".\r\n" || line == ".\n" {
			return writer.Flush()
		}
	}
}

func relayReply(reader *bufio.Reader, writer *bufio.Writer) bool {
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return false
		}
		if _, err := io.WriteString(writer, line); err != nil || writer.Flush() != nil {
			return false
		}
		if len(line) < 4 || line[3] == ' ' {
			return true
		}
	}
}
