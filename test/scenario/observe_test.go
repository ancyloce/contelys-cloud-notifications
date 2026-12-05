//go:build scenario

package scenario

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
)

// observeFor is how long a scenario waits for an email or a log line that it expects.
const observeFor = time.Minute

// logLine is one line of the instance's log, which the shared service library writes as JSON.
type logLine map[string]any

// logged returns the lines of the instance's log with the message msg whose attributes hold each
// of the pairs in attributes, given as name, value, name, value.
func (n *instance) logged(t *testing.T, msg string, attributes ...string) []logLine {
	t.Helper()
	var found []logLine
	for _, raw := range strings.Split(logsOf(n.container), "\n") {
		start := strings.IndexByte(raw, '{')
		if start < 0 {
			continue
		}
		var line logLine
		if json.Unmarshal([]byte(raw[start:]), &line) != nil || line["msg"] != msg {
			continue
		}
		if holds(line, attributes) {
			found = append(found, line)
		}
	}
	return found
}

func holds(line logLine, attributes []string) bool {
	for i := 0; i+1 < len(attributes); i += 2 {
		value, ok := line[attributes[i]]
		if !ok || fmt.Sprint(value) != attributes[i+1] {
			return false
		}
	}
	return true
}

// waitLoggedTimes waits until the instance's log holds count lines that logged finds.
func (n *instance) waitLoggedTimes(t *testing.T, count int, msg string, attributes ...string) {
	t.Helper()
	poll(t, observeFor, 200*time.Millisecond, func() ([]logLine, bool) {
		lines := n.logged(t, msg, attributes...)
		return lines, len(lines) >= count
	}, func(last []logLine) string {
		return fmt.Sprintf("the log held %q with %v %d times, not %d", msg, attributes, len(last), count)
	})
}

// notLogged fails the scenario if the instance's log holds a line that logged finds.
func (n *instance) notLogged(t *testing.T, msg string, attributes ...string) {
	t.Helper()
	if lines := n.logged(t, msg, attributes...); len(lines) > 0 {
		t.Fatalf("the log holds %q with %v: %v", msg, attributes, lines)
	}
}

// acceptance waits until the instance accepted a notification whose log line holds the attribute
// with the value, and returns that attribute of the line that it wants.
func (n *instance) acceptance(t *testing.T, attribute, value, want string) string {
	t.Helper()
	return fmt.Sprint(n.waitLogged(t, "a notification was accepted", attribute, value)[want])
}

// notificationDeliveryOf waits until the instance accepted the event and returns its notification
// delivery.
func (n *instance) notificationDeliveryOf(t *testing.T, e event) string {
	t.Helper()
	return n.acceptance(t, "event_id", e.id, "notification_delivery")
}

// notificationOf waits until the instance accepted the event and returns its notification.
func (n *instance) notificationOf(t *testing.T, e event) string {
	t.Helper()
	return n.acceptance(t, "event_id", e.id, "notification")
}

// notificationWith waits until the instance accepted the notification that holds the notification
// delivery, and returns it.
func (n *instance) notificationWith(t *testing.T, notificationDelivery string) string {
	t.Helper()
	return n.acceptance(t, "notification_delivery", notificationDelivery, "notification")
}

// waitLogged waits until the instance's log holds a line that logged finds, and returns it.
func (n *instance) waitLogged(t *testing.T, msg string, attributes ...string) logLine {
	t.Helper()
	return poll(t, observeFor, 200*time.Millisecond, func() (logLine, bool) {
		if lines := n.logged(t, msg, attributes...); len(lines) > 0 {
			return lines[0], true
		}
		return nil, false
	}, func(logLine) string {
		return fmt.Sprintf("the log never held %q with %v", msg, attributes)
	})
}

// mailAddress is an address as Mailpit's API gives it.
type mailAddress struct {
	Name    string `json:"Name"`
	Address string `json:"Address"`
}

// mailMessage is one message that Mailpit received, as its API gives it. ReturnPath is the
// envelope sender, and To, Cc and Bcc together are the envelope recipients.
type mailMessage struct {
	ID         string        `json:"ID"`
	MessageID  string        `json:"MessageID"`
	From       mailAddress   `json:"From"`
	To         []mailAddress `json:"To"`
	Cc         []mailAddress `json:"Cc"`
	Bcc        []mailAddress `json:"Bcc"`
	ReturnPath string        `json:"ReturnPath"`
	Subject    string        `json:"Subject"`
	Text       string        `json:"Text"`
	HTML       string        `json:"HTML"`
}

// messagesTo returns the messages that Mailpit holds for address.
func messagesTo(t *testing.T, address string) []mailMessage {
	t.Helper()
	return messagesIn(t, env.mailpit, address)
}

// messagesIn returns the messages that the Mailpit of the container mailpit holds for address.
func messagesIn(t *testing.T, mailpit *testcontainers.DockerContainer, address string) []mailMessage {
	t.Helper()
	var found struct {
		Messages []struct {
			ID string `json:"ID"`
		} `json:"messages"`
	}
	mailpitRequestTo(t, mailpit, http.MethodGet, "/api/v1/search?query="+url.QueryEscape(`to:"`+address+`"`), nil, &found)
	messages := make([]mailMessage, 0, len(found.Messages))
	for _, summary := range found.Messages {
		var message mailMessage
		mailpitRequestTo(t, mailpit, http.MethodGet, "/api/v1/message/"+url.PathEscape(summary.ID), nil, &message)
		learnIdentifier("Message-ID", strings.Trim(message.MessageID, "<>"))
		messages = append(messages, message)
	}
	return messages
}

// waitMessagesTo waits until Mailpit holds at least count messages for address, and returns them.
func waitMessagesTo(t *testing.T, address string, count int) []mailMessage {
	t.Helper()
	return waitMessagesIn(t, env.mailpit, address, count)
}

// waitMessagesIn waits until the Mailpit of the container mailpit holds at least count messages for
// address, and returns them.
func waitMessagesIn(t *testing.T, mailpit *testcontainers.DockerContainer, address string, count int) []mailMessage {
	t.Helper()
	return poll(t, observeFor, 500*time.Millisecond, func() ([]mailMessage, bool) {
		messages := messagesIn(t, mailpit, address)
		return messages, len(messages) >= count
	}, func([]mailMessage) string {
		return fmt.Sprintf("Mailpit never held %d messages for %s", count, address)
	})
}

// mailpitAPI reads path of Mailpit's API into answer.
func mailpitAPI(t *testing.T, path string, answer any) {
	t.Helper()
	mailpitRequest(t, http.MethodGet, path, nil, answer)
}

// chaosTrigger is one of Mailpit's chaos triggers: the reply code it gives, and the percentage of
// commands that get it.
type chaosTrigger struct{ ErrorCode, Probability int }

// refuseAtMail makes Mailpit refuse every MAIL command with code, by its chaos trigger for the
// sender, until acceptAtMail or the end of the scenario.
func refuseAtMail(t *testing.T, code int) {
	t.Helper()
	setSenderChaos(t, chaosTrigger{ErrorCode: code, Probability: 100})
	t.Cleanup(func() { acceptAtMail(t) })
}

// acceptAtMail makes Mailpit accept MAIL commands again.
func acceptAtMail(t *testing.T) {
	t.Helper()
	setSenderChaos(t, chaosTrigger{ErrorCode: 451})
}

func setSenderChaos(t *testing.T, sender chaosTrigger) {
	t.Helper()
	mailpitRequest(t, http.MethodPut, "/api/v1/chaos", map[string]chaosTrigger{
		"Sender": sender, "Recipient": {ErrorCode: 451}, "Authentication": {ErrorCode: 535},
	}, &map[string]any{})
}

// mailpitRequest sends body, if any, to path of Mailpit's API and reads the answer into answer.
func mailpitRequest(t *testing.T, method, path string, body, answer any) {
	t.Helper()
	mailpitRequestTo(t, env.mailpit, method, path, body, answer)
}

// mailpitRequestTo sends body, if any, to path of the API of the Mailpit of the container mailpit,
// and reads the answer into answer.
func mailpitRequestTo(t *testing.T, mailpit *testcontainers.DockerContainer, method, path string, body, answer any) {
	t.Helper()
	endpoint, err := mailpit.PortEndpoint(context.Background(), "8025/tcp", "http")
	if err != nil {
		t.Fatal(err)
	}
	var content io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		content = bytes.NewReader(encoded)
	}
	request, err := http.NewRequest(method, endpoint+path, content)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: 10 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("Mailpit %s: %v", path, err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("Mailpit %s answered %d", path, response.StatusCode)
	}
	if err := json.NewDecoder(response.Body).Decode(answer); err != nil {
		t.Fatalf("Mailpit %s: %v", path, err)
	}
}
