//go:build scenario

package scenario

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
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
	var found struct {
		Messages []struct {
			ID string `json:"ID"`
		} `json:"messages"`
	}
	mailpitAPI(t, "/api/v1/search?query="+url.QueryEscape(`to:"`+address+`"`), &found)
	messages := make([]mailMessage, 0, len(found.Messages))
	for _, summary := range found.Messages {
		var message mailMessage
		mailpitAPI(t, "/api/v1/message/"+url.PathEscape(summary.ID), &message)
		messages = append(messages, message)
	}
	return messages
}

// waitMessagesTo waits until Mailpit holds at least count messages for address, and returns them.
func waitMessagesTo(t *testing.T, address string, count int) []mailMessage {
	t.Helper()
	return poll(t, observeFor, 500*time.Millisecond, func() ([]mailMessage, bool) {
		messages := messagesTo(t, address)
		return messages, len(messages) >= count
	}, func([]mailMessage) string {
		return fmt.Sprintf("Mailpit never held %d messages for %s", count, address)
	})
}

// mailpitAPI reads path of Mailpit's API into answer.
func mailpitAPI(t *testing.T, path string, answer any) {
	t.Helper()
	endpoint, err := env.mailpit.PortEndpoint(context.Background(), "8025/tcp", "http")
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	response, err := client.Get(endpoint + path)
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
