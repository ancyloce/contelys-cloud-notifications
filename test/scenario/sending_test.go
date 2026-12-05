//go:build scenario

package scenario

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// sendingScenario is a running instance with the settings whose fake Organization Access knows a
// new invitation.
func sendingScenario(t *testing.T, s settings) (*instance, *internalListener, invited) {
	t.Helper()
	n, edge := startInvitationInstance(t, s)
	invitation := newInvitation()
	edge.organizationAccess.Know(invitation.id, valid(invitation.address))
	return n, edge, invitation
}

// recorded waits until the instance has recorded the attempt-th send attempt of the notification
// delivery, and returns its log line.
func (n *instance) recorded(t *testing.T, notificationDelivery string, attempt int) logLine {
	t.Helper()
	return n.waitLogged(t, "a send attempt was recorded", "notification_delivery", notificationDelivery, "attempt", fmt.Sprint(attempt))
}

// holdsAttempt fails the scenario unless line records the outcome, phase, reply code and state.
func holdsAttempt(t *testing.T, line logLine, outcome, phase string, code int, state string) {
	t.Helper()
	want := []string{"outcome", outcome, "smtp_phase", phase, "reply_code", fmt.Sprint(code), "state", state}
	if !holds(line, want) {
		t.Errorf("the send attempt recorded %v, not %v", line, want)
	}
}

// keepsMessageID fails the scenario unless the send attempt that line records kept the Message-ID
// of the message that the mail server received.
func keepsMessageID(t *testing.T, line logLine, message mailMessage) {
	t.Helper()
	if got, want := strings.Trim(fmt.Sprint(line["message_id"]), "<>"), strings.Trim(message.MessageID, "<>"); got != want {
		t.Errorf("the send attempt kept the Message-ID %q, and the mail server received %q", got, want)
	}
}

// sent publishes an InvitationIssued for the invited person, whose invitation Organization Access
// answers as pending, waits until its email is recorded, and returns the event and its
// notification.
func sent(t *testing.T, n *instance, edge *internalListener, i invited) (event, string) {
	t.Helper()
	edge.organizationAccess.Know(i.id, valid(i.address))
	issued := i.issued()
	publish(t, issued)
	n.recorded(t, n.notificationDeliveryOf(t, issued), 1)
	return issued, n.notificationOf(t, issued)
}

// rescuedUncertain publishes an InvitationIssued for the invited person, pauses its first send
// attempt by withholding the final reply after the content, and stages the run's rescue: the run
// older than the rescue time and its attempt older than the send deadline. Once the rescued job has
// recorded the attempt uncertain, it returns the reply that the paused run still waits for, and the
// notification delivery.
func rescuedUncertain(t *testing.T, n *instance, s settings, i invited) (*withheld, string) {
	t.Helper()
	held := withholdUntilReleased(t)
	env.smtpProxy.serveNext(t, smtpSession{withhold: held})
	issued := i.issued()
	publish(t, issued)
	notificationDelivery := n.notificationDeliveryOf(t, issued)
	held.waitReceived(t)
	outliveSendDeadline(t, s, notificationDelivery)
	outliveRescueTime(t, s, notificationDelivery)
	holdsAttempt(t, n.recorded(t, notificationDelivery, 1), "UNCERTAIN", "", 0, "UNCERTAIN")
	return held, notificationDelivery
}

// sentAfter sends an email to another invitation of the organization and waits until the instance
// recorded it, so that every send job that the instance had due before has run.
func sentAfter(t *testing.T, n *instance, edge *internalListener, organization string) {
	t.Helper()
	later := newInvitation()
	later.organization = organization
	edge.organizationAccess.Know(later.id, valid(later.address))
	issued := later.issued()
	publish(t, issued)
	n.recorded(t, n.notificationDeliveryOf(t, issued), 1)
}

// N06: a temporary refusal and then an acceptance give two send attempts, one email and ACCEPTED.
func TestATemporaryRefusalIsTriedAgain(t *testing.T) {
	s := defaults(t).set("send.attempts", 3).set("send.backoff.first", "3s").set("send.backoff.longest", "3s")
	n, _, invitation := sendingScenario(t, s)
	refuseAtMail(t, 451)
	issued := invitation.issued()
	publish(t, issued)
	notificationDelivery := n.notificationDeliveryOf(t, issued)

	holdsAttempt(t, n.recorded(t, notificationDelivery, 1), "REFUSED_TEMPORARILY", "mail", 451, "READY")
	acceptAtMail(t)
	holdsAttempt(t, n.recorded(t, notificationDelivery, 2), "ACCEPTED", "end-of-data", 250, "ACCEPTED")
	if got := len(waitMessagesTo(t, invitation.address, 1)); got != 1 {
		t.Errorf("the invited person received %d emails, not one", got)
	}
}

// N07: a permanent refusal gives REFUSED and no further send attempt.
func TestAPermanentRefusalIsFinal(t *testing.T) {
	n, edge, invitation := sendingScenario(t, defaults(t).set("send.attempts", 3).set("send.backoff.first", "100ms"))
	refuseAtMail(t, 550)
	issued := invitation.issued()
	publish(t, issued)
	notificationDelivery := n.notificationDeliveryOf(t, issued)

	holdsAttempt(t, n.recorded(t, notificationDelivery, 1), "REFUSED_PERMANENTLY", "mail", 550, "REFUSED")
	acceptAtMail(t)
	sentAfter(t, n, edge, invitation.organization)
	n.notLogged(t, "a send attempt was recorded", "notification_delivery", notificationDelivery, "attempt", "2")
	if got := len(messagesTo(t, invitation.address)); got != 0 {
		t.Errorf("a permanent refusal sent %d emails", got)
	}
}

// N08: a withheld final 250 gives one message at Mailpit and UNCERTAIN, with the SMTP phase reached
// and the Message-ID, at the time of its log line. A repeated run of the job and a restart send
// nothing again.
func TestAWithheldFinalReplyIsUncertainForGood(t *testing.T) {
	s := defaults(t)
	n, edge, invitation := sendingScenario(t, s)
	env.smtpProxy.serveNext(t, smtpSession{withhold: withholdAndClose()})
	issued := invitation.issued()
	publish(t, issued)
	notificationDelivery := n.notificationDeliveryOf(t, issued)

	line := n.recorded(t, notificationDelivery, 1)
	holdsAttempt(t, line, "UNCERTAIN", "end-of-data", 0, "UNCERTAIN")
	keepsMessageID(t, line, waitMessagesTo(t, invitation.address, 1)[0])

	stopInstance(t, n)
	runAgain(t, s, notificationDelivery)
	next := startBehind(t, s, edge)
	sentAfter(t, next, edge, invitation.organization)
	next.notLogged(t, "a send attempt was recorded", "notification_delivery", notificationDelivery)
	if got := len(messagesTo(t, invitation.address)); got != 1 {
		t.Errorf("the invited person received %d emails, not one", got)
	}
}

// N09: a failed RSET after the final 250 gives ACCEPTED and no second email.
func TestAFailedResetAfterTheFinalReplyIsAccepted(t *testing.T) {
	n, edge, invitation := sendingScenario(t, defaults(t))
	env.smtpProxy.serveNext(t, smtpSession{failReset: true})
	issued := invitation.issued()
	publish(t, issued)

	holdsAttempt(t, n.recorded(t, n.notificationDeliveryOf(t, issued), 1), "ACCEPTED", "reset", 250, "ACCEPTED")
	sentAfter(t, n, edge, invitation.organization)
	if got := len(messagesTo(t, invitation.address)); got != 1 {
		t.Errorf("the invited person received %d emails, not one", got)
	}
}

// Temporary refusals that use up send.attempts give REFUSED, with waits that double from the first
// wait of send.backoff to its longest.
func TestRefusalsThatUseUpTheAttemptsGiveRefused(t *testing.T) {
	s := defaults(t).set("send.attempts", 4).set("send.backoff.first", "1s").set("send.backoff.longest", "2s")
	n, _, invitation := sendingScenario(t, s)
	refuseAtMail(t, 451)
	issued := invitation.issued()
	publish(t, issued)
	notificationDelivery := n.notificationDeliveryOf(t, issued)

	var waits []string
	for attempt := 1; attempt <= 4; attempt++ {
		line := n.recorded(t, notificationDelivery, attempt)
		state := "READY"
		if attempt == 4 {
			state = "REFUSED"
		}
		holdsAttempt(t, line, "REFUSED_TEMPORARILY", "mail", 451, state)
		waits = append(waits, fmt.Sprint(line["wait"]))
	}
	if want := []string{"1s", "2s", "2s", "0s"}; !slices.Equal(waits, want) {
		t.Errorf("the send attempts waited %v, not %v", waits, want)
	}
	if got := len(messagesTo(t, invitation.address)); got != 0 {
		t.Errorf("refusals sent %d emails", got)
	}
}

// A reply that reaches a paused run after a rescued job recorded its send attempt uncertain settles
// it as ACCEPTED or REFUSED, never READY. The run is paused by withholding the final reply, and its
// rescue staged by making the run older than the rescue time and its attempt older than the send
// deadline.
func TestALateReplySettlesAnUncertainSend(t *testing.T) {
	cases := []struct {
		name, reply, outcome, state string
		code                        int
	}{
		{"acceptance", "", "ACCEPTED", "ACCEPTED", 250},
		{"temporary refusal", "451 4.3.0 scenario refusal after the content", "REFUSED_TEMPORARILY", "REFUSED", 451},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := defaults(t).set("send.attempts", 3).set("smtp.timeouts.content", "3m")
			n, _, invitation := sendingScenario(t, s)
			held, notificationDelivery := rescuedUncertain(t, n, s, invitation)
			held.releaseWith(c.reply)
			late := n.waitLogged(t, "a send attempt was recorded", "notification_delivery", notificationDelivery, "attempt", "1", "outcome", c.outcome)
			holdsAttempt(t, late, c.outcome, "end-of-data", c.code, c.state)
			if late["wait"] != "0s" {
				t.Errorf("the late reply left the notification delivery waiting %v for another send attempt", late["wait"])
			}
			n.notLogged(t, "a send attempt was recorded", "notification_delivery", notificationDelivery, "attempt", "2")
			if got := len(messagesTo(t, invitation.address)); got != 1 {
				t.Errorf("the invited person received %d emails, not one", got)
			}
		})
	}
}

// An outcome that cannot be written is written again for the same send attempt, without a second
// submission.
func TestAnOutcomeThatCannotBeWrittenIsWrittenAgain(t *testing.T) {
	s := defaults(t)
	n, _, invitation := sendingScenario(t, s)
	accept := refuseOutcomes(t, s)
	issued := invitation.issued()
	publish(t, issued)
	notificationDelivery := n.notificationDeliveryOf(t, issued)

	n.waitLoggedTimes(t, 2, "the outcome of a send attempt waits to be written", "notification_delivery", notificationDelivery, "attempt", "1")
	accept()
	holdsAttempt(t, n.recorded(t, notificationDelivery, 1), "ACCEPTED", "end-of-data", 250, "ACCEPTED")
	if got := len(waitMessagesTo(t, invitation.address, 1)); got != 1 {
		t.Errorf("the invited person received %d emails, not one", got)
	}
}

// While smtp.tls requires TLS, a mail server that offers none receives no content and no
// credential, and the send attempt is refused temporarily. The instance has a credential (ticket
// T22), and the mail server receives no AUTH and nothing of the credential.
func TestAMailServerWithoutTLSReceivesNothing(t *testing.T) {
	n, _, invitation := sendingScenario(t, withCredential(defaults(t)))
	plain := env.smtpProxy.offerNoTLS(t)
	issued := invitation.issued()
	publish(t, issued)

	holdsAttempt(t, n.recorded(t, n.notificationDeliveryOf(t, issued), 1), "REFUSED_TEMPORARILY", "connect", 0, "READY")
	commands := plain.commands()
	if !slices.ContainsFunc(commands, func(c string) bool { return strings.HasPrefix(c, "EHLO") }) {
		t.Fatalf("the mail server without TLS received %v, and no EHLO", commands)
	}
	for _, command := range commands {
		for _, refused := range []string{"AUTH", "MAIL", "RCPT", "DATA"} {
			if strings.HasPrefix(command, refused) {
				t.Errorf("a mail server without TLS received %s", command)
			}
		}
		if strings.Contains(command, strings.ToUpper(smtpPassword)) || strings.Contains(command, plainCredential()) {
			t.Errorf("a mail server without TLS received the credential: %s", command)
		}
	}
	if got := len(messagesTo(t, invitation.address)); got != 0 {
		t.Errorf("the invited person received %d emails", got)
	}
}
