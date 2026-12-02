//go:build scenario

package scenario

import (
	"testing"
	"time"
)

// rescueWithin is how long N10 waits for River to rescue a job: the rescue time that the scenario's
// SMTP timeouts give, about two minutes, plus River's rescuer interval of 30 s and some margin.
const rescueWithin = 4 * time.Minute

// rescued waits until the instance has rescued the send job of the notification delivery that a
// stopped instance left, and recorded its first send attempt. The instance rescues it once it leads
// River's maintenance and its rescuer runs, every 30 s, after the job's rescue time.
func (n *instance) rescued(t *testing.T, notificationDelivery string) logLine {
	t.Helper()
	return poll(t, rescueWithin, time.Second, func() (logLine, bool) {
		lines := n.logged(t, "a send attempt was recorded", "notification_delivery", notificationDelivery, "attempt", "1")
		if len(lines) == 0 {
			return nil, false
		}
		return lines[0], true
	}, func(logLine) string { return "no instance rescued the send job of the stopped one" })
}

// N10: an instance stopped while the mail server holds the final reply of a send attempt leaves a
// rescued job. The job records the send attempt uncertain, with its Message-ID, and the
// notification delivery UNCERTAIN, and sends nothing. The rescue comes in real time, after the
// rescue time that the scenario's SMTP timeouts give.
func TestAStopDuringASendAttemptLeavesItUncertain(t *testing.T) {
	s := defaults(t).set("smtp.timeouts", map[string]any{"connect": "1s", "command": "1s", "content": "10s"})
	n, edge, invitation := sendingScenario(t, s)
	held := withholdUntilReleased(t)
	env.smtpProxy.serveNext(t, smtpSession{withhold: held})
	issued := invitation.issued()
	publish(t, issued)
	notificationDelivery := n.notificationDeliveryOf(t, issued)
	held.waitReceived(t)
	killInstance(t, n)
	n.notLogged(t, "a send attempt was recorded", "notification_delivery", notificationDelivery)

	next := startBehind(t, s, edge)
	line := next.rescued(t, notificationDelivery)
	holdsAttempt(t, line, "UNCERTAIN", "", 0, "UNCERTAIN")
	keepsMessageID(t, line, waitMessagesTo(t, invitation.address, 1)[0])
	sentAfter(t, next, edge, invitation.organization)
	if got := len(messagesTo(t, invitation.address)); got != 1 {
		t.Errorf("the invited person received %d emails, not one", got)
	}
}

// A READY notification delivery whose instance stops before its claim is sent once by another
// instance. The run is stopped while Organization Access holds the lookup of its check, and its
// rescue is staged by making the run older than the rescue time.
func TestAStopBeforeTheClaimLeavesTheNotificationDeliveryToAnotherInstance(t *testing.T) {
	s := defaults(t)
	n, edge, invitation, notificationDelivery := pausedScenario(t, s)
	edge.organizationAccess.Gather(invitation.id, 2)
	resume(t, n, s)
	waitLookups(t, edge, invitation.id, 2)
	killInstance(t, n)

	next := startBehind(t, s, edge)
	outliveRescueTime(t, s, notificationDelivery)
	holdsAttempt(t, next.rescued(t, notificationDelivery), "ACCEPTED", "end-of-data", 250, "ACCEPTED")
	n.notLogged(t, "a send attempt was recorded", "notification_delivery", notificationDelivery)
	sentAfter(t, next, edge, invitation.organization)
	if got := len(messagesTo(t, invitation.address)); got != 1 {
		t.Errorf("the invited person received %d emails, not one", got)
	}
}
