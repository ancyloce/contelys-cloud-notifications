//go:build scenario

package scenario

import (
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"
)

// retentionWithin is how long a scenario waits for the periodic job of the retention periods, which
// runs every minute on one instance, to delete what it staged.
const retentionWithin = 3 * time.Minute

// day is a day, in which the retention periods are given.
const day = 24 * time.Hour

// deleted is what the runs of the periodic job of the retention periods deleted, by their log
// lines.
type deleted struct {
	addresses, variables, notifications int
}

// waitDeleted waits until the runs of the periodic job have deleted at least want, together.
func (n *instance) waitDeleted(t *testing.T, want deleted) {
	t.Helper()
	poll(t, retentionWithin, time.Second, func() (deleted, bool) {
		var got deleted
		for _, line := range n.logged(t, "the retention periods deleted what had expired") {
			got.addresses += count(t, line, "addresses")
			got.variables += count(t, line, "variables")
			got.notifications += count(t, line, "notifications")
		}
		return got, got.addresses >= want.addresses && got.variables >= want.variables && got.notifications >= want.notifications
	}, func(got deleted) string {
		return fmt.Sprintf("the retention periods deleted %+v, not %+v", got, want)
	})
}

// count is the count that the log line gives name. It fails the scenario unless the line gives one.
func count(t *testing.T, line logLine, name string) int {
	t.Helper()
	c, err := strconv.Atoi(fmt.Sprint(line[name]))
	if err != nil {
		t.Fatalf("the log line gives %s no count: %v\n%v", name, err, line)
	}
	return c
}

// personalDataShown fails the scenario unless notifications show prints held, or not held, for the
// address, the variables and the reply text of the notification.
func personalDataShown(t *testing.T, s settings, notification, held string) {
	t.Helper()
	output := shown(t, s, notification)
	for _, name := range []string{"address", "variables", "reply text"} {
		if got := values(output, name); !slices.Equal(got, []string{held}) {
			t.Errorf("the notification shows %s %v, not %s:\n%s", name, got, held, output)
		}
	}
}

// Once retention.personalData has passed since a notification delivery reached its final state, the
// address, the reply text of its send attempt, in which a mail server may repeat the address, and
// the frozen variables are deleted. The notification stays until retention.identities has passed
// since its acceptance, so that a replay of its InvitationIssued 15 days old, which the inbox has
// forgotten, is a repeat and sends nothing. retention.personalData applies without a restart: the
// instance started with 30 days, and deletes at 10.
func TestPersonalDataExpiresAndAReplayIsStillARepeat(t *testing.T) {
	s := defaults(t)
	n, edge := startInvitationInstance(t, s)
	invitation := newInvitation()
	issued, notification := sent(t, n, edge, invitation)
	personalDataShown(t, s, notification, "held")

	applyLive(t, n, s.set("retention.personalData", "240h"))
	acceptedAgo(t, s, notification, 15*day)
	forgottenByTheInbox(t, s, issued)
	settledAgo(t, s, notification, 15*day)
	n.waitDeleted(t, deleted{addresses: 1, variables: 1})
	personalDataShown(t, s, notification, "not held")
	if got := values(shown(t, s, notification), "state"); !slices.Equal(got, []string{"ACCEPTED"}) {
		t.Errorf("the notification delivery whose personal data was deleted shows the states %v, not ACCEPTED", got)
	}

	publish(t, issued)
	n.waitLogged(t, "an event was a repeat", "event_id", issued.id)
	sentAfter(t, n, edge, invitation.organization)
	if got := len(messagesTo(t, invitation.address)); got != 1 {
		t.Errorf("the replay sent the invited person %d emails, not one", got)
	}
}

// A reply that settles an uncertain send after retention.personalData deleted the notification
// delivery's address still records its reply text, in which a mail server may repeat the address.
// That reply text is deleted too, once retention.personalData has passed since the state that the
// reply settled, although the address is gone already. The run is paused and rescued as in
// TestALateReplySettlesAnUncertainSend, its content timeout long enough to outlast the rescue and a
// run of the periodic job.
func TestAReplyTextRecordedAfterItsAddressWasDeletedExpiresToo(t *testing.T) {
	s := defaults(t).set("smtp.timeouts.content", "8m").set("retention.personalData", "240h")
	n, _, invitation := sendingScenario(t, s)
	held, notificationDelivery := rescuedUncertain(t, n, s, invitation)
	notification := n.notificationWith(t, notificationDelivery)
	acceptedAgo(t, s, notification, 15*day)
	settledAgo(t, s, notification, 15*day)
	n.waitDeleted(t, deleted{addresses: 1})

	held.releaseWith("")
	n.waitLogged(t, "a send attempt was recorded", "notification_delivery", notificationDelivery, "attempt", "1", "outcome", "ACCEPTED")
	output := shown(t, s, notification)
	if address, replyText := values(output, "address"), values(output, "reply text"); !slices.Equal(address, []string{"not held"}) ||
		!slices.Equal(replyText, []string{"held"}) {
		t.Fatalf("after the late reply the notification shows the address %v and the reply text %v, not not held and held:\n%s",
			address, replyText, output)
	}

	settledAgo(t, s, notification, 15*day)
	poll(t, retentionWithin, 5*time.Second, func() (string, bool) {
		output := shown(t, s, notification)
		return output, slices.Equal(values(output, "reply text"), []string{"not held"})
	}, func(output string) string {
		return fmt.Sprintf("the reply text that the late reply recorded is still held:\n%s", output)
	})
}

// A notification is deleted, with its notification deliveries and send attempts, only once the
// retention of personal data has passed for each of its notification deliveries and the retention
// of identities since its acceptance. retention.identities applies without a restart: the instance
// started with 16 days, and keeps a notification accepted 17 days ago once it is 18.
func TestANotificationIsDeletedOnlyOnceBothRetentionsHavePassed(t *testing.T) {
	s := defaults(t).set("retention.personalData", "240h")
	n, edge := startInvitationInstance(t, s)
	_, gone := sent(t, n, edge, newInvitation())
	_, recent := sent(t, n, edge, newInvitation())
	_, young := sent(t, n, edge, newInvitation())

	applyLive(t, n, s.set("retention.identities", "432h"))
	for notification, ago := range map[string]time.Duration{gone: 19 * day, recent: 19 * day, young: 17 * day} {
		acceptedAgo(t, s, notification, ago)
	}
	settledAgo(t, s, gone, 19*day)
	settledAgo(t, s, young, 17*day)
	n.waitDeleted(t, deleted{addresses: 2, variables: 2, notifications: 1})

	if code, output := command(t, s, "show", gone); code != 1 {
		t.Errorf("show of the notification past both retentions exited %d, not 1:\n%s", code, output)
	}
	personalDataShown(t, s, recent, "held")
	personalDataShown(t, s, young, "not held")
}
