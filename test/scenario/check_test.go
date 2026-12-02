//go:build scenario

package scenario

import (
	"net/http"
	"testing"

	"github.com/ancyloce/contelys-cloud-notifications/test/scenario/organizationaccess"
)

// pausedScenario is a running instance with send.paused set, which has accepted a new invitation,
// and returns its notification delivery.
func pausedScenario(t *testing.T, s settings) (*instance, *internalListener, invited, string) {
	t.Helper()
	n, edge, invitation := sendingScenario(t, s.set("send.paused", true))
	issued := invitation.issued()
	publish(t, issued)
	return n, edge, invitation, n.notificationDeliveryOf(t, issued)
}

// resume clears send.paused without a restart.
func resume(t *testing.T, n *instance, s settings) {
	t.Helper()
	rewriteConfig(t, n, s.set("send.paused", false))
}

// An invitation revoked after the event was accepted gives SUPPRESSED at the check, and no email.
func TestAnInvitationRevokedAfterAcceptanceIsSuppressed(t *testing.T) {
	s := defaults(t)
	n, edge, invitation, notificationDelivery := pausedScenario(t, s)
	revoked := valid(invitation.address)
	revoked.Valid = false
	edge.organizationAccess.Know(invitation.id, revoked)
	resume(t, n, s)

	n.waitLogged(t, "a notification delivery was settled", "notification_delivery", notificationDelivery, "state", "SUPPRESSED")
	n.notLogged(t, "a send attempt was recorded", "notification_delivery", notificationDelivery)
	if got := len(messagesTo(t, invitation.address)); got != 0 {
		t.Errorf("the revoked invitation received %d emails", got)
	}
}

// A lookup that cannot be answered at the check leaves the notification delivery READY, makes no
// claim, and runs its job again later: its first send attempt follows the recovery.
func TestAFailedCheckLeavesTheNotificationDeliveryReady(t *testing.T) {
	s := defaults(t)
	n, edge, invitation, notificationDelivery := pausedScenario(t, s)
	edge.organizationAccess.Fail(invitation.id, organizationaccess.Failure{Status: http.StatusServiceUnavailable, Code: "unavailable"})
	resume(t, n, s)

	n.waitLoggedTimes(t, 2, "a lookup could not be answered", "status", "503", "code", "unavailable")
	n.notLogged(t, "a send attempt was recorded", "notification_delivery", notificationDelivery)
	n.notLogged(t, "a notification delivery was settled", "notification_delivery", notificationDelivery)
	edge.organizationAccess.Recover(invitation.id)
	holdsAttempt(t, n.recorded(t, notificationDelivery, 1), "ACCEPTED", "end-of-data", 250, "ACCEPTED")
	if got := len(waitMessagesTo(t, invitation.address, 1)); got != 1 {
		t.Errorf("the invited person received %d emails, not one", got)
	}
}

// N12, and send.paused: while sending is paused, no run claims, and a notification delivery whose
// expiry passes ends EXPIRED. Clearing send.paused without a restart resumes sending.
func TestPausedSendingWaitsAndExpires(t *testing.T) {
	s := defaults(t)
	n, edge, expiring, expiringNotificationDelivery := pausedScenario(t, s)
	waiting := expiring.to()
	edge.organizationAccess.Know(waiting.id, valid(waiting.address))
	issued := waiting.issued()
	publish(t, issued)
	waitingNotificationDelivery := n.notificationDeliveryOf(t, issued)

	expireNow(t, s, expiringNotificationDelivery)
	n.waitLogged(t, "a notification delivery was settled", "notification_delivery", expiringNotificationDelivery, "state", "EXPIRED")
	if got := len(lookups(edge, expiring.id)) + len(lookups(edge, waiting.id)); got != 2 {
		t.Errorf("Organization Access received %d lookups while sending was paused, only the two of acceptance", got)
	}
	n.notLogged(t, "a send attempt was recorded")

	resume(t, n, s)
	holdsAttempt(t, n.recorded(t, waitingNotificationDelivery, 1), "ACCEPTED", "end-of-data", 250, "ACCEPTED")
	waitMessagesTo(t, waiting.address, 1)
	if got := len(messagesTo(t, expiring.address)); got != 0 {
		t.Errorf("the expired notification delivery sent %d emails", got)
	}
}

// N12: with email.enabled false, every notification delivery ends EXPIRED and none is reported
// ACCEPTED.
func TestEmailSwitchedOffExpiresEveryNotificationDelivery(t *testing.T) {
	n, _, invitation := sendingScenario(t, defaults(t).set("email.enabled", false))
	issued := invitation.issued()
	publish(t, issued)

	n.waitLogged(t, "a notification delivery was settled", "notification_delivery", n.notificationDeliveryOf(t, issued), "state", "EXPIRED")
	n.notLogged(t, "a send attempt was recorded")
	if got := len(messagesTo(t, invitation.address)); got != 0 {
		t.Errorf("the invited person received %d emails", got)
	}
}

// A change of send.attempts and send.backoff applies without a restart: the configuration started
// with five attempts and a first wait of a minute, and after the change the first refusal waits one
// second, and the second is the last.
func TestAttemptsAndBackoffApplyWithoutARestart(t *testing.T) {
	s := defaults(t)
	n, _, invitation, notificationDelivery := pausedScenario(t, s)
	refuseAtMail(t, 451)
	rewriteConfig(t, n, s.set("send.attempts", 2).set("send.backoff.first", "1s").set("send.backoff.longest", "1s").set("send.paused", false))

	first := n.recorded(t, notificationDelivery, 1)
	holdsAttempt(t, first, "REFUSED_TEMPORARILY", "mail", 451, "READY")
	if first["wait"] != "1s" {
		t.Errorf("the first refusal waits %v, not the live first wait of 1s", first["wait"])
	}
	holdsAttempt(t, n.recorded(t, notificationDelivery, 2), "REFUSED_TEMPORARILY", "mail", 451, "REFUSED")
	if got := len(messagesTo(t, invitation.address)); got != 0 {
		t.Errorf("refusals sent %d emails", got)
	}
}
