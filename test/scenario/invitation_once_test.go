//go:build scenario

package scenario

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	organization "github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/events/gen"
)

// consumed waits until the instance has consumed every event of the organization published so
// far: a later event of the organization, which follows them on their partition, has been skipped.
// It then leaves a send job that a repeated notification would have queued time to send.
func consumed(t *testing.T, n *instance, organizationID string) {
	t.Helper()
	later := familyEvent(organizationID, &organization.OrganizationCreated{OrganizationId: organizationID})
	later.id = uuid.NewString()
	publish(t, later)
	n.waitLogged(t, "an event was skipped", "event_id", later.id)
	time.Sleep(3 * time.Second)
}

// N01: the same event delivered twice, and delivered again with the same ce_id after its email was
// sent, as a replay through Event Center does, gives one notification and one email.
func TestARepeatedAndAReplayedEventGiveOneEmail(t *testing.T) {
	n, edge := invitationScenario(t)
	invitation := newInvitation()
	edge.organizationAccess.Know(invitation.id, valid(invitation.address))
	issued := invitation.issued()

	publish(t, issued, issued)
	waitMessagesTo(t, invitation.address, 1)
	publish(t, issued)
	consumed(t, n, invitation.organization)

	if got := len(messagesTo(t, invitation.address)); got != 1 {
		t.Errorf("the invited person received %d emails, not one", got)
	}
	if got := len(n.logged(t, "a notification was accepted", "event_id", issued.id)); got != 1 {
		t.Errorf("the event gave %d notifications, not one", got)
	}
}

// Sending the invitation again publishes a new InvitationIssued for the same invitation, which is a
// new notification and gives a second email.
func TestSendingAnInvitationAgainGivesASecondEmail(t *testing.T) {
	n, edge := invitationScenario(t)
	invitation := newInvitation()
	edge.organizationAccess.Know(invitation.id, valid(invitation.address))

	publish(t, invitation.issued())
	waitMessagesTo(t, invitation.address, 1)
	publish(t, invitation.issued())
	waitMessagesTo(t, invitation.address, 2)
	consumed(t, n, invitation.organization)

	if got := len(messagesTo(t, invitation.address)); got != 2 {
		t.Errorf("the invited person received %d emails, not two", got)
	}
}

// An accepted, a revoked and an expired invitation, which the lookup answers as not valid, and one
// that the lookup answers with 404, each give a notification delivery that is SUPPRESSED, and no
// email.
func TestAnInvitationThatCannotBeJoinedGivesNoEmail(t *testing.T) {
	n, edge := invitationScenario(t)
	pending := newInvitation()
	edge.organizationAccess.Know(pending.id, valid(pending.address))
	suppressed := map[string]invited{"accepted": pending.to(), "revoked": pending.to(), "expired": pending.to(), "not found": pending.to()}
	events := map[string]event{}
	var published []event
	for why, invitation := range suppressed {
		if why != "not found" {
			ended := valid(invitation.address)
			ended.Valid = false
			edge.organizationAccess.Know(invitation.id, ended)
		}
		events[why] = invitation.issued()
		published = append(published, events[why])
	}

	// The pending invitation follows them on their partition, so its email shows that they were
	// consumed.
	publish(t, append(published, pending.issued())...)
	waitMessagesTo(t, pending.address, 1)
	consumed(t, n, pending.organization)

	for why, invitation := range suppressed {
		if lines := n.logged(t, "a notification was accepted", "event_id", events[why].id, "state", "SUPPRESSED"); len(lines) != 1 {
			t.Errorf("the %s invitation gave %d SUPPRESSED notification deliveries, not one", why, len(lines))
		}
		if got := len(messagesTo(t, invitation.address)); got != 0 {
			t.Errorf("the person of the %s invitation received %d emails", why, got)
		}
	}
}

// The family's four other events are skipped with their inbox markers, so that a repeat of one is
// not even skipped again, and each skip is counted by its type.
func TestTheFamilysOtherEventsAreSkipped(t *testing.T) {
	n, edge := invitationScenario(t)
	invitation := newInvitation()
	edge.organizationAccess.Know(invitation.id, valid(invitation.address))
	org, principal := invitation.organization, "principal-"+uuid.NewString()
	others := []event{
		familyEvent(org, &organization.OrganizationCreated{OrganizationId: org}),
		familyEvent(org, &organization.MemberJoined{OrganizationId: org, PrincipalId: principal, AuthorityVersion: 1, Revision: 1}),
		familyEvent(org, &organization.MemberRoleChanged{OrganizationId: org, PrincipalId: principal, AuthorityVersion: 1, Revision: 2}),
		familyEvent(org, &organization.MemberRemoved{OrganizationId: org, PrincipalId: principal, AuthorityVersion: 2, Revision: 3, OperationId: "op-" + uuid.NewString()}),
	}
	for i := range others {
		others[i].id = uuid.NewString()
	}

	publish(t, others...)
	publish(t, others...)
	publish(t, invitation.issued())
	waitMessagesTo(t, invitation.address, 1)

	for _, e := range others {
		eventType := string(proto.MessageName(e.message))
		if lines := n.logged(t, "an event was skipped", "event_type", eventType); len(lines) != 1 || lines[0]["event_id"] != e.id {
			t.Errorf("%s was skipped %d times, not once with its ce_id: %v", eventType, len(lines), lines)
		}
	}
	if lines := n.logged(t, "a notification was accepted"); len(lines) != 1 {
		t.Errorf("the family's events gave %d notifications, not the one of InvitationIssued", len(lines))
	}
}

// Readiness requires the templates to be loaded.
func TestReadinessRequiresTheTemplates(t *testing.T) {
	n := start(t, defaults(t))
	ok, required := n.ready(t).check(t, "templates")
	if !ok || !required {
		t.Errorf("the check templates passed %v and is required %v", ok, required)
	}
}
