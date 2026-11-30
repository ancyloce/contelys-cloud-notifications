//go:build scenario

package scenario

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	organization "github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/events/gen"
	"github.com/ancyloce/contelys-cloud-notifications/test/scenario/organizationaccess/gen"
)

const (
	// organizationTopic is the topic of Organization Access's organization family, and
	// organizationAccess the producer's slug, its ce_source.
	organizationTopic  = "organization-access.organization"
	organizationAccess = "organization-access"
	// linksBase is links.base in the defaults.
	linksBase = "https://app.example.test"
	// sender is smtp.from in the defaults.
	sender = "notifications@example.test"
)

// invited is one invitation of a scenario, with an address of its own at Mailpit.
type invited struct {
	organization, id, address string
}

// newInvitation is an invitation to a new organization, sent to a new address.
func newInvitation() invited {
	short := uuid.NewString()[:8]
	return invited{organization: "org-" + short, id: "inv-" + uuid.NewString(), address: "invitee-" + short + "@example.test"}
}

// issued is a new InvitationIssued event of the invitation, as Organization Access's relay
// publishes it, keyed by the organization, with a ce_id of its own.
func (i invited) issued() event {
	e := familyEvent(i.organization, &organization.InvitationIssued{OrganizationId: i.organization, InvitationId: i.id})
	e.id = uuid.NewString()
	return e
}

// to is another invitation to the same organization, so that its events follow on the same
// partition.
func (i invited) to() invited {
	next := newInvitation()
	next.organization = i.organization
	return next
}

// familyEvent is an event of the organization family about the organization.
func familyEvent(organizationID string, message proto.Message) event {
	return event{topic: organizationTopic, key: organizationID, message: message, source: organizationAccess}
}

// invitationScenario is a running instance behind an internal listener whose fake Organization
// Access answers the scenario's invitations.
func invitationScenario(t *testing.T) (*instance, *internalListener) {
	t.Helper()
	createTopic(t, organizationTopic, 3)
	edge := startInternalListener(t)
	n := start(t, defaults(t).set("internal.url", edge.url()))
	n.ready(t)
	return n, edge
}

// valid is the lookup of a pending invitation to Northwind Traders as an editor.
func valid(address string) gen.InvitationLookup {
	return gen.InvitationLookup{Address: gen.Address(address), Valid: true, OrganizationName: "Northwind Traders", Role: gen.Editor}
}

func TestAnInvitedPersonGetsOneEmail(t *testing.T) {
	n, edge := invitationScenario(t)
	invitation := newInvitation()
	edge.organizationAccess.Know(invitation.id, valid(invitation.address))

	publish(t, invitation.issued())

	// Mailpit refuses every mail transaction before STARTTLS, so the message reached it over TLS, and
	// its Received header names the one envelope recipient.
	message := waitMessagesTo(t, invitation.address, 1)[0]
	var headers map[string][]string
	mailpitAPI(t, "/api/v1/message/"+message.ID+"/headers", &headers)
	if received := headers["Received"]; len(received) != 1 || !strings.Contains(received[0], "for <"+invitation.address+">;") {
		t.Errorf("the message was not received for the invited person alone: %q", received)
	}
	if len(message.To) != 1 || message.To[0].Address != invitation.address || len(message.Cc) != 0 || len(message.Bcc) != 0 {
		t.Errorf("the email is not addressed to the invited person alone: to %v, cc %v, bcc %v", message.To, message.Cc, message.Bcc)
	}
	if message.From.Address != sender || message.ReturnPath != sender {
		t.Errorf("the email is from %q with the envelope sender %q, not from smtp.from", message.From.Address, message.ReturnPath)
	}
	link := linksBase + "/invitations/" + invitation.id
	for name, body := range map[string]string{"subject": message.Subject, "plain text": message.Text, "HTML": message.HTML} {
		if !strings.Contains(body, "Northwind Traders") {
			t.Errorf("the %s does not name the organization: %q", name, body)
		}
	}
	for name, body := range map[string]string{"plain text": message.Text, "HTML": message.HTML} {
		if !strings.Contains(body, "editor") {
			t.Errorf("the %s does not name the role offered: %q", name, body)
		}
		if !strings.Contains(body, link) {
			t.Errorf("the %s does not link to %s: %q", name, link, body)
		}
	}
	n.waitLogged(t, "a send attempt was recorded", "outcome", "ACCEPTED", "state", "ACCEPTED")

	// The lookup carried the workload token that Identity issued Notifications for Organization Access.
	var lookups int
	for _, r := range edge.organizationAccess.Requests() {
		if r.Path == "/internal/v1/invitations/"+invitation.id {
			lookups++
			if r.Authorization != "Bearer workload-token:notifications:organization-access" {
				t.Errorf("the invitation lookup carried %q, not the workload token for organization-access", r.Authorization)
			}
		}
	}
	if lookups == 0 {
		t.Error("the invitation was never looked up")
	}
}
