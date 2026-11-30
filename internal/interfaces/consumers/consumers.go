// Package consumers is Notifications' interface layer over the shared service library's inbox (the
// layout standard, "Structure of a domain service"): one handler for each subscription, which turns
// each event into the call of its use case. The handler is called outside any transaction, and the
// inbox commits the effect it returns with the event's inbox marker.
package consumers

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/ancyloce/contelys-cloud-libs-service/inbox"

	"github.com/ancyloce/contelys-cloud-notifications/internal/application/acceptance"
	"github.com/ancyloce/contelys-cloud-notifications/internal/domain/notifications"
)

// The subscription to Organization Access's organization family.
const (
	// InvitationsSubscription names it within Notifications, and OrganizationTopic is its topic.
	InvitationsSubscription = "invitations"
	OrganizationTopic       = "organization-access.organization"
)

// Invitations handles the subscription "invitations" to Organization Access's organization family,
// of which Notifications uses InvitationIssued alone.
type Invitations struct {
	// Decode reads an event of the family: the invitation of an InvitationIssued, and used false
	// for every other type.
	Decode func(eventType string, value []byte) (invitation string, used bool, err error)
	// Accept is the acceptance of an InvitationIssued, and Record the effect that commits the
	// notification it gives.
	Accept func(ctx context.Context, e acceptance.Event, invitation string) (*notifications.Notification, error)
	Record func(notifications.Notification) inbox.Effect
	// Skipped counts an event skipped, by its event type. It counts before the inbox commits the
	// marker, so a commit that fails, whose event is handed over again, counts the skip twice: the
	// count never misses a skip.
	Skipped func(ctx context.Context, eventType string)
	Logger  *slog.Logger
}

// Handle is the inbox's handler of the subscription. An event of a type that Notifications does not
// use is skipped, and commits its inbox marker alone. An event that cannot be decoded goes to the
// dead letters. An error of the acceptance leaves the event to be delivered again. The lines that it
// logs name the event and the notification delivery, never an address or a variable. The inbox
// commits the effect next: should that commit fail, the inbox logs that the record waits, and the
// event is handed over and logged again.
func (o Invitations) Handle(ctx context.Context, e inbox.Event) (inbox.Effect, error) {
	invitation, used, err := o.Decode(e.Type, e.Value)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", inbox.ErrUndecodable, err)
	}
	if !used {
		o.Skipped(ctx, e.Type)
		o.Logger.InfoContext(ctx, "an event was skipped", "producer", e.Source, "event_id", e.ID, "event_type", e.Type)
		return nil, nil
	}
	n, err := o.Accept(ctx, acceptance.Event{Producer: e.Source, ID: e.ID, Type: e.Type}, invitation)
	if err != nil {
		return nil, err
	}
	if n == nil {
		o.Logger.InfoContext(ctx, "an event was a repeat", "producer", e.Source, "event_id", e.ID, "event_type", e.Type)
		return nil, nil
	}
	for _, d := range n.NotificationDeliveries {
		o.Logger.InfoContext(ctx, "a notification was accepted", "notification", n.ID, "notification_delivery", d.ID,
			"producer", n.Producer, "event_id", n.EventID, "event_type", n.EventType, "template", n.Template.Key,
			"template_version", n.Template.Version, "recipient_kind", string(d.Recipient.Kind), "state", string(d.State))
	}
	return o.Record(*n), nil
}
