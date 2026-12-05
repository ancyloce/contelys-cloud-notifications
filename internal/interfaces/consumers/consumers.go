// Package consumers is Notifications' interface layer over the shared service library's inbox (the
// layout standard, "Structure of a domain service"): one handler for each subscription, which turns
// each event into the call of its use case. The handler is called outside any transaction, and the
// inbox commits the effect it returns with the event's inbox marker.
package consumers

import (
	"context"
	"fmt"
	"log/slog"
	"time"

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

// The subscription to Identity's principal family, which keeps its position in Notifications'
// database, so that a restore reads again every erasure after the point it was restored to.
const (
	// PrincipalsSubscription names it within Notifications, and PrincipalTopic is its topic.
	PrincipalsSubscription = "principals"
	PrincipalTopic         = "identity.principal"
)

// Invitations handles the subscription "invitations" to Organization Access's organization family,
// of which Notifications uses InvitationIssued alone.
type Invitations struct {
	// Decode reads an event of the family: the invitation of an InvitationIssued, and used false
	// for every other type.
	Decode func(eventType string, value []byte) (invitation string, used bool, err error)
	// Accept is the acceptance of an InvitationIssued, and Record the effect that commits the
	// notification it gives and then calls committed, unless the notification existed already.
	Accept func(ctx context.Context, e acceptance.Event, invitation string) (*notifications.Notification, error)
	Record func(n notifications.Notification, committed func(context.Context)) inbox.Effect
	// Skipped counts an event skipped, by its event type. It counts before the inbox commits the
	// marker, so a commit that fails, whose event is handed over again, counts the skip twice: the
	// count never misses a skip.
	Skipped func(ctx context.Context, eventType string)
	// Accepted records the time from an event that the producer committed at occurred to its
	// acceptance, by its event type, once the acceptance has committed.
	Accepted func(ctx context.Context, eventType string, occurred time.Time)
	Logger   *slog.Logger
}

// Handle is the inbox's handler of the subscription. An event of a type that Notifications does not
// use is skipped, and commits its inbox marker alone. An event that cannot be decoded goes to the
// dead letters. An error of the acceptance leaves the event to be delivered again. The lines that
// it logs name the event and the notification delivery, never an address or a variable. Each
// notification delivery's acceptance is logged once the inbox has committed it (design, section
// 03), so a commit that fails, or a notification that another consumer committed first, logs none.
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
	accepted := *n
	return o.Record(accepted, func(ctx context.Context) {
		o.Accepted(ctx, e.Type, e.Time)
		for _, d := range accepted.NotificationDeliveries {
			o.Logger.InfoContext(ctx, "a notification was accepted", "notification", accepted.ID, "notification_delivery", d.ID,
				"producer", accepted.Producer, "event_id", accepted.EventID, "event_type", accepted.EventType,
				"template", accepted.Template.Key, "template_version", accepted.Template.Version,
				"recipient_kind", string(d.Recipient.Kind), "state", string(d.State))
		}
	}), nil
}

// Principals handles the subscription "principals" to Identity's principal family, of which
// Notifications uses PrincipalErased alone.
type Principals struct {
	// Decode reads an event of the family: the principal of a PrincipalErased, and used false for
	// every other type.
	Decode func(eventType string, value []byte) (principal string, used bool, err error)
	// Erase is the effect that commits the erasure that the acceptance of a PrincipalErased gives.
	Erase func(notifications.Erasure) inbox.Effect
	// Skipped counts an event skipped, and Accepted records the time to an event's acceptance, as
	// Invitations' do.
	Skipped  func(ctx context.Context, eventType string)
	Accepted func(ctx context.Context, eventType string, occurred time.Time)
	Logger   *slog.Logger
}

// Handle is the inbox's handler of the subscription. An event of a type that Notifications does not
// use is skipped, and commits its inbox marker alone. An event that cannot be decoded goes to the
// dead letters. A PrincipalErased gives the principal's erasure, which the inbox commits with its
// inbox marker. The lines that it logs name the event, never the principal, and the erasure is
// logged once the inbox has committed it (design, section 03).
func (p Principals) Handle(ctx context.Context, e inbox.Event) (inbox.Effect, error) {
	principal, used, err := p.Decode(e.Type, e.Value)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", inbox.ErrUndecodable, err)
	}
	if !used {
		p.Skipped(ctx, e.Type)
		p.Logger.InfoContext(ctx, "an event was skipped", "producer", e.Source, "event_id", e.ID, "event_type", e.Type)
		return nil, nil
	}
	inbox.AfterCommit(ctx, func(ctx context.Context) {
		p.Accepted(ctx, e.Type, e.Time)
		p.Logger.InfoContext(ctx, "an erasure was applied", "producer", e.Source, "event_id", e.ID, "event_type", e.Type)
	})
	return p.Erase(acceptance.PrincipalErased(principal)), nil
}
