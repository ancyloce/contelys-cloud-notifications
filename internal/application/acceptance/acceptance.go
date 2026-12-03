// Package acceptance turns one decoded event into what Notifications commits for it (spec,
// "Accepting an event"). An event that names a recipient gives a notification: acceptance skips a
// repeat, resolves the recipient outside any transaction, and freezes what the email will say. A
// PrincipalErased gives the principal's erasure. The inbox consumer then commits either with the
// event's inbox marker.
package acceptance

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ancyloce/contelys-cloud-notifications/internal/application/templates"
	"github.com/ancyloce/contelys-cloud-notifications/internal/domain/notifications"
)

// Ledger is what acceptance reads of Notifications' ledger.
type Ledger interface {
	// Exists reports whether a notification exists for the producer and the event identifier.
	Exists(ctx context.Context, producer, eventID string) (bool, error)
}

// Invitations is Organization Access's invitation lookup. It answers
// notifications.ErrUnknownRecipient for an invitation that Organization Access does not know, and
// any other error when it cannot be answered.
type Invitations interface {
	LookUp(ctx context.Context, invitation string) (notifications.InvitationLookup, error)
}

// Event is the identity of a consumed event, from its CloudEvents headers.
type Event struct {
	// Producer is ce_source, ID ce_id and Type ce_type.
	Producer, ID, Type string
}

// Service accepts events.
type Service struct {
	ledger      Ledger
	invitations Invitations
	templates   *templates.Catalogue
	now         func() time.Time
}

// New returns the acceptance of events into ledger.
func New(ledger Ledger, invitations Invitations, catalogue *templates.Catalogue) *Service {
	return &Service{ledger: ledger, invitations: invitations, templates: catalogue, now: time.Now}
}

// InvitationIssued accepts an InvitationIssued for the invitation. It returns nil for a repeat,
// and an error, which leaves the event to be delivered again, when the ledger or the lookup cannot
// be answered. An invitation that is not valid, or that Organization Access does not know, gives a
// notification delivery that is Suppressed and keeps no address.
func (s *Service) InvitationIssued(ctx context.Context, e Event, invitation string) (*notifications.Notification, error) {
	repeat, err := s.ledger.Exists(ctx, e.Producer, e.ID)
	if err != nil {
		return nil, fmt.Errorf("acceptance: %w", err)
	}
	if repeat {
		return nil, nil
	}
	template, err := s.templates.Latest(templates.Invitation)
	if err != nil {
		return nil, fmt.Errorf("acceptance: %w", err)
	}
	lookup, err := s.invitations.LookUp(ctx, invitation)
	if err != nil && !errors.Is(err, notifications.ErrUnknownRecipient) {
		return nil, fmt.Errorf("acceptance: %w", err)
	}

	now := s.now()
	delivery := notifications.NotificationDelivery{
		ID:            notifications.NewID(),
		Recipient:     notifications.Recipient{Kind: notifications.Invitation, ID: invitation},
		State:         notifications.Suppressed,
		NextAttemptAt: now,
		ExpiresAt:     now.Add(template.Expiry()),
	}
	var variables map[string]string
	if err == nil && lookup.Valid {
		delivery.State = notifications.Ready
		delivery.Address = lookup.Address
		variables = map[string]string{"organizationName": lookup.OrganizationName, "role": lookup.Role}
	}
	return &notifications.Notification{
		ID:                     notifications.NewID(),
		Producer:               e.Producer,
		EventID:                e.ID,
		EventType:              e.Type,
		Template:               template.Ref(),
		Variables:              variables,
		AcceptedAt:             now,
		NotificationDeliveries: []notifications.NotificationDelivery{delivery},
	}, nil
}

// PrincipalErased accepts a PrincipalErased of the principal: it gives the principal's erasure from
// Notifications' ledger, by the domain's rule. It asks no neighbour, so it cannot fail, and the
// erasure is the same however often the event is accepted.
func PrincipalErased(principal string) notifications.Erasure {
	return notifications.ErasureOf(principal)
}
