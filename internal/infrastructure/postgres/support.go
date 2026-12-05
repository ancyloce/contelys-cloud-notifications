package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/ancyloce/contelys-cloud-notifications/internal/application/support"
	"github.com/ancyloce/contelys-cloud-notifications/internal/domain/notifications"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/postgres/gen"
)

var _ support.Ledger = (*Ledger)(nil)

// readOnly is the transaction in which the operator commands read: it writes nothing, which
// PostgreSQL enforces, and each of its queries sees the same snapshot of the ledger.
var readOnly = pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}

// Notification reads the notification with the identifier, with its notification deliveries and
// their send attempts.
func (l *Ledger) Notification(ctx context.Context, id string) (support.Notification, error) {
	var n support.Notification
	err := pgx.BeginTxFunc(ctx, l.pool, readOnly, func(tx pgx.Tx) error {
		var err error
		n, err = readNotification(ctx, gen.New(tx), id)
		return err
	})
	return n, notFound(err)
}

// NotificationOfEvent reads the notification of the producer's event.
func (l *Ledger) NotificationOfEvent(ctx context.Context, producer, eventID string) (support.Notification, error) {
	var n support.Notification
	err := pgx.BeginTxFunc(ctx, l.pool, readOnly, func(tx pgx.Tx) error {
		queries := gen.New(tx)
		id, err := queries.SupportNotificationOfEvent(ctx, gen.SupportNotificationOfEventParams{Producer: producer, EventID: eventID})
		if err != nil {
			return err
		}
		n, err = readNotification(ctx, queries, id)
		return err
	})
	return n, notFound(err)
}

// NotificationsOf lists the notification deliveries of the recipient, newest notification first.
func (l *Ledger) NotificationsOf(ctx context.Context, recipient string) ([]support.Listed, error) {
	var listed []support.Listed
	err := pgx.BeginTxFunc(ctx, l.pool, readOnly, func(tx pgx.Tx) error {
		rows, err := gen.New(tx).SupportRecipientNotifications(ctx, recipient)
		if err != nil {
			return err
		}
		for _, row := range rows {
			listed = append(listed, support.Listed{
				Notification: row.Notification, AcceptedAt: row.AcceptedAt, TemplateKey: row.TemplateKey,
				NotificationDelivery: row.NotificationDelivery, State: notifications.State(row.State),
			})
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	return listed, nil
}

// readNotification reads the notification with the identifier in the transaction of queries.
func readNotification(ctx context.Context, queries *gen.Queries, id string) (support.Notification, error) {
	row, err := queries.SupportNotification(ctx, id)
	if err != nil {
		return support.Notification{}, err
	}
	n := support.Notification{
		ID: row.ID, Producer: row.Producer, EventID: row.EventID, EventType: row.EventType,
		Template: notifications.Template{
			Key: row.TemplateKey, Version: int(row.TemplateVersion), Locale: row.TemplateLocale, Digest: row.TemplateDigest,
		},
		AcceptedAt: row.AcceptedAt, VariablesHeld: row.VariablesHeld,
	}
	notificationDeliveries, err := queries.SupportNotificationDeliveries(ctx, id)
	if err != nil {
		return support.Notification{}, err
	}
	attempts, err := queries.SupportSendAttempts(ctx, id)
	if err != nil {
		return support.Notification{}, err
	}
	for _, d := range notificationDeliveries {
		notificationDelivery := support.NotificationDelivery{
			ID:            d.ID,
			Recipient:     notifications.Recipient{Kind: notifications.RecipientKind(d.RecipientKind), ID: d.RecipientID},
			Channel:       d.Channel,
			State:         notifications.State(d.State),
			NextAttemptAt: d.NextAttemptAt,
			ExpiresAt:     d.ExpiresAt,
			AddressHeld:   d.AddressHeld,
		}
		if d.FinalAt != nil {
			notificationDelivery.FinalAt = *d.FinalAt
		}
		for _, a := range attempts {
			if a.NotificationDeliveryID == d.ID {
				notificationDelivery.SendAttempts = append(notificationDelivery.SendAttempts, sendAttempt(a))
			}
		}
		n.NotificationDeliveries = append(n.NotificationDeliveries, notificationDelivery)
	}
	return n, nil
}

func sendAttempt(a gen.SupportSendAttemptsRow) support.SendAttempt {
	attempt := support.SendAttempt{Number: int(a.Attempt), StartedAt: a.StartedAt, ReplyTextHeld: a.ReplyTextHeld}
	if a.EndedAt != nil {
		attempt.EndedAt = *a.EndedAt
	}
	if a.Outcome != nil {
		attempt.Outcome = notifications.Outcome(*a.Outcome)
	}
	if a.SmtpPhase != nil {
		attempt.Phase = notifications.Phase(*a.SmtpPhase)
	}
	if a.ReplyCode != nil {
		attempt.ReplyCode = int(*a.ReplyCode)
	}
	if a.MessageID != nil {
		attempt.MessageID = *a.MessageID
	}
	return attempt
}

// notFound answers support.ErrNotFound for a notification that the ledger does not hold.
func notFound(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, pgx.ErrNoRows):
		return support.ErrNotFound
	default:
		return fmt.Errorf("postgres: %w", err)
	}
}
