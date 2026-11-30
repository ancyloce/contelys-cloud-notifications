package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ancyloce/contelys-cloud-notifications/internal/application/sending"
	"github.com/ancyloce/contelys-cloud-notifications/internal/domain/notifications"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/postgres/gen"
)

var _ sending.Store = (*Ledger)(nil)

// Pending reads the notification delivery with what its notification froze for it.
func (l *Ledger) Pending(ctx context.Context, notificationDelivery string) (sending.Pending, error) {
	row, err := l.queries.PendingNotificationDelivery(ctx, notificationDelivery)
	if errors.Is(err, pgx.ErrNoRows) {
		return sending.Pending{}, sending.ErrNotFound
	}
	if err != nil {
		return sending.Pending{}, fmt.Errorf("postgres: %w", err)
	}
	p := sending.Pending{
		NotificationDelivery: notifications.NotificationDelivery{
			ID:            row.ID,
			Recipient:     notifications.Recipient{Kind: notifications.RecipientKind(row.RecipientKind), ID: row.RecipientID},
			State:         notifications.State(row.State),
			Revision:      row.Revision,
			NextAttemptAt: row.NextAttemptAt,
			ExpiresAt:     row.ExpiresAt,
		},
		Template: notifications.Template{
			Key: row.TemplateKey, Version: int(row.TemplateVersion), Locale: row.TemplateLocale, Digest: row.TemplateDigest,
		},
	}
	if row.Address != nil {
		p.NotificationDelivery.Address = *row.Address
	}
	if row.Variables != nil {
		if err := json.Unmarshal(row.Variables, &p.Variables); err != nil {
			return sending.Pending{}, fmt.Errorf("postgres: the variables of notification delivery %s: %w", notificationDelivery, err)
		}
	}
	return p, nil
}

// Settle moves a Ready notification delivery at revision to a final state.
func (l *Ledger) Settle(ctx context.Context, notificationDelivery string, revision int64, state notifications.State) (bool, error) {
	settled, err := l.queries.SettleReadyNotificationDelivery(ctx, gen.SettleReadyNotificationDeliveryParams{State: string(state), ID: notificationDelivery, Revision: revision})
	if err != nil {
		return false, fmt.Errorf("postgres: %w", err)
	}
	return settled == 1, nil
}

// Claim moves a Ready notification delivery at revision to Sending and opens its next send attempt,
// in one short transaction.
func (l *Ledger) Claim(ctx context.Context, notificationDelivery string, revision int64, at time.Time) (int, bool, error) {
	var attempt int32
	claimed := false
	err := pgx.BeginFunc(ctx, l.pool, func(tx pgx.Tx) error {
		queries := gen.New(tx)
		moved, err := queries.ClaimNotificationDelivery(ctx, gen.ClaimNotificationDeliveryParams{ID: notificationDelivery, Revision: revision})
		if err != nil || moved == 0 {
			return err
		}
		attempt, err = queries.OpenAttempt(ctx, gen.OpenAttemptParams{NotificationDelivery: notificationDelivery, StartedAt: at})
		claimed = err == nil
		return err
	})
	if err != nil {
		return 0, false, fmt.Errorf("postgres: %w", err)
	}
	return int(attempt), claimed, nil
}

// Record writes the outcome of the open send attempt and the notification delivery's new state, in
// one transaction. An attempt whose outcome is written already is left as it is.
func (l *Ledger) Record(ctx context.Context, notificationDelivery string, attempt int, at time.Time, s notifications.Submission, state notifications.State, next time.Time) error {
	err := pgx.BeginFunc(ctx, l.pool, func(tx pgx.Tx) error {
		queries := gen.New(tx)
		closed, err := queries.CloseAttempt(ctx, gen.CloseAttemptParams{
			EndedAt: &at, SmtpPhase: optional(s.Phase), ReplyCode: optionalCode(s.ReplyCode), ReplyText: optional(s.ReplyText),
			Outcome: optional(string(s.Outcome)), MessageID: optional(s.MessageID), NotificationDelivery: notificationDelivery, Attempt: int32(attempt),
		})
		if err != nil || closed == 0 {
			return err
		}
		_, err = queries.SettleSendingNotificationDelivery(ctx, gen.SettleSendingNotificationDeliveryParams{State: string(state), NextAttemptAt: next, ID: notificationDelivery})
		return err
	})
	if err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	return nil
}

func optional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func optionalCode(code int) *int32 {
	if code == 0 {
		return nil
	}
	c := int32(code)
	return &c
}
