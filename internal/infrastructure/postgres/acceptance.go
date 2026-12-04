package postgres

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"github.com/ancyloce/contelys-cloud-libs-service/inbox"

	"github.com/ancyloce/contelys-cloud-notifications/internal/application/sending"
	"github.com/ancyloce/contelys-cloud-notifications/internal/domain/notifications"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/postgres/gen"
)

// Jobs inserts Notifications' send jobs into River's tables, in the caller's transaction too.
type Jobs = *river.Client[pgx.Tx]

// Exists reports whether a notification exists for the producer and the event identifier.
func (l *Ledger) Exists(ctx context.Context, producer, eventID string) (bool, error) {
	exists, err := l.queries.NotificationExists(ctx, gen.NotificationExistsParams{Producer: producer, EventID: eventID})
	if err != nil {
		return false, fmt.Errorf("postgres: %w", err)
	}
	return exists, nil
}

// Recorder commits accepted notifications.
type Recorder struct {
	jobs Jobs
}

// NewRecorder returns a recorder that inserts the send jobs through jobs.
func NewRecorder(jobs Jobs) Recorder {
	return Recorder{jobs: jobs}
}

// Record is the effect of an accepted notification, which the inbox commits with the event's
// inbox marker: the notification with its frozen inputs, its notification deliveries, and a send
// job for each one that is Ready. The inbox calls committed once they have committed. A
// notification that exists already for the producer and the event identifier, which a concurrent
// consumer committed first, makes the event a repeat: nothing of it is inserted, and committed is
// not called.
func (r Recorder) Record(n notifications.Notification, committed func(context.Context)) inbox.Effect {
	return func(ctx context.Context, tx pgx.Tx) error {
		queries := gen.New(tx)
		var variables []byte
		if n.Variables != nil {
			var err error
			if variables, err = json.Marshal(n.Variables); err != nil {
				return fmt.Errorf("postgres: %w", err)
			}
		}
		inserted, err := queries.InsertNotification(ctx, gen.InsertNotificationParams{
			ID: n.ID, Producer: n.Producer, EventID: n.EventID, EventType: n.EventType,
			TemplateKey: n.Template.Key, TemplateVersion: int32(n.Template.Version), TemplateLocale: n.Template.Locale,
			TemplateDigest: n.Template.Digest, Variables: variables, AcceptedAt: n.AcceptedAt,
		})
		if err != nil {
			return fmt.Errorf("postgres: %w", err)
		}
		if inserted == 0 {
			return nil
		}
		for _, d := range n.NotificationDeliveries {
			err := queries.InsertNotificationDelivery(ctx, gen.InsertNotificationDeliveryParams{
				ID: d.ID, NotificationID: n.ID, RecipientKind: string(d.Recipient.Kind), RecipientID: d.Recipient.ID,
				Address: optional(d.Address), State: string(d.State), NextAttemptAt: d.NextAttemptAt, ExpiresAt: d.ExpiresAt,
			})
			if err != nil {
				return fmt.Errorf("postgres: %w", err)
			}
			if d.State != notifications.Ready {
				continue
			}
			if _, err := r.jobs.InsertTx(ctx, tx, sending.Job{NotificationDelivery: d.ID}, &river.InsertOpts{Queue: sending.Queue}); err != nil {
				return fmt.Errorf("postgres: the send job: %w", err)
			}
		}
		inbox.AfterCommit(ctx, committed)
		return nil
	}
}
