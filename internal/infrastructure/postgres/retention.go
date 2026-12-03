package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ancyloce/contelys-cloud-notifications/internal/application/retention"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/postgres/gen"
)

var _ retention.Store = (*Ledger)(nil)

// Delete deletes the personal data that the retention of personal data lets go, reply texts and
// addresses and then variables, and then the notifications that both retentions let go, in one
// transaction, in that order: a notification is deleted only once its personal data is.
func (l *Ledger) Delete(ctx context.Context, personalDataBefore, identitiesBefore time.Time) (retention.Deleted, error) {
	var deleted retention.Deleted
	err := pgx.BeginFunc(ctx, l.pool, func(tx pgx.Tx) error {
		queries := gen.New(tx)
		err := queries.DeleteExpiredReplyTexts(ctx, personalDataBefore)
		if err != nil {
			return err
		}
		if deleted.Addresses, err = queries.DeleteExpiredAddresses(ctx, personalDataBefore); err != nil {
			return err
		}
		if deleted.Variables, err = queries.DeleteExpiredVariables(ctx, personalDataBefore); err != nil {
			return err
		}
		deleted.Notifications, err = queries.DeleteExpiredNotifications(ctx, gen.DeleteExpiredNotificationsParams{
			IdentitiesBefore: identitiesBefore, PersonalDataBefore: personalDataBefore,
		})
		return err
	})
	if err != nil {
		return retention.Deleted{}, fmt.Errorf("postgres: %w", err)
	}
	return deleted, nil
}
