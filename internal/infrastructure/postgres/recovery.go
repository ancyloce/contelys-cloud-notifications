package postgres

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/ancyloce/contelys-cloud-notifications/internal/application/support"
	"github.com/ancyloce/contelys-cloud-notifications/internal/domain/notifications"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/postgres/gen"
)

// Recover applies the rule to every notification delivery in one of its states, and to the open
// send attempt of each at audit.At, and records the audit, in one transaction: a recovery whose
// audit cannot be written records nothing.
func (l *Ledger) Recover(ctx context.Context, rule notifications.Restore, audit support.Audit) (support.Recovery, error) {
	arguments, err := json.Marshal(audit.Arguments)
	if err != nil {
		return support.Recovery{}, fmt.Errorf("postgres: the audit's arguments: %w", err)
	}
	from := make([]string, len(rule.From))
	for i, state := range rule.From {
		from[i] = string(state)
	}
	var recovery support.Recovery
	err = pgx.BeginFunc(ctx, l.pool, func(tx pgx.Tx) error {
		queries := gen.New(tx)
		rows, err := queries.RecoverNotificationDeliveries(ctx, gen.RecoverNotificationDeliveriesParams{
			State: string(rule.To), States: from,
		})
		if err != nil {
			return err
		}
		recovered := make([]string, len(rows))
		for i, row := range rows {
			recovered[i] = row.ID
			recovery.Recovered = append(recovery.Recovered, support.Recovered{
				NotificationDelivery: row.ID, Was: notifications.State(row.Was), Now: rule.To,
			})
		}
		err = queries.CloseOpenAttempts(ctx, gen.CloseOpenAttemptsParams{
			Outcome: optional(string(rule.Outcome)), EndedAt: &audit.At, NotificationDeliveries: recovered,
		})
		if err != nil {
			return err
		}
		written, err := queries.InsertAudit(ctx, gen.InsertAuditParams{
			Operator: audit.Operator, Command: audit.Command, Arguments: arguments, Reason: audit.Reason, RecordedAt: audit.At,
		})
		recovery.AuditID = written.ID
		return err
	})
	if err != nil {
		return support.Recovery{}, fmt.Errorf("postgres: %w", err)
	}
	return recovery, nil
}
