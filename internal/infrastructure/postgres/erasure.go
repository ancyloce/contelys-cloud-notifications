package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/ancyloce/contelys-cloud-libs-service/inbox"

	"github.com/ancyloce/contelys-cloud-notifications/internal/domain/notifications"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/postgres/gen"
)

// Erase is the effect of an erasure, which the inbox commits with the event's inbox marker: it
// deletes the reply texts and the address of every notification delivery of the erasure's
// recipient, and gives each one in the erasure's state From its state To. The rows stay, without
// the address. An erasure may be applied more than once, by a replay once the inbox has forgotten
// the event and after a restore that rolled its first application back. Each application erases
// whatever address, reply text and state From the rows hold then.
func Erase(e notifications.Erasure) inbox.Effect {
	return func(ctx context.Context, tx pgx.Tx) error {
		queries := gen.New(tx)
		kind, id := string(e.Recipient.Kind), e.Recipient.ID
		if err := queries.EraseReplyTexts(ctx, gen.EraseReplyTextsParams{RecipientKind: kind, RecipientID: id}); err != nil {
			return fmt.Errorf("postgres: %w", err)
		}
		err := queries.EraseAddresses(ctx, gen.EraseAddressesParams{
			FromState: string(e.From), ToState: string(e.To), RecipientKind: kind, RecipientID: id,
		})
		if err != nil {
			return fmt.Errorf("postgres: %w", err)
		}
		return nil
	}
}
