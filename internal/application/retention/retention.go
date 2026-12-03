// Package retention holds how long Notifications keeps what it records, and the periodic job that
// deletes it once that time has passed (spec, "Data"). Addresses and variables go once the
// retention of personal data has passed since a notification delivery reached its final state. A
// notification goes only once its personal data has gone and the retention of identities has passed
// since its acceptance, so that no replay of its event can send the same email again.
package retention

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// LongestSubscribedTopic is the longest time for which a topic that Notifications subscribes to
// keeps its events: 15 days, for identity.principal and organization-access.organization
// (ADR 0029).
const LongestSubscribedTopic = 15 * 24 * time.Hour

// MinimumIdentities is the shortest retention of a notification's identity: one day longer than
// the longest-kept subscribed topic, so that no replay can send the same email again.
const MinimumIdentities = LongestSubscribedTopic + 24*time.Hour

// CheckIdentities refuses a retention of identities below MinimumIdentities.
func CheckIdentities(d time.Duration) error {
	if d < MinimumIdentities {
		return fmt.Errorf("a retention of identities of %s is below the minimum of %s", d, MinimumIdentities)
	}
	return nil
}

// Every is the time between two runs of the periodic job, so that what expires is deleted within a
// minute. The library's periodic jobs run on one instance at a time and never overlap.
const Every = time.Minute

// Job is the periodic job of the retention periods.
type Job struct{}

// Kind names the job for River.
func (Job) Kind() string { return "retention" }

// Periods are retention.personalData and retention.identities, which a run reads when it starts, so
// that a live change applies to the next run. The configuration refuses a retention of identities
// below MinimumIdentities.
type Periods struct {
	PersonalData, Identities time.Duration
}

// Deleted is what one run deleted: addresses, the variables of notifications, and notifications.
type Deleted struct {
	Addresses, Variables, Notifications int64
}

// Store deletes from the ledger what the retention periods let go.
type Store interface {
	// Delete deletes, in one transaction: the address of each notification delivery that reached
	// its final state before personalDataBefore and the reply texts of its send attempts, also
	// those recorded after its address was deleted, the variables of each notification whose
	// notification deliveries all did, and each notification accepted before identitiesBefore
	// whose notification deliveries all did, with its notification deliveries and send attempts.
	Delete(ctx context.Context, personalDataBefore, identitiesBefore time.Time) (Deleted, error)
}

// Retainer is the use case of the periodic job: it applies the retention periods in force to the
// ledger.
type Retainer struct {
	store   Store
	periods func() Periods
	logger  *slog.Logger
}

// New returns the retainer over the store, with the periods in force at each run.
func New(store Store, periods func() Periods, logger *slog.Logger) *Retainer {
	return &Retainer{store: store, periods: periods, logger: logger}
}

// Run deletes what the periods in force let go, and logs what it deleted, by counts alone.
func (r *Retainer) Run(ctx context.Context) error {
	periods := r.periods()
	now := time.Now()
	deleted, err := r.store.Delete(ctx, now.Add(-periods.PersonalData), now.Add(-periods.Identities))
	if err != nil {
		return fmt.Errorf("retention: %w", err)
	}
	if deleted != (Deleted{}) {
		r.logger.InfoContext(ctx, "the retention periods deleted what had expired", "addresses", deleted.Addresses,
			"variables", deleted.Variables, "notifications", deleted.Notifications)
	}
	return nil
}
