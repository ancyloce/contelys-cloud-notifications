package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/ancyloce/contelys-cloud-notifications/internal/domain/notifications"
)

// Backlog is the state of the ledger's notification deliveries, which Notifications' signals report
// at each scrape (design, section 10).
type Backlog struct {
	// NotificationDeliveries counts the notification deliveries by state. A state that no
	// notification delivery is in has no entry, and so counts 0.
	NotificationDeliveries map[notifications.State]int64
	// OldestReady is how long the oldest Ready notification delivery has waited since its
	// notification was accepted, and OldestUncertain how long the oldest Uncertain one has been
	// uncertain, or 0 without one.
	OldestReady, OldestUncertain time.Duration
}

// Backlog reads the state of the ledger's notification deliveries at now, on the instance's clock,
// which stamps a notification's acceptance.
func (l *Ledger) Backlog(ctx context.Context, now time.Time) (Backlog, error) {
	rows, err := l.queries.NotificationDeliveriesByState(ctx)
	if err != nil {
		return Backlog{}, fmt.Errorf("postgres: %w", err)
	}
	waits, err := l.queries.OldestWaits(ctx, now)
	if err != nil {
		return Backlog{}, fmt.Errorf("postgres: %w", err)
	}
	b := Backlog{
		NotificationDeliveries: make(map[notifications.State]int64, len(rows)),
		OldestReady:            seconds(waits.OldestReady),
		OldestUncertain:        seconds(waits.OldestUncertain),
	}
	for _, row := range rows {
		b.NotificationDeliveries[notifications.State(row.State)] = row.NotificationDeliveries
	}
	return b, nil
}

// seconds is a duration of s seconds.
func seconds(s float64) time.Duration {
	return time.Duration(s * float64(time.Second))
}
