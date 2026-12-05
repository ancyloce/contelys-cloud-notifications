// Package support is what the operator commands read of Notifications' ledger, to answer "did they
// get it?", and the recovery after a point-in-time restore, their one write (spec, "Interfaces",
// and stories 21 to 25 and 44). Its types hold no address and no variable, only whether the ledger
// still holds them, so that no command can print personal data (story 23).
package support

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ancyloce/contelys-cloud-notifications/internal/domain/notifications"
)

// ErrNotFound is a notification that the ledger does not hold.
var ErrNotFound = errors.New("no such notification")

// Notification is a notification as support sees it: its event, its template, when it was accepted,
// and what became of each of its notification deliveries.
type Notification struct {
	ID string
	// Producer is the event's ce_source and EventID its ce_id, which together identify it.
	Producer, EventID, EventType string
	Template                     notifications.Template
	AcceptedAt                   time.Time
	// VariablesHeld reports whether the ledger still holds the variables that the notification
	// froze, which the retention of personal data deletes.
	VariablesHeld          bool
	NotificationDeliveries []NotificationDelivery
}

// NotificationDelivery is one notification delivery as support sees it.
type NotificationDelivery struct {
	ID        string
	Recipient notifications.Recipient
	Channel   string
	State     notifications.State
	// NextAttemptAt is when a send attempt was or is due, and ExpiresAt when the notification
	// delivery may no longer be sent. FinalAt is when it reached its final state, from which the
	// retention of personal data counts, and zero while it is in progress.
	NextAttemptAt, ExpiresAt, FinalAt time.Time
	// AddressHeld reports whether the ledger still holds the address, which an erasure or the
	// retention of personal data deletes.
	AddressHeld  bool
	SendAttempts []SendAttempt
}

// SendAttempt is one send attempt with what the mail server answered, as support reconciles it with
// the mail provider: its SMTP phase, its reply code, its times and the Message-ID. Its reply text
// is left out, because a mail server may repeat the recipient's address in it: ReplyTextHeld
// reports whether the ledger still holds it, which the retention of personal data deletes with the
// address.
type SendAttempt struct {
	Number    int
	StartedAt time.Time
	// EndedAt is zero, and Outcome empty, while the attempt is in progress. Phase is NoPhase when no
	// run recorded the phase that the attempt reached, and ReplyCode zero when no reply decided it.
	EndedAt       time.Time
	Outcome       notifications.Outcome
	Phase         notifications.Phase
	ReplyCode     int
	MessageID     string
	ReplyTextHeld bool
}

// Listed is one notification delivery of a recipient, with its notification, as notifications list
// prints it.
type Listed struct {
	Notification         string
	AcceptedAt           time.Time
	TemplateKey          string
	NotificationDelivery string
	State                notifications.State
}

// Ledger is what the operator commands read of the ledger, and the recovery that they write. It
// reads in a transaction that writes nothing.
type Ledger interface {
	// Notification reads the notification with the identifier, or answers ErrNotFound.
	Notification(ctx context.Context, id string) (Notification, error)
	// NotificationOfEvent reads the notification of the producer's event, or answers ErrNotFound.
	NotificationOfEvent(ctx context.Context, producer, eventID string) (Notification, error)
	// NotificationsOf lists the notification deliveries of the recipient with the identifier, a
	// principal or an invitation, newest notification first.
	NotificationsOf(ctx context.Context, recipient string) ([]Listed, error)
	// Recover applies the rule to every notification delivery in one of its states, and to the open
	// send attempt of each, in one transaction with the audit. It is the one write of the operator
	// commands.
	Recover(ctx context.Context, rule notifications.Restore, audit Audit) (Recovery, error)
}

// Show is notifications show of a notification by its identifier: the notification and what
// became of each of its notification deliveries, or ErrNotFound. It only reads.
func Show(ctx context.Context, ledger Ledger, id string) (Notification, error) {
	return ledger.Notification(ctx, id)
}

// ShowEvent is notifications show of a notification by its event, which the producer and the event
// identifier name, or ErrNotFound. It only reads.
func ShowEvent(ctx context.Context, ledger Ledger, producer, eventID string) (Notification, error) {
	return ledger.NotificationOfEvent(ctx, producer, eventID)
}

// List is notifications list: the notification deliveries of the recipient, a principal or an
// invitation, newest notification first. It only reads.
func List(ctx context.Context, ledger Ledger, recipient string) ([]Listed, error) {
	return ledger.NotificationsOf(ctx, recipient)
}

// RecoverCommand is the name of notifications recover, which its audit records.
const RecoverCommand = "recover"

// Recover is notifications recover, which an operator runs after a point-in-time restore: it
// records the notification deliveries that may have been sent after the restore point by
// notifications.AfterRestore, with the audit of the operator, the reason and the time. Without its
// audit it records nothing.
func Recover(ctx context.Context, ledger Ledger, operator, reason string) (Recovery, Audit, error) {
	audit := Audit{Operator: operator, Command: RecoverCommand, Arguments: map[string]string{}, Reason: reason, At: time.Now()}
	recovery, err := ledger.Recover(ctx, notifications.AfterRestore(), audit)
	return recovery, audit, err
}

// Audit is the record of an operator command that writes: the operator who ran it, the command and
// its arguments, why, and when. recover has no arguments but the operator and the reason, which the
// audit records apart, so its arguments are empty.
type Audit struct {
	Operator, Command string
	Arguments         map[string]string
	Reason            string
	At                time.Time
}

// Recovery is what notifications recover recorded: each notification delivery, with the state
// that the ledger showed before, and the audit's identifier.
type Recovery struct {
	Recovered []Recovered
	AuditID   int64
}

// Recovered is one notification delivery that notifications recover recorded, with the state that
// the ledger showed before and the state it recorded.
type Recovered struct {
	NotificationDelivery string
	Was, Now             notifications.State
}

// ParseEvent reads an event named as "<producer>/<event id>". The producer may hold a slash, as a
// CloudEvents source may, and the event identifier is what follows the last one.
func ParseEvent(s string) (producer, eventID string, err error) {
	i := strings.LastIndex(s, "/")
	if i <= 0 || i == len(s)-1 {
		return "", "", fmt.Errorf("%q names no event: give <producer>/<event id>", s)
	}
	return s[:i], s[i+1:], nil
}
