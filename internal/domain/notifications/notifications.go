// Package notifications is Notifications' domain: notifications, their notification deliveries and
// send attempts, the states of a notification delivery and the rules between them (spec, "States of
// a notification delivery" and "Sending").
package notifications

import (
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"time"
)

// State is the state of a notification delivery.
type State string

const (
	// Ready waits for a send attempt at its due time.
	Ready State = "READY"
	// Sending has a send attempt in progress.
	Sending State = "SENDING"
	// Accepted is final: the mail server accepted the message with its final reply after the content.
	Accepted State = "ACCEPTED"
	// Refused is final: the mail server refused permanently, or the attempts ran out.
	Refused State = "REFUSED"
	// Uncertain is an uncertain send: a send attempt ended without a reply that decides it.
	Uncertain State = "UNCERTAIN"
	// Suppressed is final: the recipient may not receive the email.
	Suppressed State = "SUPPRESSED"
	// Expired is final: its expiry passed before a send attempt began, or email is switched off.
	Expired State = "EXPIRED"
)

// States are the states of a notification delivery, in the order above.
var States = []State{Ready, Sending, Accepted, Refused, Uncertain, Suppressed, Expired}

// Restore is what notifications recover records after a point-in-time restore: every notification
// delivery in one of the states From takes the state To, and its open send attempt the outcome.
type Restore struct {
	From    []State
	To      State
	Outcome Outcome
}

// AfterRestore is the rule of notifications recover. A notification delivery that the restored
// ledger shows Ready or Sending may already have been sent after the restore point, and a missing
// row is no proof that nothing was: it is recorded Uncertain, with its open send attempt uncertain,
// and never sent again (spec, "Deployment and operations").
func AfterRestore() Restore {
	return Restore{From: []State{Ready, Sending}, To: Uncertain, Outcome: OutcomeUncertain}
}

// Erasure is the erasure of a recipient from Notifications' ledger: the address of each of the
// recipient's notification deliveries is deleted, with the reply texts of its send attempts, in
// which a mail server may repeat the address, and each one in the state From takes the state To.
type Erasure struct {
	Recipient Recipient
	From, To  State
}

// ErasureOf is the erasure of an erased principal (spec, "Accepting an event"). A notification
// delivery still Ready is recorded Suppressed, so that its send job sends nothing to the principal.
// One that is Sending keeps its state, and its send attempt ends as the sending rules give.
func ErasureOf(principal string) Erasure {
	return Erasure{Recipient: Recipient{Kind: Principal, ID: principal}, From: Ready, To: Suppressed}
}

// RecipientKind says what a recipient's identifier names.
type RecipientKind string

const (
	// Principal is a principal of Identity, whose address Identity's lookup answers.
	Principal RecipientKind = "PRINCIPAL"
	// Invitation is an invitation of Organization Access, whose address its invitation lookup answers.
	Invitation RecipientKind = "INVITATION"
)

// Recipient is who a notification delivery is for, by the identifier that its owner gives it.
type Recipient struct {
	Kind RecipientKind
	ID   string
}

// Template names the template version and locale that a notification froze, with the digest of
// its files.
type Template struct {
	Key     string
	Version int
	Locale  string
	Digest  string
}

// Notification is what Notifications made of one event: the event's identity, the template and the
// variables it froze, and one notification delivery for each recipient.
type Notification struct {
	ID string
	// Producer is the event's ce_source, and EventID its ce_id, which together identify it.
	Producer, EventID, EventType string
	Template                     Template
	// Variables are the values that the template allows, frozen when the event was accepted.
	Variables              map[string]string
	AcceptedAt             time.Time
	NotificationDeliveries []NotificationDelivery
}

// NotificationDelivery is one recipient of a notification on the email channel.
type NotificationDelivery struct {
	ID        string
	Recipient Recipient
	// Address is frozen when the event is accepted and never replaced. A delivery that may not be
	// sent keeps none.
	Address  string
	State    State
	Revision int64
	// NextAttemptAt is when the next send attempt is due, and ExpiresAt when the delivery may no
	// longer be sent.
	NextAttemptAt, ExpiresAt time.Time
}

// InvitationLookup is what Organization Access answers for an invitation: the invited person's
// address, whether the invitation is still pending and unexpired, the organization's name and the
// role offered.
type InvitationLookup struct {
	Address          string
	Valid            bool
	OrganizationName string
	Role             string
}

// ErrUnknownRecipient is a recipient that its owner does not know, such as an invitation that the
// invitation lookup answers with 404. It may not receive the email.
var ErrUnknownRecipient = errors.New("the recipient is unknown to its owner")

// Outcome is what one send attempt came to. The mail module alone classifies what the mail server
// answered, and a send attempt that a stopped run abandoned is uncertain.
type Outcome string

const (
	// OutcomeAccepted is the final 250 after the content.
	OutcomeAccepted Outcome = "ACCEPTED"
	// OutcomeRefusedTemporarily is no connection, a refusal before the content was sent, or a 4xx
	// reply to the content.
	OutcomeRefusedTemporarily Outcome = "REFUSED_TEMPORARILY"
	// OutcomeRefusedPermanently is a 5xx reply at any point.
	OutcomeRefusedPermanently Outcome = "REFUSED_PERMANENTLY"
	// OutcomeUncertain is a timeout or a disconnect after the content was sent, before a final reply.
	OutcomeUncertain Outcome = "UNCERTAIN"
)

// Phase is the SMTP phase that a send attempt reached. The mail module alone tells which one, and
// a send attempt that a stopped run abandoned reached none that anyone knows.
type Phase string

// The SMTP phases that a send attempt records as the one it reached.
const (
	// NoPhase is the phase of a send attempt that a stopped run abandoned: only that run knew how
	// far it got.
	NoPhase Phase = ""
	// PhaseMessage is the composing of the message, which no mail server saw when it failed.
	PhaseMessage Phase = "message"
	// PhaseConnect is the connection, with its TLS and the mail server's greeting, and the check of
	// the connection before the envelope.
	PhaseConnect Phase = "connect"
	// PhaseAuth is the AUTH after TLS, whose refusal is temporary whatever its reply (design,
	// section 05): the credential is the configuration's fault, and the message never reached the
	// server.
	PhaseAuth Phase = "auth"
	// PhaseMail is the MAIL FROM of the envelope's sender.
	PhaseMail Phase = "mail"
	// PhaseRcpt is the RCPT TO of the envelope's recipient.
	PhaseRcpt Phase = "rcpt"
	// PhaseData is the DATA command, before the content.
	PhaseData Phase = "data"
	// PhaseContent is the writing of the content, before its final dot.
	PhaseContent Phase = "content"
	// PhaseEndOfData is the final reply after the content, which alone decides acceptance.
	PhaseEndOfData Phase = "end-of-data"
	// PhaseReset is the RSET after an acceptance.
	PhaseReset Phase = "reset"
)

// UncertainPhases are the phases at which a send attempt can be uncertain: the final reply after
// the content, which the mail module waited for in vain, and no phase, for a send attempt that a
// stopped run abandoned.
func UncertainPhases() []Phase {
	return []Phase{PhaseEndOfData, NoPhase}
}

// Submission is the evidence of one send attempt: its outcome, the SMTP phase it reached, the
// reply code and text it received, if any, and the Message-ID of the message.
type Submission struct {
	Outcome   Outcome
	Phase     Phase
	ReplyCode int
	ReplyText string
	MessageID string
}

// Backoff is how often a notification delivery is tried after temporary refusals, and how long it
// waits in between: send.attempts and send.backoff.
type Backoff struct {
	Attempts       int
	First, Longest time.Duration
}

// After is the state of a notification delivery whose attempt-th send attempt ended with outcome,
// and, when it is Ready again, how long it waits before the next send attempt. The waits double
// from backoff.First up to backoff.Longest.
func After(outcome Outcome, attempt int, backoff Backoff) (State, time.Duration) {
	switch outcome {
	case OutcomeAccepted:
		return Accepted, 0
	case OutcomeRefusedTemporarily:
		if attempt >= backoff.Attempts {
			return Refused, 0
		}
		wait := backoff.First
		for i := 1; i < attempt && wait < backoff.Longest; i++ {
			wait *= 2
		}
		return Ready, min(wait, backoff.Longest)
	case OutcomeRefusedPermanently:
		return Refused, 0
	default:
		// Only a reply decides; anything else is never resent.
		return Uncertain, 0
	}
}

// Abandoned reports whether a send attempt that started at started, and that a run finds without an
// outcome at now, was left by a run that stopped: it is older than the send deadline. The run that
// made it may have submitted the message, so it is recorded uncertain and never sent again.
func Abandoned(started, now time.Time, deadline time.Duration) bool {
	return !now.Before(started.Add(deadline))
}

// Recordable reports whether a send attempt whose outcome is current takes outcome. An attempt
// without an outcome takes any. An uncertain one, which a rescued job recorded, takes only a reply
// that the run that was only paused receives after all, which decides it (spec, "Sending").
func Recordable(current, outcome Outcome) bool {
	return current == "" || current == OutcomeUncertain && outcome != OutcomeUncertain
}

// Recorded is the state of a notification delivery in state current whose send attempt records an
// outcome for which After gives state. A Sending one takes state. An Uncertain one takes the
// decision of the reply, Accepted or Refused, but is never Ready again, so it is never sent again.
func Recorded(current, state State) State {
	if current == Uncertain && state == Ready {
		return Refused
	}
	return state
}

// NewID returns a new random identifier, a UUID of version 4.
func NewID() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never fails
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// IsID reports whether s has the form of the identifiers that NewID returns, a UUID in its
// canonical text form, in either case. A string of another form names no notification.
func IsID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, c := range s {
		switch {
		case i == 8 || i == 13 || i == 18 || i == 23:
			if c != '-' {
				return false
			}
		case !strings.ContainsRune("0123456789abcdefABCDEF", c):
			return false
		}
	}
	return true
}
