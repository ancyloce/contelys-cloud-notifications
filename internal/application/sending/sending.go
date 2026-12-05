// Package sending runs the send job of one notification delivery: the check, the claim, the send
// attempt and the record (spec, "Sending"). A run repeats the job, never a send attempt: every run
// reads the notification delivery first and leaves unless it is Ready and due.
package sending

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/ancyloce/contelys-cloud-notifications/internal/application/templates"
	"github.com/ancyloce/contelys-cloud-notifications/internal/domain/notifications"
)

// Queue is the River queue of the send jobs, whose concurrency is send.concurrency.
const Queue = "send"

// Job is the send job of one notification delivery. It carries the delivery's identifier alone.
type Job struct {
	NotificationDelivery string `json:"notification_delivery"`
}

// Kind names the job for River.
func (Job) Kind() string { return "send" }

const (
	// pausedWait is how long a run waits while send.paused is set before it looks again.
	pausedWait = 30 * time.Second
	// recordWait is how long a run waits before it writes again an outcome that it could not write.
	recordWait = time.Second
)

// Pending is a notification delivery with what its notification froze for it.
type Pending struct {
	NotificationDelivery notifications.NotificationDelivery
	Template             notifications.Template
	Variables            map[string]string
	// OpenAttempt is the send attempt without an outcome of a Sending notification delivery.
	OpenAttempt Attempt
}

// Attempt is a send attempt without an outcome: its number, when it started and the Message-ID of
// the message it submits.
type Attempt struct {
	Number    int
	StartedAt time.Time
	MessageID string
}

// ErrNotFound is a notification delivery that the ledger no longer holds.
var ErrNotFound = errors.New("sending: no such notification delivery")

// Store is the ledger of notification deliveries and their send attempts.
type Store interface {
	// Pending reads the notification delivery, or answers ErrNotFound.
	Pending(ctx context.Context, notificationDelivery string) (Pending, error)
	// Settle moves a Ready notification delivery at revision to a final state, and reports false
	// when its revision has moved.
	Settle(ctx context.Context, notificationDelivery string, revision int64, state notifications.State) (bool, error)
	// Claim moves a Ready notification delivery at revision to Sending and opens a send attempt
	// without an outcome, with the Message-ID of the message it submits, in one transaction. It
	// returns the attempt's number, and false when the revision has moved.
	Claim(ctx context.Context, notificationDelivery string, revision int64, at time.Time, messageID string) (int, bool, error)
	// Record writes the outcome of the send attempt and the notification delivery's new state and
	// due time, in one transaction, and returns the state it stored: notifications.Recorded of state,
	// when notifications.Recordable lets the attempt take the outcome, and no state otherwise.
	Record(ctx context.Context, notificationDelivery string, attempt int, at time.Time, s notifications.Submission, state notifications.State, next time.Time) (notifications.State, error)
}

// Invitations is Organization Access's invitation lookup, as acceptance.Invitations states it.
type Invitations interface {
	LookUp(ctx context.Context, invitation string) (notifications.InvitationLookup, error)
}

// Email is one rendered message for one recipient, with the Message-ID that its send attempt keeps.
type Email struct {
	To, MessageID string
	templates.Message
}

// Mailer is the mail module: it submits one message to one envelope recipient and classifies what
// the mail server answered.
type Mailer interface {
	// MessageID returns a new Message-ID for the message of one send attempt.
	MessageID() string
	Send(ctx context.Context, e Email) notifications.Submission
}

// Settings are the configuration that a run reads when it starts, so that a live change applies to
// the next run.
type Settings struct {
	// EmailEnabled is email.enabled, and Paused send.paused.
	EmailEnabled, Paused bool
	Backoff              notifications.Backoff
	// SendDeadline is the longest that one send attempt talks to the mail server. A send attempt
	// older than that, which a run finds without an outcome, was left by a run that stopped.
	SendDeadline time.Duration
	// LinksBase is links.base, the authoring app under which every link points.
	LinksBase string
}

// Signals count what the runs do, for Notifications' signals (design, section 10). Their labels
// are the template, the reason, the outcome and the SMTP phase, never a recipient or an address.
type Signals struct {
	// RenderRefused counts a refused render by its template and reason.
	RenderRefused func(ctx context.Context, template string, reason templates.RefusalReason)
	// AttemptRecorded counts a send attempt whose outcome a run recorded, by the outcome and the
	// SMTP phase that it reached, notifications.NoPhase for an attempt that a stopped run left.
	AttemptRecorded func(ctx context.Context, outcome notifications.Outcome, phase notifications.Phase)
}

// Service sends notification deliveries.
type Service struct {
	store       Store
	invitations Invitations
	mailer      Mailer
	templates   *templates.Catalogue
	settings    func() Settings
	logger      *slog.Logger
	signals     Signals
	now         func() time.Time
}

// New returns the sending of the notification deliveries in store. mailer may be nil while
// email.enabled is false.
func New(store Store, invitations Invitations, mailer Mailer, catalogue *templates.Catalogue, settings func() Settings, logger *slog.Logger,
	signals Signals) *Service {
	return &Service{
		store: store, invitations: invitations, mailer: mailer, templates: catalogue, settings: settings,
		logger: logger, signals: signals, now: time.Now,
	}
}

// Send runs one send job of the notification delivery. It returns how long the job waits before
// it runs again, or zero when the job is done. An error makes River run the job again later,
// without a claim.
func (s *Service) Send(ctx context.Context, notificationDelivery string) (time.Duration, error) {
	p, err := s.store.Pending(ctx, notificationDelivery)
	if errors.Is(err, ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("sending: %w", err)
	}
	d := p.NotificationDelivery
	settings := s.settings()
	now := s.now()
	if d.State == notifications.Sending {
		return 0, s.rescue(ctx, d, p.OpenAttempt, settings, now)
	}
	if d.State != notifications.Ready {
		return 0, nil
	}
	if !now.Before(d.ExpiresAt) || !settings.EmailEnabled {
		return 0, s.settle(ctx, d, notifications.Expired)
	}
	if now.Before(d.NextAttemptAt) {
		return d.NextAttemptAt.Sub(now), nil
	}
	if settings.Paused {
		return pausedWait, nil
	}

	// The check, outside any transaction: the recipient may still receive the email.
	may, err := s.mayReceive(ctx, d.Recipient)
	if err != nil {
		return 0, err
	}
	if !may {
		return 0, s.settle(ctx, d, notifications.Suppressed)
	}
	message, err := s.templates.Render(p.Template, p.Variables, d.Recipient.ID, settings.LinksBase)
	if reason := templates.Reason(err); reason != "" {
		// The same image refuses the same render every time, so the notification delivery is not
		// claimed and waits, Ready, until its expiry, when the run records it Expired.
		s.signals.RenderRefused(ctx, p.Template.Key, reason)
		s.logger.WarnContext(ctx, "a render was refused", "notification_delivery", d.ID, "template", p.Template.Key,
			"template_version", p.Template.Version, "reason", string(reason))
		return d.ExpiresAt.Sub(now), nil
	}
	if err != nil {
		return 0, fmt.Errorf("sending: notification delivery %s: %w", d.ID, err)
	}

	messageID := s.mailer.MessageID()
	attempt, claimed, err := s.store.Claim(ctx, d.ID, d.Revision, s.now(), messageID)
	if err != nil {
		return 0, fmt.Errorf("sending: %w", err)
	}
	if !claimed {
		return 0, nil // another run got there first
	}
	submission := s.mailer.Send(ctx, Email{To: d.Address, MessageID: messageID, Message: message})
	state, wait := notifications.After(submission.Outcome, attempt, settings.Backoff)
	return s.record(ctx, d.ID, attempt, submission, state, wait)
}

// rescue ends a run that finds the notification delivery Sending. A send attempt that a stopped run
// abandoned is recorded uncertain, and nothing is sent. A younger one belongs to a run still in
// progress, and this run leaves.
func (s *Service) rescue(ctx context.Context, d notifications.NotificationDelivery, open Attempt, settings Settings, now time.Time) error {
	if !notifications.Abandoned(open.StartedAt, now, settings.SendDeadline) {
		return nil
	}
	submission := notifications.Submission{Outcome: notifications.OutcomeUncertain, Phase: notifications.NoPhase, MessageID: open.MessageID}
	state, wait := notifications.After(submission.Outcome, open.Number, settings.Backoff)
	_, err := s.record(ctx, d.ID, open.Number, submission, state, wait)
	return err
}

// mayReceive looks up whether the recipient may still receive the email.
func (s *Service) mayReceive(ctx context.Context, recipient notifications.Recipient) (bool, error) {
	if recipient.Kind != notifications.Invitation {
		return false, fmt.Errorf("sending: no check for a recipient of kind %s", recipient.Kind)
	}
	lookup, err := s.invitations.LookUp(ctx, recipient.ID)
	if errors.Is(err, notifications.ErrUnknownRecipient) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("sending: %w", err)
	}
	return lookup.Valid, nil
}

// settle records a final state of a Ready notification delivery, unless another run moved it.
func (s *Service) settle(ctx context.Context, d notifications.NotificationDelivery, state notifications.State) error {
	settled, err := s.store.Settle(ctx, d.ID, d.Revision, state)
	if err != nil {
		return fmt.Errorf("sending: %w", err)
	}
	if settled {
		s.logger.InfoContext(ctx, "a notification delivery was settled", "notification_delivery", d.ID, "state", string(state))
	}
	return nil
}

// record writes the outcome of the send attempt, with the state of the notification delivery and
// how long it waits for its next send attempt, and writes it again until it is written or the run's
// context ends. It never calls the mail server again. It logs the state that it stored, which a
// reply to an attempt already recorded uncertain decides, and returns how long the notification
// delivery waits: no time, unless the stored state is Ready.
func (s *Service) record(ctx context.Context, notificationDelivery string, attempt int, submission notifications.Submission, state notifications.State, wait time.Duration) (time.Duration, error) {
	at := s.now()
	for {
		stored, err := s.store.Record(ctx, notificationDelivery, attempt, at, submission, state, at.Add(wait))
		if err == nil {
			if stored != notifications.Ready {
				wait = 0
			}
			if stored != "" {
				s.signals.AttemptRecorded(ctx, submission.Outcome, submission.Phase)
				s.logger.InfoContext(ctx, "a send attempt was recorded", "notification_delivery", notificationDelivery,
					"attempt", attempt, "outcome", string(submission.Outcome), "smtp_phase", string(submission.Phase),
					"reply_code", submission.ReplyCode, "message_id", submission.MessageID, "state", string(stored),
					"wait", wait.String())
			}
			return wait, nil
		}
		s.logger.WarnContext(ctx, "the outcome of a send attempt waits to be written", "notification_delivery", notificationDelivery,
			"attempt", attempt, "error", err)
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("sending: the outcome of attempt %d of %s was not written: %w", attempt, notificationDelivery, err)
		case <-time.After(recordWait):
		}
	}
}
