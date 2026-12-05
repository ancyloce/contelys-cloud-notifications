//go:build scenario

package scenario

import (
	"testing"
	"time"
)

// The scenarios observe Notifications through its logs, Mailpit, Kafka and the fakes, never
// through a table (spec, "Testing Decisions"). These statements only stage what a scenario cannot
// wait for or cause otherwise: time that passes, and a database that refuses a write (Notifications
// ADR 0003, proposed). Each runs in the scenario's database as its owner.

// stage runs statement until it changes a row. The log names a notification delivery a moment
// before its transaction commits, and a send job is snoozed a moment after its run logs, so a
// statement that follows a log line can find nothing to change yet.
func stage(t *testing.T, s settings, statement string, args ...any) {
	t.Helper()
	poll(t, observeFor, 200*time.Millisecond, func() (int64, bool) {
		changed := admin(t, s.database(), statement, args...)
		return changed, changed > 0
	}, func(int64) string { return "nothing to stage for " + statement })
}

// expireNow stages the expiry of the notification delivery as passed, and makes its send job due at
// once, as it is when the expiry comes.
func expireNow(t *testing.T, s settings, notificationDelivery string) {
	t.Helper()
	stage(t, s, "UPDATE notification_delivery SET expires_at = now() - interval '1 second' WHERE id = $1", notificationDelivery)
	runNow(t, s, notificationDelivery)
}

// runNow makes the waiting send job of the notification delivery due at once.
func runNow(t *testing.T, s settings, notificationDelivery string) {
	t.Helper()
	stage(t, s, `UPDATE river_job SET state = 'available', scheduled_at = now()
		WHERE kind = 'send' AND args->>'notification_delivery' = $1 AND state IN ('scheduled', 'retryable')`, notificationDelivery)
}

// runWaiting makes the send job of the notification delivery due at once if it waits for its due
// time, and leaves it as it is if a run has completed it: either way it has run, or runs at once.
// A job that a run holds is staged once the run has ended.
func runWaiting(t *testing.T, s settings, notificationDelivery string) {
	t.Helper()
	stage(t, s, `UPDATE river_job
		SET state = CASE WHEN state = 'completed' THEN state ELSE 'available' END,
			scheduled_at = CASE WHEN state = 'completed' THEN scheduled_at ELSE now() END
		WHERE kind = 'send' AND args->>'notification_delivery' = $1 AND state IN ('scheduled', 'retryable', 'completed')`,
		notificationDelivery)
}

// runAgain makes the finished send job of the notification delivery run once more, as a repeated
// run of the job does.
func runAgain(t *testing.T, s settings, notificationDelivery string) {
	t.Helper()
	stage(t, s, `UPDATE river_job SET state = 'available', scheduled_at = now(), finalized_at = NULL
		WHERE kind = 'send' AND args->>'notification_delivery' = $1 AND state = 'completed'`, notificationDelivery)
}

// outliveRescueTime stages the running send job of the notification delivery as an hour old, older
// than the rescue time of any configuration, so that River rescues it.
func outliveRescueTime(t *testing.T, s settings, notificationDelivery string) {
	t.Helper()
	stage(t, s, `UPDATE river_job SET attempted_at = attempted_at - interval '1 hour'
		WHERE kind = 'send' AND args->>'notification_delivery' = $1 AND state = 'running'`, notificationDelivery)
}

// outliveSendDeadline stages the open send attempt of the notification delivery as an hour old,
// older than the send deadline of any configuration.
func outliveSendDeadline(t *testing.T, s settings, notificationDelivery string) {
	t.Helper()
	stage(t, s, `UPDATE send_attempt SET started_at = started_at - interval '1 hour'
		WHERE notification_delivery_id = $1 AND outcome IS NULL`, notificationDelivery)
}

// refuseOutcomes makes the database refuse to write the outcome of any send attempt, until the
// returned function is called.
func refuseOutcomes(t *testing.T, s settings) (accept func()) {
	t.Helper()
	admin(t, s.database(), `CREATE FUNCTION scenario_refuse_outcome() RETURNS trigger LANGUAGE plpgsql
		AS $$ BEGIN RAISE EXCEPTION 'scenario: the outcome cannot be written'; END $$`)
	admin(t, s.database(), `CREATE TRIGGER scenario_refuse_outcome BEFORE UPDATE ON send_attempt
		FOR EACH ROW EXECUTE FUNCTION scenario_refuse_outcome()`)
	return func() {
		admin(t, s.database(), "DROP TRIGGER scenario_refuse_outcome ON send_attempt")
	}
}

// refuseAcceptance makes the database refuse every acceptance transaction, which inserts a
// notification delivery, until the returned function is called. The constraint's error names the
// notification delivery's address, as an error from outside Notifications may carry personal data.
func refuseAcceptance(t *testing.T, s settings) (accept func()) {
	t.Helper()
	admin(t, s.database(), `CREATE FUNCTION scenario_refuse_acceptance(address text) RETURNS boolean LANGUAGE plpgsql
		AS $$ BEGIN RAISE EXCEPTION 'scenario: no notification delivery to %', address; END $$`)
	admin(t, s.database(), `ALTER TABLE notification_delivery ADD CONSTRAINT scenario_refuse_acceptance
		CHECK (scenario_refuse_acceptance(address)) NOT VALID`)
	return func() {
		admin(t, s.database(), "ALTER TABLE notification_delivery DROP CONSTRAINT scenario_refuse_acceptance")
		admin(t, s.database(), "DROP FUNCTION scenario_refuse_acceptance(text)")
	}
}

// rescueNow makes the running send job of the notification delivery, which a stopped instance or a
// restore left, due at once, as River's rescue makes it once the rescue time has passed.
func rescueNow(t *testing.T, s settings, notificationDelivery string) {
	t.Helper()
	stage(t, s, `UPDATE river_job SET state = 'available', scheduled_at = now()
		WHERE kind = 'send' AND args->>'notification_delivery' = $1 AND state = 'running'`, notificationDelivery)
}

// refuseAudit makes the database refuse the audit of every operator command, until the returned
// function is called.
func refuseAudit(t *testing.T, s settings) (accept func()) {
	t.Helper()
	admin(t, s.database(), `CREATE FUNCTION scenario_refuse_audit() RETURNS trigger LANGUAGE plpgsql
		AS $$ BEGIN RAISE EXCEPTION 'scenario: the audit cannot be written'; END $$`)
	admin(t, s.database(), `CREATE TRIGGER scenario_refuse_audit BEFORE INSERT ON audit
		FOR EACH ROW EXECUTE FUNCTION scenario_refuse_audit()`)
	return func() {
		admin(t, s.database(), "DROP TRIGGER scenario_refuse_audit ON audit")
	}
}

// acceptedAgo stages the notification as accepted the time ago.
func acceptedAgo(t *testing.T, s settings, notification string, ago time.Duration) {
	t.Helper()
	stage(t, s, "UPDATE notification SET accepted_at = now() - make_interval(secs => $2) WHERE id = $1",
		notification, ago.Seconds())
}

// settledAgo stages each notification delivery of the notification as having reached its final
// state the time ago.
func settledAgo(t *testing.T, s settings, notification string, ago time.Duration) {
	t.Helper()
	stage(t, s, `UPDATE notification_delivery SET final_at = now() - make_interval(secs => $2)
		WHERE notification_id = $1 AND final_at IS NOT NULL`, notification, ago.Seconds())
}

// forgottenByTheInbox stages the inbox as having forgotten the event, as its purge does once the
// inbox's retention of 8 days has passed (ADR 0029).
func forgottenByTheInbox(t *testing.T, s settings, e event) {
	t.Helper()
	stage(t, s, "DELETE FROM inbox WHERE source = $1 AND event_id = $2", e.source, e.id)
}
