//go:build scenario

package scenario

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go/exec"
)

// backup is a copy of a scenario's database at one point in time, kept in PostgreSQL's container,
// from which restore stages a point-in-time restore (Notifications ADR 0002, "Test seams").
type backup string

// backUp copies the scenario's database while its instances run, as a consistent snapshot.
func backUp(t *testing.T, s settings) backup {
	t.Helper()
	b := backup("/tmp/" + s.database() + "-" + uuid.NewString() + ".dump")
	inPostgres(t, "pg_dump", "-U", databaseUser, "-Fc", "-f", string(b), s.database())
	return b
}

// restore replaces the scenario's database with the backup, while Kafka keeps its records and the
// consumer groups their offsets. The instances on the database must have stopped.
func restore(t *testing.T, s settings, b backup) {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, env.admin)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	for _, statement := range []string{"DROP DATABASE " + s.database() + " WITH (FORCE)", "CREATE DATABASE " + s.database()} {
		if _, err := conn.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	inPostgres(t, "pg_restore", "-U", databaseUser, "-d", s.database(), string(b))
}

// inPostgres runs a command of PostgreSQL's container and fails the scenario unless it exits 0.
func inPostgres(t *testing.T, args ...string) {
	t.Helper()
	code, output, err := env.postgres.Exec(context.Background(), args, exec.Multiplexed())
	if err != nil {
		t.Fatalf("%v: %v", args, err)
	}
	written, _ := io.ReadAll(output)
	if code != 0 {
		t.Fatalf("%v exited %d:\n%s", args, code, written)
	}
}

// The operator and the reason that the scenarios give notifications recover.
const (
	operator = "Ada Operator"
	reason   = "the database was restored to 09:00"
)

// N16: the database is restored to a point before a send attempt. As the procedure of issue 55 has
// it, sending stays paused while the instance starts and consumes until its subscriptions have
// caught up, among them an InvitationIssued that the producer's restored outbox publishes again
// under its identifier. notifications recover then records every notification delivery that is
// READY or SENDING as UNCERTAIN: the one that the restored database shows READY, the one it shows
// SENDING, and the republished event's. No email is sent again once sending resumes, a notification
// delivery that the restored database shows ACCEPTED keeps its state, and Kafka does not deliver
// the record of the event that Notifications accepted after the restore point again.
func TestARestoreBeforeASendAttemptSendsNothingAgain(t *testing.T) {
	s := defaults(t)
	n, edge, accepted := sendingScenario(t, s)
	// The notification deliveries by the state that the restored database shows them in.
	restored := map[string]string{}
	acceptedEvent, _ := sent(t, n, edge, accepted)
	restored["ACCEPTED"] = n.notificationDeliveryOf(t, acceptedEvent)

	// A send attempt in progress at the restore point: Mailpit holds its content, and the proxy its
	// final reply.
	sending := accepted.to()
	edge.organizationAccess.Know(sending.id, valid(sending.address))
	held := withholdUntilReleased(t)
	env.smtpProxy.serveNext(t, smtpSession{withhold: held})
	issued := sending.issued()
	publish(t, issued)
	restored["SENDING"] = n.notificationDeliveryOf(t, issued)
	held.waitReceived(t)

	// A notification delivery that waits, READY, at the restore point.
	applyLive(t, n, s.set("send.paused", true))
	ready := accepted.to()
	edge.organizationAccess.Know(ready.id, valid(ready.address))
	issued = ready.issued()
	publish(t, issued)
	restored["READY"] = n.notificationDeliveryOf(t, issued)

	restorePoint := backUp(t, s)

	// After the restore point, both are sent, and a later invitation is accepted and sent.
	held.releaseWith("")
	n.recorded(t, restored["SENDING"], 1)
	resume(t, n, s)
	n.recorded(t, restored["READY"], 1)
	later := accepted.to()
	edge.organizationAccess.Know(later.id, valid(later.address))
	laterEvent := later.issued()
	laterRecord := publish(t, laterEvent)[0]
	n.recorded(t, n.notificationDeliveryOf(t, laterEvent), 1)
	poll(t, observeFor, 200*time.Millisecond, func() (int64, bool) {
		committed := committedOffset(t, laterRecord)
		return committed, committed > laterRecord.Offset
	}, func(committed int64) string {
		return fmt.Sprintf("the offset after the later invitation was never committed: %d", committed)
	})
	for _, i := range []invited{accepted, sending, ready, later} {
		waitMessagesTo(t, i.address, 1)
	}

	notifications := map[string]string{}
	for state, notificationDelivery := range restored {
		notifications[state] = n.notificationWith(t, notificationDelivery)
	}
	stopInstance(t, n)
	restore(t, s, restorePoint)

	// The instance starts with sending paused, and the producer's outbox, restored to the same point,
	// publishes the later invitation's event again under its identifier. The instance accepts it,
	// because the restored database does not know it, and commits its offset: its lag is zero.
	next := startBehind(t, s.set("send.paused", true), edge)
	republishedRecord := publish(t, laterEvent)[0]
	republished := next.notificationDeliveryOf(t, laterEvent)
	poll(t, observeFor, 200*time.Millisecond, func() (int64, bool) {
		committed := committedOffset(t, republishedRecord)
		return committed, committed > republishedRecord.Offset
	}, func(committed int64) string {
		return fmt.Sprintf("the offset after the republished invitation was never committed: %d", committed)
	})

	code, output := command(t, s, "recover", "-operator", operator, "-reason", reason)
	if code != 0 {
		t.Fatalf("notifications recover exited %d:\n%s", code, output)
	}
	for notificationDelivery, state := range map[string]string{restored["SENDING"]: "SENDING", restored["READY"]: "READY", republished: "READY"} {
		if !strings.Contains(output, notificationDelivery+": "+state) {
			t.Errorf("notifications recover does not name the %s notification delivery %s:\n%s", state, notificationDelivery, output)
		}
	}
	if strings.Contains(output, restored["ACCEPTED"]) {
		t.Errorf("notifications recover names the ACCEPTED notification delivery %s:\n%s", restored["ACCEPTED"], output)
	}

	// Sending resumes, and every send job runs: each waiting one has completed or is due, and the one
	// that the restore interrupted is rescued.
	resume(t, next, s)
	runWaiting(t, s, restored["READY"])
	runWaiting(t, s, republished)
	rescueNow(t, s, restored["SENDING"])
	sentAfter(t, next, edge, accepted.organization)
	for _, notificationDelivery := range []string{restored["SENDING"], restored["READY"], republished} {
		next.notLogged(t, "a send attempt was recorded", "notification_delivery", notificationDelivery)
	}
	// Kafka kept the committed offsets: the record that Notifications accepted before the restore is
	// not read again, so the republished one is no repeat of it.
	next.notLogged(t, "an event was a repeat", "event_id", laterEvent.id)
	for _, i := range []invited{accepted, sending, ready, later} {
		if got := len(messagesTo(t, i.address)); got != 1 {
			t.Errorf("%s received %d emails, not one", i.address, got)
		}
	}

	for state, want := range map[string]string{"ACCEPTED": "ACCEPTED", "SENDING": "UNCERTAIN", "READY": "UNCERTAIN"} {
		if got := values(shown(t, s, notifications[state]), "state"); !slices.Equal(got, []string{want}) {
			t.Errorf("the notification delivery that the restore point shows %s shows the states %v, not %s", state, got, want)
		}
	}
	if got := values(shown(t, s, "-event", organizationAccess+"/"+laterEvent.id), "state"); !slices.Equal(got, []string{"UNCERTAIN"}) {
		t.Errorf("the republished invitation's notification delivery shows the states %v, not UNCERTAIN", got)
	}
	// The send attempt that the restore interrupted ends uncertain, with the Message-ID of the
	// message that Mailpit holds.
	attempts := attemptsShown(shown(t, s, notifications["SENDING"]))
	want := shownAttempt{"UNCERTAIN", "-", "-", strings.Trim(messagesTo(t, sending.address)[0].MessageID, "<>")}
	if len(attempts) != 1 || attempts[0] != want {
		t.Errorf("the interrupted send attempt shows %+v, not %+v", attempts, want)
	}
}

// notifications recover requires the operator's name and the reason. It records a notification
// delivery UNCERTAIN only together with its audit, and prints the audit: while the database refuses
// the audit, it records nothing and exits 1.
func TestARecoveryIsRecordedWithItsAudit(t *testing.T) {
	s := defaults(t)
	n, _, _, ready := pausedScenario(t, s)
	notification := n.notificationWith(t, ready)

	if code, output := command(t, s, "recover"); code != 2 || !strings.Contains(output, "-operator") || !strings.Contains(output, "-reason") {
		t.Errorf("notifications recover without its operator and reason exited %d, not 2:\n%s", code, output)
	}
	accept := refuseAudit(t, s)
	if code, output := command(t, s, "recover", "-operator", operator, "-reason", reason); code != 1 {
		t.Errorf("notifications recover without its audit exited %d, not 1:\n%s", code, output)
	}
	if got := values(shown(t, s, notification), "state"); !slices.Equal(got, []string{"READY"}) {
		t.Errorf("a recovery without its audit left the states %v, not READY", got)
	}

	accept()
	code, output := command(t, s, "recover", "-operator", operator, "-reason", reason)
	if code != 0 || !strings.Contains(output, ready) {
		t.Fatalf("notifications recover exited %d, and was to name %s:\n%s", code, ready, output)
	}
	audit := values(output, "audit")
	if len(audit) != 1 || !strings.Contains(audit[0], operator) || !strings.Contains(audit[0], reason) {
		t.Errorf("notifications recover printed the audit %q, which was to name %q and %q:\n%s", audit, operator, reason, output)
	}
	if got := values(shown(t, s, notification), "state"); !slices.Equal(got, []string{"UNCERTAIN"}) {
		t.Errorf("the recovered notification delivery shows the states %v, not UNCERTAIN", got)
	}
}
