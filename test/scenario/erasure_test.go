//go:build scenario

package scenario

import (
	"testing"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	identity "github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/events/gen"
)

const (
	// principalTopic is the topic of Identity's principal family, and identityProducer the
	// producer's slug, its ce_source.
	principalTopic   = "identity.principal"
	identityProducer = "identity"
	// principalsGroup is the consumer group of Notifications' subscription "principals".
	principalsGroup = "notifications.principals"
)

// newPrincipal is the identifier of a new principal.
func newPrincipal() string {
	principal := "principal-" + uuid.NewString()
	learnIdentifier("principal identifier", principal)
	return principal
}

// principalEvent is an event of the principal family about the principal, as Identity's relay
// publishes it, keyed by the principal, with a ce_id of its own.
func principalEvent(principal string, message proto.Message) event {
	return event{topic: principalTopic, key: principal, message: message, source: identityProducer, id: uuid.NewString()}
}

// erased is a PrincipalErased of the principal.
func erased(principal string) event {
	return principalEvent(principal, &identity.PrincipalErased{PrincipalId: principal, AuthorityVersion: 2, Revision: 3})
}

// sessionEnded is a SessionEnded of the principal, which Notifications skips. A scenario publishes
// one after the events it waits for: the principal's events keep their order on one partition, so
// once it is skipped, they were consumed.
func sessionEnded(principal string) event {
	return principalEvent(principal, &identity.SessionEnded{PrincipalId: principal, AuthorityVersion: 1, Revision: 2, SessionId: "session-" + uuid.NewString()})
}

// startErasureInstance starts an instance with the settings, and waits until it holds the
// partitions of the principal topic, as startInvitationInstance does for the organization topic.
func startErasureInstance(t *testing.T, s settings) *instance {
	t.Helper()
	createTopic(t, principalTopic, 3)
	n := start(t, s)
	n.ready(t)
	waitGroupOf(t, principalsGroup, principalTopic, "Stable", 1)
	return n
}

// The family's four other events are skipped with their inbox markers, so that a repeat of one is
// not even skipped again, and each is counted by its type (ticket T17). PrincipalErased is applied.
func TestIdentitysOtherEventsAreSkipped(t *testing.T) {
	n := startErasureInstance(t, defaults(t))
	principal := newPrincipal()
	others := []event{
		principalEvent(principal, &identity.PrincipalRegistered{PrincipalId: principal, AuthorityVersion: 1, Revision: 1}),
		principalEvent(principal, &identity.PrincipalDisabled{PrincipalId: principal, AuthorityVersion: 2, Revision: 2}),
		principalEvent(principal, &identity.PrincipalEnabled{PrincipalId: principal, AuthorityVersion: 2, Revision: 3}),
		principalEvent(principal, &identity.SessionEnded{PrincipalId: principal, AuthorityVersion: 2, Revision: 4, SessionId: "session-" + uuid.NewString()}),
	}
	erasure := erased(principal)

	publish(t, others...)
	publish(t, others...)
	publish(t, erasure)
	n.waitLogged(t, "an erasure was applied", "event_id", erasure.id)

	for _, e := range others {
		eventType := string(proto.MessageName(e.message))
		if lines := n.logged(t, "an event was skipped", "event_id", e.id); len(lines) != 1 || lines[0]["event_type"] != eventType {
			t.Errorf("%s was skipped %d times, not once with its type: %v", eventType, len(lines), lines)
		}
		n.notLogged(t, "an erasure was applied", "event_id", e.id)
		n.reports(t, "after the skipped events", map[string]float64{skippedEvents + `{event_type="` + eventType + `"}`: 1})
	}
	n.notLogged(t, "an event was skipped", "event_id", erasure.id)
}

// A PrincipalErased delivered twice is applied once: the inbox drops the repeated ce_id. Once the
// inbox has forgotten it, as its purge does after 8 days, a replay through Event Center is applied
// again, and the subscription goes on. The principal has no notification delivery here, so the
// scenario shows nothing about the rows that a repeat leaves.
func TestARepeatedErasureIsDroppedAndAReplayedOneAppliedAgain(t *testing.T) {
	s := defaults(t)
	n := startErasureInstance(t, s)
	principal := newPrincipal()
	erasure := erased(principal)

	publish(t, erasure, erasure)
	later := sessionEnded(principal)
	publish(t, later)
	n.waitLogged(t, "an event was skipped", "event_id", later.id)
	if lines := n.logged(t, "an erasure was applied", "event_id", erasure.id); len(lines) != 1 {
		t.Errorf("the repeated erasure was applied %d times, not once", len(lines))
	}

	forgottenByTheInbox(t, s, erasure)
	publish(t, erasure)
	n.waitLoggedTimes(t, 2, "an erasure was applied", "event_id", erasure.id)
	afterwards := sessionEnded(principal)
	publish(t, afterwards)
	n.waitLogged(t, "an event was skipped", "event_id", afterwards.id)
}

// After the database is restored from a copy taken before an erasure, the next instance reads the
// principal topic again from the position that the restored database records, not from the offset
// that the consumer group committed to Kafka past the erasure, and so applies the erasure again at
// start. It does not read again the event that the restored database had consumed, which the inbox
// is staged to have forgotten, so that reading it again would be logged. The subscription's lag
// then reaches zero, which the procedure after a restore waits for (ticket T17). The scenario does
// not assert the rows that the erasure erases again, since the principal has no notification
// delivery here.
func TestARestoreAppliesAnErasureAgain(t *testing.T) {
	s := defaults(t)
	n := startErasureInstance(t, s)
	principal := newPrincipal()
	// The inbox commits an event's marker and position before the offset, so once the offset is
	// past it, the copy holds them.
	before := sessionEnded(principal)
	beforeRecord := publish(t, before)[0]
	n.waitLogged(t, "an event was skipped", "event_id", before.id)
	waitCommittedPastIn(t, principalsGroup, beforeRecord, "the event before the restore point")

	restorePoint := backUp(t, s)
	erasure := erased(principal)
	erasureRecord := publish(t, erasure)[0]
	n.waitLogged(t, "an erasure was applied", "event_id", erasure.id)
	waitCommittedPastIn(t, principalsGroup, erasureRecord, "the erasure")
	stopInstance(t, n)
	restore(t, s, restorePoint)
	forgottenByTheInbox(t, s, before)

	next := startErasureInstance(t, s)
	next.waitLogged(t, "an erasure was applied", "event_id", erasure.id)
	next.notLogged(t, "an event was skipped", "event_id", before.id)
	afterwards := sessionEnded(principal)
	publish(t, afterwards)
	next.waitLogged(t, "an event was skipped", "event_id", afterwards.id)
	if lines := next.logged(t, "an erasure was applied", "event_id", erasure.id); len(lines) != 1 {
		t.Errorf("the restored instance applied the erasure %d times, not once", len(lines))
	}
	// The procedure after a restore reopens sending once this lag is zero (design, section 10).
	next.reports(t, "after the restored instance caught up", map[string]float64{
		consumerLag + `{messaging_consumer_group_name="` + principalsGroup + `"}`: 0,
	})
}
