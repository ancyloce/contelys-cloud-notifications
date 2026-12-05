//go:build scenario

package scenario

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/ancyloce/contelys-cloud-libs-service/inbox"
	"github.com/ancyloce/contelys-cloud-notifications/test/scenario/organizationaccess"
)

// startInvitationInstance starts an instance with the settings behind a new internal listener, and
// waits until it holds the partitions of the organization topic. Readiness does not wait for the
// consumer group, and an instance of an earlier scenario that stopped while it joined the group can
// hold the group up for a while, which the scenario's own deadlines must not pay for.
func startInvitationInstance(t *testing.T, s settings) (*instance, *internalListener) {
	t.Helper()
	createTopic(t, organizationTopic, 3)
	edge := startInternalListener(t)
	n := startBehind(t, s, edge)
	waitGroup(t, "Stable", 1)
	return n, edge
}

// startBehind starts a ready instance with the settings behind the internal listener edge, as an
// instance that replaces a stopped one starts.
func startBehind(t *testing.T, s settings, edge *internalListener) *instance {
	t.Helper()
	n := start(t, s.set("internal.url", edge.url()))
	n.ready(t)
	return n
}

// waitLookups waits until Organization Access has received count lookups of the invitation.
func waitLookups(t *testing.T, edge *internalListener, invitation string, count int) []organizationaccess.Request {
	t.Helper()
	return poll(t, observeFor, 200*time.Millisecond, func() ([]organizationaccess.Request, bool) {
		found := lookups(edge, invitation)
		return found, len(found) >= count
	}, func(last []organizationaccess.Request) string {
		return fmt.Sprintf("Organization Access received %d lookups of %s, not %d", len(last), invitation, count)
	})
}

func lookups(edge *internalListener, invitation string) []organizationaccess.Request {
	var found []organizationaccess.Request
	for _, request := range edge.organizationAccess.Requests() {
		if request.Path == "/internal/v1/invitations/"+invitation {
			found = append(found, request)
		}
	}
	return found
}

// N02: a stop after the acceptance commit and before the offset commit leaves the event to be read
// again, and the next instance finds it a repeat. The stop is staged by rewinding the group's
// offset to the event once the instance has left the group. The next instance reads the partition
// from the event on, so the event after it shows that it passed the event, which it did not accept
// again: the inbox drops a repeat without a log line.
func TestAStopBeforeTheOffsetCommitLeavesARepeat(t *testing.T) {
	s := defaults(t)
	n, edge := startInvitationInstance(t, s)
	invitation := newInvitation()
	edge.organizationAccess.Know(invitation.id, valid(invitation.address))
	issued := invitation.issued()
	record := publish(t, issued)[0]
	n.notificationDeliveryOf(t, issued)
	waitMessagesTo(t, invitation.address, 1)
	stopInstance(t, n)
	rewind(t, record)

	next := startBehind(t, s, edge)
	later := invitation.to()
	edge.organizationAccess.Know(later.id, valid(later.address))
	followed := later.issued()
	after := publish(t, followed)[0]
	next.notificationDeliveryOf(t, followed)
	waitMessagesTo(t, later.address, 1)

	if after.Partition != record.Partition || committedOffset(t, record) <= record.Offset {
		t.Fatalf("the next instance did not read partition %d past the event at offset %d", record.Partition, record.Offset)
	}
	next.notLogged(t, "a notification was accepted", "event_id", issued.id)
	if got := len(messagesTo(t, invitation.address)); got != 1 {
		t.Errorf("the invited person received %d emails, not one", got)
	}
}

// N03: while the acceptance transaction fails, the event is handed over again and nothing of it
// stays: once the transaction can commit, the event is accepted and sends one email, which a
// notification or an inbox marker left behind would have prevented.
func TestAFailedAcceptanceLeavesNothingBehind(t *testing.T) {
	s := defaults(t)
	n, edge := startInvitationInstance(t, s)
	invitation := newInvitation()
	edge.organizationAccess.Know(invitation.id, valid(invitation.address))
	accept := refuseAcceptance(t, s)

	publish(t, invitation.issued())
	n.waitLoggedTimes(t, 2, "a record waits to be handed over again")
	if got := len(messagesTo(t, invitation.address)); got != 0 {
		t.Fatalf("a failed acceptance sent %d emails", got)
	}

	accept()
	waitMessagesTo(t, invitation.address, 1)
	sentAfter(t, n, edge, invitation.organization)
	if got := len(messagesTo(t, invitation.address)); got != 1 {
		t.Errorf("the invited person received %d emails, not one", got)
	}
}

// N04: two consumers accept the same event at once, from two partitions. Organization Access
// receives both lookups and answers them together, so both consumers reach the commit together,
// each with a notification delivery of its own. One commits, and the other finds the inbox marker
// that the first committed, rolls back and treats the event as a repeat, so its notification
// delivery never exists and is never sent. The copy on the third partition is a repeat too. Only
// the consumer that committed reports the acceptance, after its commit (ticket T17, design,
// section 03), so the race reports one acceptance and one send attempt.
func TestTwoConsumersAcceptingOneEventGiveOneEmail(t *testing.T) {
	s := defaults(t)
	first, edge := startInvitationInstance(t, s)
	second := startBehind(t, s, edge)
	waitGroup(t, "Stable", 2)
	invitation := newInvitation()
	edge.organizationAccess.Know(invitation.id, valid(invitation.address))
	edge.organizationAccess.Gather(invitation.id, 2)

	issued := invitation.issued()
	publishToEachPartition(t, issued, 3)
	waitMessagesTo(t, invitation.address, 1)
	later := invitation.to()
	edge.organizationAccess.Know(later.id, valid(later.address))
	publishToEachPartition(t, later.issued(), 3)
	waitMessagesTo(t, later.address, 1)

	if got := len(lookups(edge, invitation.id)); got != 3 {
		t.Errorf("Organization Access received %d lookups of the event, not the two that raced and the check of the one notification delivery sent", got)
	}
	var accepted []logLine
	for _, n := range []*instance{first, second} {
		accepted = append(accepted, n.logged(t, "a notification was accepted", "event_id", issued.id)...)
	}
	if len(accepted) != 1 {
		t.Fatalf("the two consumers reported %d acceptances of the event, not the one that committed: %v", len(accepted), accepted)
	}
	sent := 0
	for _, n := range []*instance{first, second} {
		sent += len(n.logged(t, "a send attempt was recorded", "notification_delivery", fmt.Sprint(accepted[0]["notification_delivery"])))
	}
	if sent != 1 {
		t.Errorf("the notification delivery that committed recorded %d send attempts, not one", sent)
	}
	if got := len(messagesTo(t, invitation.address)); got != 1 {
		t.Errorf("the invited person received %d emails, not one", got)
	}
}

// N05: while the invitation lookup cannot be answered, the event waits uncommitted and holds its
// partition, and each failure is counted by neighbour, status and code. Once the lookup answers,
// the event and the one after it each send one email.
func TestAnUnansweredLookupHoldsTheEventUntilItAnswers(t *testing.T) {
	cases := []struct {
		name    string
		failure organizationaccess.Failure
		status  int
		code    string
	}{
		{"timeout", organizationaccess.Failure{Status: http.StatusServiceUnavailable, Delay: 6 * time.Second}, 0, "timeout"},
		{"503", organizationaccess.Failure{Status: http.StatusServiceUnavailable, Code: "unavailable"}, 503, "unavailable"},
		{"503 without a problem body", organizationaccess.Failure{Status: http.StatusServiceUnavailable, WithoutProblemBody: true}, 503, "-"},
		{"400", organizationaccess.Failure{Status: http.StatusBadRequest, Code: "invalid_request"}, 400, "invalid_request"},
		{"403", organizationaccess.Failure{Status: http.StatusForbidden, Code: "operation_not_permitted"}, 403, "operation_not_permitted"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			n, edge := startInvitationInstance(t, defaults(t))
			blocked := newInvitation()
			later := blocked.to()
			edge.organizationAccess.Know(blocked.id, valid(blocked.address))
			edge.organizationAccess.Know(later.id, valid(later.address))
			edge.organizationAccess.Fail(blocked.id, c.failure)
			first, next := blocked.issued(), later.issued()
			publish(t, first, next)

			n.waitLoggedTimes(t, 2, "a lookup could not be answered",
				"neighbour", "organization-access", "status", strconv.Itoa(c.status), "code", c.code)
			n.notLogged(t, "a notification was accepted", "event_id", next.id)
			if got := len(lookups(edge, later.id)); got != 0 {
				t.Fatalf("the event after the waiting one was looked up %d times", got)
			}

			edge.organizationAccess.Recover(blocked.id)
			waitMessagesTo(t, blocked.address, 1)
			waitMessagesTo(t, later.address, 1)
			if got := len(messagesTo(t, blocked.address)); got != 1 {
				t.Errorf("the invited person received %d emails, not one", got)
			}
		})
	}
}

// A lookup that answers 401 gets a new workload token and one more call, which is no failure.
func TestA401GetsANewWorkloadTokenAndOneMoreCall(t *testing.T) {
	n, edge := startInvitationInstance(t, defaults(t))
	invitation := newInvitation()
	edge.organizationAccess.Know(invitation.id, valid(invitation.address))
	edge.organizationAccess.FailOnce(invitation.id, organizationaccess.Failure{Status: http.StatusUnauthorized, Code: "token_invalid"})
	publish(t, invitation.issued())

	waitMessagesTo(t, invitation.address, 1)
	requests := waitLookups(t, edge, invitation.id, 2)
	if requests[0].Authorization == requests[1].Authorization {
		t.Errorf("the call after the 401 presented the same workload token %q", requests[0].Authorization)
	}
	n.notLogged(t, "a lookup could not be answered", "status", "401")
}

// A record whose CloudEvents headers are missing, and one whose value cannot be decoded, go to the
// subscription's dead letters with their reason, and the record after them is accepted.
func TestUndecodableRecordsGoToTheDeadLetters(t *testing.T) {
	createTopic(t, inbox.DeadLetterTopic("notifications", "invitations"), 3)
	n, edge := startInvitationInstance(t, defaults(t))
	invitation := newInvitation()
	edge.organizationAccess.Know(invitation.id, valid(invitation.address))
	missingHeader := invitation.issued()
	missingHeader.headers = map[string]string{"ce_id": ""}
	garbled := invitation.issued()
	garbled.rawValue = []byte{0xff, 0xff, 0xff}
	good := invitation.issued()
	publish(t, missingHeader, garbled, good)

	letters := waitDeadLetters(t, invitation.organization, 2)
	if headerValue(letters[0], "ce_id") != "" || headerValue(letters[1], "ce_id") != garbled.id {
		t.Errorf("the dead letters hold %q and %q, not the record without ce_id and then %s",
			headerValue(letters[0], "ce_id"), headerValue(letters[1], "ce_id"), garbled.id)
	}
	for _, letter := range letters {
		if headerValue(letter, "dead-letter-reason") == "" {
			t.Errorf("the dead letter of %q has no reason", headerValue(letter, "ce_id"))
		}
	}
	n.notificationDeliveryOf(t, good)
	waitMessagesTo(t, invitation.address, 1)
}

// waitDeadLetters waits until the dead letters hold count records with key, and returns them in
// order.
func waitDeadLetters(t *testing.T, key string, count int) []*kgo.Record {
	t.Helper()
	client := kafkaClient(t, kgo.ConsumeTopics(inbox.DeadLetterTopic("notifications", "invitations")),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	ctx, cancel := context.WithTimeout(context.Background(), observeFor)
	defer cancel()
	var found []*kgo.Record
	for len(found) < count {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("the dead letters held %d records keyed %s, not %d", len(found), key, count)
		}
		for _, record := range fetches.Records() {
			if string(record.Key) == key {
				found = append(found, record)
			}
		}
	}
	return found
}

func headerValue(record *kgo.Record, name string) string {
	for _, header := range record.Headers {
		if header.Key == name {
			return string(header.Value)
		}
	}
	return ""
}

// An event with a field that Notifications does not know is accepted.
func TestAnEventWithAnUnknownFieldIsAccepted(t *testing.T) {
	n, edge := startInvitationInstance(t, defaults(t))
	invitation := newInvitation()
	edge.organizationAccess.Know(invitation.id, valid(invitation.address))
	issued := invitation.issued()
	value, err := proto.Marshal(issued.message)
	if err != nil {
		t.Fatal(err)
	}
	issued.rawValue = append(value, 0xa0, 0x06, 0x01) // field 100, a varint of 1
	publish(t, issued)
	n.notificationDeliveryOf(t, issued)
	waitMessagesTo(t, invitation.address, 1)
}
