//go:build scenario

package scenario

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/protobuf/proto"
)

// event is one record as a producer's relay publishes it: the Protobuf message alone as its value,
// and the CloudEvents headers of ADR 0061 with the W3C trace context. A replay through Event Center
// is the same event published again, with the same ce_id.
type event struct {
	topic, key string
	message    proto.Message
	// id, source and occurred are ce_id, ce_source and ce_time. An empty id is a new UUID, and a
	// zero time is now.
	id, source string
	occurred   time.Time
	// headers replace the CloudEvents headers by name, and an empty value removes one, for the
	// records that a scenario sends to the dead letters.
	headers  map[string]string
	rawValue []byte
}

// record is the Kafka record of the event.
func (e event) record(t *testing.T) *kgo.Record {
	t.Helper()
	value := e.rawValue
	if value == nil {
		var err error
		value, err = proto.Marshal(e.message)
		if err != nil {
			t.Fatal(err)
		}
	}
	if e.id == "" {
		e.id = uuid.NewString()
	}
	if e.occurred.IsZero() {
		e.occurred = time.Now()
	}
	values := map[string]string{
		"ce_specversion": "1.0",
		"ce_id":          e.id,
		"ce_source":      e.source,
		"ce_type":        string(proto.MessageName(e.message)),
		"ce_time":        e.occurred.UTC().Format(time.RFC3339Nano),
		"content-type":   "application/protobuf",
		"traceparent":    newTraceparent(t),
	}
	order := []string{"ce_specversion", "ce_id", "ce_source", "ce_type", "ce_time", "content-type", "traceparent"}
	for name, value := range e.headers {
		if _, known := values[name]; !known {
			order = append(order, name)
		}
		values[name] = value
	}
	record := &kgo.Record{Topic: e.topic, Key: []byte(e.key), Value: value}
	for _, name := range order {
		if values[name] != "" {
			record.Headers = append(record.Headers, kgo.RecordHeader{Key: name, Value: []byte(values[name])})
		}
	}
	return record
}

// newTraceparent is the W3C trace context of a new, sampled trace, as a producer's span gives it.
func newTraceparent(t *testing.T) string {
	t.Helper()
	ids := make([]byte, 24)
	if _, err := rand.Read(ids); err != nil {
		t.Fatal(err)
	}
	return "00-" + hex.EncodeToString(ids[:16]) + "-" + hex.EncodeToString(ids[16:]) + "-01"
}

// publish publishes the events, in order, waits until Kafka has them, and returns their records
// with the partition and offset where Kafka stored each.
func publish(t *testing.T, events ...event) []*kgo.Record {
	t.Helper()
	var records []*kgo.Record
	for _, e := range events {
		records = append(records, e.record(t))
	}
	produce(t, kafkaClient(t), records)
	return records
}

// publishToEachPartition publishes the event once to each partition of its topic, as a producer
// that publishes it again under another key would.
func publishToEachPartition(t *testing.T, e event, partitions int32) {
	t.Helper()
	var records []*kgo.Record
	for partition := range partitions {
		record := e.record(t)
		record.Partition = partition
		records = append(records, record)
	}
	produce(t, kafkaClient(t, kgo.RecordPartitioner(kgo.ManualPartitioner())), records)
}

func produce(t *testing.T, client *kgo.Client, records []*kgo.Record) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatalf("publish: %v", err)
	}
}

// invitationsGroup is the consumer group of Notifications' subscription "invitations".
const invitationsGroup = "notifications.invitations"

// groupSettlesWithin bounds how long the consumer group takes to settle after a member left it
// without a word, as an instance that is killed while it joins the group does. Its session holds
// the group for up to franz-go's default session timeout, 45 s, and the rebalance that follows
// waits for up to its default rebalance timeout, 60 s.
const groupSettlesWithin = 2 * time.Minute

// waitGroup waits until the consumer group of the subscription "invitations" is in state with
// members members, each of which holds at least one partition of the organization topic.
func waitGroup(t *testing.T, state string, members int) {
	t.Helper()
	waitGroupOf(t, invitationsGroup, organizationTopic, state, members)
}

// waitGroupOf waits until the consumer group is in state with members members, each of which holds
// at least one partition of the topic.
func waitGroupOf(t *testing.T, consumerGroup, topicName, state string, members int) {
	t.Helper()
	poll(t, groupSettlesWithin, 200*time.Millisecond, func() ([]int, bool) {
		request := kmsg.NewPtrDescribeGroupsRequest()
		request.Groups = []string{consumerGroup}
		response, err := request.RequestWith(context.Background(), kafkaClient(t))
		if err != nil || len(response.Groups) != 1 {
			return nil, false
		}
		group := response.Groups[0]
		var held []int
		for _, member := range group.Members {
			var assignment kmsg.ConsumerMemberAssignment
			if assignment.ReadFrom(member.MemberAssignment) != nil {
				return nil, false
			}
			partitions := 0
			for _, topic := range assignment.Topics {
				if topic.Topic == topicName {
					partitions += len(topic.Partitions)
				}
			}
			if partitions == 0 {
				return held, false
			}
			held = append(held, partitions)
		}
		return held, group.State == state && len(group.Members) == members
	}, func(last []int) string {
		return fmt.Sprintf("the group %s never was %s with %d members holding partitions: %v", consumerGroup, state, members, last)
	})
}

// topicID is the ID that Kafka gave the topic.
func topicID(t *testing.T, name string) [16]byte {
	t.Helper()
	topic, err := describeTopic(context.Background(), kafkaClient(t), name)
	if err != nil {
		t.Fatalf("the ID of topic %s: %v", name, err)
	}
	return topic.TopicID
}

// describeTopic is what Kafka's metadata says of the topic with the name, or the error of its
// answer, as kerr.UnknownTopicOrPartition for a topic that does not exist.
func describeTopic(ctx context.Context, client *kgo.Client, name string) (kmsg.MetadataResponseTopic, error) {
	request := kmsg.NewPtrMetadataRequest()
	topic := kmsg.NewMetadataRequestTopic()
	topic.Topic = &name
	request.Topics = append(request.Topics, topic)
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return kmsg.MetadataResponseTopic{}, err
	}
	if len(response.Topics) != 1 {
		return kmsg.MetadataResponseTopic{}, fmt.Errorf("the metadata of %s describes %d topics", name, len(response.Topics))
	}
	if err := kerr.ErrorForCode(response.Topics[0].ErrorCode); err != nil {
		return kmsg.MetadataResponseTopic{}, fmt.Errorf("the metadata of %s: %w", name, err)
	}
	return response.Topics[0], nil
}

// committedOffset is the offset that the consumer group of the subscription "invitations" committed
// for record's partition: the next record that the group reads there.
func committedOffset(t *testing.T, record *kgo.Record) int64 {
	t.Helper()
	return committedOffsetIn(t, invitationsGroup, record)
}

// committedOffsetIn is the offset that the consumer group committed for record's partition.
func committedOffsetIn(t *testing.T, consumerGroup string, record *kgo.Record) int64 {
	t.Helper()
	request := kmsg.NewPtrOffsetFetchRequest()
	group := kmsg.NewOffsetFetchRequestGroup()
	group.Group = consumerGroup
	topic := kmsg.NewOffsetFetchRequestGroupTopic()
	topic.Topic, topic.TopicID, topic.Partitions = record.Topic, topicID(t, record.Topic), []int32{record.Partition}
	group.Topics = append(group.Topics, topic)
	request.Groups = append(request.Groups, group)
	response, err := request.RequestWith(context.Background(), kafkaClient(t))
	if err != nil {
		t.Fatalf("the offsets of %s: %v", consumerGroup, err)
	}
	for _, group := range response.Groups {
		for _, topic := range group.Topics {
			for _, partition := range topic.Partitions {
				if partition.Partition == record.Partition && partition.ErrorCode == 0 {
					return partition.Offset
				}
			}
		}
	}
	t.Fatalf("%s committed no offset for partition %d", consumerGroup, record.Partition)
	return 0
}

// waitCommittedPast waits until the consumer group of the subscription "invitations" has committed
// an offset past record, which the failure message names as what.
func waitCommittedPast(t *testing.T, record *kgo.Record, what string) {
	t.Helper()
	waitCommittedPastIn(t, invitationsGroup, record, what)
}

// waitCommittedPastIn waits until the consumer group has committed an offset past record, which the
// failure message names as what.
func waitCommittedPastIn(t *testing.T, consumerGroup string, record *kgo.Record, what string) {
	t.Helper()
	poll(t, observeFor, 200*time.Millisecond, func() (int64, bool) {
		committed := committedOffsetIn(t, consumerGroup, record)
		return committed, committed > record.Offset
	}, func(committed int64) string {
		return fmt.Sprintf("the offset after %s was never committed: %d", what, committed)
	})
}

// rewind commits record's own offset for the consumer group, which must be empty, so that the next
// consumer reads record again: what a stop after the acceptance commit and before the offset
// commit leaves.
func rewind(t *testing.T, record *kgo.Record) {
	t.Helper()
	waitGroup(t, "Empty", 0)
	request := kmsg.NewPtrOffsetCommitRequest()
	request.Group, request.Generation = invitationsGroup, -1
	topic := kmsg.NewOffsetCommitRequestTopic()
	// Kafka 4 names the topic of an offset commit by its ID.
	topic.Topic, topic.TopicID = record.Topic, topicID(t, record.Topic)
	partition := kmsg.NewOffsetCommitRequestTopicPartition()
	partition.Partition, partition.Offset, partition.LeaderEpoch = record.Partition, record.Offset, -1
	topic.Partitions = append(topic.Partitions, partition)
	request.Topics = append(request.Topics, topic)
	response, err := request.RequestWith(context.Background(), kafkaClient(t))
	if err != nil {
		t.Fatalf("rewind %s: %v", invitationsGroup, err)
	}
	for _, topic := range response.Topics {
		for _, partition := range topic.Partitions {
			if partition.ErrorCode != 0 {
				t.Fatalf("rewind %s partition %d: error code %d", invitationsGroup, partition.Partition, partition.ErrorCode)
			}
		}
	}
	if got := committedOffset(t, record); got != record.Offset {
		t.Fatalf("the rewind left %s at offset %d of partition %d, not %d", invitationsGroup, got, record.Partition, record.Offset)
	}
}

// createTopic creates a topic, as Event Center does for a family, unless it exists.
func createTopic(t *testing.T, name string, partitions int32) {
	t.Helper()
	request := kmsg.NewPtrCreateTopicsRequest()
	topic := kmsg.NewCreateTopicsRequestTopic()
	topic.Topic, topic.NumPartitions, topic.ReplicationFactor = name, partitions, 1
	request.Topics = append(request.Topics, topic)
	response, err := request.RequestWith(context.Background(), kafkaClient(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, created := range response.Topics {
		if created.ErrorCode != 0 && created.ErrorCode != 36 { // 36: the topic already exists
			t.Fatalf("create topic %s: error code %d", created.Topic, created.ErrorCode)
		}
	}
}

// kafkaClient is a client of the run's Kafka, through its listener for this process.
func kafkaClient(t *testing.T, options ...kgo.Opt) *kgo.Client {
	t.Helper()
	client, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(env.kafkaBrokers)}, options...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}
