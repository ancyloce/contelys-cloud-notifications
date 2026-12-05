//go:build scenario

package scenario

import (
	"context"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ancyloce/contelys-cloud-libs-service/inbox"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// N14 (ticket T17): everything that the instances of one run let out is sampled: each instance's
// log lines, the metrics that each instance exposes at the end of its scenario, the spans that the
// instances send, and the dead letters of each subscription. At the end of the run nothing in the
// sample may hold what the run knows to be an address, a variable, a password or a token, as it is
// or as a URL carries it, nor an address of the scenarios' domain but the sender's. Nor may the
// metrics hold what the run knows to be the identifier of a principal or an invitation, or a
// Message-ID, which no label carries (spec, "Signals"), while a log line may, for support.

// personal is what the run knows to be personal data or a credential, each value with its kind, and
// the identifiers that only the metrics may not hold. The harness learns the values where they
// arise: what the fakes answer Notifications, the secrets that each instance reads, the
// identifiers of the scenarios' events and the Message-IDs of the messages that Mailpit received.
var personal = struct {
	sync.Mutex
	kinds, identifiers map[string]string
}{kinds: map[string]string{}, identifiers: map[string]string{}}

// shortest is the shortest value that the sample is searched for: a shorter one would be found by
// chance, as the role "editor" would be.
const shortest = 8

// learn records values of kind as personal data or credentials of the run.
func learn(kind string, values ...string) {
	personal.Lock()
	defer personal.Unlock()
	record(personal.kinds, kind, values...)
}

// learnIdentifier records value, of kind, as an identifier that no label may carry.
func learnIdentifier(kind, value string) {
	personal.Lock()
	defer personal.Unlock()
	record(personal.identifiers, kind, value)
}

// record records values of kind in known, but a value shorter than shortest.
func record(known map[string]string, kind string, values ...string) {
	for _, value := range values {
		if len(value) >= shortest {
			known[value] = kind
		}
	}
}

// sampled is one piece of the sample: where it comes from, and its text.
type sampled struct {
	source, text string
}

// sample is the run's sample, piece by piece.
var sample struct {
	sync.Mutex
	pieces []sampled
}

// keep adds text from source to the sample.
func keep(source, text string) {
	if text == "" {
		return
	}
	sample.Lock()
	defer sample.Unlock()
	sample.pieces = append(sample.pieces, sampled{source: source, text: text})
}

// The sources of the sample: an instance's log, its metrics, a scrape that failed, the spans and
// the dead letters.
const (
	logOf       = "the log of the instance of "
	metricsOf   = "the metrics of the instance of "
	unscraped   = "the scrape of the instance of "
	spansOfRun  = "the spans that the instances sent"
	deadLetters = "the dead letters of "
)

// sampleInstance adds the log of the instance and the metrics that it exposes to the sample, at the
// end of the scenario that started it. An instance that the scenario stopped or killed exposes
// none. A scrape of a running instance that fails is kept too, because a sample without it would
// say nothing of its metrics.
func sampleInstance(t *testing.T, n *instance) {
	if n.sampled {
		return
	}
	n.sampled = true
	keep(logOf+t.Name(), logsOf(n.container))
	state, err := n.container.State(context.Background())
	if err != nil || !state.Running {
		return
	}
	text, err := n.metricsText()
	if err != nil {
		keep(unscraped+t.Name(), err.Error())
		return
	}
	keep(metricsOf+t.Name(), text)
}

// deadLettersReadWithin bounds the reading of one subscription's dead letters up to their end,
// with the request for that end.
const deadLettersReadWithin = 30 * time.Second

// sampleDeadLetters adds the records of the subscription's dead letters to the sample, with their
// keys and headers, and their values as Kafka holds them. It reads each partition from its start up
// to the end that Kafka reports before the read, and stops there. A topic that no scenario created
// holds none. Any error, and a read that does not reach the end within deadLettersReadWithin, ends
// the sample, so that dead letters that cannot be read are never left out unnoticed.
func sampleDeadLetters(ctx context.Context, subscription string) error {
	topic := inbox.DeadLetterTopic(serverName, subscription)
	client, err := kgo.NewClient(kgo.SeedBrokers(env.kafkaBrokers))
	if err != nil {
		return err
	}
	defer client.Close()
	reading, cancel := context.WithTimeout(ctx, deadLettersReadWithin)
	defer cancel()
	ends, err := endOffsets(reading, client, topic)
	if err != nil || len(ends) == 0 {
		return err
	}
	start := map[int32]kgo.Offset{}
	for partition := range ends {
		start[partition] = kgo.NewOffset().AtStart()
	}
	client.AddConsumePartitions(map[string]map[int32]kgo.Offset{topic: start})
	for len(ends) > 0 {
		fetches := client.PollFetches(reading)
		if err := reading.Err(); err != nil {
			return fmt.Errorf("%s: the partitions %v were not read up to their ends: %w", topic, slices.Sorted(maps.Keys(ends)), err)
		}
		if err := fetches.Err(); err != nil {
			return fmt.Errorf("%s: %w", topic, err)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			var text strings.Builder
			fmt.Fprintf(&text, "key %s value %q", r.Key, r.Value)
			for _, h := range r.Headers {
				fmt.Fprintf(&text, " %s=%s", h.Key, h.Value)
			}
			keep(deadLetters+subscription, text.String())
			if r.Offset+1 >= ends[r.Partition] {
				delete(ends, r.Partition)
			}
		})
	}
	return nil
}

// endOffsets is the end of each partition of the topic that holds a record: the offset that its
// next record will take. A topic that does not exist has none.
func endOffsets(ctx context.Context, client *kgo.Client, topic string) (map[int32]int64, error) {
	described, err := describeTopic(ctx, client, topic)
	if errors.Is(err, kerr.UnknownTopicOrPartition) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	request := kmsg.NewPtrListOffsetsRequest()
	listed := kmsg.NewListOffsetsRequestTopic()
	listed.Topic = topic
	for _, p := range described.Partitions {
		partition := kmsg.NewListOffsetsRequestTopicPartition()
		partition.Partition, partition.Timestamp = p.Partition, latestOffset
		listed.Partitions = append(listed.Partitions, partition)
	}
	request.Topics = append(request.Topics, listed)
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return nil, err
	}
	ends := map[int32]int64{}
	for _, t := range response.Topics {
		for _, p := range t.Partitions {
			if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
				return nil, fmt.Errorf("%s partition %d: %w", topic, p.Partition, err)
			}
			if p.Offset > 0 {
				ends[p.Partition] = p.Offset
			}
		}
	}
	return ends, nil
}

// latestOffset is the timestamp with which a ListOffsets request asks for a partition's end.
const latestOffset = -1

// traces is the run's stand-in for the OpenTelemetry Collector: a Go TLS server in this process
// that receives the spans of every instance over OTLP, as the fakes receive their calls. Every
// instance's configuration names it. It keeps each export for the sample, as JSON, and each span
// for the scenarios that follow a trace.
var traces *traceReceiver

type traceReceiver struct {
	port int
	sync.Mutex
	spans []*tracepb.Span
}

func startTraceReceiver() (*traceReceiver, error) {
	certificate, err := env.ca.Issue(hostGateway)
	if err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		return nil, err
	}
	r := &traceReceiver{port: listener.Addr().(*net.TCPAddr).Port}
	routes := http.NewServeMux()
	routes.HandleFunc("POST /v1/traces", r.receive)
	server := &http.Server{Handler: routes, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		_ = server.Serve(tls.NewListener(listener, &tls.Config{Certificates: []tls.Certificate{certificate.Pair}}))
	}()
	return r, nil
}

// url is the address that an instance's configuration names as the Collector.
func (r *traceReceiver) url() string {
	return fmt.Sprintf("https://%s:%d", hostGateway, r.port)
}

// receive keeps the spans of one export.
func (r *traceReceiver) receive(w http.ResponseWriter, request *http.Request) {
	body, err := io.ReadAll(request.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var export collector.ExportTraceServiceRequest
	if err := proto.Unmarshal(body, &export); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	r.Lock()
	for _, resource := range export.ResourceSpans {
		for _, scope := range resource.ScopeSpans {
			r.spans = append(r.spans, scope.Spans...)
		}
	}
	r.Unlock()
	keep(spansOfRun, protojson.Format(&export))
	answer, _ := proto.Marshal(&collector.ExportTraceServiceResponse{})
	w.Header().Set("Content-Type", "application/x-protobuf")
	_, _ = w.Write(answer)
}

// waitSpan waits until the receiver holds a span that matches, and returns it.
func (r *traceReceiver) waitSpan(t *testing.T, what string, matches func(*tracepb.Span) bool) *tracepb.Span {
	t.Helper()
	return poll(t, observeFor, 500*time.Millisecond, func() (*tracepb.Span, bool) {
		r.Lock()
		defer r.Unlock()
		for _, span := range r.spans {
			if matches(span) {
				return span, true
			}
		}
		return nil, false
	}, func(*tracepb.Span) string { return "no span was received " + what })
}

// linksTo reports whether span links to the span spanID of the trace traceID, both in hex.
func linksTo(span *tracepb.Span, traceID, spanID string) bool {
	return slices.ContainsFunc(span.Links, func(link *tracepb.Span_Link) bool {
		return hex.EncodeToString(link.TraceId) == traceID && hex.EncodeToString(link.SpanId) == spanID
	})
}

// attributeOf is the text of the span's attribute key, or nothing.
func attributeOf(span *tracepb.Span, key string) string {
	for _, a := range span.Attributes {
		if a.Key == key {
			return a.Value.GetStringValue()
		}
	}
	return ""
}

// addressForm is an address of the scenarios' domain, as it is or as a URL carries it, which no
// piece of the sample may hold whether the harness learned it or not. The sender's address,
// smtp.from, is the installation's and no person's.
var addressForm = regexp.MustCompile(`[A-Za-z0-9._%+-]+(?:@|%40)example\.test`)

// violations checks the sample at the end of the run, and returns what it holds that it must not: a
// value that the run knows to be personal data or a credential, in any piece, as it is or as a URL
// carries it, an identifier that no label may carry, in the metrics, and an address of the
// scenarios' domain. It also returns what the sample lacks: the metrics of an instance that ran,
// and spans. A sample that lacks them would pass by holding nothing.
func violations() []string {
	personal.Lock()
	kinds := maps.Clone(personal.kinds)
	maps.Copy(kinds, personal.identifiers)
	// Every piece is searched for personal data, and the metrics for the identifiers too.
	personalData := slices.Sorted(maps.Keys(personal.kinds))
	personalDataAndIdentifiers := slices.Sorted(maps.Keys(kinds))
	personal.Unlock()
	sample.Lock()
	pieces := slices.Clone(sample.pieces)
	sample.Unlock()

	var found []string
	logs, scrapes, spans := 0, 0, 0
	for _, piece := range pieces {
		searched := personalData
		switch {
		case strings.HasPrefix(piece.source, logOf):
			logs++
		case strings.HasPrefix(piece.source, metricsOf):
			scrapes++
			searched = personalDataAndIdentifiers
		case piece.source == spansOfRun:
			spans++
		case strings.HasPrefix(piece.source, unscraped):
			found = append(found, fmt.Sprintf("%s failed, so its metrics are not in the sample: %s", piece.source, piece.text))
			continue
		}
		for _, line := range strings.Split(piece.text, "\n") {
			for _, value := range searched {
				if strings.Contains(line, value) || strings.Contains(line, url.QueryEscape(value)) || strings.Contains(line, url.PathEscape(value)) {
					found = append(found, fmt.Sprintf("%s holds %s %q…: %s", piece.source, article(kinds[value]), value[:shortest], shorten(line)))
				}
			}
			for _, match := range addressForm.FindAllString(line, -1) {
				if match != sender && match != url.QueryEscape(sender) {
					found = append(found, fmt.Sprintf("%s holds an address of the scenarios' domain: %s", piece.source, shorten(line)))
					break
				}
			}
		}
	}
	if logs > 0 && scrapes == 0 {
		found = append(found, fmt.Sprintf("the sample holds the logs of %d instances and the metrics of none", logs))
	}
	if logs > 0 && spans == 0 {
		found = append(found, "the sample holds the logs of instances and no span")
	}
	return found
}

// article is kind with its indefinite article.
func article(kind string) string {
	if strings.ContainsAny(kind[:1], "aeiou") {
		return "an " + kind
	}
	return "a " + kind
}

// shorten cuts a line of the sample for a report.
func shorten(line string) string {
	const most = 400
	if len(line) > most {
		return line[:most] + "…"
	}
	return line
}
