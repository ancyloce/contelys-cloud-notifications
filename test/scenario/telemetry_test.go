//go:build scenario

package scenario

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"go.yaml.in/yaml/v3"
	"google.golang.org/protobuf/proto"

	organization "github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/events/gen"
	"github.com/ancyloce/contelys-cloud-notifications/test/scenario/organizationaccess"
)

// The names of the series that Prometheus reads from an instance (design, section 10). The lag of a
// subscription is the shared service library's inbox.lag, and the time that a job took its job
// queue's messaging.process.duration.
const (
	notificationDeliveries = "notifications_deliveries"
	oldestReady            = "notifications_deliveries_oldest_ready_age_seconds"
	oldestUncertain        = "notifications_deliveries_oldest_uncertain_age_seconds"
	sendAttempts           = "notifications_send_attempts_total"
	acceptanceCount        = "notifications_acceptance_duration_seconds_count"
	skippedEvents          = "notifications_events_skipped_total"
	lookupsFailed          = "notifications_lookups_failed_total"
	rendersRefused         = "notifications_renders_refused_total"
	consumerLag            = "inbox_lag"
	jobDurationsCount      = "messaging_process_duration_seconds_count"
)

// invitationIssued is the type of an InvitationIssued, its ce_type and its event.type.
var invitationIssued = string(proto.MessageName(&organization.InvitationIssued{}))

// Notifications reports the signals of the spec's list (ticket T17): the notification deliveries by
// state, the age of the oldest Ready one and of the oldest uncertain send, the send attempts by
// outcome and SMTP phase, the time from an event to its acceptance, the events skipped by type, the
// lookups that could not be answered by neighbour, status and code, the consumer lag of the
// subscription invitations and the time of each send job. The lookup fails once, so the invitation
// is accepted on the second try, and an OrganizationCreated of the family is skipped. Every series
// that an alert rule reads is one that the instance reports. The library reports a subscription's
// lag once it has read from each of its partitions, so the lag of the subscription principals,
// which reads nothing here, is the restore scenario's.
func TestNotificationsReportsItsSignals(t *testing.T) {
	n, edge, invitation := sendingScenario(t, defaults(t))
	edge.organizationAccess.FailOnce(invitation.id, organizationaccess.Failure{Status: http.StatusServiceUnavailable, Code: "unavailable"})
	created := familyEvent(invitation.organization, &organization.OrganizationCreated{OrganizationId: invitation.organization})
	createdType := string(proto.MessageName(created.message))

	publish(t, created, invitation.issued())
	waitMessagesTo(t, invitation.address, 1)

	n.reports(t, "after one invitation was sent", map[string]float64{
		notificationDeliveries + `{state="ACCEPTED"}`:  1,
		notificationDeliveries + `{state="READY"}`:     0,
		notificationDeliveries + `{state="UNCERTAIN"}`: 0,
		oldestReady:     0,
		oldestUncertain: 0,
		sendAttempts + `{outcome="ACCEPTED",smtp_phase="end-of-data"}`:                            1,
		acceptanceCount + `{event_type="` + invitationIssued + `"}`:                               1,
		skippedEvents + `{event_type="` + createdType + `"}`:                                      1,
		lookupsFailed + `{code="unavailable",neighbour="organization-access",status="503"}`:       1,
		consumerLag + `{messaging_consumer_group_name="` + invitationsGroup + `"}`:                0,
		jobDurationsCount + `{messaging_destination_name="send",messaging_river_job_kind="send"}`: 1,
	})
	text := n.scrape(t)
	for _, name := range alertSeries(t) {
		if _, found := series(text, name); !found {
			t.Errorf("an alert rule reads the series %s, which the instance does not report", name)
		}
	}
}

// The alert rules fire on what they name (ticket T17): promtool runs the tests that ship beside the
// rules, which give each rule series on which it must fire and series on which it must stay silent.
func TestTheAlertRulesFireOnWhatTheyName(t *testing.T) {
	directory, err := filepath.Abs(alertsDir)
	if err != nil {
		t.Fatal(err)
	}
	if code, output := promtool(t, directory, alertTests); code != 0 || !strings.Contains(output, "SUCCESS") {
		t.Errorf("promtool test rules exited %d:\n%s", code, output)
	}
}

// Each alert rule fires on the signals of a scenario (ticket T17). The scenario causes what the
// rule names and scrapes the instance, and promtool then evaluates the rule over the scraped
// series, held for the rule's time, with the instance's label that Prometheus adds:
//
//   - the oldest Ready notification delivery: send.paused holds an invitation, whose acceptance
//     is staged an hour ago;
//   - uncertain sends: the SMTP proxy withholds the final reply of three invitations in turn, and
//     the series before them is held for an hour, and the series after them for half an hour;
//   - the consumer lag: Organization Access cannot answer the lookup of an invitation, so it and
//     the invitation after it on the same partition wait.
func TestTheAlertRulesFireOnTheSignalsOfAScenario(t *testing.T) {
	t.Run("NotificationsNotificationDeliveryWaitsTooLong", func(t *testing.T) {
		s := defaults(t).set("send.paused", true)
		n, _, invitation := sendingScenario(t, s)
		issued := invitation.issued()
		publish(t, issued)
		acceptedAgo(t, s, n.notificationOf(t, issued), time.Hour)
		age := n.waitSeries(t, oldestReady, func(v float64) bool { return v >= time.Hour.Seconds() })

		firesOn(t, "NotificationsNotificationDeliveryWaitsTooLong", nil, "10m", []string{
			instanceSeries(oldestReady, "") + " " + strconv.FormatFloat(age, 'f', 0, 64) + "+60x20",
		})
	})

	t.Run("NotificationsUncertainSendsRise", func(t *testing.T) {
		s := defaults(t)
		n, edge, invitation := sendingScenario(t, s)
		uncertain := notificationDeliveries + `{state="UNCERTAIN"}`
		before := n.waitSeries(t, uncertain, func(float64) bool { return true })
		for _, next := range []invited{invitation, invitation.to(), invitation.to()} {
			edge.organizationAccess.Know(next.id, valid(next.address))
			env.smtpProxy.serveNext(t, smtpSession{withhold: withholdAndClose()})
			issued := next.issued()
			publish(t, issued)
			holdsAttempt(t, n.recorded(t, n.notificationDeliveryOf(t, issued), 1), "UNCERTAIN", "end-of-data", 0, "UNCERTAIN")
		}
		after := n.waitSeries(t, uncertain, func(v float64) bool { return v >= before+3 })

		firesOn(t, "NotificationsUncertainSendsRise", nil, "80m", []string{
			instanceSeries(notificationDeliveries, `state="UNCERTAIN"`) + " " + fmt.Sprintf("%.0fx60 %.0fx30", before, after),
		})
	})

	t.Run("NotificationsConsumerLags", func(t *testing.T) {
		n, edge, invitation := sendingScenario(t, defaults(t))
		edge.organizationAccess.Fail(invitation.id, organizationaccess.Failure{Status: http.StatusServiceUnavailable, Code: "unavailable"})
		behind := invitation.to()
		edge.organizationAccess.Know(behind.id, valid(behind.address))
		publish(t, invitation.issued(), behind.issued())
		group := `messaging_consumer_group_name="` + invitationsGroup + `"`
		lag := n.waitSeries(t, consumerLag+"{"+group+"}", func(v float64) bool { return v >= 2 })

		firesOn(t, "NotificationsConsumerLags", map[string]string{"messaging_consumer_group_name": invitationsGroup}, "20m", []string{
			instanceSeries(consumerLag, group+`,messaging_destination_name="organization-access.organization"`) + " " +
				strconv.FormatFloat(lag, 'f', 0, 64) + "x30",
		})
	})
}

// One trace follows an invitation (ticket T17, issue 11 of the phase 1 platform): the consumer's
// span of its acceptance links to the producer's span that the event's traceparent names, and the
// span of its send job links to the consumer's span.
func TestOneTraceFollowsAnEventToItsSendJob(t *testing.T) {
	_, _, invitation := sendingScenario(t, defaults(t))
	producer := newTraceparent(t)
	issued := invitation.issued()
	issued.headers = map[string]string{"traceparent": producer}
	publish(t, issued)
	waitMessagesTo(t, invitation.address, 1)

	parts := strings.Split(producer, "-")
	consumer := traces.waitSpan(t, "that links to the producer's span", func(span *tracepb.Span) bool {
		return linksTo(span, parts[1], parts[2])
	})
	if kind, id := consumer.Kind, attributeOf(consumer, "messaging.message.id"); kind != tracepb.Span_SPAN_KIND_CONSUMER || id != issued.id {
		t.Errorf("the span that links to the producer's is of kind %s for the message %q, want the consumer's of %s", kind, id, issued.id)
	}
	job := traces.waitSpan(t, "of the send job that links to the consumer's span", func(span *tracepb.Span) bool {
		return linksTo(span, hex.EncodeToString(consumer.TraceId), hex.EncodeToString(consumer.SpanId)) &&
			attributeOf(span, "messaging.destination.name") == "send"
	})
	if system := attributeOf(job, "messaging.system"); system != "river" {
		t.Errorf("the send job's span has messaging.system %q, want river", system)
	}
}

// A log line holds no address that an error from outside carries, however deeply another error
// wraps it (ticket T17). The database refuses the acceptance with an error that names the invited
// person's address, which the inbox logs inside its own error, and the line holds "[redacted]"
// instead.
func TestALogLineRedactsWhatAnErrorFromOutsideCarries(t *testing.T) {
	s := defaults(t)
	n, _, invitation := sendingScenario(t, s)
	admin(t, s.database(), `CREATE FUNCTION scenario_name_the_address() RETURNS trigger LANGUAGE plpgsql
		AS $$ BEGIN RAISE EXCEPTION 'scenario: no notification delivery to %', NEW.address; END $$`)
	admin(t, s.database(), `CREATE TRIGGER scenario_name_the_address BEFORE INSERT ON notification_delivery
		FOR EACH ROW EXECUTE FUNCTION scenario_name_the_address()`)

	publish(t, invitation.issued())

	line := n.waitLogged(t, "a record waits to be handed over again")
	if text := fmt.Sprint(line["error"]); !strings.Contains(text, "scenario: no notification delivery to [redacted]") ||
		strings.Contains(text, invitation.address) {
		t.Errorf("the log line holds the error %q, want the address redacted", text)
	}
}

// metricsText scrapes the instance as Prometheus does: over TLS, verifying the instance's
// certificate, without a client certificate.
func (n *instance) metricsText() (string, error) {
	endpoint, err := n.container.PortEndpoint(context.Background(), listener, "https")
	if err != nil {
		return "", err
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: clientTLS()}, Timeout: 5 * time.Second}
	answer, err := client.Get(endpoint + "/metrics")
	if err != nil {
		return "", err
	}
	defer answer.Body.Close()
	body, err := io.ReadAll(answer.Body)
	if err != nil {
		return "", err
	}
	if answer.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GET /metrics answered %d: %s", answer.StatusCode, strings.TrimSpace(string(body)))
	}
	return string(body), nil
}

// scrape reads the instance's metrics as Prometheus does.
func (n *instance) scrape(t *testing.T) string {
	t.Helper()
	text, err := n.metricsText()
	if err != nil {
		t.Fatalf("scrape the instance: %v", err)
	}
	return text
}

// reports waits until the instance reports every series of want with exactly its value, so that a
// count that doubles fails. A key is a series' name, with labels in braces that its labels must
// hold.
func (n *instance) reports(t *testing.T, when string, want map[string]float64) {
	t.Helper()
	keys := make([]string, 0, len(want))
	for key := range want {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	poll(t, observeFor, 500*time.Millisecond, func() (string, bool) {
		text := n.scrape(t)
		for _, key := range keys {
			name, labels := splitSeries(key)
			value, found := series(text, name, labels...)
			if !found || value != want[key] {
				return fmt.Sprintf("%s is %v (reported: %v), want %v", key, value, found, want[key]), false
			}
		}
		return "", true
	}, func(last string) string { return when + ": " + last })
}

// waitSeries waits until the instance reports the series key, as reports reads it, with a value
// that done accepts, and returns the value.
func (n *instance) waitSeries(t *testing.T, key string, done func(float64) bool) float64 {
	t.Helper()
	name, labels := splitSeries(key)
	return poll(t, observeFor, 500*time.Millisecond, func() (float64, bool) {
		value, found := series(n.scrape(t), name, labels...)
		return value, found && done(value)
	}, func(last float64) string { return fmt.Sprintf("the instance reports %s as %v", key, last) })
}

// splitSeries is the name of the series key and the labels in its braces.
func splitSeries(key string) (string, []string) {
	name, labels, braced := strings.Cut(strings.TrimSuffix(key, "}"), "{")
	if !braced {
		return name, nil
	}
	return name, strings.Split(labels, ",")
}

// series adds up the samples of the series name, in Prometheus's text format, whose labels hold
// every one of labels, and reports whether there is any.
func series(text, name string, labels ...string) (float64, bool) {
	total, found := 0.0, false
	for _, line := range strings.Split(text, "\n") {
		rest, ok := strings.CutPrefix(line, name)
		if !ok || rest == "" || (rest[0] != '{' && rest[0] != ' ') {
			continue
		}
		set, value, _ := strings.Cut(rest, "} ")
		if !strings.HasPrefix(rest, "{") {
			set, value = "", strings.TrimSpace(rest)
		}
		if !holdsLabels(set, labels) {
			continue
		}
		fields := strings.Fields(value)
		if len(fields) == 0 {
			continue
		}
		v, err := strconv.ParseFloat(fields[0], 64)
		if err != nil {
			continue
		}
		total, found = total+v, true
	}
	return total, found
}

// holdsLabels reports whether the label set of a series holds each of labels.
func holdsLabels(set string, labels []string) bool {
	for _, label := range labels {
		if !strings.Contains(set+",", label+",") && !strings.Contains(set, "{"+label) {
			return false
		}
	}
	return true
}

// alertsDir is the directory of Notifications' alert rules, in the project (Notifications ADR
// 0002).
const alertsDir = "../../alerts"

// alertRules is the file of the rules, and alertTests the file of their tests.
const (
	alertRules = "notifications.rules.yaml"
	alertTests = "notifications.rules.test.yaml"
)

// rule is an alert rule as the rules file gives it.
type rule struct {
	Alert       string            `yaml:"alert"`
	Expr        string            `yaml:"expr"`
	Annotations map[string]string `yaml:"annotations"`
}

// rules reads the alert rules.
func rules(t *testing.T) []rule {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(alertsDir, alertRules))
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Groups []struct {
			Rules []rule `yaml:"rules"`
		} `yaml:"groups"`
	}
	if err := yaml.Unmarshal(content, &file); err != nil {
		t.Fatalf("%s: %v", alertRules, err)
	}
	var all []rule
	for _, group := range file.Groups {
		for _, r := range group.Rules {
			if r.Alert == "" || r.Expr == "" {
				t.Errorf("%s holds a rule without an alert or an expression", alertRules)
			}
			all = append(all, r)
		}
	}
	return all
}

// wordOfPromQL is a word of an expression: a series, a function, a label or an operator.
var wordOfPromQL = regexp.MustCompile(`[A-Za-z_][A-Za-z0-9_]*`)

// selectorOrGrouping is what holds labels and never a series: a selector in braces, a grouping, a
// range and a text.
var selectorOrGrouping = regexp.MustCompile(`\{[^}]*\}|\b(?:by|without|on|ignoring)\s*\([^)]*\)|\[[^\]]*\]|"[^"]*"`)

// notSeries are the words of the rules' expressions that are PromQL's own.
var notSeries = []string{"sum", "max", "min", "delta", "rate", "increase", "and", "or", "unless", "bool", "by", "without"}

// alertSeries returns the series that the alert rules read.
func alertSeries(t *testing.T) []string {
	t.Helper()
	var names []string
	for _, r := range rules(t) {
		for _, word := range wordOfPromQL.FindAllString(selectorOrGrouping.ReplaceAllString(r.Expr, " "), -1) {
			if !slices.Contains(notSeries, word) && !slices.Contains(names, word) {
				names = append(names, word)
			}
		}
	}
	if len(names) == 0 {
		t.Fatalf("%s reads no series", alertRules)
	}
	return names
}

// instanceSeries is the series name with labels and the label that Prometheus adds of the instance
// it scraped, as promtool reads an input series.
func instanceSeries(name, labels string) string {
	if labels != "" {
		labels += ","
	}
	return "'" + name + "{" + labels + `instance="notifications-1"}'`
}

// labelOfTemplate is a label's value in an annotation's template.
var labelOfTemplate = regexp.MustCompile(`\{\{\s*\$labels\.([A-Za-z_][A-Za-z0-9_]*)\s*\}\}`)

// firesOn runs promtool on the alert rule over the input series, each one line of a test's
// input_series as "'name{labels}' values", and fails the scenario unless the rule fires at evalTime
// with the labels and with its annotations.
func firesOn(t *testing.T, alert string, labels map[string]string, evalTime string, input []string) {
	t.Helper()
	var annotations map[string]string
	for _, r := range rules(t) {
		if r.Alert == alert {
			annotations = r.Annotations
		}
	}
	if annotations == nil {
		t.Fatalf("%s holds no rule %s", alertRules, alert)
	}
	expected := map[string]string{}
	for key, text := range annotations {
		expected[key] = labelOfTemplate.ReplaceAllStringFunc(text, func(field string) string {
			return labels[labelOfTemplate.FindStringSubmatch(field)[1]]
		})
	}
	var series []map[string]string
	for _, line := range input {
		name, values, _ := strings.Cut(strings.TrimPrefix(line, "'"), "' ")
		series = append(series, map[string]string{"series": name, "values": values})
	}
	test := map[string]any{
		"rule_files":          []string{alertRules},
		"evaluation_interval": "1m",
		"tests": []map[string]any{{
			"interval":     "1m",
			"input_series": series,
			"alert_rule_test": []map[string]any{{
				"eval_time": evalTime,
				"alertname": alert,
				"exp_alerts": []map[string]any{{
					"exp_labels":      labels,
					"exp_annotations": expected,
				}},
			}},
		}},
	}
	written, err := yaml.Marshal(test)
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	content, err := os.ReadFile(filepath.Join(alertsDir, alertRules))
	if err != nil {
		t.Fatal(err)
	}
	for name, file := range map[string][]byte{alertRules: content, "scenario.test.yaml": written} {
		if err := os.WriteFile(filepath.Join(directory, name), file, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if code, output := promtool(t, directory, "scenario.test.yaml"); code != 0 || !strings.Contains(output, "SUCCESS") {
		t.Errorf("%s did not fire on the scenario's series: promtool exited %d:\n%s\nfor the test:\n%s", alert, code, output, written)
	}
}

// promtoolImage is the Prometheus whose promtool tests the alert rules, pinned by its index digest,
// as Identity's suite pins it. It is a test tool under the Apache-2.0 licence, and nothing of it is
// shipped.
const promtoolImage = "prom/prometheus:v3.7.3@sha256:49214755b6153f90a597adcbff0252cc61069f8ab69ce8411285cd4a560e8038"

// promtool runs promtool test rules on the test file in directory, and returns its exit code and
// output.
func promtool(t *testing.T, directory, testFile string) (int, string) {
	t.Helper()
	ctx := context.Background()
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:      promtoolImage,
			Entrypoint: []string{"promtool"},
			Cmd:        []string{"test", "rules", "/alerts/" + testFile},
			HostConfigModifier: func(hc *container.HostConfig) {
				hc.Binds = append(hc.Binds, directory+":/alerts:ro")
			},
			WaitingFor: wait.ForExit().WithExitTimeout(time.Minute),
		},
		Started: true,
	})
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatalf("run promtool: %v", err)
	}
	state, err := c.State(ctx)
	if err != nil {
		t.Fatal(err)
	}
	logs, err := c.Logs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer logs.Close()
	output, _ := io.ReadAll(logs)
	return state.ExitCode, string(output)
}
