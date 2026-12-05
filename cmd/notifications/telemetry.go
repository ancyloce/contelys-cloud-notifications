package main

import (
	"context"
	"crypto/x509"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	otelprometheus "go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/ancyloce/contelys-cloud-notifications/internal/application/templates"
	"github.com/ancyloce/contelys-cloud-notifications/internal/domain/notifications"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/clients"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/postgres"
)

// meterName names the meter of Notifications' own signals.
const meterName = "github.com/ancyloce/contelys-cloud-notifications"

// metricsPath is where the listener serves the signals for Prometheus to scrape.
const metricsPath = "/metrics"

// signals are Notifications' signals (design, section 10), which Prometheus scrapes from scrape.
// The consumer lag of each subscription comes from the shared service library's inbox, as
// inbox.lag, and the time that each send job took from its job queue, as
// messaging.process.duration. The applied configuration revision is the readiness answer's. The
// labels are the event type, the template, the reason, the outcome, the SMTP phase, the state, the
// neighbour, the status and the code: never an address, a variable, a principal's or an
// invitation's identifier, or a Message-ID.
type signals struct {
	scrape         http.Handler
	meter          metric.Meter
	skipped        metric.Int64Counter
	accepted       metric.Float64Histogram
	lookupFailures metric.Int64Counter
	rendersRefused metric.Int64Counter
	sendAttempts   metric.Int64Counter
}

// newSignals installs the process's meter provider, whose resource names the process as service,
// and creates Notifications' own instruments. Every error of the telemetry goes to logger.
func newSignals(logger *slog.Logger) (*signals, error) {
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		logger.Warn("the telemetry failed", "error", err)
	}))
	registry := prometheus.NewRegistry()
	exporter, err := otelprometheus.New(otelprometheus.WithRegisterer(registry))
	if err != nil {
		return nil, err
	}
	provider := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(exporter),
		sdkmetric.WithResource(resource.NewSchemaless(attribute.String("service.name", slug))),
	)
	otel.SetMeterProvider(provider)

	// One scrape at a time, because a scrape reads the database, and the scrapes of whoever can
	// reach the listener must never take the pool's connections from the consumers and the jobs.
	s := &signals{
		scrape: promhttp.HandlerFor(registry, promhttp.HandlerOpts{MaxRequestsInFlight: 1}),
		meter:  provider.Meter(meterName),
	}
	if s.skipped, err = s.meter.Int64Counter("notifications.events.skipped", metric.WithUnit("{event}"),
		metric.WithDescription("The events of a subscribed family that Notifications does not use, by event type.")); err != nil {
		return nil, err
	}
	// An event is accepted within seconds while its neighbours answer, and waits uncommitted for as
	// long as a lookup fails, so the buckets reach an hour.
	if s.accepted, err = s.meter.Float64Histogram("notifications.acceptance.duration", metric.WithUnit("s"),
		metric.WithDescription("The time from an event that its producer committed to its acceptance, by event type."),
		metric.WithExplicitBucketBoundaries(0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900, 3600)); err != nil {
		return nil, err
	}
	if s.lookupFailures, err = s.meter.Int64Counter("notifications.lookups.failed", metric.WithUnit("{lookup}"),
		metric.WithDescription("Lookups that could not be answered, by neighbour, status and problem code.")); err != nil {
		return nil, err
	}
	if s.rendersRefused, err = s.meter.Int64Counter("notifications.renders.refused", metric.WithUnit("{render}"),
		metric.WithDescription("Notification renders refused before a send attempt, by template and reason.")); err != nil {
		return nil, err
	}
	if s.sendAttempts, err = s.meter.Int64Counter("notifications.send_attempts", metric.WithUnit("{attempt}"),
		metric.WithDescription("The send attempts whose outcome was recorded, by outcome and the SMTP phase reached.")); err != nil {
		return nil, err
	}
	return s, nil
}

// skippedEvent counts an event that Notifications does not use, by its type.
func (s *signals) skippedEvent(ctx context.Context, eventType string) {
	s.skipped.Add(ctx, 1, metric.WithAttributes(attribute.String("event.type", eventType)))
}

// acceptedEvent records the time from an event that its producer committed at occurred to its
// acceptance, now, by its type.
func (s *signals) acceptedEvent(ctx context.Context, eventType string, occurred time.Time) {
	s.accepted.Record(ctx, max(0, time.Since(occurred)).Seconds(),
		metric.WithAttributes(attribute.String("event.type", eventType)))
}

// lookupFailed counts a lookup of neighbour that could not be answered, by the status and the code
// of its answer.
func (s *signals) lookupFailed(ctx context.Context, neighbour string, status int, code string) {
	s.lookupFailures.Add(ctx, 1, metric.WithAttributes(
		attribute.String("neighbour", neighbour),
		attribute.String("status", strconv.Itoa(status)),
		attribute.String("code", code),
	))
}

// renderRefused counts a refused render by its template and reason.
func (s *signals) renderRefused(ctx context.Context, template string, reason templates.RefusalReason) {
	s.rendersRefused.Add(ctx, 1, metric.WithAttributes(
		attribute.String("template.key", template),
		attribute.String("reason", string(reason)),
	))
}

// noPhase labels a send attempt recorded without a phase: one that a stopped run left, whose phase
// only that run knew.
const noPhase = "none"

// attemptRecorded counts a send attempt whose outcome was recorded, by its outcome and phase.
func (s *signals) attemptRecorded(ctx context.Context, outcome notifications.Outcome, phase string) {
	if phase == "" {
		phase = noPhase
	}
	s.sendAttempts.Add(ctx, 1, metric.WithAttributes(
		attribute.String("outcome", string(outcome)),
		attribute.String("smtp.phase", phase),
	))
}

// backlogTimeout bounds the reading of the ledger's backlog for one scrape.
const backlogTimeout = 2 * time.Second

// observe reports what the ledger holds at each scrape: the notification deliveries in each state,
// also in a state that none is in, the age of the oldest Ready one, and how long the oldest
// Uncertain one has been uncertain. Every instance reports the same values, read from the one
// database. A scrape while the ledger cannot be read reports none of them.
func (s *signals) observe(ledger *postgres.Ledger) error {
	notificationDeliveries, err := s.meter.Int64ObservableGauge("notifications.deliveries", metric.WithUnit("{notification_delivery}"),
		metric.WithDescription("The notification deliveries, by state."))
	if err != nil {
		return err
	}
	oldestReady, err := s.meter.Float64ObservableGauge("notifications.deliveries.oldest_ready_age", metric.WithUnit("s"),
		metric.WithDescription("How long the oldest Ready notification delivery has waited since its acceptance, or 0 without one."))
	if err != nil {
		return err
	}
	oldestUncertain, err := s.meter.Float64ObservableGauge("notifications.deliveries.oldest_uncertain_age", metric.WithUnit("s"),
		metric.WithDescription("How long the oldest uncertain send has been uncertain, or 0 without one."))
	if err != nil {
		return err
	}
	_, err = s.meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		ctx, cancel := context.WithTimeout(ctx, backlogTimeout)
		defer cancel()
		held, err := ledger.Backlog(ctx)
		if err != nil {
			return err
		}
		for _, state := range notifications.States {
			o.ObserveInt64(notificationDeliveries, held.NotificationDeliveries[state], metric.WithAttributes(attribute.String("state", string(state))))
		}
		o.ObserveFloat64(oldestReady, held.OldestReady.Seconds())
		o.ObserveFloat64(oldestUncertain, held.OldestUncertain.Seconds())
		return nil
	}, notificationDeliveries, oldestReady, oldestUncertain)
	return err
}

// tracesPath is the path of OTLP's receiver of spans over HTTP.
const tracesPath = "/v1/traces"

// exportTimeout bounds each attempt to export spans to the OpenTelemetry Collector, and the export
// of the last spans when an instance stops.
const exportTimeout = 10 * time.Second

// collector returns the exporter that sends spans to the OpenTelemetry Collector at address, an
// https one, over OTLP/HTTP, verifying the Collector's certificate against the installation's
// certificate authority (ADR 0039).
func collector(ctx context.Context, address string, authority *x509.CertPool) (sdktrace.SpanExporter, error) {
	return otlptracehttp.New(ctx,
		otlptracehttp.WithEndpointURL(strings.TrimSuffix(address, "/")+tracesPath),
		otlptracehttp.WithTLSClientConfig(clients.TLSConfig(authority)),
		otlptracehttp.WithTimeout(exportTimeout))
}
