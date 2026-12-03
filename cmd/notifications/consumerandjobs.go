package main

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/ancyloce/contelys-cloud-libs-service/config"
	"github.com/ancyloce/contelys-cloud-libs-service/inbox"
	"github.com/ancyloce/contelys-cloud-libs-service/jobqueue"
	"github.com/ancyloce/contelys-cloud-libs-service/tokens"

	"github.com/ancyloce/contelys-cloud-notifications/internal/application/acceptance"
	"github.com/ancyloce/contelys-cloud-notifications/internal/application/retention"
	"github.com/ancyloce/contelys-cloud-notifications/internal/application/sending"
	"github.com/ancyloce/contelys-cloud-notifications/internal/application/templates"
	"github.com/ancyloce/contelys-cloud-notifications/internal/domain/notifications"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/clients"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/clients/organizationaccess"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/events"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/postgres"
	"github.com/ancyloce/contelys-cloud-notifications/internal/interfaces/consumers"
	"github.com/ancyloce/contelys-cloud-notifications/internal/interfaces/jobs"
)

const (
	// consumerBackoff is how long each consumer waits before it hands over again an event whose
	// acceptance failed, as while a lookup cannot be answered, or whose effect did not commit, as an
	// erasure's may not.
	consumerBackoff = 2 * time.Second
	// tokenTimeout bounds each request of a workload token from Identity.
	tokenTimeout = 5 * time.Second
	// recordWithin is the time that a run of the send job leaves itself, beside the check and the
	// send deadline, to record the outcome.
	recordWithin = 30 * time.Second
	// stopWithin is how long a stopping instance waits for the runs of its send jobs to end.
	stopWithin = 5 * time.Second
	// meterName names Notifications' own instruments.
	meterName = "github.com/ancyloce/contelys-cloud-notifications"
)

// consumerAndJobs is what serve runs beside its health endpoints once the migrations have applied:
// the inbox consumers of Organization Access's organization family and of Identity's principal
// family, and the River client of the send jobs, which it starts and stops together.
type consumerAndJobs struct {
	jobs      postgres.Jobs
	consumers []*inbox.Consumer
	logger    *slog.Logger
}

// sendTiming returns the send queue's job timeout and rescue time for the send deadline. A run
// checks the recipient, with a workload token and one more of each after a 401, makes one send
// attempt within the send deadline and records its outcome. River rescues a run that took longer
// than its timeout only after the rescue time, which is therefore longer. Every term is positive,
// so the send deadline is shorter than the job timeout, and the job timeout than the rescue time,
// for any configured timeouts.
func sendTiming(deadline time.Duration) (timeout, rescueAfter time.Duration) {
	check := 2 * (tokenTimeout + organizationaccess.CallTimeout)
	timeout = check + deadline + recordWithin
	return timeout, timeout + time.Minute
}

// newConsumerAndJobs builds the consumers, the send jobs and the periodic jobs over the ledger,
// with the clients of the neighbours that they ask through Edge's internal listener.
func newConsumerAndJobs(logger *slog.Logger, store *config.Store[settings], pool *pgxpool.Pool, ledger *postgres.Ledger, catalogue *templates.Catalogue) (*consumerAndJobs, error) {
	s := store.Current().Values
	meter := otel.Meter(meterName)
	lookupFailures, err := meter.Int64Counter("notifications.lookups.failed", metric.WithUnit("{lookup}"),
		metric.WithDescription("Lookups that could not be answered, by neighbour, status and problem code."))
	if err != nil {
		return nil, err
	}
	rendersRefused, err := meter.Int64Counter("notifications.renders.refused", metric.WithUnit("{render}"),
		metric.WithDescription("Notification renders refused before a send attempt, by template and reason."))
	if err != nil {
		return nil, err
	}
	lookupFailed := func(ctx context.Context, status int, code string) {
		lookupFailures.Add(ctx, 1, metric.WithAttributes(
			attribute.String("neighbour", organizationaccess.Slug),
			attribute.String("status", strconv.Itoa(status)),
			attribute.String("code", code),
		))
		logger.WarnContext(ctx, "a lookup could not be answered", "neighbour", organizationaccess.Slug, "status", status, "code", code)
	}
	renderRefused := func(ctx context.Context, template string, reason templates.RefusalReason) {
		rendersRefused.Add(ctx, 1, metric.WithAttributes(
			attribute.String("template.key", template),
			attribute.String("reason", string(reason)),
		))
	}
	base, err := clients.Transport(s.TLS.Authority)
	if err != nil {
		return nil, err
	}
	holder, err := tokens.NewHolder(tokens.HolderOptions{
		WorkloadTokens: strings.TrimSuffix(s.Internal.URL, "/") + "/identity/internal/v1/workload-tokens",
		Client:         &http.Client{Transport: base, Timeout: tokenTimeout},
		Deployable:     slug,
		SecretFile:     s.Internal.SecretFile,
		Logger:         logger,
	})
	if err != nil {
		return nil, err
	}
	invitations, err := organizationaccess.New(s.Internal.URL, holder.Transport(organizationaccess.Slug, base), lookupFailed)
	if err != nil {
		return nil, err
	}

	var mailer sending.Mailer
	var deadline time.Duration
	if s.emailEnabled() {
		server, err := mailServer(s)
		if err != nil {
			return nil, err
		}
		mailer, deadline = server, server.Deadline()
	}
	sender := sending.New(ledger, invitations, mailer, catalogue, func() sending.Settings {
		v := store.Current().Values
		return sending.Settings{
			EmailEnabled: v.emailEnabled(), Paused: v.Send.Paused, LinksBase: v.Links.Base,
			Backoff:      notifications.Backoff{Attempts: v.Send.Attempts, First: v.Send.Backoff.First, Longest: v.Send.Backoff.Longest},
			SendDeadline: deadline,
		}
	}, logger, renderRefused)

	retainer := retention.New(ledger, func() retention.Periods {
		v := store.Current().Values
		return retention.Periods{PersonalData: v.Retention.PersonalData, Identities: v.Retention.Identities}
	}, logger)

	timeout, rescueAfter := sendTiming(deadline)
	workers := river.NewWorkers()
	jobs.Register(workers, sender, timeout)
	client, err := jobqueue.New(pool, jobqueue.Options{
		Workers: workers,
		Queues: map[string]jobqueue.Queue{
			river.QueueDefault: {Concurrency: 1},
			sending.Queue:      {Concurrency: s.Send.Concurrency},
		},
		Periodic:    []jobqueue.Periodic{inbox.Purging(workers, pool), jobs.Retaining(workers, retainer)},
		RescueAfter: rescueAfter,
		Logger:      logger,
	})
	if err != nil {
		return nil, err
	}

	skippedEvents, err := meter.Int64Counter("notifications.events.skipped", metric.WithUnit("{event}"),
		metric.WithDescription("The events of a subscribed family that Notifications does not use, by event type."))
	if err != nil {
		return nil, err
	}
	skipped := func(ctx context.Context, eventType string) {
		skippedEvents.Add(ctx, 1, metric.WithAttributes(attribute.String("event.type", eventType)))
	}
	invitationsHandler := consumers.Invitations{
		Decode:  events.Organization,
		Accept:  acceptance.New(ledger, invitations, catalogue).InvitationIssued,
		Record:  postgres.NewRecorder(client).Record,
		Skipped: skipped,
		Logger:  logger,
	}
	invitationsConsumer, err := inbox.New(pool, inbox.Options{
		Subscriber: slug, Subscription: consumers.InvitationsSubscription, Topic: consumers.OrganizationTopic,
		Brokers: s.Kafka.Brokers, Backoff: consumerBackoff, Logger: logger,
	}, invitationsHandler.Handle)
	if err != nil {
		return nil, err
	}
	// The subscription "principals" starts from the position that Notifications' database records,
	// never from the offset committed to Kafka, so that a restored database applies again every
	// erasure after the point it was restored to (design, section 03).
	principalsHandler := consumers.Principals{Decode: events.Principal, Erase: postgres.Erase, Skipped: skipped, Logger: logger}
	principalsConsumer, err := inbox.New(pool, inbox.Options{
		Subscriber: slug, Subscription: consumers.PrincipalsSubscription, Topic: consumers.PrincipalTopic,
		Brokers: s.Kafka.Brokers, Backoff: consumerBackoff, KeepPosition: true, Logger: logger,
	}, principalsHandler.Handle)
	if err != nil {
		return nil, err
	}
	return &consumerAndJobs{jobs: client, consumers: []*inbox.Consumer{invitationsConsumer, principalsConsumer}, logger: logger}, nil
}

// run works the send jobs and consumes the subscriptions until ctx ends. Each consumer then leaves
// its consumer group, so that another instance takes the partitions at once, and the runs of the
// send jobs end, within stopWithin.
func (c *consumerAndJobs) run(ctx context.Context) {
	if err := c.jobs.Start(context.WithoutCancel(ctx)); err != nil {
		c.logger.Error("the send jobs cannot start", "error", err)
		return
	}
	var consuming sync.WaitGroup
	for _, consumer := range c.consumers {
		consuming.Go(func() { consumer.Run(ctx) })
	}
	consuming.Wait()
	stopping, cancel := context.WithTimeout(context.WithoutCancel(ctx), stopWithin)
	defer cancel()
	if err := c.jobs.Stop(stopping); err != nil {
		c.logger.Warn("the send jobs did not stop in time", "error", err)
	}
}
