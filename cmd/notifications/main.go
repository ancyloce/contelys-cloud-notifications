// Command notifications is the composition root of Notifications (Notifications ADR 0002). Its
// subcommand serve runs the event consumer and the send jobs in one process, and serves the
// shared service library's liveness and readiness endpoints over TLS. The subcommand health checks
// readiness for Docker and Compose without a shell, and show, list and recover are the operator
// commands.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata" // the image FROM scratch has no time-zone database

	"github.com/ancyloce/contelys-cloud-libs-service/config"
	"github.com/ancyloce/contelys-cloud-libs-service/health"
	"github.com/ancyloce/contelys-cloud-libs-service/inbox"
	"github.com/ancyloce/contelys-cloud-libs-service/jobqueue"
	"github.com/ancyloce/contelys-cloud-libs-service/telemetry"

	"github.com/ancyloce/contelys-cloud-notifications/internal/application/templates"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/clients"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/clients/identity"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/kafka"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/mail"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/postgres"
	"github.com/ancyloce/contelys-cloud-notifications/internal/interfaces/commands"
)

// slug is the deployable's slug, which names it in its telemetry and to its neighbours.
const slug = "notifications"

// migrationWait is how long an instance waits before it tries its migrations again.
const migrationWait = 2 * time.Second

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Stdout))
}

// usage names the subcommands: serve, health and the operator commands that commands.Names holds.
var usage = "usage: notifications serve|health|" + strings.Join(commands.Names, "|") + " -config <file> [arguments]"

// run runs one subcommand and returns the process's exit code. It writes its logs and its answer
// to out.
func run(ctx context.Context, args []string, out io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(out, usage)
		return 2
	}
	switch args[0] {
	case "serve":
		return serve(ctx, args[1:], out)
	case "health":
		return checkHealth(ctx, args[1:], out)
	default:
		if slices.Contains(commands.Names, args[0]) {
			return operate(ctx, args[0], args[1:], out)
		}
		fmt.Fprintln(out, usage)
		return 2
	}
}

// operatorTimeout bounds an operator command.
const operatorTimeout = 30 * time.Second

// operate runs the operator command name against the database that the configuration file names.
// It exits 0 once the command answered, 1 when the ledger holds no such notification or cannot
// answer or write, and 2 for a command line or a configuration that it cannot use.
func operate(ctx context.Context, name string, args []string, out io.Writer) int {
	path, command, err := commands.Parse(name, args, out)
	if err != nil {
		return 2
	}
	store, err := config.Open(path, config.Options[settings]{Validate: validate, Live: live})
	if err != nil {
		fmt.Fprintf(out, "notifications %s: the configuration was refused: %v\n", name, err)
		return 2
	}
	s := store.Current().Values
	pool, err := postgres.Open(ctx, s.Database.URL, s.Database.PasswordFile)
	if err != nil {
		fmt.Fprintf(out, "notifications %s: %v\n", name, err)
		return 2
	}
	defer pool.Close()
	ledger, err := postgres.NewLedger(pool)
	if err != nil {
		fmt.Fprintf(out, "notifications %s: %v\n", name, err)
		return 1
	}
	ctx, cancel := context.WithTimeout(ctx, operatorTimeout)
	defer cancel()
	return command.Run(ctx, ledger, out)
}

// configPath reads the -config flag of a subcommand.
func configPath(name string, args []string, out io.Writer) (string, bool) {
	flags := flag.NewFlagSet(slug+" "+name, flag.ContinueOnError)
	flags.SetOutput(out)
	path := flags.String("config", "", "the configuration file that Ansible renders")
	if err := flags.Parse(args); err != nil || *path == "" {
		fmt.Fprintln(out, usage)
		return "", false
	}
	return *path, true
}

// serve runs until ctx ends or the process receives SIGTERM or SIGINT.
func serve(ctx context.Context, args []string, out io.Writer) int {
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGTERM, os.Interrupt)
	defer stop()
	path, ok := configPath("serve", args, out)
	if !ok {
		return 2
	}

	// Every log line and span is redacted before it leaves (design, section 10). The spans are
	// dropped until the configuration names the OpenTelemetry Collector.
	spans := &redactedSpans{}
	logger, shutdown := telemetry.Setup(slug, spans, out)
	logger = slog.New(redacting{logger.Handler()})
	defer func() { _ = shutdown(context.WithoutCancel(ctx)) }()

	store, err := config.Open(path, config.Options[settings]{Validate: validate, Live: live})
	if err != nil {
		logger.Error("the configuration was refused", "error", err)
		return 1
	}
	go store.Watch(ctx, time.Second, func(err error) {
		if errors.Is(err, config.ErrRestartRequired) {
			logger.Warn("a changed configuration waits for the next restart", "error", err)
			return
		}
		logger.Error("a changed configuration was refused", "error", err)
	})
	s := store.Current().Values
	if s.Telemetry.CollectorURL != "" {
		authority, err := clients.Authority(s.TLS.Authority)
		if err != nil {
			logger.Error("the spans cannot be sent", "error", err)
			return 1
		}
		exporter, err := collector(ctx, s.Telemetry.CollectorURL, authority)
		if err != nil {
			logger.Error("the spans cannot be sent", "error", err)
			return 1
		}
		spans.sendTo(exporter)
	}
	signals, err := newSignals(logger)
	if err != nil {
		logger.Error("the signals cannot be set up", "error", err)
		return 1
	}

	pool, err := postgres.Open(ctx, s.Database.URL, s.Database.PasswordFile)
	if err != nil {
		logger.Error("the database cannot be used", "error", err)
		return 1
	}
	defer pool.Close()
	ledger, err := postgres.NewLedger(pool)
	if err != nil {
		logger.Error("the migrations cannot be read", "error", err)
		return 1
	}
	if err := signals.observe(ledger); err != nil {
		logger.Error("the signals cannot be set up", "error", err)
		return 1
	}
	// The templates are embedded, so only a defective image fails to load them; it then never
	// reports ready and neither consumes nor sends.
	catalogue, templatesErr := templates.Load()
	if templatesErr != nil {
		logger.Error("the templates cannot be loaded", "error", templatesErr)
	}
	brokersTLS, err := kafkaTLS(s)
	if err != nil {
		logger.Error("Kafka's TLS cannot be configured", "error", err)
		return 1
	}
	var consumerAndJobs *consumerAndJobs
	if templatesErr == nil {
		if consumerAndJobs, err = newConsumerAndJobs(logger, store, pool, ledger, catalogue, signals, brokersTLS); err != nil {
			logger.Error("the consumer and the send jobs cannot be configured", "error", err)
			return 1
		}
	}

	checks := []health.Check{
		{Name: "database", Required: true, Run: ledger.Readable},
		{Name: "migrations", Required: true, Run: ledger.Migrated},
		{Name: "templates", Required: true, Run: func(context.Context) error { return templatesErr }},
	}
	neighbours, err := neighbourSignals(ctx, logger, s, brokersTLS)
	if err != nil {
		logger.Error("a neighbour cannot be configured", "error", err)
		return 1
	}
	checks = append(checks, neighbours...)
	handler := http.NewServeMux()
	handler.Handle(metricsPath, signals.scrape)
	handler.Handle("/", health.Handler(func() (string, string) {
		snapshot := store.Current()
		return snapshot.Revision, snapshot.Digest
	}, checks...))

	// The consumer and the send jobs start once the ledger's, the inbox's and River's migrations
	// have applied, and stop before serve returns.
	working, stopWork := context.WithCancel(ctx)
	worked := make(chan struct{})
	go func() {
		defer close(worked)
		migrated := ledger.Migrate(working, migrationWait, func(err error) {
			logger.Warn("the migrations wait", "error", err)
		}, inbox.Migrate, jobqueue.Migrate)
		if migrated && consumerAndJobs != nil {
			consumerAndJobs.run(working)
		}
	}()
	code := listen(ctx, logger, s, handler)
	stopWork()
	<-worked
	return code
}

// kafkaTLS is the TLS of the connections to Kafka: nil without kafka.tls, and otherwise TLS that
// verifies each broker against tls.authority (ADR 0039).
func kafkaTLS(s settings) (*tls.Config, error) {
	if !s.Kafka.TLS {
		return nil, nil
	}
	authority, err := clients.Authority(s.TLS.Authority)
	if err != nil {
		return nil, err
	}
	return clients.TLSConfig(authority), nil
}

// neighbourSignals are the readiness signals of Kafka, reached with brokersTLS, Identity and the
// mail server, which never take the instance out of routing, and the warning of plain SMTP.
func neighbourSignals(ctx context.Context, logger *slog.Logger, s settings, brokersTLS *tls.Config) ([]health.Check, error) {
	brokers, err := kafka.Open(s.Kafka.Brokers, brokersTLS)
	if err != nil {
		return nil, err
	}
	context.AfterFunc(ctx, brokers.Close)
	transport, err := clients.Transport(s.TLS.Authority)
	if err != nil {
		return nil, err
	}
	identityClient, err := identity.New(s.Internal.URL, transport)
	if err != nil {
		return nil, err
	}
	checks := []health.Check{
		{Name: "kafka", Run: watch(ctx, brokers.Reachable)},
		{Name: "identity", Run: watch(ctx, identityClient.Reachable)},
	}
	if !s.emailEnabled() {
		return checks, nil
	}
	server, err := mailServer(s)
	if err != nil {
		return nil, err
	}
	checks = append(checks,
		health.Check{Name: "mail", Run: watch(ctx, server.Reachable)},
		health.Check{Name: "mail-tls", Run: func(context.Context) error {
			if server.TLS == mail.None {
				return errPlainSMTP
			}
			return nil
		}},
	)
	if server.TLS == mail.None {
		logger.Warn("smtp.tls is none: email and the SMTP password travel unencrypted")
	}
	return checks, nil
}

// errPlainSMTP is the warning signal of smtp.tls: none.
var errPlainSMTP = errors.New("smtp.tls is none")

// mailServer is the configured mail server.
func mailServer(s settings) (mail.Server, error) {
	mode, err := mail.ParseTLSMode(s.SMTP.TLS)
	if err != nil {
		return mail.Server{}, err
	}
	roots, err := mail.Roots(s.SMTP.CA)
	if err != nil {
		return mail.Server{}, err
	}
	// The password is read again for each connection; a file that cannot be read at start ends the
	// start with its reason, rather than refusing every send attempt at auth without one.
	if s.SMTP.Username != "" {
		if _, err := os.ReadFile(s.SMTP.PasswordFile); err != nil {
			return mail.Server{}, fmt.Errorf("smtp.password_file: %w", err)
		}
	}
	return mail.Server{
		Host: s.SMTP.Host, Port: s.SMTP.Port, TLS: mode, Roots: roots, From: s.SMTP.From,
		Username: s.SMTP.Username, PasswordFile: s.SMTP.PasswordFile,
		Connect: s.SMTP.Timeouts.Connect, Command: s.SMTP.Timeouts.Command, Content: s.SMTP.Timeouts.Content,
	}, nil
}

// listen serves handler on the instance's TLS listener until ctx ends.
func listen(ctx context.Context, logger *slog.Logger, s settings, handler http.Handler) int {
	server := &http.Server{Addr: s.Listen, Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	served := make(chan error, 1)
	go func() { served <- server.ListenAndServeTLS(s.TLS.Certificate, s.TLS.Key) }()
	logger.Info("serving")

	select {
	case err := <-served:
		logger.Error("the server stopped", "error", err)
		return 1
	case <-ctx.Done():
	}
	stopping, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(stopping); err != nil {
		logger.Error("the server did not stop in time", "error", err)
		return 1
	}
	return 0
}
