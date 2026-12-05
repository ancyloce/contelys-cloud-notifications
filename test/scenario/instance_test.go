//go:build scenario

package scenario

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.yaml.in/yaml/v3"
)

// image is the image under test: the one that the image target built, or the tag of it that
// SCENARIO_IMAGE_TAG names. A run that tests a build of its own tags the build and sets the
// variable, so that a parallel run's build under the same name does not replace it.
var image = tagged("contelys/notifications", os.Getenv("SCENARIO_IMAGE_TAG"))

// tagged is repository with tag, or repository alone when tag is empty.
func tagged(repository, tag string) string {
	if tag == "" {
		return repository
	}
	return repository + ":" + tag
}

const (
	// hostGateway is how the container reaches the fakes that run in this process.
	hostGateway = "host.docker.internal"
	// listener is the container port of Notifications' health endpoints, served over TLS with a
	// certificate for serverName.
	listener   = "8443/tcp"
	serverName = "notifications"
	// configDir is where the image reads its configuration, and secretsDir its secrets as files.
	configDir  = "/etc/notifications"
	secretsDir = configDir + "/secrets"
	revision   = "0123456789abcdef0123456789abcdef01234567"
	// workloadSecret is Notifications' secret, which it presents to Identity for its workload tokens.
	workloadSecret = "scenario-workload-secret"
)

// databases numbers the scenarios' databases.
var databases atomic.Int64

// newDatabase creates an empty database of the scenario's own and returns its name.
func newDatabase(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, env.admin)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	name := fmt.Sprintf("notifications_%d", databases.Add(1))
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	return name
}

// admin runs statement in the scenario's database as its owner, and returns how many rows it
// changed.
func admin(t *testing.T, database, statement string, args ...any) int64 {
	t.Helper()
	ctx := context.Background()
	config, err := pgx.ParseConfig(env.admin)
	if err != nil {
		t.Fatal(err)
	}
	config.Database = database
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	tag, err := conn.Exec(ctx, statement, args...)
	if err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
	return tag.RowsAffected()
}

// database is the name of the scenario's database, which the defaults created.
func (s settings) database() string {
	url := s["database"].(map[string]any)["url"].(string)
	name := url[strings.LastIndex(url, "/")+1:]
	return name[:strings.Index(name, "?")]
}

// settings is the configuration file that Ansible would render for one instance, in the keys of
// the spec's table and those that reach the database, Kafka, Edge's internal listener and the
// instance's own TLS listener.
type settings map[string]any

// defaults is a valid configuration that reaches the run's PostgreSQL, Kafka and Mailpit, with a
// database of the scenario's own.
func defaults(t *testing.T) settings {
	t.Helper()
	return settings{
		"revision": revision,
		"listen":   ":8443",
		"tls": map[string]any{
			"certificate": configDir + "/tls.crt",
			"key":         secretsDir + "/tls.key",
			"authority":   configDir + "/ca.crt",
		},
		"database": map[string]any{
			"url":           "postgres://" + databaseUser + "@" + postgresHost + ":5432/" + newDatabase(t) + "?sslmode=disable",
			"password_file": secretsDir + "/database-password",
		},
		"kafka":    map[string]any{"brokers": []string{kafkaHost + ":9092"}},
		"internal": map[string]any{"url": "https://" + hostGateway + ":1", "secret_file": secretsDir + "/workload-secret"},
		"smtp": map[string]any{
			"host":     hostGateway,
			"port":     env.smtpProxy.port(),
			"tls":      "starttls",
			"ca":       configDir + "/smtp-ca.crt",
			"from":     "notifications@example.test",
			"timeouts": map[string]any{"connect": "5s", "command": "5s", "content": "30s"},
		},
		"email":     map[string]any{"enabled": true},
		"send":      map[string]any{"paused": false, "concurrency": 4, "attempts": 5, "backoff": map[string]any{"first": "1m", "longest": "1h"}},
		"links":     map[string]any{"base": "https://app.example.test"},
		"retention": map[string]any{"personalData": "720h", "identities": "384h"},
		"telemetry": map[string]any{"collector_url": traces.url()},
	}
}

// set replaces the setting at a dotted path, such as "smtp.tls".
func (s settings) set(path string, value any) settings {
	keys := strings.Split(path, ".")
	tree := map[string]any(s)
	for _, key := range keys[:len(keys)-1] {
		tree = tree[key].(map[string]any)
	}
	tree[keys[len(keys)-1]] = value
	return s
}

// instance is one running Notifications container.
type instance struct {
	container *testcontainers.DockerContainer
	// sampled is set once the instance is in the run's sample (N14).
	sampled bool
}

// files are what the instance reads: its configuration, the certificates and its secrets.
func files(t *testing.T, s settings, omit ...string) []testcontainers.ContainerFile {
	t.Helper()
	config, err := yaml.Marshal(map[string]any(s))
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := env.ca.Issue(serverName, "localhost")
	if err != nil {
		t.Fatal(err)
	}
	all := map[string][]byte{
		configDir + "/config.yaml":        config,
		configDir + "/tls.crt":            certificate.PEM,
		secretsDir + "/tls.key":           certificate.KeyPEM,
		configDir + "/ca.crt":             env.ca.PEM,
		configDir + "/smtp-ca.crt":        env.ca.PEM,
		secretsDir + "/database-password": []byte(databasePassword + "\n"),
		secretsDir + "/workload-secret":   []byte(workloadSecret + "\n"),
		smtpPasswordFile:                  []byte(smtpPassword + "\n"),
	}
	var out []testcontainers.ContainerFile
	for path, content := range all {
		if !slices.Contains(omit, path) {
			out = append(out, testcontainers.ContainerFile{Reader: bytes.NewReader(content), ContainerFilePath: path, FileMode: 0o644})
		}
	}
	return out
}

// start starts an instance with the settings, and waits until it is live.
func start(t *testing.T, s settings, omit ...string) *instance {
	t.Helper()
	return run(t, s, wait.ForHTTP("/livez").WithPort(listener).WithTLS(true, clientTLS()).
		WithStartupTimeout(30*time.Second), omit...)
}

// run starts an instance with the settings and waits as ready says.
func run(t *testing.T, s settings, ready wait.Strategy, omit ...string) *instance {
	t.Helper()
	c, err := testcontainers.Run(context.Background(), image,
		network.WithNetwork(nil, env.network),
		testcontainers.WithExposedPorts(listener),
		testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
			hc.ExtraHosts = append(hc.ExtraHosts, hostGateway+":host-gateway")
		}),
		testcontainers.WithFiles(files(t, s, omit...)...),
		testcontainers.WithWaitStrategy(ready),
	)
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatalf("start Notifications: %v\n%s", err, logsOf(c))
	}
	n := &instance{container: c}
	t.Cleanup(func() {
		sampleInstance(t, n)
		if t.Failed() {
			t.Logf("Notifications' log:\n%s", logsOf(c))
		}
	})
	return n
}

// rewriteConfig applies a live configuration change to an already-running container.
func rewriteConfig(t *testing.T, n *instance, s settings) {
	t.Helper()
	config, err := yaml.Marshal(map[string]any(s))
	if err != nil {
		t.Fatal(err)
	}
	if err := n.container.CopyToContainer(context.Background(), config, configDir+"/config.yaml", 0o644); err != nil {
		t.Fatalf("rewrite Notifications config: %v", err)
	}
}

// applyWithin bounds how long an instance takes to apply a live change of its configuration, which
// its configuration store reads again every second.
const applyWithin = 30 * time.Second

// applyLive rewrites the instance's configuration under a new revision, and waits until the
// instance has applied it without a restart.
func applyLive(t *testing.T, n *instance, s settings) {
	t.Helper()
	next := make([]byte, 20)
	if _, err := rand.Read(next); err != nil {
		t.Fatal(err)
	}
	s["revision"] = hex.EncodeToString(next)
	rewriteConfig(t, n, s)
	poll(t, applyWithin, 200*time.Millisecond, func() (string, bool) {
		applied := n.revision(t)
		return applied, applied == s["revision"]
	}, func(applied string) string {
		return fmt.Sprintf("the instance applies the revision %s, not %s", applied, s["revision"])
	})
}

// stopInstance stops the instance as an orchestrator does, with SIGTERM and time to stop, and
// removes its container. Its database stays.
func stopInstance(t *testing.T, n *instance) {
	t.Helper()
	sampleInstance(t, n)
	if err := testcontainers.TerminateContainer(n.container); err != nil {
		t.Fatalf("stop Notifications: %v", err)
	}
}

// killInstance stops the instance as a crash does: Docker sends SIGKILL right after SIGTERM, so
// nothing that waits on the network ends before the process does. Its log stays readable.
func killInstance(t *testing.T, n *instance) {
	t.Helper()
	noGrace := time.Duration(0)
	if err := n.container.Stop(context.Background(), &noGrace); err != nil {
		t.Fatalf("kill Notifications: %v", err)
	}
}

func logsOf(c *testcontainers.DockerContainer) string {
	if c == nil {
		return ""
	}
	r, err := c.Logs(context.Background())
	if err != nil {
		return err.Error()
	}
	defer r.Close()
	out, _ := io.ReadAll(r)
	return string(out)
}

// clientTLS verifies the instance's certificate against the run's authority.
func clientTLS() *tls.Config {
	return &tls.Config{RootCAs: env.ca.Pool(), ServerName: serverName}
}

// readiness is the body of GET /readyz, as the shared service library writes it.
type readiness struct {
	Ready  bool `json:"ready"`
	Checks []struct {
		Name     string `json:"name"`
		Required bool   `json:"required"`
		OK       bool   `json:"ok"`
	} `json:"checks"`
}

// check reports whether the named check passed, and fails the scenario if the answer lacks it.
func (r readiness) check(t *testing.T, name string) (ok, required bool) {
	t.Helper()
	for _, c := range r.Checks {
		if c.Name == name {
			return c.OK, c.Required
		}
	}
	t.Fatalf("the readiness answer has no check %q: %+v", name, r)
	return false, false
}

// readiness asks the instance once.
func (n *instance) readiness(t *testing.T) readiness {
	t.Helper()
	endpoint, err := n.container.PortEndpoint(context.Background(), listener, "https")
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: clientTLS()}}
	response, err := client.Get(endpoint + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	defer response.Body.Close()
	var answer readiness
	if err := json.NewDecoder(response.Body).Decode(&answer); err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	if (response.StatusCode == http.StatusOK) != answer.Ready {
		t.Fatalf("GET /readyz answered %d with ready %v", response.StatusCode, answer.Ready)
	}
	return answer
}

// eventually asks the instance until done holds for its readiness, for at most 30 seconds, and
// returns the last answer.
func (n *instance) eventually(t *testing.T, what string, done func(readiness) bool) readiness {
	t.Helper()
	return poll(t, 30*time.Second, 200*time.Millisecond, func() (readiness, bool) {
		answer := n.readiness(t)
		return answer, done(answer)
	}, func(last readiness) string {
		return fmt.Sprintf("%s: the last readiness answer was %+v", what, last)
	})
}

// stays asks the instance until d has passed, and returns the first answer that is ready, or the
// last one, so that an instance that becomes ready for a moment is caught.
func (n *instance) stays(t *testing.T, d time.Duration) readiness {
	t.Helper()
	deadline := time.Now().Add(d)
	for {
		answer := n.readiness(t)
		if answer.Ready || time.Now().After(deadline) {
			return answer
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// ready waits until the instance reports ready.
func (n *instance) ready(t *testing.T) readiness {
	t.Helper()
	return n.eventually(t, "the instance never became ready", func(r readiness) bool { return r.Ready })
}
