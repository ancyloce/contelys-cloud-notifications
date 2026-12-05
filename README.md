# Notifications

Notifications is the Contelys Cloud **domain service** that owns **notifications**, **notification deliveries**, **send attempts**, and **uncertain send** recovery. It consumes domain events from Kafka, freezes recipients and template inputs into its own ledger, and delivers email over SMTP; it exposes no public HTTP API and publishes no domain events.

## Current Scope

Notifications currently implements two Kafka subscriptions (`invitations` and `principals`) and one embedded email template (`organization.invitation`). Additional event subscriptions and templates planned in `docs/DESIGN.md` (such as `ProjectCreated` / `project.created`) are not yet implemented.

## Interfaces

### HTTP Endpoints

Notifications has no business HTTP routes and ships no **route fragment**. Its TLS listener serves operational endpoints only:

| Method & Path | Purpose |
| --- | --- |
| `GET /livez`, `GET /readyz`, `GET /revision` | Liveness, readiness, and build revision probes |
| `GET /metrics` | Prometheus metrics (`MaxRequestsInFlight: 1`) |

### Event Families

Notifications consumes events via a transactional inbox (`libs-service/inbox`) and produces no events.

| Direction | Subscription | Topic | Event Types Handled |
| --- | --- | --- | --- |
| Consumed | `invitations` | `organization-access.organization` | `InvitationIssued` (other types skipped) |
| Consumed | `principals` | `identity.principal` | `PrincipalErased` (DB-tracked offset so restore replays erasures; other types skipped) |

### CLI & Operator Commands

Unlike other domain services, serving requires the explicit `serve` subcommand. Read-only operator commands (`show`, `list`) never print email addresses or template variables.

| Command | Purpose |
| --- | --- |
| `notifications serve -config <file>` | Serve probes/metrics, Kafka consumers, and River sending/retention jobs |
| `notifications health -config <file>` | Probe the running instance's readiness endpoint (used by container `HEALTHCHECK`) |
| `notifications show -config <file> <notification id>` | Inspect one notification by ID (or pass `-event <producer>/<event id>` instead of an ID) |
| `notifications list -config <file> -recipient <principal or invitation id>` | List notifications for a principal or invitation |
| `notifications recover -config <file> -operator <name> -reason <text>` | Record an audited operator recovery for uncertain sends |

## Dependencies & Runtime

- **PostgreSQL**: Notification ledger (`pgx/v5`, `sqlc`, `goose` migrations under `internal/infrastructure/postgres/migrations/`) and River job queue for SMTP sending and periodic retention cleanup.
- **Kafka**: Event consumption via `franz-go`.
- **SMTP server**: Outbound email delivery via `wneessen/go-mail` (`starttls`, `implicit`, or explicit `none`).
- **Edge internal listener**: Used with **workload tokens** to call Identity (token issuance and principal lookup) and Organization Access (invitation lookup).
- **Observability**: Prometheus metrics on `/metrics` with alert rules in [alerts/notifications.rules.yaml](alerts/notifications.rules.yaml); optional OTLP/HTTPS trace export.
- **Container image**: Built by [Dockerfile](Dockerfile) (`FROM scratch` plus Debian `ca-certificates.crt` for public SMTP TLS roots, non-root `65532:65532`, default `serve -config /etc/notifications/config.yaml`, `HEALTHCHECK` via `/notifications health`).

## Configuration

Notifications reads a single YAML file passed via `-config <file>`. Secrets are provided via file paths (`*_file`), never environment variables. See [cmd/notifications/settings.go](cmd/notifications/settings.go) for validation rules.

Five keys reload live without restarting the process: `send.paused`, `send.attempts`, `send.backoff`, `retention.personalData`, and `retention.identities`. All other changes take effect on restart.

| Section | Purpose | Notes |
| --- | --- | --- |
| `listen` | TLS bind address for probes and `/metrics` | Required |
| `tls` | Server `certificate`, `key`, and installation `authority` CA | Required; verifies Edge's internal listener |
| `database` | PostgreSQL `url` (without password) and `password_file` | Required; secret in file |
| `kafka` | `brokers` list and `tls` flag | Required; uses `tls.authority` when `tls: true` |
| `internal` | Edge internal listener `url` and deployable `secret_file` | Required; secret in file for workload tokens |
| `email` | `enabled` boolean | Required explicitly so email is never disabled by omission |
| `smtp` | `host`, `port`, `tls`, `ca`, `from`, optional `username`/`password_file`, and `timeouts` (`connect`, `command`, `content`) | Required when `email.enabled` is `true`; auth forbidden with `tls: none` |
| `send` | `paused`, `concurrency`, `attempts`, and `backoff` (`first`, `longest`) | `paused`, `attempts`, and `backoff` reload live |
| `links` | `base` HTTPS URL used in email links | Required |
| `retention` | `personalData` and `identities` durations | Both reload live |
| `telemetry` | `collector_url` for OTLP/HTTPS spans | Optional; spans dropped if unset |

## Development & Verification

From the **parent repository** root (targets defined in [project.json](project.json)):

```sh
npx nx run notifications:lint          # go vet, gofmt, layers/seams/comments tests, gitleaks (Docker)
npx nx run notifications:test          # unit tests
npx nx run notifications:build         # compile check
npx nx run notifications:image         # build contelys/notifications Docker image
npx nx run notifications:contract-test # contract tests (requires contracts/ mounted)
npx nx run notifications:scenario-test # end-to-end Docker scenarios (depends on image)
```

Standalone inside this **sub-repository**:

```sh
GOWORK=off go test ./...
GOWORK=off go vet ./...
GOWORK=off go build -o /dev/null ./...
docker build --tag contelys/notifications .
```

### Directory Layout

- `cmd/notifications/` — Composition root, configuration loading/live reload, telemetry, and CLI entry points.
- `internal/interfaces/` — Operator CLI (`commands`), Kafka consumers (`consumers`), and River workers (`jobs`).
- `internal/application/` — Use cases (`acceptance`, `retention`, `sending`, `support`, and embedded email `templates`).
- `internal/domain/notifications/` — Notification, delivery, and send-attempt domain model.
- `internal/infrastructure/` — PostgreSQL/sqlc, Kafka consumer/inbox, SMTP client (`mail`), event decoding, and Identity/Organization Access HTTP clients.
- `alerts/` — Prometheus alert rules and rule tests.
- `test/` — `layers`, `seams`, `comments`, `contract`, `scenario`, and test fixtures.

## Related Documents

Paths below resolve in a parent-repository checkout (some design and glossary files are not committed to this sub-repository):

- `contracts/events/organization-access/` and `contracts/events/identity/` — Consumed event schemas.
- `contracts/access/identity.yaml` and `contracts/access/organization-access.yaml` — Workload-token access rules used by Notifications.
- `docs/LAYOUT.md` — Repository layout and Nx target conventions (parent repository).
- `GLOSSARY.md` — Canonical domain terminology (parent repository).
- `docs/DESIGN.md` — Detailed design for Notifications (local working copy).
