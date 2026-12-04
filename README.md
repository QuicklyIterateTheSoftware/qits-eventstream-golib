# qits-eventstream-golib

The platform's event bus client for Go services: the Go side of
qits-eventstream-javalib. A service can announce that something happened, and
consume what happened elsewhere, durably. The far end is qits-events, which
stores the log.

It is one package, `eventstream`, at the module root:

| | |
| --- | --- |
| `Bus` | `New(Options)`, `Publish`, `Run`, `Ready`, `CatchUp`, `CatchUpOne`, `SweepOutbox`. |
| `Event` | what a publisher states: name, payload, optional id, time, description, parent. |
| `Frame` | an event as the log returns it. `Decode(&v)` reads the payload into your own struct. |
| `Listener` | a durable listener: consumer id, names, optional `Selects`, `Handle`. |
| `Migrations` | the schema, as Flyway-named V files (`fs.FS`). |
| `WithCause`, `CauseFrom` | the default causation context, when qits-integrations-golib is not wired in. |

Build and test: `go vet ./... && go test ./...` with Go 1.25. It depends on pgx
only. It does not import qits-integrations-golib (that module cannot be fetched
yet, qits-3108/qits-3109); it takes small interfaces that the integrations
library fills, one line each (below).

## A service, start to finish

```go
import (
	"qits.<QITS_DOMAIN>/qits-eventstream-golib"
	"qits.<QITS_DOMAIN>/qits-integrations-golib/auth"
	"qits.<QITS_DOMAIN>/qits-integrations-golib/db"
	"qits.<QITS_DOMAIN>/qits-integrations-golib/health"
	"qits.<QITS_DOMAIN>/qits-integrations-golib/httpx"
	"qits.<QITS_DOMAIN>/qits-integrations-golib/telemetry"
)

tokens, err := auth.FromEnv()                                  // the service's own qits:system bearer

cfg, err := db.ConfigFromPrefix("QITS_RESOURCE_EVENTSTREAM")   // its own database, not the service's
esdb, err := db.Open(ctx, cfg)                                 // waits while postgres starts
_, err = db.Migrate(ctx, esdb, eventstream.Migrations, db.MigrateOptions{})

bus, err := eventstream.New(eventstream.Options{
	Tokens:        tokens,
	Client:        httpx.NewClient(nil),                        // traceparent, X-Qits-Caller, …
	DB:            esdb,
	Causation:     func(ctx context.Context) string { return httpx.From(ctx).CausationID },
	WithCausation: httpx.WithCausation,
	OnBehalfOf:    func(ctx context.Context) string { return httpx.From(ctx).OnBehalfOf },
	Logger:        telemetry.Logger("eventstream"),
	Listeners: []eventstream.Listener{{
		ConsumerID: "githost.repository-renamed",
		Names:      []string{"RepositoryRenamed"},
		Handle: func(ctx context.Context, tx pgx.Tx, f eventstream.Frame) error {
			var renamed struct{ From, To string }          // a local struct, never the publisher's type
			if err := f.Decode(&renamed); err != nil {
				return err
			}
			return rename(ctx, renamed.From, renamed.To)
		},
	}},
})
go bus.Run(ctx)                                                // outbox sweeper + catch-up, until ctx ends

probes.AddReadiness("eventstream-catchup", bus.Ready)

id, err := bus.Publish(ctx, eventstream.Event{Name: "RepositoryCreated", Payload: created})
```

This sample was compiled against qits-integrations-golib at external/qits-3125.
The deployment declares the database like a Java consumer does:
`resources: postgresql:eventstream:<database>` in `.config/qits/deployments.yml`
gives `QITS_RESOURCE_EVENTSTREAM_URL`, `_USERNAME` and `_PASSWORD`.

`Client: httpx.NewClient(nil)` gets the platform headers without a second
bearer: the bus sets `Authorization` itself from `Tokens` on every call. The
bus uses a copy of the client that never follows a redirect, so the bearer
goes to the events address and nowhere else. A `TokenSource` with an
`Invalidate()` method (as `auth.ClientCredentials` has) drops its token after a
401.

## Configuration

| Field | Default |
| --- | --- |
| `EventsURL` | `QITS_EVENTS_URL`, else `https://events.qits.$QITS_DOMAIN`. An origin only: no path, query or credentials. |
| `Publisher` | `QITS_EVENTSTREAM_PUBLISHER`, else `OTEL_SERVICE_NAME` |
| `Environment` | `QITS_ENVIRONMENT`, else `platform` |
| `Disabled` | `QITS_EVENTSTREAM_ENABLED=false` |
| `PublishTimeout` | 5 s, the inline attempt with its retries |
| `MaxAttempts` | 5 refusals, the inline attempt included |
| `SweepInterval` | 10 s |
| `CatchupInterval` | 5 s (the Java library: 30 s; see "Not yet") |
| `StallBudget` | 5 min |
| `PruneHorizon` | 24 h |

The Java library's default publisher is the Maven `groupId:artifactId`; a Go
service has none, so set `QITS_EVENTSTREAM_PUBLISHER` (or `OTEL_SERVICE_NAME`)
in the deployment.

## Publishing

`Publish` tries the idempotent `PUT /events/api/events/{id}` at once. Within
`PublishTimeout` it rides out an edge switchover: a failed connection, or a
502/503/504 with `Retry-After`, is tried again after 250 ms, doubling. When the
event has not landed by then it goes to the `outbox_event` table, and the
sweeper owns it:

| Answer | Meaning | Outbox |
| --- | --- | --- |
| 200 / 201 | in the log | no row (or the row is deleted) |
| 400 | the id is in the log with other content | `FAILED` at once, WARN |
| other status | something answered no | retry; spends one of `MaxAttempts` |
| none | qits-events is unreachable | retry forever, 1 s · 4ⁿ up to 5 min |

`Publish` returns an error only when the event is not owed by the library: it
could not be built (no name, a malformed id, a payload encoding/json cannot
write) or the outbox could not store it. A cancelled `ctx` does not cut the
publish short.

The envelope is the Java library's, field for field: `description`,
`environment`, `name`, `occurredAt`, `onBehalfOf`, `originTraceId`, `parentId`,
`payload`, `publisher`, keys sorted, nulls written. `payload` is a canonical
JSON string: keys sorted, no insignificant space, null object members left out,
no HTML escaping. `occurredAt` is kept to microseconds and written as Java's
`Instant` writes it, so a retry from the outbox sends the same bytes as the
inline attempt. The parent is `Event.ParentID`, else `Options.Causation(ctx)`.

## Consuming durably

A `Listener` gets every event it selects exactly once in effect, per
(`ConsumerID`, event id):

- `Run` catches every listener up at once and then every `CatchupInterval`: it
  pages `GET /events/api/events?order=asc&limit=200&name=…&cursor=…` forward
  from the listener's watermark.
- A new consumer starts at the head of the log (the newest matching event),
  unless `ReplayFromEpoch` is set.
- Each event is claimed in `consumed_event` and handled in one transaction
  (`tx`). An error or a panic rolls the claim back; the watermark stops before
  the event, and the next sweep offers it again.
- The watermark moves only after a whole page is handled. Claims more than
  `PruneHorizon` below it are pruned.
- The handler's `ctx` carries the event's id as the cause
  (`Options.WithCausation`), so a publish or a call made there records it.
- `ConsumerID` is storage, the same `listener_id` as in the Java library: a
  service moving from Java to Go keeps its position by keeping the id.

The claim transaction is in the eventstream database. A handler that writes to
the service's own database cannot join it: make that write idempotent, since a
handler whose transaction fails after it ran is called again.

## Readiness

`Ready` fits `health.Check`. It fails until one sweep has read every listener to
the head of the log, while a sweep runs past `StallBudget`, and when no sweep
has completed for three catch-up intervals (at least the stall budget). Each
sweep's context ends at the stall budget, so a hung read or a stuck handler
cannot hold the sweep forever. With no listener, or disabled, it never fails.

The Java check is UP during a boot grace; this one is DOWN until caught up
(qits-3129).

## Schema

`Migrations` holds the Java library's `db/eventstream/migration/V1..V6`, byte
for byte. Checked on 2026-12-04 against Flyway 11.7.2 and postgres 17:

- Flyway ran the Java files; `db.Migrate` with `Migrations` then applied 0.
- `db.Migrate` ran `Migrations` on an empty database; `flyway validate` with
  the same files accepted all 6.
- Both histories hold the same version, description, type (`SQL`), script and
  checksum. Only `installed_by`, `installed_on` and `execution_time` differ,
  which Flyway does not validate.

`TestMigrationsMatchTheJavaLibrarysFlywayHistory` holds the recorded
checksums. Never edit a V file: add the next one, here and in the Java library.

## Tests

The postgres tests skip without `QITS_TEST_DATABASE_URL`:

```sh
docker run -d --rm --name pg -e POSTGRES_PASSWORD=test -p 127.0.0.1:55432:5432 postgres:17-alpine
QITS_TEST_DATABASE_URL='postgres://postgres:test@127.0.0.1:55432/postgres?sslmode=disable' go test ./...
```

Each test makes its own schema. One test waits the real 5 s inline timeout.

## Not yet

- **No live stream.** The Java library also reads the `/events/stream`
  websocket, and has typed and raw (at-most-once) listeners. Here the catch-up
  sweep is the only channel, so an event arrives within `CatchupInterval`.
- No `RebuildFromEpoch`, no event selection grammar, no pact kit.
- The Java library's map-content nulls stay in the payload; here every null
  object member is dropped.

## Module path

`qits.<QITS_DOMAIN>/qits-eventstream-golib` (owner ruling, epic qits-3101). The
`module` line in `go.mod` is the only place the domain is written, and
`modulepath_test.go` fails on any other. To change the domain: `go mod edit
-module qits.<new domain>/qits-eventstream-golib` and release.

## Release

`.config/qits/release.yml` names the `go-library` recipe, which this repository
carries in `.config/qits/release-archetypes/go-library.yml` until qits-ci
packages it (qits-3112). It is QA only: `go vet`, then `gotestsum` with JUnit to
`.qits-reports/go-unit.xml` and coverage to `.qits-reports/go-cover.out`.
Publishing waits for qits-3108/qits-3109.
