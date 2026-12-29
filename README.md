# qits-eventstream-golib

The platform's event bus client for Go services: the Go side of
qits-eventstream-javalib. A service can announce that something happened, and
consume what happened elsewhere, durably. The far end is qits-events, which
stores the log.

It is one package, `eventstream`, at the module root, and `eventrule` for a service's tests
([What may be an event](#what-may-be-an-event)):

| | |
| --- | --- |
| `Bus` | `New(Options)`, `Publish`, `Run`, `Ready`, `CatchUp`, `CatchUpOne`, `SweepOutbox`. |
| `Event` | what a publisher states: name, payload, keep, optional id, time, description, parent. |
| `Keep` | how long qits-events keeps an event: `KeepForever` or `KeepDays(n)`, n at least `MinKeepDays` (8). |
| `Frame` | an event as the log returns it. `Decode(&v)` reads the payload into your own struct. |
| `Listener` | a durable listener: consumer id, names, optional `Selects`, `Handle`. |
| `Migrations` | the schema, as `V<NNNN>__<description>.sql` files, versions zero-padded to four digits (`fs.FS`). |
| `WithCause`, `CauseFrom` | the default causation context, when qits-integrations-golib is not wired in. |

Build and test: `go vet ./... && go test ./...` with the ci-slot image's Go. It depends on pgx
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

id, err := bus.Publish(ctx, eventstream.Event{Name: "RepositoryCreated", Payload: created,
	Keep: eventstream.KeepDays(30)})
```

This sample was compiled against qits-integrations-golib at external/qits-3125.
The deployment declares the eventstream database:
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
| `NamePrefix` | `QITS_EVENTSTREAM_NAME_PREFIX`, else none (see [Name prefix](#name-prefix)) |
| `Disabled` | `QITS_EVENTSTREAM_ENABLED=false` |
| `PublishTimeout` | 5 s, the inline attempt with its retries |
| `MaxAttempts` | 5 refusals (4xx other than 400), the inline attempt included |
| `ReviveWindow` | 1 h: how recently a row given up on for a 5xx or 429 must have failed to be requeued (see below) |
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
| 400 | the id is in the log with other content, or the event has no valid `keep` | `FAILED` at once, WARN |
| 5xx, 429 | qits-events is up but cannot take it now | retry forever, 1 s · 4ⁿ up to 5 min; spends nothing; one WARN per sweep |
| other status (a 4xx) | something answered no to this request | retry; spends one of `MaxAttempts` |
| none | qits-events is unreachable | retry forever, 1 s · 4ⁿ up to 5 min |

A 5xx or 429 used to spend `MaxAttempts` like any refusal, so a bus that was
merely sick for a few minutes lost events for good (qits-4287, as qits-4282 in
the Java library). Each sweep first requeues — `PENDING`, due now, refusals
reset — every `FAILED` row whose `last_error` is a 5xx or 429 and that was
given up on within `ReviveWindow`, measured from its `updated_at` (the write
that failed it stamps it; nothing writes a `FAILED` row afterwards). This build
never fails a row on such an answer, so only rows an older build abandoned
match. Older ones are **not** replayed: an event delivered hours late (a
`DeploymentActive` for a deployment redeployed since) misleads its consumers.
They stay `FAILED`, untouched, and an INFO line counts them, said when the count
changes and at most hourly otherwise; replaying one is a person's deliberate
call, if at all. A 400 and a spent 4xx budget stay `FAILED` at any age.

`Publish` returns an error only when the event is not owed by the library: it
could not be built (no name, a malformed id, no `Keep` or one below 8 days, a
payload encoding/json cannot write) or the outbox could not store it. A
cancelled `ctx` does not cut the publish short.

The envelope is the Java library's plus `keep`: `description`, `environment`,
`keep`, `name`, `occurredAt`, `onBehalfOf`, `originTraceId`, `parentId`,
`payload`, `publisher`, keys sorted, nulls written. `payload` is a canonical
JSON string: keys sorted, no insignificant space, null object members left out,
no HTML escaping. `occurredAt` is kept to microseconds and written as Java's
`Instant` writes it, so a retry from the outbox sends the same bytes as the
inline attempt. The parent is `Event.ParentID`, else `Options.Causation(ctx)`.

### How long an event is kept

`Event.Keep` says how long qits-events keeps the event after it stored it. The
publisher decides, and gives all events of one name the same time.

- `KeepForever` is sent as `"forever"`: for every event that a consumer replays
  from the epoch (`ReplayFromEpoch`).
- `KeepDays(n)` is sent as `"10d"`. A wait reads up to 7 days back, so n is at
  least 8.

It is required. Without one, or with one below 8 days, `Publish` returns an
error before anything is sent or stored, on a disabled bus too, so a service's
tests catch it.

The outbox stores it (`outbox_event.keep`), so a retry sends the same. A row
that an older version stored without one is still sent as it is, with
`"keep":null`. qits-events refuses that with 400 (qits-5391), so the row ends as
`FAILED` and its event is lost: let the outbox drain before qits-events
requires `keep`.

### What may be an event

The rule is in the README of qits-events-goservice, "What belongs on the bus, and how much" (qits-5566): an
event says how something came out, that somebody has to act, or that a thing others follow is another now.
Measurements and states in between are none.

Every service that publishes has one test that calls `eventrule.Check` with all events it can send (its map of
`Keep`s) and, for each, a `Kind`, who acts on it (`ActedOnBy`) and the states it can tell (`States`). It fails for:

- an event without an entry, an entry without an event, an entry that names nobody, an event without a `Keep`;
- a word of the name or a state that sounds like a measurement (`Usage`, `Counted`, `Progress`) or like a state in
  between (`Queued`, `Started`, `BUSY`, any word in `-ing`), unless `Although` says for that word why it is an
  event all the same;
- an `Although` that excuses nothing.

Take `States` from where the code has them, so that a new one is seen: `eventrule.ValuesOf(t, dir, "ThingState")`
reads the constants of a type, or call the function that decides what is sent. The words are a net, no proof:
whether an event is right is for the reader of `ActedOnBy` to judge. `eventrule` depends on the standard library only.

## Name prefix

`NamePrefix` puts a prefix before the name of every event the bus publishes:
with `shadow.`, `ReleaseRequestChanged` goes out as
`shadow.ReleaseRequestChanged`. It is for a service that runs in shadow beside
the real one: no listener of the real name may act on its events.

```go
NamePrefix: func(ctx context.Context) string {
	if flags.BoolOr(ctx, "release-go", false) { // the real flow
		return ""
	}
	return "shadow."
},
```

- `Publish` asks it once per call, with the caller's `ctx`, so a toggle can
  decide it per call. A function rather than a string, because the other
  per-call values (`Causation`, `OnBehalfOf`, `OriginTraceID`) are read the
  same way. `QITS_EVENTSTREAM_NAME_PREFIX` sets one fixed prefix when the
  field is nil.
- The prefix is applied before the event is sent or stored in the outbox, so
  qits-events only ever holds the prefixed name, and a retry sends the same.
- A prefix starts with a letter and holds only letters, digits, `_`, `-` and
  `.`. That is the event-name rule of qits-eventstream-javalib's event
  selections; qits-events itself takes any name that is not blank and splits
  its name filters at `,`. A bad prefix fails `New` (from the environment) or
  `Publish` (from the function), and nothing is sent.
- A listener gets a prefixed event only when it names the prefixed name:
  `Names: []string{"shadow.ReleaseRequestChanged"}`. A listener of `*` gets
  every event, prefixed or not.

## Consuming durably

A `Listener` gets every event it selects exactly once in effect, per
(`ConsumerID`, event id):

- `Run` catches every listener up at once and then every `CatchupInterval`: it
  pages `GET /events/api/events?order=stored&limit=200&name=…&cursor=<event id>`
  forward from the listener's watermark: in the order qits-events **stored**
  the events, resuming after the id of the last one read, never by the
  publisher's `occurredAt` (qits-3637, as qits-3633 in the Java library). An
  outbox that could not deliver stores its event minutes later with the
  original `occurredAt`; paged by `occurredAt`, that event landed behind a
  watermark already past it and was never offered. A watermark written before
  carries on from its id, with no migration. While qits-events holds back the
  events of its last seconds (`QITS_EVENTS_STORED_SETTLE`), they arrive a sweep
  later; an id it does not hold answers `400`, and the sweep reports
  `UNAVAILABLE` and tries again.
- Each of these reads names its listener in the header `X-Qits-Consumer`.
  qits-events shows with it how far each one is behind (its metric
  `qits.events.reader.lag`, qits-5571); an older qits-events ignores it.
- A new consumer starts at the head of the log (the newest matching event),
  unless `ReplayFromEpoch` is set.
- Each event is claimed in `consumed_event` and handled in one transaction
  (`tx`). An error or a panic rolls the claim back; the watermark stops before
  the event, and the next sweep offers it again.
- The watermark moves only after a whole page is handled. Claims more than
  `PruneHorizon` below it are pruned.
- The handler's `ctx` carries the event's id as the cause
  (`Options.WithCausation`), so a publish or a call made there records it.
- `ConsumerID` is storage: it keys the claims and the watermark, so it must
  survive renames.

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

`Migrations` holds this library's own schema: `V0001__eventstream.sql` makes
three tables, `outbox_event`, `consumed_event` and `consumer_watermark`, and
`V0002__outbox_keep.sql` adds the nullable `outbox_event.keep`. A Go service
starts with a fresh eventstream database; it never takes over a database the
Java library migrated (owner ruling). Apply it with qits-integrations-golib's
migrator, as in the sample above. Never edit an applied V file: add the next
one.

## Tests

No test skips (owner ruling): a test runs or fails. The postgres tests start an
embedded Postgres with `pgtest_test.go`, a test-only copy of
qits-integrations-golib's `pgtest` (its README says what it needs: `QITS_DOMAIN`
and go's credential for qits-mirror, `GOAUTH`, unset means netrc).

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

## Pacts

A service's pact with qits-events is qits-integrations-golib's
`contracts.EventsPact`. This library gives it the probes that run the real
request code:

- `PactPublish` sends one fixed event (`PactEventBody`, byte for byte) with the
  given id, as `Publish`'s first attempt does, and answers nil when it was
  delivered and `ErrRejected` on a 400.
- `PactNewest` and `PactAfter` make the catch-up reads of a durable listener:
  the newest event a new listener starts at, and the first page
  (`PactPageSize` events, oldest first).

A service passes them as they are, with its durable listeners:

    contracts.EventsPact(t, contracts.EventsCalls{
    	Publish: eventstream.PactPublish, Body: eventstream.PactEventBody,
    	Newest: eventstream.PactNewest, After: eventstream.PactAfter, PageSize: eventstream.PactPageSize,
    	Listeners: []contracts.CatchUpListener{{ConsumerID: "my-consumer", Names: []string{"BuildSuccessful"}}},
    })

Change `PactEventBody` or the read queries and the kit's expectation together:
the consumer pacts fail until they agree.
Release path verified 2026-12-16 (qits-3993).
