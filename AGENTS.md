# AGENTS.md: qits-eventstream-golib

The Go event bus client. Read README.md for what it does; this file is the
rules for changing it.

## Build

    go vet ./... && go test ./...

The `go` directive in `go.mod` follows the platform's ci-slot Go: raise it
when the ci-slot image moves, never above it. No test skips: the
postgres tests start an embedded Postgres (README.md, "Tests"). Run them after
any change to the outbox, the catch-up or the schema. `pgtest_test.go` is a copy
of qits-integrations-golib's `pgtest/pgtest.go`; keep it equal when that changes.

## Rules

- **Announcements are never lost.** A publish that did not land goes to the
  outbox; an unanswered attempt, a 5xx and a 429 never spend the refusal budget
  (only a 4xx other than the terminal 400 does); `Publish` returns an error
  only when the event is not owed. Never add a path that drops an event
  silently.
- **Revival is bounded.** The sweep requeues `FAILED` rows given up on for a
  5xx or 429 only within `ReviveWindow` (from `updated_at`); older ones stay
  `FAILED` and are counted in a throttled INFO line, never replayed by the library.
  Never widen it to all ages: a stale event delivered late misleads consumers.
  A 400 is never requeued.
- **The domain is written once**, in the `go.mod` module line.
  `modulepath_test.go` fails on any other occurrence, docs included.
- **No qits-integrations-golib import** until Go modules can be fetched
  (qits-3108/qits-3109). Take small interfaces; keep the README wiring sample
  one line per hook.
- **Behaviour follows qits-eventstream-javalib**: the envelope bytes, the
  backoff, the failure classes, the watermark and claim semantics. When a
  contract there changes, change it here too.
- **The schema is this library's own** (owner ruling): a Go service starts
  with a fresh database and never reuses a Java one. Keep only the tables the
  code needs. Never edit an applied V file; add the next one, named with a
  zero-padded four-digit version (V0002__…).
- **The bearer goes to the events address only.** No redirects; no credentials, query
  or token in an error or a log line.
- **Consumers decode payloads into their own structs** (`Frame.Decode`). Never
  add a dependency on another service's event types.
