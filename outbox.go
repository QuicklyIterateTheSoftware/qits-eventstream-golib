package eventstream

import (
	"context"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

// sweepBatch is how many due rows one sweep takes.
const sweepBatch = 100

// outboxCap is the longest pause between two attempts.
const outboxCap = 5 * time.Minute

// staleReportInterval is how often an unchanged count of stale transient
// failures is said again (qits-4287, as qits-4282 in the Java library).
const staleReportInterval = time.Hour

// transientFailure matches a FAILED row whose last answer was a 5xx or a 429.
// last_error is "<status> <first line of the body>" for every answered
// attempt, or the bare status when the body was empty, so this is the
// transient rule as a pattern. A 400 and a spent 4xx budget start with 4 and
// never match. No column records why a row failed, and none is needed.
const transientFailure = `status = 'FAILED' and last_error ~ '^(5[0-9][0-9]|429)( |$)'`

// backoff is the pause after the given number of attempts: 1 s · 4^(n-1),
// at most five minutes. The same schedule as the Java library.
func backoff(attempts int) time.Duration {
	d := time.Second
	for i := 1; i < max(1, attempts); i++ {
		d *= 4
		if d >= outboxCap {
			return outboxCap
		}
	}
	return d
}

// row is one outbox_event row: an event that is owed to qits-events.
type row struct {
	ID         string
	Envelope   envelope
	OccurredAt time.Time
	Status     string
	Attempts   int
	Refusals   int
	Next       *time.Time
	LastError  *string
}

// settle applies the outcome of one attempt to r. It reports whether r gave up.
func (b *Bus) settle(r *row, d delivery) bool {
	r.LastError = ptr(truncate(d.detail, 1024))
	switch d.outcome {
	case rejected:
		b.giveUp(r, "is refused for good (its id is in the log with other content, or it has no valid keep)")
		return true
	case refused:
		r.Refusals++
		if r.Refusals >= b.opts.MaxAttempts {
			b.giveUp(r, "gave up")
			return true
		}
	}
	// unreachable and unavailable spend nothing: silence and a 5xx or 429 say
	// nothing about the event, so neither ever gives a row up.
	r.Status = "PENDING"
	next := b.opts.now().Add(backoff(r.Attempts))
	r.Next = &next
	b.log.Debug("event attempt failed", "event", r.ID, "name", r.Envelope.Name,
		"attempt", r.Attempts, "next", next, "detail", d.detail)
	return false
}

func (b *Bus) giveUp(r *row, what string) {
	r.Status = "FAILED"
	r.Next = nil
	b.log.Warn("event "+what, "event", r.ID, "name", r.Envelope.Name,
		"attempts", r.Attempts, "refusals", r.Refusals, "detail", deref(r.LastError))
}

// enqueue stores an event whose inline attempt did not land.
func (b *Bus) enqueue(ctx context.Context, id string, e envelope, occurredAt time.Time, d delivery) error {
	r := row{ID: id, Envelope: e, OccurredAt: occurredAt, Attempts: 1}
	b.settle(&r, d)
	now := b.opts.now()
	_, err := b.opts.DB.Exec(ctx, `insert into outbox_event
	(id, name, occurred_at, payload, description, parent_id, status, attempts, refusals,
	 next_attempt_at, last_error, created_at, updated_at, environment, publisher, origin_trace_id, on_behalf_of, keep)
	values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $12, $13, $14, $15, $16, $17)`,
		r.ID, e.Name, occurredAt, e.Payload, e.Description, e.ParentID, r.Status, r.Attempts, r.Refusals,
		r.Next, r.LastError, now, e.Environment, e.Publisher, e.OriginTraceID, e.OnBehalfOf, e.Keep)
	return err
}

// due returns the PENDING rows whose next attempt is due, oldest event first,
// after reviving the recent transient failures.
func (b *Bus) due(ctx context.Context) ([]row, error) {
	if err := b.revive(ctx); err != nil {
		return nil, err
	}
	rows, err := b.opts.DB.Query(ctx, `select id, name, occurred_at, payload, description, parent_id,
	environment, publisher, origin_trace_id, on_behalf_of, keep, attempts, refusals
	from outbox_event where status = 'PENDING' and next_attempt_at <= $1
	order by occurred_at, id limit $2`, b.opts.now(), sweepBatch)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(cr pgx.CollectableRow) (row, error) {
		var r row
		err := cr.Scan(&r.ID, &r.Envelope.Name, &r.OccurredAt, &r.Envelope.Payload, &r.Envelope.Description,
			&r.Envelope.ParentID, &r.Envelope.Environment, &r.Envelope.Publisher,
			&r.Envelope.OriginTraceID, &r.Envelope.OnBehalfOf, &r.Envelope.Keep, &r.Attempts, &r.Refusals)
		r.Envelope.OccurredAt = instant(r.OccurredAt)
		return r, err
	})
}

// revive puts back to PENDING, due now and with the refusal budget whole,
// every FAILED row given up on for a 5xx or a 429 within ReviveWindow: the
// rows a build before qits-4287 abandoned for a bus that was up but sick. This
// build never fails a row on such an answer, so a match is always a leftover
// and the revival cannot loop. A 400 and a spent 4xx budget stay FAILED.
//
// When a row was failed is its updated_at: the write that set FAILED stamps
// it, and nothing writes a FAILED row afterwards (the sweep never selects
// one). An older row is not replayed: an event delivered hours late, a
// DeploymentActive for a deployment redeployed since, misleads the consumers
// that build state from it. It stays FAILED, untouched, and is counted in a
// WARN; replaying one is a person's deliberate call, if at all.
func (b *Bus) revive(ctx context.Context) error {
	now := b.opts.now()
	cutoff := now.Add(-b.opts.ReviveWindow)
	tag, err := b.opts.DB.Exec(ctx, `update outbox_event set status = 'PENDING', refusals = 0,
	next_attempt_at = $1, updated_at = $1 where `+transientFailure+` and updated_at >= $2`, now, cutoff)
	if err != nil {
		return fmt.Errorf("revive transient failures: %w", err)
	}
	if n := tag.RowsAffected(); n > 0 {
		b.log.Info("requeued outbox events given up on for a 5xx or 429 answer; a sick qits-events is retried until it takes them",
			"requeued", n, "window", b.opts.ReviveWindow)
	}
	var stale int64
	if err := b.opts.DB.QueryRow(ctx, `select count(*) from outbox_event where `+transientFailure+
		` and updated_at < $1`, cutoff).Scan(&stale); err != nil {
		return fmt.Errorf("count stale transient failures: %w", err)
	}
	if b.staleWorthReporting(stale, now) {
		b.log.Warn("FAILED outbox events were given up on for a 5xx or 429 answer longer ago than the revive window and are not replayed; replay one deliberately, if at all",
			"stale", stale, "window", b.opts.ReviveWindow)
	}
	return nil
}

// staleWorthReporting says whether this sweep's count of stale transient
// failures earns the WARN: when it differs from the last count seen (the first
// sweep included), and otherwise once staleReportInterval has passed since the
// last WARN. A zero is remembered but never said, so a row that turns stale
// after the table was clean is said at once. Kept in memory: a restart says it
// once more. Called under outboxLock. Measured in the Java library on
// 2026-12-20: said every sweep, one stale row was a WARN every ten seconds.
func (b *Bus) staleWorthReporting(stale int64, now time.Time) bool {
	changed := stale != b.stale.count
	b.stale.count = stale
	if stale <= 0 {
		return false
	}
	if !changed && !b.stale.said.IsZero() && now.Before(b.stale.said.Add(staleReportInterval)) {
		return false
	}
	b.stale.said = now
	return true
}

// attempted records one more attempt on a row that is still owed.
func (b *Bus) attempted(ctx context.Context, r row, d delivery) error {
	r.Attempts++
	b.settle(&r, d)
	_, err := b.opts.DB.Exec(ctx, `update outbox_event set status = $2, attempts = $3, refusals = $4,
	next_attempt_at = $5, last_error = $6, updated_at = $7 where id = $1`,
		r.ID, r.Status, r.Attempts, r.Refusals, r.Next, r.LastError, b.opts.now())
	return err
}

// SweepOutbox tries every due outbox row once and returns how many it tried.
// Run calls it every SweepInterval; a caller may call it too. Rows another
// sweep is working on are left alone.
func (b *Bus) SweepOutbox(ctx context.Context) (int, error) {
	if b.opts.Disabled || !b.outboxLock.TryLock() {
		return 0, nil
	}
	defer b.outboxLock.Unlock()
	due, err := b.due(ctx)
	if err != nil {
		return 0, fmt.Errorf("eventstream: read the outbox: %w", err)
	}
	tried, silent, sick := 0, 0, 0
	var silence, sickness string
	for _, r := range due {
		if ctx.Err() != nil {
			break
		}
		tried++
		body, err := r.Envelope.body()
		if err != nil { // cannot happen: every field is a string
			return tried, err
		}
		attempt, cancel := context.WithTimeout(ctx, b.opts.PublishTimeout)
		d := b.client.put(attempt, r.ID, body)
		cancel()
		if d.outcome == delivered {
			if _, err := b.opts.DB.Exec(ctx, `delete from outbox_event where id = $1`, r.ID); err != nil {
				return tried, fmt.Errorf("eventstream: delete delivered outbox row: %w", err)
			}
			b.log.Debug("outbox event delivered", "event", r.ID, "name", r.Envelope.Name)
			continue
		}
		if d.outcome == unreachable && ctx.Err() != nil {
			break // stopping: this attempt does not count
		}
		if err := b.attempted(ctx, r, d); err != nil {
			return tried, fmt.Errorf("eventstream: update outbox row: %w", err)
		}
		switch d.outcome {
		case unreachable:
			silent++
			silence = d.detail
		case unavailable:
			sick++
			sickness = d.detail
		}
	}
	if silent > 0 {
		b.log.Warn("qits-events is unreachable; the events stay in the outbox and are retried",
			"unanswered", silent, "tried", tried, "detail", silence)
	}
	if sick > 0 {
		// Its own line: a 5xx or 429 no longer gives anything up, so this is the
		// only notice that qits-events is up but failing. The bus answered, so
		// the next step is to look at it, not at the network.
		b.log.Warn("qits-events is answering but failing; the events answered 5xx or 429 stay in the outbox and are retried",
			"failing", sick, "tried", tried, "detail", sickness)
	}
	return tried, nil
}

// truncate cuts s to at most n bytes, on a character boundary.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

var errNotStored = errors.New("eventstream: the event was neither delivered nor stored in the outbox")
