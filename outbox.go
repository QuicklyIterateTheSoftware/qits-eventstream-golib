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
		b.giveUp(r, "is refused for good (its id is in the log with other content)")
		return true
	case refused:
		r.Refusals++
		if r.Refusals >= b.opts.MaxAttempts {
			b.giveUp(r, "gave up")
			return true
		}
	}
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
	 next_attempt_at, last_error, created_at, updated_at, environment, publisher, origin_trace_id, on_behalf_of)
	values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $12, $13, $14, $15, $16)`,
		r.ID, e.Name, occurredAt, e.Payload, e.Description, e.ParentID, r.Status, r.Attempts, r.Refusals,
		r.Next, r.LastError, now, e.Environment, e.Publisher, e.OriginTraceID, e.OnBehalfOf)
	return err
}

// due returns the PENDING rows whose next attempt is due, oldest event first.
func (b *Bus) due(ctx context.Context) ([]row, error) {
	rows, err := b.opts.DB.Query(ctx, `select id, name, occurred_at, payload, description, parent_id,
	environment, publisher, origin_trace_id, on_behalf_of, attempts, refusals
	from outbox_event where status = 'PENDING' and next_attempt_at <= $1
	order by occurred_at, id limit $2`, b.opts.now(), sweepBatch)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(cr pgx.CollectableRow) (row, error) {
		var r row
		err := cr.Scan(&r.ID, &r.Envelope.Name, &r.OccurredAt, &r.Envelope.Payload, &r.Envelope.Description,
			&r.Envelope.ParentID, &r.Envelope.Environment, &r.Envelope.Publisher,
			&r.Envelope.OriginTraceID, &r.Envelope.OnBehalfOf, &r.Attempts, &r.Refusals)
		r.Envelope.OccurredAt = instant(r.OccurredAt)
		return r, err
	})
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
	tried, silent := 0, 0
	var silence string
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
		if d.outcome == unreachable {
			silent++
			silence = d.detail
		}
	}
	if silent > 0 {
		b.log.Warn("qits-events is unreachable; the events stay in the outbox and are retried",
			"unanswered", silent, "tried", tried, "detail", silence)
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
