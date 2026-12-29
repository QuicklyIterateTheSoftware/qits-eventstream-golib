package eventstream

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

// Listener consumes events durably: every event it selects is handled
// exactly once in effect, per (ConsumerID, event id), even across restarts.
//
// A watermark per listener is paged forward through qits-events' log, at
// start and every CatchupInterval. Each event is claimed in consumed_event and
// handled in one transaction: when Handle returns an error (or panics), the
// claim is rolled back, the watermark stays, and the event is offered again
// on the next sweep. The order is the order qits-events stored the events in
// (order=stored), not their occurredAt: a late-stored event is still ahead of
// the watermark.
type Listener struct {
	// ConsumerID keys the claims and the watermark. It is storage: it must
	// survive renames, and a new value is a new consumer.
	ConsumerID string
	// Names are the event names it wants; "*" means all.
	Names []string
	// Selects narrows within Names by content. Only selected events are
	// claimed and stored. Nil selects every event. It must be a pure question
	// about the frame.
	Selects func(Frame) bool
	// Handle acts on one event. tx is the claim's transaction in the
	// eventstream database: writes made through it commit with the claim.
	// ctx carries the event's id as the cause (Options.WithCausation).
	Handle func(ctx context.Context, tx pgx.Tx, f Frame) error
	// ReplayFromEpoch makes a brand-new consumer start at the beginning of the
	// log instead of at its head. It is read only when there is no watermark.
	ReplayFromEpoch bool
}

// Status is how one listener's catch-up ended.
type Status string

// The catch-up statuses. Only ReachedHead is a success.
const (
	ReachedHead Status = "REACHED_HEAD" // read to the page qits-events marked final
	Unavailable Status = "UNAVAILABLE"  // qits-events could not be read
	Failed      Status = "FAILED"       // a handler, the database or the sweep failed
	Incomplete  Status = "INCOMPLETE"   // stopped early: shutdown or the stall budget
)

// Result is the outcome of catching one listener up.
type Result struct {
	ConsumerID string
	Status     Status
	Handled    int
	Err        error
}

// ReachedLogHead reports whether the listener read to the head of the log.
func (r Result) ReachedLogHead() bool { return r.Status == ReachedHead }

type catchupState struct {
	lock sync.Mutex // one sweep at a time

	mu            sync.Mutex
	since         time.Time // when the bus was made: the start of the first horizon
	sweepingSince time.Time // zero when no sweep runs
	lastCompleted time.Time // the last sweep that went through every listener
	caughtUp      bool      // some sweep reached the head for every listener
	last          []Result
}

var errNoListener = errors.New("eventstream: no durable listener has that ConsumerID")

// CatchUp catches every durable listener up now, waiting for a sweep in
// flight to end first. Run does this on its own; a caller needs it only to
// force a sweep.
func (b *Bus) CatchUp(ctx context.Context) []Result {
	return b.sweep(ctx, true)
}

// CatchUpOne catches one listener up and says whether it reached the head of
// the log, for a caller that gates something on it.
func (b *Bus) CatchUpOne(ctx context.Context, consumerID string) Result {
	for _, l := range b.opts.Listeners {
		if l.ConsumerID == consumerID {
			if b.opts.Disabled {
				return Result{ConsumerID: consumerID, Status: Incomplete}
			}
			b.catchup.lock.Lock()
			defer b.catchup.lock.Unlock()
			ctx, cancel := context.WithTimeout(ctx, b.opts.StallBudget)
			defer cancel()
			return b.catchUpOne(ctx, l)
		}
	}
	return Result{ConsumerID: consumerID, Status: Failed, Err: errNoListener}
}

// sweep catches every listener up. A tick that finds a sweep in flight skips;
// a patient caller waits for it.
func (b *Bus) sweep(ctx context.Context, patient bool) []Result {
	if b.opts.Disabled || len(b.opts.Listeners) == 0 {
		return nil
	}
	if patient {
		b.catchup.lock.Lock()
	} else if !b.catchup.lock.TryLock() {
		return nil
	}
	defer b.catchup.lock.Unlock()

	st := &b.catchup
	st.mu.Lock()
	st.sweepingSince = b.opts.now()
	st.mu.Unlock()

	// The stall budget bounds the sweep: its reads, its claims and its
	// handlers see the context end, so a hung connection cannot hold the
	// sweep for good.
	sctx, cancel := context.WithTimeout(ctx, b.opts.StallBudget)
	defer cancel()
	results := make([]Result, 0, len(b.opts.Listeners))
	all := true
	for _, l := range b.opts.Listeners {
		if sctx.Err() != nil {
			results = append(results, Result{ConsumerID: l.ConsumerID, Status: Incomplete, Err: sctx.Err()})
			all = false
			continue
		}
		r := b.catchUpOne(sctx, l)
		results = append(results, r)
		if !r.ReachedLogHead() {
			all = false
		}
	}
	stalled := errors.Is(sctx.Err(), context.DeadlineExceeded) && ctx.Err() == nil
	if stalled {
		b.log.Error("a catch-up sweep ran past its stall budget and was cancelled; the events above each watermark stay owed",
			"budget", b.opts.StallBudget)
	}

	st.mu.Lock()
	st.sweepingSince = time.Time{}
	st.last = results
	if ctx.Err() == nil && !stalled {
		st.lastCompleted = b.opts.now()
		if all {
			st.caughtUp = true
		}
	}
	st.mu.Unlock()
	return results
}

func (b *Bus) catchUpOne(ctx context.Context, l Listener) (res Result) {
	res = Result{ConsumerID: l.ConsumerID}
	fail := func(s Status, err error) Result {
		res.Status, res.Err = s, err
		if ctx.Err() != nil {
			res.Status = Incomplete
		} else if s == Unavailable {
			b.log.Warn("catch-up could not read the log", "consumer", l.ConsumerID, "error", err)
		} else {
			b.log.Error("catch-up failed", "consumer", l.ConsumerID, "error", err)
		}
		return res
	}

	cursor, found, err := b.watermark(ctx, l.ConsumerID)
	if err != nil {
		return fail(Failed, fmt.Errorf("read watermark: %w", err))
	}
	if !found {
		if cursor, err = b.initialize(ctx, l); err != nil {
			if errors.Is(err, errUnavailable) {
				return fail(Unavailable, err)
			}
			return fail(Failed, err)
		}
	}
	for {
		if ctx.Err() != nil {
			return fail(Incomplete, ctx.Err())
		}
		p, err := b.client.after(ctx, l.ConsumerID, l.Names, cursor)
		if err != nil {
			return fail(Unavailable, err)
		}
		if len(p.Events) == 0 {
			if p.NextCursor != nil {
				return fail(Incomplete, errors.New("qits-events sent an empty page that is not the last"))
			}
			break
		}
		for _, f := range p.Events {
			handled, err := b.offer(ctx, l, f)
			if err != nil {
				return fail(Failed, fmt.Errorf("event %s %s stays owed: %w", f.Name, f.ID, err))
			}
			if handled {
				res.Handled++
			}
		}
		last := p.Events[len(p.Events)-1]
		if err := b.putWatermark(ctx, l.ConsumerID, last.OccurredAt, last.ID); err != nil {
			return fail(Failed, fmt.Errorf("advance watermark: %w", err))
		}
		cursor = last.ID
		if p.NextCursor == nil {
			break
		}
	}
	b.prune(ctx, l.ConsumerID)
	res.Status = ReachedHead
	return res
}

// initialize writes the first watermark: at the newest matching event, or at
// the epoch for a listener that replays from it or an empty log.
func (b *Bus) initialize(ctx context.Context, l Listener) (string, error) {
	epoch := time.Unix(0, 0).UTC()
	if l.ReplayFromEpoch {
		b.log.Info("durable consumer starts at the beginning of the log, as it asked", "consumer", l.ConsumerID)
		return "", b.putWatermark(ctx, l.ConsumerID, epoch, "")
	}
	newest, err := b.client.newest(ctx, l.Names)
	if err != nil {
		return "", err
	}
	if newest == nil {
		b.log.Info("durable consumer starts: the log holds nothing it wants yet", "consumer", l.ConsumerID)
		return "", b.putWatermark(ctx, l.ConsumerID, epoch, "")
	}
	b.log.Info("durable consumer starts at the head of the log", "consumer", l.ConsumerID, "event", newest.ID)
	return newest.ID, b.putWatermark(ctx, l.ConsumerID, newest.OccurredAt, newest.ID)
}

// watermark returns the listener's cursor; "" with found means the start of the log.
//
// The cursor is the event id alone, not <occurredAt>,<id> (qits-3637): the
// catch-up pages in the order qits-events stored rows, and qits-events
// resolves the id to that position. A watermark written under the old
// occurredAt order carries over as it is, since its id still names a row, so
// no migration is needed. occurred_at is still written, for the prune only.
func (b *Bus) watermark(ctx context.Context, id string) (cursor string, found bool, err error) {
	var event *string
	err = b.opts.DB.QueryRow(ctx,
		`select event_id from consumer_watermark where listener_id = $1`, id).Scan(&event)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if event == nil || *event == "" {
		return "", true, nil
	}
	return *event, true, nil
}

func (b *Bus) putWatermark(ctx context.Context, id string, at time.Time, event string) error {
	_, err := b.opts.DB.Exec(ctx, `insert into consumer_watermark (listener_id, occurred_at, event_id)
	values ($1, $2, $3)
	on conflict (listener_id) do update set occurred_at = excluded.occurred_at, event_id = excluded.event_id`,
		id, at, ptr(event))
	return err
}

// prune drops the claims the watermark has passed by more than the horizon. The
// watermark's occurred_at need not rise in storage order; a late-stored last
// row only makes the prune keep more.
func (b *Bus) prune(ctx context.Context, id string) {
	_, err := b.opts.DB.Exec(ctx, `delete from consumed_event where listener_id = $1
	and handled_at < (select occurred_at from consumer_watermark where listener_id = $1) - $2 * interval '1 microsecond'`,
		id, b.opts.PruneHorizon.Microseconds())
	if err != nil && ctx.Err() == nil {
		b.log.Warn("could not prune settled claims", "consumer", id, "error", err)
	}
}

// offer claims f for l and runs the handler, in one transaction. It reports
// whether the handler ran and committed. An error leaves the event owed.
func (b *Bus) offer(ctx context.Context, l Listener, f Frame) (handled bool, err error) {
	if strings.TrimSpace(f.ID) == "" {
		b.log.Warn("durable delivery skipped: the event has no id", "consumer", l.ConsumerID, "name", f.Name)
		return false, nil
	}
	defer func() {
		if p := recover(); p != nil {
			handled, err = false, fmt.Errorf("panic: %v", p)
		}
	}()
	if l.Selects != nil && !l.Selects(f) {
		return false, nil
	}
	tx, err := b.opts.DB.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	tag, err := tx.Exec(ctx, `insert into consumed_event (listener_id, event_id, handled_at)
	values ($1, $2, $3) on conflict do nothing`, l.ConsumerID, f.ID, b.opts.now())
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		return false, nil // already handled
	}
	if err := l.Handle(b.opts.WithCausation(ctx, f.ID), tx, f); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// Ready is the readiness check of the durable listeners; it fits
// qits-integrations-golib's health.Check. It fails
//
//   - until one sweep has read every listener to the head of the log,
//   - while a sweep runs past its stall budget,
//   - when no sweep has completed for three catch-up intervals (at least the
//     stall budget).
//
// With no durable listener, or the bus disabled, it never fails.
func (b *Bus) Ready(context.Context) error {
	if b.opts.Disabled || len(b.opts.Listeners) == 0 {
		return nil
	}
	st := &b.catchup
	st.mu.Lock()
	defer st.mu.Unlock()
	now := b.opts.now()
	if !st.sweepingSince.IsZero() && now.Sub(st.sweepingSince) > b.opts.StallBudget {
		return fmt.Errorf("a catch-up sweep has run for %s, past its stall budget of %s", now.Sub(st.sweepingSince).Round(time.Second), b.opts.StallBudget)
	}
	if !st.caughtUp {
		return fmt.Errorf("catching up: no sweep has read every durable listener to the head of the log yet%s", summary(st.last))
	}
	if !st.sweepingSince.IsZero() {
		return nil
	}
	horizon := max(3*b.opts.CatchupInterval, b.opts.StallBudget)
	if ago := now.Sub(st.lastCompleted); ago > horizon {
		return fmt.Errorf("no catch-up sweep has completed for %s (horizon %s)%s", ago.Round(time.Second), horizon, summary(st.last))
	}
	return nil
}

func summary(results []Result) string {
	var parts []string
	for _, r := range results {
		if r.ReachedLogHead() {
			continue
		}
		p := r.ConsumerID + " " + string(r.Status)
		if r.Err != nil {
			p += ": " + r.Err.Error()
		}
		parts = append(parts, p)
	}
	if len(parts) == 0 {
		return ""
	}
	return " (" + strings.Join(parts, "; ") + ")"
}
