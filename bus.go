package eventstream

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// Bus publishes events to qits-events and feeds the durable listeners.
type Bus struct {
	opts   Options
	client *client
	log    logger

	outboxLock sync.Mutex
	stale      staleReport // under outboxLock
	catchup    catchupState
	undeclared sync.Map // the event names already warned about for a missing Keep
}

// staleReport is the last count of stale transient failures the outbox saw,
// and when it last said one (staleWorthReporting).
type staleReport struct {
	count int64
	said  time.Time
}

type logger struct{ *slog.Logger }

// New checks opts, fills in the defaults and returns a Bus. Call Run to start
// the outbox sweeper and the catch-up of the durable listeners. The schema
// (Migrations) must be applied first.
func New(opts Options) (*Bus, error) {
	if err := opts.defaults(); err != nil {
		return nil, err
	}
	b := &Bus{opts: opts, log: logger{opts.Logger}}
	if !opts.Disabled {
		b.client = newClient(&b.opts)
	}
	b.catchup.since = opts.now()
	return b, nil
}

// Publish announces e and returns its id. With Options.NamePrefix, the event
// goes out under the prefixed name.
//
// It tries the idempotent PUT /events/api/events/{id} at once. When that does
// not land within PublishTimeout, the event goes to the outbox, and the
// sweeper owns its delivery from then on: it retries an unanswered attempt,
// and a 5xx or a 429, forever and gives up only after MaxAttempts refusals (a
// 4xx other than 400), or at once on a 400.
//
// An Event.Keep below MinKeepDays is an error, on a disabled bus too.
//
// A nil error means the event is delivered or owed by the outbox. An error
// means it is neither: the event could not be built (no name, a bad id, a
// bad name prefix, a Keep below the floor, a payload encoding/json cannot
// write) or the outbox could not store it. The
// caller decides what that means for its own work. Cancelling ctx does not
// cut the publish short; it only ends the causation and chain it carries.
func (b *Bus) Publish(ctx context.Context, e Event) (string, error) {
	id := e.ID
	if id == "" {
		id = newID()
	}
	id, err := parseUUID(id)
	if err != nil {
		return "", fmt.Errorf("eventstream: event id %q: %w", e.ID, err)
	}
	if e.Name == "" {
		return "", fmt.Errorf("eventstream: event %s has no name", id)
	}
	if err := e.Keep.check(); err != nil {
		return "", fmt.Errorf("eventstream: event %s %s: %w", e.Name, id, err)
	}
	name := e.Name
	if b.opts.NamePrefix != nil {
		if prefix := b.opts.NamePrefix(ctx); prefix != "" {
			if err := checkPrefix(prefix); err != nil {
				return "", fmt.Errorf("eventstream: event %s %s: %w", e.Name, id, err)
			}
			name = prefix + name
		}
	}
	payload, err := canonical(e.Payload)
	if err != nil {
		return "", fmt.Errorf("eventstream: payload of %s %s: %w", name, id, err)
	}
	if b.opts.Disabled {
		b.log.Debug("eventstream disabled: event not published", "event", id, "name", name)
		return id, nil
	}
	if !e.Keep.Declared() {
		// By e.Name, not the prefixed one: it is the name the publisher declares.
		if _, warned := b.undeclared.LoadOrStore(e.Name, true); !warned {
			b.log.Warn("event published without Keep; declare how long qits-events keeps it", "name", e.Name)
		}
	}
	occurred := e.OccurredAt
	if occurred.IsZero() {
		occurred = b.opts.now()
	}
	occurred = occurred.UTC().Truncate(time.Microsecond)
	parent := e.ParentID
	if parent == "" {
		parent = b.opts.Causation(ctx)
	}
	env := envelope{
		Description: ptr(e.Description),
		Environment: ptr(b.opts.Environment),
		Keep:        ptr(e.Keep.String()),
		Name:        name,
		OccurredAt:  instant(occurred),
		ParentID:    ptr(parent),
		Payload:     &payload,
		Publisher:   ptr(b.opts.Publisher),
	}
	if b.opts.OnBehalfOf != nil {
		env.OnBehalfOf = ptr(b.opts.OnBehalfOf(ctx))
	}
	if b.opts.OriginTraceID != nil {
		env.OriginTraceID = ptr(b.opts.OriginTraceID(ctx))
	}
	body, err := env.body()
	if err != nil {
		return "", fmt.Errorf("eventstream: envelope of %s %s: %w", name, id, err)
	}

	// The publish outlives a cancelled caller: an announcement must not be lost
	// because the request that made it ended.
	base := context.WithoutCancel(ctx)
	inline, cancel := context.WithTimeout(base, b.opts.PublishTimeout)
	d := b.client.put(inline, id, body)
	cancel()
	if d.outcome == delivered {
		b.log.Debug("event delivered", "event", id, "name", name)
		return id, nil
	}
	store, cancel := context.WithTimeout(base, 30*time.Second)
	defer cancel()
	if err := b.enqueue(store, id, env, occurred, d); err != nil {
		b.log.Error("event was neither delivered nor stored in the outbox", "event", id, "name", name,
			"attempt", d.detail, "error", err)
		return id, fmt.Errorf("%w: %s %s: %v", errNotStored, name, id, err)
	}
	b.log.Debug("event went to the outbox", "event", id, "name", name, "detail", d.detail)
	return id, nil
}

// Run sweeps the outbox every SweepInterval and catches the durable listeners
// up at once and then every CatchupInterval, until ctx is done. It returns
// when the sweeps in flight have stopped; what they did not settle stays owed.
func (b *Bus) Run(ctx context.Context) {
	if b.opts.Disabled {
		<-ctx.Done()
		return
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		b.every(ctx, b.opts.SweepInterval, false, func() {
			if _, err := b.SweepOutbox(ctx); err != nil && ctx.Err() == nil {
				b.log.Warn("outbox sweep failed", "error", err)
			}
		})
	}()
	if len(b.opts.Listeners) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b.every(ctx, b.opts.CatchupInterval, true, func() { b.sweep(ctx, false) })
		}()
	}
	wg.Wait()
}

func (b *Bus) every(ctx context.Context, interval time.Duration, now bool, fn func()) {
	if now {
		fn()
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			fn()
		}
	}
}
