package eventstream

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func frame(n int, name string) Frame {
	return Frame{
		ID:         fmt.Sprintf("00000000-0000-4000-8000-%012d", n),
		Name:       name,
		OccurredAt: time.Date(2026, 12, 1, 0, 0, n, 0, time.UTC),
		Payload:    fmt.Sprintf(`{"n":%d}`, n),
	}
}

// recorder is a durable listener's handler that remembers what it handled.
type recorder struct {
	mu      sync.Mutex
	handled []string
	failOn  map[string]int // event id → how many more times to fail
}

func (r *recorder) handle(_ context.Context, _ pgx.Tx, f Frame) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failOn[f.ID] > 0 {
		r.failOn[f.ID]--
		return errors.New("handler failed")
	}
	r.handled = append(r.handled, f.ID)
	return nil
}

func (r *recorder) ids() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.handled...)
}

func watermarkOf(t *testing.T, db *pgxpool.Pool, id string) (time.Time, *string) {
	t.Helper()
	var at time.Time
	var event *string
	if err := db.QueryRow(context.Background(),
		`select occurred_at, event_id from consumer_watermark where listener_id = $1`, id).Scan(&at, &event); err != nil {
		t.Fatal(err)
	}
	return at, event
}

func TestListenerCatchesUpFromItsWatermark(t *testing.T) {
	db := testDB(t)
	f := newFakeEvents(t)
	f.add(frame(1, "A"), frame(2, "A"), frame(3, "B"))
	old := pageSize
	pageSize = 2
	t.Cleanup(func() { pageSize = old })

	rec := &recorder{failOn: map[string]int{}}
	b := newTestBus(t, f, db, newClock(), func(o *Options) {
		o.Listeners = []Listener{{ConsumerID: "test.a", Names: []string{"A"}, Handle: rec.handle}}
	})
	ctx := context.Background()

	// A new consumer starts at the head: the history is not handled.
	r := b.CatchUpOne(ctx, "test.a")
	if !r.ReachedLogHead() || r.Handled != 0 || len(rec.ids()) != 0 {
		t.Fatalf("first catch-up: %+v, handled %v", r, rec.ids())
	}
	if _, ev := watermarkOf(t, db, "test.a"); ev == nil || *ev != frame(2, "A").ID {
		t.Fatalf("the watermark is not at the newest A: %v", ev)
	}

	// New events, over several pages, one of them failing once.
	f.add(frame(4, "A"), frame(5, "B"), frame(6, "A"), frame(7, "A"), frame(8, "A"))
	rec.failOn[frame(7, "A").ID] = 1
	r = b.CatchUpOne(ctx, "test.a")
	if r.Status != Failed || r.Handled != 2 {
		t.Fatalf("catch-up with a failing handler: %+v", r)
	}
	if _, ev := watermarkOf(t, db, "test.a"); *ev != frame(6, "A").ID {
		t.Errorf("the watermark passed the failed event: %s", *ev)
	}

	r = b.CatchUpOne(ctx, "test.a")
	if !r.ReachedLogHead() || r.Handled != 2 {
		t.Fatalf("retry: %+v", r)
	}
	want := []string{frame(4, "A").ID, frame(6, "A").ID, frame(7, "A").ID, frame(8, "A").ID}
	if got := rec.ids(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("handled %v, want %v", got, want)
	}
	at, ev := watermarkOf(t, db, "test.a")
	if *ev != frame(8, "A").ID || !at.Equal(frame(8, "A").OccurredAt) {
		t.Errorf("watermark %s %s", at, *ev)
	}

	// Nothing new: nothing handled, and an event already claimed is not handled twice.
	if _, err := db.Exec(ctx, `update consumer_watermark set occurred_at = $1, event_id = $2 where listener_id = 'test.a'`,
		frame(6, "A").OccurredAt, frame(6, "A").ID); err != nil {
		t.Fatal(err)
	}
	r = b.CatchUpOne(ctx, "test.a")
	if !r.ReachedLogHead() || r.Handled != 0 || len(rec.ids()) != 4 {
		t.Errorf("a re-read handled claimed events again: %+v %v", r, rec.ids())
	}
}

func TestReplayFromEpochAndSelects(t *testing.T) {
	db := testDB(t)
	f := newFakeEvents(t)
	f.add(frame(1, "A"), frame(2, "B"), frame(3, "A"))
	rec := &recorder{}
	b := newTestBus(t, f, db, newClock(), func(o *Options) {
		o.Listeners = []Listener{{ConsumerID: "test.all", Names: []string{"*"}, ReplayFromEpoch: true, Handle: rec.handle,
			Selects: func(fr Frame) bool { return fr.ID != frame(3, "A").ID }}}
	})
	res := b.CatchUp(context.Background())
	if len(res) != 1 || !res[0].ReachedLogHead() || res[0].Handled != 2 {
		t.Fatalf("%+v", res)
	}
	var claims int
	_ = db.QueryRow(context.Background(), `select count(*) from consumed_event where listener_id = 'test.all'`).Scan(&claims)
	if claims != 2 {
		t.Errorf("%d claims, want 2: an event Selects refused was stored", claims)
	}
	if got := fmt.Sprint(f.reads[0]); got != "limit=200&order=asc" {
		t.Errorf("first read %q: a replaying listener reads from the start with no name filter", got)
	}
}

// The handler's context carries the event as the cause, so a publish from it records the parent.
func TestHandlerPublishRecordsTheCause(t *testing.T) {
	db := testDB(t)
	f := newFakeEvents(t)
	f.add(frame(1, "A"))
	var b *Bus
	b = newTestBus(t, f, db, newClock(), func(o *Options) {
		o.Listeners = []Listener{{ConsumerID: "test.cause", Names: []string{"A"}, ReplayFromEpoch: true,
			Handle: func(ctx context.Context, _ pgx.Tx, fr Frame) error {
				_, err := b.Publish(ctx, Event{Name: "B"})
				return err
			}}}
	})
	b.CatchUp(context.Background())
	f.mu.Lock()
	defer f.mu.Unlock()
	if last := f.log[len(f.log)-1]; last.Name != "B" || last.ParentID != frame(1, "A").ID {
		t.Errorf("follow-up %+v", last)
	}
}

func TestReadinessWaitsForCatchUp(t *testing.T) {
	db := testDB(t)
	f := newFakeEvents(t)
	f.add(frame(1, "A"))
	c := newClock()
	rec := &recorder{}
	b := newTestBus(t, f, db, c, func(o *Options) {
		o.Listeners = []Listener{{ConsumerID: "test.ready", Names: []string{"A"}, Handle: rec.handle}}
	})
	ctx := context.Background()

	if err := b.Ready(ctx); err == nil {
		t.Fatal("ready before any catch-up")
	}
	f.down = true
	if r := b.CatchUp(ctx); r[0].Status != Unavailable {
		t.Fatalf("%+v", r)
	}
	if err := b.Ready(ctx); err == nil {
		t.Fatal("ready while the log cannot be read")
	}
	f.mu.Lock()
	f.down = false
	f.mu.Unlock()
	if r := b.CatchUp(ctx); !r[0].ReachedLogHead() {
		t.Fatalf("%+v", r)
	}
	if err := b.Ready(ctx); err != nil {
		t.Fatalf("not ready after catching up: %v", err)
	}
	c.advance(6 * time.Minute) // past the horizon (the 5 min stall budget)
	if err := b.Ready(ctx); err == nil {
		t.Error("ready with no sweep for longer than the horizon")
	}
	b.CatchUp(ctx)
	if err := b.Ready(ctx); err != nil {
		t.Errorf("not ready after a fresh sweep: %v", err)
	}
}

func TestReadyWithoutListeners(t *testing.T) {
	b := newTestBus(t, newFakeEvents(t), failingDB{}, nil, nil)
	if err := b.Ready(context.Background()); err != nil {
		t.Error(err)
	}
}

func TestRunCatchesUpAtStart(t *testing.T) {
	db := testDB(t)
	f := newFakeEvents(t)
	f.add(frame(1, "A"))
	rec := &recorder{}
	b := newTestBus(t, f, db, nil, func(o *Options) {
		o.Listeners = []Listener{{ConsumerID: "test.run", Names: []string{"A"}, ReplayFromEpoch: true, Handle: rec.handle}}
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { b.Run(ctx); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for b.Ready(ctx) != nil && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
	if len(rec.ids()) != 1 {
		t.Errorf("handled %v", rec.ids())
	}
}
