package eventstream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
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
	if got := fmt.Sprint(f.reads[0]); got != "limit=200&order=stored" {
		t.Errorf("first read %q: a replaying listener reads from the start with no name filter", got)
	}
}

// Each catch-up read names its listener, for qits-events' figure of how far each
// is behind (qits-5571). The read for the first watermark is none, and an id no
// header can carry must not stop the listener.
func TestACatchUpReadNamesItsListener(t *testing.T) {
	f := newFakeEvents(t)
	f.add(frame(1, "A"))
	rec := &recorder{}
	b := newTestBus(t, f, testDB(t), newClock(), func(o *Options) {
		o.Listeners = []Listener{
			{ConsumerID: "test.one", Names: []string{"A"}, Handle: rec.handle},
			{ConsumerID: "test.two", Names: []string{"A"}, ReplayFromEpoch: true, Handle: rec.handle},
			{ConsumerID: "test\nthrée", Names: []string{"A"}, ReplayFromEpoch: true, Handle: rec.handle},
		}
	})
	for _, r := range b.CatchUp(context.Background()) {
		if !r.ReachedLogHead() {
			t.Errorf("%+v", r)
		}
	}
	if want := []string{"", "test.one", "test.two", ""}; !slices.Equal(f.from, want) {
		t.Errorf("the reads named %q, want %q", f.from, want)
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
				_, err := b.Publish(ctx, Event{Name: "B", Keep: KeepDays(30)})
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

func TestCatchUpOneUnknownConsumerAndNoListeners(t *testing.T) {
	b := newTestBus(t, newFakeEvents(t), failingDB{}, nil, nil)
	r := b.CatchUpOne(context.Background(), "nobody")
	if r.Status != Failed || !errors.Is(r.Err, errNoListener) || r.ConsumerID != "nobody" {
		t.Errorf("unknown consumer: %+v", r)
	}
	if r := b.CatchUp(context.Background()); r != nil {
		t.Errorf("a sweep without listeners: %+v", r)
	}
}

// While a sweep runs, a tick does not start a second one, and Ready stays up
// until the sweep passes its stall budget.
func TestReadinessDuringASweep(t *testing.T) {
	db := testDB(t)
	f := newFakeEvents(t)
	c := newClock()
	entered, release := make(chan struct{}), make(chan struct{})
	b := newTestBus(t, f, db, c, func(o *Options) {
		o.Listeners = []Listener{{ConsumerID: "test.slow", Names: []string{"A"},
			Handle: func(context.Context, pgx.Tx, Frame) error {
				entered <- struct{}{}
				<-release
				return nil
			}}}
	})
	ctx := context.Background()

	// A new consumer on an empty log starts at the start of the log.
	if r := b.CatchUp(ctx); !r[0].ReachedLogHead() {
		t.Fatalf("%+v", r)
	}
	if _, ev := watermarkOf(t, db, "test.slow"); ev != nil {
		t.Fatalf("the watermark of an empty log names event %s", *ev)
	}
	f.add(frame(1, "A"))
	done := make(chan []Result)
	go func() { done <- b.CatchUp(ctx) }()
	<-entered

	if r := b.sweep(ctx, false); r != nil {
		t.Errorf("a tick ran a second sweep: %+v", r)
	}
	if err := b.Ready(ctx); err != nil {
		t.Errorf("not ready during a sweep within its budget: %v", err)
	}
	c.advance(6 * time.Minute)
	if err := b.Ready(ctx); err == nil || !strings.Contains(err.Error(), "past its stall budget") {
		t.Errorf("a sweep past its budget: %v", err)
	}
	close(release)
	if r := <-done; !r[0].ReachedLogHead() || r[0].Handled != 1 {
		t.Fatalf("the event after an empty-log start: %+v", r)
	}
	if err := b.Ready(ctx); err != nil {
		t.Errorf("not ready after the sweep: %v", err)
	}
}

// The stall budget ends a sweep: a stuck handler stops, the listeners after
// it are not read, and their events stay owed.
func TestStallBudgetEndsTheSweep(t *testing.T) {
	db := testDB(t)
	f := newFakeEvents(t)
	f.add(frame(1, "A"))
	logs := &logRecords{}
	rec := &recorder{}
	b := newTestBus(t, f, db, newClock(), func(o *Options) {
		o.Logger = slog.New(logs)
		o.StallBudget = 300 * time.Millisecond
		o.Listeners = []Listener{
			{ConsumerID: "test.stuck", Names: []string{"A"}, ReplayFromEpoch: true,
				Handle: func(ctx context.Context, _ pgx.Tx, _ Frame) error { <-ctx.Done(); return ctx.Err() }},
			{ConsumerID: "test.next", Names: []string{"A"}, ReplayFromEpoch: true, Handle: rec.handle},
		}
	})
	ctx := context.Background()
	r := b.CatchUp(ctx)
	if r[0].Status != Incomplete || r[1].Status != Incomplete || !errors.Is(r[1].Err, context.DeadlineExceeded) {
		t.Fatalf("%+v", r)
	}
	if len(rec.ids()) != 0 {
		t.Error("a listener after the stall was read")
	}
	if logs.count(slog.LevelError, "stall budget") != 1 {
		t.Errorf("the stall was not logged:\n%s", logs.text())
	}
	var claims int
	_ = db.QueryRow(ctx, `select count(*) from consumed_event`).Scan(&claims)
	if claims != 0 {
		t.Errorf("%d claims: the stuck event was claimed", claims)
	}
	if err := b.Ready(ctx); err == nil || !strings.Contains(err.Error(), "test.stuck INCOMPLETE") {
		t.Errorf("ready after a stalled sweep: %v", err)
	}
}

func claimsOf(t *testing.T, db *pgxpool.Pool, listener string) int {
	t.Helper()
	var n int
	if err := db.QueryRow(context.Background(), `select count(*) from consumed_event where listener_id = $1`, listener).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// Whatever fails in the database, an event that was not handled stays owed
// and is handled once the failure is gone.
func TestDatabaseFailuresLeaveEventsOwed(t *testing.T) {
	ctx := context.Background()
	setup := func(t *testing.T, db DB, mod func(*Options)) (*fakeEvents, *recorder, *Bus) {
		f := newFakeEvents(t)
		rec := &recorder{failOn: map[string]int{}}
		b := newTestBus(t, f, db, newClock(), func(o *Options) {
			o.Listeners = []Listener{{ConsumerID: "test.db", Names: []string{"A"}, Handle: rec.handle}}
			if mod != nil {
				mod(o)
			}
		})
		return f, rec, b
	}

	t.Run("the watermark can not be read", func(t *testing.T) {
		db := testDB(t)
		_, _, b := setup(t, db, nil)
		if _, err := db.Exec(ctx, `drop table consumer_watermark`); err != nil {
			t.Fatal(err)
		}
		if r := b.CatchUpOne(ctx, "test.db"); r.Status != Failed || !strings.Contains(r.Err.Error(), "read watermark") {
			t.Errorf("%+v", r)
		}
	})

	t.Run("the first watermark can not be written", func(t *testing.T) {
		db := testDB(t)
		f, _, b := setup(t, db, nil)
		f.add(frame(1, "A"))
		blockWrites(t, db, "consumer_watermark")
		if r := b.CatchUpOne(ctx, "test.db"); r.Status != Failed || errors.Is(r.Err, errUnavailable) {
			t.Errorf("%+v", r)
		}
	})

	t.Run("the watermark can not advance", func(t *testing.T) {
		db := testDB(t)
		f, rec, b := setup(t, db, nil)
		b.CatchUpOne(ctx, "test.db")
		blockWrites(t, db, "consumer_watermark")
		f.add(frame(1, "A"), frame(2, "A"))
		if r := b.CatchUpOne(ctx, "test.db"); r.Status != Failed || r.Handled != 2 || !strings.Contains(r.Err.Error(), "advance watermark") {
			t.Fatalf("%+v", r)
		}
		unblockWrites(t, db, "consumer_watermark")
		if r := b.CatchUpOne(ctx, "test.db"); !r.ReachedLogHead() || r.Handled != 0 {
			t.Errorf("after the failure: %+v", r)
		}
		if len(rec.ids()) != 2 {
			t.Errorf("handled %v: a claimed event ran twice", rec.ids())
		}
		if _, ev := watermarkOf(t, db, "test.db"); ev == nil || *ev != frame(2, "A").ID {
			t.Errorf("watermark %v", ev)
		}
	})

	t.Run("the claim can not be written", func(t *testing.T) {
		db := testDB(t)
		f, rec, b := setup(t, db, nil)
		b.CatchUpOne(ctx, "test.db")
		blockWrites(t, db, "consumed_event")
		f.add(frame(1, "A"))
		if r := b.CatchUpOne(ctx, "test.db"); r.Status != Failed || r.Handled != 0 || len(rec.ids()) != 0 {
			t.Fatalf("%+v %v", r, rec.ids())
		}
		if _, ev := watermarkOf(t, db, "test.db"); ev != nil {
			t.Errorf("the watermark passed the owed event: %s", *ev)
		}
		unblockWrites(t, db, "consumed_event")
		if r := b.CatchUpOne(ctx, "test.db"); !r.ReachedLogHead() || r.Handled != 1 {
			t.Errorf("after the failure: %+v", r)
		}
	})

	t.Run("the transaction can not begin", func(t *testing.T) {
		pool := testDB(t)
		fail := true
		db := &hookDB{DB: pool, begin: func() error {
			if fail {
				return errors.New("no connection")
			}
			return nil
		}}
		f, rec, b := setup(t, db, nil)
		b.CatchUpOne(ctx, "test.db")
		f.add(frame(1, "A"))
		if r := b.CatchUpOne(ctx, "test.db"); r.Status != Failed || !strings.Contains(r.Err.Error(), "no connection") || len(rec.ids()) != 0 {
			t.Fatalf("%+v", r)
		}
		fail = false
		if r := b.CatchUpOne(ctx, "test.db"); !r.ReachedLogHead() || r.Handled != 1 {
			t.Errorf("after the failure: %+v", r)
		}
	})

	t.Run("the commit fails", func(t *testing.T) {
		db := testDB(t)
		calls := 0
		f, _, b := setup(t, db, func(o *Options) {
			o.Listeners[0].Handle = func(ctx context.Context, tx pgx.Tx, _ Frame) error {
				calls++
				if calls == 1 {
					_, _ = tx.Exec(ctx, `select 1/0`) // a handler that drops the error: the transaction is aborted
				}
				return nil
			}
		})
		b.CatchUpOne(ctx, "test.db")
		f.add(frame(1, "A"))
		if r := b.CatchUpOne(ctx, "test.db"); r.Status != Failed || r.Handled != 0 {
			t.Fatalf("%+v", r)
		}
		if n := claimsOf(t, db, "test.db"); n != 0 {
			t.Errorf("%d claims after a failed commit", n)
		}
		if r := b.CatchUpOne(ctx, "test.db"); !r.ReachedLogHead() || r.Handled != 1 || calls != 2 {
			t.Errorf("after the failure: %+v, %d calls", r, calls)
		}
	})

	t.Run("the handler panics", func(t *testing.T) {
		db := testDB(t)
		calls := 0
		f, _, b := setup(t, db, func(o *Options) {
			o.Listeners[0].Handle = func(context.Context, pgx.Tx, Frame) error {
				calls++
				if calls == 1 {
					panic("boom")
				}
				return nil
			}
		})
		b.CatchUpOne(ctx, "test.db")
		f.add(frame(1, "A"))
		if r := b.CatchUpOne(ctx, "test.db"); r.Status != Failed || !strings.Contains(r.Err.Error(), "panic: boom") {
			t.Fatalf("%+v", r)
		}
		if n := claimsOf(t, db, "test.db"); n != 0 {
			t.Errorf("%d claims after a panic", n)
		}
		if r := b.CatchUpOne(ctx, "test.db"); !r.ReachedLogHead() || r.Handled != 1 {
			t.Errorf("after the panic: %+v", r)
		}
	})

	t.Run("pruning fails", func(t *testing.T) {
		pool := testDB(t)
		logs := &logRecords{}
		db := &hookDB{DB: pool, exec: func(sql string) error {
			if strings.Contains(sql, "delete from consumed_event") {
				return errors.New("prune refused")
			}
			return nil
		}}
		f, _, b := setup(t, db, func(o *Options) { o.Logger = slog.New(logs) })
		b.CatchUpOne(ctx, "test.db")
		f.add(frame(1, "A"))
		if r := b.CatchUpOne(ctx, "test.db"); !r.ReachedLogHead() || r.Handled != 1 {
			t.Errorf("a failed prune failed the catch-up: %+v", r)
		}
		if logs.count(slog.LevelWarn, "could not prune") != 2 {
			t.Errorf("the failed prunes were not logged:\n%s", logs.text())
		}
	})
}

func TestCatchUpEdgeCases(t *testing.T) {
	ctx := context.Background()

	t.Run("an event without an id is skipped", func(t *testing.T) {
		db := testDB(t)
		f := newFakeEvents(t)
		logs := &logRecords{}
		noID := frame(1, "A")
		noID.ID, noID.OccurredAt = "", noID.OccurredAt.Add(time.Millisecond)
		f.add(frame(1, "A"), noID, frame(2, "A"))
		rec := &recorder{}
		b := newTestBus(t, f, db, newClock(), func(o *Options) {
			o.Logger = slog.New(logs)
			o.Listeners = []Listener{{ConsumerID: "test.noid", Names: []string{"A"}, ReplayFromEpoch: true, Handle: rec.handle}}
		})
		if r := b.CatchUpOne(ctx, "test.noid"); !r.ReachedLogHead() || r.Handled != 2 {
			t.Errorf("%+v", r)
		}
		if logs.count(slog.LevelWarn, "has no id") != 1 {
			t.Errorf("the skip was not logged:\n%s", logs.text())
		}
	})

	t.Run("an empty page that is not the last", func(t *testing.T) {
		db := testDB(t)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("order") == storedOrder {
				_, _ = io.WriteString(w, `{"events":[],"nextCursor":"2026-12-01T00:00:00Z,x"}`)
				return
			}
			_, _ = io.WriteString(w, `{"events":[]}`)
		}))
		defer srv.Close()
		b := newTestBus(t, newFakeEvents(t), db, newClock(), func(o *Options) {
			o.EventsURL = srv.URL
			o.Listeners = []Listener{{ConsumerID: "test.empty", Names: []string{"A"}, Handle: (&recorder{}).handle}}
		})
		if r := b.CatchUpOne(ctx, "test.empty"); r.Status != Incomplete || !strings.Contains(r.Err.Error(), "empty page") {
			t.Errorf("%+v", r)
		}
		if err := b.Ready(ctx); err == nil {
			t.Error("ready without reaching the head")
		}
	})

	t.Run("the log can not be read after the start", func(t *testing.T) {
		db := testDB(t)
		f := newFakeEvents(t)
		logs := &logRecords{}
		b := newTestBus(t, f, db, newClock(), func(o *Options) {
			o.Logger = slog.New(logs)
			o.Listeners = []Listener{{ConsumerID: "test.down", Names: []string{"A"}, Handle: (&recorder{}).handle}}
		})
		b.CatchUpOne(ctx, "test.down")
		f.mu.Lock()
		f.down = true
		f.mu.Unlock()
		if r := b.CatchUpOne(ctx, "test.down"); r.Status != Unavailable || !errors.Is(r.Err, errUnavailable) {
			t.Errorf("%+v", r)
		}
		if logs.count(slog.LevelWarn, "could not read the log") != 1 {
			t.Errorf("the failed read was not logged:\n%s", logs.text())
		}
	})

	t.Run("a cancelled catch-up stops between pages", func(t *testing.T) {
		pool := testDB(t)
		f := newFakeEvents(t)
		f.add(frame(1, "A"), frame(2, "A"))
		old := pageSize
		pageSize = 1
		t.Cleanup(func() { pageSize = old })
		cctx, cancel := context.WithCancel(ctx)
		defer cancel()
		writes := 0
		db := &hookDB{DB: pool, afterExec: func(sql string) {
			if strings.Contains(sql, "consumer_watermark") {
				if writes++; writes == 2 { // the first is the start, the second the first page
					cancel()
				}
			}
		}}
		rec := &recorder{}
		b := newTestBus(t, f, db, newClock(), func(o *Options) {
			o.Listeners = []Listener{{ConsumerID: "test.cancel", Names: []string{"A"}, ReplayFromEpoch: true, Handle: rec.handle}}
		})
		r := b.CatchUpOne(cctx, "test.cancel")
		if r.Status != Incomplete || r.Handled != 1 || !errors.Is(r.Err, context.Canceled) {
			t.Errorf("%+v", r)
		}
		if _, ev := watermarkOf(t, pool, "test.cancel"); ev == nil || *ev != frame(1, "A").ID {
			t.Errorf("watermark %v, want the first page's event", ev)
		}
		if len(f.reads) != 1 {
			t.Errorf("reads %v: a cancelled catch-up read another page", f.reads)
		}
	})
}

// Claims more than the horizon below the watermark are pruned; newer ones stay.
func TestPruneDropsOldClaims(t *testing.T) {
	db := testDB(t)
	f := newFakeEvents(t)
	f.add(frame(1, "A")) // the watermark ends at 2026-12-01T00:00:01Z
	rec := &recorder{}
	b := newTestBus(t, f, db, newClock(), func(o *Options) {
		o.Listeners = []Listener{{ConsumerID: "test.prune", Names: []string{"A"}, ReplayFromEpoch: true, Handle: rec.handle}}
	})
	ctx := context.Background()
	for id, at := range map[string]time.Time{
		"old":    time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC), // more than 24 h below
		"recent": time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC),
	} {
		if _, err := db.Exec(ctx, `insert into consumed_event values ('test.prune', $1, $2)`, id, at); err != nil {
			t.Fatal(err)
		}
	}
	if r := b.CatchUpOne(ctx, "test.prune"); !r.ReachedLogHead() || r.Handled != 1 {
		t.Fatalf("%+v", r)
	}
	rows, _ := db.Query(ctx, `select event_id from consumed_event where listener_id = 'test.prune' order by event_id`)
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{frame(1, "A").ID, "recent"}; fmt.Sprint(ids) != fmt.Sprint(want) {
		t.Errorf("claims %v, want %v", ids, want)
	}
}

// qits-3637: a frame qits-events stored late is still offered, although it
// happened before a frame this listener already swept. On 2026-12-09 an
// outbox stored four verdicts of 08:03-08:04 at 08:05:40-45, after one of
// 08:05:29 had been stored and swept; paged by occurredAt, the watermark was
// already past all four.
func TestALateStoredFrameWithAnOlderOccurredAtIsOffered(t *testing.T) {
	db := testDB(t)
	f := newFakeEvents(t)
	f.add(frame(1, "A"))
	rec := &recorder{}
	b := newTestBus(t, f, db, newClock(), func(o *Options) {
		o.Listeners = []Listener{{ConsumerID: "test.late", Names: []string{"A"}, Handle: rec.handle}}
	})
	ctx := context.Background()
	if r := b.CatchUpOne(ctx, "test.late"); !r.ReachedLogHead() || r.Handled != 0 {
		t.Fatalf("start at the head: %+v", r)
	}
	f.add(frame(46, "A"))
	if r := b.CatchUpOne(ctx, "test.late"); !r.ReachedLogHead() || r.Handled != 1 {
		t.Fatalf("the frame that happened later: %+v", r)
	}

	// The outbox retry: stored now, with the instants the events happened at.
	f.add(frame(3, "A"), frame(30, "A"))
	if r := b.CatchUpOne(ctx, "test.late"); !r.ReachedLogHead() || r.Handled != 2 {
		t.Fatalf("the late frames: %+v", r)
	}
	want := []string{frame(46, "A").ID, frame(3, "A").ID, frame(30, "A").ID}
	if got := rec.ids(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("handled %v, want %v", got, want)
	}
	if _, ev := watermarkOf(t, db, "test.late"); ev == nil || *ev != frame(30, "A").ID {
		t.Errorf("watermark %v, want the last frame stored", ev)
	}
	f.mu.Lock()
	last := f.reads[len(f.reads)-1]
	f.mu.Unlock()
	if want := "cursor=" + frame(46, "A").ID + "&limit=200&name=A&order=stored"; last != want {
		t.Errorf("the sweep read %q, want %q: it resumes from the id it kept, in storage order", last, want)
	}
}

// Nothing is lost while qits-events cannot be read: every frame stored in the
// outage, a late-stored one among them, arrives on the next sweep, and a frame
// already claimed before it is not handled twice.
func TestFramesStoredDuringAnOutageArriveOnTheNextSweepAndNoneTwice(t *testing.T) {
	db := testDB(t)
	f := newFakeEvents(t)
	f.add(frame(1, "A"))
	rec := &recorder{failOn: map[string]int{}}
	b := newTestBus(t, f, db, newClock(), func(o *Options) {
		o.Listeners = []Listener{{ConsumerID: "test.outage", Names: []string{"A"}, Handle: rec.handle}}
	})
	ctx := context.Background()
	if r := b.CatchUpOne(ctx, "test.outage"); !r.ReachedLogHead() {
		t.Fatalf("start at the head: %+v", r)
	}

	// Frame 60 is claimed and handled; 65 fails, so the watermark stays put
	// and 60 will be read again.
	f.add(frame(60, "A"), frame(65, "A"))
	rec.failOn[frame(65, "A").ID] = 1
	if r := b.CatchUpOne(ctx, "test.outage"); r.Status != Failed || r.Handled != 1 {
		t.Fatalf("the sweep before the outage: %+v", r)
	}

	f.mu.Lock()
	f.down = true
	f.mu.Unlock()
	f.add(frame(70, "A"), frame(5, "A"), frame(80, "A"))
	if r := b.CatchUpOne(ctx, "test.outage"); r.Status != Unavailable || r.Handled != 0 {
		t.Fatalf("a sweep in the outage: %+v", r)
	}
	f.mu.Lock()
	f.down = false
	f.mu.Unlock()

	if r := b.CatchUpOne(ctx, "test.outage"); !r.ReachedLogHead() || r.Handled != 4 {
		t.Fatalf("the sweep after the outage: %+v", r)
	}
	want := []string{frame(60, "A").ID, frame(65, "A").ID, frame(70, "A").ID, frame(5, "A").ID, frame(80, "A").ID}
	if got := rec.ids(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("handled %v, want %v: each once, in storage order", got, want)
	}
	if n := claimsOf(t, db, "test.outage"); n != 5 {
		t.Errorf("%d claims, want 5", n)
	}
	if _, ev := watermarkOf(t, db, "test.outage"); ev == nil || *ev != frame(80, "A").ID {
		t.Errorf("watermark %v, want the last frame stored", ev)
	}
}

// A watermark written under the occurredAt order carries over: its id is the
// resume point, with no migration.
func TestAnExistingWatermarkResumesFromItsID(t *testing.T) {
	db := testDB(t)
	f := newFakeEvents(t)
	f.add(frame(1, "A"), frame(2, "A"), frame(3, "A"))
	ctx := context.Background()
	if _, err := db.Exec(ctx, `insert into consumer_watermark (listener_id, occurred_at, event_id) values ('test.old', $1, $2)`,
		frame(2, "A").OccurredAt, frame(2, "A").ID); err != nil {
		t.Fatal(err)
	}
	rec := &recorder{}
	b := newTestBus(t, f, db, newClock(), func(o *Options) {
		o.Listeners = []Listener{{ConsumerID: "test.old", Names: []string{"A"}, Handle: rec.handle}}
	})
	if r := b.CatchUpOne(ctx, "test.old"); !r.ReachedLogHead() || r.Handled != 1 {
		t.Fatalf("%+v", r)
	}
	if got, want := fmt.Sprint(rec.ids()), fmt.Sprint([]string{frame(3, "A").ID}); got != want {
		t.Errorf("handled %s, want %s", got, want)
	}
	f.mu.Lock()
	first := f.reads[0]
	f.mu.Unlock()
	if want := "cursor=" + frame(2, "A").ID + "&limit=200&name=A&order=stored"; first != want {
		t.Errorf("the first read %q, want %q", first, want)
	}
}

// A watermark whose id qits-events does not hold is answered 400: the sweep
// reports the log unavailable and moves nothing, rather than guessing.
func TestAWatermarkTheLogDoesNotHoldIsUnavailable(t *testing.T) {
	db := testDB(t)
	f := newFakeEvents(t)
	f.add(frame(1, "A"))
	ctx := context.Background()
	if _, err := db.Exec(ctx, `insert into consumer_watermark (listener_id, occurred_at, event_id) values ('test.gone', $1, 'gone')`,
		frame(1, "A").OccurredAt); err != nil {
		t.Fatal(err)
	}
	rec := &recorder{}
	b := newTestBus(t, f, db, newClock(), func(o *Options) {
		o.Listeners = []Listener{{ConsumerID: "test.gone", Names: []string{"A"}, Handle: rec.handle}}
	})
	if r := b.CatchUpOne(ctx, "test.gone"); r.Status != Unavailable || !errors.Is(r.Err, errUnavailable) || r.Handled != 0 {
		t.Fatalf("%+v", r)
	}
	if _, ev := watermarkOf(t, db, "test.gone"); ev == nil || *ev != "gone" {
		t.Errorf("the watermark moved: %v", ev)
	}
}
