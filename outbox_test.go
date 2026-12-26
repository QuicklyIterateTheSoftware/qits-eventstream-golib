package eventstream

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type outboxRow struct {
	Status    string
	Attempts  int
	Refusals  int
	Next      *time.Time
	LastError *string
}

func readRow(t *testing.T, db *pgxpool.Pool, id string) (outboxRow, bool) {
	t.Helper()
	var r outboxRow
	err := db.QueryRow(context.Background(),
		`select status, attempts, refusals, next_attempt_at, last_error from outbox_event where id = $1`, id).
		Scan(&r.Status, &r.Attempts, &r.Refusals, &r.Next, &r.LastError)
	if err != nil {
		return r, false
	}
	return r, true
}

// An inline attempt that gets no answer within the default 5 s puts the event
// in the outbox, and the sweeper delivers the same bytes later.
func TestUnansweredPublishGoesToTheOutboxAndTheSweeperDeliversIt(t *testing.T) {
	db := testDB(t)
	f := newFakeEvents(t)
	f.hang = make(chan struct{})
	c := newClock()
	b := newTestBus(t, f, db, c, nil)

	start := time.Now()
	id, err := b.Publish(context.Background(), Event{Name: "BuildSuccessful", Keep: KeepDays(30), Payload: map[string]string{"runId": "r1"}})
	took := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if took < 5*time.Second || took > 7*time.Second {
		t.Errorf("the inline attempt took %s, want about the 5 s default", took)
	}
	r, ok := readRow(t, db, id)
	if !ok {
		t.Fatal("the unanswered event is not in the outbox")
	}
	if r.Status != "PENDING" || r.Attempts != 1 || r.Refusals != 0 || r.Next == nil || !r.Next.Equal(c.now().Add(time.Second)) {
		t.Errorf("row %+v", r)
	}
	inline := f.lastPut().body

	close(f.hang)
	f.mu.Lock()
	f.hang = nil
	f.mu.Unlock()

	if n, err := b.SweepOutbox(context.Background()); err != nil || n != 0 {
		t.Fatalf("a row that is not due was tried: %d %v", n, err)
	}
	c.advance(time.Second)
	if n, err := b.SweepOutbox(context.Background()); err != nil || n != 1 {
		t.Fatalf("sweep: %d %v", n, err)
	}
	if _, ok := readRow(t, db, id); ok {
		t.Error("the delivered row is still in the outbox")
	}
	if !bytes.Equal(f.lastPut().body, inline) {
		t.Errorf("the retry sent other bytes:\n%s\n%s", inline, f.lastPut().body)
	}
	if f.lastPut().auth != "Bearer test-token" {
		t.Error("the retry carried no bearer")
	}
}

// Refusals (a 4xx other than 400) spend the budget; silence does not; a 400
// gives up at once. A 5xx or a 429 is outbox_transient_test.go.
func TestOutboxFailureClasses(t *testing.T) {
	db := testDB(t)
	c := newClock()
	ctx := context.Background()

	t.Run("refused five times gives up", func(t *testing.T) {
		f := newFakeEvents(t)
		f.status = func(int) int { return http.StatusNotFound }
		b := newTestBus(t, f, db, c, nil)
		id, err := b.Publish(ctx, Event{Name: "X", Keep: KeepDays(30)})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 10; i++ {
			c.advance(10 * time.Minute)
			if _, err := b.SweepOutbox(ctx); err != nil {
				t.Fatal(err)
			}
		}
		r, _ := readRow(t, db, id)
		if r.Status != "FAILED" || r.Refusals != 5 || r.Attempts != 5 || r.Next != nil {
			t.Errorf("row %+v", r)
		}
	})

	t.Run("a reused id gives up at once", func(t *testing.T) {
		f := newFakeEvents(t)
		f.status = func(int) int { return http.StatusBadRequest }
		b := newTestBus(t, f, db, c, nil)
		id, _ := b.Publish(ctx, Event{Name: "X", Keep: KeepDays(30)})
		r, _ := readRow(t, db, id)
		if r.Status != "FAILED" || r.Attempts != 1 {
			t.Errorf("row %+v", r)
		}
	})

	t.Run("silence never gives up", func(t *testing.T) {
		f := newFakeEvents(t)
		b := newTestBus(t, f, db, c, func(o *Options) { o.PublishTimeout = 300 * time.Millisecond })
		f.srv.Close() // nothing answers
		id, err := b.Publish(ctx, Event{Name: "X", Keep: KeepDays(30)})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 8; i++ {
			c.advance(10 * time.Minute)
			if _, err := b.SweepOutbox(ctx); err != nil {
				t.Fatal(err)
			}
		}
		r, _ := readRow(t, db, id)
		if r.Status != "PENDING" || r.Attempts != 9 || r.Refusals != 0 || r.LastError == nil {
			t.Errorf("row %+v", r)
		}
		if want := c.now().Add(5 * time.Minute); !r.Next.Equal(want) {
			t.Errorf("next attempt %s, want the 5 min cap %s", r.Next, want)
		}
	})
}

// A cancelled caller does not lose its event.
func TestCancelledCallerStillPublishes(t *testing.T) {
	f := newFakeEvents(t)
	b := newTestBus(t, f, failingDB{}, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := b.Publish(ctx, Event{Name: "X", Keep: KeepDays(30)}); err != nil {
		t.Fatal(err)
	}
	if f.putCount() != 1 {
		t.Error("the event was not sent")
	}
}

// owe puts one event in the outbox (a 500 answers it inline) and makes it due.
func owe(t *testing.T, b *Bus, f *fakeEvents, c *clock) string {
	t.Helper()
	f.mu.Lock()
	f.status = func(int) int { return http.StatusInternalServerError }
	f.mu.Unlock()
	id, err := b.Publish(context.Background(), Event{Name: "X", Keep: KeepDays(30)})
	if err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.status = nil
	f.mu.Unlock()
	c.advance(time.Second)
	return id
}

func TestSweepFailuresKeepTheEventOwed(t *testing.T) {
	ctx := context.Background()

	t.Run("the outbox can not be read", func(t *testing.T) {
		b := newTestBus(t, newFakeEvents(t), failingDB{}, nil, nil)
		if n, err := b.SweepOutbox(ctx); n != 0 || !errors.Is(err, errNoDB) || !strings.Contains(err.Error(), "read the outbox") {
			t.Errorf("%d %v", n, err)
		}
	})

	t.Run("a delivered row can not be deleted", func(t *testing.T) {
		pool := testDB(t)
		db := &hookDB{DB: pool, exec: func(sql string) error {
			if strings.HasPrefix(sql, "delete from outbox_event") {
				return errors.New("delete refused")
			}
			return nil
		}}
		f, c := newFakeEvents(t), newClock()
		b := newTestBus(t, f, db, c, nil)
		id := owe(t, b, f, c)
		if n, err := b.SweepOutbox(ctx); n != 1 || err == nil || !strings.Contains(err.Error(), "delete delivered outbox row") {
			t.Fatalf("%d %v", n, err)
		}
		if r, ok := readRow(t, pool, id); !ok || r.Status != "PENDING" {
			t.Errorf("the row is gone or changed: %+v %v", r, ok)
		}
	})

	t.Run("an attempt can not be recorded", func(t *testing.T) {
		db := testDB(t)
		f, c := newFakeEvents(t), newClock()
		b := newTestBus(t, f, db, c, nil)
		id := owe(t, b, f, c)
		blockWrites(t, db, "outbox_event")
		f.mu.Lock()
		f.status = func(int) int { return http.StatusInternalServerError }
		f.mu.Unlock()
		if n, err := b.SweepOutbox(ctx); n != 1 || err == nil || !strings.Contains(err.Error(), "update outbox row") {
			t.Fatalf("%d %v", n, err)
		}
		if r, _ := readRow(t, db, id); r.Status != "PENDING" || r.Attempts != 1 {
			t.Errorf("row %+v", r)
		}
	})

	t.Run("a stopped sweep does not count its attempt", func(t *testing.T) {
		db := testDB(t)
		f, c := newFakeEvents(t), newClock()
		b := newTestBus(t, f, db, c, nil)
		id := owe(t, b, f, c)
		f.mu.Lock()
		f.hang = make(chan struct{})
		f.mu.Unlock()
		sctx, cancel := context.WithCancel(ctx)
		go func() {
			eventually(t, "the PUT", func() bool { return f.putCount() == 2 })
			cancel()
		}()
		if n, err := b.SweepOutbox(sctx); n != 1 || err != nil {
			t.Fatalf("%d %v", n, err)
		}
		if r, _ := readRow(t, db, id); r.Status != "PENDING" || r.Attempts != 1 || r.Refusals != 0 {
			t.Errorf("row %+v: the cancelled attempt was counted", r)
		}
	})

	t.Run("a cancelled sweep leaves the rest", func(t *testing.T) {
		pool := testDB(t)
		sctx, cancel := context.WithCancel(ctx)
		defer cancel()
		db := &hookDB{DB: pool, afterExec: func(sql string) {
			if strings.HasPrefix(sql, "delete from outbox_event") {
				cancel()
			}
		}}
		f, c := newFakeEvents(t), newClock()
		b := newTestBus(t, f, db, c, nil)
		first := owe(t, b, f, c)
		second := owe(t, b, f, c)
		if n, err := b.SweepOutbox(sctx); n != 1 || err != nil {
			t.Fatalf("%d %v", n, err)
		}
		if _, ok := readRow(t, pool, first); ok {
			t.Error("the first row was not delivered")
		}
		if r, ok := readRow(t, pool, second); !ok || r.Attempts != 1 {
			t.Errorf("the second row was touched: %+v %v", r, ok)
		}
	})
}

// One outbox sweep at a time: a second caller returns at once.
func TestOneOutboxSweepAtATime(t *testing.T) {
	db := testDB(t)
	f, c := newFakeEvents(t), newClock()
	b := newTestBus(t, f, db, c, nil)
	id := owe(t, b, f, c)
	f.mu.Lock()
	f.hang = make(chan struct{})
	f.mu.Unlock()
	done := make(chan int)
	go func() {
		n, _ := b.SweepOutbox(context.Background())
		done <- n
	}()
	eventually(t, "the first sweep's PUT", func() bool { return f.putCount() == 2 })
	if n, err := b.SweepOutbox(context.Background()); n != 0 || err != nil {
		t.Errorf("a second sweep ran: %d %v", n, err)
	}
	close(f.hang)
	if n := <-done; n != 1 {
		t.Errorf("the first sweep tried %d", n)
	}
	if _, ok := readRow(t, db, id); ok {
		t.Error("the row was not delivered")
	}
}

// Run sweeps the outbox on its interval and logs a sweep that fails.
func TestRunSweepsTheOutbox(t *testing.T) {
	db := testDB(t)
	f, c := newFakeEvents(t), newClock()
	b := newTestBus(t, f, db, c, func(o *Options) { o.SweepInterval = 20 * time.Millisecond })
	id := owe(t, b, f, c)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { b.Run(ctx); close(done) }()
	eventually(t, "Run delivers the row", func() bool { _, ok := readRow(t, db, id); return !ok })
	cancel()
	<-done

	logs := &logRecords{}
	broken := newTestBus(t, f, failingDB{}, nil, func(o *Options) {
		o.SweepInterval = 20 * time.Millisecond
		o.Logger = slog.New(logs)
	})
	ctx, cancel = context.WithCancel(context.Background())
	done = make(chan struct{})
	go func() { broken.Run(ctx); close(done) }()
	eventually(t, "the failed sweep is logged", func() bool { return logs.count(slog.LevelWarn, "outbox sweep failed") > 0 })
	cancel()
	<-done
}
