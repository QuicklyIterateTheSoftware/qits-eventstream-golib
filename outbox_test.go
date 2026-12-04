package eventstream

import (
	"bytes"
	"context"
	"net/http"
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
	id, err := b.Publish(context.Background(), Event{Name: "BuildSuccessful", Payload: map[string]string{"runId": "r1"}})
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

// Refusals spend the budget; silence does not; a 400 gives up at once.
func TestOutboxFailureClasses(t *testing.T) {
	db := testDB(t)
	c := newClock()
	ctx := context.Background()

	t.Run("refused five times gives up", func(t *testing.T) {
		f := newFakeEvents(t)
		f.status = func(int) int { return http.StatusInternalServerError }
		b := newTestBus(t, f, db, c, nil)
		id, err := b.Publish(ctx, Event{Name: "X"})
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
		id, _ := b.Publish(ctx, Event{Name: "X"})
		r, _ := readRow(t, db, id)
		if r.Status != "FAILED" || r.Attempts != 1 {
			t.Errorf("row %+v", r)
		}
	})

	t.Run("silence never gives up", func(t *testing.T) {
		f := newFakeEvents(t)
		b := newTestBus(t, f, db, c, func(o *Options) { o.PublishTimeout = 300 * time.Millisecond })
		f.srv.Close() // nothing answers
		id, err := b.Publish(ctx, Event{Name: "X"})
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
	if _, err := b.Publish(ctx, Event{Name: "X"}); err != nil {
		t.Fatal(err)
	}
	if f.putCount() != 1 {
		t.Error("the event was not sent")
	}
}
