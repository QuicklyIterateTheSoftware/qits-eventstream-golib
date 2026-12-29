package eventstream

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// qits-4287, as qits-4282 in qits-eventstream-javalib: a 5xx or a 429 says the
// bus cannot take an event now, nothing about the event.

// Every answer lands in the class the outbox treats it by.
func TestAnswersAreClassified(t *testing.T) {
	var status atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(int(status.Load()))
	}))
	defer srv.Close()
	c := newClient(&Options{EventsURL: srv.URL, Tokens: staticTokens{}, Client: &http.Client{}, Logger: quietLogger()})
	for code, want := range map[int]outcome{
		200: delivered, 201: delivered,
		400: rejected,
		401: refused, 403: refused, 404: refused, 409: refused, 413: refused, 422: refused,
		429: unavailable, 500: unavailable, 501: unavailable, 502: unavailable, 503: unavailable, 504: unavailable, 599: unavailable,
	} {
		status.Store(int32(code))
		if d := c.put(context.Background(), "00000000-0000-4000-8000-000000000001", []byte("{}")); d.outcome != want {
			t.Errorf("%d: outcome %d, want %d (%s)", code, d.outcome, want, d.detail)
		}
	}
}

// Criterion 1: a 5xx or 429 is retried on the backoff, settles at the cap and
// never spends the refusal budget, and the event is delivered once the bus
// takes it.
func TestTransientAnswersNeverRunAnEventOutOfTries(t *testing.T) {
	for _, code := range []int{http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusTooManyRequests} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			db, f, c := testDB(t), newFakeEvents(t), newClock()
			logs := &logRecords{}
			b := newTestBus(t, f, db, c, func(o *Options) { o.Logger = slog.New(logs) })
			f.status = func(int) int { return code }
			ctx := context.Background()
			id, err := b.Publish(ctx, Event{Name: "DeploymentActive", Keep: KeepDays(30)})
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 10; i++ {
				c.advance(10 * time.Minute)
				if n, err := b.SweepOutbox(ctx); err != nil || n != 1 {
					t.Fatalf("sweep %d: %d %v", i, n, err)
				}
			}
			r, _ := readRow(t, db, id)
			if r.Status != "PENDING" || r.Attempts != 11 || r.Refusals != 0 || r.LastError == nil ||
				!strings.HasPrefix(*r.LastError, fmt.Sprint(code)) {
				t.Errorf("row %+v %q", r, deref(r.LastError))
			}
			if want := c.now().Add(outboxCap); r.Next == nil || !r.Next.Equal(want) {
				t.Errorf("next attempt %v, want the 5 min cap %s", r.Next, want)
			}
			if n := logs.count(slog.LevelWarn, "qits-events is answering but failing"); n != 10 {
				t.Errorf("%d answering-but-failing WARNs, want one per sweep", n)
			}
			if logs.count(slog.LevelWarn, "gave up") != 0 {
				t.Error("an event was given up on a transient answer")
			}

			f.mu.Lock()
			f.status = nil
			f.mu.Unlock()
			c.advance(outboxCap)
			if n, err := b.SweepOutbox(ctx); err != nil || n != 1 {
				t.Fatalf("%d %v", n, err)
			}
			if _, ok := readRow(t, db, id); ok {
				t.Error("the event was not delivered once qits-events took it")
			}
		})
	}
}

// Criterion 2: a 4xx other than 400 still spends the budget, a 5xx in between
// spends none of it, and the fifth refusal gives the event up.
func TestOtherRefusalsSpendTheBudget(t *testing.T) {
	for _, code := range []int{http.StatusUnauthorized, http.StatusNotFound, http.StatusConflict, http.StatusRequestEntityTooLarge} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			db, f, c := testDB(t), newFakeEvents(t), newClock()
			// 4xx, 500, 4xx, 503, 4xx, 429, 4xx, 4xx: five refusals over eight attempts.
			f.status = func(n int) int {
				switch n {
				case 1:
					return http.StatusInternalServerError
				case 3:
					return http.StatusServiceUnavailable
				case 5:
					return http.StatusTooManyRequests
				}
				return code
			}
			b := newTestBus(t, f, db, c, nil)
			ctx := context.Background()
			id, err := b.Publish(ctx, Event{Name: "X", Keep: KeepDays(30)})
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 12; i++ {
				c.advance(10 * time.Minute)
				if _, err := b.SweepOutbox(ctx); err != nil {
					t.Fatal(err)
				}
			}
			r, _ := readRow(t, db, id)
			if r.Status != "FAILED" || r.Attempts != 8 || r.Refusals != 5 || r.Next != nil ||
				r.LastError == nil || !strings.HasPrefix(*r.LastError, fmt.Sprint(code)) {
				t.Errorf("row %+v %q", r, deref(r.LastError))
			}
			if f.putCount() != 8 {
				t.Errorf("%d PUTs, want 8: a refused-out row was retried", f.putCount())
			}
		})
	}
}

// failed inserts a FAILED row as an older build left it: given up at
// failedAt, its last answer lastError.
func failed(t *testing.T, db *pgxpool.Pool, id, lastError string, failedAt time.Time) {
	t.Helper()
	if _, err := db.Exec(context.Background(), `insert into outbox_event
	(id, name, occurred_at, payload, status, attempts, refusals, next_attempt_at, last_error, created_at, updated_at,
	 environment, publisher)
	values ($1, 'DeploymentActive', $2, '{}', 'FAILED', 5, 5, null, $3, $2, $4, 'dev', 'qits-test-service')`,
		id, failedAt.Add(-time.Minute), lastError, failedAt); err != nil {
		t.Fatal(err)
	}
}

func updatedAt(t *testing.T, db *pgxpool.Pool, id string) time.Time {
	t.Helper()
	var at time.Time
	if err := db.QueryRow(context.Background(), `select updated_at from outbox_event where id = $1`, id).Scan(&at); err != nil {
		t.Fatal(err)
	}
	return at
}

func uuid(n int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", n) }

// Criterion 3: a FAILED row an older build gave up on for a 5xx or a 429
// within the window is requeued and delivered once qits-events accepts it.
func TestRecentTransientFailureIsRequeuedAndDelivered(t *testing.T) {
	db, f, c := testDB(t), newFakeEvents(t), newClock()
	logs := &logRecords{}
	b := newTestBus(t, f, db, c, func(o *Options) { o.Logger = slog.New(logs) })
	ctx := context.Background()
	failed(t, db, uuid(1), "500 boom", c.now().Add(-30*time.Minute))
	failed(t, db, uuid(2), "429 slow down", c.now().Add(-10*time.Minute))
	failed(t, db, uuid(3), "503", c.now().Add(-time.Minute)) // an empty body leaves the bare status

	// qits-events is still failing: requeued, budget whole, not given up again.
	f.status = func(int) int { return http.StatusInternalServerError }
	if n, err := b.SweepOutbox(ctx); err != nil || n != 3 {
		t.Fatalf("sweep: %d %v", n, err)
	}
	for i := 1; i <= 3; i++ {
		r, ok := readRow(t, db, uuid(i))
		if !ok || r.Status != "PENDING" || r.Refusals != 0 || r.Attempts != 6 || r.Next == nil ||
			!r.Next.Equal(c.now().Add(outboxCap)) {
			t.Errorf("row %d: %+v %v", i, r, ok)
		}
	}
	if logs.count(slog.LevelInfo, "requeued outbox events") != 1 {
		t.Errorf("the requeue was not logged:\n%s", logs.text())
	}

	// qits-events takes them.
	f.mu.Lock()
	f.status = nil
	f.mu.Unlock()
	c.advance(outboxCap)
	if n, err := b.SweepOutbox(ctx); err != nil || n != 3 {
		t.Fatalf("sweep: %d %v", n, err)
	}
	for i := 1; i <= 3; i++ {
		if _, ok := readRow(t, db, uuid(i)); ok {
			t.Errorf("row %d was not delivered", i)
		}
	}
	if logs.count(slog.LevelInfo, "requeued outbox events") != 1 {
		t.Error("a second requeue was logged with nothing to requeue")
	}
}

// Criterion 4: a 400 rejection stays FAILED and is never requeued, at any
// age; nor is a spent 4xx budget.
func TestRejectionsAndSpentRefusalsAreNeverRequeued(t *testing.T) {
	db, f, c := testDB(t), newFakeEvents(t), newClock()
	b := newTestBus(t, f, db, c, nil)
	ctx := context.Background()
	failed(t, db, uuid(1), "400 the id holds other content", c.now().Add(-time.Minute))
	failed(t, db, uuid(2), "400 ", c.now().Add(-time.Minute))
	failed(t, db, uuid(3), "404 not found", c.now().Add(-time.Minute))
	failed(t, db, uuid(4), "400 old", c.now().Add(-48*time.Hour))
	f.status = func(int) int { return http.StatusBadRequest }
	inline, err := b.Publish(ctx, Event{Name: "X", Keep: KeepDays(30)})
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{uuid(1), uuid(2), uuid(3), uuid(4), inline}
	before := map[string]time.Time{}
	for _, id := range ids {
		before[id] = updatedAt(t, db, id)
	}
	for i := 0; i < 5; i++ {
		c.advance(5 * time.Minute)
		if n, err := b.SweepOutbox(ctx); err != nil || n != 0 {
			t.Fatalf("sweep %d tried %d (%v)", i, n, err)
		}
	}
	for _, id := range ids {
		r, ok := readRow(t, db, id)
		if !ok || r.Status != "FAILED" || r.Next != nil {
			t.Errorf("%s: %+v %v", id, r, ok)
		}
		if at := updatedAt(t, db, id); !at.Equal(before[id]) {
			t.Errorf("%s was touched: updated_at %s, was %s", id, at, before[id])
		}
	}
	if f.putCount() != 1 {
		t.Errorf("%d PUTs, want only the inline one", f.putCount())
	}
}

// The revival is bounded: a row failed longer ago than ReviveWindow stays
// FAILED, untouched, and is counted at INFO.
func TestReviveWindow(t *testing.T) {
	t.Run("default one hour", func(t *testing.T) {
		db, f, c := testDB(t), newFakeEvents(t), newClock()
		logs := &logRecords{}
		b := newTestBus(t, f, db, c, func(o *Options) { o.Logger = slog.New(logs) })
		failed(t, db, uuid(59), "500 boom", c.now().Add(-59*time.Minute))
		failed(t, db, uuid(61), "500 boom", c.now().Add(-61*time.Minute))
		failed(t, db, uuid(120), "429 busy", c.now().Add(-2*time.Hour))
		stale := updatedAt(t, db, uuid(61))
		if n, err := b.SweepOutbox(context.Background()); err != nil || n != 1 {
			t.Fatalf("sweep: %d %v", n, err)
		}
		if _, ok := readRow(t, db, uuid(59)); ok {
			t.Error("the 59-minute-old row was not requeued and delivered")
		}
		for _, id := range []string{uuid(61), uuid(120)} {
			if r, ok := readRow(t, db, id); !ok || r.Status != "FAILED" || r.Refusals != 5 || r.Next != nil {
				t.Errorf("%s: %+v %v", id, r, ok)
			}
		}
		if at := updatedAt(t, db, uuid(61)); !at.Equal(stale) {
			t.Errorf("the stale row was touched: %s, was %s", at, stale)
		}
		if f.putCount() != 1 {
			t.Errorf("%d PUTs, want the recent row only", f.putCount())
		}
		if logs.count(slog.LevelInfo, "not replayed") != 1 || !strings.Contains(logs.text(), "stale=2") {
			t.Errorf("the stale rows were not counted at INFO:\n%s", logs.text())
		}
		if logs.count(slog.LevelWarn, "not replayed") != 0 {
			t.Errorf("stale rows must not log at WARN:\n%s", logs.text())
		}
	})

	t.Run("configured", func(t *testing.T) {
		db, f, c := testDB(t), newFakeEvents(t), newClock()
		b := newTestBus(t, f, db, c, func(o *Options) { o.ReviveWindow = 3 * time.Hour })
		failed(t, db, uuid(1), "502 bad gateway", c.now().Add(-2*time.Hour))
		failed(t, db, uuid(2), "502 bad gateway", c.now().Add(-4*time.Hour))
		if n, err := b.SweepOutbox(context.Background()); err != nil || n != 1 {
			t.Fatalf("sweep: %d %v", n, err)
		}
		if _, ok := readRow(t, db, uuid(1)); ok {
			t.Error("the 2-hour-old row was not requeued within a 3-hour window")
		}
		if r, _ := readRow(t, db, uuid(2)); r.Status != "FAILED" {
			t.Errorf("the 4-hour-old row was requeued: %+v", r)
		}
	})

	t.Run("default", func(t *testing.T) {
		b := newTestBus(t, newFakeEvents(t), failingDB{}, nil, nil)
		if b.opts.ReviveWindow != time.Hour {
			t.Errorf("ReviveWindow defaults to %s", b.opts.ReviveWindow)
		}
	})
}

// The stale INFO line is said when the count changes, and at most hourly otherwise.
func TestStaleReportIsThrottled(t *testing.T) {
	db, f, c := testDB(t), newFakeEvents(t), newClock()
	logs := &logRecords{}
	b := newTestBus(t, f, db, c, func(o *Options) { o.Logger = slog.New(logs) })
	ctx := context.Background()
	reports := func(want int, when string) {
		t.Helper()
		if _, err := b.SweepOutbox(ctx); err != nil {
			t.Fatal(err)
		}
		if n := logs.count(slog.LevelInfo, "not replayed"); n != want {
			t.Fatalf("%s: %d stale INFO lines, want %d", when, n, want)
		}
		if n := logs.count(slog.LevelWarn, "not replayed"); n != 0 {
			t.Fatalf("%s: %d stale WARNs, want 0", when, n)
		}
	}

	reports(0, "a clean table")
	failed(t, db, uuid(1), "500 boom", c.now().Add(-2*time.Hour))
	reports(1, "the first sweep that sees one")
	c.advance(10 * time.Second)
	reports(1, "the next sweep, same count")
	c.advance(59 * time.Minute)
	reports(1, "within the hour")
	c.advance(time.Minute)
	reports(2, "an hour after the last report")
	c.advance(10 * time.Second)
	reports(2, "right after")
	failed(t, db, uuid(2), "429 busy", c.now().Add(-3*time.Hour))
	reports(3, "the count rose")
	if _, err := db.Exec(ctx, `delete from outbox_event`); err != nil {
		t.Fatal(err)
	}
	reports(3, "the count fell to zero")
	failed(t, db, uuid(3), "500 boom", c.now().Add(-2*time.Hour))
	reports(4, "a row turned stale after the table was clean")
}
