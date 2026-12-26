package eventstream

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestKeepWireForm(t *testing.T) {
	var none Keep
	for k, want := range map[Keep]string{none: "", KeepForever: "forever", KeepDays(10): "10d", KeepDays(0): "0d"} {
		if got := k.String(); got != want {
			t.Errorf("got %q, want %q", got, want)
		}
		if k.Declared() != (want != "") {
			t.Errorf("%q: Declared = %v", want, k.Declared())
		}
	}
	if KeepDays(10) != KeepDays(10) || KeepDays(0) == none || MinKeepDays != 8 {
		t.Error("comparison or floor")
	}
}

func TestPublishSendsKeepBetweenEnvironmentAndName(t *testing.T) {
	f := newFakeEvents(t)
	b := newTestBus(t, f, failingDB{}, nil, nil)
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		keep Keep
		wire string
	}{
		{KeepForever, `"forever"`},
		{KeepDays(10), `"10d"`},
		{KeepDays(MinKeepDays), `"8d"`},
		{Keep{}, `null`},
	} {
		if _, err := b.Publish(context.Background(), Event{Name: "X", OccurredAt: at, Keep: c.keep}); err != nil {
			t.Fatal(err)
		}
		want := `{"description":null,"environment":"dev","keep":` + c.wire + `,"name":"X",` +
			`"occurredAt":"2026-01-01T00:00:00Z","onBehalfOf":null,"originTraceId":null,"parentId":null,` +
			`"payload":"{}","publisher":"qits-test-service"}`
		if got := string(f.lastPut().body); got != want {
			t.Errorf("body\n got %s\nwant %s", got, want)
		}
	}
}

func TestPublishRefusesAKeepBelowTheFloor(t *testing.T) {
	for _, disabled := range []bool{false, true} {
		f := newFakeEvents(t)
		// failingDB: a store attempt would be errNotStored, not the keep error.
		b := newTestBus(t, f, failingDB{}, nil, func(o *Options) { o.Disabled = disabled })
		for _, days := range []int{7, 0, -1} {
			_, err := b.Publish(context.Background(), Event{Name: "X", Keep: KeepDays(days)})
			if err == nil || !strings.Contains(err.Error(), "below the minimum of 8d") {
				t.Errorf("disabled %v, %d days: got %v", disabled, days, err)
			}
		}
		if f.putCount() != 0 {
			t.Errorf("disabled %v: a refused event was sent", disabled)
		}
	}
}

func TestMissingKeepIsWarnedOncePerName(t *testing.T) {
	f := newFakeEvents(t)
	logs := &logRecords{}
	shadow := false
	b := newTestBus(t, f, failingDB{}, nil, func(o *Options) {
		o.Logger = slog.New(logs)
		o.NamePrefix = func(context.Context) string {
			if shadow {
				return "shadow."
			}
			return ""
		}
	})
	publish := func(e Event) {
		if _, err := b.Publish(context.Background(), e); err != nil {
			t.Error(err)
		}
	}
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() { publish(Event{Name: "A"}) })
	}
	wg.Wait()
	publish(Event{Name: "B", Keep: KeepForever})
	if n := logs.count(slog.LevelWarn, "without Keep"); n != 1 {
		t.Fatalf("20 publishes of A and a declared B: %d warnings", n)
	}
	publish(Event{Name: "B"})
	shadow = true // the same name under a prefix is not a new one
	publish(Event{Name: "A"})
	if n := logs.count(slog.LevelWarn, "without Keep"); n != 2 {
		t.Errorf("after A and B without Keep: %d warnings, want 2", n)
	}
}

func TestKeepSurvivesTheOutbox(t *testing.T) {
	for _, keep := range []Keep{KeepForever, KeepDays(10), {}} {
		db := testDB(t)
		f := newFakeEvents(t)
		f.status = func(n int) int {
			if n == 0 {
				return http.StatusInternalServerError
			}
			return http.StatusCreated
		}
		c := newClock()
		b := newTestBus(t, f, db, c, nil)
		if _, err := b.Publish(context.Background(), Event{Name: "X", Keep: keep}); err != nil {
			t.Fatal(err)
		}
		inline := f.lastPut().body
		c.advance(time.Second)
		if n, err := b.SweepOutbox(context.Background()); err != nil || n != 1 {
			t.Fatalf("sweep: %d %v", n, err)
		}
		if f.putCount() != 2 || !bytes.Equal(f.lastPut().body, inline) {
			t.Errorf("%q: the retry sent other bytes:\n%s\n%s", keep, inline, f.lastPut().body)
		}
	}
}

// A row an older build left in the outbox is there when V0002 is applied, and
// is delivered with a null keep.
func TestARowFromBeforeTheKeepColumnIsDelivered(t *testing.T) {
	db := emptyDB(t)
	migrate(t, db, 0, 1)
	id := "00000000-0000-4000-8000-000000000001"
	if _, err := db.Exec(context.Background(), `insert into outbox_event
		(id, name, occurred_at, payload, publisher, status, attempts, refusals, next_attempt_at, created_at, updated_at)
		values ($1, 'X', '2026-01-01T00:00:00Z', '{}', 'old', 'PENDING', 1, 0, $2, $2, $2)`,
		id, newClock().now()); err != nil {
		t.Fatal(err)
	}
	migrate(t, db, 1, 2)
	f := newFakeEvents(t)
	b := newTestBus(t, f, db, newClock(), nil)
	if n, err := b.SweepOutbox(context.Background()); err != nil || n != 1 {
		t.Fatalf("sweep: %d %v", n, err)
	}
	want := `{"description":null,"environment":null,"keep":null,"name":"X","occurredAt":"2026-01-01T00:00:00Z",` +
		`"onBehalfOf":null,"originTraceId":null,"parentId":null,"payload":"{}","publisher":"old"}`
	if got := string(f.lastPut().body); got != want {
		t.Errorf("body\n got %s\nwant %s", got, want)
	}
	if _, ok := readRow(t, db, id); ok {
		t.Error("the delivered row is still in the outbox")
	}
}
