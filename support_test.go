package eventstream

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// fakeEvents is a stand-in qits-events: the PUT and the list read, over an
// in-memory log.
type fakeEvents struct {
	t   *testing.T
	srv *httptest.Server

	mu     sync.Mutex
	log    []Frame
	puts   []recordedPut
	reads  []string
	status func(n int) int // the answer to the n-th PUT (from 0); 201 when nil
	hang   chan struct{}   // when set, a PUT waits for it or for the client to give up
	down   bool            // answer every read 503
}

type recordedPut struct {
	path, auth, contentType string
	body                    []byte
}

func newFakeEvents(t *testing.T) *fakeEvents {
	f := &fakeEvents{t: t}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeEvents) serve(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, eventsPath+"/"):
		f.put(w, r)
	case r.Method == http.MethodGet && r.URL.Path == eventsPath:
		f.list(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (f *fakeEvents) put(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	n := len(f.puts)
	f.puts = append(f.puts, recordedPut{r.URL.Path, r.Header.Get("Authorization"), r.Header.Get("Content-Type"), body})
	hang, status := f.hang, f.status
	f.mu.Unlock()
	if hang != nil {
		select {
		case <-hang:
		case <-r.Context().Done():
			return
		}
	}
	code := http.StatusCreated
	if status != nil {
		code = status(n)
	}
	if code == http.StatusCreated {
		var env struct {
			Name, Payload, ParentID string
			OccurredAt              time.Time
		}
		if err := json.Unmarshal(body, &env); err != nil {
			f.t.Errorf("PUT body is not an envelope: %v", err)
		}
		f.add(Frame{ID: strings.TrimPrefix(r.URL.Path, eventsPath+"/"), Name: env.Name,
			OccurredAt: env.OccurredAt, Payload: env.Payload, ParentID: env.ParentID})
	}
	w.WriteHeader(code)
}

func (f *fakeEvents) add(frames ...Frame) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.log = append(f.log, frames...)
	sort.Slice(f.log, func(i, j int) bool {
		a, b := f.log[i], f.log[j]
		if !a.OccurredAt.Equal(b.OccurredAt) {
			return a.OccurredAt.Before(b.OccurredAt)
		}
		return a.ID < b.ID
	})
}

func (f *fakeEvents) list(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads = append(f.reads, r.URL.RawQuery)
	if r.Header.Get("Authorization") != "Bearer test-token" {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if f.down {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	q := r.URL.Query()
	names := map[string]bool{}
	if n := q.Get("name"); n != "" {
		for _, s := range strings.Split(n, ",") {
			names[s] = true
		}
	}
	var match []Frame
	for _, e := range f.log {
		if len(names) == 0 || names[e.Name] {
			match = append(match, e)
		}
	}
	limit, _ := strconv.Atoi(q.Get("limit"))
	var out page
	if q.Get("order") != "asc" { // the newest first
		for i := len(match) - 1; i >= 0 && len(out.Events) < limit; i-- {
			out.Events = append(out.Events, match[i])
		}
	} else {
		if c := q.Get("cursor"); c != "" {
			at, id, _ := strings.Cut(c, ",")
			ts, err := time.Parse(time.RFC3339Nano, at)
			if err != nil {
				http.Error(w, "bad cursor", http.StatusBadRequest)
				return
			}
			var rest []Frame
			for _, e := range match {
				if e.OccurredAt.After(ts) || e.OccurredAt.Equal(ts) && e.ID > id {
					rest = append(rest, e)
				}
			}
			match = rest
		}
		if len(match) > limit {
			out.Events = match[:limit]
			last := out.Events[limit-1]
			c := instant(last.OccurredAt) + "," + last.ID
			out.NextCursor = &c
		} else {
			out.Events = match
		}
	}
	if out.Events == nil {
		out.Events = []Frame{}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func (f *fakeEvents) putCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.puts)
}

func (f *fakeEvents) lastPut() recordedPut {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.puts[len(f.puts)-1]
}

type staticTokens struct{}

func (staticTokens) Token(context.Context) (string, error) { return "test-token", nil }

// clock is a settable test clock.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock { return &clock{t: time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)} }

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// failingDB fails every call, for tests that must not touch a database.
type failingDB struct{}

var errNoDB = errors.New("no database in this test")

func (failingDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, errNoDB
}
func (failingDB) Query(context.Context, string, ...any) (pgx.Rows, error) { return nil, errNoDB }
func (failingDB) QueryRow(context.Context, string, ...any) pgx.Row        { return errRow{} }
func (failingDB) Begin(context.Context) (pgx.Tx, error)                   { return nil, errNoDB }

type errRow struct{}

func (errRow) Scan(...any) error { return errNoDB }

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// testDB returns a pool on a fresh schema with Migrations applied. The tests
// that need it skip without QITS_TEST_DATABASE_URL (a postgres:// URL).
func testDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	raw := os.Getenv("QITS_TEST_DATABASE_URL")
	if raw == "" {
		t.Skip("QITS_TEST_DATABASE_URL is not set")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, raw)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	schema := "eventstream_test_" + strconv.FormatInt(time.Now().UnixNano(), 36)
	if _, err := admin.Exec(ctx, "create schema "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = admin.Exec(context.Background(), "drop schema "+schema+" cascade") })

	cfg, err := pgxpool.ParseConfig(raw)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	entries, err := fs.ReadDir(Migrations, ".")
	if err != nil {
		t.Fatal(err)
	}
	version := func(name string) int {
		v, _, _ := strings.Cut(strings.TrimPrefix(name, "V"), "__")
		n, _ := strconv.Atoi(v)
		return n
	}
	sort.Slice(entries, func(i, j int) bool { return version(entries[i].Name()) < version(entries[j].Name()) })
	for _, e := range entries {
		sql, _ := fs.ReadFile(Migrations, e.Name())
		if _, err := pool.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("%s: %v", e.Name(), err)
		}
	}
	return pool
}

// newTestBus builds a Bus against f with the test clock and no log output.
func newTestBus(t *testing.T, f *fakeEvents, db DB, c *clock, mod func(*Options)) *Bus {
	t.Helper()
	o := Options{EventsURL: f.srv.URL, Tokens: staticTokens{}, DB: db, Logger: quietLogger(),
		Publisher: "qits-test-service", Environment: "dev"}
	if c != nil {
		o.now = c.now
	}
	if mod != nil {
		mod(&o)
	}
	b, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
