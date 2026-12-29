package eventstream

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	log    []Frame // by occurredAt, then id: order=asc and the newest first
	stored []Frame // in the order add stored them: order=stored
	puts   []recordedPut
	reads  []string
	from   []string // the consumerHeader of each read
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
	for _, fr := range frames {
		known := false
		for _, e := range f.stored {
			known = known || fr.ID != "" && e.ID == fr.ID
		}
		if !known { // an id already in the log stays where it was stored
			f.stored = append(f.stored, fr)
		}
	}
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
	f.from = append(f.from, strings.Join(r.Header.Values(consumerHeader), "|"))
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
	limit, _ := strconv.Atoi(q.Get("limit"))
	if q.Get("order") == storedOrder {
		f.storedPage(w, q.Get("cursor"), names, limit)
		return
	}
	var match []Frame
	for _, e := range f.log {
		if len(names) == 0 || names[e.Name] {
			match = append(match, e)
		}
	}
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

// storedPage answers order=stored as qits-events does: the rows after the one
// the cursor names, in the order they were stored. The cursor is a bare id or
// the "<createdAt>,<id>" pair a page hands back; an id the log does not hold
// is a 400. The caller holds f.mu.
func (f *fakeEvents) storedPage(w http.ResponseWriter, cursor string, names map[string]bool, limit int) {
	start := 0
	if cursor != "" {
		if _, id, pair := strings.Cut(cursor, ","); pair {
			cursor = id
		}
		start = -1
		for i, e := range f.stored {
			if e.ID == cursor {
				start = i + 1
				break
			}
		}
		if start < 0 {
			http.Error(w, "cursor names no event in the log: "+cursor, http.StatusBadRequest)
			return
		}
	}
	out := page{Events: []Frame{}}
	for i, e := range f.stored[start:] {
		if len(names) > 0 && !names[e.Name] {
			continue
		}
		if len(out.Events) == limit {
			last := out.Events[limit-1]
			c := strconv.Itoa(start+i) + "," + last.ID // the server's createdAt half is opaque here
			out.NextCursor = &c
			break
		}
		out.Events = append(out.Events, e)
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

// The postgres tests run on the package's embedded Postgres (pgtest_test.go).
func TestMain(m *testing.M) { os.Exit(Run(m)) }

// testDB returns a pool on a fresh schema with Migrations applied.
func testDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := emptyDB(t)
	migrate(t, pool, 0, math.MaxInt)
	return pool
}

// emptyDB returns a pool on a fresh, empty schema.
func emptyDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	raw := DSN(t)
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
	return pool
}

// migrate applies the Migrations with after < version <= upTo, in order.
func migrate(t *testing.T, pool *pgxpool.Pool, after, upTo int) {
	t.Helper()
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
		if v := version(e.Name()); v <= after || v > upTo {
			continue
		}
		sql, _ := fs.ReadFile(Migrations, e.Name())
		if _, err := pool.Exec(context.Background(), string(sql)); err != nil {
			t.Fatalf("%s: %v", e.Name(), err)
		}
	}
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

// hookDB is the real database with hooks, for the failures a real database
// cannot be made to show on demand. exec runs before each Exec; an error it
// returns replaces the call. afterExec runs after each Exec.
type hookDB struct {
	DB
	exec      func(sql string) error
	afterExec func(sql string)
	begin     func() error
}

func (h *hookDB) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if h.exec != nil {
		if err := h.exec(sql); err != nil {
			return pgconn.CommandTag{}, err
		}
	}
	tag, err := h.DB.Exec(ctx, sql, args...)
	if h.afterExec != nil {
		h.afterExec(sql)
	}
	return tag, err
}

func (h *hookDB) Begin(ctx context.Context) (pgx.Tx, error) {
	if h.begin != nil {
		if err := h.begin(); err != nil {
			return nil, err
		}
	}
	return h.DB.Begin(ctx)
}

// blockWrites makes every insert and update of table fail; the rows already
// there stay readable.
func blockWrites(t *testing.T, db *pgxpool.Pool, table string) {
	t.Helper()
	if _, err := db.Exec(context.Background(),
		"alter table "+table+" add constraint "+table+"_blocked check (false) not valid"); err != nil {
		t.Fatal(err)
	}
}

func unblockWrites(t *testing.T, db *pgxpool.Pool, table string) {
	t.Helper()
	if _, err := db.Exec(context.Background(), "alter table "+table+" drop constraint "+table+"_blocked"); err != nil {
		t.Fatal(err)
	}
}

// logRecords is a slog handler that keeps what the library logs.
type logRecords struct {
	mu   sync.Mutex
	recs []slog.Record
}

func (l *logRecords) Enabled(context.Context, slog.Level) bool { return true }
func (l *logRecords) WithAttrs([]slog.Attr) slog.Handler       { return l }
func (l *logRecords) WithGroup(string) slog.Handler            { return l }
func (l *logRecords) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.recs = append(l.recs, r.Clone())
	return nil
}

// count returns how many lines at level contain part in their message.
func (l *logRecords) count(level slog.Level, part string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, r := range l.recs {
		if r.Level == level && strings.Contains(r.Message, part) {
			n++
		}
	}
	return n
}

// text returns every line, message and attributes, for a search.
func (l *logRecords) text() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var b strings.Builder
	for _, r := range l.recs {
		b.WriteString(r.Message)
		r.Attrs(func(a slog.Attr) bool {
			b.WriteString(" " + a.String())
			return true
		})
		b.WriteString("\n")
	}
	return b.String()
}

// tokens is a token source with a set answer that counts Invalidate calls.
type tokens struct {
	token       string
	err         error
	invalidated atomic.Int32
}

func (s *tokens) Token(context.Context) (string, error) { return s.token, s.err }
func (s *tokens) Invalidate()                           { s.invalidated.Add(1) }

// eventually waits up to 5 s for cond.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting: %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
