package eventstream

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

// A token source that fails is no answer from qits-events: the event goes to
// the outbox, nothing is sent, and the refusal budget is never spent.
func TestTokenFailureNeverSpendsTheBudget(t *testing.T) {
	db := testDB(t)
	f := newFakeEvents(t)
	c := newClock()
	long := strings.Repeat("é", 1000) // 2000 bytes
	src := &tokens{err: errors.New("idp down: " + long)}
	b := newTestBus(t, f, db, c, func(o *Options) { o.Tokens = src })
	ctx := context.Background()

	id, err := b.Publish(ctx, Event{Name: "X", Keep: KeepDays(30)})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 7; i++ {
		c.advance(10 * time.Minute)
		if _, err := b.SweepOutbox(ctx); err != nil {
			t.Fatal(err)
		}
	}
	r, ok := readRow(t, db, id)
	if !ok {
		t.Fatal("the event is not in the outbox")
	}
	if r.Status != "PENDING" || r.Attempts != 8 || r.Refusals != 0 {
		t.Errorf("row %+v", r)
	}
	if r.LastError == nil || !strings.HasPrefix(*r.LastError, "not sent: idp down") {
		t.Fatalf("last error %v", r.LastError)
	}
	if len(*r.LastError) > 1024 || !utf8.ValidString(*r.LastError) {
		t.Errorf("last error is %d bytes or cut inside a character", len(*r.LastError))
	}
	if f.putCount() != 0 {
		t.Error("an event was sent without a bearer")
	}

	// Once the token source works, the next sweep delivers it.
	src.err, src.token = nil, "test-token"
	c.advance(10 * time.Minute)
	if n, err := b.SweepOutbox(ctx); err != nil || n != 1 {
		t.Fatalf("sweep: %d %v", n, err)
	}
	if _, ok := readRow(t, db, id); ok {
		t.Error("the delivered event is still in the outbox")
	}
}

func TestEmptyTokenIsNotSent(t *testing.T) {
	db := testDB(t)
	f := newFakeEvents(t)
	b := newTestBus(t, f, db, newClock(), func(o *Options) {
		o.Tokens = &tokens{}
		o.Listeners = []Listener{{ConsumerID: "x", Names: []string{"A"}, Handle: (&recorder{}).handle}}
	})
	id, err := b.Publish(context.Background(), Event{Name: "X", Keep: KeepDays(30)})
	if err != nil {
		t.Fatal(err)
	}
	r, _ := readRow(t, db, id)
	if r.Status != "PENDING" || r.Refusals != 0 || r.LastError == nil || !strings.Contains(*r.LastError, "empty token") {
		t.Errorf("row %+v %v", r, r.LastError)
	}
	res := b.CatchUpOne(context.Background(), "x")
	if res.Status != Unavailable || !errors.Is(res.Err, errUnavailable) || !strings.Contains(res.Err.Error(), "no bearer") {
		t.Errorf("catch-up without a bearer: %+v", res)
	}
	if f.putCount() != 0 || len(f.reads) != 0 {
		t.Error("a call went out without a bearer")
	}
}

// A 401 drops the token; a 403 does not. Either is reported once a minute,
// without the token.
func TestRefusedBearer(t *testing.T) {
	db := testDB(t)
	status := atomic.Int32{}
	status.Store(http.StatusUnauthorized)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(int(status.Load()))
	}))
	defer srv.Close()
	src := &tokens{token: "s3cret-token"}
	logs := &logRecords{}
	b, err := New(Options{EventsURL: srv.URL, Tokens: src, DB: db, Logger: slog.New(logs), now: newClock().now,
		Listeners: []Listener{{ConsumerID: "x", Names: []string{"A"}, Handle: (&recorder{}).handle}}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	const warn = "refused the service's bearer"

	id, err := b.Publish(ctx, Event{Name: "X", Keep: KeepDays(30)})
	if err != nil {
		t.Fatal(err)
	}
	if r, _ := readRow(t, db, id); r.Refusals != 1 || r.LastError == nil || !strings.HasPrefix(*r.LastError, "401") {
		t.Errorf("a 401 is a refusal: %+v", r)
	}
	if src.invalidated.Load() != 1 || logs.count(slog.LevelWarn, warn) != 1 {
		t.Fatalf("after a refused publish: %d invalidations, %d warnings", src.invalidated.Load(), logs.count(slog.LevelWarn, warn))
	}
	if r := b.CatchUpOne(ctx, "x"); r.Status != Unavailable || !strings.Contains(r.Err.Error(), "answered 401") {
		t.Errorf("a refused read: %+v", r)
	}
	if src.invalidated.Load() != 2 || logs.count(slog.LevelWarn, warn) != 1 {
		t.Errorf("after a refused read: %d invalidations, %d warnings (one a minute)", src.invalidated.Load(), logs.count(slog.LevelWarn, warn))
	}

	status.Store(http.StatusForbidden)
	b.client.mu.Lock()
	b.client.lastRefusal = time.Now().Add(-2 * time.Minute)
	b.client.mu.Unlock()
	b.CatchUpOne(ctx, "x")
	if src.invalidated.Load() != 2 || logs.count(slog.LevelWarn, warn) != 2 {
		t.Errorf("after a 403: %d invalidations, %d warnings", src.invalidated.Load(), logs.count(slog.LevelWarn, warn))
	}
	if strings.Contains(logs.text(), "s3cret") {
		t.Error("a log line holds the token")
	}
}

// An edge switchover (503 with Retry-After) is ridden out inline; a 503
// without Retry-After is a final answer.
func TestPublishRidesOutASwitchover(t *testing.T) {
	f := newFakeEvents(t)
	f.status = func(n int) int {
		if n == 0 {
			return http.StatusServiceUnavailable
		}
		return http.StatusCreated
	}
	retryAfter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "1")
		f.serve(w, r)
	}))
	defer retryAfter.Close()
	b := newTestBus(t, f, failingDB{}, nil, func(o *Options) { o.EventsURL = retryAfter.URL })
	if _, err := b.Publish(context.Background(), Event{Name: "X", Keep: KeepDays(30)}); err != nil {
		t.Fatalf("a switchover lost the event: %v", err)
	}
	if f.putCount() != 2 {
		t.Errorf("%d PUTs, want 2", f.putCount())
	}

	f2 := newFakeEvents(t)
	f2.status = func(int) int { return http.StatusServiceUnavailable }
	b2 := newTestBus(t, f2, failingDB{}, nil, nil)
	if _, err := b2.Publish(context.Background(), Event{Name: "X", Keep: KeepDays(30)}); !errors.Is(err, errNotStored) {
		t.Fatalf("got %v; the outbox in this test cannot store", err)
	}
	if f2.putCount() != 1 {
		t.Errorf("a 503 without Retry-After was tried %d times", f2.putCount())
	}
}

// cancelAfter is a transport that cancels a context once the answer is in.
type cancelAfter struct {
	cancel context.CancelFunc
}

func (c cancelAfter) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := http.DefaultTransport.RoundTrip(r)
	c.cancel()
	return res, err
}

// The pause between two switchover attempts ends when the context does.
func TestPutStopsWaitingWhenCancelled(t *testing.T) {
	var puts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		puts.Add(1)
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c := newClient(&Options{EventsURL: srv.URL, Tokens: staticTokens{}, Logger: quietLogger(),
		Client: &http.Client{Transport: cancelAfter{cancel}}})
	start := time.Now()
	d := c.put(ctx, "00000000-0000-4000-8000-000000000001", []byte("{}"))
	if d.outcome != unavailable || !strings.HasPrefix(d.detail, "503") {
		t.Errorf("delivery %+v", d)
	}
	if puts.Load() != 1 {
		t.Errorf("%d PUTs after the context ended", puts.Load())
	}
	if took := time.Since(start); took > 200*time.Millisecond {
		t.Errorf("put waited %s after the context ended; the pause is 250 ms", took)
	}
}

func TestFirstLine(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"", ""},
		{"\n  \n\t", ""},
		{"\n\n  first  \nsecond", "first"},
		{strings.Repeat("x", 300), strings.Repeat("x", 200)},
	} {
		if got := firstLine(strings.NewReader(c.in)); got != c.want {
			t.Errorf("firstLine(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestTruncateKeepsWholeCharacters(t *testing.T) {
	for _, c := range []struct {
		in   string
		n    int
		want string
	}{
		{"abc", 5, "abc"},
		{"abc", 2, "ab"},
		{"aé", 2, "a"}, // é is two bytes: cutting at 2 would split it
		{"éé", 3, "é"},
		{"é", 1, ""},
	} {
		if got := truncate(c.in, c.n); got != c.want {
			t.Errorf("truncate(%q, %d) = %q, want %q", c.in, c.n, got, c.want)
		}
	}
}

// The pact helpers report every failure: they are how a consumer's pact test
// learns that the call did not do what the pact says.
func TestPactHelpersReportFailures(t *testing.T) {
	ctx := t.Context()
	id := "00000000-0000-4000-8000-000000000001"
	var body string
	var status int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	defer srv.Close()

	status, body = http.StatusInternalServerError, "boom\nmore"
	if err := PactPublish(ctx, srv.Client(), srv.URL, id); err == nil || errors.Is(err, ErrRejected) ||
		!strings.Contains(err.Error(), "not delivered: 500 boom") {
		t.Errorf("publish answered 500: %v", err)
	}
	if _, _, err := PactAfter(ctx, srv.Client(), srv.URL, []string{"A"}); !errors.Is(err, errUnavailable) ||
		!strings.Contains(err.Error(), "answered 500 boom") {
		t.Errorf("after answered 500: %v", err)
	}

	status, body = http.StatusOK, `{"events":[{"id":"","name":"A","occurredAt":"2026-01-01T00:00:00Z"}]}`
	if _, _, err := PactAfter(ctx, srv.Client(), srv.URL, []string{"A"}); err == nil || !strings.Contains(err.Error(), "without id") {
		t.Errorf("a frame without an id: %v", err)
	}

	status, body = http.StatusOK, "<html>not json</html>"
	if _, err := PactNewest(ctx, srv.Client(), srv.URL, []string{"A"}); !errors.Is(err, errUnavailable) ||
		!strings.Contains(err.Error(), "not a page of events") {
		t.Errorf("a page that is not JSON: %v", err)
	}

	status, body = http.StatusOK, `{"events":[{"id":"`+id+`","name":"A","occurredAt":"2026-01-01T00:00:00Z"}]}`
	if found, err := PactNewest(ctx, srv.Client(), srv.URL, []string{" ", "A"}); err != nil || !found {
		t.Errorf("newest on a log with an A: %v %v", found, err)
	}

	if err := PactPublish(ctx, srv.Client(), "http://[::1", id); err == nil || !strings.Contains(err.Error(), "not delivered") {
		t.Errorf("publish to an address that is not a URL: %v", err)
	}
	if _, err := PactNewest(ctx, srv.Client(), "http://[::1", []string{"A"}); !errors.Is(err, errUnavailable) {
		t.Errorf("read from an address that is not a URL: %v", err)
	}
	srv.Close()
	if _, err := PactNewest(ctx, http.DefaultClient, srv.URL, []string{"A"}); !errors.Is(err, errUnavailable) {
		t.Errorf("read from an address where nothing answers: %v", err)
	}
}
