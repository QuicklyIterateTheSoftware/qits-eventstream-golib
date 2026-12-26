package eventstream

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type buildSuccessful struct {
	RunID  string `json:"runId"`
	RepoID string `json:"repoId"`
	Note   *string
}

func TestPublishReachesQitsEvents(t *testing.T) {
	f := newFakeEvents(t)
	b := newTestBus(t, f, failingDB{}, nil, nil) // a delivered event never touches the database

	ctx := WithCause(context.Background(), "6c3f2b1a-0000-4000-8000-000000000001")
	at := time.Date(2026, 7, 31, 12, 46, 3, 123456789, time.UTC)
	id, err := b.Publish(ctx, Event{Name: "BuildSuccessful", OccurredAt: at, Keep: KeepDays(30),
		Payload: buildSuccessful{RunID: "r1", RepoID: "<repo>"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parseUUID(id); err != nil || id[14] != '7' {
		t.Fatalf("id %q is not a UUIDv7", id)
	}
	put := f.lastPut()
	if put.path != "/events/api/events/"+id {
		t.Errorf("path %s", put.path)
	}
	if put.auth != "Bearer test-token" || put.contentType != "application/json" {
		t.Errorf("headers: auth %q, content type %q", put.auth, put.contentType)
	}
	want := `{"description":null,"environment":"dev","keep":"30d","name":"BuildSuccessful",` +
		`"occurredAt":"2026-07-31T12:46:03.123456Z","onBehalfOf":null,"originTraceId":null,` +
		`"parentId":"6c3f2b1a-0000-4000-8000-000000000001",` +
		`"payload":"{\"repoId\":\"<repo>\",\"runId\":\"r1\"}","publisher":"qits-test-service"}`
	if string(put.body) != want {
		t.Errorf("body\n got %s\nwant %s", put.body, want)
	}
}

func TestPublishExplicitParentAndChainHooks(t *testing.T) {
	f := newFakeEvents(t)
	b := newTestBus(t, f, failingDB{}, nil, func(o *Options) {
		o.OnBehalfOf = func(context.Context) string { return "user-1" }
		o.OriginTraceID = func(context.Context) string { return "4bf92f3577b34da6a3ce929d0e0e4736" }
	})
	ctx := WithCause(context.Background(), "6c3f2b1a-0000-4000-8000-000000000001")
	if _, err := b.Publish(ctx, Event{ID: "00000000-0000-4000-8000-00000000000A", Name: "X", Keep: KeepDays(30),
		ParentID: "6c3f2b1a-0000-4000-8000-000000000002", Description: "d"}); err != nil {
		t.Fatal(err)
	}
	var env map[string]any
	put := f.lastPut()
	_ = json.Unmarshal(put.body, &env)
	if env["parentId"] != "6c3f2b1a-0000-4000-8000-000000000002" || env["onBehalfOf"] != "user-1" ||
		env["originTraceId"] != "4bf92f3577b34da6a3ce929d0e0e4736" || env["description"] != "d" || env["payload"] != "{}" {
		t.Errorf("envelope %s", put.body)
	}
	if put.path != "/events/api/events/00000000-0000-4000-8000-00000000000a" {
		t.Errorf("the id is not lowercased: %s", put.path)
	}
}

func TestPublishRefusesWhatCannotBeBuilt(t *testing.T) {
	f := newFakeEvents(t)
	b := newTestBus(t, f, failingDB{}, nil, nil)
	ctx := context.Background()
	if _, err := b.Publish(ctx, Event{Keep: KeepForever}); err == nil {
		t.Error("an event without a name was accepted")
	}
	if _, err := b.Publish(ctx, Event{Name: "X", ID: "nope", Keep: KeepForever}); err == nil {
		t.Error("a malformed id was accepted")
	}
	if _, err := b.Publish(ctx, Event{Name: "X", Payload: make(chan int), Keep: KeepForever}); err == nil {
		t.Error("a payload encoding/json cannot write was accepted")
	}
	if f.putCount() != 0 {
		t.Error("an event that could not be built was sent")
	}
}

func TestPublishNotStoredIsAnError(t *testing.T) {
	f := newFakeEvents(t)
	f.status = func(int) int { return http.StatusInternalServerError }
	b := newTestBus(t, f, failingDB{}, nil, nil)
	if _, err := b.Publish(context.Background(), Event{Name: "X", Keep: KeepDays(30)}); !errors.Is(err, errNotStored) {
		t.Fatalf("got %v, want errNotStored", err)
	}
}

func TestDisabledSendsNothing(t *testing.T) {
	f := newFakeEvents(t)
	b := newTestBus(t, f, nil, nil, func(o *Options) { o.Disabled = true; o.Tokens = nil })
	if _, err := b.Publish(context.Background(), Event{Name: "X", Keep: KeepDays(30)}); err != nil {
		t.Fatal(err)
	}
	if f.putCount() != 0 {
		t.Error("a disabled bus sent an event")
	}
}

// The bearer goes to the events address and nowhere else: a redirect is not followed.
func TestBearerNeverFollowsARedirect(t *testing.T) {
	var elsewhere atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere.Add(1) }))
	defer other.Close()
	events := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer events.Close()
	b, err := New(Options{EventsURL: events.URL, Tokens: staticTokens{}, DB: failingDB{}, Logger: quietLogger()})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = b.Publish(context.Background(), Event{Name: "X", Keep: KeepDays(30)})
	if elsewhere.Load() != 0 {
		t.Error("a request followed the redirect to another address")
	}
}

func TestEventsAddress(t *testing.T) {
	for raw, want := range map[string]string{
		"https://events.qits.example.org":      "https://events.qits.example.org",
		"https://events.qits.example.org/":     "https://events.qits.example.org",
		"http://dev-qits-events:8080":          "http://dev-qits-events:8080",
		"https://user:s3cret@events.example":   "",
		"https://events.example/events":        "",
		"ftp://events.example":                 "",
		"https://events.example?token=s3cret!": "",
	} {
		got, err := eventsBase(raw)
		if got != want {
			t.Errorf("%s: got %q, want %q (%v)", raw, got, want, err)
		}
		if err != nil && strings.Contains(err.Error(), "s3cret") {
			t.Errorf("%s: the error repeats the secret: %v", raw, err)
		}
	}
}

func TestAddressFromDomain(t *testing.T) {
	t.Setenv("QITS_EVENTS_URL", "")
	t.Setenv("QITS_DOMAIN", "example.org")
	o := Options{Tokens: staticTokens{}, DB: failingDB{}}
	if err := o.defaults(); err != nil {
		t.Fatal(err)
	}
	if o.EventsURL != "https://events.qits.example.org" {
		t.Errorf("got %s", o.EventsURL)
	}
	t.Setenv("QITS_DOMAIN", "")
	o = Options{Tokens: staticTokens{}, DB: failingDB{}}
	if err := o.defaults(); err == nil {
		t.Error("no address and no domain was accepted")
	}
}

func TestCanonicalJSON(t *testing.T) {
	type inner struct {
		Z int     `json:"z"`
		A *string `json:"a"`
	}
	got, err := canonical(map[string]any{
		"b": inner{Z: 1}, "a": []any{inner{Z: 2}, nil}, "html": "<&>", "n": json.Number("1.50"),
	})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"a":[{"z":2},null],"b":{"z":1},"html":"<&>","n":1.50}`
	if got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if got, _ := canonical(nil); got != "{}" {
		t.Errorf("nil payload: %s", got)
	}
}

func TestInstantMatchesJava(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.FixedZone("x", 3600))
	for _, c := range []struct {
		ns   int
		want string
	}{
		{0, "2025-12-31T23:00:00Z"},
		{120_000_000, "2025-12-31T23:00:00.120Z"},
		{123_456_000, "2025-12-31T23:00:00.123456Z"},
		{123_456_789, "2025-12-31T23:00:00.123456Z"},
		{100_000, "2025-12-31T23:00:00.000100Z"},
	} {
		if got := instant(base.Add(time.Duration(c.ns))); got != c.want {
			t.Errorf("%d: got %s, want %s", c.ns, got, c.want)
		}
	}
}

func TestBackoffMatchesJava(t *testing.T) {
	want := []time.Duration{time.Second, 4 * time.Second, 16 * time.Second, 64 * time.Second, 256 * time.Second, 5 * time.Minute, 5 * time.Minute}
	for i, w := range want {
		if got := backoff(i + 1); got != w {
			t.Errorf("after %d attempts: got %s, want %s", i+1, got, w)
		}
	}
}

func TestFrameDecodeIntoLocalStruct(t *testing.T) {
	f := Frame{Name: "BuildSuccessful", Payload: `{"runId":"r1","unknown":true}`}
	var local struct {
		RunID string `json:"runId"`
	}
	if err := f.Decode(&local); err != nil || local.RunID != "r1" {
		t.Fatalf("%v %+v", err, local)
	}
}

func TestFrameDecodeEmptyAndBrokenPayload(t *testing.T) {
	var v struct{ N int }
	if err := (Frame{Payload: "  "}).Decode(&v); err != nil || v.N != 0 {
		t.Errorf("an empty payload is {}: %v %+v", err, v)
	}
	err := Frame{ID: "id-1", Name: "A", Payload: "{"}.Decode(&v)
	if err == nil || !strings.Contains(err.Error(), "payload of A id-1") {
		t.Errorf("a broken payload: %v", err)
	}
}

func TestParseUUID(t *testing.T) {
	for in, ok := range map[string]bool{
		" 00000000-0000-4000-8000-00000000000A ": true,
		"00000000-0000-4000-8000-00000000000":    false, // too short
		"00000000a0000-4000-8000-000000000000":   false, // no dash at 8
		"00000000-0000-4000-8000-00000000000g":   false, // not hex
	} {
		got, err := parseUUID(in)
		if ok && (err != nil || got != "00000000-0000-4000-8000-00000000000a") {
			t.Errorf("%q: %q %v", in, got, err)
		}
		if !ok && err == nil {
			t.Errorf("%q was accepted", in)
		}
	}
}

// A payload nested deeper than encoding/json writes can not be made
// canonical: Publish refuses it and sends nothing.
func TestPublishRefusesAPayloadNestedTooDeep(t *testing.T) {
	var v any = 1
	for i := 0; i < 10001; i++ {
		v = []any{v}
	}
	f := newFakeEvents(t)
	b := newTestBus(t, f, failingDB{}, nil, nil)
	if _, err := b.Publish(context.Background(), Event{Name: "X", Payload: v, Keep: KeepForever}); err == nil ||
		!strings.Contains(err.Error(), "payload of X") {
		t.Fatalf("got %v", err)
	}
	if f.putCount() != 0 {
		t.Error("the event was sent")
	}
}

func TestMarshalReportsWhatItCanNotWrite(t *testing.T) {
	if _, err := marshal(make(chan int)); err == nil {
		t.Error("a channel was written")
	}
	got, err := marshal(map[string]string{"a": "<&>"})
	if err != nil || string(got) != `{"a":"<&>"}` {
		t.Errorf("got %s %v: want no HTML escaping and no newline", got, err)
	}
}

func TestDeref(t *testing.T) {
	s := "x"
	if deref(nil) != "" || deref(&s) != "x" {
		t.Error("deref")
	}
}
