package eventstream

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

type shadowKey struct{}

// The prefix is asked per call, with the caller's ctx.
func shadowFromCtx(ctx context.Context) string {
	if on, _ := ctx.Value(shadowKey{}).(bool); on {
		return "shadow."
	}
	return ""
}

func sentName(t *testing.T, f *fakeEvents) string {
	t.Helper()
	var env struct{ Name string }
	if err := json.Unmarshal(f.lastPut().body, &env); err != nil {
		t.Fatal(err)
	}
	return env.Name
}

func TestNamePrefixIsDecidedPerPublish(t *testing.T) {
	f := newFakeEvents(t)
	b := newTestBus(t, f, failingDB{}, nil, func(o *Options) { o.NamePrefix = shadowFromCtx })
	shadow := context.WithValue(context.Background(), shadowKey{}, true)
	if _, err := b.Publish(shadow, Event{Name: "ReleaseRequestChanged", Keep: KeepDays(30)}); err != nil {
		t.Fatal(err)
	}
	if got := sentName(t, f); got != "shadow.ReleaseRequestChanged" {
		t.Errorf("sent %q", got)
	}
	if _, err := b.Publish(context.Background(), Event{Name: "ReleaseRequestChanged", Keep: KeepDays(30)}); err != nil {
		t.Fatal(err)
	}
	if got := sentName(t, f); got != "ReleaseRequestChanged" {
		t.Errorf("without the prefix, sent %q", got)
	}
}

func TestNamePrefixFromTheEnvironment(t *testing.T) {
	t.Setenv("QITS_EVENTSTREAM_NAME_PREFIX", " shadow. ")
	f := newFakeEvents(t)
	b := newTestBus(t, f, failingDB{}, nil, nil)
	if _, err := b.Publish(context.Background(), Event{Name: "X", Keep: KeepDays(30)}); err != nil {
		t.Fatal(err)
	}
	if got := sentName(t, f); got != "shadow.X" {
		t.Errorf("sent %q", got)
	}

	// An option set in code wins over the environment.
	b = newTestBus(t, f, failingDB{}, nil, func(o *Options) { o.NamePrefix = shadowFromCtx })
	if _, err := b.Publish(context.Background(), Event{Name: "X", Keep: KeepDays(30)}); err != nil {
		t.Fatal(err)
	}
	if got := sentName(t, f); got != "X" {
		t.Errorf("the environment won over the option: sent %q", got)
	}
}

func TestBadNamePrefixIsRefused(t *testing.T) {
	for _, bad := range []string{"1shadow.", "shadow,", "shadow ", "sha*dow", ".shadow", "shadow/"} {
		t.Setenv("QITS_EVENTSTREAM_NAME_PREFIX", bad)
		_, err := New(Options{EventsURL: "https://events.example", Tokens: staticTokens{}, DB: failingDB{}, Logger: quietLogger()})
		if strings.TrimSpace(bad) == "shadow" {
			continue // trimmed to a good prefix
		}
		if err == nil || !strings.Contains(err.Error(), "QITS_EVENTSTREAM_NAME_PREFIX") {
			t.Errorf("prefix %q from the environment: %v", bad, err)
		}
	}
	t.Setenv("QITS_EVENTSTREAM_NAME_PREFIX", "")

	f := newFakeEvents(t)
	b := newTestBus(t, f, failingDB{}, nil, func(o *Options) {
		o.NamePrefix = func(context.Context) string { return "shadow," }
	})
	if _, err := b.Publish(context.Background(), Event{Name: "X", Keep: KeepDays(30)}); err == nil || !strings.Contains(err.Error(), "name prefix") {
		t.Errorf("a bad prefix: %v", err)
	}
	if f.putCount() != 0 {
		t.Error("an event with a bad prefix was sent")
	}
	for _, good := range []string{"shadow.", "shadow-", "shadow_", "S2."} {
		if err := checkPrefix(good); err != nil {
			t.Errorf("%q: %v", good, err)
		}
	}
}

// The outbox stores the prefixed name, the sweeper delivers it, and only a
// listener of the prefixed name gets the event.
func TestPrefixedEventIsStoredAndDeliveredUnderThePrefixedNameOnly(t *testing.T) {
	db := testDB(t)
	f := newFakeEvents(t)
	f.status = func(n int) int {
		if n == 0 {
			return http.StatusInternalServerError
		}
		return http.StatusCreated
	}
	c := newClock()
	shadowRec, plainRec := &recorder{failOn: map[string]int{}}, &recorder{failOn: map[string]int{}}
	b := newTestBus(t, f, db, c, func(o *Options) {
		o.NamePrefix = func(context.Context) string { return "shadow." }
		o.Listeners = []Listener{
			{ConsumerID: "test.shadow", Names: []string{"shadow.ReleaseRequestChanged"}, Handle: shadowRec.handle, ReplayFromEpoch: true},
			{ConsumerID: "test.plain", Names: []string{"ReleaseRequestChanged"}, Handle: plainRec.handle, ReplayFromEpoch: true},
		}
	})
	ctx := context.Background()
	id, err := b.Publish(ctx, Event{Name: "ReleaseRequestChanged", Keep: KeepDays(30)})
	if err != nil {
		t.Fatal(err)
	}
	var stored string
	if err := db.QueryRow(ctx, `select name from outbox_event where id = $1`, id).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != "shadow.ReleaseRequestChanged" {
		t.Errorf("the outbox holds %q", stored)
	}
	c.advance(outboxCap)
	if n, err := b.SweepOutbox(ctx); err != nil || n != 1 {
		t.Fatalf("sweep: %d %v", n, err)
	}
	if got := sentName(t, f); got != "shadow.ReleaseRequestChanged" {
		t.Errorf("the sweeper sent %q", got)
	}
	b.CatchUp(ctx)
	if got := shadowRec.ids(); len(got) != 1 || got[0] != id {
		t.Errorf("the listener of the prefixed name handled %v, want [%s]", got, id)
	}
	if got := plainRec.ids(); len(got) != 0 {
		t.Errorf("the listener of the plain name handled %v", got)
	}
}
