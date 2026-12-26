package eventstream

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestNewRefusesBadOptions(t *testing.T) {
	handle := func(context.Context, pgx.Tx, Frame) error { return nil }
	good := func() Options {
		return Options{EventsURL: "https://events.example", Tokens: staticTokens{}, DB: failingDB{}, Logger: quietLogger()}
	}
	for _, c := range []struct {
		name string
		mod  func(*Options)
		want string
	}{
		{"listener without id", func(o *Options) {
			o.Listeners = []Listener{{ConsumerID: " ", Names: []string{"A"}, Handle: handle}}
		}, "listener 0 has no ConsumerID"},
		{"two listeners with one id", func(o *Options) {
			l := Listener{ConsumerID: "x", Names: []string{"A"}, Handle: handle}
			o.Listeners = []Listener{l, l}
		}, `two listeners have the ConsumerID "x"`},
		{"listener without names", func(o *Options) {
			o.Listeners = []Listener{{ConsumerID: "x", Handle: handle}}
		}, `listener "x" names no events`},
		{"listener without handler", func(o *Options) {
			o.Listeners = []Listener{{ConsumerID: "x", Names: []string{"A"}}}
		}, `listener "x" has no Handle`},
		{"no token source", func(o *Options) { o.Tokens = nil }, "Options.Tokens is required"},
		{"no database", func(o *Options) { o.DB = nil }, "Options.DB is required"},
		{"address not a URL", func(o *Options) { o.EventsURL = "http://[::1" }, "is not a URL"},
		{"address without host", func(o *Options) { o.EventsURL = "https://" }, "has no host"},
	} {
		t.Run(c.name, func(t *testing.T) {
			o := good()
			c.mod(&o)
			b, err := New(o)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("got %v, want an error with %q", err, c.want)
			}
			if b != nil {
				t.Error("a bus came back with the error")
			}
		})
	}
}

func TestDefaultsFromTheEnvironment(t *testing.T) {
	t.Setenv("QITS_EVENTSTREAM_ENABLED", "")
	t.Setenv("QITS_EVENTSTREAM_PUBLISHER", "")
	t.Setenv("OTEL_SERVICE_NAME", " qits-otel-name ")
	t.Setenv("QITS_ENVIRONMENT", "")
	t.Setenv("QITS_EVENTS_URL", "http://dev-qits-events:8080/")
	b, err := New(Options{Tokens: staticTokens{}, DB: failingDB{}})
	if err != nil {
		t.Fatal(err)
	}
	o := b.opts
	if o.Publisher != "qits-otel-name" || o.Environment != "platform" || o.EventsURL != "http://dev-qits-events:8080" {
		t.Errorf("publisher %q, environment %q, address %q", o.Publisher, o.Environment, o.EventsURL)
	}
	if o.PublishTimeout != 5*time.Second || o.SweepInterval != 10*time.Second || o.CatchupInterval != 5*time.Second ||
		o.StallBudget != 5*time.Minute || o.PruneHorizon != 24*time.Hour || o.MaxAttempts != 5 {
		t.Errorf("defaults %+v", o)
	}
	if o.Logger == nil || o.Client == nil || o.Causation == nil || o.WithCausation == nil || b.client == nil {
		t.Error("a default is missing")
	}
	if o.Client.CheckRedirect != nil {
		t.Error("the caller's client was changed; the bus must change only its own copy")
	}
}

// QITS_EVENTSTREAM_ENABLED=false turns the bus off: no token, database or
// address is needed, and nothing is sent, stored or read.
func TestEnabledFalseTurnsTheBusOff(t *testing.T) {
	t.Setenv("QITS_EVENTSTREAM_ENABLED", " False ")
	t.Setenv("QITS_EVENTS_URL", "")
	t.Setenv("QITS_DOMAIN", "")
	called := false
	b, err := New(Options{Logger: quietLogger(), Listeners: []Listener{{ConsumerID: "x", Names: []string{"*"},
		Handle: func(context.Context, pgx.Tx, Frame) error { called = true; return nil }}}})
	if err != nil {
		t.Fatal(err)
	}
	if !b.opts.Disabled || b.client != nil {
		t.Fatal("the bus is not disabled")
	}
	ctx := context.Background()
	if id, err := b.Publish(ctx, Event{Name: "X", Keep: KeepDays(30)}); err != nil || id == "" {
		t.Errorf("publish: %q %v", id, err)
	}
	if r := b.CatchUpOne(ctx, "x"); r.Status != Incomplete {
		t.Errorf("catch-up of a disabled bus: %+v", r)
	}
	if r := b.CatchUp(ctx); r != nil {
		t.Errorf("sweep of a disabled bus: %+v", r)
	}
	if n, err := b.SweepOutbox(ctx); n != 0 || err != nil {
		t.Errorf("outbox sweep of a disabled bus: %d %v", n, err)
	}
	if err := b.Ready(ctx); err != nil {
		t.Errorf("a disabled bus is not ready: %v", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { b.Run(runCtx); close(done) }()
	select {
	case <-done:
		t.Fatal("Run of a disabled bus returned before its context ended")
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	<-done
	if called {
		t.Error("a disabled bus ran a handler")
	}
}
