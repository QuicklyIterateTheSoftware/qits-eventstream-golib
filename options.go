package eventstream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// TokenSource gives the service's own bearer (qits:system). The
// ClientCredentials of qits-integrations-golib's auth package is one. When it
// also has an Invalidate() method, a 401 from qits-events drops the token, so
// the next attempt mints a new one.
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// DB is the eventstream database: the outbox, the claims and the watermarks.
// Both *pgxpool.Pool and qits-integrations-golib's *db.Pool satisfy it; take
// the latter, which waits out a postgres restart.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Begin(ctx context.Context) (pgx.Tx, error)
}

// Options configures a Bus. Zero values take the defaults named on each field.
type Options struct {
	// EventsURL is qits-events' origin: scheme, host and port, no path. The
	// bearer is sent to this address and to no other. Default: QITS_EVENTS_URL,
	// else https://events.qits.$QITS_DOMAIN.
	EventsURL string

	// Tokens gives the bearer for every call. Required unless Disabled.
	Tokens TokenSource

	// Client makes the calls. In a service, qits-integrations-golib's
	// httpx.NewClient(nil): it adds traceparent, X-Qits-Caller and the
	// other platform headers. Default: a plain client. The bus uses a copy that
	// never follows a redirect, so the bearer cannot leave EventsURL.
	Client *http.Client

	// DB holds the outbox, the claims and the watermarks (Migrations). Required
	// unless Disabled.
	DB DB

	// Publisher is stamped on every envelope as `publisher`. Default:
	// QITS_EVENTSTREAM_PUBLISHER, else OTEL_SERVICE_NAME, else none.
	Publisher string

	// Environment is stamped on every envelope as `environment`. Default:
	// QITS_ENVIRONMENT, else "platform".
	Environment string

	// NamePrefix gives the prefix put before the name of every event this bus
	// publishes: "shadow." turns ReleaseRequestChanged into
	// shadow.ReleaseRequestChanged. It is asked once per Publish, with the
	// caller's ctx, so a service can decide it per call (from a toggle, for
	// example). "" means no prefix. The name is changed before the event is
	// sent or stored, so qits-events only ever holds the prefixed name, and a
	// listener of the plain name does not get it. A prefix must start with a
	// letter and hold only letters, digits, '_', '-' and '.', the event-name
	// rule of the Java library's event selections; Publish refuses any other.
	// Default: QITS_EVENTSTREAM_NAME_PREFIX, the same for every call.
	NamePrefix func(ctx context.Context) string

	// Causation reads the cause of a publish from the context: the id of the
	// event or request this one happens because of. Default: CauseFrom.
	// With qits-integrations-golib:
	//   func(ctx context.Context) string { return httpx.From(ctx).CausationID }
	Causation func(ctx context.Context) string

	// WithCausation puts an arriving event's id on the context its listener
	// runs with, so a publish or a call made there records the cause.
	// Default: WithCause. With qits-integrations-golib: httpx.WithCausation.
	WithCausation func(ctx context.Context, id string) context.Context

	// OnBehalfOf reads the subject the call chain acts for. Optional.
	// With qits-integrations-golib:
	//   func(ctx context.Context) string { return httpx.From(ctx).OnBehalfOf }
	OnBehalfOf func(ctx context.Context) string

	// OriginTraceID reads the trace id of the chain's first call (32 hex
	// digits). Optional.
	OriginTraceID func(ctx context.Context) string

	// Logger takes the library's log lines. Default: slog.Default().
	Logger *slog.Logger

	// Disabled makes Publish a debug line and Run a wait: nothing is sent,
	// stored or read. Default: QITS_EVENTSTREAM_ENABLED=false.
	Disabled bool

	// PublishTimeout bounds the inline attempt, retries included; after it the
	// event goes to the outbox. Default 5 s.
	PublishTimeout time.Duration

	// MaxAttempts is the refusal budget, the inline attempt included. Only an
	// attempt answered with a 4xx other than 400 spends it: silence, a 5xx and
	// a 429 never do. Default 5.
	MaxAttempts int

	// ReviveWindow is how recently a FAILED row must have been given up on for
	// a 5xx or a 429 for the sweep to requeue it, measured from when it was
	// marked FAILED. This build never fails a row on such an answer, so it only
	// decides which leftovers of an older build are replayed; older ones stay
	// FAILED and are counted in a WARN, since an event delivered hours late
	// misleads its consumers. Default 1 h, as the Java library's
	// qits.eventstream.revive-window.
	ReviveWindow time.Duration

	// SweepInterval is how often the outbox is swept. Default 10 s.
	SweepInterval time.Duration

	// CatchupInterval is how often each durable listener reads the log forward
	// from its watermark. Default 5 s (shorter than the Java library's 30 s:
	// this library has no live stream yet, so the sweep is the only channel).
	CatchupInterval time.Duration

	// StallBudget bounds one catch-up sweep. The sweep's context is cancelled
	// when it runs out, and Ready reports DOWN. Default 5 min.
	StallBudget time.Duration

	// PruneHorizon is how far below the watermark a claim is kept. Default 24 h.
	PruneHorizon time.Duration

	// Listeners are the durable listeners.
	Listeners []Listener

	// now is the clock; tests set it.
	now func() time.Time
}

func (o *Options) defaults() error {
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if !o.Disabled && strings.EqualFold(strings.TrimSpace(os.Getenv("QITS_EVENTSTREAM_ENABLED")), "false") {
		o.Disabled = true
	}
	if o.Publisher == "" {
		o.Publisher = firstNonEmpty(os.Getenv("QITS_EVENTSTREAM_PUBLISHER"), os.Getenv("OTEL_SERVICE_NAME"))
	}
	if o.Environment == "" {
		o.Environment = firstNonEmpty(os.Getenv("QITS_ENVIRONMENT"), "platform")
	}
	if o.NamePrefix == nil {
		if prefix := strings.TrimSpace(os.Getenv("QITS_EVENTSTREAM_NAME_PREFIX")); prefix != "" {
			if err := checkPrefix(prefix); err != nil {
				return fmt.Errorf("eventstream: QITS_EVENTSTREAM_NAME_PREFIX: %w", err)
			}
			o.NamePrefix = func(context.Context) string { return prefix }
		}
	}
	if o.Causation == nil {
		o.Causation = CauseFrom
	}
	if o.WithCausation == nil {
		o.WithCausation = WithCause
	}
	setDuration(&o.PublishTimeout, 5*time.Second)
	setDuration(&o.SweepInterval, 10*time.Second)
	setDuration(&o.CatchupInterval, 5*time.Second)
	setDuration(&o.StallBudget, 5*time.Minute)
	setDuration(&o.PruneHorizon, 24*time.Hour)
	setDuration(&o.ReviveWindow, time.Hour)
	if o.MaxAttempts <= 0 {
		o.MaxAttempts = 5
	}
	if o.now == nil {
		o.now = time.Now
	}
	if o.Client == nil {
		o.Client = &http.Client{}
	}
	seen := map[string]bool{}
	for i, l := range o.Listeners {
		switch {
		case strings.TrimSpace(l.ConsumerID) == "":
			return fmt.Errorf("eventstream: listener %d has no ConsumerID", i)
		case seen[l.ConsumerID]:
			return fmt.Errorf("eventstream: two listeners have the ConsumerID %q", l.ConsumerID)
		case len(l.Names) == 0:
			return fmt.Errorf("eventstream: listener %q names no events; use \"*\" for all", l.ConsumerID)
		case l.Handle == nil:
			return fmt.Errorf("eventstream: listener %q has no Handle", l.ConsumerID)
		}
		seen[l.ConsumerID] = true
	}
	if o.Disabled {
		return nil
	}
	if o.Tokens == nil {
		return errors.New("eventstream: Options.Tokens is required: every call carries the service's own bearer")
	}
	if o.DB == nil {
		return errors.New("eventstream: Options.DB is required: the outbox and the watermarks live there")
	}
	if o.EventsURL == "" {
		o.EventsURL = os.Getenv("QITS_EVENTS_URL")
	}
	if o.EventsURL == "" {
		domain := strings.TrimSpace(os.Getenv("QITS_DOMAIN"))
		if domain == "" {
			return errors.New("eventstream: neither QITS_EVENTS_URL nor QITS_DOMAIN is set, so there is no qits-events address")
		}
		o.EventsURL = "https://events.qits." + domain
	}
	base, err := eventsBase(o.EventsURL)
	if err != nil {
		return err
	}
	o.EventsURL = base
	return nil
}

// eventsBase checks the events address and returns it without a trailing
// slash. It never echoes an address that carries credentials.
func eventsBase(raw string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return "", errors.New("eventstream: the qits-events address is not a URL")
	}
	if u.User != nil {
		return "", errors.New("eventstream: the qits-events address must not carry credentials")
	}
	// Errors name the scheme and host only: a path or a query may hold a secret.
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", errors.New("eventstream: the qits-events address is not http or https")
	}
	if u.Host == "" {
		return "", errors.New("eventstream: the qits-events address has no host")
	}
	if (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("eventstream: the qits-events address %s://%s must be an origin with no path or query; the library appends /events/api/events itself", u.Scheme, u.Host)
	}
	return u.Scheme + "://" + u.Host, nil
}

// eventName is the rule of an event name in the Java library's event
// selections (EventSelection): a letter, then letters, digits, '_', '-' or '.'.
// qits-events itself takes any name that is not blank, and splits its name
// filters at ','.
var eventName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.-]*$`)

// checkPrefix refuses a prefix that would make a name the event selections
// cannot name, or that a name filter would split.
func checkPrefix(p string) error {
	if !eventName.MatchString(p) {
		return fmt.Errorf("the name prefix %q must start with a letter and hold only letters, digits, '_', '-' and '.'", p)
	}
	return nil
}

func setDuration(d *time.Duration, def time.Duration) {
	if *d <= 0 {
		*d = def
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v = strings.TrimSpace(v); v != "" {
			return v
		}
	}
	return ""
}

type causeKey struct{}

// WithCause returns a context whose publishes record id as their parent. It is
// the default of Options.WithCausation.
func WithCause(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, causeKey{}, id)
}

// CauseFrom returns the id WithCause put on ctx, or "". It is the default of
// Options.Causation.
func CauseFrom(ctx context.Context) string {
	id, _ := ctx.Value(causeKey{}).(string)
	return id
}
