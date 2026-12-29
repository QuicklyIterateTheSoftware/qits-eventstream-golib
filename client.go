package eventstream

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	eventsPath  = "/events/api/events"
	readTimeout = 10 * time.Second

	// consumerHeader names the listener a catch-up read is for. qits-events shows
	// with it how far each one is behind (qits.events.reader.lag, qits-5571); one
	// from before that ignores it.
	consumerHeader = "X-Qits-Consumer"
)

// PactPageSize is how many events one catch-up read asks for: the limit the
// catch-up pact rows send.
const PactPageSize = 200

// pageSize is PactPageSize. A variable for tests.
var pageSize = PactPageSize

type outcome int

const (
	delivered   outcome = iota // 200 or 201: in the log
	rejected                   // 400: the id is in the log with other content, or the keep is missing
	refused                    // any other status, in practice a 4xx: something answered no to this request
	unavailable                // a 5xx or a 429: the bus answered, but cannot take an event now
	unreachable                // no answer at all
)

// transient tells "not now" from "not this": any 5xx, and 429. Such an answer
// is evidence about qits-events and nothing about the event, so the outbox
// retries it like silence and never spends the refusal budget on it
// (qits-4287, as qits-4282 in qits-eventstream-javalib). The same rule decides
// which FAILED rows the outbox revives, there written as a last_error pattern
// (transientFailure).
func transient(status int) bool {
	return status >= 500 || status == http.StatusTooManyRequests
}

type delivery struct {
	outcome outcome
	detail  string
}

// errUnavailable is a read that learned nothing about the log. It is never
// an empty page: an empty page lets a watermark move, this must not.
var errUnavailable = errors.New("qits-events could not be read")

// client is the HTTP half: the PUT and the two reads. Every request carries
// the bearer and goes to base, and nowhere else.
type client struct {
	base   string
	http   *http.Client
	tokens TokenSource
	log    logger

	mu          sync.Mutex
	lastRefusal time.Time
}

func newClient(o *Options) *client {
	c := *o.Client
	// A redirect would carry the request, and with Go's rules sometimes the
	// bearer, to another address. qits-events never redirects these calls.
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &client{base: o.EventsURL, http: &c, tokens: o.Tokens, log: logger{o.Logger}}
}

// put sends the envelope until the deadline of ctx. It tries again, with
// pauses from 250 ms doubling, while the connection fails or the edge answers
// 502/503/504 with Retry-After (a switchover); any other answer is final.
func (c *client) put(ctx context.Context, id string, body []byte) delivery {
	target := c.base + eventsPath + "/" + url.PathEscape(id)
	pause := 250 * time.Millisecond
	for {
		d, again := c.putOnce(ctx, target, body)
		if !again {
			return d
		}
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) < pause {
			return d
		}
		select {
		case <-ctx.Done():
			return d
		case <-time.After(pause):
		}
		pause *= 2
	}
}

func (c *client) putOnce(ctx context.Context, target string, body []byte) (delivery, bool) {
	auth, err := c.bearer(ctx)
	if err != nil {
		return delivery{unreachable, "not sent: " + err.Error()}, false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, target, strings.NewReader(string(body)))
	if err != nil {
		return delivery{unreachable, err.Error()}, false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", auth)
	res, err := c.http.Do(req)
	if err != nil {
		// No answer. A cancelled or expired context is final; a failed
		// connection may be an edge switchover.
		return delivery{unreachable, err.Error()}, ctx.Err() == nil
	}
	defer drain(res)
	switch res.StatusCode {
	case http.StatusOK, http.StatusCreated:
		return delivery{delivered, ""}, false
	case http.StatusBadRequest:
		return delivery{rejected, fmt.Sprintf("%d %s", res.StatusCode, firstLine(res.Body))}, false
	}
	c.credentialRefused(res.StatusCode, "a publish")
	detail := fmt.Sprintf("%d %s", res.StatusCode, firstLine(res.Body))
	switchover := res.Header.Get("Retry-After") != "" &&
		(res.StatusCode == http.StatusBadGateway || res.StatusCode == http.StatusServiceUnavailable || res.StatusCode == http.StatusGatewayTimeout)
	if transient(res.StatusCode) {
		return delivery{unavailable, strings.TrimSpace(detail)}, switchover
	}
	return delivery{refused, strings.TrimSpace(detail)}, switchover
}

type page struct {
	Events     []Frame `json:"events"`
	NextCursor *string `json:"nextCursor"`
}

// storedOrder is qits-events' storage order: (createdAt, id), the order rows
// became readable in. A watermark must page by it, never by the publisher's
// occurredAt (order=asc): an outbox stores a retried row with its original
// occurredAt minutes after rows that happened later, and an occurredAt
// watermark is already past it when it becomes readable (qits-3637, as
// qits-3633 in qits-eventstream-javalib).
const storedOrder = "stored"

// after reads the next page of events strictly after cursor, in the order the
// log stored them. cursor is the id of the last row read, which qits-events
// resolves to where that row was stored (an id it does not hold is a 400), or
// "" for the first row it stored. It is up to qits-events that no row becomes
// readable below one it already gave out: it gives positions under a lock, and
// one from before qits-5571 holds back the rows of its last seconds. consumer
// names the reader, "" for none.
func (c *client) after(ctx context.Context, consumer string, names []string, cursor string) (page, error) {
	q := url.Values{}
	q.Set("order", storedOrder)
	q.Set("limit", fmt.Sprint(pageSize))
	setNames(q, names)
	if cursor != "" {
		q.Set("cursor", cursor)
	}
	return c.get(ctx, consumer, q)
}

// newest reads the newest event with one of names, or nil when there is none.
func (c *client) newest(ctx context.Context, names []string) (*Frame, error) {
	q := url.Values{}
	q.Set("limit", "1")
	setNames(q, names)
	p, err := c.get(ctx, "", q)
	if err != nil || len(p.Events) == 0 {
		return nil, err
	}
	return &p.Events[0], nil
}

// setNames adds the comma-separated name filter. "*" means no filter.
func setNames(q url.Values, names []string) {
	var keep []string
	for _, n := range names {
		n = strings.TrimSpace(n)
		if n == "*" {
			return
		}
		if n != "" {
			keep = append(keep, n)
		}
	}
	if len(keep) > 0 {
		q.Set("name", strings.Join(keep, ","))
	}
}

func (c *client) get(ctx context.Context, consumer string, q url.Values) (page, error) {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	auth, err := c.bearer(ctx)
	if err != nil {
		return page{}, fmt.Errorf("%w: no bearer: %v", errUnavailable, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+eventsPath+"?"+q.Encode(), nil)
	if err != nil {
		return page{}, fmt.Errorf("%w: %v", errUnavailable, err)
	}
	req.Header.Set("Accept", "application/json")
	// net/http refuses a request with a value no header can have, and a name is
	// no reason not to read.
	if consumer != "" && !strings.ContainsFunc(consumer, func(r rune) bool { return r < ' ' || r > '~' }) {
		req.Header.Set(consumerHeader, consumer)
	}
	req.Header.Set("Authorization", auth)
	res, err := c.http.Do(req)
	if err != nil {
		return page{}, fmt.Errorf("%w: %v", errUnavailable, err)
	}
	defer drain(res)
	if res.StatusCode != http.StatusOK {
		c.credentialRefused(res.StatusCode, "a read of the event log")
		return page{}, fmt.Errorf("%w: answered %d %s", errUnavailable, res.StatusCode, firstLine(res.Body))
	}
	var p page
	if err := json.NewDecoder(io.LimitReader(res.Body, 64<<20)).Decode(&p); err != nil {
		return page{}, fmt.Errorf("%w: not a page of events: %v", errUnavailable, err)
	}
	return p, nil
}

func (c *client) bearer(ctx context.Context) (string, error) {
	tok, err := c.tokens.Token(ctx)
	if err != nil {
		return "", err
	}
	if tok == "" {
		return "", errors.New("the token source gave an empty token")
	}
	return "Bearer " + tok, nil
}

// credentialRefused reports a 401 or 403 once a minute, and drops the token
// after a 401 so the next attempt mints a new one.
func (c *client) credentialRefused(status int, what string) {
	if status != http.StatusUnauthorized && status != http.StatusForbidden {
		return
	}
	if inv, ok := c.tokens.(interface{ Invalidate() }); ok && status == http.StatusUnauthorized {
		inv.Invalidate()
	}
	c.mu.Lock()
	report := time.Since(c.lastRefusal) >= time.Minute
	if report {
		c.lastRefusal = time.Now()
	}
	c.mu.Unlock()
	if report {
		c.log.Warn("qits-events refused the service's bearer; check its idp client (QITS_RESOURCE_IDP_*) and that it holds qits:system",
			"call", what, "status", status)
	}
}

func drain(res *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 64<<10))
	res.Body.Close()
}

// firstLine returns the first line of a response body, at most 200 bytes.
func firstLine(r io.Reader) string {
	sc := bufio.NewScanner(io.LimitReader(r, 4096))
	for sc.Scan() {
		if line := strings.TrimSpace(sc.Text()); line != "" {
			if len(line) > 200 {
				line = line[:200]
			}
			return line
		}
	}
	return ""
}
