package eventstream

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// ErrRejected is PactPublish's answer when qits-events refused the id because
// it holds other content (400).
var ErrRejected = errors.New("eventstream: qits-events refused the id: it holds other content")

// PactEventBody is the envelope PactPublish sends, byte for byte.
// qits-integrations-golib's contracts.EventsPact expects exactly these bytes,
// so the consumer pact records what this library really sends.
const PactEventBody = `{"description":null,"environment":null,"keep":"forever","name":"DeploymentActive","occurredAt":"2026-01-01T00:00:00Z","onBehalfOf":null,"originTraceId":null,"parentId":null,"payload":"{\"application\":\"qits-eventstream-pact\"}","publisher":"qits-eventstream-golib"}`

// PactPublish sends one fixed event with id to qits-events at eventsURL
// through client, as Publish's first attempt does (the same envelope code and
// the same PUT), for a consumer's pact test: contracts.EventsPact runs it
// against a pact mock server. It returns nil when the event was delivered and
// ErrRejected on a 400. It is not for production use.
func PactPublish(ctx context.Context, client *http.Client, eventsURL, id string) error {
	payload, err := canonical(map[string]string{"application": "qits-eventstream-pact"})
	if err != nil {
		return err
	}
	env := envelope{
		Keep:       ptr(KeepForever.String()),
		Name:       "DeploymentActive",
		OccurredAt: instant(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
		Payload:    &payload,
		Publisher:  ptr("qits-eventstream-golib"),
	}
	body, err := env.body()
	if err != nil {
		return err
	}
	c := pactClient(client, eventsURL)
	switch d := c.put(ctx, id, body); d.outcome {
	case delivered:
		return nil
	case rejected:
		return fmt.Errorf("%w (%s)", ErrRejected, d.detail)
	default:
		return fmt.Errorf("eventstream: the publish was not delivered: %s", d.detail)
	}
}

type pactToken struct{}

func (pactToken) Token(context.Context) (string, error) { return "pact", nil }

// PactNewest reads the newest event with one of names from qits-events at
// eventsURL through client, as the first catch-up of a new listener does (the
// same GET), for a consumer's pact test: contracts.EventsPact runs it against
// a pact mock server. It reports whether the log held such an event. It is not
// for production use.
func PactNewest(ctx context.Context, client *http.Client, eventsURL string, names []string) (bool, error) {
	f, err := pactClient(client, eventsURL).newest(ctx, names)
	return f != nil, err
}

// PactAfter reads the first page of events with one of names from qits-events
// at eventsURL through client, as a catch-up does from the start of the log
// (the same GET). It returns how many events the page held and whether it was
// the last page. It is not for production use.
func PactAfter(ctx context.Context, client *http.Client, eventsURL string, names []string) (events int, last bool, err error) {
	p, err := pactClient(client, eventsURL).after(ctx, "", names, "")
	if err != nil {
		return 0, false, err
	}
	for _, f := range p.Events {
		if f.ID == "" || f.Name == "" || f.OccurredAt.IsZero() {
			return 0, false, fmt.Errorf("eventstream: a frame without id, name or occurredAt: %+v", f)
		}
	}
	return len(p.Events), p.NextCursor == nil, nil
}

func pactClient(client *http.Client, eventsURL string) *client {
	return newClient(&Options{EventsURL: strings.TrimRight(eventsURL, "/"), Client: client, Tokens: pactToken{}})
}
