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
const PactEventBody = `{"description":null,"environment":null,"name":"DeploymentActive","occurredAt":"2026-01-01T00:00:00Z","onBehalfOf":null,"originTraceId":null,"parentId":null,"payload":"{\"application\":\"qits-eventstream-pact\"}","publisher":"qits-eventstream-golib"}`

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
		Name:       "DeploymentActive",
		OccurredAt: instant(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
		Payload:    &payload,
		Publisher:  ptr("qits-eventstream-golib"),
	}
	body, err := env.body()
	if err != nil {
		return err
	}
	c := newClient(&Options{EventsURL: strings.TrimRight(eventsURL, "/"), Client: client, Tokens: pactToken{}})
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
