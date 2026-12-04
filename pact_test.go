package eventstream

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPactPublishSendsTheDocumentedBody(t *testing.T) {
	var got string
	status := http.StatusCreated
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		got = r.Method + " " + r.URL.Path + " " + string(raw)
		w.WriteHeader(status)
	}))
	defer srv.Close()
	id := "00000000-0000-4000-8000-000000000001"
	if err := PactPublish(t.Context(), srv.Client(), srv.URL, id); err != nil {
		t.Fatal(err)
	}
	if want := "PUT /events/api/events/" + id + " " + PactEventBody; got != want {
		t.Fatalf("sent %s\nwant %s", got, want)
	}
	status = http.StatusBadRequest
	if err := PactPublish(t.Context(), srv.Client(), srv.URL, id); !errors.Is(err, ErrRejected) {
		t.Fatalf("a 400 answered %v, want ErrRejected", err)
	}
}
