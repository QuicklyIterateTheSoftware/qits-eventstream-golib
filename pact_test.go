package eventstream

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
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

func TestPactCatchUpReadsSendTheCatchUpQueries(t *testing.T) {
	var got []string
	body := `{"events":[]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.Method+" "+r.URL.Path+"?"+r.URL.RawQuery)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	}))
	defer srv.Close()
	names := []string{"BuildFailed", "BuildSuccessful"}
	if found, err := PactNewest(t.Context(), srv.Client(), srv.URL, names); err != nil || found {
		t.Fatalf("newest on an empty log = %v, %v", found, err)
	}
	if n, last, err := PactAfter(t.Context(), srv.Client(), srv.URL, names); err != nil || n != 0 || !last {
		t.Fatalf("after on an empty log = %d, %v, %v", n, last, err)
	}
	body = `{"events":[{"id":"00000000-0000-4000-8000-000000000001","name":"BuildFailed","occurredAt":"2026-01-01T00:00:00Z","payload":"{}"}],"nextCursor":"x"}`
	if n, last, err := PactAfter(t.Context(), srv.Client(), srv.URL, []string{"*"}); err != nil || n != 1 || last {
		t.Fatalf("after on a full page = %d, %v, %v", n, last, err)
	}
	want := []string{
		"GET /events/api/events?limit=1&name=BuildFailed%2CBuildSuccessful",
		"GET /events/api/events?limit=200&name=BuildFailed%2CBuildSuccessful&order=stored",
		"GET /events/api/events?limit=200&order=stored",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("sent\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
