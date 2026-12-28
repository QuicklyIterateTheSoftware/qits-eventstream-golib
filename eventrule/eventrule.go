// Package eventrule holds a service's events to the platform's rule for
// qits-events (qits-5566). For tests only.
//
// The rule: an event says how something came out, that somebody has to act, or
// that a thing others follow is another now. Measurements and states in between
// are none, and a service sends less than one event a second. qits-events keeps
// each event for days and passes it to every page and every waiting agent.
//
// A service lists its events in one test, each with who acts on it:
//
//	func TestWhatMayGoOnQitsEvents(t *testing.T) {
//		eventrule.Check(t, keeps, map[string]eventrule.Event{
//			NameThingFailed: {Kind: eventrule.Outcome, ActedOnBy: "the desk in qits-projects, which is told"},
//			NameThingChanged: {
//				Kind:      eventrule.Change,
//				ActedOnBy: "qits-dns, which writes the record anew",
//				States:    eventrule.ValuesOf(t, "../apigen", "ThingState"),
//				Although:  map[string]string{"IDLE": "the thing is free: qits-x gives it the next job"},
//			},
//		})
//	}
package eventrule

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// Instead ends every message that refuses an event: where the rule is, and
// what to do with what is no event.
const Instead = "A measurement belongs in the service's metrics or in an answer that is read where it is shown; " +
	"a state in between belongs on the service's own live stream (package live of qits-integrations-golib). " +
	`The rule: README.md of qits-events-goservice, "What belongs on the bus, and how much" (qits-5566)`

// Kind says why something is an event.
type Kind string

const (
	// Outcome: something ended, and this is how it came out.
	Outcome Kind = "outcome"
	// Request: somebody has to act now.
	Request Kind = "request to act"
	// Change: a thing that others keep or follow is another now, or gone.
	Change Kind = "change of a thing others follow"
	// Tolerated: an event from before the rule that breaks it, for example one
	// that only makes an open page read again. ActedOnBy says so. Never give it
	// to a new event.
	Tolerated Kind = "tolerated, against the rule"
)

// Event is what a service says about one of its events.
type Event struct {
	Kind Kind
	// ActedOnBy names, in a line, who acts on the event and what they do. An
	// honest "nobody" is a reason to stop sending it.
	ActedOnBy string
	// States are all values that the event's state can have, if it tells one.
	// Take them from where the code has them (ValuesOf, or the function that
	// decides what is sent), so that a new one is seen here.
	States []string
	// Although gives, for a word of the name or for a state that sounds like a
	// measurement or a state in between, the reason why it is an event all the
	// same: by the word ("Started") or the state ("IDLE").
	Although map[string]string
}

// TB is the part of testing.TB used here.
type TB interface {
	Helper()
	Errorf(format string, args ...any)
	Fatalf(format string, args ...any)
}

// Check fails t for each event of keeps, the events that a service can send,
// that breaks the rule, and for each entry of events that is no event of it.
// keeps has the eventstream.Keep of each event by its name.
func Check[K interface{ Declared() bool }](t TB, keeps map[string]K, events map[string]Event) {
	t.Helper()
	if len(keeps) == 0 {
		t.Errorf("no events given: hand over all that the service can send")
	}
	for _, name := range slices.Sorted(maps.Keys(keeps)) {
		e, listed := events[name]
		wrong := e.problems(name, listed)
		if !listed {
			wrong = slices.Insert(wrong, 0, "it can be sent, and nothing here says who acts on it: list it with its Kind and ActedOnBy, or do not send it")
		}
		if !keeps[name].Declared() {
			wrong = append(wrong, "nothing says how long qits-events keeps it: give it KeepForever or KeepDays(n)")
		}
		if len(wrong) > 0 {
			t.Errorf("%s:\n  - %s\n%s", name, strings.Join(wrong, "\n  - "), Instead)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(events)) {
		if _, ok := keeps[name]; !ok {
			t.Errorf("%s is listed and is no event of this service: remove it", name)
		}
	}
}

// problems are what is wrong with e as the entry of the event name. An
// event that is not listed is judged by its name alone.
func (e Event) problems(name string, listed bool) []string {
	var out []string
	add := func(format string, args ...any) { out = append(out, fmt.Sprintf(format, args...)) }
	if listed {
		if !slices.Contains([]Kind{Outcome, Request, Change, Tolerated}, e.Kind) {
			add("%q is no Kind of event", e.Kind)
		}
		if strings.TrimSpace(e.ActedOnBy) == "" {
			add("ActedOnBy is empty: say who acts on it, and if nobody does, do not send it")
		}
	}
	doubtful := map[string]bool{}
	judge := func(what, said string, words []string) {
		for _, word := range words {
			like := soundsLike(word)
			if like == "" {
				continue
			}
			key := said
			if key == "" {
				key = word
			}
			if !doubtful[key] && strings.TrimSpace(e.Although[key]) == "" {
				add("%s %s sounds like %s, which is no event: do not send it, or say in Although[%q] why it is one", what, key, like, key)
			}
			doubtful[key] = true
		}
	}
	judge("the word", "", nameWord.FindAllString(name, -1))
	for _, state := range e.States {
		judge("the state", state, stateWord.FindAllString(state, -1))
	}
	for _, key := range slices.Sorted(maps.Keys(e.Although)) {
		if !doubtful[key] {
			add("Although[%q] excuses nothing: remove it", key)
		}
	}
	return out
}

var (
	nameWord  = regexp.MustCompile(`[A-Z]+[a-z0-9]*|[a-z0-9]+`)
	stateWord = regexp.MustCompile(`[A-Za-z0-9]+`)

	measurements = strings.Fields("usage used count counts counted counter progress progressed percent rate load " +
		"measured measurement metric metrics sample samples sampled statistic statistics stats tick heartbeat " +
		"token tokens memory cpu disk")
	between = strings.Fields("queued leased granted started busy idle step steps")
)

// soundsLike says what a word sounds like, "" for one that may name an event. Each
// word in -ing says that something still goes on.
func soundsLike(word string) string {
	word = strings.ToLower(word)
	switch {
	case slices.Contains(measurements, word):
		return "a measurement"
	case slices.Contains(between, word), len(word) > 4 && strings.HasSuffix(word, "ing"):
		return "a state in between"
	}
	return ""
}

// ValuesOf are the values that the Go files of dir, without its tests, declare
// of the string type typ: `A T = "X"`, `A = T("X")`, and `A = T{"X"}` as
// openapigen writes an enum. It fails t when there are none.
func ValuesOf(t TB, dir, typ string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		t.Fatalf("%s: %v", dir, err)
	}
	q := regexp.QuoteMeta(typ)
	declared := regexp.MustCompile(`(?m)^(?:const|var)?\s*\w+\s*(?:` + q + `\s*=\s*|=\s*` + q + `[({])"([^"]*)"`)
	var values []string
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		content, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("%v", err)
		}
		for _, m := range declared.FindAllStringSubmatch(string(content), -1) {
			if !slices.Contains(values, m[1]) {
				values = append(values, m[1])
			}
		}
	}
	if len(values) == 0 {
		t.Fatalf("%s declares no value of %s", dir, typ)
	}
	slices.Sort(values)
	return values
}
