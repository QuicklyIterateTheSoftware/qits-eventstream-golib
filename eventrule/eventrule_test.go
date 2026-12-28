package eventrule

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

type keep bool

func (k keep) Declared() bool { return bool(k) }

// told collects what a check says.
type told struct {
	testing.TB
	said []string
}

func (t *told) Helper()                   {}
func (t *told) Errorf(f string, a ...any) { t.said = append(t.said, fmt.Sprintf(f, a...)) }
func (t *told) Fatalf(f string, a ...any) { panic(fmt.Sprintf(f, a...)) }

func TestCheck(t *testing.T) {
	good := Event{Kind: Outcome, ActedOnBy: "the desk, which is told"}
	with := func(change func(*Event)) Event {
		e := good
		change(&e)
		return e
	}
	for what, c := range map[string]struct {
		name   string
		entry  *Event
		undone bool     // the event has no keep
		says   []string // nothing: the event is fine
	}{
		"an outcome":              {name: "BuildFailed", entry: &good},
		"no entry":                {name: "BuildFailed", says: []string{"nothing here says who acts on it"}},
		"no entry, a measurement": {name: "AgentTokensCounted", says: []string{"nothing here says who acts on it", "Tokens sounds like a measurement", "Counted sounds like a measurement"}},
		"no keep":                 {name: "BuildFailed", entry: &good, undone: true, says: []string{"how long qits-events keeps it"}},
		"nobody":                  {name: "BuildFailed", entry: new(with(func(e *Event) { e.ActedOnBy = " " })), says: []string{"ActedOnBy is empty"}},
		"no kind":                 {name: "BuildFailed", entry: new(with(func(e *Event) { e.Kind = "" })), says: []string{"is no Kind"}},
		"an empty entry":          {name: "BuildFailed", entry: &Event{}, says: []string{"is no Kind", "ActedOnBy is empty"}},
		"a measurement":           {name: "TargetUsageChanged", entry: &good, says: []string{"the word Usage sounds like a measurement"}},
		"progress":                {name: "BuildProgress", entry: &good, says: []string{"the word Progress sounds like a measurement"}},
		"a start":                 {name: "BuildStarted", entry: &good, says: []string{"the word Started sounds like a state in between"}},
		"a start with a reason":   {name: "BuildStarted", entry: new(with(func(e *Event) { e.Although = map[string]string{"Started": "it is up"} }))},
		"states that are ends":    {name: "BuildEnded", entry: new(with(func(e *Event) { e.States = []string{"SUCCEEDED", "TIMED_OUT"} }))},
		"states in between": {name: "BuildChanged", entry: new(with(func(e *Event) {
			e.States = []string{"QUEUED", "STARTING", "RUNNING", "IN_PROGRESS", "FAILED"}
			e.Although = map[string]string{"QUEUED": "somebody takes it", "RUNNING": " "}
		})), says: []string{"STARTING sounds", "RUNNING sounds", "IN_PROGRESS sounds"}},
		"a reason for nothing": {name: "BuildFailed", entry: new(with(func(e *Event) { e.Although = map[string]string{"RUNNING": "x"} })), says: []string{`Although["RUNNING"] excuses nothing`}},
	} {
		t.Run(what, func(t *testing.T) {
			events := map[string]Event{}
			if c.entry != nil {
				events[c.name] = *c.entry
			}
			var got told
			Check(&got, map[string]keep{c.name: keep(!c.undone)}, events)
			all := strings.Join(got.said, "\n")
			if len(got.said) != min(len(c.says), 1) || strings.Count(all, "\n  - ") != len(c.says) {
				t.Fatalf("said %q", got.said)
			}
			for _, s := range c.says {
				if !strings.Contains(all, s) {
					t.Errorf("%q is not in %q", s, all)
				}
			}
			if len(c.says) > 0 && (!strings.HasPrefix(all, c.name+":") || !strings.HasSuffix(all, Instead)) {
				t.Errorf("neither the event nor what to do instead: %q", all)
			}
		})
	}

	var got told
	Check(&got, map[string]keep{}, map[string]Event{"Gone": good})
	if len(got.said) != 2 || !strings.Contains(got.said[0], "no events given") || !strings.Contains(got.said[1], "Gone is listed and is no event") {
		t.Errorf("said %q", got.said)
	}
}

func TestValuesOf(t *testing.T) {
	dir := t.TempDir()
	for name, content := range map[string]string{
		"a.go":      "package a\n\ntype S string\n\nconst (\n\tDone S = \"DONE\"\n\tOther   O = \"OTHER\"\n)\n\nvar Gone = S(\"GONE\")\n",
		"b.go":      "package a\n\nvar (\n\tEnumRunning = S{\"RUNNING\"}\n\tMore = SMore{\"MORE\"}\n)\n",
		"a_test.go": "package a\n\nconst T S = \"TEST\"\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if got := ValuesOf(t, dir, "S"); !slices.Equal(got, []string{"DONE", "GONE", "RUNNING"}) {
		t.Errorf("%q", got)
	}
	defer func() {
		if recover() == nil {
			t.Error("a type without values passed")
		}
	}()
	ValuesOf(&told{}, dir, "Unknown")
}
