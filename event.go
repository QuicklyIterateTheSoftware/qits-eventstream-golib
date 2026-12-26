package eventstream

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Event is something that happened, as a publisher states it.
type Event struct {
	// ID is the event's UUID and the {id} of the PUT, which makes a retry a
	// replay. A new UUIDv7 when empty. Never reuse one for other content:
	// qits-events refuses it with 400.
	ID string
	// Name is the event's name on the bus, for example "BuildSuccessful".
	Name string
	// OccurredAt is when it happened. Now when zero. Kept to microseconds,
	// as the database and qits-events keep it.
	OccurredAt time.Time
	// Payload is the event's own fields. It is sent as canonical JSON: keys
	// sorted, no insignificant space, null fields left out. Nil sends {}.
	Payload any
	// Description is an optional line for people.
	Description string
	// ParentID is the event that caused this one. When empty, the cause on
	// the context (Options.Causation) is used; outside any cause the event is
	// a root.
	ParentID string
	// Keep is how long qits-events keeps the event after it stored it:
	// KeepForever or KeepDays(n). The publisher decides, and gives all events
	// of one name the same time. An event that a consumer replays from the
	// epoch (Listener.ReplayFromEpoch) must be kept for good. A wait reads up
	// to 7 days back, hence the floor of MinKeepDays. It is required: Publish
	// refuses an event without it, as qits-events does.
	Keep Keep
}

// MinKeepDays is the shortest time, in days, that an event may be kept for.
const MinKeepDays = 8

// Keep is how long qits-events keeps an event. The zero value is "not
// declared". Values compare with ==.
type Keep struct {
	forever bool
	inDays  bool // tells KeepDays(0) from the zero value
	days    int
}

// KeepForever keeps the event for good.
var KeepForever = Keep{forever: true}

// KeepDays keeps the event for n days. Publish refuses an n below MinKeepDays.
func KeepDays(n int) Keep { return Keep{inDays: true, days: n} }

// Declared reports whether k states a time, also one below the floor.
func (k Keep) Declared() bool { return k != Keep{} }

// String is the wire form: "forever", "10d", or "" when not declared.
func (k Keep) String() string {
	switch {
	case k.forever:
		return "forever"
	case k.inDays:
		return strconv.Itoa(k.days) + "d"
	}
	return ""
}

// check refuses a keep that is not set, or a time below the floor.
func (k Keep) check() error {
	if !k.Declared() {
		return fmt.Errorf("Keep is not set: declare how long qits-events keeps the event, KeepForever or KeepDays(n) with n at least %d", MinKeepDays)
	}
	if k.inDays && k.days < MinKeepDays {
		return fmt.Errorf("keep %s is below the minimum of %dd", k, MinKeepDays)
	}
	return nil
}

// Frame is one event as qits-events stores and returns it.
type Frame struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	OccurredAt    time.Time `json:"occurredAt"`
	Payload       string    `json:"payload"`
	Description   string    `json:"description"`
	ParentID      string    `json:"parentId"`
	Environment   string    `json:"environment"`
	Publisher     string    `json:"publisher"`
	OriginTraceID string    `json:"originTraceId"`
	OnBehalfOf    string    `json:"onBehalfOf"`
}

// Decode reads the payload into v. Decode into a struct of your own: a
// consumer never depends on the publisher's types. Unknown fields are ignored.
func (f Frame) Decode(v any) error {
	p := f.Payload
	if strings.TrimSpace(p) == "" {
		p = "{}"
	}
	if err := json.Unmarshal([]byte(p), v); err != nil {
		return fmt.Errorf("eventstream: payload of %s %s: %w", f.Name, f.ID, err)
	}
	return nil
}

// envelope is the PUT body. The fields are in alphabetical order and nulls
// are written, as the Java library's canonical JSON does it, so a retry sends
// the same bytes.
type envelope struct {
	Description   *string `json:"description"`
	Environment   *string `json:"environment"`
	Keep          *string `json:"keep"`
	Name          string  `json:"name"`
	OccurredAt    string  `json:"occurredAt"`
	OnBehalfOf    *string `json:"onBehalfOf"`
	OriginTraceID *string `json:"originTraceId"`
	ParentID      *string `json:"parentId"`
	Payload       *string `json:"payload"`
	Publisher     *string `json:"publisher"`
}

func (e envelope) body() ([]byte, error) {
	return marshal(e)
}

// canonical writes v as canonical JSON: object keys sorted, no insignificant
// whitespace, null object members left out, numbers as written, and no HTML
// escaping. The Java library omits null bean properties but keeps nulls inside
// maps; this one cannot tell the two apart after encoding/json and drops both.
func canonical(v any) (string, error) {
	if v == nil {
		return "{}", nil
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var tree any
	if err := dec.Decode(&tree); err != nil {
		return "", err
	}
	out, err := marshal(dropNulls(tree))
	if err != nil {
		return "", err
	}
	return string(out), nil
}

func dropNulls(v any) any {
	switch t := v.(type) {
	case map[string]any:
		for k, child := range t {
			if child == nil {
				delete(t, k)
				continue
			}
			t[k] = dropNulls(child)
		}
	case []any:
		for i, child := range t {
			t[i] = dropNulls(child)
		}
	}
	return v
}

// marshal is json.Marshal without HTML escaping and without the trailing newline.
func marshal(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// instant formats t as Java's Instant.toString does, at microsecond precision:
// UTC, and a fraction of 0, 3 or 6 digits.
func instant(t time.Time) string {
	t = t.UTC().Truncate(time.Microsecond)
	ns := t.Nanosecond()
	switch {
	case ns == 0:
		return t.Format("2006-01-02T15:04:05Z")
	case ns%int(time.Millisecond) == 0:
		return t.Format("2006-01-02T15:04:05.000Z")
	default:
		return t.Format("2006-01-02T15:04:05.000000Z")
	}
}

// newID returns an RFC 9562 version 7 UUID.
func newID() string {
	var b [16]byte
	if _, err := rand.Read(b[6:]); err != nil {
		panic(err) // crypto/rand does not fail on supported platforms
	}
	var ms [8]byte
	binary.BigEndian.PutUint64(ms[:], uint64(time.Now().UnixMilli()))
	copy(b[:6], ms[2:])
	b[6] = 0x70 | b[6]&0x0f
	b[8] = 0x80 | b[8]&0x3f
	return formatUUID(b)
}

func formatUUID(b [16]byte) string {
	var s [36]byte
	hex.Encode(s[0:8], b[0:4])
	s[8] = '-'
	hex.Encode(s[9:13], b[4:6])
	s[13] = '-'
	hex.Encode(s[14:18], b[6:8])
	s[18] = '-'
	hex.Encode(s[19:23], b[8:10])
	s[23] = '-'
	hex.Encode(s[24:], b[10:])
	return string(s[:])
}

// parseUUID returns s as a canonical lowercase UUID.
func parseUUID(s string) (string, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	if len(s) != 36 {
		return "", errors.New("not a UUID")
	}
	for i, c := range s {
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return "", errors.New("not a UUID")
			}
		default:
			if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
				return "", errors.New("not a UUID")
			}
		}
	}
	return s, nil
}

func ptr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
