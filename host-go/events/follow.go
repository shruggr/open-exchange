// Package events is the Open Exchange host's reads of an instance's event index (host/events.ts): the composed
// host's event streams (compose.Host.Streams: a read once, a subscription that sends the same read then each new
// matching event as its step's commit hands it over). A delivered event's record comes as DAG-JSON text; Record
// turns it into a value.
package events

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"regexp"

	skevents "github.com/shruggr/skein/host-go/events"
	"github.com/shruggr/skein/host-go/index"
)

// Streams is what following needs of the host's event streams (*skein events.Streams has it).
type Streams interface {
	Read(handle string, q index.EventsQuery) ([]skevents.Delivered, error)
	Subscribe(handle string, q index.EventsQuery, send func(skevents.Delivered), end func()) (func(), error)
}

var reInteger = regexp.MustCompile(`^-?\d+$`)

// Record is events.ts record: a delivered event's record as a value — a link {"/": "<cid>"} its CID text, bytes
// {"/": {"bytes": "<base64>"}} a []byte, an integer a json.Number's int64 when it fits (else its digits as
// json.Number, events.ts's bigint), any other number a float64; not an object → an empty map.
func Record(d skevents.Delivered) map[string]any {
	dec := json.NewDecoder(bytes.NewReader([]byte(d.Data)))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return map[string]any{}
	}
	m, ok := value(v).(map[string]any)
	if !ok {
		return map[string]any{}
	}
	return m
}

func value(v any) any {
	switch x := v.(type) {
	case json.Number:
		if reInteger.MatchString(string(x)) {
			if n, err := x.Int64(); err == nil {
				return n
			}
			return x
		}
		f, _ := x.Float64()
		return f
	case []any:
		for i := range x {
			x[i] = value(x[i])
		}
		return x
	case map[string]any:
		if len(x) == 1 {
			if s, ok := x["/"].(string); ok {
				return s
			}
			if o, ok := x["/"].(map[string]any); ok && len(o) == 1 {
				if s, ok := o["bytes"].(string); ok {
					if b, err := base64.RawStdEncoding.DecodeString(trimPad(s)); err == nil {
						return b
					}
				}
			}
		}
		for k := range x {
			x[k] = value(x[k])
		}
		return x
	}
	return v
}

func trimPad(s string) string {
	for len(s) > 0 && s[len(s)-1] == '=' {
		s = s[:len(s)-1]
	}
	return s
}

// FollowNew is events.ts followNew: q on handle from NOW — the events already in the index are read once and
// skipped; each later one is handed to on (its name, its record), in log order. closed runs when the host ends
// the stream (the instance stopped). Returns the function that stops following. on is called with the streams'
// lock held: it must not block.
func FollowNew(s Streams, handle string, q index.EventsQuery, on func(name string, rec map[string]any), closed func()) (func(), error) {
	had, err := s.Read(handle, q)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for _, d := range had {
		seen[d.ID] = true
	}
	return s.Subscribe(handle, q, func(d skevents.Delivered) {
		if !seen[d.ID] {
			on(d.Event, Record(d))
		}
	}, func() {
		if closed != nil {
			closed()
		}
	})
}

// Latest is events.ts latest: the latest event under exactly name on handle, its record; ok false when there is none.
func Latest(s Streams, handle, name string) (map[string]any, bool, error) {
	rows, err := s.Read(handle, index.EventsQuery{Name: name, Latest: true})
	if err != nil || len(rows) == 0 {
		return nil, false, err
	}
	return Record(rows[len(rows)-1]), true, nil
}
