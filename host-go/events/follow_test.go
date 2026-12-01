package events

import (
	"bytes"
	"encoding/json"
	"testing"

	skevents "github.com/shruggr/skein/host-go/events"
)

// TestRecord: events.ts record — a link its CID text, bytes a []byte, integers past 2^53 kept whole, not an object → {}.
func TestRecord(t *testing.T) {
	r := Record(skevents.Delivered{Data: `{"claimant":"02ab","on":true,"n":12,"big":123456789012345678901,"f":1.5,"tree":{"/":"bafyabc"},"beef":{"/":{"bytes":"AQID"}},"l":[{"/":"bafyx"}]}`})
	if r["claimant"] != "02ab" || r["on"] != true || r["n"] != int64(12) || r["big"] != json.Number("123456789012345678901") || r["f"] != 1.5 || r["tree"] != "bafyabc" {
		t.Fatalf("%#v", r)
	}
	if b, ok := r["beef"].([]byte); !ok || !bytes.Equal(b, []byte{1, 2, 3}) {
		t.Fatalf("beef %#v", r["beef"])
	}
	if l, _ := r["l"].([]any); len(l) != 1 || l[0] != "bafyx" {
		t.Fatalf("l %#v", r["l"])
	}
	for _, d := range []string{`[1]`, `"x"`, `nope`} {
		if r := Record(skevents.Delivered{Data: d}); len(r) != 0 {
			t.Fatalf("%s → %#v", d, r)
		}
	}
}
