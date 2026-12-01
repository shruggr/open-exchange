package exchange

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"

	"github.com/shruggr/skein/host-go/cbor"
	"github.com/shruggr/skein/host-go/compose"
	"github.com/shruggr/skein/host-go/front"
	"github.com/shruggr/skein/host-go/machine"
	"github.com/shruggr/skein/host-go/signed"
)

// RootRequest is exchange.ts rootRequest: root's request to handle's row at path — a `signed` request, signed by
// the host's key (root on every instance it made), body dag-cbor body — handed to the instance in process
// (host.MessageLocal). → the answer; an error on a refusal (*door.Refused) or a handler's answer of status ≥ 400.
func (x *Exchange) RootRequest(handle, path string, body map[string]any) (machine.Answer, error) {
	row, ok := x.o.Host.Row(handle)
	if !ok || row.Identity == nil || *row.Identity == "" {
		return machine.Answer{}, fmt.Errorf("no instance %s", handle)
	}
	recipient, err := hex.DecodeString(*row.Identity)
	if err != nil {
		return machine.Answer{}, err
	}
	rec, err := signed.Request(x.o.HostWallet, recipient, signed.Payload("POST", path, body, "", nil), nil, x.o.Rand)
	if err != nil {
		return machine.Answer{}, err
	}
	b, err := cbor.Encode(rec)
	if err != nil {
		return machine.Answer{}, err
	}
	_, ans, err := x.o.Host.MessageLocal(handle, b)
	return ans, err
}

// Holders is exchange.ts holders: the keys (hex) holding role on an instance (its head `grants`).
func (x *Exchange) Holders(handle, role string) ([]string, error) {
	l, err := x.o.Host.Hydrate(handle)
	if err != nil {
		return nil, err
	}
	root, err := l.Machine.Head("grants")
	if err != nil || root == nil {
		return nil, err
	}
	v, ok, err := l.Machine.Get(root)
	if err != nil || !ok {
		return nil, err
	}
	g, _ := v.(map[string]any)
	roles, _ := g["roles"].(map[string]any)
	keys, _ := roles[role].([]any)
	out := []string{}
	for _, k := range keys {
		if b, ok := k.([]byte); ok {
			out = append(out, hex.EncodeToString(b))
		}
	}
	return out, nil
}

// swapRead is exchange.ts swapRead: a read of swap's (GET /@swap/amm/<path>), in process (the front's Dispatch,
// the same handler the router's port serves), its JSON answer.
func (x *Exchange) swapRead(path string) (any, error) {
	r, err := x.Dispatch("GET", "/@"+Swap+"/"+SwapApp+"/"+path)
	if err != nil {
		return nil, err
	}
	if r.Status != 200 {
		return nil, fmt.Errorf("GET /@%s/%s/%s: %d", Swap, SwapApp, path, r.Status)
	}
	var v any
	if err := json.Unmarshal(r.Body, &v); err != nil {
		return nil, err
	}
	return v, nil
}

// Dispatch is the router's dispatch of a request with no body at the host's own origin (Router.dispatch, in process).
func (x *Exchange) Dispatch(method, target string) (front.Response, error) {
	return Dispatch(x.o.Host, method, target)
}

// Dispatch is a request with no body at h's own origin, in process: `${r.origin()}${target}` through the front.
func Dispatch(h *compose.Host, method, target string) (front.Response, error) {
	o, err := url.Parse(h.Origin())
	if err != nil {
		return front.Response{}, err
	}
	u, err := front.ParseURL(o.Host, target)
	if err != nil {
		return front.Response{}, err
	}
	return h.Front.Dispatch(context.Background(), front.Request{Method: method, URL: u, Headers: map[string]string{}, Body: []byte{}}, nil), nil
}
