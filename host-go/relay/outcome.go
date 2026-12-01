package relay

// The call to the validator and its answer (relay.ts carry, http, answerOf, outcome): plain HTTP to the validator's
// node — a peer over a direct connection (Host.Fetch: the token instance's node sending), or this host's own node in
// process (Host.Dispatch: the same handler the HTTP listener serves). A LOST ANSWER (the call broke, not by the page;
// plan-ox-port-answers Q4, David 2026-11-30: "read the outcome; no fresh nonce") is recovered by a READ of the
// validator's outcome by the swap's id: 200 → the reply it holds, nothing sent again; 404 (it never took the request) →
// the same request sent ONCE more; anything else, or the read itself breaking → `unreachable`. A failed request to a
// peer is an ordinary error, never fatal.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/shruggr/skein/host-go/cbor"
)

// sent is an HTTP request to the validator's node: the path as sent (with its query), headers, body (nil: none).
type sent struct {
	Method, Path string
	Headers      map[string]string
	Body         []byte
}

// got is its answer: status, content type, body bytes.
type got struct {
	Status int
	Type   string
	Body   []byte
}

// errCancelled: the page's request closed before the call was made.
var errCancelled = errors.New("the call was cancelled: the page's request closed")

// carry is relay.ts carry (step 3): the request sent, its answer read; the call broke → the outcome read. → the reply,
// or why it is unreachable.
func (r *Relay) carry(ctx context.Context, tokenID, peerID string, local bool, request sent, id []byte) (map[string]any, string, error) {
	for sends := 1; ; sends++ {
		var g got
		var err error
		if ctx.Err() != nil {
			err = errCancelled
		} else {
			g, err = r.send(ctx, tokenID, peerID, local, request)
		}
		if err != nil {
			why := err.Error()
			if ctx.Err() != nil {
				if strings.Contains(why, "cancelled") {
					return nil, why, nil
				}
				return nil, "the call was cancelled: the page's request closed (" + why + ")", nil
			}
			// The answer lost (or the request never written): READ what the validator holds for this swap.
			reply, unknown, unreachable := r.outcome(ctx, tokenID, peerID, local, id)
			if reply != nil {
				r.log(fmt.Sprintf("%s: the validator's answer was lost (%s): read by its outcome", tokenID, why))
				return reply, "", nil
			}
			if unknown && sends < 2 {
				r.log(fmt.Sprintf("%s: the validator's answer was lost (%s); its outcome unknown (404): sent once more", tokenID, why))
				continue
			}
			if unknown {
				return nil, why + " (the outcome read: unknown)", nil
			}
			return nil, why + " (the outcome read: " + unreachable + ")", nil
		}
		reply, _, detail := r.answerOf(g)
		if reply != nil {
			return reply, "", nil
		}
		return nil, detail, nil
	}
}

// send is relay.ts http: one HTTP request to the validator's node — a peer over the direct connection, or this
// host's own node in process. A broken call (the dial refused, the connection reset, the body cut) is the error.
func (r *Relay) send(ctx context.Context, tokenID, peerID string, local bool, q sent) (got, error) {
	if local {
		a, err := r.h.Dispatch(ctx, q.Method, q.Path, q.Headers, q.Body)
		if err != nil {
			return got{}, err
		}
		return got{Status: a.Status, Type: a.Headers["content-type"], Body: a.Body}, nil
	}
	var body io.Reader
	if q.Body != nil {
		body = bytes.NewReader(q.Body)
	}
	req, err := http.NewRequestWithContext(ctx, q.Method, q.Path, body)
	if err != nil {
		return got{}, err
	}
	for k, v := range q.Headers {
		req.Header.Set(k, v)
	}
	res, err := r.h.Fetch(ctx, tokenID, peerID, req)
	if err != nil {
		return got{}, err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		return got{}, err
	}
	return got{Status: res.StatusCode, Type: res.Header.Get("content-type"), Body: b}, nil
}

// answerOf is relay.ts answerOf: the validator's reply (status 200, body dag-cbor {ok, …}), or why not (a refusal:
// JSON {status, code, description}) — its status and detail.
func (r *Relay) answerOf(g got) (map[string]any, int, string) {
	if g.Status == 200 {
		if v, err := cbor.Decode(g.Body); err == nil {
			if m, ok := v.(map[string]any); ok {
				if _, ok := m["ok"].(bool); ok {
					return m, 200, ""
				}
			}
		}
		return nil, 200, "the validator's answer has no ok"
	}
	code, description, hasDescription := refusalOf(g.Body)
	detail := fmt.Sprintf("the validator's host: %d", g.Status)
	if code != "" {
		detail += " " + code
	}
	if hasDescription {
		detail += ": " + description
	}
	return nil, g.Status, detail
}

// outcome is relay.ts outcome: the validator's outcome for the swap with id (GET
// /@<tokenId>/amm/validator/outcome?swap=<hex>, plain HTTP, the same node) — its reply, unknown (404), or why it is
// unreachable.
func (r *Relay) outcome(ctx context.Context, tokenID, peerID string, local bool, id []byte) (map[string]any, bool, string) {
	g, err := r.send(ctx, tokenID, peerID, local, sent{Method: "GET", Path: "/@" + tokenID + OutcomePath + "?swap=" + hexOf(id), Headers: map[string]string{}})
	if err != nil {
		return nil, false, err.Error()
	}
	reply, status, detail := r.answerOf(g)
	if reply != nil {
		return reply, false, ""
	}
	if status == 404 {
		return nil, true, ""
	}
	return nil, false, detail
}

// refusalOf: a JSON refusal's code and description (JSON.parse over TextDecoder; each only when a string).
func refusalOf(body []byte) (code, description string, hasDescription bool) {
	v, ok := parseJSON(body)
	if !ok {
		return "", "", false
	}
	m, _ := v.(map[string]any)
	code, _ = m["code"].(string)
	description, hasDescription = m["description"].(string)
	return code, description, hasDescription
}

// parseJSON is JSON.parse(new TextDecoder().decode(b)).
func parseJSON(b []byte) (any, bool) {
	b = bytes.TrimPrefix(b, []byte{0xef, 0xbb, 0xbf})
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		return nil, false
	}
	return v, true
}
