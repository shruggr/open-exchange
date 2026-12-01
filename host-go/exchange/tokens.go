package exchange

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"time"

	"github.com/shruggr/skein/host-go/cbor"
	"github.com/shruggr/skein/host-go/door"
	"github.com/shruggr/skein/host-go/host"
)

// The token instance's rows the host speaks to (skein-amm next): the deploy event, the sync row, root's terms and
// market (exchange.ts DEPLOY_EVENT, SYNC_PATH, VALIDATOR_PATH, MARKET_PATH).
const (
	DeployEvent   = "amm/deploy"
	SyncPath      = "/amm/sync"
	ValidatorPath = "/amm/validator"
	MarketPath    = "/amm/market"
)

var reTokenID = regexp.MustCompile(`^[0-9a-f]{64}_[0-9]+$`)

// TokenTopics are a token instance's overlay names (exchange.ts tokenTopics): one instance, one topic, and its two
// lookups.
func TokenTopics(id string) []string {
	return []string{"tm_color_" + id, "ls_color_" + id, "ls_amm_" + id}
}

// tokenID: rec.tokenId when it is a token id (exchange.ts: a string matching TOKEN_ID), else "".
func tokenID(rec map[string]any) string {
	id, _ := rec["tokenId"].(string)
	if !reTokenID.MatchString(id) {
		return ""
	}
	return id
}

// jsText is a value as a JavaScript template literal writes it (`${v}`): a string itself, a number as JavaScript
// prints it, absent "undefined", null "null".
func jsText(v any, present bool) string {
	if !present {
		return "undefined"
	}
	switch x := v.(type) {
	case nil:
		return "null"
	case string:
		return x
	case bool:
		return strconv.FormatBool(x)
	}
	return string(door.Stringify(v))
}

// truthy is a JavaScript value's truthiness, for the values an event's record holds.
func truthy(v any, present bool) bool {
	if !present {
		return false
	}
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case string:
		return x != ""
	case int64:
		return x != 0
	case float64:
		return x != 0 && x == x
	}
	return true
}

// isObject: `v && typeof v === "object"` for a record's value (a map or a list).
func isObject(v any) bool {
	switch v.(type) {
	case map[string]any, []any:
		return true
	}
	return false
}

// TokenEnabled is exchange.ts tokenEnabled: swap's amm/token/<tokenId> {state: enabled, tokenId, beef?, terms?,
// market?}. No instance <tokenId>: one from the image `token`, born owned by the host's key, routed by its three
// names, created DISABLED; its deploy fed in (feedDeploy); refused → left disabled; else started, then the terms
// and the market as root's requests. An instance there already: started if stopped, its deploy fed in if it has no
// token yet.
func (x *Exchange) TokenEnabled(rec map[string]any) error {
	id := tokenID(rec)
	if id == "" {
		x.say("token-enabled: " + jsonText(rec["tokenId"]) + " is not a token id: ignored")
		return nil
	}
	beef, _ := rec["beef"].([]byte)
	if row, ok := x.o.Host.Row(id); ok {
		if row.Status != "enabled" {
			if err := x.start(id, TokenTopics(id)); err != nil {
				return err
			}
		}
		// An instance with no token yet (its deploy refused before, or never fed): fed now.
		has, err := x.hasToken(id)
		if err != nil {
			return err
		}
		if !has {
			if beef == nil {
				x.say(id + ": running, no token, and no BEEF to feed it")
				return nil
			}
			fed, err := x.feedDeploy(id, beef)
			if err != nil {
				return err
			}
			if !fed {
				return x.stop(id)
			}
			return x.terms(id, rec)
		}
		how := "started"
		if row.Status == "enabled" {
			how = "was running"
		}
		x.say(id + ": token-enabled: its instance runs (" + how + ")")
		return nil
	}
	if beef == nil {
		x.say("token-enabled " + id + ": no BEEF: not created")
		return nil
	}
	t0 := time.Now()
	publish := false
	if _, _, _, err := x.o.Host.CreateInstance(id, x.o.HostKey, host.CreateOptions{Image: TokenImage, Owned: true, Publish: &publish, Topics: TokenTopics(id)}); err != nil {
		return err
	}
	fed, err := x.feedDeploy(id, beef)
	if err != nil {
		return err
	}
	if !fed {
		// skein has no instance removal: left DISABLED; an enable with a good BEEF feeds it.
		if err := x.stop(id); err != nil {
			return err
		}
		x.say(id + ": its deploy refused: the instance left DISABLED (an enable with a good BEEF feeds it)")
		return nil
	}
	if err := x.start(id, TokenTopics(id)); err != nil {
		return err
	}
	if err := x.terms(id, rec); err != nil {
		return err
	}
	x.say(fmt.Sprintf("%s: token-enabled: created from image %s, owned by the host's key, its deploy admitted, published at %s (%d ms)", id, TokenImage, x.o.Host.OriginOf(id), time.Since(t0).Milliseconds()))
	return nil
}

// TokenDisabled is exchange.ts tokenDisabled: swap's amm/token/<tokenId> {state: disabled}: the instance stopped
// (disabled; off its libp2p node). Not removed.
func (x *Exchange) TokenDisabled(rec map[string]any) error {
	id := tokenID(rec)
	if id == "" {
		x.say("token-disabled: " + jsonText(rec["tokenId"]) + " is not a token id: ignored")
		return nil
	}
	row, ok := x.o.Host.Row(id)
	if !ok {
		x.say(id + ": token-disabled: no instance here: nothing to stop")
		return nil
	}
	if row.Status != "enabled" {
		x.say(id + ": token-disabled: stopped already")
		return nil
	}
	if err := x.stop(id); err != nil {
		return err
	}
	x.say(id + ": token-disabled: stopped")
	return nil
}

// TokenTerms is exchange.ts tokenTerms: swap's amm/token-terms/<tokenId> {tokenId, terms}: root's terms for one
// token to its instance (`terms` a map, or null = market only); the instance's amm/terms is the record.
func (x *Exchange) TokenTerms(rec map[string]any) error {
	id := tokenID(rec)
	if id == "" {
		x.say("token-terms: " + jsonText(rec["tokenId"]) + " is not a token id: ignored")
		return nil
	}
	if _, ok := x.o.Host.Row(id); !ok {
		x.say(id + ": token-terms: no instance here: nothing sent")
		return nil
	}
	x.sendTerms(id, rec["terms"]) // `rec.terms ?? null`: absent is nil
	return nil
}

// start is exchange.ts start: the host's startInstance (enabled, routed by topics).
func (x *Exchange) start(handle string, topics []string) error {
	_, err := x.o.Host.StartInstance(handle, topics)
	return err
}

// stop is exchange.ts stop: the host's stopInstance (disabled, its machine stopped, off its libp2p node).
func (x *Exchange) stop(handle string) error { return x.o.Host.StopInstance(handle) }

// hasToken is exchange.ts hasToken: whether the token instance holds its token (its head amm/token).
func (x *Exchange) hasToken(id string) (bool, error) {
	l, err := x.o.Host.Hydrate(id)
	if err != nil {
		return false, err
	}
	c, err := l.Machine.Head("amm/token")
	if err != nil {
		return false, err
	}
	return c != nil, nil
}

// feedDeploy is exchange.ts feedDeploy: the deploy fed in as the event amm/deploy {kind: "deploy", beef} (its row's
// check amm.amm-setup.deployCheck hands the BEEF to the chain app's validate; the chain stage records it before the
// step, which registers the token's topic and lookups), then the same BEEF delivered to the instance's sync row
// /amm/sync so the topic just registered judges it. true: admitted (the delivery's refusal is logged, not fatal:
// 409 ERR_JUDGED is a delivery judged already). false: refused at its check (said).
func (x *Exchange) feedDeploy(id string, beef []byte) (bool, error) {
	e, err := x.o.Host.AdmitEvent(id, DeployEvent, map[string]any{"kind": "deploy", "beef": beef})
	if err != nil {
		why := err.Error()
		var r *door.Refused
		if errors.As(err, &r) {
			why = strconv.Itoa(r.Answer.Status)
			if r.Answer.Code != "" {
				why += " " + r.Answer.Code
			}
			why += ": " + r.Answer.Reason
		}
		x.say(id + ": its deploy refused at its check: " + why)
		return false, nil
	}
	has, err := x.hasToken(id)
	if err != nil {
		return false, err
	}
	written := ", but no amm/token (its log says why)"
	if has {
		written = ", amm/token written"
	}
	s := cbor.CID(e).String()
	if len(s) > 8 {
		s = s[len(s)-8:]
	}
	x.say(id + ": its deploy admitted (event " + s + " in " + DeployEvent + ")" + written)
	d := x.o.Host.SubmitBeef(id, SyncPath, beef)
	if d.Verdict == "accept" || d.Code == "ERR_JUDGED" {
		how := "judged already"
		if d.Verdict == "accept" {
			how = "taken"
		}
		x.say(id + ": its deploy delivered to " + SyncPath + ": " + how)
	} else {
		code := ""
		if d.Code != "" {
			code = " " + d.Code
		}
		x.say(id + ": its deploy's delivery to " + SyncPath + ": " + d.Verdict + code + ": " + d.Reason)
	}
	return true, nil
}

// terms is exchange.ts terms: the defaults the event carried, to a new instance — root's requests (signed by the
// host's key), `terms` to /amm/validator, `market` to /amm/market; each refusal said, not fatal.
func (x *Exchange) terms(id string, rec map[string]any) error {
	if t, ok := rec["terms"]; ok && isObject(t) {
		x.sendTerms(id, t)
	}
	if m, ok := rec["market"]; ok && isObject(m) {
		if _, err := x.RootRequest(id, MarketPath, map[string]any{"fn": "market", "args": m}); err != nil {
			x.say(id + ": market not taken: " + err.Error())
		} else {
			mm, _ := m.(map[string]any)
			v, present := mm["minCommissionBps"]
			x.say(id + ": market minimum " + jsText(v, present) + " sent")
		}
	}
	return nil
}

// sendTerms is exchange.ts sendTerms: root's `terms` (a map, or null = market only) to the token instance's
// /amm/validator, signed by the host's key; said either way.
func (x *Exchange) sendTerms(id string, terms any) {
	if _, err := x.RootRequest(id, ValidatorPath, map[string]any{"fn": "terms", "args": terms}); err != nil {
		x.say(id + ": terms not taken: " + err.Error())
		return
	}
	what := "null (market only)"
	if truthy(terms, true) {
		m, _ := terms.(map[string]any)
		f := func(k string) string { v, ok := m[k]; return jsText(v, ok) }
		what = f("lpFeeBps") + "/" + f("validatorFeeBps") + "/" + f("commissionBps")
		if v, ok := m["minLegSats"]; truthy(v, ok) {
			what += " minimum leg " + jsText(v, ok) + " sats"
		}
	}
	x.say(id + ": terms " + what + " sent")
}
