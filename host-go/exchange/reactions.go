package exchange

import (
	"encoding/hex"
	"encoding/json"
	"strings"
)

func contains(xs []string, x string) bool {
	for _, y := range xs {
		if y == x {
			return true
		}
	}
	return false
}

// jsonText is JSON.stringify of a value as the TypeScript host writes it in its lines.
func jsonText(v any) string {
	if v == nil {
		return "undefined"
	}
	b, err := json.Marshal(v)
	if err != nil {
		return "undefined"
	}
	return string(b)
}

// Claimed is exchange.ts claimed: swap's claim — the claimant granted amm.admin on swap (root's request to
// /kernel/grant, signed by the host's key), unless it holds it already or the host's key is not root on swap.
func (x *Exchange) Claimed(rec map[string]any) error {
	s, _ := rec["claimant"].(string)
	k := strings.ToLower(s)
	if !reKey.MatchString(k) {
		x.say("claimed: " + jsonText(rec["claimant"]) + " is not an identity key: ignored")
		return nil
	}
	admins, err := x.Holders(Swap, AdminRole)
	if err != nil {
		return err
	}
	if contains(admins, k) {
		x.say("claimed: " + k[:8] + "… holds " + AdminRole + " on " + Swap + " already")
		return nil
	}
	roots, err := x.Holders(Swap, "root")
	if err != nil {
		return err
	}
	if !contains(roots, x.o.HostKey) {
		x.say("claimed: " + k[:8] + "… claimed " + Swap + ", but the host's key is not root on " + Swap + " (an install made by 0.3.0–0.4.5): " + AdminRole + " NOT granted")
		return nil
	}
	principal, _ := hex.DecodeString(k)
	if _, err := x.RootRequest(Swap, GrantPath, map[string]any{"op": "add", "role": AdminRole, "principal": principal}); err != nil {
		return err
	}
	x.say("claimed: " + AdminRole + " on " + Swap + " granted to " + k)
	return nil
}

// Discovery is exchange.ts discovery: the instance discovery started (routed by tm_color and ls_color) or stopped.
func (x *Exchange) Discovery(on bool) error {
	verb, state, done := "off", "stopped", "stopped"
	if on {
		verb, state, done = "on", "running", "started"
	}
	row, ok := x.o.Host.Row(Discovery)
	if !ok {
		x.say("discovery-" + verb + ": no instance " + Discovery + " (the first run makes it)")
		return nil
	}
	if on == (row.Status == "enabled") {
		x.say("discovery-" + verb + ": " + state + " already")
		return nil
	}
	if on {
		if _, err := x.o.Host.StartInstance(Discovery, DiscoveryTopics); err != nil {
			return err
		}
	} else if err := x.o.Host.StopInstance(Discovery); err != nil {
		return err
	}
	x.say("discovery-" + verb + ": " + Discovery + " " + done)
	return nil
}
