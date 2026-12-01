package exchange

import (
	"fmt"

	"github.com/shruggr/open-exchange/host-go/events"
)

// Reconcile is exchange.ts reconcile, queued like the events: at start, the instance table rebuilt from swap's
// heads — /amm/tokens (enabled → running, its deploy fed if it has no instance yet: the BEEF from swap's latest
// `amm/token/<tokenId>` event, read from swap's event index; disabled → stopped), /amm/discovery (on → running,
// else stopped) and /amm/admin (swap's claimant holds amm.admin: the grant may have been lost between the claim and
// the reaction). Creates nothing that exists. A token-terms event is not replayed: the token instance keeps its own
// amm/terms across restarts.
func (x *Exchange) Reconcile() {
	x.enqueue("reconcile", func() error {
		row, ok := x.o.Host.Row(Swap)
		if !ok || row.Status != "enabled" {
			x.say("reconcile: no enabled instance " + Swap + " (the first run makes it): nothing to reconcile")
			return nil
		}
		tv, err := x.swapRead("tokens")
		if err != nil {
			return err
		}
		tokens, _ := tv.([]any)
		enabled, disabled := 0, 0
		for _, t := range tokens {
			m, _ := t.(map[string]any)
			switch m["status"] {
			case "enabled":
				enabled++
			case "disabled":
				disabled++
			}
		}
		for _, t := range tokens {
			m, _ := t.(map[string]any)
			id, _ := m["tokenId"].(string)
			if !reTokenID.MatchString(id) {
				continue
			}
			r, has := x.o.Host.Row(id)
			switch m["status"] {
			case "enabled":
				if has && r.Status == "enabled" {
					held, err := x.hasToken(id)
					if err != nil {
						return err
					}
					if held {
						continue
					}
				}
				rec := map[string]any{}
				if ev, ok, err := events.Latest(x.o.Host.Streams, Swap, TokenEvent+id); err == nil && ok && ev["state"] == "enabled" {
					rec = ev
				}
				rec["tokenId"] = id
				if err := x.TokenEnabled(rec); err != nil {
					x.say("reconcile " + id + ": " + err.Error())
				}
			case "disabled":
				if has && r.Status == "enabled" {
					if err := x.TokenDisabled(map[string]any{"tokenId": id}); err != nil {
						return err
					}
				}
			}
		}
		dv, err := x.swapRead("discovery")
		if err != nil {
			return err
		}
		d, _ := dv.(map[string]any)
		on := d["on"] == true
		if err := x.Discovery(on); err != nil {
			return err
		}
		// swap's claimant holds amm.admin (the grant may have been lost between the claim and the reaction).
		if av, err := x.swapRead("admin"); err == nil {
			a, _ := av.(map[string]any)
			if c, ok := a["claimant"].(string); ok && c != "" {
				if err := x.Claimed(map[string]any{"claimant": c}); err != nil {
					return err
				}
			}
		}
		state := "off"
		if on {
			state = "on"
		}
		x.say(fmt.Sprintf("reconcile: %d enabled, %d disabled on swap; discovery %s", enabled, disabled, state))
		return nil
	})
}
