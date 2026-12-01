package exchange

import "fmt"

// Reconcile is exchange.ts reconcile, queued like the events: at start, the instance table rebuilt from swap's
// heads. Built here: /amm/discovery (on → discovery running, else stopped) and /amm/admin (swap's claimant holds
// amm.admin: the grant may have been lost between the claim and the reaction). The token half (/amm/tokens:
// enabled → running and fed, disabled → stopped) is OX2's: its tokens are counted and said, not acted on.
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
		if enabled+disabled > 0 {
			x.say(fmt.Sprintf("reconcile: %d enabled, %d disabled tokens on swap NOT reconciled (the token instances are not in this build: OX2)", enabled, disabled))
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
