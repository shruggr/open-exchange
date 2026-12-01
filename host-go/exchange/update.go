package exchange

// SwapVersion is exchange.ts swapVersion: the swap app's version installed in swap (its head amm/app), "" none.
func (x *Exchange) SwapVersion() (string, error) {
	l, err := x.o.Host.Hydrate(Swap)
	if err != nil {
		return "", err
	}
	c, err := l.Machine.Head(SwapApp + "/app")
	if err != nil || c == nil {
		return "", err
	}
	v, ok, err := l.Machine.Get(c)
	if err != nil || !ok {
		return "", err
	}
	m, _ := v.(map[string]any)
	s, _ := m["version"].(string)
	return s, nil
}

// UpdateSwap is exchange.ts updateSwap: the packaged swap app (the embedded swap image's apps/swap) against the one
// installed in swap; queued, logged. Equal: said. Different: the install (planned as `skein install` plans, each
// request root's) is OX2's — until then said and not installed.
func (x *Exchange) UpdateSwap() {
	x.enqueue("swap pages", func() error {
		row, ok := x.o.Host.Row(Swap)
		if !ok || row.Status != "enabled" {
			return nil
		}
		want := x.o.SwapAppVersion
		have, err := x.SwapVersion()
		if err != nil {
			return err
		}
		if have == want {
			x.say("swap: pages at " + want + " (the package's)")
			return nil
		}
		roots, err := x.Holders(Swap, "root")
		if err != nil {
			return err
		}
		if have == "" {
			have = "none"
		}
		if !contains(roots, x.o.HostKey) {
			x.say("swap: WARNING: the package's pages are " + want + ", " + Swap + " runs " + have + ", and the host's key is not root on " + Swap + " (an install made by open-exchange 0.3.0–0.4.5): not updated")
			return nil
		}
		x.say("swap: the package's pages are " + want + ", " + Swap + " runs " + have + ": not updated (the swap app's install is not in this build: OX2)")
		return nil
	})
}
