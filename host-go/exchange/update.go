package exchange

import (
	"fmt"
	"sort"
	"time"

	"github.com/shruggr/skein/host-go/cbor"
	"github.com/shruggr/skein/host-go/images"
	"github.com/shruggr/skein/host-go/index"
	"github.com/shruggr/skein/host-go/store"
)

// InstallWait is how long an install waits for the head <app>/app to name the version it sent (exchange.ts: 120 s).
const InstallWait = 120 * time.Second

// SwapVersion is exchange.ts swapVersion: the swap app's version installed in swap (its head amm/app), "" none.
func (x *Exchange) SwapVersion() (string, error) {
	v, _, err := x.installedApp(Swap, SwapApp)
	return v, err
}

// installedApp is exchange.ts installedApp: an instance's installed app (its head <app>/app's record): its version
// ("" none) and whether there is one.
func (x *Exchange) installedApp(handle, app string) (string, bool, error) {
	l, err := x.o.Host.Hydrate(handle)
	if err != nil {
		return "", false, err
	}
	c, err := l.Machine.Head(images.AppHead(app))
	if err != nil || c == nil {
		return "", false, err
	}
	v, ok, err := l.Machine.Get(c)
	if err != nil || !ok {
		return "", false, err
	}
	m, _ := v.(map[string]any)
	s, _ := m["version"].(string)
	return s, true, nil
}

// UpdateSwap is exchange.ts updateSwap: the packaged swap app (Options.SwapApp: the embedded swap image's apps/swap)
// into swap when its version differs from the installed one — planned as `skein install` plans (images.PlanInstall:
// objects, the head amm/app, the rows, the grants) over swap's store, each request sent as root's (the host's key).
// Queued; said.
func (x *Exchange) UpdateSwap() {
	x.enqueue("swap pages", func() error {
		row, ok := x.o.Host.Row(Swap)
		if !ok || row.Status != "enabled" {
			return nil
		}
		want := x.o.SwapApp.Checked.Version()
		have, had, err := x.installedApp(Swap, SwapApp)
		if err != nil {
			return err
		}
		if had && have == want {
			x.say("swap: pages at " + want + " (the package's)")
			return nil
		}
		from := have
		if !had || have == "" {
			from = "none" // exchange.ts: `have ?? "none"`
		}
		roots, err := x.Holders(Swap, "root")
		if err != nil {
			return err
		}
		if !contains(roots, x.o.HostKey) {
			x.say("swap: WARNING: the package's pages are " + want + ", " + Swap + " runs " + from + ", and the host's key is not root on " + Swap + " (an install made by open-exchange 0.3.0–0.4.5): not updated")
			return nil
		}
		n, err := x.installTree(Swap, SwapApp, x.o.SwapApp, want)
		if err != nil {
			return err
		}
		x.say(fmt.Sprintf("swap: pages updated to %s (from %s; %d requests as root)", want, from, n))
		return nil
	})
}

// installTree is exchange.ts installTree: an app's tree into an instance in place, planned over the instance's
// store (read only) as `skein install` plans, each request sent as root's (the host's key); then until the head
// <app>/app names want (InstallWait). → the requests sent.
func (x *Exchange) installTree(handle, app string, tree *images.AppTree, want string) (int, error) {
	v, err := x.view(handle)
	if err != nil {
		return 0, err
	}
	plan, err := images.PlanInstall(tree, v, x.o.Modules)
	if err != nil {
		return 0, err
	}
	reqs, err := images.InstallRequests(plan)
	if err != nil {
		return 0, err
	}
	for _, q := range reqs {
		body, err := cbor.Decode(q.Body)
		if err != nil {
			return 0, err
		}
		if _, err := x.RootRequest(handle, q.Path, body); err != nil {
			return 0, err
		}
	}
	for end := time.Now().Add(InstallWait); ; {
		if l, err := x.o.Host.Hydrate(handle); err == nil {
			_ = l.Machine.Idle()
		}
		if got, _, err := x.installedApp(handle, app); err == nil && got == want {
			break
		}
		if time.Now().After(end) {
			return 0, fmt.Errorf("%s: %s/app is not %s 120 s after the install (%d requests sent; its log says why)", handle, app, want, len(reqs))
		}
		time.Sleep(200 * time.Millisecond)
	}
	return len(reqs), nil
}

// view is install.ts instanceView over the instance's set, read only: its store, identity, heads (by name) and its
// route table now.
func (x *Exchange) view(handle string) (*images.View, error) {
	l, err := x.o.Host.Hydrate(handle)
	if err != nil {
		return nil, err
	}
	set, err := x.o.Host.Store.Set(handle, true)
	if err != nil {
		return nil, err
	}
	hs, err := index.Open(set).Heads()
	if err != nil {
		return nil, err
	}
	heads := make([]images.Head, 0, len(hs))
	for name, root := range hs {
		heads = append(heads, images.Head{Name: name, Root: root})
	}
	sort.Slice(heads, func(i, j int) bool { return heads[i].Name < heads[j].Name })
	_, rows, err := l.Machine.Routes()
	if err != nil {
		return nil, err
	}
	dispatch := make([]images.Row, 0, len(rows))
	for _, r := range rows {
		dispatch = append(dispatch, images.Row(r))
	}
	return &images.View{Store: setView{set}, Identity: l.Identity, Heads: heads, Dispatch: dispatch}, nil
}

// setView: a store set as what a plan reads (images.ViewStore): an absent block is an error from Bytes.
type setView struct{ s store.Set }

func (v setView) Bytes(c []byte) ([]byte, error) {
	b, ok, err := v.s.Get(c)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("missing %s", cbor.CID(c))
	}
	return b, nil
}

func (v setView) Has(c []byte) (bool, error) { return v.s.Has(c) }
