// Package testops is Open Exchange's own test-only control ops (plan-go-host-g3-g5.md I.19: "Open Exchange adds (its
// own `Ops`)"), beside the host's, on $SKEIN_HOME/host.sock — passed as compose.Config.Ops, so served ONLY when the
// settings say SKEIN_TEST_CONTROL=on (compose registers no op otherwise). One JSON line each way:
//
//	{"op": "idle"}  →  {"ok": true}     the exchange's queued reactions run (Exchange.Idle), then host.Settled
//	{"op": "folds-ensure", "tokenId": "<id>"}  →  {"ok": true}   (Folds) the token instance's amm/hop events followed
//	                                    into the analytics store, caught up (pools.ts folds.ensure)
//
// What ox-accept reaches in the TypeScript host's process as x.exchange.idle(), r.settled(), kernel.idle(),
// x.pools.folds.ensure(id).
package testops

import (
	"context"
	"fmt"

	"github.com/shruggr/skein/host-go/compose"
	"github.com/shruggr/skein/host-go/control"

	"github.com/shruggr/open-exchange/host-go/exchange"
	"github.com/shruggr/open-exchange/host-go/pools"
)

// Names are the ops this package answers.
var Names = []string{"idle", "folds-ensure"}

// Ops is the control.Ops of an Open Exchange host: its own ops over x and h; any other op is control.ErrUnknownOp
// (so the host's own test ops, and the refusal of an unknown op, are compose's).
func Ops(h *compose.Host, x *exchange.Exchange) control.Ops {
	return func(op string, line map[string]any) (any, error) {
		switch op {
		case "idle":
			for k := range line {
				if k != "op" {
					return nil, fmt.Errorf("%s: no field %s", op, k)
				}
			}
			ctx := context.Background()
			if err := x.Idle(ctx); err != nil {
				return nil, err
			}
			if err := h.Settled(ctx); err != nil {
				return nil, err
			}
			// A reaction a step handed over while settling runs too (exchange.ts: idle after settled).
			return nil, x.Idle(ctx)
		}
		return nil, control.ErrUnknownOp
	}
}

// Folds is the reads' op beside ops (OX4): folds-ensure over p's folds; any other op is ops'.
func Folds(ops control.Ops, p *pools.Pools) control.Ops {
	return func(op string, line map[string]any) (any, error) {
		if op != "folds-ensure" {
			return ops(op, line)
		}
		for k := range line {
			if k != "op" && k != "tokenId" {
				return nil, fmt.Errorf("%s: no field %s", op, k)
			}
		}
		id, _ := line["tokenId"].(string)
		if id == "" {
			return nil, fmt.Errorf("%s: want tokenId", op)
		}
		return nil, p.Folds.Ensure(id)
	}
}
