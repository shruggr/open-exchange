package pools_test

// mergeStats and changeBps against the TypeScript (testdata/reads/price.json, made by fixtures/reads-vectors.ts
// running host/pools.ts unchanged): the JSON of each answer byte for byte, the engine's throw by its message.

import (
	"math/big"
	"testing"

	"github.com/shruggr/open-exchange/host-go/events"
	"github.com/shruggr/open-exchange/host-go/pools"
)

func priceOfJSON(t *testing.T, s *string) *pools.Price {
	if s == nil {
		return nil
	}
	v, err := events.Parse(*s, events.Big)
	if err != nil {
		t.Fatal(err)
	}
	o := v.(*events.Obj)
	toBig := func(x any) *big.Int {
		switch n := x.(type) {
		case *big.Int:
			return n
		case float64:
			b, _ := new(big.Float).SetFloat64(n).Int(nil)
			return b
		}
		t.Fatalf("not a number: %v", x)
		return nil
	}
	return &pools.Price{Sats: toBig(o.Value("sats")), Tokens: toBig(o.Value("tokens"))}
}

func TestMergeStatsAndChangeBpsEqualTypeScript(t *testing.T) {
	v := loadPrice(t)
	for _, c := range v.Merge {
		row, err := events.Parse(c.Row, events.Big)
		if err != nil {
			t.Fatal(err)
		}
		pl, err := events.Parse(c.Pools, events.Big)
		if err != nil {
			t.Fatal(err)
		}
		got, err := pools.MergeStats(row.(*events.Obj), pl.([]any), priceOfJSON(t, c.Then1h), priceOfJSON(t, c.Then24h))
		switch {
		case c.Error != nil:
			if err == nil || err.Error() != *c.Error {
				t.Errorf("%s: error %v, want %q", c.Name, err, *c.Error)
			}
		case err != nil:
			t.Errorf("%s: %v", c.Name, err)
		case events.Stringify(got) != *c.Value:
			t.Errorf("%s:\n go: %s\n ts: %s", c.Name, events.Stringify(got), *c.Value)
		}
	}
	for _, c := range v.Changes {
		got := pools.ChangeBps(pools.Price{Sats: bi(c.Then[0]), Tokens: bi(c.Then[1])}, pools.Price{Sats: bi(c.Now[0]), Tokens: bi(c.Now[1])})
		if got.String() != c.Bps {
			t.Errorf("changeBps %v → %v: %s, want %s", c.Then, c.Now, got, c.Bps)
		}
	}
	t.Logf("%d mergeStats, %d changeBps equal", len(v.Merge), len(v.Changes))
}
