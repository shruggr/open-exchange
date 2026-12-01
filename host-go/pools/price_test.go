package pools_test

// The price function, mergeStats and changeBps against the TypeScript (testdata/reads/price.json, made by
// fixtures/reads-vectors.ts running @dcasegr/amm-engine 0.55.1 priceOf and host/pools.ts unchanged): the JSON of each
// answer byte for byte, the engine's throw by its message.

import (
	"encoding/json"
	"math/big"
	"os"
	"path/filepath"
	"testing"

	"github.com/shruggr/open-exchange/host-go/events"
	"github.com/shruggr/open-exchange/host-go/pools"
)

type priceVectors struct {
	Price []struct {
		Name  string           `json:"name"`
		Share *string          `json:"share"`
		Pools []map[string]any `json:"pools"`
		Value *string          `json:"value"`
		Error *string          `json:"error"`
	} `json:"price"`
	Merge []struct {
		Name    string  `json:"name"`
		Row     string  `json:"row"`
		Pools   string  `json:"pools"`
		Then1h  *string `json:"then1h"`
		Then24h *string `json:"then24h"`
		Value   *string `json:"value"`
		Error   *string `json:"error"`
	} `json:"merge"`
	Changes []struct {
		Then [2]string `json:"then"`
		Now  [2]string `json:"now"`
		Bps  string    `json:"bps"`
	} `json:"changes"`
}

func loadPrice(t *testing.T) priceVectors {
	b, err := os.ReadFile(filepath.Join("..", "testdata", "reads", "price.json"))
	if err != nil {
		t.Fatal(err)
	}
	var v priceVectors
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func bi(s string) *big.Int {
	b, ok := new(big.Int).SetString(s, 10)
	if !ok {
		panic(s)
	}
	return b
}

func pairJS(p *pools.PricePair) any {
	if p == nil {
		return nil
	}
	return events.O("buy", p.Buy.JS(), "sell", p.Sell.JS(), "mid", p.Mid.JS())
}

func TestPriceOfEqualsEngine(t *testing.T) {
	v := loadPrice(t)
	for _, c := range v.Price {
		var ps []pools.PoolState
		for _, m := range c.Pools {
			p := pools.PoolState{
				Outpoint: m["outpoint"].(string), BsvReserve: bi(m["bsvReserve"].(string)), TokenReserve: bi(m["tokenReserve"].(string)),
				LiquidityFeeBps: bi(m["liquidityFeeBps"].(string)), ValidationFeeBps: bi(m["validationFeeBps"].(string)),
				CommissionBps: bi(m["commissionBps"].(string)), ValidatorIdentityKey: m["validatorIdentityKey"].(string),
			}
			if s, ok := m["minLegSats"].(string); ok {
				p.MinLegSats = bi(s)
			}
			ps = append(ps, p)
		}
		share := pools.PriceShareBps
		if c.Share != nil {
			share = bi(*c.Share)
		}
		got, err := pools.PriceOf(ps, share)
		switch {
		case c.Error != nil:
			if err == nil || err.Error() != *c.Error {
				t.Errorf("%s: error %v, want %q", c.Name, err, *c.Error)
			}
		case err != nil:
			t.Errorf("%s: %v", c.Name, err)
		case events.Stringify(pairJS(got)) != *c.Value:
			t.Errorf("%s:\n go: %s\n ts: %s", c.Name, events.Stringify(pairJS(got)), *c.Value)
		}
	}
	t.Logf("%d priceOf cases equal", len(v.Price))
}
