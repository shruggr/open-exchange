package relay

// The TypeScript relay's own outputs (host-go/fixtures/relay-vectors.ts → testdata/relay-vectors.json), replayed with
// the Go relay and compared byte for byte: the pure functions, @bsv/sdk's readings, and Relay.swap over a stub host in
// relay.test.ts's shape — every request sent (method, path with query, headers, body), every call on the host, every
// log line, and the page's answer (status, headers, body).

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"reflect"
	"sync"
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/shruggr/skein/host-go/wallet"
)

type vAns struct {
	Status int    `json:"status"`
	Type   string `json:"type"`
	Body   string `json:"body"`
	Error  string `json:"error"`
}

type vSent struct {
	Method  string            `json:"method"`
	Path    string            `json:"path"`
	Headers map[string]string `json:"headers"`
	Body    string            `json:"body,omitempty"`
}

type vScenario struct {
	Name        string                     `json:"name"`
	Token       string                     `json:"token"`
	Body        string                     `json:"body"`
	Local       bool                       `json:"local"`
	Answers     []vAns                     `json:"answers"`
	HoldsHere   map[string]json.RawMessage `json:"holdsHere"`
	HoldsStatus int                        `json:"holdsStatus"`
	Taken       struct {
		Taken  *bool  `json:"taken"`
		Reason string `json:"reason"`
		Gone   bool   `json:"gone"`
	} `json:"taken"`
	Submit struct {
		Verdict, Reason, Code string
	} `json:"submit"`
	WalletFails bool `json:"walletFails"`
	Out         struct {
		Status  int               `json:"status"`
		Headers map[string]string `json:"headers"`
		Body    string            `json:"body"`
	} `json:"out"`
	Sent  []vSent  `json:"sent"`
	Calls []string `json:"calls"`
	Logs  []string `json:"logs"`
}

type vectors struct {
	TokenKey string                      `json:"tokenKey"`
	SwapID   []struct{ Swap, ID string } `json:"swapId"`
	Calls    []struct {
		Name, Script string
		Call         *struct{ AmountIn, CommissionPkh string }
	} `json:"calls"`
	Fees []struct {
		Name, Script string
		Fees         *struct{ Lp, Validator, Commission string }
	} `json:"fees"`
	Rule []struct {
		Name, Swap, Ours string
		Refused          *Refusal
	} `json:"rule"`
	Pkh []struct {
		IdentityKey string `json:"identityKey"`
		KeyID       string `json:"keyID"`
		Pkh         string `json:"pkh"`
	} `json:"pkh"`
	Txs []struct {
		Name, Raw, TxID, Error string
		RoundTrips             bool
	} `json:"txs"`
	Beefs []struct {
		Name, Beef, Error string
		Order             []struct {
			TxID     string  `json:"txid"`
			TxIDOnly bool    `json:"txidOnly"`
			Bump     *uint64 `json:"bump"`
		}
	} `json:"beefs"`
	DagJSON []struct{ Cbor, JSON string } `json:"dagJson"`
	Relay   []vScenario                   `json:"relay"`
}

var loadVectors = sync.OnceValues(func() (*vectors, error) {
	b, err := os.ReadFile("../testdata/relay-vectors.json")
	if err != nil {
		return nil, err
	}
	var v vectors
	return &v, json.Unmarshal(b, &v)
})

func vecs(t *testing.T) *vectors {
	t.Helper()
	v, err := loadVectors()
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func tokenWallet(t *testing.T) *wallet.Wallet {
	k, err := ec.PrivateKeyFromHex(vecs(t).TokenKey)
	if err != nil {
		t.Fatal(err)
	}
	return wallet.New(k, wallet.Options{})
}

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// ---------------------------------------------------------------- the pure functions and the readings

func TestVectorsSwapID(t *testing.T) {
	for _, v := range vecs(t).SwapID {
		if got := SwapIDHex(unhex(t, v.Swap)); got != v.ID {
			t.Errorf("SwapID(%s) = %s, TS %s", v.Swap, got, v.ID)
		}
	}
}

func TestVectorsScripts(t *testing.T) {
	v := vecs(t)
	for _, c := range v.Calls {
		got, ok := SwapCallOf(unhex(t, c.Script))
		switch {
		case c.Call == nil && ok:
			t.Errorf("swapCallOf %s: Go reads %v, TS null", c.Name, got)
		case c.Call != nil && (!ok || got.AmountIn.String() != c.Call.AmountIn || hex.EncodeToString(got.CommissionPkh) != c.Call.CommissionPkh):
			t.Errorf("swapCallOf %s: Go %v %v, TS %+v", c.Name, ok, got, *c.Call)
		}
	}
	for _, f := range v.Fees {
		got, ok := PoolFeesOf(unhex(t, f.Script))
		switch {
		case f.Fees == nil && ok:
			t.Errorf("poolFeesOf %s: Go reads %v, TS null", f.Name, got)
		case f.Fees != nil && (!ok || got.LpFeeBps.String() != f.Fees.Lp || got.ValidatorFeeBps.String() != f.Fees.Validator || got.CommissionBps.String() != f.Fees.Commission):
			t.Errorf("poolFeesOf %s: Go %v %v, TS %+v", f.Name, ok, got, *f.Fees)
		}
	}
	for _, r := range v.Rule {
		tx, err := ParseTx(unhex(t, r.Swap))
		if err != nil {
			t.Fatalf("%s: %v", r.Name, err)
		}
		if got := CommissionRule(tx, unhex(t, r.Ours)); !reflect.DeepEqual(got, r.Refused) {
			t.Errorf("commissionRule %s: Go %+v, TS %+v", r.Name, got, r.Refused)
		}
	}
	for _, p := range v.Pkh {
		got, err := CommissionPkhFor(p.IdentityKey, p.KeyID)
		if err != nil || hex.EncodeToString(got) != p.Pkh {
			t.Errorf("commissionPkhFor(%s, %s) = %x %v, TS %s", p.IdentityKey[:8], p.KeyID, got, err, p.Pkh)
		}
	}
	// The token instance's own wallet gives the key anyone derives (relay.ts commissionPkh = commissionPkhFor).
	w := tokenWallet(t)
	mine, err := CommissionPkh(w, v.Pkh[0].KeyID)
	if err != nil || hex.EncodeToString(mine) != v.Pkh[0].Pkh {
		t.Errorf("the wallet's own commission key %x %v, anyone's %s", mine, err, v.Pkh[0].Pkh)
	}
	for _, x := range v.Txs {
		tx, err := ParseTx(unhex(t, x.Raw))
		switch {
		case x.Error != "" && (err == nil || err.Error() != x.Error):
			t.Errorf("fromBinary %s: Go %v, TS %q", x.Name, err, x.Error)
		case x.Error == "" && (err != nil || tx.TxID != x.TxID || !x.RoundTrips):
			t.Errorf("fromBinary %s: Go %v %v, TS %s", x.Name, err, tx, x.TxID)
		}
	}
}
