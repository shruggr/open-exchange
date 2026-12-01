package embedded

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/shruggr/skein/host-go/cbor"
	"github.com/shruggr/skein/host-go/images"
	"github.com/shruggr/skein/host-go/imagesdefault"
)

// TestEmbeddedIsTheLoadersOutput: each embedded image is exactly what skein's loader gives for the same name over
// the image directories now (images.Named over ../../image): the same root, the same apps beside it, and every
// object reachable from them present with the same bytes. A failure means the bundle is stale (scripts/build.sh
// packs it again) or incomplete.
func TestEmbeddedIsTheLoadersOutput(t *testing.T) {
	dir, err := filepath.Abs("../../image")
	if err != nil {
		t.Fatal(err)
	}
	if got := Names(); len(got) != 3 || got[0] != "discovery" || got[1] != "swap" || got[2] != "token" {
		t.Fatalf("embedded images %v, want discovery swap token", got)
	}
	resolve := images.Named(imagesdefault.Source(), dir)
	for _, name := range Names() {
		want, err := resolve(name)
		if err != nil {
			t.Fatal(err)
		}
		got, err := Image(name)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Root, want.Root) {
			t.Fatalf("%s: root %s, the loader's %s", name, cbor.CID(got.Root), cbor.CID(want.Root))
		}
		if len(got.Apps) != len(want.Apps) {
			t.Fatalf("%s: %d apps, the loader's %d", name, len(got.Apps), len(want.Apps))
		}
		roots := [][]byte{want.Root}
		for k, a := range want.Apps {
			if !bytes.Equal(got.Apps[k], a) {
				t.Fatalf("%s: app %s %s, the loader's %s", name, k, cbor.CID(got.Apps[k]), cbor.CID(a))
			}
			roots = append(roots, a)
		}
		n := 0
		for _, r := range roots {
			recs, err := images.TreeObjects(want.Objects, r)
			if err != nil {
				t.Fatal(err)
			}
			for _, rec := range recs {
				b, ok, _ := got.Objects.Get(rec.CID)
				if !ok || !bytes.Equal(b, rec.Bytes) {
					t.Fatalf("%s: object %s missing or different in the bundle", name, cbor.CID(rec.CID))
				}
				n++
			}
		}
		t.Logf("%s: root %s, %d apps, %d objects — the loader's", name, cbor.CID(got.Root), len(got.Apps), n)
	}
	if _, err := Resolver()("default"); err != nil {
		t.Fatal(err)
	}
	if _, err := Resolver()("nope"); err == nil {
		t.Fatal("an image not embedded resolved")
	}
	a, err := App("swap", "../../apps/swap")
	if err != nil || a.Checked.Name() != "amm" || a.Checked.Version() == "" {
		t.Fatalf("the swap app: %v", err)
	}
}

// TestReadRefusesTruncated: a bundle cut short is refused.
func TestReadRefusesTruncated(t *testing.T) {
	for _, n := range []int{0, 3, 10, len(Bundle) / 2} {
		if _, _, err := Read(Bundle[:n]); err == nil {
			t.Fatalf("a bundle of %d bytes read", n)
		}
	}
}
