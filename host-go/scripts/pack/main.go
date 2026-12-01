// pack: Open Exchange's images packed for the one executable (plan-go-host-g3-g5.md G5(c)) — skein's own loader
// run at BUILD time over the real image directories, its output written as one file the binary embeds:
//
//	go run ./scripts/pack [-images ../image] [-out embedded/images.bundle]
//
// For each image (discovery, swap, token): images.Named(the default image, <images>)(name) — the loader the Go host
// runs for a named image: the overlay merged over the default image, each app its etc/apps.json names by a
// directory beside it scanned from there (the sibling worktrees on `next`, by folder) — then every git object
// reachable from the image's root and from each of those apps' trees (images.TreeObjects), each once. Written in the
// bundle form embedded/objects.go reads: the objects in CID byte order, a zero, the index {image: {root, apps}}.
// Prints each image's root and app CIDs (they are what the TypeScript host's scan of the same directories gives).
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/shruggr/skein/host-go/cbor"
	"github.com/shruggr/skein/host-go/images"
	"github.com/shruggr/skein/host-go/imagesdefault"
)

// The images Open Exchange creates its instances from (host/exchange.ts SWAP, TOKEN_IMAGE, DISCOVERY).
var names = []string{"discovery", "swap", "token"}

type imageIndex struct {
	Root string            `json:"root"`
	Apps map[string]string `json:"apps"`
}

func main() {
	dir := flag.String("images", "../image", "the images directory (Open Exchange's image/)")
	out := flag.String("out", "embedded/images.bundle", "the bundle to write")
	flag.Parse()
	if err := pack(*dir, *out); err != nil {
		fmt.Fprintln(os.Stderr, "pack: "+err.Error())
		os.Exit(1)
	}
}

func pack(dir, out string) error {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	resolve := images.Named(imagesdefault.Source(), abs)
	objects := map[string][]byte{}
	index := map[string]imageIndex{}
	add := func(recs []images.Rec) {
		for _, r := range recs {
			objects[string(r.CID)] = r.Bytes
		}
	}
	for _, name := range names {
		img, err := resolve(name)
		if err != nil {
			return fmt.Errorf("image %s: %w", name, err)
		}
		recs, err := images.TreeObjects(img.Objects, img.Root)
		if err != nil {
			return fmt.Errorf("image %s: %w", name, err)
		}
		add(recs)
		e := imageIndex{Root: cbor.CID(img.Root).String(), Apps: map[string]string{}}
		keys := make([]string, 0, len(img.Apps))
		for k := range img.Apps {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		line := fmt.Sprintf("image %s: root %s", name, e.Root)
		for _, k := range keys {
			recs, err := images.TreeObjects(img.Objects, img.Apps[k])
			if err != nil {
				return fmt.Errorf("image %s, app %s: %w", name, k, err)
			}
			add(recs)
			e.Apps[k] = cbor.CID(img.Apps[k]).String()
			line += fmt.Sprintf(" · %s %s", k, e.Apps[k])
		}
		index[name] = e
		fmt.Println(line)
	}
	cids := make([]string, 0, len(objects))
	for c := range objects {
		cids = append(cids, c)
	}
	sort.Strings(cids) // Go compares strings bytewise: CID byte order
	var buf bytes.Buffer
	put := func(b []byte) {
		var n [4]byte
		binary.LittleEndian.PutUint32(n[:], uint32(len(b)))
		buf.Write(n[:])
		buf.Write(b)
	}
	size := 0
	for _, c := range cids {
		put([]byte(c))
		put(objects[c])
		size += len(objects[c])
	}
	buf.Write([]byte{0, 0, 0, 0})
	j, err := json.Marshal(index)
	if err != nil {
		return err
	}
	buf.Write(j)
	if err := os.MkdirAll(filepath.Dir(out), 0o777); err != nil {
		return err
	}
	if err := os.WriteFile(out, buf.Bytes(), 0o644); err != nil {
		return err
	}
	fmt.Printf("%s: %d objects (%d bytes of objects), %d bytes\n", out, len(cids), size, buf.Len())
	return nil
}
