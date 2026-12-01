// Package embedded carries Open Exchange's images inside the one executable (plan-go-host-g3-g5.md G5(c)).
//
// The images are NOT embedded as files: embedded files lose the execute bit (every app's bin/*.wasm carries it)
// and symlinks, so their trees would hash differently from Node's scan of the same directories. At build time
// scripts/pack runs skein's own loader (images.Named over the real image directories, the sibling worktrees on
// `next`) and writes its OUTPUT — the git objects of each image's tree and of every app it names beside it, plus
// each image's root and app CIDs — to images.bundle, embedded here. At run time an image IS those objects: no file
// mode, no symlink, no rescan; the tree hashes are the loader's by construction.
//
// Resolver is what the open-exchange binary hands compose.Config.Images: swap, token and discovery from the
// bundle; "" and "default" the default image as skein-host has it (imagesdefault).
package embedded

import (
	_ "embed"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/shruggr/skein/host-go/cbor"
	"github.com/shruggr/skein/host-go/images"
	"github.com/shruggr/skein/host-go/imagesdefault"
)

// Bundle is images.bundle as built (scripts/pack).
//
//go:embed images.bundle
var Bundle []byte

var loaded struct {
	once sync.Once
	objs Objects
	idx  Index
	err  error
}

// Load reads the embedded bundle once: its objects and its index.
func Load() (Objects, Index, error) {
	loaded.once.Do(func() { loaded.objs, loaded.idx, loaded.err = Read(Bundle) })
	return loaded.objs, loaded.idx, loaded.err
}

// Names: the embedded images, sorted.
func Names() []string {
	_, idx, err := Load()
	if err != nil {
		return nil
	}
	out := make([]string, 0, len(idx))
	for n := range idx {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// Image is one embedded image as the loader gave it at build time: its root, its objects, its apps beside it.
func Image(name string) (images.Image, error) {
	objs, idx, err := Load()
	if err != nil {
		return images.Image{}, err
	}
	e, ok := idx[name]
	if !ok {
		return images.Image{}, fmt.Errorf("image %q: this host has the default image and the embedded images %s", name, strings.Join(Names(), ", "))
	}
	root, err := cbor.Parse(e.Root)
	if err != nil {
		return images.Image{}, fmt.Errorf("embedded image %s: its root: %w", name, err)
	}
	apps := map[string][]byte{}
	for k, c := range e.Apps {
		a, err := cbor.Parse(c)
		if err != nil {
			return images.Image{}, fmt.Errorf("embedded image %s: its app %s: %w", name, k, err)
		}
		apps[k] = a
	}
	return images.Image{Root: root, Objects: objs, Apps: apps}, nil
}

// Resolver gives an image by the name a create names: "" or "default" the default image (skein's, embedded in
// skein's module), any other an embedded image.
func Resolver() images.Resolver {
	return func(name string) (images.Image, error) {
		if name == "" || name == "default" {
			return images.Load(imagesdefault.Source())
		}
		return Image(name)
	}
}

// App is the stored app the image `image` names beside it under appKey (its etc/apps.json entry), read as an
// install reads a stored app (images.ReadStoredApp), with every object of its tree as its Records (as install.ts
// readApp gives a directory's: the plan sends those the instance lacks): the swap app's self-update source is
// App("swap", "../../apps/swap") (plan-go-host-g3-g5.md G5(c)).
func App(image, appKey string) (*images.AppTree, error) {
	img, err := Image(image)
	if err != nil {
		return nil, err
	}
	tree, ok := img.Apps[appKey]
	if !ok {
		return nil, fmt.Errorf("embedded image %s names no app %s beside it", image, appKey)
	}
	objs, _, _ := Load()
	t, err := images.ReadStoredApp(objs, tree)
	if err != nil {
		return nil, err
	}
	if t.Records, err = images.TreeObjects(objs, tree); err != nil {
		return nil, err
	}
	return t, nil
}
