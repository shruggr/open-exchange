package embedded

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/shruggr/skein/host-go/cbor"
)

// The bundle's form (plan-go-host-g3-g5.md G5(c); the I.2 bundle's block half, kernel.js readBundle):
//
//	[u32le len][cid][u32le len][object bytes] … [u32le 0] [the index, JSON, to the end]
//
// The blocks are every git object of the three images and of the apps each names beside it (each once, in CID
// byte order); the index is {<image>: {root: <cid>, apps: {<appKey>: <cid>}}} (Index). scripts/pack writes it.

// Index is the bundle's index: each image's root tree and the apps its etc/apps.json names by a directory beside
// it (images.Image's Apps, by appKey), as CID text.
type Index map[string]ImageIndex

// ImageIndex is one image in the index.
type ImageIndex struct {
	Root string            `json:"root"`
	Apps map[string]string `json:"apps"`
}

// Objects is the bundle's objects by CID (bytes as text keys): an images.Objects, and a ViewStore (Bytes, Has)
// for reading a stored app out of it.
type Objects map[string][]byte

// Get is images.Objects.
func (o Objects) Get(cid []byte) ([]byte, bool, error) {
	b, ok := o[string(cid)]
	return b, ok, nil
}

// Bytes is images.ViewStore.Bytes.
func (o Objects) Bytes(cid []byte) ([]byte, error) {
	b, ok := o[string(cid)]
	if !ok {
		return nil, fmt.Errorf("embedded: %s is not in the bundle", cbor.CID(cid))
	}
	return b, nil
}

// Has is images.ViewStore.Has.
func (o Objects) Has(cid []byte) (bool, error) {
	_, ok := o[string(cid)]
	return ok, nil
}

var errTruncated = errors.New("embedded: a truncated bundle")

// Read reads a bundle: its objects and its index.
func Read(b []byte) (Objects, Index, error) {
	objs := Objects{}
	i := 0
	next := func() ([]byte, error) {
		if len(b)-i < 4 {
			return nil, errTruncated
		}
		n := int(binary.LittleEndian.Uint32(b[i:]))
		i += 4
		if len(b)-i < n {
			return nil, errTruncated
		}
		v := b[i : i+n]
		i += n
		return v, nil
	}
	for {
		if len(b)-i < 4 {
			return nil, nil, errTruncated
		}
		if binary.LittleEndian.Uint32(b[i:]) == 0 {
			i += 4
			break
		}
		c, err := next()
		if err != nil {
			return nil, nil, err
		}
		d, err := next()
		if err != nil {
			return nil, nil, err
		}
		objs[string(c)] = d
	}
	var idx Index
	if err := json.Unmarshal(b[i:], &idx); err != nil {
		return nil, nil, fmt.Errorf("embedded: the bundle's index: %w", err)
	}
	return objs, idx, nil
}
