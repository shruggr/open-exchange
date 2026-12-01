package events

// The TypeScript host's values as JSON.parse and JSON.stringify see them (OX4): the folds, the analytics store and
// the pool reads hand out JSON that must equal the TypeScript host's byte for byte — key order (array indices first,
// then the order the keys were made), numbers as Number#toString writes them, integers past 2^53 kept exact (a
// bigint), strings escaped as JSON.stringify escapes them. A value here is one of:
//
//	nil (null) · bool · float64 (a number) · *big.Int (a bigint) · string · []any (an array) · *Obj (an object) ·
//	Bytes (a Uint8Array) · Undefined (a property JSON.stringify leaves out)
//
// A string may hold a lone UTF-16 surrogate (JSON.parse of "\ud800" makes one) as its WTF-8 bytes; Stringify writes it
// back as the escape JSON.stringify writes.

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/shruggr/skein/host-go/cbor"
	skevents "github.com/shruggr/skein/host-go/events"
)

// Undefined is JavaScript's undefined as a property's value: JSON.stringify leaves the property out (null in an array).
type Undefined struct{}

// Bytes is a Uint8Array (events.ts record: a DAG-JSON bytes value). JSON.stringify writes it as an object of indices.
type Bytes []byte

// Obj is a JavaScript object's own properties in their order (OrdinaryOwnPropertyKeys: the array indices ascending,
// then every other key in the order it was made).
type Obj struct {
	keys []string
	vals map[string]any
}

// NewObj is an empty object.
func NewObj() *Obj { return &Obj{vals: map[string]any{}} }

// O makes an object from key, value pairs in order (an object literal).
func O(kv ...any) *Obj {
	o := NewObj()
	for i := 0; i+1 < len(kv); i += 2 {
		o.Set(kv[i].(string), kv[i+1])
	}
	return o
}

// Set is a property set: a new key goes last, an existing one keeps its place.
func (o *Obj) Set(k string, v any) {
	if _, ok := o.vals[k]; !ok {
		o.keys = append(o.keys, k)
	}
	o.vals[k] = v
}

// Get is a property read; ok false: no such own property (undefined).
func (o *Obj) Get(k string) (any, bool) {
	if o == nil {
		return nil, false
	}
	v, ok := o.vals[k]
	return v, ok
}

// Value is a property read: Undefined{} when absent.
func (o *Obj) Value(k string) any {
	if v, ok := o.Get(k); ok {
		return v
	}
	return Undefined{}
}

// Delete removes a property.
func (o *Obj) Delete(k string) {
	if _, ok := o.vals[k]; !ok {
		return
	}
	delete(o.vals, k)
	for i, x := range o.keys {
		if x == k {
			o.keys = append(o.keys[:i:i], o.keys[i+1:]...)
			break
		}
	}
}

// Len is the number of own properties.
func (o *Obj) Len() int { return len(o.keys) }

// Keys are the own keys in JavaScript's order: array indices (canonical integers below 2^32 − 1) ascending, then the
// rest in the order they were made.
func (o *Obj) Keys() []string {
	var idx, rest []string
	for _, k := range o.keys {
		if arrayIndex(k) {
			idx = append(idx, k)
		} else {
			rest = append(rest, k)
		}
	}
	if len(idx) == 0 {
		return rest
	}
	sort.Slice(idx, func(a, b int) bool {
		x, _ := strconv.ParseUint(idx[a], 10, 64)
		y, _ := strconv.ParseUint(idx[b], 10, 64)
		return x < y
	})
	return append(idx, rest...)
}

// Spread is `{...o}`: a copy with the same keys in the same order (values shared).
func (o *Obj) Spread() *Obj {
	c := NewObj()
	if o == nil {
		return c
	}
	for _, k := range o.Keys() {
		c.Set(k, o.vals[k])
	}
	return c
}

// Assign is `{...a, ...b}` onto o: each of b's keys set in b's order.
func (o *Obj) Assign(b *Obj) *Obj {
	if b == nil {
		return o
	}
	for _, k := range b.Keys() {
		o.Set(k, b.vals[k])
	}
	return o
}

func arrayIndex(k string) bool {
	if k == "" || len(k) > 10 || (len(k) > 1 && k[0] == '0') {
		return false
	}
	for i := 0; i < len(k); i++ {
		if k[i] < '0' || k[i] > '9' {
			return false
		}
	}
	n, err := strconv.ParseUint(k, 10, 64)
	return err == nil && n < 4294967295
}

// ParseMode is what JSON.parse's reviver does.
type ParseMode int

const (
	// Plain is JSON.parse with no reviver (every number a double).
	Plain ParseMode = iota
	// Big is analytics.ts parseRow's reviver: an integer past 2^53 written as digits → a bigint.
	Big
	// RecordMode is events.ts record's reviver: Big, and a DAG-JSON link {"/": "<cid>"} → its text, bytes
	// {"/": {"bytes": "<base64>"}} → a Uint8Array.
	RecordMode
)

// ErrJSON is a text JSON.parse refuses.
var ErrJSON = errors.New("not JSON")

// Parse is JSON.parse(text, reviver) for the mode.
func Parse(text string, mode ParseMode) (any, error) {
	p := &parser{s: text, mode: mode}
	p.ws()
	v, err := p.value(0)
	if err != nil {
		return nil, err
	}
	p.ws()
	if p.i != len(p.s) {
		return nil, fmt.Errorf("%w: data after the value at %d", ErrJSON, p.i)
	}
	return v, nil
}

// RecordOf is events.ts record: a delivered event's record as a value; not an object → an empty object.
func RecordOf(d skevents.Delivered) (*Obj, error) {
	v, err := Parse(d.Data, RecordMode)
	if err != nil {
		return nil, err
	}
	if o, ok := v.(*Obj); ok {
		return o, nil
	}
	return NewObj(), nil
}

type parser struct {
	s    string
	i    int
	mode ParseMode
}

func (p *parser) ws() {
	for p.i < len(p.s) {
		switch p.s[p.i] {
		case ' ', '\t', '\n', '\r':
			p.i++
		default:
			return
		}
	}
}

func (p *parser) bad() error { return fmt.Errorf("%w at %d", ErrJSON, p.i) }

func (p *parser) value(depth int) (any, error) {
	if depth > 10000 {
		return nil, errors.New("Maximum call stack size exceeded")
	}
	if p.i >= len(p.s) {
		return nil, p.bad()
	}
	switch c := p.s[p.i]; {
	case c == '{':
		return p.object(depth)
	case c == '[':
		p.i++
		out := []any{}
		p.ws()
		if p.i < len(p.s) && p.s[p.i] == ']' {
			p.i++
			return out, nil
		}
		for {
			p.ws()
			v, err := p.value(depth + 1)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
			p.ws()
			if p.i >= len(p.s) {
				return nil, p.bad()
			}
			if p.s[p.i] == ',' {
				p.i++
				continue
			}
			if p.s[p.i] == ']' {
				p.i++
				return out, nil
			}
			return nil, p.bad()
		}
	case c == '"':
		return p.str()
	case c == 't':
		return p.lit("true", true)
	case c == 'f':
		return p.lit("false", false)
	case c == 'n':
		return p.lit("null", nil)
	case c == '-' || (c >= '0' && c <= '9'):
		return p.number()
	}
	return nil, p.bad()
}

func (p *parser) lit(word string, v any) (any, error) {
	if strings.HasPrefix(p.s[p.i:], word) {
		p.i += len(word)
		return v, nil
	}
	return nil, p.bad()
}

var reDigits = regexp.MustCompile(`^-?\d+$`)

func (p *parser) number() (any, error) {
	start := p.i
	if p.s[p.i] == '-' {
		p.i++
	}
	digits := func() int {
		n := 0
		for p.i < len(p.s) && p.s[p.i] >= '0' && p.s[p.i] <= '9' {
			p.i++
			n++
		}
		return n
	}
	if p.i < len(p.s) && p.s[p.i] == '0' {
		p.i++
	} else if digits() == 0 {
		return nil, p.bad()
	}
	if p.i < len(p.s) && p.s[p.i] == '.' {
		p.i++
		if digits() == 0 {
			return nil, p.bad()
		}
	}
	if p.i < len(p.s) && (p.s[p.i] == 'e' || p.s[p.i] == 'E') {
		p.i++
		if p.i < len(p.s) && (p.s[p.i] == '+' || p.s[p.i] == '-') {
			p.i++
		}
		if digits() == 0 {
			return nil, p.bad()
		}
	}
	src := p.s[start:p.i]
	f, err := strconv.ParseFloat(src, 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return nil, p.bad()
	}
	if p.mode != Plain && f == math.Trunc(f) && !math.IsInf(f, 0) && math.Abs(f) > MaxSafe && reDigits.MatchString(src) {
		b, _ := new(big.Int).SetString(src, 10)
		return b, nil
	}
	return f, nil
}

// MaxSafe is Number.MAX_SAFE_INTEGER.
const MaxSafe = 9007199254740991

func (p *parser) str() (string, error) {
	p.i++ // "
	var b strings.Builder
	var pend []uint16 // UTF-16 units from \u escapes, joined into pairs when they pair
	flush := func() {
		for k := 0; k < len(pend); k++ {
			u := pend[k]
			if utf16.IsSurrogate(rune(u)) && u < 0xDC00 && k+1 < len(pend) && pend[k+1] >= 0xDC00 && pend[k+1] <= 0xDFFF {
				b.WriteRune(utf16.DecodeRune(rune(u), rune(pend[k+1])))
				k++
				continue
			}
			writeUnit(&b, u)
		}
		pend = pend[:0]
	}
	for {
		if p.i >= len(p.s) {
			return "", p.bad()
		}
		c := p.s[p.i]
		switch {
		case c == '"':
			p.i++
			flush()
			return b.String(), nil
		case c == '\\':
			p.i++
			if p.i >= len(p.s) {
				return "", p.bad()
			}
			e := p.s[p.i]
			p.i++
			if e == 'u' {
				if p.i+4 > len(p.s) {
					return "", p.bad()
				}
				n, err := strconv.ParseUint(p.s[p.i:p.i+4], 16, 16)
				if err != nil {
					return "", p.bad()
				}
				p.i += 4
				pend = append(pend, uint16(n))
				continue
			}
			flush()
			switch e {
			case '"', '\\', '/':
				b.WriteByte(e)
			case 'b':
				b.WriteByte('\b')
			case 'f':
				b.WriteByte('\f')
			case 'n':
				b.WriteByte('\n')
			case 'r':
				b.WriteByte('\r')
			case 't':
				b.WriteByte('\t')
			default:
				return "", p.bad()
			}
		case c < 0x20:
			return "", p.bad()
		default:
			// a raw high surrogate's WTF-8 followed by an escaped low one would not pair in JS either way: text only
			flush()
			_, n := utf8.DecodeRuneInString(p.s[p.i:])
			if n < 1 {
				n = 1
			}
			b.WriteString(p.s[p.i : p.i+n])
			p.i += n
		}
	}
}

// writeUnit writes one UTF-16 unit that is not part of a pair: a BMP character, or a lone surrogate as WTF-8.
func writeUnit(b *strings.Builder, u uint16) {
	if !utf16.IsSurrogate(rune(u)) {
		b.WriteRune(rune(u))
		return
	}
	b.WriteByte(0xE0 | byte(u>>12))
	b.WriteByte(0x80 | byte((u>>6)&0x3F))
	b.WriteByte(0x80 | byte(u&0x3F))
}

func (p *parser) object(depth int) (any, error) {
	p.i++
	o := NewObj()
	p.ws()
	if p.i < len(p.s) && p.s[p.i] == '}' {
		p.i++
		return p.revive(o), nil
	}
	for {
		p.ws()
		if p.i >= len(p.s) || p.s[p.i] != '"' {
			return nil, p.bad()
		}
		k, err := p.str()
		if err != nil {
			return nil, err
		}
		p.ws()
		if p.i >= len(p.s) || p.s[p.i] != ':' {
			return nil, p.bad()
		}
		p.i++
		p.ws()
		v, err := p.value(depth + 1)
		if err != nil {
			return nil, err
		}
		o.Set(k, v)
		p.ws()
		if p.i >= len(p.s) {
			return nil, p.bad()
		}
		if p.s[p.i] == ',' {
			p.i++
			continue
		}
		if p.s[p.i] == '}' {
			p.i++
			return p.revive(o), nil
		}
		return nil, p.bad()
	}
}

// revive: events.ts record's object rule (a link → its text; bytes → a Uint8Array).
func (p *parser) revive(o *Obj) any {
	if p.mode != RecordMode || o.Len() != 1 {
		return o
	}
	s, ok := o.Get("/")
	if !ok {
		return o
	}
	if t, ok := s.(string); ok {
		return t
	}
	if inner, ok := s.(*Obj); ok {
		if b, ok := inner.Value("bytes").(string); ok {
			return Bytes(Base64(b))
		}
	}
	return o
}

// Base64 is Buffer.from(s, "base64"): characters outside the alphabet skipped, url-safe ones accepted, '=' ends it.
func Base64(s string) []byte {
	var out []byte
	var acc uint32
	n := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		var v byte
		switch {
		case c >= 'A' && c <= 'Z':
			v = c - 'A'
		case c >= 'a' && c <= 'z':
			v = c - 'a' + 26
		case c >= '0' && c <= '9':
			v = c - '0' + 52
		case c == '+' || c == '-':
			v = 62
		case c == '/' || c == '_':
			v = 63
		case c == '=':
			i = len(s)
			continue
		default:
			continue
		}
		acc = acc<<6 | uint32(v)
		n++
		if n == 4 {
			out = append(out, byte(acc>>16), byte(acc>>8), byte(acc))
			acc, n = 0, 0
		}
	}
	switch n {
	case 2:
		out = append(out, byte(acc>>4))
	case 3:
		out = append(out, byte(acc>>10), byte(acc>>2))
	}
	if out == nil {
		out = []byte{}
	}
	return out
}

// Stringify is pools.ts toJson: JSON.stringify with a bigint written as its digits (a JSON number, exactly).
func Stringify(v any) string {
	var b strings.Builder
	write(&b, v)
	return b.String()
}

func write(b *strings.Builder, v any) {
	switch x := v.(type) {
	case nil:
		b.WriteString("null")
	case Undefined:
		b.WriteString("null") // only reached in an array (an object leaves it out)
	case bool:
		if x {
			b.WriteString("true")
		} else {
			b.WriteString("false")
		}
	case float64:
		b.WriteString(NumberString(x))
	case int:
		b.WriteString(NumberString(float64(x)))
	case int64:
		b.WriteString(NumberString(float64(x)))
	case *big.Int:
		b.WriteString(x.String())
	case string:
		Quote(b, x)
	case []any:
		b.WriteByte('[')
		for i, e := range x {
			if i > 0 {
				b.WriteByte(',')
			}
			write(b, e)
		}
		b.WriteByte(']')
	case *Obj:
		b.WriteByte('{')
		first := true
		for _, k := range x.Keys() {
			e := x.vals[k]
			if _, ok := e.(Undefined); ok {
				continue
			}
			if !first {
				b.WriteByte(',')
			}
			first = false
			Quote(b, k)
			b.WriteByte(':')
			write(b, e)
		}
		b.WriteByte('}')
	case Bytes:
		b.WriteByte('{')
		for i, c := range x {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(`"` + strconv.Itoa(i) + `":` + strconv.Itoa(int(c)))
		}
		b.WriteByte('}')
	default:
		panic(fmt.Sprintf("events.Stringify: not a JS value: %T", v))
	}
}

// NumberString is a number as JSON.stringify writes it (Number#toString; not finite: null).
func NumberString(f float64) string {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return "null"
	}
	return cbor.JSNumber(f)
}

// Quote writes s as JSON.stringify quotes a string (QuoteJSONString: \" \\ \b \f \n \r \t, other controls \u00xx,
// lone surrogates \udxxx; everything else as it is).
func Quote(b *strings.Builder, s string) {
	b.WriteByte('"')
	for i := 0; i < len(s); {
		c := s[i]
		switch {
		case c == '"':
			b.WriteString(`\"`)
		case c == '\\':
			b.WriteString(`\\`)
		case c == '\b':
			b.WriteString(`\b`)
		case c == '\f':
			b.WriteString(`\f`)
		case c == '\n':
			b.WriteString(`\n`)
		case c == '\r':
			b.WriteString(`\r`)
		case c == '\t':
			b.WriteString(`\t`)
		case c < 0x20:
			b.WriteString(`\u00` + hex.EncodeToString([]byte{c}))
		case c == 0xED && i+2 < len(s) && s[i+1] >= 0xA0 && s[i+1] <= 0xBF:
			u := uint16(c&0x0F)<<12 | uint16(s[i+1]&0x3F)<<6 | uint16(s[i+2]&0x3F)
			b.WriteString(fmt.Sprintf(`\u%04x`, u))
			i += 3
			continue
		default:
			b.WriteByte(c)
		}
		i++
	}
	b.WriteByte('"')
}
