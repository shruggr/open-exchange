package main

import (
	"strings"
	"testing"
)

func capture(argv ...string) (int, []string, []string) {
	var out, errs []string
	code := cli(argv, env{vars: map[string]string{}, out: func(l string) { out = append(out, l) }, err: func(l string) { errs = append(errs, l) }})
	return code, out, errs
}

// TestCommands: the commands' exit codes and texts (host/cli.ts main): help 0; setup refused with the TypeScript
// host's text, 2; an unknown command or run with arguments → the usage on stderr, 2; version 0 with the kernel
// and each embedded image.
func TestCommands(t *testing.T) {
	for _, a := range []string{"help", "-h", "--help"} {
		if c, out, _ := capture(a); c != 0 || len(out) != 1 || out[0] != usage {
			t.Fatalf("%s: %d %q", a, c, out)
		}
	}
	if c, _, errs := capture("setup"); c != 2 || strings.Join(errs, "\n") != "open-exchange setup: gone since 0.6.0 — `open-exchange` (run) does it on its first run" {
		t.Fatalf("setup: %d %q", c, errs)
	}
	for _, argv := range [][]string{{"bogus"}, {"run", "x"}} {
		if c, _, errs := capture(argv...); c != 2 || len(errs) != 1 || errs[0] != usage {
			t.Fatalf("%v: %d %q", argv, c, errs)
		}
	}
	c, out, _ := capture("version")
	text := strings.Join(out, "\n")
	if c != 0 || !strings.Contains(text, "kernel sha256:") || !strings.Contains(text, "image swap baf4") || !strings.Contains(text, "image token baf4") || !strings.Contains(text, "image discovery baf4") {
		t.Fatalf("version: %d\n%s", c, text)
	}
}

// TestColorTopic: the 1Color rule — a token's tm_color_/ls_color_<id> to that enabled token instance; nothing else.
func TestColorTopic(t *testing.T) {
	id := strings.Repeat("ab", 32) + "_0"
	on := func(h string) bool { return h == id }
	for _, c := range []struct {
		name, want string
		ok         bool
	}{
		{"tm_color_" + id, id, true}, {"ls_color_" + id, id, true}, {"ls_amm_" + id, "", false},
		{"tm_color", "", false}, {"tm_color_" + strings.Repeat("cd", 32) + "_1", "", false}, {"tm_color_swap", "", false},
	} {
		if h, ok := colorTopic(c.name, on); h != c.want || ok != c.ok {
			t.Errorf("%s → %q %v", c.name, h, ok)
		}
	}
}
