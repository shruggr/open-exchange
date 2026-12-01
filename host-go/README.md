# Open Exchange on Go — one executable

`open-exchange`: skein's Go host runtime (`compose`, from skein's `host-go` on `next`, by the `replace` in go.mod to
the sibling worktree `../../wt-skein-next/host-go`) plus Open Exchange's own host logic, with its images embedded.
Plan: `plan-go-host-g3-g5.md` G5 (agent-env).

    host-go/scripts/build.sh [linux/amd64 linux/arm64 windows/amd64]   → host-go/bin/open-exchange-<os>-<arch>
    SKEIN_HOME=<home> host-go/bin/open-exchange-linux-amd64 run          the first run makes host.env, the key, swap, discovery

`scripts/build.sh` builds skein's kernel and runs skein's own `host-go/scripts/build.sh` (the embed copies its module
needs), builds the swap app's `config.wasm`, packs the images (`go run ./scripts/pack` → `embedded/images.bundle`:
skein's loader's output over `../image`, the git objects and the CIDs — not the files), then the binary. `go vet` and
`go test` need the bundle (run the build once).

| package | what (TypeScript original) |
|---|---|
| `cmd/open-exchange` | run, help, version; setup refused (host/cli.ts main, run, startExchange) |
| `firstrun` | host.env, the key, swap and discovery from the embedded images, discovery's names (cli.ts firstRun) |
| `exchange` | swap's facts followed: enable / paid enable → a token instance (its deploy event, the delivery to its sync row, start, terms, market), disable, token terms, discovery on/off, the claim → amm.admin; the swap app's self-update; the reconcile (host/exchange.ts) |
| `events` | following an instance's event index (host/events.ts) |
| `embedded`, `scripts/pack` | the images as the loader's output, embedded |
| `testops` | the test op `idle` (only with SKEIN_TEST_CONTROL=on) |

The acceptance on the binary: `OX_ACCEPT_HOST=go [OX_BIN=…] node --experimental-strip-types scripts/accept/ox-accept.ts`.
The genesis vectors: `node --experimental-strip-types --no-warnings --import ../wt-skein-next/host-go/fixtures/pin-random.ts host-go/fixtures/genesis-vectors.ts`.
