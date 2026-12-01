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
| `cmd/open-exchange` | run, help, version; setup refused (host/cli.ts main, run, startExchange); `OX_SWAP_APP_DIR=<app folder>` reads the packaged swap app from a folder instead of the embedded one (cli.ts startExchange's `swapAppDir`) |
| `firstrun` | host.env, the key, swap and discovery from the embedded images, discovery's names (cli.ts firstRun) |
| `exchange` | swap's facts followed: enable / paid enable → a token instance (its deploy event, the delivery to its sync row, start, terms, market), disable, token terms, discovery on/off, the claim → amm.admin; the swap app's self-update; the reconcile (host/exchange.ts) |
| `relay` | `POST /@<token>/amm/swap`: the commission rule, the swap request to the validator here or on a peer, the pre-delivery of staged transactions, the outcome read after a lost answer, the take-in (host/relay.ts, pool-code.ts) |
| `pools`, `folds`, `analytics` | the reads (`/amm/pools`, stats, candles, trades, history, feeds…), the folds of `amm/hop`, `analytics.sqlite` (host/pools.ts, folds/, analytics.ts) |
| `events` | following an instance's event index (host/events.ts) |
| `embedded`, `scripts/pack` | the images as the loader's output, embedded |
| `testops` | the test ops `idle`, `folds-ensure` (only with SKEIN_TEST_CONTROL=on, beside skein's) |

The acceptance on the binary — every section the Node target runs: `OX_ACCEPT_ZERO=off OX_ACCEPT_HOST=go [OX_BIN=…]
SKEIN_REPLAY_DIR=<a skein checkout with its native kernel> node --experimental-strip-types --no-warnings scripts/accept/ox-accept.ts`.
The genesis vectors: `node --experimental-strip-types --no-warnings --import ../wt-skein-next/host-go/fixtures/pin-random.ts host-go/fixtures/genesis-vectors.ts`.
