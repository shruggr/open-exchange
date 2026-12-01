// The TypeScript Open Exchange's first run on a fixed key file and a pinned clock (plan-go-host-g3-g5.md G5(e), G5a:
// "genesis CIDs equal to the TS Open Exchange's (same key file, pinned clock — the TS side under G1's pin-random.ts)"):
// host/cli.ts firstRun, unchanged, over the package's own images (image/, naming the sibling worktrees on `next` by
// folder — the directories scripts/pack packs), in a scratch home on regtest with nothing listening outside loopback;
// then each instance's host.db row and its log's genesis entry read from the store. Written to
// host-go/testdata/genesis.json; firstrun's TestGenesisEqualsTypeScript makes the same home with the Go host and
// compares, CID for CID.
//
//   node --experimental-strip-types --no-warnings --import ../wt-skein-next/host-go/fixtures/pin-random.ts \
//        host-go/fixtures/genesis-vectors.ts
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { firstRun, type Env } from "../../host/cli.ts";
import { load, OX_ROOT } from "../../host/skein.ts";

/** The pinned clock: every stamp the host writes (a genesis's `time`) is this instant (ms). */
const CLOCK_MS = 1_790_000_000_000;
/** The fixed key file's key (one-key mode). */
const KEY = "6a".repeat(32);
Date.now = () => CLOCK_MS;

const freePort = () => new Promise<number>((resolve, reject) => {
  const s = createServer();
  s.once("error", reject);
  s.listen(0, "127.0.0.1", () => { const p = (s.address() as { port: number }).port; s.close(() => resolve(p)); });
});

const sk = await load();
const home = mkdtempSync(join(tmpdir(), "ox-genesis-"));
try {
  writeFileSync(join(home, "key"), `${KEY}\n`, { mode: 0o600 });
  writeFileSync(join(home, "host.env"), [
    `SKEIN_KEY_FILE=${join(home, "key")}`, `SKEIN_STORE_SQLITE=${join(home, "store.sqlite")}`, "SKEIN_ROOT_INSTANCE=swap",
    "SKEIN_NETWORK=regtest", `SKEIN_ROUTER_PORT=${await freePort()}`, `SKEIN_HOST_PORT=${await freePort()}`, "SKEIN_ARC_URL=off",
    `SKEIN_LIBP2P_LISTEN=/ip4/127.0.0.1/tcp/${await freePort()}`, "SKEIN_LIBP2P_BOOTSTRAP=off", "SKEIN_LIBP2P_DHT=off",
    "SKEIN_LIBP2P_UPNP=off", "SKEIN_TERANODE=off", "",
  ].join("\n"));
  const lines: string[] = [];
  const env: Env = { vars: { HOME: process.env.HOME, PATH: process.env.PATH, SKEIN_HOME: home }, out: (l) => lines.push(l), err: (l) => lines.push(`ERR ${l}`) };
  const fr = await firstRun(sk, env);
  if (fr.failed || fr.made.length < 3) throw new Error(`the first run: ${JSON.stringify(fr)}\n${lines.join("\n")}`);
  const db = new sk.instances.HostDb(join(home, "host.db"), { readOnly: true });
  const instances: Record<string, unknown> = {};
  for (const h of ["swap", "discovery"]) {
    const row = db.get(h)!;
    const st = sk.stores.openStoreFile(sk.indexStore.storeSpec(row), { readOnly: true }) as unknown as {
      state(): { log: { toString(): string } | null }; get(c: unknown): Promise<unknown>; close(): void;
    };
    try {
      // The log walked back from its tip by `prev` to its first entry (n 0): the genesis entry.
      let at = st.state().log as unknown;
      for (;;) {
        const e = await st.get(at) as { prev: unknown; n: number; genesis?: { toString(): string } };
        if (e.prev === null || e.prev === undefined) {
          instances[h] = { identity: row.identity, tree: row.tree, status: row.status, topics: row.topics ?? null, genesisEntry: String(at), genesisRecord: String(e.genesis), n: e.n };
          break;
        }
        at = e.prev;
      }
    } finally { st.close(); }
  }
  db.close();
  const out = { note: "made by host-go/fixtures/genesis-vectors.ts (the TypeScript host's firstRun); TestGenesisEqualsTypeScript compares", clockMs: CLOCK_MS, key: KEY, made: fr.made, instances };
  writeFileSync(join(OX_ROOT, "host-go", "testdata", "genesis.json"), `${JSON.stringify(out, null, 2)}\n`);
  process.stdout.write(`${JSON.stringify(out, null, 2)}\n`);
} finally {
  rmSync(home, { recursive: true, force: true });
}
process.exit(0);
