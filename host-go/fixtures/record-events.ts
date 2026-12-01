// Recorded events for the OX4 vectors (plan-go-host-g3-g5.md G5(e) OX4): the token instances' events as the Node host
// serves them (skein's readEvents over each instance's store: {id, event, data} with `data` the record's DAG-JSON
// text), read from a home the TypeScript acceptance run kept (KEEP=1: its history token B from skein-amm's fixtures and
// token A's pools) — the hop rows the recognizer really emitted. Only the names the reads follow are kept: `amm/hop`,
// `amm/output/<op>` (the /trades?txid= read), `chain/tx/<txid>` (a trade's height).
//
//   KEEP=1 node … scripts/accept/ox-accept.ts          → "kept <home>"
//   node --experimental-strip-types --no-warnings host-go/fixtures/record-events.ts <name>=<home> …
//
// (2026-12-01: main = the acceptance's own home — A's pools and history B; token-change = B's other lineage on the
// second host; race5 = the race host with six swaps.) → host-go/testdata/reads/recorded.json
// {homes: {<name>: {<handle>: Delivered[]}}}. Nothing in host/ is changed.
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { load, skein } from "../../host/skein.ts";

type EventsMod = typeof import("@dcasegr/skein/dist/host/events.js");
type StoresMod = typeof import("@dcasegr/skein/dist/host/stores.js");
type IndexStoreMod = typeof import("@dcasegr/skein/dist/runtime/index-store.js");

if (process.argv.length < 3) throw new Error("usage: record-events.ts <name>=<kept acceptance home> …");
const sk = await load();
const ev = await skein<EventsMod>("src/host/events.ts");
const stores = await skein<StoresMod>("src/host/stores.ts");
const ix = await skein<IndexStoreMod>("src/runtime/index-store.ts");
const homes: Record<string, Record<string, unknown[]>> = {};
for (const arg of process.argv.slice(2)) {
const [name, home] = arg.split("=") as [string, string];
const db = new sk.instances.HostDb(join(home, "host.db"));
const tokens: Record<string, unknown[]> = homes[name] = {};
try {
  for (const row of db.list()) {
    if (!/^[0-9a-f]{64}_\d+$/.test(row.handle)) continue;
    const st = stores.openStoreFile(ix.storeSpec(row), { readOnly: true });
    try {
      const all = await ev.readEvents(st as never, { name: "", prefix: true } as never);
      tokens[row.handle] = all.filter((d) => d.event === "amm/hop" || d.event.startsWith("amm/output/") || d.event.startsWith("chain/tx/"));
    } finally { st.close(); }
  }
} finally { db.close(); }
}
const out = join(import.meta.dirname, "..", "testdata", "reads");
mkdirSync(out, { recursive: true });
writeFileSync(join(out, "recorded.json"), JSON.stringify({ homes }, null, 1) + "\n");
for (const [name, tokens] of Object.entries(homes)) process.stdout.write(`host-go/testdata/reads/recorded.json ${name}: ${Object.entries(tokens).map(([h, l]) => `${h.slice(0, 8)}… ${l.length} events (${l.filter((d) => (d as { event: string }).event === "amm/hop").length} hops)`).join(", ")}\n`);
