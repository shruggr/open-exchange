// The OX4 vectors (plan-go-host-g3-g5.md G5(e) OX4: "appRead reads, SSE feeds, folds, analytics, priceOf;
// fold.test.ts/pools.test.ts vectors"): the TypeScript host's own code — host/pools.ts Pools (appRead, the feeds,
// mergeStats, changeBps), host/folds/* over host/analytics.ts Analytics, @dcasegr/amm-engine priceOf — run UNCHANGED
// over given inputs, its answers written down; the Go host's tests (pools, analytics) feed the same inputs to the Go
// code and compare byte for byte (JSON answers, SSE chunks, lines, the analytics file's rows) and exactly (numbers).
//
//   node --experimental-strip-types --no-warnings host-go/fixtures/reads-vectors.ts
//
// → host-go/testdata/reads/price.json   priceOf over a table of pools (the library's own vectors, rounding edges,
//                                       2^53+, fees ≥ 100 %, zero reserves: the engine's throw), mergeStats, changeBps
//   host-go/testdata/reads/worlds.json  worlds: token instances' events (recorded.json: a real acceptance run's; and
//                                       made here: fold.test.ts's sequences, the edges), what the instance answers
//                                       (terms, positions, spends), the beats, host.db's enabled rows, a pinned clock —
//                                       then requests (every read, every query branch), live events pushed to open
//                                       feeds, requests again; each answer {status, headers, body}, the feed chunks,
//                                       the lines said, the store's rows (analytics.sqlite) at the end.
// Nothing in host/ is changed: the Router is a fake object with the members pools.ts uses.
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { DatabaseSync } from "node:sqlite";
import { priceOf, type PoolState } from "@dcasegr/amm-engine";
import { Pools, mergeStats, changeBps, toJson } from "../../host/pools.ts";
import { Analytics } from "../../host/analytics.ts";
import { load } from "../../host/skein.ts";

const sk = await load();
const req = createRequire(join(import.meta.dirname, "..", "..", "node_modules", "@dcasegr", "skein", "package.json"));
const dagJson = await import(pathToFileURL(req.resolve("@ipld/dag-json")).href) as { encode(v: unknown): Uint8Array };
const OUT = join(import.meta.dirname, "..", "testdata", "reads");
const td = new TextDecoder();
const J = (v: unknown) => toJson(v);

type Rec = Record<string, unknown>;
interface Delivered { id: string; event: string; data: string }

// ================================================================ priceOf, mergeStats, changeBps

const P = (outpoint: string, bsv: bigint, tok: bigint, lf = 30n, vf = 5n, cm = 0n, min?: bigint): PoolState =>
  ({ outpoint, bsvReserve: bsv, tokenReserve: tok, liquidityFeeBps: lf, validationFeeBps: vf, commissionBps: cm, validatorIdentityKey: "v", ...(min !== undefined ? { minLegSats: min } : {}) });
// skein-amm web/engine/test/helpers.ts makePool's defaults (the library's own vectors: balance.test.ts "item 4: priceOf").
const mk = (o: Partial<PoolState> & { outpoint: string }): PoolState => ({ bsvReserve: 1_000_000n, tokenReserve: 1_000_000n, liquidityFeeBps: 30n, validationFeeBps: 5n, commissionBps: 0n, validatorIdentityKey: "v", ...o } as PoolState);
const priceCases: Array<{ name: string; pools: PoolState[]; share?: bigint }> = [
  { name: "none", pools: [] },
  { name: "library: two pools 4e6/8e6 and 6e6/12e6", pools: [mk({ outpoint: "a:0", bsvReserve: 4_000_000n, tokenReserve: 8_000_000n }), mk({ outpoint: "b:0", bsvReserve: 6_000_000n, tokenReserve: 12_000_000n })] },
  { name: "library: minimums not applied", pools: [mk({ outpoint: "a:0", minLegSats: 10_000_000_000n })] },
  { name: "library: share 500", pools: [mk({ outpoint: "a:0" })], share: 500n },
  { name: "library: tiny 50/50 no fee → null", pools: [mk({ outpoint: "t:0", bsvReserve: 50n, tokenReserve: 50n, liquidityFeeBps: 0n, validationFeeBps: 0n })] },
  { name: "one pool", pools: [P("p0", 50_001n, 7_000_000n, 30n, 5n, 25n)] },
  { name: "ox-accept two", pools: [P("x_0", 3_000_000n, 50_000_000n, 30n, 5n, 25n), P("x_0", 7_000_000n, 60_000_000n, 30n, 5n, 25n)] },
  { name: "three unequal, order 1", pools: [P("c", 123_457n, 9_876_543n), P("a", 1_000_003n, 77_777_777n, 25n, 5n, 10n), P("b", 999n, 1_000_001n, 0n, 0n, 0n)] },
  { name: "three unequal, order 2", pools: [P("b", 999n, 1_000_001n, 0n, 0n, 0n), P("c", 123_457n, 9_876_543n), P("a", 1_000_003n, 77_777_777n, 25n, 5n, 10n)] },
  { name: "equal spots, outpoint tie-break", pools: [P("z", 1_000_000n, 2_000_000n), P("y", 1_000_000n, 2_000_000n), P("x", 1_000_000n, 2_000_000n)] },
  { name: "rounding: 1% of 99 → 0 → 1", pools: [P("r", 99n, 99n, 0n, 0n, 0n)] },
  { name: "rounding: 1% exact 100", pools: [P("r", 100n, 10_000n, 0n, 0n, 0n)] },
  { name: "rounding: odd shares", pools: [P("a", 333_333n, 777_777n, 1n, 0n, 0n), P("b", 666_667n, 222_223n, 1n, 0n, 0n), P("c", 101n, 103n, 1n, 0n, 0n)] },
  { name: "past 2^53 reserves", pools: [P("big", 2n ** 60n + 1n, 2n ** 61n + 3n), P("big2", 2n ** 55n, 2n ** 54n + 7n)] },
  { name: "past 2^64 reserves", pools: [P("huge", 10n ** 30n, 7n * 10n ** 29n)] },
  { name: "fees 100 %: m = 0 → null", pools: [P("f", 1_000_000n, 1_000_000n, 5000n, 3000n, 2000n)] },
  { name: "fees past 100 %", pools: [P("f", 1_000_000n, 1_000_000n, 20000n, 0n, 0n)] },
  { name: "one pool m = 0, one fine", pools: [P("f", 1_000_000n, 1_000_000n, 10000n, 0n, 0n), P("g", 1_000_000n, 1_000_000n)] },
  { name: "zero reserves: BigInt(NaN) thrown", pools: [P("z", 0n, 0n)] },
  { name: "zero sats, tokens", pools: [P("z", 0n, 1_000n)] },
  { name: "sats, zero tokens", pools: [P("z", 1_000n, 0n)] },
  { name: "zero beside a pool", pools: [P("z", 0n, 0n), P("g", 1_000_000n, 3_000_000n)] },
  { name: "ten pools", pools: Array.from({ length: 10 }, (_, i) => P(`p${9 - i}`, BigInt(10_000 + 7_919 * i * i), BigInt(500_000 - 13_337 * i), BigInt(i % 3) * 10n, 5n, BigInt(i % 2) * 25n)) },
  { name: "duplicate outpoints, equal spot", pools: [P("d", 1_000n, 1_000n, 0n, 0n, 0n), P("d", 1_000n, 1_000n, 30n, 0n, 0n), P("d", 1_000n, 1_000n, 60n, 0n, 0n)] },
  { name: "negative reserve", pools: [P("n", -1_000n, 1_000n)] },
  { name: "share 0", pools: [P("s", 1_000_000n, 1_000_000n)], share: 0n },
  { name: "share 10000", pools: [P("s", 1_000_000n, 1_000_000n), P("t", 2_000_000n, 1_000_000n)], share: 10_000n },
];
const ser = (v: unknown) => JSON.parse(J(v)) as unknown;
const strBig = (x: unknown): unknown => typeof x === "bigint" ? x.toString() : Array.isArray(x) ? x.map(strBig) : x && typeof x === "object" ? Object.fromEntries(Object.entries(x).map(([k, v]) => [k, strBig(v)])) : x;
const price = priceCases.map((c) => {
  let out: unknown;
  try { out = { value: J(priceOf(c.pools, c.share)) }; } catch (e) { out = { error: (e as Error).message }; }
  return { name: c.name, share: c.share?.toString() ?? null, pools: strBig(c.pools), ...out as object };
});
// mergeStats / changeBps (ox-accept :779-790 and more): the row, the pools, the past mids → the JSON.
const fp = (sats: number | bigint, tokens: number | bigint, x: Rec = {}) => ({ poolId: "x_0", outpoint: "x_0", bsvReserve: sats, tokenReserve: tokens, liquidityFeeBps: 30, validationFeeBps: 5, commissionBps: 25, validatorIdentityKey: "02aa", validatorPeerId: "p", swaps: 0, ...x });
const own = { tokenId: "A", lastTradePrice: null, lastTradeAt: null };
const two = [fp(3_000_000n, 50_000_000n), fp(7_000_000n, 60_000_000n)];
const want1 = priceOf(two.map((p) => ({ ...p, bsvReserve: BigInt(p.bsvReserve), tokenReserve: BigInt(p.tokenReserve), liquidityFeeBps: 30n, validationFeeBps: 5n, commissionBps: 25n } as PoolState)))!;
const then = { sats: want1.mid.sats * 9n, tokens: want1.mid.tokens * 10n };
const fullRow = { tokenId: "B", lastTradePrice: { sats: 7n, tokens: 3n }, volume24hSats: 10n, volume24hTokens: 20n, buys24h: 1, sells24h: 2, lastTradeAt: 1_793_000_000_000, volumeSats: 2n ** 60n, volumeTokens: 5n, trades: 3 };
const mergeCases: Array<{ name: string; row: Rec; pools: Rec[]; then1h: { sats: bigint; tokens: bigint } | null; then24h: { sats: bigint; tokens: bigint } | null }> = [
  { name: "two listed, no past", row: own, pools: two, then1h: null, then24h: null },
  { name: "none listed, a past", row: own, pools: [], then1h: { sats: 1n, tokens: 1n }, then24h: null },
  { name: "two listed, the past 9/10 of now", row: own, pools: two, then1h: then, then24h: then },
  { name: "a full instance row, past 2^53", row: fullRow, pools: [fp(2n ** 60n, 2n ** 59n), fp(5, 7)], then1h: { sats: 1n, tokens: 3n }, then24h: { sats: 5n, tokens: 1n } },
  { name: "a row with more fields", row: { ...fullRow, extra: "kept", "7": "index" }, pools: [fp(1_000_000, 1_000_000)], then1h: { sats: 0n, tokens: 1n }, then24h: null },
  { name: "reserves as strings, fees as floats", row: own, pools: [fp("1000000", " 2000000 ", { liquidityFeeBps: 30.5 }), fp(1_000_000, 0x10, { commissionBps: "25" })], then1h: null, then24h: null },
  { name: "zero reserves: the engine throws", row: own, pools: [fp(0, 0)], then1h: null, then24h: null },
];
const merge = mergeCases.map((c) => {
  let out: unknown;
  try { out = { value: J(mergeStats(c.row, c.pools as never, c.then1h, c.then24h)) }; } catch (e) { out = { error: (e as Error).message }; }
  return { name: c.name, row: J(c.row), pools: J(c.pools), then1h: c.then1h && J(c.then1h), then24h: c.then24h && J(c.then24h), ...out as object };
});
const changes = ([[2n, 1n, 1n, 1n], [1n, 1n, 2n, 1n], [3n, 7n, 5n, 11n], [0n, 1n, 1n, 1n], [1n, 1n, 0n, 5n], [-5n, 3n, 7n, 2n], [2n ** 70n, 3n, 2n ** 70n + 1n, 3n]] as bigint[][])
  .map(([a, b, c, d]) => ({ then: [a!.toString(), b!.toString()], now: [c!.toString(), d!.toString()], bps: changeBps({ sats: a!, tokens: b! }, { sats: c!, tokens: d! }).toString() }));
writeFileSync(join(OUT, "price.json"), JSON.stringify({ price, merge, changes }, null, 1) + "\n");
process.stdout.write(`host-go/testdata/reads/price.json: ${price.length} priceOf cases (${price.filter((p) => "error" in p).length} thrown), ${merge.length} mergeStats, ${changes.length} changeBps\n`);

// ================================================================ the worlds

const THREAD = "bafyreigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi";
const dj = (rec: unknown) => td.decode(dagJson.encode(rec));
const placeSI = (id: string) => id.split(".").map(Number) as [number, number];

interface Beat { sender: string; from: string; body: string /* hex */ }
interface World {
  name: string;
  now: number;
  enabled: string[];
  identity: Record<string, string>;
  events: Record<string, Delivered[]>;
  answers: Record<string, { status: number; body: string }>;
  beats: Record<string, Beat[]> | null;
  requests: Array<[string, string]>;
  live: Array<[string, Delivered]>;
  after: Array<[string, string]>;
}

/** The Router stand-in: the members pools.ts and folds use, over a world. */
function fakeRouter(w: World, asked: string[]) {
  const subs = new Map<string, Array<{ q: { name: string; prefix?: boolean }; send: (d: Delivered) => void }>>();
  const read = (h: string, q: { name: string; prefix?: boolean; after?: { s: number; i: number }; latest?: boolean }) => {
    let l = (w.events[h] ?? []).filter((d) => q.prefix ? d.event.startsWith(q.name) : d.event === q.name);
    if (q.after) l = l.filter((d) => { const [s, i] = placeSI(d.id); return s > q.after!.s || (s === q.after!.s && i > q.after!.i); });
    if (q.latest) { const by = new Map<string, Delivered>(); for (const d of l) { by.delete(d.event); by.set(d.event, d); } l = [...by.values()]; }
    return l;
  };
  return {
    router: {
      events: {
        read: async (h: string, q: never) => read(h, q),
        subscribe: async (h: string, q: { name: string; prefix?: boolean }, send: (d: Delivered) => void, _close: () => void) => {
          for (const d of read(h, q)) send(d);
          const x = { q, send };
          subs.set(h, [...(subs.get(h) ?? []), x]);
          return () => subs.set(h, (subs.get(h) ?? []).filter((y) => y !== x));
        },
      },
      dispatch: async (r: { method: string; url: string }) => {
        const u = new URL(r.url);
        const key = `${r.method} ${u.pathname}${u.search}`;
        asked.push(key);
        const a = w.answers[key];
        return a ? { status: a.status, headers: {}, body: Buffer.from(a.body, "base64") } : { status: 404, headers: {}, body: new TextEncoder().encode(`{"status":"error","code":"ERR_NOT_FOUND","description":"no ${u.pathname}"}`) };
      },
      origin: () => "http://127.0.0.1:1",
      hydrate: async (h: string) => ({ identity: w.identity[h] ?? `02${"00".repeat(32)}` }),
      p2p: w.beats === null ? undefined : { live: { live: (h: string, _t: string) => (w.beats![h] ?? []).map((b) => ({ sender: b.sender, from: b.from, body: Buffer.from(b.body, "hex") })) } },
      o: { db: { list: (_s: string) => w.enabled.map((handle) => ({ handle })) } },
    },
    push(h: string, d: Delivered) {
      (w.events[h] ??= []).push(d);
      for (const x of subs.get(h) ?? []) if (x.q.prefix ? d.event.startsWith(x.q.name) : d.event === x.q.name) x.send(d);
    },
  };
}

async function runWorld(w: World) {
  const dir = mkdtempSync(join(tmpdir(), "ox4-vectors-"));
  const file = join(dir, "analytics.sqlite");
  const lines: string[] = [];
  const asked: string[] = [];
  const store = new Analytics(file);
  const f = fakeRouter(structuredClone(w), asked);
  const was = Date.now;
  Date.now = () => w.now;
  Pools.KEEPALIVE_MS = 3_600_000;
  const pools = new Pools(f.router as never, (l) => lines.push(l), sk.cid.decode, store);
  const feeds: Array<{ target: string; chunks: string[]; forget: () => void }> = [];
  const answer = async ([handle, target]: [string, string]) => {
    const url = new URL(`http://127.0.0.1:1${target}`);
    const route = url.pathname.startsWith(`/@${handle}`) ? url.pathname.slice(handle.length + 2) : url.pathname;
    const a = await pools.appRead(handle, route, url, { method: "GET" } as never);
    if (!a) return { handle, target, undefined: true };
    if (a.stream) {
      const chunks: string[] = [];
      const forget = a.stream((c) => chunks.push(c), () => chunks.push("<end>"));
      feeds.push({ target, chunks, forget });
      if (handle === "swap") await pools.follow(); else await pools.folds.ensure(handle).catch(() => undefined);
      return { handle, target, status: a.status, headers: a.headers, stream: true };
    }
    return { handle, target, status: a.status, headers: a.headers, body: td.decode(a.body) };
  };
  const out: unknown[] = [];
  try {
    for (const r of w.requests) out.push(await answer(r));
    for (const [h, d] of w.live) f.push(h, d);
    for (const r of w.after) out.push(await answer(r));
    for (const x of feeds) x.forget();
    pools.stop();
  } finally {
    Date.now = was;
    store.close();
  }
  const db = new DatabaseSync(file, { readOnly: true });
  const dump = (sql: string) => (db.prepare(sql).all() as Rec[]).map((r) => Object.values(r).map((v) => v === null ? null : String(v)));
  const tables = {
    hops: dump("SELECT token_id, s, typeof(s), i, typeof(i), place, kind, txid, pool_id, outpoint, at, typeof(at), side, row FROM hops ORDER BY token_id, s, i"),
    pools_now: dump("SELECT token_id, pool_id, place, kind, outpoint, row FROM pools_now ORDER BY token_id, pool_id"),
    heads: dump("SELECT token_id, place FROM heads ORDER BY token_id"),
  };
  db.close();
  rmSync(dir, { recursive: true, force: true });
  return { answers: out, feeds: feeds.map((x) => ({ target: x.target, chunks: x.chunks })), lines, asked, tables };
}

// ---------------------------------------------------------------- the request battery for a token

function battery(handle: string, evs: Delivered[]): Array<[string, string]> {
  const hops = evs.filter((d) => d.event === "amm/hop").map((d) => ({ id: d.id, rec: JSON.parse(d.data) as Rec }));
  const ats = [...new Set(hops.map((h) => Number(h.rec.at)).filter(Number.isFinite))].sort((a, b) => a - b);
  const lo = ats[0] ?? 0, hi = ats[ats.length - 1] ?? 0;
  const pools = [...new Set(hops.map((h) => String(h.rec.poolId)))];
  const txids = [...new Set(hops.map((h) => String(h.rec.txid)))];
  const outs = [...new Set(hops.map((h) => String(h.rec.outpoint ?? "")).filter((x) => x))];
  const at = (p: string): [string, string] => [handle, `/@${handle}${p}`];
  const r: Array<[string, string]> = [
    at("/amm/pools"), at("/amm/stats"), at("/amm/trades"), at("/amm/trades?limit=1"), at("/amm/trades?limit=2"), at("/amm/trades?limit=500"),
    at("/amm/trades?limit=0"), at("/amm/trades?limit=501"), at("/amm/trades?limit=x"), at("/amm/trades?from=x"), at("/amm/trades?to=1.5"),
    at("/amm/trades?pool=bad"), at("/amm/trades?before=zz"), at(`/amm/trades?before=${Buffer.from(`${lo}:1.0.t`).toString("hex")}`),
    at(`/amm/trades?from=${lo}&to=${hi}`), at(`/amm/trades?from=${hi}`), at(`/amm/trades?to=${lo + 1}`), at("/amm/trades?txid=xyz"),
    at(`/amm/trades?txid=${"ab".repeat(32)}`), at("/amm/candles?tf=1m&from=0&to=99999999999999"), at("/amm/candles?series=market&tf=1m&from=0&to=60000"),
    at("/amm/candles"), at("/amm/candles?tf=2m&from=0&to=1"), at("/amm/candles?tf=1m&from=5&to=4"), at("/amm/candles?tf=1m&from=&to=1"),
    at("/amm/pools/at"), at("/amm/pools/at?t=x"), at("/amm/pools/at?t=0"), at("/amm/pools/at?t=99999999999999999999"),
    at("/amm/pools/history"), at("/amm/pools/history?from=0"), at("/amm/pools/history?limit=1"), at("/amm/pools/history?limit=0"),
    at("/amm/pools/history?limit=501"), at("/amm/pools/history?pool=x"), at("/amm/pools/history?after=x"), at("/amm/pools/history?after=0.0.t"),
    at(`/amm/pools/history?outpoint=${"ab".repeat(32)}_0`), at("/amm/pools/history?outpoint=nope"), at(`/amm/pools/history?outpoint=${"ab".repeat(32)}_0&limit=0`),
    at("/amm/pools/history?outpoint=nope&limit=0"), at(`/amm/pools/history?from=${lo}&to=${hi}`), at("/amm/pools/history?from=x&limit=0"),
    at("/amm/token"), at("/amm/lp/fees?pool=x"), at("/amm/positions?pool=x"),
  ];
  for (const tf of ["1m", "5m", "15m", "1h", "4h", "1d"]) {
    r.push(at(`/amm/candles?tf=${tf}&from=${Math.max(0, lo - 86_400_000)}&to=${hi + 86_400_000}`));
    r.push(at(`/amm/candles?series=fill&tf=${tf}&from=${lo + 1}&to=${hi}`));
  }
  for (const tf of ["toString", "constructor", "__proto__", "valueOf"]) r.push(at(`/amm/candles?tf=${tf}&from=${lo}&to=${hi + 1}`));
  for (const t of ats) for (const d of [-1, 0, 1]) r.push(at(`/amm/pools/at?t=${t + d}`));
  for (const p of pools) {
    r.push(at(`/amm/trades?pool=${p}`), at(`/amm/trades?pool=${p}&limit=1`), at(`/amm/pools/history?pool=${p}`), at(`/amm/pools/history?pool=${p}&limit=2`));
  }
  for (const t of txids) r.push(at(`/amm/trades?txid=${t}`));
  for (const o of outs) r.push(at(`/amm/pools/history?outpoint=${o}`), at(`/amm/pools/history?outpoint=${o.replace("_", ".")}&limit=1`));
  for (const h of hops) {
    r.push(at(`/amm/trades?before=${h.id}`), at(`/amm/trades?before=${h.id}&limit=1`), at(`/amm/pools/history?after=${h.id}`), at(`/amm/pools/history?after=${h.id}&limit=1`));
  }
  return r;
}

function swapBattery(tokens: string[], pools: string[]): Array<[string, string]> {
  const s = (p: string): [string, string] => ["swap", p];
  const ids = tokens.join(",");
  return [
    s("/amm/pools"), s("/amm/stats"), s(`/amm/stats?ids=${ids}`), s(`/amm/stats?ids=${[...tokens].reverse().join(",")},x,${tokens[0] ?? ""}`), s("/amm/stats?ids="),
    s(`/amm/stats?ids=%20${tokens[0] ?? ""}%20`), s("/amm/positions"), s("/amm/positions?pool="), s(`/amm/positions?pool=${pools.join(",")}`),
    s("/amm/positions?pool=a%2Cb%20c%C3%A9%F0%9F%98%80~!*'()"), s("/amm/spends"), s("/amm/spends?outpoint=,%20,"), s("/amm/spends?outpoint=a,%20b%20,,c"),
    s(`/amm/spends?outpoint=${pools.map((p) => p.replace("_", ".")).join(",")}`), s("/amm/lp/fees"), s("/amm/lp/fees?pool="), s("/amm/lp/fees?pool=abc"),
    s(`/amm/lp/fees?pool=${pools.join(",")},${pools[0] ?? ""}`), s(`/amm/lp/fees?pool=${pools.join(",")}&from=0&to=1`), s(`/amm/lp/fees?pool=${pools[0] ?? ""}&from=x`),
    s(`/amm/lp/fees?pool=${pools.join(",")}&from=1793000041000&to=1793000045000`), s(`/amm/lp/fees?pool=${pools[0] ?? ""}&to=99999999999999999999`),
    s(`/amm/lp/fees?pool=${pools[0] ?? ""},${"ab".repeat(32)}.0`), s("/amm/token"), s("/amm/candles?tf=1m&from=0&to=1"), ["discovery", "/@discovery/amm/pools"],
  ];
}

const terms = (min: unknown) => ({ status: 200, body: Buffer.from(JSON.stringify({ terms: { lpFeeBps: 30 }, ...(min === undefined ? {} : { market: min }) })).toString("base64") });
const raw = (status: number, text: string | Buffer) => ({ status, body: Buffer.from(text).toString("base64") });
const cbor = (v: unknown) => Buffer.from(sk.cid.encode(v).bytes).toString("hex");

// ---------------------------------------------------------------- world 1-3: the recorded acceptance homes

const recorded = JSON.parse(readFileSync(join(OUT, "recorded.json"), "utf8")) as { homes: Record<string, Record<string, Delivered[]>> };
const worlds: World[] = [];
for (const [name, tokens] of Object.entries(recorded.homes)) {
  const handles = Object.keys(tokens);
  const hopRecs = handles.flatMap((h) => tokens[h]!.filter((d) => d.event === "amm/hop").map((d) => JSON.parse(d.data) as Rec));
  const vals = [...new Set(hopRecs.map((r) => String(r.validatorIdentityKey)))];
  const pools = [...new Set(hopRecs.map((r) => String(r.poolId)))];
  const maxAt = Math.max(0, ...hopRecs.map((r) => Number(r.at)));
  const answers: World["answers"] = {};
  const beats: Record<string, Beat[]> = {};
  handles.forEach((h, n) => {
    answers[`GET /@${h}/amm/terms`] = terms(n % 2 ? { minCommissionBps: 2 } : { minCommissionBps: 2, other: true });
    answers[`GET /@${h}/amm/positions?pool=${pools.map(encodeURIComponent).join("%2C")}`] = raw(200, JSON.stringify(pools.map((p) => ({ poolId: p, status: "closed", swaps: 2 }))));
    beats[h] = vals.map((v, i) => ({ sender: v, from: `12D3KooW${h.slice(0, 6)}${i}`, body: cbor({ terms: { minLegSats: 1000 } }) }));
  });
  const ops = pools.map((p) => p.replace("_", "."));
  for (const h of handles) answers[`GET /@${h}/amm/spends?outpoint=${ops.map(encodeURIComponent).join(",")}`] = raw(200, JSON.stringify(ops.map((o, i) => i === 0 ? { outpoint: o, spentBy: h.slice(0, 64) } : { outpoint: o })));
  const feedsAt: Array<[string, string]> = [["swap", "/amm/events"], ...handles.map((h) => [h, `/@${h}/amm/events`] as [string, string])];
  const live: Array<[string, Delivered]> = [];
  // Live: one more swap and a revert of it on the token with the most hops (the feeds hear both; the reads change).
  const top = handles.slice().sort((a, b) => tokens[b]!.length - tokens[a]!.length)[0];
  if (top) {
    const last = tokens[top]!.filter((d) => d.event === "amm/hop").at(-1);
    if (last) {
      const rec = JSON.parse(last.data) as Rec;
      const [s] = placeSI(tokens[top]!.at(-1)!.id);
      const tx = "c0".repeat(32);
      const swap = { ...rec, type: "swap", txid: tx, outpoint: `${tx}_0`, side: "buy", amountIn: 1234, amountOut: 5678, feeLp: 4, feeValidator: 1, feeCommission: 3, at: Number(rec.at) + 60_000, swaps: Number(rec.swaps ?? 0) + 1, bsvReserve: 77_777, tokenReserve: 66_666 };
      live.push([top, { id: `${s + 1}.0.${THREAD}`, event: `amm/output/${tx}.0`, data: dj({ ...swap, event: `amm/output/${tx}.0` }) }]);
      live.push([top, { id: `${s + 1}.1.${THREAD}`, event: "amm/hop", data: dj(swap) }]);
      live.push([top, { id: `${s + 2}.0.${THREAD}`, event: "amm/hop", data: dj({ type: "revert", txid: tx, tokenId: rec.tokenId, poolId: rec.poolId, at: Number(rec.at) + 61_000, app: "amm", event: "amm/hop", kind: "event", ...(rec.outpoint ? { outpoint: rec.outpoint, bsvReserve: rec.bsvReserve, tokenReserve: rec.tokenReserve } : {}) }) }]);
      live.push([top, { id: `${s + 3}.0.${THREAD}`, event: "amm/hop", data: dj({ ...swap, at: Number(rec.at) + 62_000 }) }]);
      live.push([handles.find((h) => h !== top) ?? top, { id: `${s + 9}.0.${THREAD}`, event: "amm/other", data: dj({ type: "swap" }) }]);
    }
  }
  const requests: Array<[string, string]> = [...feedsAt, ...handles.flatMap((h) => battery(h, tokens[h]!)), ...swapBattery(handles, pools)];
  worlds.push({
    name: `recorded ${name}`, now: maxAt + 30 * 60_000, enabled: ["swap", "discovery", ...handles], identity: Object.fromEntries(handles.map((h) => [h, vals[0] ?? ""])),
    events: tokens, answers, beats, requests, live,
    after: [...handles.flatMap((h) => [[h, `/@${h}/amm/pools`], [h, `/@${h}/amm/stats`], [h, `/@${h}/amm/trades`], [h, `/@${h}/amm/pools/history?from=0`], [h, `/@${h}/amm/trades?txid=${"c0".repeat(32)}`], [h, `/@${h}/amm/candles?tf=1m&from=0&to=99999999999`]] as Array<[string, string]>), ...swapBattery(handles, pools)],
  });
}

// ---------------------------------------------------------------- world 4: fold.test.ts's sequences, each its own token

const T0 = 1_793_000_040_000;
const DAY = 86_400_000;
const tx = (c: string) => c.repeat(64);
const VAL = "02" + "22".repeat(32);
function seqWorld(): World {
  const events: Record<string, Delivered[]> = {};
  const tokenOf = (n: number) => `${n.toString(16).padStart(2, "0").repeat(32)}_${n}`;
  const POOL = `${"aa".repeat(32)}_0`;
  let tokenNo = 0;
  const seqs: Array<(take: (rec: Rec, s: number) => void, TOKEN: string) => void> = [];
  const row = (TOKEN: string, type: string, txid: string, at: number, swaps: number, x: Rec = {}): Rec => ({
    type, txid, tokenId: TOKEN, poolId: POOL, outpoint: `${txid}_0`, bsvReserve: 1000 + swaps, tokenReserve: 5000 - swaps,
    lpPubKey: "02" + "11".repeat(32), liquidityFeeBps: 30, validationFeeBps: 0, commissionBps: 0, validatorIdentityKey: VAL, at, swaps, ...x,
  });
  const buy = (sats: number, tokens: number): Rec => ({ side: "buy", amountIn: sats, amountOut: tokens, feeLp: 0, feeValidator: 0, feeCommission: 0 });
  const sell = (tokens: number, sats: number): Rec => ({ side: "sell", amountIn: tokens, amountOut: sats, feeLp: 0, feeValidator: 0, feeCommission: 0 });
  const revert = (TOKEN: string, txid: string, at: number, standsAt?: string): Rec => ({ type: "revert", txid, tokenId: TOKEN, poolId: POOL, at, ...(standsAt ? { outpoint: `${standsAt}_0`, bsvReserve: 1000, tokenReserve: 5000 } : {}) });
  // two swaps in one minute
  seqs.push((t, K) => { t(row(K, "deploy", tx("a"), T0 - 120_000, 0), 1); t(row(K, "swap", tx("b"), T0 + 50_000, 1, buy(300, 10)), 2); t(row(K, "swap", tx("c"), T0 + 10_000, 2, sell(10, 100)), 3); });
  // a rollback of the minute's high; the only trade's minute removed; re-admitted
  seqs.push((t, K) => {
    t(row(K, "deploy", tx("a"), T0 - 120_000, 0), 1); t(row(K, "swap", tx("b"), T0 + 1_000, 1, buy(200, 10)), 2); t(row(K, "swap", tx("c"), T0 + 2_000, 2, buy(500, 10)), 3);
    t(row(K, "swap", tx("d"), T0 + 3_000, 3, buy(300, 10)), 4); t(row(K, "swap", tx("e"), T0 + 60_000, 4, buy(400, 10)), 5); t(revert(K, tx("c"), T0 + 4_000, tx("b")), 6);
    t(revert(K, tx("e"), T0 + 61_000, tx("d")), 7); t(row(K, "swap", tx("e"), T0 + 185_000, 4, buy(400, 10)), 8);
  });
  // a history-stamped trade arriving after a live one
  seqs.push((t, K) => { const LIVE = T0 + 7 * DAY; t(row(K, "deploy", tx("a"), T0 - 60_000, 0), 1); t(row(K, "swap", tx("b"), LIVE + 5_000, 1, buy(300, 10)), 2); t(row(K, "swap", tx("c"), T0 + 5_000, 2, buy(100, 10)), 3); t(row(K, "swap", tx("d"), T0 + 6_000, 3, buy(200, 10)), 4); });
  // candles: minutes composed into buckets
  seqs.push((t, K) => { t(row(K, "deploy", tx("a"), T0 - 60_000, 0), 1); t(row(K, "swap", tx("b"), T0 + 10_000, 1, buy(100, 10)), 2); t(row(K, "swap", tx("c"), T0 + 40_000, 2, buy(200, 10)), 3); t(row(K, "swap", tx("d"), T0 + 70_000, 3, buy(600, 10)), 4); t(row(K, "swap", tx("e"), T0 + 130_000, 4, buy(50, 10)), 5); });
  // /stats: 24 h edges, the last swap event, rollbacks
  seqs.push((t, K) => {
    const now = T0 + 30_000;
    t(row(K, "deploy", tx("a"), now - 2 * DAY, 0), 1); t(row(K, "swap", tx("b"), now - DAY, 1, buy(100, 10)), 2); t(row(K, "swap", tx("c"), now - DAY + 1, 2, buy(200, 10)), 3);
    t(row(K, "swap", tx("d"), now, 3, sell(10, 300)), 4); t(row(K, "swap", tx("e"), now + 1, 4, buy(400, 10)), 5); t(row(K, "swap", tx("f"), now - 5_000, 5, buy(500, 0)), 6);
    t(row(K, "swap", tx("g"), now - 3 * DAY, 6, buy(700, 10)), 7); t(revert(K, tx("g"), now, tx("f")), 8); t(revert(K, tx("d"), now, tx("c")), 9);
  });
  // /pools/at: a later event with an earlier at
  seqs.push((t, K) => { t(row(K, "deploy", tx("a"), 1000, 0), 1); t(row(K, "swap", tx("b"), 3000, 1, buy(100, 10)), 2); t(row(K, "swap", tx("c"), 2000, 2, buy(100, 10)), 3); });
  // a revert with no outpoint
  seqs.push((t, K) => { t(row(K, "deploy", tx("a"), T0, 0), 1); t(revert(K, tx("a"), T0 + 1), 2); });
  // /amm/lp/fees (pools across two tokens: PA, PB on one, PC on the next)
  const PB = `${"bb".repeat(32)}_0`, PC = `${"cc".repeat(32)}_1`;
  const fee = (x: Rec, feeLp: number | bigint) => ({ ...x, feeLp });
  seqs.push((t, K) => { t(row(K, "deploy", tx("1"), T0, 0), 1); t(row(K, "swap", tx("2"), T0 + 1_000, 1, fee(buy(1000, 10), 3)), 2); t(row(K, "swap", tx("3"), T0 + 2_000, 2, fee(sell(10, 1000), 7)), 3); t(row(K, "swap", tx("4"), T0 + 3_000, 1, { ...fee(buy(500, 5), 2), poolId: PB }), 4); });
  seqs.push((t, K) => { t(row(K, "swap", tx("5"), T0 + 4_000, 1, { ...fee(sell(10, 100), 2n ** 60n + 1n), poolId: PC }), 1); t(row(K, "swap", tx("6"), T0 + 5_000, 2, { ...fee(buy(100, 10), 11), poolId: PC }), 2); });
  const handles: string[] = [];
  const answers: World["answers"] = {};
  const beats: Record<string, Beat[]> = {};
  for (const seq of seqs) {
    const K = tokenOf(++tokenNo);
    handles.push(K);
    const l: Delivered[] = events[K] = [];
    seq((rec, s) => {
      const r = { ...rec, app: "amm", event: "amm/hop", kind: "event" };
      if (r.type === "swap") l.push({ id: `${s}.0.${THREAD}`, event: `amm/output/${String(r.txid)}.0`, data: dj({ ...r, event: `amm/output/${String(r.txid)}.0` }) });
      l.push({ id: `${s}.1.${THREAD}`, event: "amm/hop", data: dj(r) });
      if (r.type === "swap") l.push({ id: `${s}.2.${THREAD}`, event: `chain/tx/${String(r.txid)}`, data: dj(s % 3 === 0 ? { app: "chain", status: "pending" } : { app: "chain", status: "mined", height: 800 + s }) });
    }, K);
    answers[`GET /@${K}/amm/terms`] = terms({ minCommissionBps: 0 });
    beats[K] = [{ sender: VAL, from: "12D3KooWseq", body: cbor({ terms: { minLegSats: 1000 } }) }];
  }
  const pools = [`${"aa".repeat(32)}_0`, PB, PC, `${"99".repeat(32)}_0`];
  return {
    name: "fold.test.ts sequences", now: T0 + 30_000, enabled: ["swap", ...handles, "discovery"], identity: {}, events, answers, beats,
    requests: [...handles.flatMap((h) => battery(h, events[h]!)), ...swapBattery(handles, pools)], live: [], after: [],
  };
}
worlds.push(seqWorld());

// ---------------------------------------------------------------- world 5: the edges

function edgeWorld(): World {
  const E = `${"e1".repeat(32)}_0`, Z = `${"e2".repeat(32)}_7`, F = `${"e3".repeat(32)}_0`, X = `${"e4".repeat(32)}_1`, Y = `${"e5".repeat(32)}_2`, N = `${"e6".repeat(32)}_0`;
  const V1 = "03" + "a1".repeat(32), V2 = "02" + "b2".repeat(32), V3 = "02" + "C3".repeat(32);
  const p = (c: string, v = 0) => `${c.repeat(64)}_${v}`;
  const ev = (s: number, i: number, rec: Rec, name = "amm/hop"): Delivered => ({ id: `${s}.${i}.${THREAD}`, event: name, data: dj({ app: "amm", event: name, kind: "event", ...rec }) });
  const base = (tokenId: string, poolId: string, type: string, txid: string, at: number, x: Rec = {}): Rec => ({ type, txid, tokenId, poolId, outpoint: `${txid}_0`, bsvReserve: 1_000_000, tokenReserve: 2_000_000, lpPubKey: "02" + "11".repeat(32), liquidityFeeBps: 30, validationFeeBps: 5, commissionBps: 25, validatorIdentityKey: V1, at, swaps: 0, ...x });
  const P1 = p("1"), P2 = p("2"), P3 = p("3"), P4 = p("4"), P5 = p("5");
  const events: Record<string, Delivered[]> = {
    [E]: [
      // a deploy past 2^53, a string reserve, a float fee, an integer-like key, a link, bytes, unicode, nested values
      ev(1, 0, { ...base(E, P1, "deploy", tx("1"), T0), bsvReserve: 2n ** 60n + 1n, tokenReserve: "123", liquidityFeeBps: 30.5, "1": "one", zeta: sk.cid.encode({ x: 1 }).cid, blob: new Uint8Array([0, 1, 2, 255]), name: "ünïcödé   \"q\" \\ \u0001 😀", nest: { b: 1, a: [1, 2.5, null, true, -0.000001, 1e21, 123456789012345680000] } }),
      ev(2, 0, { type: "foo", txid: tx("f"), poolId: P1 }), // not a hop: the head moves past it
      ev(3, 0, { type: "swap", txid: tx("2"), poolId: P1 }), // a hop with almost nothing
      ev(4, 0, { ...base(E, P1, "swap", tx("3"), T0 + 1_000, { side: "buy", amountIn: 2n ** 55n + 3n, amountOut: 2n ** 54n, feeLp: 2n ** 53n + 1n, feeValidator: 9, feeCommission: 1, commissionPkh: "", payoutPkh: "aa".repeat(20), swaps: 1 }) }, "amm/output/" + tx("3") + ".0"),
      ev(4, 1, { ...base(E, P1, "swap", tx("3"), T0 + 1_000, { side: "buy", amountIn: 2n ** 55n + 3n, amountOut: 2n ** 54n, feeLp: 2n ** 53n + 1n, feeValidator: 9, feeCommission: 1, commissionPkh: "", payoutPkh: "aa".repeat(20), swaps: 1 }) }),
      ev(5, 0, { ...base(E, P1, "swap", tx("4"), T0 + 2_000, { amountIn: 10, amountOut: 3, feeLp: 5, swaps: 2 }) }), // no side
      ev(6, 0, { ...base(E, P1, "swap", tx("5"), T0 + 2_500, { side: "sell", amountIn: 0, amountOut: 3, feeLp: 1, swaps: 3 }) }), // no tokens
      ev(7, 0, { ...base(E, P1, "swap", tx("6"), T0 + 2_600.5, { side: "sell", amountIn: -5, amountOut: 7.9, feeLp: "12", feeValidator: "1x", swaps: 4 }) }),
      ev(8, 0, { type: "revert", txid: tx("4"), tokenId: E, poolId: P1, at: T0 + 3_000, outpoint: `${tx("3")}_0`, bsvReserve: 5, tokenReserve: 6 }),
      ev(9, 0, base(E, P2, "deploy", tx("7"), T0 + 4_000, { validatorIdentityKey: V2 })), // its validator not beating
      ev(9, 1, base(E, P3, "deploy", tx("8"), T0 + 4_000, { commissionBps: 1 })), // under the market's minimum
      ev(10, 0, base(E, P4, "deploy", tx("9"), T0 + 5_000, { validatorIdentityKey: V3, lpPubKey: null })), // upper-case validator key; lpPubKey null
      ev(11, 0, (({ outpoint: _o, ...r }) => r)(base(E, P2, "close", tx("a"), T0 + 6_000))),
      ev(12, 0, base(E, P5, "deploy", tx("b"), T0 + 7_000)),
      ev(13, 0, base(E, P5, "rescind", tx("c"), T0 + 7_500)),
      ev(14, 0, { type: "revert", txid: tx("b"), tokenId: E, poolId: P5, at: T0 + 8_000 }), // no outpoint: P5 gone
      ev(15, 0, { ...base(E, P4, "swap", tx("d"), 1.5e12, { side: "buy", amountIn: 1000, amountOut: 999, feeLp: 3, swaps: 1 }) }),
      ev(16, 3, { ...base(E, P4, "swap", tx("e"), T0 + 9_000, { side: "sell", amountIn: 1000, amountOut: 1001, feeLp: 3, swaps: 2, "10": "ten", "2": "two" }) }),
      { id: `17.0.${THREAD}`, event: `chain/tx/${tx("3")}`, data: dj({ status: "mined", height: 2n ** 60n }) },
      { id: `17.1.${THREAD}`, event: `chain/tx/${tx("6")}`, data: dj({ status: "mined", height: 812.5 }) },
      { id: `17.2.${THREAD}`, event: `chain/tx/${tx("e")}`, data: dj({ status: "mined", height: 900 }) },
      { id: `18.0.${THREAD}`, event: `chain/tx/${tx("e")}`, data: dj({ status: "mined", height: 901 }) },
      { id: `19.0.${THREAD}`, event: `amm/output/${tx("e")}.0`, data: dj({ type: "deploy", txid: tx("e"), poolId: P4 }) }, // its latest output row is not the swap
      { id: `19.1.${THREAD}`, event: `amm/output/${tx("d")}.0`, data: dj({ app: "amm", ...base(E, P4, "swap", tx("d"), 1.5e12, { side: "buy", amountIn: 1000, amountOut: 999, swaps: 1 }) }) },
    ],
    // zero reserves, listed: the engine throws in the stats
    [Z]: [ev(1, 0, base(Z, p("7", 7), "deploy", tx("70"[0]!), T0, { bsvReserve: 0, tokenReserve: 0 }))],
    // fees of 100 %: no price
    [F]: [ev(1, 0, base(F, p("8"), "deploy", tx("8"), T0, { liquidityFeeBps: 9000, validationFeeBps: 1000, commissionBps: 0 }))],
    // a token whose instance's reads fail (terms 500, positions 404)
    [X]: [ev(1, 0, base(X, p("9"), "deploy", tx("9"), T0))],
    // a token with no events at all
    [Y]: [],
    // a token whose terms are not JSON objects
    [N]: [ev(1, 0, base(N, p("6"), "deploy", tx("6"), T0, { commissionBps: 5 }))],
  };
  const long = "x".repeat(198) + "😀" + "y".repeat(50);
  const answers: World["answers"] = {
    [`GET /@${E}/amm/terms`]: terms({ minCommissionBps: " 5 " }),
    [`GET /@${Z}/amm/terms`]: terms({ minCommissionBps: null }),
    [`GET /@${F}/amm/terms`]: terms([]),
    [`GET /@${X}/amm/terms`]: raw(500, long),
    [`GET /@${Y}/amm/terms`]: terms({ minCommissionBps: 1e2, n: 1.0 }),
    [`GET /@${N}/amm/terms`]: raw(200, "﻿" + "7"),
    [`GET /@${E}/amm/positions?pool=a%2Cb%20c%C3%A9%F0%9F%98%80~!*'()`]: raw(200, JSON.stringify([{ poolId: "x", status: "open", 1: "one", tokenId: "spoof", z: { b: 1, a: 2 } }, 5, "ab😀", null, [1, 2], true])),
    [`GET /@${Z}/amm/positions?pool=a%2Cb%20c%C3%A9%F0%9F%98%80~!*'()`]: raw(200, JSON.stringify({ not: "an array" })),
    [`GET /@${F}/amm/positions?pool=a%2Cb%20c%C3%A9%F0%9F%98%80~!*'()`]: raw(200, Buffer.from([0x5b, 0x22, 0xe2, 0x82, 0x22, 0x2c, 0x22, 0xff, 0xc3, 0x22, 0x5d])),
    [`GET /@${E}/amm/spends?outpoint=a,b,c`]: raw(200, JSON.stringify([{ outpoint: "a", spentBy: "" }, { spentBy: "tx2" }])),
    [`GET /@${Z}/amm/spends?outpoint=a,b,c`]: raw(200, JSON.stringify({ spentBy: "tx1" })),
    [`GET /@${F}/amm/spends?outpoint=a,b,c`]: raw(200, JSON.stringify([null, { spentBy: 5 }, { spentBy: "tx3" }, { spentBy: "tx4" }])),
    [`GET /@${N}/amm/spends?outpoint=a,b,c`]: raw(200, JSON.stringify("abc")),
  };
  const beats: Record<string, Beat[]> = {
    [E]: [
      { sender: V1, from: "12D3KooWa", body: cbor({ terms: { minLegSats: 1000 } }) },
      { sender: V3.toLowerCase(), from: "12D3KooWc", body: cbor({ terms: { minLegSats: 2n ** 60n } }) },
      { sender: "02" + "dd".repeat(32), from: "12D3KooWd", body: cbor({ terms: { minLegSats: 1.5 } }) },
      { sender: "02" + "EE".repeat(32), from: "12D3KooWe", body: cbor({ terms: { minLegSats: "7" } }) },
      { sender: "02" + "ff".repeat(32), from: "12D3KooWf", body: cbor({ terms: 5 }) },
      { sender: "02" + "f0".repeat(32), from: "12D3KooWg", body: "ff" },
      { sender: V1, from: "12D3KooWa2", body: cbor({}) },
    ],
    [Z]: [{ sender: V1, from: "12D3KooWz", body: cbor({ terms: { minLegSats: 0 } }) }],
    [F]: [{ sender: V1, from: "12D3KooWf", body: cbor(null) }],
    [X]: [{ sender: V1, from: "12D3KooWx", body: cbor({ terms: { minLegSats: -3 } }) }],
    [N]: [{ sender: V1, from: "12D3KooWn", body: cbor({ terms: { minLegSats: 1e300 } }) }],
  };
  const handles = [E, Z, F, X, Y, N];
  const pools = [P1, P2, P3, P4, P5, p("7", 7), p("8")];
  return {
    name: "edges", now: T0 + 3_600_000, enabled: ["swap", E, Z, "not-a-token", F, X, Y, N], identity: { [E]: V1, [Z]: V2 }, events, answers, beats,
    requests: [["swap", "/amm/events"], [E, `/@${E}/amm/events`], ...handles.flatMap((h) => battery(h, events[h]!)), ...swapBattery(handles, pools),
      [E, `/@${E}/amm/trades?txid=${tx("3")}`], [E, `/@${E}/amm/trades?txid=${tx("6")}`], [E, `/@${E}/amm/trades?txid=${tx("e")}`], [E, `/@${E}/amm/trades?txid=${tx("d")}`]],
    live: [
      [E, ev(20, 0, { ...base(E, P1, "swap", tx("f"), T0 + 10_000, { side: "buy", amountIn: 50, amountOut: 40, swaps: 5, "3": "x" }) })],
      [E, ev(20, 1, { type: "nope" })],
      [E, ev(21, 0, { type: "revert", txid: tx("f"), tokenId: E, poolId: P1, at: T0 + 11_000 })],
      [X, ev(2, 0, base(X, p("9"), "swap", tx("91"[0]!), T0 + 1, { side: "sell", amountIn: 3, amountOut: 2 }))],
      [E, { id: `22.0.${THREAD}`, event: "amm/hop/x", data: dj({ type: "swap" }) }],
    ],
    after: [[E, `/@${E}/amm/pools`], [E, `/@${E}/amm/stats`], ["swap", "/amm/stats"], ["swap", `/amm/lp/fees?pool=${P1},${p("9")}`], [X, `/@${X}/amm/trades`]],
  };
}
worlds.push(edgeWorld());

// ---------------------------------------------------------------- run, write

// The answers keyed as the fake router looks them up: the request's URL as WHATWG parses it (`'` → %27 in a query).
for (const w of worlds) {
  w.answers = Object.fromEntries(Object.entries(w.answers).map(([k, v]) => { const [m, t] = k.split(" ") as [string, string]; const u = new URL(`http://127.0.0.1:1${t}`); return [`${m} ${u.pathname}${u.search}`, v]; }));
}
const results: unknown[] = [];
for (const w of worlds) {
  const r = await runWorld(w);
  results.push({ world: w, ...r });
  process.stdout.write(`world ${w.name}: ${w.requests.length + w.after.length} requests, ${r.feeds.length} feeds (${r.feeds.reduce((n, f) => n + f.chunks.length, 0)} chunks), ${r.lines.length} lines, ${r.asked.length} instance reads, rows ${r.tables.hops.length}/${r.tables.pools_now.length}/${r.tables.heads.length}\n`);
}
writeFileSync(join(OUT, "worlds.json"), JSON.stringify(results, null, 1) + "\n");
process.stdout.write(`host-go/testdata/reads/worlds.json: ${worlds.length} worlds\n`);
