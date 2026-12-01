// open-exchange#1 acceptance, PORTED TO SKEIN NEXT (plan-ox-port PX4, M3/M4; branch `next`): the Open Exchange host on
// scratch one-key hosts (regtest; the wasm kernel over the host's one SQLite database), through the commands' own code
// (host/cli.ts `firstRun`, `startExchange`) and the front door over HTTP — the admin's requests BRC-104-signed by a
// wallet (AuthFetch), as the pages send them. Every test node: its own SKEIN_HOME and key, SKEIN_NETWORK=regtest, a
// local headers feed, a fake Arcade, libp2p on loopback with bootstrap, DHT and UPnP off (mDNS off by default), Teranode
// off (plan-ox-port F). Images: the test writes its own images folder (the package's, each app by its absolute folder;
// Q2). The admin is the wallet that CLAIMS (Q3): no host key configures an exchange.
//
//   zero config          → NOT RUN on next unless OX_ACCEPT_ZERO=on (it dials the real testnet services)
//   the first run        → swap and discovery born owned by the host's key; discovery's tm_color / ls_color registered by
//                          root's requests (/1color/register, /1color/registerLookup); /amm/admin {} (unclaimed)
//   the gate             → a stranger's request to /amm/configure: 403 at the row's role amm.admin, no entry; the HOST's
//                          key too (root passes only a row naming root)
//   the claim            → POST /amm/claim by the admin's wallet: 200 {fn, result: {claimant}}; the host grants amm.admin
//                          (root's request to /kernel/grant); root stays [host]; a second claim 409 `claimed`
//   defaults, enable     → the admin's /amm/configure; enable's BEEF refused at configureCheck (another token's deploy 400
//                          ERR_BAD_DEPLOY; a BUMP no header holds 400 ERR_BEEF from the chain app's validate; no entry);
//                          the good enable: recorded by the chain stage, the token instance born from image token (the
//                          deploy event, its delivery to /amm/sync, started, terms and market as root's requests)
//   pools, stats, history (B from skein-amm's fixtures: feeds, /pools/at, /pools/history, /trades, /candles, /stats,
//                          /amm/positions, /amm/spends, holders), B's token-change lineage on a second host — host reads,
//                          unchanged
//   the host's relay     → the validator on the race host's own node (Router.dispatch: the same handler): a commission to
//                          another key refused, nothing relayed; 2 and 3 swaps at once → one accepted, the rest
//                          pool_spent; its hop, its fees filed in B's wallet; a request closed mid-call cancelled
//   the cross-host race  → (M4; OX_ACCEPT_CROSS=off skips it) see below
//   five swaps in a row  → (PX5) one taker, five swaps on one pool, each funded by the previous swap's change, each leg
//                          built by the page's own code (skein-amm next's @dcasegr/amm-client, built locally:
//                          AMM_CLIENT_DIR); the funding validated in full at the validator's door; then a funding naming an
//                          unheld transaction by txid refused at once at the door, and the next request accepted
//   0.22.0 live failure  → the chain stage's mined-at-intake and proof-over-rejection, through the image's /submit row
//   swap's pages        → (PX5) the committed pages served by a next host; the page client (built locally) claims and
//                          configures it as the Settings page does (signed rows /amm/claim, /amm/configure)
//   disable / enable again / terms / the paid enable / discovery off-on / restart / swap's pages self-update
//
//   [SKEIN_REPLAY_DIR=<skein checkout>] [SKEIN_KERNEL_BIN=<a native kernel>] [SKEIN_EQUIV_STORE=rocksdb|file] node scripts/accept/ox-accept.ts
//   (built: node dist/scripts/accept/ox-accept.js — what a package install runs)
import { spawn, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { createServer as httpServer, type ServerResponse } from "node:http";
import { createServer } from "node:net";
import { cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";
import { DISCOVERY, SWAP } from "../../host/exchange.ts";
import { IMAGES_DIR, load, OX_ROOT, skein, SWAP_APP_DIR, swapAppVersion } from "../../host/skein.ts";
import { firstRun, main, settings, startExchange, type Env, type Running } from "../../host/cli.ts";
import { changeBps, mergeStats, poolState } from "../../host/pools.ts";
import { commissionPkhFor, swapIdOf } from "../../host/relay.ts";
import { instanceStats } from "../../host/folds/stats.ts";
import { Analytics } from "../../host/analytics.ts";
import type { Hop } from "../../host/folds/hop.ts";
import { record } from "../../host/events.ts";
import { priceOf } from "@dcasegr/amm-engine";

type Sdk = typeof import("@bsv/sdk");
// @bsv/sdk as skein's own dependency (resolved from the skein package).
const sdkCjs = createRequire(fileURLToPath(import.meta.resolve("@dcasegr/skein/package.json"))).resolve("@bsv/sdk");
const sdk = await import(pathToFileURL(sdkCjs).href) as Sdk;
// 0.15.0: the paid enable's payer — AuthFetch and its wallet's keys from the sdk's ESM build, as skein's keyWallet is.
const esm = await import(pathToFileURL(join(dirname(sdkCjs), "../esm/mod.js")).href) as Sdk;
const { Hash, KeyDeriver, LockingScript, MerklePath, P2PKH, PrivateKey, Transaction, UnlockingScript } = sdk;
const sk = await load();
const { keyWallet } = await skein<typeof import("@dcasegr/skein/dist/wallet.js")>("src/wallet.ts");
const { FakeArcade } = await skein<typeof import("@dcasegr/skein/dist/host/fake-arcade.js")>("src/host/fake-arcade.ts");

// ---------------------------------------------------------------- skein next (plan-ox-port PX4): requests, not messages
/**
 * A wallet's request to an instance over HTTP, BRC-104-signed as the pages send it (the sdk's AuthFetch: the handshake
 * at the origin's /.well-known/auth, answered by the host for the instance there — swap at the root), body dag-cbor →
 * {status, body: the answer decoded (dag-cbor or JSON)}. A stock client that hands a 402 back instead of paying it.
 */
async function signedPost(k: ReturnType<typeof sk.hostenv.parseKey>, url: string, body: Uint8Array, type = "application/cbor"): Promise<{ status: number; body: Record<string, any> }> {
  const af = new esm.AuthFetch(keyWallet(k) as never);
  (af as unknown as { handlePaymentAndRetry: (u: string, c: unknown, res: Response) => Promise<Response> }).handlePaymentAndRetry = async (_u, _c, res) => res;
  const res = await af.fetch(url, { method: "POST", headers: { "content-type": type }, body: body as never });
  const bytes = new Uint8Array(await res.arrayBuffer());
  // The reply as AuthFetch hands it carries only the signed headers (x-bsv-*): no content-type. The swap app's rows
  // answer dag-cbor (/amm/configure, /amm/claim) or JSON (/amm/enable, a refusal): dag-cbor tried first.
  let v: unknown = {};
  try { v = sk.cid.decode(bytes); } catch { try { v = JSON.parse(new TextDecoder().decode(bytes)); } catch { /* no body */ } }
  return { status: res.status, body: (v ?? {}) as Record<string, any> };
}
/** The exchange's admin as a wallet (Q3, David 2026-11-30: the admin is the wallet that claimed; the host's key is not it): claim, then configure. */
function adminAt(k: ReturnType<typeof sk.hostenv.parseKey>, origin: string) {
  return {
    claim: () => signedPost(k, `${origin}/amm/claim`, sk.cid.encode({ fn: "claim" }).bytes),
    configure: (body: Record<string, unknown>) => signedPost(k, `${origin}/amm/configure`, sk.cid.encode(body).bytes),
  };
}
/** The libp2p settings every test node runs with (plan-ox-port F: no bootstrap, DHT or UPnP — UPnP is on by default; mDNS off by default). */
const P2P_OFF = ["SKEIN_LIBP2P_BOOTSTRAP=off", "SKEIN_LIBP2P_DHT=off", "SKEIN_LIBP2P_UPNP=off", "SKEIN_TERANODE=off"];
/**
 * The test's own images folder (plan-ox-port Q2): the package's images with every app named by its ABSOLUTE folder (the
 * shipped images name the sibling worktrees relative to themselves), the routes as shipped.
 */
function testImages(dir: string): string {
  for (const img of ["swap", "token", "discovery"]) {
    const j = JSON.parse(readFileSync(join(IMAGES_DIR, img, "etc", "apps.json"), "utf8")) as { install: unknown[]; routes?: unknown[] };
    const install = j.install.map((e) => typeof e === "string" ? resolve(join(IMAGES_DIR, img), e) : e);
    mkdirSync(join(dir, img, "etc"), { recursive: true });
    writeFileSync(join(dir, img, "etc", "apps.json"), `${JSON.stringify({ ...j, install }, null, 2)}\n`);
  }
  return dir;
}
/** 0.18.0: the largest request or reply BEEF the five-swap chain may carry (bytes): a swap alone is ~12.6 KB here. */
const CHAIN_BOUND = 16_000;
/**
 * The page's own client (plan-ox-port PX5): skein-amm next's @dcasegr/amm-client 0.55.x BUILT LOCALLY, by folder —
 * AMM_CLIENT_DIR (default the sibling worktree's web/client; `npm run build` there writes dist/). Its bare imports are
 * the page library's packages (web/ui/node_modules, `npm ci` there: @bsv/sdk 4, @1sat/templates, the engine by
 * `file:../engine`): dist/ is copied into a scratch folder whose node_modules is a link to them, so nothing is written
 * into the worktree and no registry version is involved. The client's own @bsv/sdk (4) is handed back: its objects
 * never mix with this script's sdk (2); bytes cross between them.
 */
const AMM_CLIENT_DIR = resolve(process.env.AMM_CLIENT_DIR ?? join(OX_ROOT, "..", "wt-skein-amm-next", "web", "client"));
let ammLoaded: Promise<any> | undefined;
function ammClient(): Promise<{ PoolTemplate: any; fundingBeef: any; topicAdmitted: any; createClient: any; sdk4: any; sdkVersion: string } | undefined> {
  return (ammLoaded ??= (async () => {
    const dist = join(AMM_CLIENT_DIR, "dist"), mods = join(AMM_CLIENT_DIR, "..", "ui", "node_modules");
    if (!existsSync(join(dist, "index.js")) || !existsSync(join(mods, "@bsv", "sdk"))) return undefined;
    const at = mkdtempSync(join(tmpdir(), "ox-accept-amm-client-"));
    process.on("exit", () => { try { rmSync(at, { recursive: true, force: true }); } catch { /* gone */ } });
    cpSync(dist, join(at, "dist"), { recursive: true });
    cpSync(join(AMM_CLIENT_DIR, "package.json"), join(at, "package.json"));
    symlinkSync(mods, join(at, "node_modules"));
    try {
      const client = await import(pathToFileURL(join(at, "dist", "index.js")).href);
      const pool = await import(pathToFileURL(join(at, "dist", "pool", "index.js")).href);
      const leg = await import(pathToFileURL(join(at, "dist", "market", "swapAction.js")).href);
      const cjs = createRequire(join(at, "package.json")).resolve("@bsv/sdk");
      const sdkVersion = (JSON.parse(readFileSync(join(cjs.slice(0, cjs.lastIndexOf("/dist/")), "package.json"), "utf8")) as { version: string }).version;
      if (!/^4\./.test(sdkVersion)) return undefined;
      const sdk4 = await import(pathToFileURL(join(dirname(cjs), "../esm/mod.js")).href);
      return { PoolTemplate: pool.PoolTemplate, fundingBeef: leg.fundingBeef, topicAdmitted: leg.topicAdmitted, createClient: client.createClient, sdk4, sdkVersion };
    } catch (e) { process.stdout.write(`  (the page client did not load: ${(e as Error).message})\n`); return undefined; }
  })());
}
const ROCKS = process.env.SKEIN_EQUIV_STORE === "rocksdb";
const FILE = process.env.SKEIN_EQUIV_STORE === "file";
const BACKEND = ROCKS ? "rocksdb" : FILE ? "sqlite files, native serve" : "wasm";
const REPLAY_DIR = process.env.SKEIN_REPLAY_DIR;
const kernel = process.env.SKEIN_KERNEL_BIN ?? (REPLAY_DIR ? join(REPLAY_DIR, "kernel-zig/zig-out/bin/skein-kernel") : undefined);

let failures = 0;
const check = (ok: boolean, what: string) => { process.stdout.write(`${ok ? "ok  " : "FAIL"} ${what}\n`); if (!ok) failures++; };
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until<T>(what: string, f: () => Promise<T | undefined> | T | undefined, ms = 30_000): Promise<T | undefined> {
  for (const end = Date.now() + ms; ;) {
    const v = await Promise.resolve().then(f).catch(() => undefined);
    if (v) return v;
    if (Date.now() > end) { process.stdout.write(`  (timed out waiting for ${what})\n`); return undefined; }
    await sleep(150);
  }
}
const freePort = () => new Promise<number>((resolve, reject) => {
  const s = createServer();
  s.once("error", reject);
  s.listen(0, "127.0.0.1", () => { const p = (s.address() as { port: number }).port; s.close(() => resolve(p)); });
});

// ---------------------------------------------------------------- regtest (as skein-amm's amm-setup-accept.ts)
const sha256d = (b: Uint8Array) => createHash("sha256").update(createHash("sha256").update(b).digest()).digest();
const internal = (displayHex: string) => Buffer.from(displayHex, "hex").reverse();
const REGTEST_GENESIS = Buffer.from("0100000000000000000000000000000000000000000000000000000000000000000000003ba3edfd7a7b12b27ac72c3e67768f617fc81bc3888a51323a9fb8aa4b1e5e4adae5494dffff7f2002000000", "hex");
const TARGET = 0x7fffffn << BigInt(8 * (0x20 - 3));
function mine(prev: Uint8Array, merkleRoot: Uint8Array, time: number): Uint8Array {
  const h = Buffer.alloc(80);
  h.writeInt32LE(1, 0);
  Buffer.from(prev).copy(h, 4);
  Buffer.from(merkleRoot).copy(h, 36);
  h.writeUInt32LE(time, 68);
  h.writeUInt32LE(0x207fffff, 72);
  for (let nonce = 0; ; nonce++) {
    h.writeUInt32LE(nonce, 76);
    if (BigInt("0x" + Buffer.from(sha256d(h)).reverse().toString("hex")) <= TARGET) return new Uint8Array(h);
  }
}
const headers: Uint8Array[] = [mine(sha256d(REGTEST_GENESIS), sha256d(Buffer.concat([internal("cb".repeat(32)), internal("cc".repeat(32))])), 1_790_200_000)];
function mineAlone(t: InstanceType<typeof Transaction>, MP: typeof MerklePath = MerklePath): number {
  const height = headers.length + 1;
  const cb = (height * 17 % 256).toString(16).padStart(2, "0").repeat(32);
  t.merklePath = new MP(height, [[{ offset: 0, hash: cb }, { offset: 1, hash: t.id("hex"), txid: true }]]);
  headers.push(mine(sha256d(headers.at(-1)!), sha256d(Buffer.concat([internal(cb), internal(t.id("hex"))])), 1_790_200_000 + height * 600));
  return height;
}
const holder = new PrivateKey("3333", 16);
function deploy(seed: number, sym: string, dec: number) {
  const t = new Transaction();
  t.addInput({ sourceTXID: seed.toString(16).padStart(2, "0").repeat(32), sourceOutputIndex: 0, unlockingScript: UnlockingScript.fromHex("51"), sequence: 0xffffffff });
  const lock = new P2PKH().lock(holder.toPublicKey().toHash());
  const s = new LockingScript().writeOpCode(0x00).writeNumber(21_000_000).writeOpCode(0x6d).writeBin(Array.from(sk.cid.encode({ sym, dec }).bytes)).writeOpCode(0x75);
  t.addOutput({ lockingScript: LockingScript.fromBinary([...s.toBinary(), ...lock.toBinary()]), satoshis: 1 });
  return t;
}

// ---------------------------------------------------------------- pools (0.11.0: GET /amm/pools, /@<id>/amm/pools)
// A pool output as skein-amm writes it (src/pool.zig, docs/AMM.md): the 1Color value prefix, the Pool code
// (its template with the readonly args spliced in at the slots), OP_RETURN, the state (TokenReserve,
// LpPubKey, ValidatorPubKey, ValidatorIdentity, Nonce, LpSatsPkh, LpTokenPkh, the Affirmation; 0.28.0,
// skein-amm 0.55.0 layout 3). The template and its parameter numbers come from the token app's own tree
// (src/fixtures/pool_artifact.zig) as the instance holds it.
const le64 = (v: bigint) => { const b = Buffer.alloc(8); b.writeBigUInt64LE(BigInt.asUintN(64, v)); return b; };
const valueScript = (assetId: Uint8Array, amount: number, lock: InstanceType<typeof LockingScript>) =>
  LockingScript.fromBinary([...new LockingScript().writeBin(Array.from(assetId)).writeNumber(amount).writeOpCode(0x6d).toBinary(), ...lock.toBinary()]);
interface PoolTemplate { code: Buffer; slots: Array<{ offset: number; param: number }>; assetParam: number; feeParams: [number, number, number] }
function templateOf(zig: string): PoolTemplate {
  const hex = /script_hex = "([0-9a-f]+)"/.exec(zig)?.[1];
  const slots = [...zig.matchAll(/\.offset = (\d+), \.param = (\d+)/g)].map((m) => ({ offset: Number(m[1]), param: Number(m[2]) }));
  const param = (n: string) => Number(new RegExp(`param_${n} = (\\d+);`).exec(zig)?.[1] ?? NaN);
  const assetParam = param("asset_id"), feeParams: [number, number, number] = [param("lp_fee_bps"), param("validator_fee_bps"), param("commission_bps")];
  if (!hex || !slots.length || [assetParam, ...feeParams].some(Number.isNaN)) throw new Error("pool_artifact.zig: no script_hex / slots / params");
  return { code: Buffer.from(hex, "hex"), slots: slots.sort((a, b) => a.offset - b.offset), assetParam, feeParams };
}
/** A deploy pool (the lookup's rule: affirmed by its ValidatorIdentity's child keyed by its Nonce), signed by `identity`. */
function poolScript(t: PoolTemplate, o: { assetId: Uint8Array; reserve: number; sats: number; fees: [number, number, number]; lp: string; identity: InstanceType<typeof PrivateKey> }) {
  const code: number[] = [];
  let at = 0;
  for (const s of t.slots) {
    if (t.code[s.offset] !== 0x00) throw new Error(`pool template: no placeholder at ${s.offset}`);
    code.push(...t.code.subarray(at, s.offset));
    code.push(...(s.param === t.assetParam ? [0x20, ...o.assetId] : new LockingScript().writeNumber(o.fees[t.feeParams.indexOf(s.param)]!).toBinary()));
    at = s.offset + 1;
  }
  code.push(...t.code.subarray(at));
  const nonce = createHash("sha256").update(`pool ${o.lp}`).digest();
  const child = new KeyDeriver(o.identity).derivePrivateKey([1, "amm pool"], nonce.toString("hex"), "anyone");
  const lp = Buffer.from(o.lp, "hex"), validator = Buffer.from(child.toPublicKey().toDER() as number[]), identity = Buffer.from(o.identity.toPublicKey().toDER() as number[]);
  // The two LP fee addresses (any 20 bytes to the lookup; the LP key's hash for both here).
  const lpPkh = Buffer.from(Hash.hash160(Array.from(lp)) as number[]);
  const msg = Buffer.concat([Buffer.from("skein-amm affirm 3"), o.assetId, ...o.fees.map((f) => le64(BigInt(f))), le64(BigInt(o.reserve)), le64(BigInt(o.sats)), lp, validator, identity, nonce, lpPkh, lpPkh]);
  const der = Buffer.from(child.sign(Array.from(msg)).toDER() as number[]);
  const state = Buffer.concat([le64(BigInt(o.reserve)), lp, validator, identity, nonce, lpPkh, lpPkh, Buffer.from([der.length]), der]);
  const prefix = new LockingScript().writeBin(Array.from(o.assetId)).writeNumber(o.reserve).writeOpCode(0x6d).toBinary();
  return LockingScript.fromBinary([...prefix, ...code, 0x6a, ...state]);
}
/** A pool event feed's messages (0.14.0: `event: pool`, `data: {tokenId, …row}`), as they come; `other` any other event's; `close` ends it. */
function poolFeed(url: string) {
  const ac = new AbortController();
  const got: Array<Record<string, unknown>> = [];
  const other: string[] = [];
  let status = 0, type = "";
  const done = (async () => {
    const res = await fetch(url, { headers: { accept: "text/event-stream" }, signal: ac.signal });
    status = res.status;
    type = res.headers.get("content-type") ?? "";
    const reader = res.body!.getReader();
    let buf = "";
    for (;;) {
      const { value, done } = await reader.read();
      if (done) return;
      buf += new TextDecoder().decode(value);
      for (let i = buf.indexOf("\n\n"); i >= 0; i = buf.indexOf("\n\n")) {
        const ev = buf.slice(0, i); buf = buf.slice(i + 2);
        const data = /^data: (.*)$/m.exec(ev)?.[1];
        // 0.28.2: a feed sends an SSE comment at once and a keep-alive comment on its interval — not events.
        if (/^event: pool$/m.test(ev) && data !== undefined) got.push(JSON.parse(data)); else if (!/^:/.test(ev)) other.push(ev);
      }
    }
  })().catch(() => {});
  return { got, other, status: () => status, type: () => type, close: () => { ac.abort(); return done; } };
}

// ---------------------------------------------------------------- the headers feed (SSE, hex), as SKEIN_HEADERS_URL
const streams = new Set<ServerResponse>();
const sse = httpServer((req, res) => {
  res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache", connection: "keep-alive" });
  streams.add(res);
  req.on("close", () => streams.delete(res));
  // From the regtest genesis (height 0): a fresh host's image chain starts there.
  res.write(`id: 0\ndata: ${REGTEST_GENESIS.toString("hex")}\n\n`);
  headers.forEach((h, i) => res.write(`id: ${i + 1}\ndata: ${Buffer.from(h).toString("hex")}\n\n`));
});
/** A new block: on every open stream, as a live feed sends it. */
const pushHeader = () => { const i = headers.length; for (const s of streams) s.write(`id: ${i}\ndata: ${Buffer.from(headers[i - 1]!).toString("hex")}\n\n`); };
await new Promise<void>((r) => sse.listen(0, "127.0.0.1", r));
const feedUrl = `http://127.0.0.1:${(sse.address() as { port: number }).port}/headers`;

// ---------------------------------------------------------------- zero config: `open-exchange`, nothing set
/** `open-exchange` (the bin, no arguments) in a clean SKEIN_HOME with nothing else set; a wallet claims swap; stopped. */
async function zeroConfig(): Promise<void> {
  const zhome = join(mkdtempSync(join(tmpdir(), "ox-zero-")), "home");
  const bin = join(OX_ROOT, "bin", "open-exchange.js");
  const busy = await new Promise<boolean>((resolve) => { const s = createServer(); s.once("error", () => resolve(true)); s.listen(8100, () => s.close(() => resolve(false))); });
  if (busy) { check(false, "zero config: port 8100 (the default) is taken on this box: stop what holds it, or OX_ACCEPT_ZERO=off"); return; }
  const out: string[] = [];
  const child = spawn(process.execPath, [bin], { env: { HOME: process.env.HOME, PATH: process.env.PATH, SKEIN_HOME: zhome }, stdio: ["ignore", "pipe", "pipe"] });
  // 0.23.1: the bin's `run` stamps every line (an ISO UTC prefix): matched after it.
  const take = (tag: string) => (b: Buffer) => { for (const l of b.toString("utf8").split("\n").filter(Boolean).map((x) => x.replace(/^\d{4}-\d\d-\d\dT[\d:.]+Z /, ""))) { out.push(`${tag}${l}`); if (process.env.VERBOSE) process.stdout.write(`  z ${tag}${l}\n`); } };
  child.stdout.on("data", take(""));
  child.stderr.on("data", take("ERR "));
  let exited: number | null | undefined;
  child.on("exit", (c) => { exited = c; });
  const t0 = Date.now();
  try {
    const ready = await until("the first run's ready line", () => exited !== undefined ? "exited" : out.find((l) => /^open-exchange: ready — open http:\/\/127\.0\.0\.1:8100\//.test(l)), 15 * 60_000);
    check(!!ready && ready !== "exited", `zero config: \`open-exchange\` with only SKEIN_HOME set: ready in ${Math.round((Date.now() - t0) / 1000)} s (${ready ?? "no ready line"})`);
    const firstLines = out.filter((l) => /^open-exchange: /.test(l) || /Arcade callback token made/.test(l));
    process.stdout.write(`  the first run's own lines:\n${firstLines.map((l) => `    ${l}`).join("\n")}\n`);
    if (process.env.OX_ZERO_LOG) writeFileSync(process.env.OX_ZERO_LOG, out.join("\n") + "\n");
    const henv = existsSync(join(zhome, "host.env")) ? readFileSync(join(zhome, "host.env"), "utf8") : "";
    const keys = henv.split("\n").filter((l) => /^SKEIN_/.test(l)).map((l) => l.split("=")[0]).sort().join(" ");
    check(keys === "SKEIN_ARC_TOKEN SKEIN_KEY_FILE SKEIN_NETWORK SKEIN_ROOT_INSTANCE SKEIN_STORE_SQLITE", `zero config: host.env holds only ${keys}`);
    check(/^SKEIN_NETWORK=test$/m.test(henv) && /^SKEIN_ARC_TOKEN=[0-9a-f]{64}$/m.test(henv) && !/BOOTSTRAP/.test(henv), "zero config: host.env names network test and a made SKEIN_ARC_TOKEN, and no bootstrap line");
    check(existsSync(join(zhome, "key")) && /^[0-9a-f]{64}$/.test(readFileSync(join(zhome, "key"), "utf8").trim()), "zero config: the host's key made");
    check(out.some((l) => l.includes("broadcast events → Arcade https://testnet.arcade.1sat.app")), "zero config: the log names the testnet Arcade (the network's default)");
    check(out.some((l) => /libp2p: the host node, peer .*bootstrap \/dns4\/p2p\.testnet\.openex\.dev\/tcp\/7534\/p2p\/16Uiu2HAmVN7Cc7TrFGVrbdoV1mMGBF8LQBvPZ5trzgPArfagBRSB/.test(l)), "zero config: the host node's bootstrap is the testnet overlay node (ovh), the network's default");
    const Z = "http://127.0.0.1:8100";
    const zget = async (p: string) => { const r = await fetch(`${Z}${p}`); return r.status === 200 ? await r.json() as Record<string, unknown> : undefined; };
    const wk = await zget(`/@${SWAP}/.well-known/skein`) ?? await zget("/.well-known/skein");
    check(wk?.handle === SWAP && typeof wk.identity === "string", `zero config: swap exists (${JSON.stringify(wk)})`);
    const disc = await fetch(`${Z}/@${DISCOVERY}/1color/listTopicManagers`);
    check([200, 404].includes(disc.status) && out.some((l) => /made .*discovery/.test(l)), `zero config: discovery made (stopped until swap's switch: ${disc.status})`);
    check((await fetch(`${Z}/`)).status === 200, "zero config: GET / serves swap's pages");
    const zadmin = sk.hostenv.parseKey("1f".repeat(32), "zero admin");
    await adminAt(zadmin, Z).claim();
    const zc = await until("the zero-config claim", async () => { const a = await zget(`/@${SWAP}/amm/admin`) as { claimant?: string } | undefined; return a?.claimant ? a : undefined; }, 60_000);
    check(zc?.claimant === zadmin.toPublicKey().toString(), `zero config: a wallet claims swap (/amm/admin ${JSON.stringify(zc)})`);
  } finally {
    if (exited === undefined) {
      child.kill("SIGTERM");
      await until("the zero-config host to stop", () => exited !== undefined ? true : undefined, 120_000);
      if (exited === undefined) child.kill("SIGKILL");
    }
    if (process.env.KEEP) process.stdout.write(`kept ${zhome}\n`); else rmSync(dirname(zhome), { recursive: true, force: true });
  }
}
// skein next (plan-ox-port F): the zero-config run dials the real testnet services — never by default here; only
// OX_ACCEPT_ZERO=on runs it (the released line ran it unless =off).
if ((process.env.OX_ACCEPT_ZERO ?? "").toLowerCase() === "on") await zeroConfig().catch((e) => check(false, `zero config threw: ${(e as Error).stack}`));
else process.stdout.write("  (zero config skipped: it dials the real testnet; OX_ACCEPT_ZERO=on runs it)\n");

// ---------------------------------------------------------------- the hosts under test (plan-go-host-g3-g5.md G5(d))
/**
 * The `Hosts` seam: what the acceptance runs as "the Open Exchange host". OX_ACCEPT_HOST=node (the default): this
 * package's own TypeScript host in this process (host/cli.ts firstRun, main, startExchange — unchanged). OX_ACCEPT_HOST=go:
 * the ONE executable (OX_BIN, default host-go/bin/open-exchange-linux-amd64, built by host-go/scripts/build.sh) as a
 * child process on the same prepared home: firstRun = `open-exchange run` until its exchange is up, its "made …" lines
 * read, then stopped (SIGTERM); main = the binary with those arguments; startExchange = `open-exchange run` with
 * SKEIN_TEST_CONTROL=on, its lines into the test's, and the in-process reaches mapped (G5(d)'s table): the exchange's
 * and the router's idle → the test op `idle`; rootRequest → the test op `local` with a request the test signs with the
 * home's key file; an instance's tip and grants, host.db → the files, read only. OX1 (milestone G5a) runs the first
 * run, the gate and the claim (the sections down to the claim) and the pages on the go target. OX2 (the exchange)
 * adds A's deploy and its enable, disable / enable again, one token's terms, the paid enable, discovery on / off and
 * the restarts' reconcile; an instance's chain tip and route table → the test ops chain-tip and routes, its heads and
 * blocks → its store file read only. OX4 (the reads) runs swap's reads before any token and the pools, stats and
 * history sections; the folds → the test op folds-ensure, the analytics store → the TypeScript Analytics over the
 * binary's analytics.sqlite, an instance's event index → GET /@<h>/events/<name>. OX5 runs the rest: every host of the
 * relay sections (the race hosts, the relaying host, the pages host, M4's pairs) through this seam; P2PHost's reads →
 * the test ops p2p, p2p-connect, p2p-subscribers; the taps on P2PHost.fetch → the binary's recording transport (test
 * ops frames and fault); the swap pages' upgrade with a packaged app read from a folder → OX_SWAP_APP_DIR. Every
 * section the Node target runs runs on the go target (the zero-config section on neither by default).
 */
const GO = (process.env.OX_ACCEPT_HOST ?? "node") === "go";
if (!["node", "go"].includes(process.env.OX_ACCEPT_HOST ?? "node")) throw new Error(`OX_ACCEPT_HOST is node (default) or go, not ${process.env.OX_ACCEPT_HOST}`);
const OX_BIN = resolve(process.env.OX_BIN ?? join(OX_ROOT, "host-go", "bin", "open-exchange-linux-amd64"));
interface Hosts {
  firstRun: (sk: Parameters<typeof firstRun>[0], env: Env, o?: { imagesDir?: string }) => ReturnType<typeof firstRun>;
  main: (argv: string[], env: Env) => Promise<number>;
  startExchange: (sk: Parameters<typeof startExchange>[0], env: Env, o?: { imagesDir?: string; swapAppDir?: string }) => Promise<Running>;
}
/** A request the binary's nodes sent a peer, as its test op `frames` records it (skein host-go compose/testtap.go). */
interface GoFrame { handle: string; peer: string; method: string; path: string; query: string; topics: string; hex: string; status?: number; error?: string }
/** The go target's libp2p facade (OX5): P2PHost's reads as the binary's test ops, plus its recording transport. */
type GoP2P = { frames: (clear?: boolean) => Promise<GoFrame[]>; fault: (match: string, when: "before" | "after") => Promise<void> };
function goHosts(bin: string): Hosts {
  if (!existsSync(bin)) throw new Error(`OX_ACCEPT_HOST=go: no binary at ${bin} (host-go/scripts/build.sh, or OX_BIN)`);
  const homeOf = (env: Env) => env.vars.SKEIN_HOME!;
  /** `open-exchange run` on env's home until its exchange is up (its "swap's events wired" line) or it exits. */
  const spawnRun = async (env: Env, extra: Record<string, string> = {}) => {
    const child = spawn(bin, ["run"], { env: { ...env.vars, ...extra } as NodeJS.ProcessEnv, stdio: ["ignore", "pipe", "pipe"] });
    const own: string[] = [];
    let exited: number | null | undefined;
    const exit = new Promise<void>((r) => child.on("exit", (c) => { exited = c; r(); }));
    const take = (to: (l: string) => void) => { let buf = ""; return (b: Buffer) => { buf += b.toString("utf8"); for (let i = buf.indexOf("\n"); i >= 0; i = buf.indexOf("\n")) { const l = buf.slice(0, i); buf = buf.slice(i + 1); own.push(l); to(l); } }; };
    child.stdout!.on("data", take(env.out));
    child.stderr!.on("data", take(env.err));
    const up = await until("open-exchange run: its exchange up", () => exited !== undefined ? "exited" : own.some((l) => l.startsWith("open-exchange: swap's events wired")) ? "up" : undefined, 180_000);
    const stop = async () => {
      if (exited === undefined) {
        child.kill("SIGTERM");
        await Promise.race([exit, sleep(120_000)]);
        if (exited === undefined) { child.kill("SIGKILL"); await exit; }
      }
      return exited;
    };
    return { up: up === "up", own, stop, exited: () => exited };
  };
  return {
    firstRun: async (_sk, env) => {
      const r = await spawnRun(env);
      await r.stop();
      // The TypeScript host's lines: "made <settings | the host's key …>" one each, then "made swap (…), discovery (…), …".
      const made = r.own.flatMap((l) => /^open-exchange: made (.*)$/.exec(l)?.[1]?.split(/, (?=(?:swap|discovery|discovery's) )/) ?? []);
      return { made, ...(r.up ? {} : { failed: true }) };
    },
    main: async (argv, env) => {
      const r = spawnSync(bin, argv, { env: env.vars as NodeJS.ProcessEnv, encoding: "utf8" });
      for (const l of r.stdout.split("\n").filter(Boolean)) env.out(l);
      for (const l of r.stderr.split("\n").filter(Boolean)) env.err(l);
      return r.status ?? 1;
    },
    startExchange: async (_sk, env, o = {}) => {
      const home = homeOf(env);
      // OX5: a packaged swap app from a folder (cli.ts startExchange's swapAppDir) → the binary's OX_SWAP_APP_DIR.
      const r = await spawnRun(env, { SKEIN_TEST_CONTROL: "on", ...(o.swapAppDir ? { OX_SWAP_APP_DIR: o.swapAppDir } : {}) });
      if (!r.up) { await r.stop(); throw new Error(`open-exchange run exited (${r.exited()}) before its exchange was up`); }
      const sock = join(home, sk.control.CONTROL_SOCKET);
      const op = async (line: Record<string, unknown>) => {
        const a = await sk.control.controlRequest(sock, line as never, 600_000) as unknown as Record<string, any> | undefined;
        if (!a) throw new Error(`no host answers on ${sock}`);
        if (!a.ok) throw new Error(a.error);
        return a;
      };
      const idle = async () => { await op({ op: "idle" }); };
      const db = new sk.instances.HostDb(join(home, "host.db"), { readOnly: true });
      const tip = async (h: string) => {
        const st = sk.stores.openStoreFile(sk.indexStore.storeSpec(db.get(h)!), { readOnly: true }) as unknown as { state(): { log: unknown }; close(): void };
        try { return st.state().log; } finally { st.close(); }
      };
      const wallet = keyWallet(sk.hostenv.parseKey(readFileSync(join(home, "key"), "utf8").trim(), "the host's key"));
      const exchange = {
        idle,
        /** Root's request (the host key's signed record, signed here from the key file) through the test op `local`: refused or ≥ 400 → thrown with its answer. */
        rootRequest: async (h: string, path: string, body: Record<string, unknown>) => {
          const recipient = db.get(h)?.identity;
          if (!recipient) throw new Error(`no instance ${h}`);
          const request = await sk.raw.signRequest(wallet as never, { recipient, payload: sk.raw.requestPayload("POST", path, body) });
          const a = await op({ op: "local", handle: h, record: Buffer.from(sk.cid.encode(request).bytes).toString("base64") });
          if (a.status >= 400) throw Object.assign(new Error(`${path}: ${a.status} ${a.code ?? ""} ${a.reason ?? ""}`), { answer: { status: a.status, code: a.code, reason: a.reason } });
          return { status: a.status as number, body: Buffer.from(a.body ?? "", "base64") };
        },
        holders: async (h: string, role: string) => {
          const t = localTarget(env.vars, h, keyWallet(admin));
          try {
            const v = await t.view();
            const root = v.heads.find((x) => x.name === "grants")?.root;
            const g = root ? await v.store.get(root) as { roles?: Record<string, Uint8Array[]> } : undefined;
            return (g?.roles?.[role] ?? []).map((b) => Buffer.from(b).toString("hex"));
          } finally { await t.close(); }
        },
      };
      /** f over a fresh read-only view of h's store file (its heads now, its blocks). */
      const viewOf = async <T>(h: string, f: (v: Awaited<ReturnType<ReturnType<typeof localTarget>["view"]>>) => Promise<T>) => {
        const t = localTarget(env.vars, h, keyWallet(admin));
        try { return await f(await t.view()); } finally { await t.close(); }
      };
      const kernelOf = (h: string) => ({
        idle,
        tip: () => tip(h),
        /** The host chain's tip (the test op chain-tip; none yet → undefined, as the kernel's chainTip). */
        chainTip: async () => {
          const a = await op({ op: "chain-tip", handle: h }).catch((e: Error) => { if (/no host chain/.test(e.message)) return undefined; throw e; });
          return a && { height: a.height as number, hash: a.hash as string, root: a.root as string };
        },
        /** Its route table (the test op routes). */
        routes: async () => ({ rows: (await op({ op: "routes", handle: h })).result as Array<Record<string, unknown>> }),
        /** kernel.call("head", name): the head's root, read from its store file. */
        call: async (fn: string, name: string) => {
          if (fn !== "head") throw new Error(`the go target: kernel.call(${JSON.stringify(fn)}) is not mapped`);
          return await viewOf(h, async (v) => v.heads.find((x) => x.name === name)?.root);
        },
        store: { get: async (c: never) => await viewOf(h, async (v) => await v.store.get(c)) },
      });
      // OX4: the reads' reaches — the folds (the test op folds-ensure), the analytics store (the TypeScript Analytics over
      // the binary's analytics.sqlite: the same schema), an instance's event index (GET /@<h>/events/<name>, its
      // records' DAG-JSON kept exact).
      let an: Analytics | undefined;
      const pools = {
        folds: { ensure: async (id: string) => { await op({ op: "folds-ensure", tokenId: id }); } },
        get store() { return an ??= new Analytics(join(home, "analytics.sqlite")); },
      };
      const port = Number(/^SKEIN_ROUTER_PORT=(\d+)$/m.exec(readFileSync(join(home, "host.env"), "utf8"))?.[1]);
      const events = {
        read: async (h: string, q: { name: string }) => {
          const res = await fetch(`http://127.0.0.1:${port}/@${h}/events/${q.name.split("/").map(encodeURIComponent).join("/")}`);
          if (res.status !== 200) throw new Error(`GET /@${h}/events/${q.name}: ${res.status}`);
          const big = (_k: string, v: unknown, c?: { source?: string }) => typeof v === "number" && !Number.isSafeInteger(v) && c?.source && /^-?\d+$/.test(c.source) ? BigInt(c.source) : v;
          const raw = (_k: string, v: unknown) => typeof v === "bigint" ? (JSON as unknown as { rawJSON(t: string): unknown }).rawJSON(v.toString()) : v;
          return (JSON.parse(await res.text(), big) as Array<{ id: string; event: string; record: unknown }>).map((d) => ({ id: d.id, event: d.event, data: JSON.stringify(d.record, raw) }));
        },
      };
      // OX5: the router's libp2p host (P2PHost) → the test ops p2p (peerId, handlesOn), p2p-connect, p2p-subscribers;
      // the acceptance's taps on P2PHost.fetch (M4's `tap`, the several-instances `syncTap`) → the binary's recording
      // transport: `frames` (every request its nodes sent a peer, with its status or error) and `fault` (one request
      // whose path ends with `match` dropped before it is sent, or its answer after it came — the tap's two texts).
      const p2p = {
        peerId: async (h: string) => (await op({ op: "p2p", handle: h })).peerId as string,
        handlesOn: async (h: string) => (await op({ op: "p2p", handle: h })).handlesOn as string[],
        connect: async (h: string, peer: string, addrs: string[] = []) => { await op({ op: "p2p-connect", handle: h, peer, addrs }); },
        subscribers: async (h: string, topic: string) => (await op({ op: "p2p-subscribers", handle: h, topic })).result as string[],
        frames: async (clear = false) => (await op({ op: "frames", ...(clear ? { clear: true } : {}) })).result as GoFrame[],
        fault: async (match: string, when: "before" | "after") => { await op({ op: "fault", match, when, once: true }); },
      };
      const router = { settled: idle, hydrate: async (h: string) => ({ kernel: kernelOf(h) }), events, p2p };
      return { host: { router }, exchange, pools, db, stop: async () => { await r.stop(); db.close(); an?.close(); } } as unknown as Running;
    },
  };
}
const hosts: Hosts = GO ? goHosts(OX_BIN) : { firstRun, main, startExchange };
if (GO) process.stdout.write(`  (the go target: ${OX_BIN}; every section — G5a's, OX2's, OX4's, the relay's (OX3), the upgrade from a folder (OX_SWAP_APP_DIR) — through the binary)\n`);

// ---------------------------------------------------------------- the host
const home = mkdtempSync(join(tmpdir(), "ox-accept-"));
const imagesDir = testImages(join(home, "images"));
// 0.13.0: the token app's fixtures' validator identity (skein-amm gen/vectors: key(0x7f)), so the fixture pool
// of the history checks is listed under this host's beating validator.
const shared = new PrivateKey("7f".repeat(32), 16);
const SHARED = shared.toPublicKey().toString();
const admin = sk.hostenv.parseKey("0f".repeat(32), "admin");
const ADMIN = admin.toPublicKey().toString();
writeFileSync(join(home, "key"), `${shared.toHex()}\n`, { mode: 0o600 });
const arcade = await FakeArcade.start();
const port = await freePort(), hostPort = await freePort(), p2pPort = await freePort();
const lines: string[] = [];
writeFileSync(join(home, "host.env"), [
  `SKEIN_KEY_FILE=${join(home, "key")}`,
  ...(ROCKS ? [`SKEIN_STORE_ROCKSDB=${join(home, "store-rocksdb")}`] : FILE ? [] : [`SKEIN_STORE_SQLITE=${join(home, "store.sqlite")}`]),
  `SKEIN_ROOT_INSTANCE=${SWAP}`,
  "SKEIN_NETWORK=regtest",
  `SKEIN_ROUTER_PORT=${port}`,
  `SKEIN_HOST_PORT=${hostPort}`,
  `SKEIN_HEADERS_URL=${feedUrl}`,
  `SKEIN_ARC_URL=${arcade.url}`, "SKEIN_ARC_TOKEN=t", `SKEIN_ARC_EVENTS_URL=${arcade.eventsUrl}`,
  `SKEIN_LIBP2P_LISTEN=/ip4/127.0.0.1/tcp/${p2pPort}`, ...P2P_OFF,
  ...(kernel ? [`SKEIN_KERNEL_BIN=${kernel}`] : []),
  "",
].join("\n"));
const env: Env = { vars: { HOME: process.env.HOME, PATH: process.env.PATH, SKEIN_HOME: home }, out: (l) => { lines.push(l); if (process.env.VERBOSE) process.stdout.write(`  | ${l}\n`); }, err: (l) => { lines.push(`ERR ${l}`); process.stdout.write(`  ! ${l}\n`); } };
const R = `http://127.0.0.1:${port}`;
const get = async (path: string, host?: string) => { const r = await fetch(`${R}${path}`, host ? { headers: { host } } : {}); return { status: r.status, text: await r.text() }; };
const getJson = async (path: string) => { const r = await get(path); return r.status === 200 ? JSON.parse(r.text) : undefined; };
const { localTarget } = await skein<typeof import("@dcasegr/skein/dist/client/target.js")>("src/client/target.ts");
/** An instance's holders of `role` (root by default), read from its store (running or stopped), sorted. */
const rootOf = async (_x: Running, h: string, role = "root") => {
  const t = localTarget(settings(sk, env, { imagesDir }).vars, h, keyWallet(admin));
  try {
    const v = await t.view();
    const root = v.heads.find((x) => x.name === "grants")?.root;
    const g = root ? await v.store.get(root) as { roles?: Record<string, Uint8Array[]> } : undefined;
    return (g?.roles?.[role] ?? []).map((b) => Buffer.from(b).toString("hex")).sort();
  } finally { await t.close(); }
};
const stores: Array<{ spec: string; h: string }> = [];
const keep = (x: Running, h: string) => { const r = x.db.get(h); if (r && !stores.some((s) => s.h === h)) stores.push({ spec: sk.indexStore.storeSpec(r), h }); };

let x: Running | undefined;
try {
  const dA = deploy(0x41, "AAA", 5);
  const A = `${dA.id("hex")}_0`;
  const tmA = `tm_color_${A}`, lsA = `ls_color_${A}`, ammA = `ls_amm_${A}`;

  // ------------------------------------------------ the first run (host.env and the key given: it makes the instances)
  const t0 = Date.now();
  const fr = await hosts.firstRun(sk, env, { imagesDir });
  check(!fr.failed && fr.made.some((m) => m.startsWith(`${SWAP} `)) && fr.made.some((m) => m.startsWith(`${DISCOVERY} `)), `the first run: made ${fr.made.join("; ")} (${Date.now() - t0} ms)`);
  check(lines.some((l) => /made .*swap \(the pages; owned by the host's key, unclaimed\)/.test(l)), "the first run says: swap made, owned by the host's key, unclaimed");
  check(readFileSync(join(home, "host.env"), "utf8").includes("SKEIN_ARC_TOKEN=t\n") && !readFileSync(join(home, "host.env"), "utf8").includes("#"), "the given host.env kept as it was (its lines win; nothing appended)");
  const old = await hosts.main(["setup"], { ...env, err: (l) => lines.push(`ERR ${l}`) });
  check(old === 2 && lines.some((l) => /open-exchange setup: gone since 0\.6\.0/.test(l)), `open-exchange setup: gone (exit ${old})`);
  const again = await hosts.firstRun(sk, env, { imagesDir });
  check(!again.failed && again.made.length === 0, "the first run again: a no-op (everything exists)");
  if (ROCKS) await sleep(1500); // the one-shot's kernel process lets the database go

  // ------------------------------------------------ run
  x = await hosts.startExchange(sk, settings(sk, env, { imagesDir }), { imagesDir });
  const r = x.host.router;
  await x.exchange.idle();
  keep(x, SWAP); keep(x, DISCOVERY);
  check(lines.some((l) => l.includes(`swap: pages at ${swapAppVersion()} (the package's)`)), `run: swap's pages at the package's version (${swapAppVersion()}): nothing installed`);
  check((await rootOf(x, SWAP)).join() === SHARED, `swap: born owned by the host's key — root [host] (${(await rootOf(x, SWAP)).map((k) => k.slice(0, 8)).join(", ")})`);
  check((await rootOf(x, DISCOVERY)).join() === SHARED, "discovery: born owned by the host's key");
  const card = async (path: string) => await getJson(path) as { handle?: string; identity?: string; claimed?: boolean } | undefined;
  const swapId = x.db.get(SWAP)!.identity!;
  const c0 = await card("/.well-known/skein");
  check(c0?.handle === SWAP && c0.identity === swapId && c0.claimed === true, `GET /.well-known/skein at swap: claimed true (the host holds root) (${JSON.stringify(c0)})`);
  check(JSON.stringify(await getJson(`/@${SWAP}/amm/admin`)) === "{}" && JSON.stringify(await getJson("/amm/admin")) === "{}", "GET /amm/admin (bare host and /@swap/): {} — no claimant");
  const held = async (key: string) => (await getJson(`/skeins?key=${key}`) as Array<{ handle: string }> | undefined)?.map((h) => h.handle) ?? [];
  check((await held(ADMIN)).length === 0 && (await held(SHARED)).includes(SWAP), `/skeins?key=: the admin holds nothing; the host's key holds swap (${(await held(SHARED)).join(", ")})`);

  // ------------------------------------------------ the gate: a stranger's request to /amm/configure is refused at its role, nothing written
  const other = sk.hostenv.parseKey("0d".repeat(32), "other");
  const OTHER = other.toPublicKey().toString();
  const swapTip = async () => String(await (await r.hydrate(SWAP)).kernel.tip());
  {
    const t0 = await swapTip();
    const g = await adminAt(other, R).configure({ fn: "defaults", args: { market: { minCommissionBps: 9 } } });
    check(g.status === 403 && g.body.code === "ERR_FORBIDDEN" && (await swapTip()) === t0 && JSON.stringify(await getJson(`/@${SWAP}/amm/defaults`)) === '{"enablePriceSats":null}', `a stranger's defaults to /amm/configure (unclaimed swap): 403 ${String(g.body.code)} at the row's role amm.admin, no entry, nothing written (${JSON.stringify(await getJson(`/@${SWAP}/amm/defaults`))})`);
  }
  // Q3: root does not pass amm.admin's row either (skein next: root passes only a row naming root) — the host's own key refused.
  {
    const hostKeyed = await x.exchange.rootRequest(SWAP, "/amm/configure", { fn: "defaults", args: { market: { minCommissionBps: 9 } } }).then(() => "taken", (e: { answer?: { status?: number; code?: string } }) => `${e.answer?.status} ${e.answer?.code}`);
    check(hostKeyed === "403 ERR_FORBIDDEN", `the host's key (root on swap) to /amm/configure: refused (${hostKeyed}) — the admin is the wallet that claims`);
  }

  // ------------------------------------------------ the claim: the admin's own {fn: "claim"} to /amm/claim (BRC-104), as the Settings page sends it
  const adm = adminAt(admin, R);
  const cl = await adm.claim();
  check(cl.status === 200 && cl.body.fn === "claim" && cl.body.result?.claimant === ADMIN, `POST /amm/claim by the admin's wallet (AuthFetch): 200 ${JSON.stringify(cl.body)}`);
  const claimedBy = await until("swap's /amm/admin names the admin", async () => { const a = await getJson(`/@${SWAP}/amm/admin`) as { claimant?: string } | undefined; return a?.claimant ? a : undefined; });
  check(claimedBy?.claimant === ADMIN && typeof (claimedBy as { since?: unknown }).since === "number", `the claim by the admin key: /amm/admin ${JSON.stringify(claimedBy)}`);
  const granted = await until("amm.admin granted", async () => { await x!.exchange.idle(); const g = await rootOf(x!, SWAP, "amm.admin"); return g.length ? g : undefined; });
  check(granted?.join() === ADMIN && lines.some((l) => l.includes(`claimed: amm.admin on swap granted to ${ADMIN}`)), `the host reacted to claimed: amm.admin on swap = [admin] (${granted?.map((k) => k.slice(0, 8)).join(", ")})`);
  check((await rootOf(x, SWAP)).join() === SHARED && !(await held(ADMIN)).includes(SWAP), `the admin is not root: root [host]; /skeins?key=<admin> does not list swap ([${(await held(ADMIN)).join(", ")}])`);
  const cl2 = await adminAt(other, R).claim();
  check(cl2.status === 409 && cl2.body.error?.code === "claimed", `a second claim by another key: 409 ${JSON.stringify(cl2.body)}`);
  await r.settled();
  await (await r.hydrate(SWAP)).kernel.idle();
  await x.exchange.idle();
  check((await getJson(`/@${SWAP}/amm/admin`) as { claimant?: string }).claimant === ADMIN && (await rootOf(x, SWAP, "amm.admin")).join() === ADMIN && !(await rootOf(x, SWAP, "amm.admin")).includes(OTHER) && (await held(OTHER)).length === 0, "a second claim by another key: refused — /amm/admin and amm.admin unchanged");
  check(x.db.get(DISCOVERY)?.status === "disabled", `run: reconciled — swap's discovery is off, discovery stopped (${x.db.get(DISCOVERY)?.status})`);
  check((await get("/")).status === 200 && /<html/i.test((await get("/")).text), "GET / at the bare host: swap's pages (SKEIN_ROOT_INSTANCE)");
  check(JSON.stringify(await getJson(`/@${SWAP}/amm/tokens`)) === "[]" && JSON.stringify(await getJson(`/@${SWAP}/amm/discovery`)) === '{"on":false}', "swap: /amm/tokens [] and /amm/discovery {on:false}");

  /**
   * Another exchange claimed by the admin's wallet (Q3: no host key configures; a real admin claims, then configures):
   * the claim, the host's grant of amm.admin awaited → the admin's requests there.
   */
  const claimedAt = async (run: Running, origin: string) => {
    const a = adminAt(admin, origin);
    const c = await a.claim();
    const g = await until(`amm.admin granted at ${origin}`, async () => { await run.exchange.idle(); return (await run.exchange.holders(SWAP, "amm.admin")).includes(ADMIN) ? true : undefined; });
    check(c.status === 200 && !!g, `${origin}: claimed by the admin's wallet (${c.status}), amm.admin granted by its host`);
    return a;
  };
  /** The admin's request to /amm/configure (BRC-104, as the Settings page sends it): its answer. */
  const send = async (body: Record<string, unknown>) => await adm.configure(body);

  // ------------------------------------------------ the go target (OX4): swap's reads before any token, the analytics file
  // The pool reads' sections below (pools, stats, history B, …) need a token instance (the enable: OX2) and swaps (the
  // relay: OX3); their answers are checked byte for byte against the TypeScript host's in Go (host-go/pools, worlds.json).
  // What runs here: the swap-wide reads with no token, as the TypeScript host answers them; the feed; the file.
  if (GO) {
    const pool = `${"ab".repeat(32)}_0`;
    const ok200: Array<[string, string]> = [
      ["/amm/pools", "[]"], ["/amm/stats", "[]"], [`/amm/stats?ids=${pool}`, "[]"], [`/amm/positions?pool=${pool}`, "[]"],
      ["/amm/spends?outpoint=a,%20b%20,,c", '[{"outpoint":"a"},{"outpoint":"b"},{"outpoint":"c"}]'],
      [`/amm/lp/fees?pool=${pool}&from=0`, '{"from":0,"to":null,"sats":"0","tokens":[],"swaps":0,"pools":0,"byPool":[]}'],
    ];
    const got200: string[] = [];
    for (const [p, body] of ok200) {
      const r = await fetch(`${R}${p}`);
      const text = await r.text();
      if (r.status !== 200 || r.headers.get("cache-control") !== "public, max-age=5" || !/^application\/json/.test(r.headers.get("content-type") ?? "") || text !== body) got200.push(`${p} → ${r.status} ${r.headers.get("cache-control")} ${text}`);
    }
    check(got200.length === 0, `the reads (go, OX4), no token yet: ${ok200.map(([p]) => p.split("?")[0]).join(", ")} — 200, cache-control public, max-age=5, the TypeScript host's bodies${got200.length ? ` — DIFFER: ${got200.join("; ")}` : ""}`);
    const bad: Array<[string, string]> = [["/amm/positions", "want ?pool=<txid>_<vout>[,…]"], ["/amm/spends", "want ?outpoint=<txid>.<vout>[,…]"], ["/amm/lp/fees?pool=abc", "pool: <txid>_<vout> (abc)"], [`/amm/lp/fees?pool=${pool}&to=1.5`, "to: an integer"]];
    const got400: string[] = [];
    for (const [p, d] of bad) {
      const r = await get(p);
      if (r.status !== 400 || r.text !== JSON.stringify({ status: "error", code: "ERR_BAD_REQUEST", description: d })) got400.push(`${p} → ${r.status} ${r.text}`);
    }
    check(got400.length === 0, `…a query the reads refuse: 400 ERR_BAD_REQUEST with the TypeScript host's texts (${bad.length})${got400.length ? ` — DIFFER: ${got400.join("; ")}` : ""}`);
    const ac = new AbortController();
    const fr = await fetch(`${R}/amm/events`, { signal: ac.signal });
    const first = new TextDecoder().decode((await fr.body!.getReader().read()).value);
    ac.abort();
    check(fr.status === 200 && fr.headers.get("content-type") === "text/event-stream" && fr.headers.get("cache-control") === "no-cache" && first === ": connected\n\n", `GET /amm/events (go): the origin feed, ${fr.headers.get("content-type")}, ${JSON.stringify(first)} at once`);
    const an = new Analytics(join(home, "analytics.sqlite"));
    try {
      check(an.head(`${"ab".repeat(32)}_0`) === undefined && an.hops(`${"ab".repeat(32)}_0`).length === 0, "analytics.sqlite (go): beside host.db, opened by the TypeScript Analytics (the same schema), nothing followed yet");
    } finally { an.close(); }
  }

  // ------------------------------------------------ the go target (OX1, milestone G5a): the pages, then its end
  if (GO) {
    // The pages the binary embeds (the swap image's apps/swap, packed from the committed tree): GET / and every asset
    // index.html names, byte for byte the committed apps/swap/www; the 1Color pages at /color/.
    const bytesAt = async (p: string) => { const r = await fetch(`${R}${p}`); return { status: r.status, bytes: Buffer.from(await r.arrayBuffer()) }; };
    const index = await bytesAt("/");
    const html = index.bytes.toString("utf8");
    const assets = [...new Set([...html.matchAll(/(?:src|href)="\.?\/?(assets\/[^"]+)"/g)].map((m) => m[1]!))];
    const differ: string[] = [];
    if (index.status !== 200 || !index.bytes.equals(readFileSync(join(SWAP_APP_DIR, "www", "index.html")))) differ.push("index.html");
    let n = 0;
    for (const a of assets) {
      const got = await bytesAt(`/${a}`);
      n += got.bytes.length;
      if (got.status !== 200 || !got.bytes.equals(readFileSync(join(SWAP_APP_DIR, "www", a)))) differ.push(a);
    }
    check(assets.some((a) => /^assets\/index-[^/]+\.js$/.test(a)) && differ.length === 0, `swap's pages (go): GET / and its ${assets.length} assets (${assets.join(", ")}; ${n} bytes) byte-equal to apps/swap/www${differ.length ? ` — DIFFER: ${differ.join(", ")}` : ""}`);
    const colorTokens = await fetch(`${R}/color/tokens/`);
    check(colorTokens.status === 200, `swap's pages (go): GET /color/tokens/ ${colorTokens.status}`);
    // The page client the pages are built from (skein-amm next's @dcasegr/amm-client, as pagesHost loads it) claiming
    // a fresh binary's exchange as the Settings page does (its wallet's BRC-104-signed requests): a stranger refused
    // 403 before the claim; claimExchange → claimed, the host's grant; a second claim refused `claimed`; isRoot.
    const amm = await ammClient();
    check(!!amm, `swap's pages (go): the page client (${AMM_CLIENT_DIR}) loads`);
    if (amm) {
      const home6 = mkdtempSync(join(tmpdir(), "ox-accept-go-pages-"));
      writeFileSync(join(home6, "key"), `${"5e".repeat(32)}\n`, { mode: 0o600 });
      const port6 = await freePort(), p2pPort6 = await freePort();
      writeFileSync(join(home6, "host.env"), [
        `SKEIN_KEY_FILE=${join(home6, "key")}`, `SKEIN_STORE_SQLITE=${join(home6, "store.sqlite")}`, `SKEIN_ROOT_INSTANCE=${SWAP}`, "SKEIN_NETWORK=regtest",
        `SKEIN_ROUTER_PORT=${port6}`, `SKEIN_HEADERS_URL=${feedUrl}`, `SKEIN_ARC_URL=${arcade.url}`, "SKEIN_ARC_TOKEN=t", `SKEIN_ARC_EVENTS_URL=${arcade.eventsUrl}`,
        `SKEIN_LIBP2P_LISTEN=/ip4/127.0.0.1/tcp/${p2pPort6}`, ...P2P_OFF, "",
      ].join("\n"));
      const lines6: string[] = [];
      const env6: Env = { vars: { HOME: process.env.HOME, PATH: process.env.PATH, SKEIN_HOME: home6 }, out: (l) => { lines6.push(l); if (process.env.VERBOSE) process.stdout.write(`  6| ${l}\n`); }, err: (l) => { lines6.push(`ERR ${l}`); process.stdout.write(`  6! ${l}\n`); } };
      const R6 = `http://127.0.0.1:${port6}`;
      let p: Running | undefined;
      try {
        const fr6 = await hosts.firstRun(sk, env6);
        p = await hosts.startExchange(sk, env6);
        await p.exchange.idle();
        const clientOf = (hex: string) => amm.createClient({ origin: R6, wallet: new amm.sdk4.ProtoWallet(amm.sdk4.PrivateKey.fromHex(hex)) });
        const stranger = clientOf("4d".repeat(32));
        const c = clientOf(admin.toHex());
        const hostId = p.db.get(SWAP)?.identity ?? "";
        const before = await c.claimStatus();
        const refused = await stranger.setDefaultTerms({ lpBps: 1, validatorBps: 1, commissionBps: 1 }).then(() => "sent", (e: Error) => e.message);
        check(!fr6.failed && before.claimed === false && before.identity === hostId && /configure defaults: HTTP 403 ERR_FORBIDDEN/.test(refused),
          `swap's pages (go): a fresh binary's exchange unclaimed (swap ${String(before.identity).slice(0, 8)}…); a stranger's /amm/configure from the page client refused (${refused.slice(0, 100)})`);
        const claimed = await c.claimExchange().then((v: boolean) => v, (e: Error) => e.message);
        const granted = await until("amm.admin granted (go)", async () => { await p!.exchange.idle(); return (await p!.exchange.holders(SWAP, "amm.admin")).includes(ADMIN) ? true : undefined; });
        const st = await c.claimStatus();
        check(claimed === true && !!granted && st.claimant === ADMIN.toLowerCase() && lines6.some((l) => l.includes(`claimed: amm.admin on swap granted to ${ADMIN}`)),
          `swap's pages (go): the page client's claimExchange() — 200, claimant ${String(st.claimant).slice(0, 8)}…; the binary's line "claimed: amm.admin on swap granted to <admin>"`);
        const second = await stranger.claimExchange().then(() => "claimed", (e: Error) => e.message);
        check(/claimed already: another wallet is its admin/.test(second), `swap's pages (go): a second claim refused 409 claimed (${second})`);
        check(await c.isRoot(ADMIN) === true && await c.isRoot(hostId) === false, "swap's pages (go): isRoot — the claimant yes; the host's key no");
      } finally {
        await p?.stop().catch(() => {});
        if (!process.env.KEEP) rmSync(home6, { recursive: true, force: true });
      }
    }
  }

  // ------------------------------------------------ a block with A's deploy, live
  const hA = mineAlone(dA);
  pushHeader();
  const swapChain = await until("swap's chain at A's block", async () => { const k = (await r.hydrate(SWAP)).kernel; const t = await k.chainTip(); return t && t.height >= hA ? t : undefined; });
  check(!!swapChain, `the host chain at ${swapChain?.height} (A's deploy mined at ${hA})`);

  // ------------------------------------------------ defaults, then enable A
  const dfa = await send({ fn: "defaults", args: { terms: { lpFeeBps: 30, validatorFeeBps: 5, commissionBps: 25, minLegSats: 1000 }, market: { minCommissionBps: 2 } } });
  check(dfa.status === 200 && dfa.body.fn === "defaults" && !!dfa.body.result?.terms, `the admin's defaults: answered 200 application/cbor ${JSON.stringify(dfa.body)}`);
  const df = await until("the defaults", async () => { const d = await getJson(`/@${SWAP}/amm/defaults`) as { terms?: unknown } | undefined; return d?.terms ? d : undefined; });
  check(!!df, `defaults set by root: ${JSON.stringify(df)}`);
  // configureCheck (door 2): enable's BEEF checked BEFORE the entry — not the token id's deploy: 400 ERR_BAD_DEPLOY; a
  // deploy whose proof does not validate (its BUMP under a root no header holds): the chain app's 400 ERR_BEEF. Nothing written.
  {
    const t0 = await swapTip();
    const notIt = await send({ fn: "enable", args: { tokenId: `${"ab".repeat(32)}_0`, beef: Uint8Array.from(dA.toAtomicBEEF()) } });
    const dBad = deploy(0x4b, "BAD", 0);
    dBad.merklePath = new MerklePath(hA, [[{ offset: 0, hash: "ee".repeat(32) }, { offset: 1, hash: dBad.id("hex"), txid: true }]]);
    const unproven = await send({ fn: "enable", args: { tokenId: `${dBad.id("hex")}_0`, beef: Uint8Array.from(dBad.toAtomicBEEF()) } });
    const badArg = await send({ fn: "enable", args: { tokenId: A, beef: "not bytes" } });
    check(notIt.status === 400 && notIt.body.code === "ERR_BAD_DEPLOY" && unproven.status === 400 && unproven.body.code === "ERR_BEEF" && badArg.status === 400 && (await swapTip()) === t0 && JSON.stringify(await getJson(`/@${SWAP}/amm/tokens`)) === "[]",
      `enable refused at its check (configureCheck), no entry, nothing written: another token's id ${notIt.status} ${String(notIt.body.code)}; a deploy under a BUMP no header holds ${unproven.status} ${String(unproven.body.code)} (the chain app's validate); beef not bytes ${badArg.status} ${String(badArg.body.code)}`);
  }
  const t1 = Date.now();
  const en = await send({ fn: "enable", args: { tokenId: A, beef: Uint8Array.from(dA.toAtomicBEEF()) } });
  check(en.status === 200 && en.body.result?.tokenId === A && en.body.result?.status === "enabled", `the admin's enable {tokenId: A, beef}: 200 ${JSON.stringify(en.body).slice(0, 200)}`);
  {
    const sk0 = (await r.hydrate(SWAP)).kernel;
    const rec = await until("swap's chain/tx of A's deploy", async () => (await get(`/@${SWAP}/events/chain/tx/${dA.id("hex")}?latest=1`)).status === 200 ? true : undefined, 5_000);
    check(!!rec && !!sk0, "…the deploy recorded in swap's chain state by the chain stage before the handler (chain/tx fact)");
  }
  const rowA = await until("A enabled on swap", async () => (await getJson(`/@${SWAP}/amm/tokens`) as Array<Record<string, unknown>>)?.find((t) => t.tokenId === A && t.status === "enabled"));
  check(!!rowA && !("url" in rowA) && !("deploy" in rowA) && rowA.sym === "AAA", `swap: A enabled, a fact (${JSON.stringify(rowA)})`);
  check(!!rowA && rowA.iconUrl === `/@discovery/1color/${A}/icon` && !("icon" in rowA), `…its iconUrl the discovery icon route, no data-URL icon (P12; ${String(rowA?.iconUrl)})`);
  const up = await until("/@A/amm/token", async () => { const t = await get(`/@${A}/amm/token`); return t.status === 200 ? t : undefined; }, 60_000);
  check(!!up && JSON.parse(up.text).tokenId === A, `the host reacted: /@<A>/amm/token 200 ${Date.now() - t1} ms after the enable`);
  await x.exchange.idle();
  keep(x, A);
  check((await rootOf(x, A)).join() === SHARED, "A: born owned by the host's key (no claim)");
  check(JSON.stringify(JSON.parse(x.db.get(A)!.topics ?? "[]")) === JSON.stringify([tmA, lsA, ammA]), `A: routed by ${x.db.get(A)!.topics}`);
  const lt = await getJson(`/@${A}/amm/listTopicManagers`), ll = await getJson(`/@${A}/amm/listLookupServiceProviders`);
  check(!!lt && tmA in lt && !!ll && lsA in ll && ammA in ll, `A serves ${Object.keys(lt ?? {}).join(", ")} · ${Object.keys(ll ?? {}).join(", ")}`);
  const kA = (await r.hydrate(A)).kernel;
  const terms = await until("A's amm/terms", async () => { const c = await kA.call("head", "amm/terms"); return c ? await kA.store.get(c as never) as Record<string, unknown> : undefined; });
  check(!!terms && JSON.stringify(terms).includes("25") && terms.minLegSats === 1000, `A: the default terms sent as root's message, minLegSats with them (0.14.0; amm/terms ${JSON.stringify(terms)})`);
  const market = await until("A's amm/market", async () => { const c = await kA.call("head", "amm/market"); return c ? await kA.store.get(c as never) as Record<string, unknown> : undefined; });
  check(!!market, `A: the default market sent (amm/market ${JSON.stringify(market)})`);
  const lk = await fetch(`${R}/lookup`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ service: lsA, query: { type: "color-admission", version: 1, assetId: A, topic: tmA, outpoints: [`${dA.id("hex")}.0`] } }) });
  const lkb = await lk.json().catch(() => ({})) as { type?: string; outputs?: unknown[] };
  check(lk.status === 200 && lkb.type === "output-list" && (lkb.outputs?.length ?? 0) === 1, `bare-host POST /lookup ${lsA.slice(0, 18)}…: routed to A, color-admission answers the deploy (${lk.status} ${JSON.stringify(lkb).slice(0, 100)})`);
  const liveT = await until("tm_color_A-live", async () => { const v = await getJson(`/@${A}/amm/.live/${tmA}-live`) as unknown[] | undefined; return v?.length ? v : undefined; }, 60_000);
  check(!!liveT, `beats on tm_color_<A>-live (${liveT?.length ?? 0})`);
  const liveL = await until("ls_amm_A-live", async () => { const v = await getJson(`/@${A}/amm/.live/${ammA}-live`) as unknown[] | undefined; return v?.length ? v : undefined; }, 60_000);
  check(!!liveL, `beats on ls_amm_<A>-live (${liveL?.length ?? 0})`);

  // ------------------------------------------------ pools (0.11.0): the host's GET /@<A>/amm/pools and /amm/pools
  // Three deploy pools of A: P0 under A's own identity (beating on tm_color_<A>-live), commission 25 — listed;
  // P1 under a stranger's identity (not beating) — absent; P2 under A's identity, commission 1 < the market's
  // minimum 2 — absent. Their tokens from a transfer T of A's deploy, their sats from a mined funding F.
  const idA = x.db.get(A)!.identity!;
  check(idA === SHARED, `A's identity is the host's key (one-key host): ${idA.slice(0, 8)}…`);
  const appRec = await kA.store.get(await kA.call("head", "amm/app") as never) as unknown as { tree: never };
  const tree = await skein<typeof import("@dcasegr/skein/dist/runtime/tree.js")>("src/runtime/tree.ts");
  const stA = sk.stores.openStoreFile(sk.indexStore.storeSpec(x.db.get(A)!), { readOnly: true });
  let tpl: PoolTemplate;
  try { tpl = templateOf(new TextDecoder().decode(await tree.readFile(stA as never, appRec.tree, "src/fixtures/pool_artifact.zig"))); } finally { stA.close(); }
  const assetId = Buffer.from(dA.id("hex"), "hex").reverse();
  const hold = new P2PKH().lock(holder.toPublicKey().toHash());
  const F = new Transaction();
  F.addInput({ sourceTXID: "f1".repeat(32), sourceOutputIndex: 0, unlockingScript: UnlockingScript.fromHex("51"), sequence: 0xffffffff });
  for (let i = 0; i < 3; i++) F.addOutput({ lockingScript: hold, satoshis: 50_000 });
  F.addOutput({ lockingScript: hold, satoshis: 10 });
  const hF = mineAlone(F);
  pushHeader();
  check(!!(await until("A's chain at F's block", async () => { const t = await kA.chainTip(); return t && t.height >= hF ? t : undefined; })), `F (the pools' sats) mined at ${hF}`);
  const T = new Transaction();
  T.addInput({ sourceTransaction: dA, sourceOutputIndex: 0, unlockingScriptTemplate: new P2PKH().unlock(holder) });
  T.addInput({ sourceTransaction: F, sourceOutputIndex: 3, unlockingScriptTemplate: new P2PKH().unlock(holder) });
  for (let i = 0; i < 3; i++) T.addOutput({ lockingScript: valueScript(assetId, 7_000_000, hold), satoshis: 1 });
  T.addOutput({ lockingScript: hold, satoshis: 8 });
  await T.sign();
  const stranger = new PrivateKey("5151", 16);
  const lps = [0, 1, 2].map(() => PrivateKey.fromRandom().toPublicKey().toString());
  const pools = [
    { identity: shared, commission: 25 },
    { identity: stranger, commission: 25 },
    { identity: shared, commission: 1 },
  ].map((p, k) => {
    const t = new Transaction();
    t.addInput({ sourceTransaction: T, sourceOutputIndex: k, unlockingScriptTemplate: new P2PKH().unlock(holder) });
    t.addInput({ sourceTransaction: F, sourceOutputIndex: k, unlockingScriptTemplate: new P2PKH().unlock(holder) });
    t.addOutput({ lockingScript: poolScript(tpl, { assetId, reserve: 7_000_000, sats: 50_001, fees: [30, 5, p.commission], lp: lps[k]!, identity: p.identity }), satoshis: 50_001 });
    return t;
  });
  for (const t of pools) await t.sign();
  const submitA = async (t: InstanceType<typeof Transaction>) => {
    const r = await fetch(`${R}/submit`, { method: "POST", headers: { "content-type": "application/octet-stream", "x-topics": JSON.stringify([tmA]) }, body: Uint8Array.from(t.toBEEF()) });
    return { status: r.status, text: await r.text() };
  };
  const p2 = `${R}/@${A}/amm/pools`;
  const s2 = await fetch(p2, { headers: { accept: "text/event-stream" } });
  const first2 = await s2.json().catch(() => undefined) as { pools?: unknown[] } | undefined;
  check(s2.status === 200 && /application\/json/.test(s2.headers.get("content-type") ?? "") && !!first2 && Array.isArray(first2.pools) && first2.pools.length === 0, `GET /@<A>/amm/pools asked for an event stream: the plain read (0.14.0: the pools route no longer streams; ${s2.headers.get("content-type")}), no pools yet`);
  const subT = await submitA(T);
  check(subT.status === 200, `T (A's deploy split in three) submitted to ${tmA.slice(0, 18)}… (${subT.status} ${subT.text.slice(0, 120)})`);
  for (const [k, t] of pools.entries()) { const r = await submitA(t); check(r.status === 200, `pool P${k} submitted (${r.status} ${r.text.slice(0, 120)})`); }
  const listed = await until("ls_amm_A lists the three pools", async () => {
    const r = await fetch(`${R}/@${A}/amm/lookup`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ service: ammA, query: { tokenId: A } }) });
    const j = await r.json().catch(() => ({})) as { result?: unknown[] };
    return (j.result?.length ?? 0) === 3 ? j.result : undefined;
  });
  check(!!listed, `ls_amm_<A> {tokenId} lists P0, P1 and P2 (${listed?.length ?? 0})`);
  const p0 = `${pools[0]!.id("hex")}_0`;
  const g2 = await fetch(p2);
  const b2 = await g2.json().catch(() => ({})) as { market?: { minCommissionBps?: unknown; identityKey?: unknown }; validators?: Array<{ identity?: string; peerId?: string }>; pools?: Array<Record<string, unknown>> };
  check(g2.status === 200 && g2.headers.get("cache-control") === "public, max-age=5", `GET /@<A>/amm/pools: 200, cache-control ${g2.headers.get("cache-control")}`);
  check(b2.pools?.length === 1 && b2.pools[0]!.outpoint === p0, `…only P0: P1 (validator not beating) and P2 (commission 1 < the market's 2) absent (${JSON.stringify(b2.pools?.map((p) => p.outpoint))})`);
  const row0 = b2.pools?.[0];
  check(!!row0 && row0.validatorIdentityKey === SHARED && row0.validatorPeerId === (liveT?.[0] as { from?: string } | undefined)?.from && row0.lpPubKey === lps[0] && row0.commissionBps === 25, `…P0's row: validator ${String(row0?.validatorIdentityKey).slice(0, 8)}…, peer ${String(row0?.validatorPeerId).slice(0, 12)}…, lpPubKey ${row0?.lpPubKey === lps[0] ? "its LP key" : String(row0?.lpPubKey)} (${JSON.stringify(row0)})`);
  check(!!row0 && row0.poolId === p0 && row0.swaps === 0, `…P0's pool id is its deploy outpoint, swaps 0 (0.14.0; poolId ${String(row0?.poolId)}, swaps ${String(row0?.swaps)})`);
  check(b2.market?.minCommissionBps === 2 && b2.market.identityKey === x.db.get(A)?.identity && !("commissionPkh" in b2.market), `…the market (0.21.0): A's identity key, no fixed commissionPkh: ${JSON.stringify(b2.market)}`);
  const vs = (b2.validators ?? []) as Array<{ identity?: string; peerId?: string; minLegSats?: number }>;
  check(vs.some((v) => v.identity === SHARED && v.peerId === (liveT?.[0] as { from?: string } | undefined)?.from) && !vs.some((v) => v.identity === stranger.toPublicKey().toString()), `…validators: the beating one (the host key, its peer ID), not the stranger (${JSON.stringify(vs.map((v) => `${String(v.identity).slice(0, 8)}…/${String(v.peerId).slice(0, 12)}…`))})`);
  // The beat carries the terms once the instance re-declares its beacons with them (a beat on the host's timer).
  const vMin = await until("A's validator with its minLegSats", async () => ((await getJson(`/@${A}/amm/pools`) as { validators?: Array<{ identity?: string; minLegSats?: number }> } | undefined)?.validators ?? []).find((v) => v.identity === SHARED && v.minLegSats === 1000), 180_000);
  check(!!vMin, `…the beating validator's minLegSats from its beat's terms (0.14.0): ${JSON.stringify(vMin)}`);
  const g1 = await fetch(`${R}/amm/pools`);
  const b1 = await g1.json().catch(() => undefined) as Array<Record<string, unknown>> | undefined;
  check(g1.status === 200 && b1?.length === 1 && b1[0]!.tokenId === A && b1[0]!.outpoint === p0 && g1.headers.get("cache-control") === "public, max-age=5", `GET /amm/pools (the bare host: swap): every enabled token's, each row with its tokenId (${JSON.stringify(b1?.map((p) => `${String(p.tokenId).slice(0, 8)}… ${String(p.outpoint).slice(0, 8)}…`))})`);
  const g1s = await fetch(`${R}/amm/pools`, { headers: { accept: "text/event-stream" } });
  check(g1s.status === 200 && /application\/json/.test(g1s.headers.get("content-type") ?? "") && Array.isArray(await g1s.json().catch(() => undefined)), `GET /amm/pools asked for an event stream: the plain read (0.13.0, D7: the host-wide stream is gone; ${g1s.headers.get("content-type")})`);

  // ------------------------------------------------ stats over the listed pools (0.13.1): P1 (validator not beating)
  // and P2 (commission below the market's minimum) are not in the host's answer. 0.20.0 (skein-amm 0.48.0 D4): the
  // instance's own /stats row carries only what the host does not recompute — no TVL, pool count or changes.
  // 0.21.0: the instance part is the host's fold now (host/folds/stats.ts), not an instance route.
  await x!.pools.folds.ensure(A);
  const ownA = instanceStats(x!.pools.store, A, Date.now()) as Record<string, unknown>;
  check(JSON.stringify(Object.keys(ownA)) === JSON.stringify(["tokenId", "lastTradePrice", "volume24hSats", "volume24hTokens", "buys24h", "sells24h", "lastTradeAt", "volumeSats", "volumeTokens", "trades"]) && ownA.lastTradeAt === null,
    `A's instance part of the stats (0.21.0: the host's fold): the last fill, the volumes and the counts only (${JSON.stringify(ownA, (_k, v) => typeof v === "bigint" ? String(v) : v)})`);
  const stA0 = await getJson(`/@${A}/amm/stats`) as Record<string, unknown> | undefined;
  const midA0 = priceOf([poolState(row0 as Record<string, unknown>)])?.mid;
  const pA0 = stA0?.price as { sats?: number; tokens?: number } | null | undefined;
  check(JSON.stringify(Object.keys(stA0 ?? {})) === JSON.stringify(["tokenId", "lastTradePrice", "change1h", "change24h", "volume24hSats", "volume24hTokens", "buys24h", "sells24h", "lastTradeAt", "tvlSats", "tvlTokens", "pools", "volumeSats", "volumeTokens", "trades", "price", "buyPrice", "sellPrice"]),
    `GET /@<A>/amm/stats (the host's): its fields and their order as 0.19.0's (${JSON.stringify(Object.keys(stA0 ?? {}))})`);
  check(stA0?.pools === 1 && stA0.tvlSats === 50_001 && stA0.tvlTokens === 7_000_000 && !!midA0 && pA0?.sats === Number(midA0.sats) && pA0?.tokens === Number(midA0.tokens) && !!stA0.buyPrice && !!stA0.sellPrice && stA0.lastTradePrice === null && stA0.change1h === null && stA0.change24h === null,
    `GET /@<A>/amm/stats (the host's): only P0 counted — pools 1, tvl 50001 sats / 7000000; price = priceOf([P0]).mid, buy and sell set; no trade, no pools an hour ago: lastTradePrice and the changes null (${JSON.stringify(stA0)})`);
  // mergeStats and changeBps alone: the price over the LISTED pools; none listed, no price; the change from a past mid.
  const fp = (sats: number, tokens: number) => ({ poolId: "x_0", outpoint: "x_0", bsvReserve: sats, tokenReserve: tokens, liquidityFeeBps: 30, validationFeeBps: 5, commissionBps: 25, validatorIdentityKey: SHARED, validatorPeerId: "p", swaps: 0 });
  const own = { tokenId: A, lastTradePrice: null, lastTradeAt: null };
  const two = [fp(3_000_000, 50_000_000), fp(7_000_000, 60_000_000)];
  const m1 = mergeStats(own, two, null, null);
  const want1 = priceOf(two.map((p) => poolState(p)))!;
  const m3 = mergeStats(own, [], { sats: 1n, tokens: 1n }, null);
  const then = { sats: want1.mid.sats * 9n, tokens: want1.mid.tokens * 10n };
  const m4 = mergeStats(own, two, then, then);
  check(JSON.stringify(m1.price, (_k, v) => typeof v === "bigint" ? v.toString() : v) === JSON.stringify({ sats: want1.mid.sats.toString(), tokens: want1.mid.tokens.toString() }) && m1.tvlSats === 10_000_000n && m1.tvlTokens === 110_000_000n && m1.pools === 2 && m1.change1h === null
    && m3.price === null && m3.buyPrice === null && m3.sellPrice === null && m3.change1h === null && m3.pools === 0 && m3.tvlSats === 0n && m4.change1h === 1111n && m4.change24h === 1111n && changeBps({ sats: 2n, tokens: 1n }, { sats: 1n, tokens: 1n }) === -5000n,
    `mergeStats: price = priceOf(listed).mid; none listed → null; the change from a past mid in bps, truncated (${String(m4.change1h)}); changeBps 2→1 = ${String(changeBps({ sats: 2n, tokens: 1n }, { sats: 1n, tokens: 1n }))}`);
  const allA0 = (await getJson("/amm/stats") as Array<Record<string, unknown>> | undefined)?.find((y) => y.tokenId === A);
  check(!!allA0 && allA0.pools === 1 && allA0.tvlSats === 50_001, `GET /amm/stats: A's row the same (pools ${String(allA0?.pools)}, tvlSats ${String(allA0?.tvlSats)})`);

  // ------------------------------------------------ history (0.13.0, D1–D7): B from the token app's fixtures
  const fixturesZig = await (async () => { const st = sk.stores.openStoreFile(sk.indexStore.storeSpec(x!.db.get(A)!), { readOnly: true }); try { return new TextDecoder().decode(await tree.readFile(st as never, appRec.tree, "src/fixtures/vectors.zig")); } finally { st.close(); } })();
  const fx = (name: string) => Transaction.fromHex(new RegExp(`pub const ${name} = "([0-9a-f]+)"`).exec(fixturesZig)![1]!);
  const fxLp = /pub const lp = "([0-9a-f]+)"/.exec(fixturesZig)![1]!;
  const order = ["fund", "token_deploy", "pool_deploy", "swap_bsv_in", "swap_tokens_in", "close", "swap_token_change", "close_after_token_change"];
  const ftx = new Map(order.map((n) => [n, fx(n)]));
  const byId = new Map([...ftx.values()].map((t) => [t.id("hex"), t]));
  let topH = 0;
  for (const n of order) {
    const t = ftx.get(n)!;
    let root = false;
    for (const i of t.inputs) { const src = byId.get(i.sourceTXID!); if (src) i.sourceTransaction = src; else root = true; }
    if (root) { topH = mineAlone(t); pushHeader(); }
  }
  check(!!(await until("A's chain at the fixtures' roots", async () => { const t = await kA.chainTip(); return t && t.height >= topH ? t : undefined; })), `the fixtures' roots (fund, token_deploy) mined, to ${topH}`);
  const B = `${ftx.get("token_deploy")!.id("hex")}_0`;
  const tmB = `tm_color_${B}`;
  await send({ fn: "enable", args: { tokenId: B, beef: Uint8Array.from(ftx.get("token_deploy")!.toAtomicBEEF()) } });
  check(!!(await until("/@B/amm/token", async () => (await get(`/@${B}/amm/token`)).status === 200 ? true : undefined, 60_000)), `B (the fixtures' token) enabled: /@<B>/amm/token 200`);
  await x.exchange.idle();
  keep(x, B);
  const beatsB = await until("B's validator beating", async () => { const v = await getJson(`/@${B}/amm/pools`) as { validators?: Array<{ identity?: string }> } | undefined; return v?.validators?.some((y) => y.identity === SHARED) ? v : undefined; }, 60_000);
  check(!!beatsB, "B's pools route names this host as a beating validator (the fixtures' identity)");
  // 0.14.0: the pool event feeds — B's and the origin's — open before B's pool history begins; A's sees none of it.
  const fB = poolFeed(`${R}/@${B}/amm/events`), fAll = poolFeed(`${R}/amm/events`), fA = poolFeed(`${R}/@${A}/amm/events`);
  check(!!(await until("the feeds connected", () => fB.status() && fAll.status() && fA.status() ? true : undefined, 15_000)) && fB.status() === 200 && /text\/event-stream/.test(fB.type()) && fAll.status() === 200 && /text\/event-stream/.test(fAll.type()), `GET /@<B>/amm/events and /amm/events: event streams (${fB.status()} ${fB.type()}, ${fAll.status()} ${fAll.type()})`);
  await sleep(1000);
  check(fB.got.length === 0 && fB.other.length === 0 && fAll.got.length === 0 && fAll.other.length === 0, "…nothing sent on connect (no replay)");
  const submitB = async (n: string) => {
    const r = await fetch(`${R}/submit`, { method: "POST", headers: { "content-type": "application/octet-stream", "x-topics": JSON.stringify([tmB]) }, body: Uint8Array.from(ftx.get(n)!.toBEEF()) });
    return { status: r.status, text: await r.text() };
  };
  const opOf = (n: string) => `${ftx.get(n)!.id("hex")}_0`;
  const poolB = opOf("pool_deploy");
  const expectEvent = async (n: string, kind: string, k: number) => {
    const sub = await submitB(n);
    const e = await until(`B's pool event ${kind} (${n})`, () => fB.got.length > k && fAll.got.length > k ? fB.got[k] : undefined, 30_000);
    const same = !!e && JSON.stringify(e) === JSON.stringify(fAll.got[k]);
    check(sub.status === 200 && e?.type === kind && e.tokenId === B && e.poolId === poolB && e.txid === ftx.get(n)!.id("hex") && same, `${n} submitted to ${tmB.slice(0, 18)}… (${sub.status} ${sub.text.slice(0, 80)}): both feeds sent event pool {tokenId B, kind ${kind}, poolId the deploy's outpoint, txid} (${JSON.stringify(e)?.slice(0, 200)})`);
    return e;
  };
  const eDeploy = await expectEvent("pool_deploy", "deploy", 0);
  check(eDeploy?.outpoint === poolB && eDeploy.swaps === 0 && typeof eDeploy.at === "number", `…deploy: outpoint ${String(eDeploy?.outpoint).slice(0, 8)}…, swaps 0, at`);
  const eBuy = await expectEvent("swap_bsv_in", "swap", 1);
  check(eBuy?.outpoint === opOf("swap_bsv_in") && eBuy.swaps === 1 && eBuy.side === "buy" && eBuy.amountIn === 20000 && eBuy.lpPubKey === fxLp && typeof eBuy.payoutPkh === "string", `…swap: the continuation's outpoint, swaps 1, side buy, amountIn ${String(eBuy?.amountIn)}, its payoutPkh`);
  const eSell = await expectEvent("swap_tokens_in", "swap", 2);
  check(eSell?.swaps === 2 && eSell.side === "sell" && eSell.amountIn === 50000, `…the token-in swap: a sell, swaps 2 (${JSON.stringify(eSell)?.slice(0, 120)})`);
  const eClose = await expectEvent("close", "close", 3);
  check(!!eClose && eClose.poolId === poolB, "…the LP's Close: kind close on the pool's id");
  check(fA.got.length === 0, `…A's feed sent none of B's (${fA.got.length})`);
  check(fB.got.length === 4 && fAll.got.length === 4, `…four events each, nothing else (${fB.got.length}, ${fAll.got.length})`);
  await Promise.all([fB.close(), fAll.close(), fA.close()]);
  // The token-change lineage (swap_token_change competes with swap_tokens_in): on a second host, below.

  // the pool history reads at the times the events carry
  const [atD, atBuy, atSell, atClose] = [eDeploy, eBuy, eSell, eClose].map((e) => Number(e?.at));
  const at = async (t: number) => await getJson(`/@${B}/amm/pools/at?t=${t}`) as Array<Record<string, unknown>> | undefined;
  const before = await at(atD - 1), afterBuy = await at(atBuy), afterClose = await at(atClose);
  check(before?.length === 0 && afterBuy?.length === 1 && afterBuy[0]!.poolId === poolB && afterBuy[0]!.outpoint === opOf("swap_bsv_in") && afterBuy[0]!.swaps === 1 && afterClose?.length === 0, `GET /@<B>/amm/pools/at: none before the deploy, the bsv-in swap's state at its time, none at the close (${JSON.stringify(afterBuy)?.slice(0, 160)})`);
  const hist = await getJson(`/@${B}/amm/pools/history?from=0`) as { events?: Array<Record<string, unknown>>; next?: unknown } | undefined;
  check(hist?.events?.map((e) => e.type).join() === "deploy,swap,swap,close" && hist.next === null, `GET /@<B>/amm/pools/history: deploy, swap, swap, close, next null (${hist?.events?.map((e) => e.type).join()})`);
  const page1 = await getJson(`/@${B}/amm/pools/history?from=0&limit=1`) as { events?: unknown[]; next?: string } | undefined;
  const page2 = page1?.next ? await getJson(`/@${B}/amm/pools/history?from=0&limit=3&after=${page1.next}`) as { events?: Array<Record<string, unknown>>; next?: unknown } | undefined : undefined;
  check(page1?.events?.length === 1 && typeof page1.next === "string" && page2?.events?.map((e) => e.type).join() === "swap,swap,close" && page2.next === null, "…?limit=1 then ?after=<next>: the rest of the window, once each");
  const histAfterDeploy = await getJson(`/@${B}/amm/pools/history?outpoint=${poolB}`) as { events?: Array<Record<string, unknown>>; next?: unknown } | undefined;
  const histAfterBuy = await getJson(`/@${B}/amm/pools/history?outpoint=${opOf("swap_bsv_in")}`) as { events?: Array<Record<string, unknown>> } | undefined;
  check(histAfterDeploy?.events?.map((e) => e.type).join() === "swap,swap,close" && histAfterDeploy.next === null && histAfterBuy?.events?.map((e) => e.type).join() === "swap,close" && (await get(`/@${B}/amm/pools/history?outpoint=${"ab".repeat(32)}_0`)).status === 404, `…?outpoint= starts strictly after that output (deploy → ${histAfterDeploy?.events?.map((e) => e.type).join()}; first swap → ${histAfterBuy?.events?.map((e) => e.type).join()}); an unknown outpoint is 404`);

  // 0.22.0 (skein 0.8.0: events placed by an instance-wide step number, the kernel's order TRUE): the fold applied live
  // equals a fold rebuilt from a read of the same events — the same hops, in the same places, the same pool states.
  {
    await x.pools.folds.ensure(B);
    const live = x.pools.store;
    const fresh = new Analytics(":memory:");
    for (const d of await r.events.read(B, { name: "amm/hop" })) fresh.take(B, record(d), d.id);
    const view = (a: Analytics) => JSON.stringify({ hops: a.hops(B).map((h: Hop) => [h.place, h.kind, h.txid, h.poolId, h.swaps]), current: a.poolsNow(B).map((h: Hop) => [h.poolId, h.place, h.outpoint ?? null]) });
    const liveHops = live.hops(B);
    check(view(live) === view(fresh) && liveHops.length > 0, `B's rows taken live equal the rows rebuilt from the index (${liveHops.length} hops; places ${liveHops.map((h) => h.place.split(".").slice(0, 2).join(".")).join(" ")})`);
    fresh.close();
  }
  const tr = await fetch(`${R}/@${B}/amm/trades`);
  const trj = await tr.json().catch(() => ({})) as { trades?: Array<Record<string, unknown>>; next?: unknown };
  check(tr.status === 200 && tr.headers.get("cache-control") === "public, max-age=5" && trj.trades?.length === 2 && trj.trades[0]!.side === "sell" && trj.trades[1]!.side === "buy" && trj.next === null && trj.trades.every((t) => t.poolId === poolB), `GET /@<B>/amm/trades: two rows, newest first (${trj.trades?.map((t) => t.side).join(", ")}), each with the pool id, next null`);
  check(!!trj.trades && trj.trades.every((t) => "height" in t && t.height === null && typeof t.at === "number" && typeof t.feeLp === "number"), "…each row with `at`, the fees, and `height` null (unmined)");
  const one = await getJson(`/@${B}/amm/trades?txid=${ftx.get("swap_bsv_in")!.id("hex")}`) as Record<string, unknown> | undefined;
  check(one?.side === "buy" && (await get(`/@${B}/amm/trades?txid=${ftx.get("pool_deploy")!.id("hex")}`)).status === 404, "…?txid= the one row; a deploy's txid 404");
  { const pg = await getJson(`/@${B}/amm/trades?pool=${poolB}&limit=1`) as { trades?: unknown[]; next?: unknown } | undefined; check(pg?.trades?.length === 1 && typeof pg.next === "string", "…?pool= the pool's rows, a full page carries `next`"); }
  const now = Date.now();
  const win = `tf=1m&from=${now - 3_600_000}&to=${now + 60_000}`;
  const cs = await getJson(`/@${B}/amm/candles?${win}`) as Array<{ t?: number; n?: number; o?: { sats?: number; tokens?: number } }> | undefined;
  check(!!cs && cs.length >= 1 && cs.reduce((k, c) => k + (c.n ?? 0), 0) === 2 && typeof cs[0]!.o?.sats === "number", `GET /@<B>/amm/candles?tf=1m (the fills, the instance's): ${cs?.length} non-empty bucket(s), 2 trades (${JSON.stringify(cs)?.slice(0, 160)})`);
  check(JSON.stringify(await getJson(`/@${B}/amm/candles?series=fill&${win}`)) === JSON.stringify(cs), "…?series=fill: the same answer");
  check((await get(`/@${B}/amm/candles?tf=1m&from=0&to=${now}`)).status === 400, "…a window over 5000 buckets: 400");
  check((await get(`/@${B}/amm/candles?series=market&${win}`)).status === 400, "…?series=market: 400, an unknown series (0.25.0: the market series removed)");
  check((await get(`/@${B}/amm/trades?before=${Buffer.from(`${now}:1.0.t`).toString("hex")}`)).status === 400, "…/trades: a cursor of the older format (hex) 400 (0.25.0: `before` is an event place)");
  const stB = await getJson(`/@${B}/amm/stats`) as Record<string, unknown> | undefined;
  check(stB?.tokenId === B && stB.buys24h === 1 && stB.sells24h === 1 && typeof stB.lastTradeAt === "number" && (stB.lastTradePrice as { sats?: number } | null)?.sats !== undefined && stB.pools === 0 && stB.price === null && stB.buyPrice === null && stB.sellPrice === null && stB.change24h === null, `GET /@<B>/amm/stats: closed, so no price; the last fill as lastTradePrice (${JSON.stringify(stB)})`);
  check(stB?.trades === 2 && typeof stB.volumeSats === "number" && stB.volumeSats > 0 && typeof stB.volumeTokens === "number" && stB.volumeTokens > 0, `…(0.19.0) the token's lifetime counters: trades 2, volumeSats ${String(stB?.volumeSats)}, volumeTokens ${String(stB?.volumeTokens)}`);
  check((await get(`/@${B}/amm/pools/beef?pool=${poolB}`)).status === 404, "GET /@<B>/amm/pools/beef: 404 (0.19.0: gone; a pool's transaction is /tx?id=)");
  const spOne = await getJson(`/@${B}/amm/spends?outpoint=${ftx.get("pool_deploy")!.id("hex")}.0`) as Record<string, unknown> | undefined;
  check(!!spOne && Object.keys(spOne).join() === "outpoint,spentBy" && spOne.spentBy === ftx.get("swap_bsv_in")!.id("hex"), `GET /@<B>/amm/spends?outpoint=<the deploy's>: {outpoint, spentBy} only, one lookup, no pool following (0.19.0; ${JSON.stringify(spOne)?.slice(0, 160)})`);
  const stAll = await getJson("/amm/stats") as Array<{ tokenId?: string }> | undefined;
  check(!!stAll && stAll.some((y) => y.tokenId === A) && stAll.some((y) => y.tokenId === B), `GET /amm/stats: every enabled token's (${stAll?.map((y) => String(y.tokenId).slice(0, 8)).join(", ")})`);
  const stIds = await getJson(`/amm/stats?ids=${B}`) as Array<{ tokenId?: string }> | undefined;
  check(stIds?.length === 1 && stIds[0]!.tokenId === B, "…?ids= those tokens only");
  const posAll = await getJson(`/amm/positions?pool=${poolB}`) as Array<{ tokenId?: string; poolId?: string; status?: string; swaps?: number }> | undefined;
  const posB = posAll?.find((y) => y.tokenId === B);
  check(!!posAll && posAll.length === 2 && posB?.poolId === poolB && posB.status === "closed" && posB.swaps === 2 && (await get("/amm/positions")).status === 400, `GET /amm/positions?pool=: every enabled token's rows with tokenId (B ${JSON.stringify(posB)}); no pool 400`);
  const deployOp = `${ftx.get("pool_deploy")!.id("hex")}.0`, closeOp = `${ftx.get("close")!.id("hex")}.0`;
  const sp = await getJson(`/amm/spends?outpoint=${deployOp},${closeOp}`) as Array<{ outpoint?: string; tokenId?: string; spentBy?: string }> | undefined;
  check(sp?.length === 2 && sp[0]!.outpoint === deployOp && sp[0]!.tokenId === B && sp[0]!.spentBy === ftx.get("swap_bsv_in")!.id("hex") && sp[1]!.outpoint === closeOp && sp[1]!.spentBy === undefined && sp[1]!.tokenId === undefined && (await get("/amm/spends")).status === 400, `GET /amm/spends?outpoint=: the deploy's spender with its token, the close's output unspent; none 400 (${JSON.stringify(sp)})`);
  const hB = await getJson(`/@${B}/amm/color/${B}/holders`) as { count?: number; rows?: Array<{ address?: string; balance?: number }> } | undefined;
  check(!!hB && (hB.count ?? 0) >= 1 && hB.rows?.length === hB.count && hB.rows!.every((y, i) => i === 0 || (y.balance ?? 0) <= (hB.rows![i - 1]!.balance ?? 0)), `GET /@<B>/amm/color/<B>/holders: ${JSON.stringify(hB)?.slice(0, 200)}`);
  { const c = hB as { supply?: number; authorities?: number; burned?: number; burns?: number } | undefined; check(typeof c?.supply === "number" && c.supply > 0 && typeof c.authorities === "number" && typeof c.burned === "number" && typeof c.burns === "number", `…(0.19.0, skein-1color 0.17.0) the token's counters beside the holders: supply ${String(c?.supply)}, authorities ${String(c?.authorities)}, burned ${String(c?.burned)}`); }

  // ------------------------------------------------ a swap WITH token change (0.14.0): B's other lineage on a second host
  // (the fixtures' swap_token_change spends swap_bsv_in:0 as swap_tokens_in does, so one overlay holds one of them):
  // deploy → sats-in swap → the tokens-in swap with 10,000 tokens of token change → close_after_token_change.
  {
    const home2 = mkdtempSync(join(tmpdir(), "ox-accept-2-"));
    writeFileSync(join(home2, "key"), `${shared.toHex()}\n`, { mode: 0o600 });
    const port2 = await freePort(), hostPort2 = await freePort(), p2pPort2 = await freePort();
    writeFileSync(join(home2, "host.env"), [
      `SKEIN_KEY_FILE=${join(home2, "key")}`,
      ...(ROCKS ? [`SKEIN_STORE_ROCKSDB=${join(home2, "store-rocksdb")}`] : FILE ? [] : [`SKEIN_STORE_SQLITE=${join(home2, "store.sqlite")}`]),
      `SKEIN_ROOT_INSTANCE=${SWAP}`, "SKEIN_NETWORK=regtest", `SKEIN_ROUTER_PORT=${port2}`, `SKEIN_HOST_PORT=${hostPort2}`, `SKEIN_HEADERS_URL=${feedUrl}`,
      `SKEIN_ARC_URL=${arcade.url}`, "SKEIN_ARC_TOKEN=t", `SKEIN_ARC_EVENTS_URL=${arcade.eventsUrl}`, `SKEIN_LIBP2P_LISTEN=/ip4/127.0.0.1/tcp/${p2pPort2}`, ...P2P_OFF,
      ...(kernel ? [`SKEIN_KERNEL_BIN=${kernel}`] : []), "",
    ].join("\n"));
    const lines2: string[] = [];
    const env2: Env = { vars: { HOME: process.env.HOME, PATH: process.env.PATH, SKEIN_HOME: home2 }, out: (l) => { lines2.push(l); if (process.env.VERBOSE) process.stdout.write(`  2| ${l}\n`); }, err: (l) => { lines2.push(`ERR ${l}`); process.stdout.write(`  2! ${l}\n`); } };
    const R2 = `http://127.0.0.1:${port2}`;
    const get2 = async (path: string) => { const r = await fetch(`${R2}${path}`); return r.status === 200 ? await r.json() as unknown : undefined; };
    let y: Running | undefined;
    try {
      const fr2 = await hosts.firstRun(sk, env2, { imagesDir });
      check(!fr2.failed, `second host: the first run (${fr2.made.join("; ")})`);
      if (ROCKS) await sleep(1500);
      y = await hosts.startExchange(sk, settings(sk, env2, { imagesDir }), { imagesDir });
      await y.exchange.idle();
      await until("the second host's chain at the fixtures' roots", async () => { const t = await (await y!.host.router.hydrate(SWAP)).kernel.chainTip(); return t && t.height >= topH ? t : undefined; });
      await (await claimedAt(y, R2)).configure({ fn: "enable", args: { tokenId: B, beef: Uint8Array.from(ftx.get("token_deploy")!.toAtomicBEEF()) } });
      check(!!(await until("/@B/amm/token on the second host", async () => (await fetch(`${R2}/@${B}/amm/token`)).status === 200 ? true : undefined, 60_000)), "second host: B enabled by its admin");
      await y.exchange.idle();
      check(!!(await until("B's validator beating on the second host", async () => ((await get2(`/@${B}/amm/pools`)) as { validators?: Array<{ identity?: string }> } | undefined)?.validators?.some((v) => v.identity === SHARED) ? true : undefined, 60_000)), "…its validator beating");
      const feed2 = poolFeed(`${R2}/@${B}/amm/events`);
      await until("the second host's feed", () => feed2.status() || undefined, 15_000);
      const submit2 = async (n: string) => (await fetch(`${R2}/submit`, { method: "POST", headers: { "content-type": "application/octet-stream", "x-topics": JSON.stringify([tmB]) }, body: Uint8Array.from(ftx.get(n)!.toBEEF()) })).status;
      const kinds: string[] = [];
      for (const [n, kind] of [["pool_deploy", "deploy"], ["swap_bsv_in", "swap"], ["swap_token_change", "swap"], ["close_after_token_change", "close"]] as const) {
        const st = await submit2(n);
        const e = await until(`second host: ${n}'s event`, () => feed2.got.find((y) => y.txid === ftx.get(n)!.id("hex")), 30_000);
        check(st === 200 && e?.type === kind && e.poolId === poolB, `second host: ${n} submitted (${st}): event pool {type ${String(e?.type)}, poolId the deploy's}`);
        if (e) kinds.push(String(e.type));
      }
      const tcTx = ftx.get("swap_token_change")!;
      const tcAmount = Number(/pub const swap_token_change_amount_in = (\d+);/.exec(fixturesZig)?.[1]);
      const tcChange = Number(/pub const swap_token_change_tokens = (\d+);/.exec(fixturesZig)?.[1]);
      const eTc = feed2.got.find((y) => y.txid === tcTx.id("hex"));
      check(eTc?.side === "sell" && eTc.amountIn === tcAmount && eTc.swaps === 2 && eTc.outpoint === `${tcTx.id("hex")}_0` && tcTx.outputs.length === 7, `…the swap with token change: a sell of ${String(eTc?.amountIn)} (the vector's ${tcAmount}), swaps 2, its transaction carries the token change output (${tcChange} tokens back; ${tcTx.outputs.length} outputs)`);
      const trTc = await get2(`/@${B}/amm/trades?txid=${tcTx.id("hex")}`) as Record<string, unknown> | undefined;
      check(trTc?.side === "sell" && trTc.amountIn === tcAmount && trTc.poolId === poolB, `…its trade row: amountIn ${String(trTc?.amountIn)}, poolId the deploy's`);
      const atTc = await get2(`/@${B}/amm/pools/at?t=${Number(eTc?.at)}`) as Array<Record<string, unknown>> | undefined;
      const hist2 = await get2(`/@${B}/amm/pools/history?from=0`) as { events?: Array<Record<string, unknown>> } | undefined;
      check(atTc?.length === 1 && atTc[0]!.outpoint === `${tcTx.id("hex")}_0` && hist2?.events?.map((e) => e.type).join() === "deploy,swap,swap,close" && kinds.join() === "deploy,swap,swap,close", `…/pools/at the token-change swap's state at its time; /pools/history deploy, swap, swap, close (${hist2?.events?.map((e) => e.type).join()})`);
      const sp2 = await get2(`/amm/spends?outpoint=${ftx.get("swap_bsv_in")!.id("hex")}.0`) as Array<{ spentBy?: string }> | undefined;
      check(sp2?.[0]?.spentBy === tcTx.id("hex"), `…/amm/spends: swap_bsv_in:0 spent by the token-change swap here (${String(sp2?.[0]?.spentBy).slice(0, 8)}…)`);
      await feed2.close();
    } finally {
      await y?.stop().catch(() => {});
      if (ROCKS) await sleep(1500);
      if (!process.env.KEEP) rmSync(home2, { recursive: true, force: true });
    }
  }

  // ------------------------------------------------ the host is the relay (0.17.0; skein-amm 0.44.0): one swap in flight per pool
  // Two, then three, swaps on ONE pool output, relayed at once through the HOST's relay (host/relay.ts `Relay.swap`,
  // what POST /@<B>/amm/swap runs; the validator this node: Router.dispatch) before either is admitted: the validator
  // signs one; the others wait for it to settle and are answered pool_spent with the new state; the pools route lists
  // the new outpoint, the trade row exists. A swap whose commission pays another key: refused by the host, NOTHING in
  // B's log. Then (cross) the same race through ANOTHER host's relay (a host of its own key, bootstrapped to the
  // validator's node): one accepted, the other pool_spent, the relaying host's overlay holds the accepted swap (its
  // trade row) when the answer comes; the validator's host stopped → the next call `unreachable` at once. The swaps
  // are built from the fixtures (swap_bsv_in's outputs and call, the commission rewritten to the relaying exchange's
  // pkh), each funded by its own output of one funding transaction (fund:1, the fixtures' taker key(0x1e)), its
  // preimage computed here. Each race on hosts of its own (the fixtures give one pool output to race on).
  const raceHost = async (n: number, cross = false, chain = false) => {
    const home3 = mkdtempSync(join(tmpdir(), `ox-accept-race${n}-`));
    writeFileSync(join(home3, "key"), `${shared.toHex()}\n`, { mode: 0o600 });
    const port3 = await freePort(), hostPort3 = await freePort(), p2pPort3 = await freePort();
    writeFileSync(join(home3, "host.env"), [
      `SKEIN_KEY_FILE=${join(home3, "key")}`,
      ...(ROCKS ? [`SKEIN_STORE_ROCKSDB=${join(home3, "store-rocksdb")}`] : FILE ? [] : [`SKEIN_STORE_SQLITE=${join(home3, "store.sqlite")}`]),
      `SKEIN_ROOT_INSTANCE=${SWAP}`, "SKEIN_NETWORK=regtest", `SKEIN_ROUTER_PORT=${port3}`, `SKEIN_HOST_PORT=${hostPort3}`, `SKEIN_HEADERS_URL=${feedUrl}`,
      `SKEIN_ARC_URL=${arcade.url}`, "SKEIN_ARC_TOKEN=t", `SKEIN_ARC_EVENTS_URL=${arcade.eventsUrl}`, `SKEIN_LIBP2P_LISTEN=/ip4/127.0.0.1/tcp/${p2pPort3}`, ...P2P_OFF,
      ...(kernel ? [`SKEIN_KERNEL_BIN=${kernel}`] : []), "",
    ].join("\n"));
    const lines3: string[] = [];
    const env3: Env = { vars: { HOME: process.env.HOME, PATH: process.env.PATH, SKEIN_HOME: home3 }, out: (l) => { lines3.push(l); if (process.env.VERBOSE) process.stdout.write(`  3| ${l}\n`); }, err: (l) => { process.stdout.write(`  3! ${l}\n`); } };
    const R3 = `http://127.0.0.1:${port3}`;
    const get3 = async (path: string) => { const r = await fetch(`${R3}${path}`); return r.status === 200 ? await r.json() as unknown : undefined; };
    let z: Running | undefined;
    let xh: { run: Running; home: string; R: string; id: string } | undefined;
    try {
      const fr3 = await hosts.firstRun(sk, env3, { imagesDir });
      check(!fr3.failed, `race host (${n}): the first run (${fr3.made.join("; ")})`);
      if (ROCKS) await sleep(1500);
      z = await hosts.startExchange(sk, settings(sk, env3, { imagesDir }), { imagesDir });
      await z.exchange.idle();
      await until("the race host's chain at the fixtures' roots", async () => { const t = await (await z!.host.router.hydrate(SWAP)).kernel.chainTip(); return t && t.height >= topH ? t : undefined; });
      // Terms first (the validator signs nothing without them), then B.
      const adm3 = await claimedAt(z, R3);
      await adm3.configure({ fn: "defaults", args: { terms: { lpFeeBps: 30, validatorFeeBps: 5, commissionBps: 25 } } });
      await until("the race host's defaults", async () => ((await get3(`/@${SWAP}/amm/defaults`)) as { terms?: unknown } | undefined)?.terms ? true : undefined);
      await adm3.configure({ fn: "enable", args: { tokenId: B, beef: Uint8Array.from(ftx.get("token_deploy")!.toAtomicBEEF()) } });
      check(!!(await until("/@B/amm/token on the race host", async () => (await fetch(`${R3}/@${B}/amm/token`)).status === 200 ? true : undefined, 60_000)), "race host: terms set, B enabled by its admin");
      await z.exchange.idle();
      // 0.21.0: through the host's own /submit door (door.ts): the STEAK answers it from the verdict event.
      const sub3 = await fetch(`${R3}/submit`, { method: "POST", headers: { "content-type": "application/octet-stream", "x-topics": JSON.stringify([tmB]) }, body: Uint8Array.from(ftx.get("pool_deploy")!.toBEEF()) });
      const st3 = sub3.status;
      const steak3 = await sub3.json().catch(() => ({})) as Record<string, { outputsToAdmit?: number[] }>;
      check(st3 === 200 && Array.isArray(steak3[tmB]?.outputsToAdmit) && steak3[tmB]!.outputsToAdmit!.includes(0), `the host's /submit door: the pool deploy admitted, STEAK ${JSON.stringify(steak3)}`);
      const again3 = await (await fetch(`${R3}/submit`, { method: "POST", headers: { "content-type": "application/octet-stream", "x-topics": JSON.stringify([tmB]) }, body: Uint8Array.from(ftx.get("pool_deploy")!.toBEEF()) })).json().catch(() => ({}));
      check(JSON.stringify(again3) === JSON.stringify(steak3), "…the same BEEF again: answered from its verdict, the same STEAK (the door's duplicate control)");
      type PoolsB = { market?: { identityKey?: string }; validators?: Array<{ identity?: string; peerId?: string }>; pools?: Array<{ outpoint?: string; poolId?: string }> };
      const listed = await until("B's pool listed on the race host", async () => { const v = await get3(`/@${B}/amm/pools`) as PoolsB | undefined; return v?.pools?.some((q) => q.poolId === poolB) && v.validators?.some((q) => q.identity === SHARED && q.peerId) ? v : undefined; }, 60_000);
      check(st3 === 200 && !!listed, `race host: B's pool deployed (${st3}) and listed under this host's beating validator`);
      const peerId = listed?.validators?.find((q) => q.identity === SHARED)?.peerId ?? "";

      const fund = ftx.get("fund")!, pd = ftx.get("pool_deploy")!, base = ftx.get("swap_bsv_in")!;
      const taker = new PrivateKey("1e".repeat(32), 16);
      const takerLock = new P2PKH().lock(taker.toPublicKey().toHash());
      check(fund.outputs[1]!.lockingScript.toHex() === takerLock.toHex(), "the fixtures' fund:1 pays the taker key(0x1e)");
      // The commission pays this relay (0.21.0: a fresh key per swap — [1, "amm commission"] under the pools route's market.identityKey, key id the pool outpoint the swap spends): the call's commissionPkh (push 6) and the commission output (4) rewritten from the fixtures' to ours.
      const baseChunks0 = UnlockingScript.fromBinary(base.inputs[0]!.unlockingScript!.toBinary()).chunks;
      const fxCom = Buffer.from(baseChunks0[6]!.data!).toString("hex");
      const ourId = listed?.market?.identityKey ?? "";
      const comFor = (id: string, pool: string) => Buffer.from(commissionPkhFor(id, pool)).toString("hex");
      // cross: the relaying host (another key) takes the commission at ITS key: started now, bootstrapped to this node.
      if (cross) xh = await relayHost(z, peerId, `/ip4/127.0.0.1/tcp/${p2pPort3}/p2p/${peerId}`);
      const relayId = cross ? xh!.id : ourId;
      // Every swapOn spends pool_deploy:0, so its commission key is this one; the chained legs below derive their own.
      const relayCom = comFor(relayId, `${pd.id("hex")}_0`);
      const outsFor = (com: string) => base.outputs.slice(0, 5).map((o, i) => i === 4 ? { satoshis: o.satoshis, lockingScript: LockingScript.fromHex(o.lockingScript.toHex().replace(fxCom, com)) } : o);
      const outs = outsFor(relayCom);
      check(base.outputs[4]!.lockingScript.toHex().includes(fxCom), "the fixture swap's output 4 is the commission to its commissionPkh");
      const poolSats = pd.outputs[0]!.satoshis!;
      const exact = outs.reduce((k, o) => k + o.satoshis!, 0) - poolSats + 500;
      const ft = new Transaction();
      ft.addInput({ sourceTransaction: fund, sourceOutputIndex: 1, unlockingScriptTemplate: new P2PKH().unlock(taker), sequence: 0xffffffff });
      for (let k = 0; k < 5; k++) ft.addOutput({ lockingScript: takerLock, satoshis: exact });
      ft.addOutput({ lockingScript: takerLock, satoshis: fund.outputs[1]!.satoshis! - 5 * exact - 300 });
      await ft.sign();
      // The pool's scriptCode (unlock.zig poolScriptCode): the lock after the 1Color value prefix, past OP_NOP OP_CODESEPARATOR.
      const ps = pd.outputs[0]!.lockingScript.toBinary();
      let off = 33;
      const nb = ps[off]!;
      off += nb >= 0x01 && nb <= 0x4b ? 1 + nb : nb === 0x4c ? 2 + ps[off + 1]! : 1;
      const lockPart = ps.slice(off + 1);
      check(ps[off] === 0x6d && lockPart[0] === 0x61 && lockPart[1] === 0xab, "the pool output: value prefix, OP_2DROP, then OP_NOP OP_CODESEPARATOR");
      const scriptCode = (sdk as unknown as { Script: { fromBinary: (b: number[]) => unknown } }).Script.fromBinary(lockPart.slice(2));
      const chunksFor = (com: string) => baseChunks0.map((c, i) => (i === 6 ? { op: 20, data: Array.from(Buffer.from(com, "hex")) } : c));
      const TS = (sdk as unknown as { TransactionSignature: { formatBip143: (p: Record<string, unknown>) => Uint8Array } }).TransactionSignature;
      /** The k-th swap on pool_deploy:0: swap_bsv_in's call and outputs, funded by the funding's output k, the validator's slot empty. */
      const swapOn = async (k: number, com = relayCom) => {
        const outs = outsFor(com), baseChunks = chunksFor(com);
        const t = new Transaction();
        t.version = base.version;
        t.lockTime = base.lockTime;
        t.addInput({ sourceTransaction: pd, sourceOutputIndex: 0, unlockingScript: new UnlockingScript(), sequence: 0xffffffff });
        t.addInput({ sourceTransaction: ft, sourceOutputIndex: k, unlockingScriptTemplate: new P2PKH().unlock(taker), sequence: 0xffffffff });
        for (const o of outs) t.addOutput({ lockingScript: o.lockingScript, satoshis: o.satoshis });
        const pre = TS.formatBip143({ sourceTXID: pd.id("hex"), sourceOutputIndex: 0, sourceSatoshis: poolSats, transactionVersion: t.version, otherInputs: [t.inputs[1]], outputs: t.outputs, inputIndex: 0, subscript: scriptCode, inputSequence: 0xffffffff, lockTime: t.lockTime, scope: 0x41 });
        const chunks = baseChunks.map((c, i) => (i === 1 || i === 10 ? { op: 0 } : i === 11 ? new LockingScript().writeBin(Array.from(pre)).chunks[0]! : c));
        t.inputs[0]!.unlockingScript = new UnlockingScript(chunks as never);
        await t.sign();
        return t;
      };
      const b64 = (b: number[] | Uint8Array) => ({ "/": { bytes: Buffer.from(b).toString("base64").replace(/=+$/, "") } });
      type Rec = { ok?: boolean; reason?: string; detail?: string; txid?: string; pool?: { outpoint?: string }; beef?: unknown; tx?: unknown };
      /** One leg over HTTP to a host's swap route, POST /@<B>/amm/swap (host/relay.ts): {status, answer}. */
      const relayVia = async (origin: string, t: InstanceType<typeof Transaction>, pool: string, peer = peerId, signal?: AbortSignal): Promise<Rec & { status?: number }> => {
        const res = await fetch(`${origin}/@${B}/amm/swap`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ funding: b64(ft.toAtomicBEEF()), swap: b64(t.toBinary()), pool, validator: b64(Buffer.from(SHARED, "hex")), peerId: peer }), ...(signal ? { signal } : {}) });
        return { status: res.status, ...(await res.json().catch(() => ({})) as Rec) };
      };
      const via = cross ? xh!.run : z;
      const viaOrigin = cross ? xh!.R : R3;
      const relay = (t: InstanceType<typeof Transaction>, pool: string) => relayVia(viaOrigin, t, pool);
      const tipOf = async (r: Running) => String(await (await r.host.router.hydrate(B)).kernel.tip());
      const nextOf = (g: Rec) => (g.pool as { outpoint?: string } | undefined)?.outpoint;

      // The host's one rule: a swap whose commission pays another key is refused, nothing relayed, nothing in B's log.
      {
        const t0 = await tipOf(via);
        const bad = await relay(await swapOn(4, fxCom), `${pd.id("hex")}_0`);
        await sleep(300);
        check(bad.status === 200 && bad.ok === false && bad.reason === "commission_missing" && (await tipOf(via)) === t0,
          `${cross ? "cross host: " : ""}a swap whose commission pays ${fxCom.slice(0, 8)}…, not this exchange's ${relayCom.slice(0, 8)}…: refused by the host (${bad.reason}: ${String(bad.detail).slice(0, 80)}); B's log unchanged (no entry)`);
      }
      /** `n` swaps on `pool`, relayed at once: exactly one accepted, the rest pool_spent with its continuation. */
      const race = async (n: number, from: number, pool: string) => {
        const txs = await Promise.all(Array.from({ length: n }, (_, i) => swapOn(from + i)));
        const got = await Promise.all(txs.map((t) => relay(t, pool)));
        const won = got.filter((g) => g.ok === true);
        const lost = got.filter((g) => g.ok !== true);
        const next = won[0]?.txid ? `${won[0].txid}_0` : "";
        check(won.length === 1 && lost.length === n - 1 && lost.every((g) => g.reason === "pool_spent" && nextOf(g) === next),
          `${cross ? "cross host: " : ""}${n} swaps on one pool output, relayed at once through ${cross ? "another host's" : "the host's"} relay: one accepted (${String(won[0]?.txid).slice(0, 8)}…), ${n - 1} refused pool_spent with its continuation (${JSON.stringify(got.map((g) => g.ok ? "accepted" : `${g.reason}${g.detail ? `: ${g.detail}` : ""}`)).slice(0, 300)})`);
        if (cross) {
          // D3: the relaying host's overlay took the validator's BEEF in before it answered: its trade row is there now.
          const row = won[0]?.txid ? await (await fetch(`${xh!.R}/@${B}/amm/trades?txid=${won[0].txid}`)).json().catch(() => undefined) as Record<string, unknown> | undefined : undefined;
          check(row?.poolId === poolB && won[0]?.beef !== undefined, `cross host: the relaying host's overlay holds the accepted swap when the answer comes (its trade row: ${JSON.stringify(row)?.slice(0, 100)})`);
        } else {
          const moved = await until("the pools route at the new outpoint", async () => ((await get3(`/@${B}/amm/pools`)) as PoolsB | undefined)?.pools?.find((q) => q.poolId === poolB && q.outpoint === next), 30_000);
          const row = won[0]?.txid ? await get3(`/@${B}/amm/trades?txid=${won[0].txid}`) as Record<string, unknown> | undefined : undefined;
          check(!!moved && row?.poolId === poolB, `…/@<B>/amm/pools lists the pool at the accepted swap's continuation; its trade row (${JSON.stringify(row)?.slice(0, 120)})`);
          const life = (moved as { lifetime?: { satsIn?: number; tokensIn?: number; lastTradeAt?: number } } | undefined)?.lifetime;
          check(typeof life?.lastTradeAt === "number" && (life.satsIn ?? 0) + (life.tokensIn ?? 0) > 0, `…its row carries the pool's counters, lifetime (0.19.0; ${JSON.stringify(life)?.slice(0, 160)})`);
        }
        return won[0]?.txid;
      };
      if (chain) {
        // 0.18.0, PORTED TO SKEIN NEXT (plan-ox-port PX5): FIVE swaps in a row on the pool by ONE taker, each funded by
        // the previous swap's sats change (an output of a transaction the token's topic admitted), the page's own code
        // building each leg (skein-amm next's @dcasegr/amm-client, built locally: PoolTemplate.swap, `fundingBeef` with
        // `topicAdmitted`) and its funding BEEF — on next validated IN FULL by the validator's chain app at its door
        // (Q1): the request {funding, swap, pool} and every reply `beef` under CHAIN_BOUND (`requestBeef`, the one BEEF
        // ending in the swap, is gone).
        const amm = await ammClient();
        check(!!amm, `chain: skein-amm next's @dcasegr/amm-client (${AMM_CLIENT_DIR}, built: cd web/client && npm run build) loads for the page's own leg code (${amm ? `ok, @bsv/sdk ${amm.sdkVersion}` : "not built, or web/ui has no node_modules (cd web/ui && npm ci)"})`);
        if (amm) {
          const assetHex = Buffer.from(ftx.get("token_deploy")!.hash() as number[]).toString("hex");
          const takerPkh = Buffer.from(taker.toPublicKey().toHash() as number[]).toString("hex");
          const S4 = amm.sdk4;
          const taker4 = S4.PrivateKey.fromHex(taker.toHex());
          const to4 = (t: InstanceType<typeof Transaction>) => S4.Transaction.fromBinary(t.toBinary());
          const signTaker = () => ({ sign: (tx: any, i: number) => new S4.P2PKH().unlock(taker4).sign(tx, i), estimateLength: async () => 107 });
          let poolTx: InstanceType<typeof Transaction> = pd, fundTx: InstanceType<typeof Transaction> = ft, fundVout = 5;
          // The taker's wallet BEEF (the client's sdk): what a wallet hands the page for its rows, growing with every swap.
          const wallet = S4.Beef.fromBinary(Array.from(ft.toBEEF()));
          const sizes: Array<{ request: number; funding: number; reply: number }> = [];
          const postLeg = async (funding: number[], t: InstanceType<typeof Transaction>, pool: string): Promise<Rec> => {
            const res = await fetch(`${R3}/@${B}/amm/swap`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ funding: b64(funding), swap: b64(t.toBinary()), pool, validator: b64(Buffer.from(SHARED, "hex")), peerId }) });
            return await res.json() as Rec;
          };
          const bytesOf = (x: unknown) => { const b = (x as { "/"?: { bytes?: string } } | undefined)?.["/"]?.bytes; return b === undefined ? undefined : Buffer.from(b, "base64"); };
          const legOn = async (src: InstanceType<typeof Transaction>, vout: number) => {
            const p4 = to4(poolTx), s4 = to4(src);
            const call = await amm.PoolTemplate.swap({
              pool: { txid: p4.id("hex"), vout: 0, satoshis: p4.outputs[0].satoshis, script: p4.outputs[0].lockingScript, sourceTransaction: p4 },
              inputs: [{ txid: s4.id("hex"), vout, satoshis: s4.outputs[vout].satoshis, lockingScript: s4.outputs[vout].lockingScript, sourceTransaction: s4, unlock: signTaker() }],
              amountIn: 2_000n, bsvIn: true, userPkh: takerPkh, commissionPkh: comFor(relayId, `${poolTx.id("hex")}_0`), changePkh: takerPkh, fee: { sats: 2_000 },
            });
            return Transaction.fromBinary(call.tx.toBinary());
          };
          for (let i = 1; i <= 5; i++) {
            const t = await legOn(fundTx, fundVout);
            const pool = `${poolTx.id("hex")}_0`;
            const funding = amm.fundingBeef(wallet, fundTx.id("hex"), [fundTx.id("hex")], { poolTxid: poolTx.id("hex"), admitted: amm.topicAdmitted(assetHex, poolTx.id("hex")) }) as number[];
            // The request's body as the relay writes it (dag-cbor {funding, swap, pool}; unsigned).
            const req = sk.cid.encode({ funding: Uint8Array.from(funding), swap: Uint8Array.from(t.toBinary()), pool }).bytes.length;
            const got = await postLeg(funding, t, pool);
            const signed = bytesOf(got.tx), beef = bytesOf(got.beef);
            if (got.ok !== true || !signed) { check(false, `chain: swap ${i} accepted (${got.reason}: ${String(got.detail).slice(0, 300)})`); break; }
            sizes.push({ request: req, funding: funding.length, reply: beef?.length ?? -1 });
            const st = Transaction.fromBinary(Array.from(signed));
            wallet.mergeRawTx(st.toBinary());
            poolTx = st;
            fundTx = st;
            fundVout = st.outputs.length - 1;
            check(st.outputs[fundVout]!.lockingScript.toHex() === takerLock.toHex(), `chain: swap ${i} accepted (${st.id("hex").slice(0, 8)}…): request ${req} bytes (funding BEEF ${funding.length}), reply beef ${beef?.length} bytes; its sats change the taker's, funding the next`);
          }
          const worst = sizes.reduce((m, x) => Math.max(m, x.request, x.reply), 0);
          check(sizes.length === 5 && worst <= CHAIN_BOUND, `chain: five swaps in a row on one pool by one taker, every request and reply BEEF ≤ ${CHAIN_BOUND} bytes (largest ${worst}; requests ${sizes.map((x) => x.request).join(", ")}; replies ${sizes.map((x) => x.reply).join(", ")})`);
          if (sizes.length === 5) {
            // 0.46.2 (D6), on next: a funding naming by txid a transaction the validator does not hold — the taker's own
            // transaction X (spending its change, never submitted anywhere) by txid alone, the leg spending X — is
            // refused AT THE VALIDATOR'S DOOR by its chain app's validate (Q1; skein-amm next swapCheck), nothing
            // written there, the relay answering it at once (`unreachable`, the door's refusal named: PX4 agent call 5);
            // no hang, no lock: the next request on the pool (the real change) is accepted.
            const x = new Transaction();
            x.addInput({ sourceTransaction: fundTx, sourceOutputIndex: fundVout, unlockingScriptTemplate: new P2PKH().unlock(taker), sequence: 0xffffffff });
            x.addOutput({ lockingScript: takerLock, satoshis: fundTx.outputs[fundVout]!.satoshis! - 200 });
            await x.sign();
            const t = await legOn(x, 0);
            const ub = new S4.Beef();
            ub.mergeTxidOnly(x.id("hex"));
            ub.atomicTxid = x.id("hex");
            const unheld = ub.toBinary() as number[];
            const tip0 = await tipOf(z!);
            const t0 = Date.now();
            const got = await postLeg(unheld, t, `${poolTx.id("hex")}_0`);
            const took = Date.now() - t0;
            check(got.ok === false && got.reason === "unreachable" && /the validator's host: 400 ERR_BEEF/.test(String(got.detail)) && took < 10_000 && (await tipOf(z!)) === tip0,
              `chain: a funding naming by txid a transaction the validator does not hold (${x.id("hex").slice(0, 8)}…) refused at once at the validator's door, ${took} ms, B's log unchanged (${got.reason}: ${String(got.detail).slice(0, 220)})`);
            const t2 = await legOn(fundTx, fundVout);
            const funding = amm.fundingBeef(wallet, fundTx.id("hex"), [fundTx.id("hex")], { poolTxid: poolTx.id("hex"), admitted: amm.topicAdmitted(assetHex, poolTx.id("hex")) }) as number[];
            const n0 = Date.now();
            const next = await postLeg(funding, t2, `${poolTx.id("hex")}_0`);
            check(next.ok === true && !!bytesOf(next.tx), `chain: the next request on the pool accepted, ${Date.now() - n0} ms (no lock left: ${next.ok === true ? String(next.txid).slice(0, 8) + "…" : `${next.reason}: ${String(next.detail).slice(0, 200)}`})`);
          }
        }
      } else {
      // n on the deployed pool output.
      const w1 = await race(n, 0, `${pd.id("hex")}_0`);
      if (w1 && !cross) {
        // 0.21.0 (skein-amm 0.49.0 recognizers): the swap's hop row under amm/hop, its fee outputs filed in B's wallet
        // app — the validator fee (this host's validator) and the commission (this exchange's per-swap key) — basket
        // bsv (a buy pays its fees in sats); the token fee tally read.
        const hops = await get3(`/@${B}/events/amm/hop`) as Array<{ record?: Record<string, unknown> }> | undefined;
        const hop = hops?.map((h) => h.record ?? {}).find((r) => r.txid === w1 && r.type === "swap");
        const fv = (hop?.feeVouts ?? {}) as { validator?: number; commission?: number };
        check(!!hop && typeof fv.validator === "number" && typeof fv.commission === "number", `amm/hop: the accepted swap's row, feeVouts ${JSON.stringify(fv)}`);
        const wo = await get3(`/@${B}/wallet/outputs?basket=bsv`) as { outputs?: Array<{ outpoint?: string }> } | undefined;
        const ops = new Set((wo?.outputs ?? []).map((o) => o.outpoint));
        const wb = await get3(`/@${B}/wallet/balance?basket=bsv`) as { satoshis?: number } | undefined;
        check(ops.has(`${w1}.${fv.validator}`) && ops.has(`${w1}.${fv.commission}`) && (wb?.satoshis ?? 0) > 0, `…the validator fee and the commission filed in B's wallet, basket bsv (${[...ops].join(", ").slice(0, 200)}; balance ${JSON.stringify(wb)})`);
        const ft = await get3(`/@${B}/amm/fees/tokens`) as { tokenId?: string; units?: number } | undefined;
        check(ft?.tokenId === B && typeof ft.units === "number", `…the token fee tally /@<B>/amm/fees/tokens: ${JSON.stringify(ft)}`);
      }
      // Two more on the same output afterwards: the pool is spent and nothing in flight — pool_spent at once, none signed.
      if (w1 && n === 2 && !cross) {
        const late = await Promise.all([2, 3].map(async (k) => relay(await swapOn(k), `${pd.id("hex")}_0`)));
        check(late.every((g) => g.ok === false && g.reason === "pool_spent" && nextOf(g) === `${w1}_0`), `…two more on the spent output afterwards: refused pool_spent with the new state, none signed (${late.map((g) => g.reason).join(", ")})`);
      }
      if (!cross && n === 3) {
        // The page's connection is the only timer: a call whose dial hangs (a TCP peer that accepts and never speaks),
        // the page's request closed mid-call → the host's call cancelled at once, nothing answered, nothing in B's log.
        const hold = createServer((c) => { c.on("error", () => {}); });
        await new Promise<void>((r) => hold.listen(0, "127.0.0.1", () => r()));
        const holdPort = (hold.address() as { port: number }).port;
        const kpub = new PrivateKey("5d".repeat(32), 16).toPublicKey().encode(true) as number[];
        const silentPeer = (sdk as unknown as { Utils: { toBase58: (b: number[]) => string } }).Utils.toBase58([0x00, 0x25, 0x08, 0x02, 0x12, 0x21, ...kpub]);
        const t0 = await tipOf(z);
        const ac = new AbortController();
        const before = lines3.length;
        const p = relayVia(R3, await swapOn(2), `${pd.id("hex")}_0`, `/ip4/127.0.0.1/tcp/${holdPort}/p2p/${silentPeer}`, ac.signal).then(() => "answered", (e: Error) => `the page's fetch: ${e.name}`);
        await sleep(400);
        const closedAt = Date.now();
        ac.abort();
        const fetchEnd = await p;
        const line = await until("the host's call cancelled", () => lines3.slice(before).find((l) => /cancelled/.test(l)), 5_000);
        const ms = Date.now() - closedAt;
        hold.close();
        check(fetchEnd === "the page's fetch: AbortError" && !!line && ms < 3_000 && (await tipOf(z)) === t0,
          `a request closed mid-call (its dial held by a peer that never speaks): the host's call cancelled at once (${ms} ms: ${String(line).slice(0, 140)}); B's log unchanged`);
      }
      if (cross) {
        // The validator's host stopped: the next call from the relaying host fails at once, named.
        await z.stop().catch(() => {});
        z = undefined;
        const t0 = Date.now();
        const gone = await relay(await swapOn(3), `${pd.id("hex")}_0`);
        const ms = Date.now() - t0;
        check(gone.status === 200 && gone.ok === false && gone.reason === "unreachable" && ms < 10_000, `cross host: the validator's host stopped → unreachable at once (${ms} ms: ${String(gone.detail).slice(0, 120)})`);
      }
      }
    } finally {
      await z?.stop().catch(() => {});
      await xh?.run.stop().catch(() => {});
      if (ROCKS) await sleep(1500);
      if (!process.env.KEEP) { rmSync(home3, { recursive: true, force: true }); if (xh) rmSync(xh.home, { recursive: true, force: true }); }
    }
  };
  /**
   * A relaying host of its own key (cross): bootstrapped to the validator's node, B enabled there (market only: no
   * terms), the pool's deploy in its overlay (so it holds the lineage the validator's BEEF continues).
   */
  const relayHost = async (_v: Running, _peer: string, bootstrap: string): Promise<{ run: Running; home: string; R: string; id: string }> => {
    const home4 = mkdtempSync(join(tmpdir(), "ox-accept-relay-"));
    writeFileSync(join(home4, "key"), `${"6e".repeat(32)}\n`, { mode: 0o600 });
    const port4 = await freePort(), hostPort4 = await freePort(), p2pPort4 = await freePort();
    writeFileSync(join(home4, "host.env"), [
      `SKEIN_KEY_FILE=${join(home4, "key")}`,
      ...(ROCKS ? [`SKEIN_STORE_ROCKSDB=${join(home4, "store-rocksdb")}`] : FILE ? [] : [`SKEIN_STORE_SQLITE=${join(home4, "store.sqlite")}`]),
      `SKEIN_ROOT_INSTANCE=${SWAP}`, "SKEIN_NETWORK=regtest", `SKEIN_ROUTER_PORT=${port4}`, `SKEIN_HOST_PORT=${hostPort4}`, `SKEIN_HEADERS_URL=${feedUrl}`,
      `SKEIN_ARC_URL=${arcade.url}`, "SKEIN_ARC_TOKEN=t", `SKEIN_ARC_EVENTS_URL=${arcade.eventsUrl}`, `SKEIN_LIBP2P_LISTEN=/ip4/127.0.0.1/tcp/${p2pPort4}`, ...P2P_OFF,
      ...(kernel ? [`SKEIN_KERNEL_BIN=${kernel}`] : []), "",
    ].join("\n"));
    const env4: Env = { vars: { HOME: process.env.HOME, PATH: process.env.PATH, SKEIN_HOME: home4 }, out: (l) => { if (process.env.VERBOSE) process.stdout.write(`  4| ${l}\n`); }, err: (l) => { process.stdout.write(`  4! ${l}\n`); } };
    const R4 = `http://127.0.0.1:${port4}`;
    const fr4 = await hosts.firstRun(sk, env4, { imagesDir });
    check(!fr4.failed, `relaying host: the first run (${fr4.made.join("; ")})`);
    if (ROCKS) await sleep(1500);
    const w = await hosts.startExchange(sk, settings(sk, env4, { imagesDir }), { imagesDir });
    await w.exchange.idle();
    await until("the relaying host's chain at the fixtures' roots", async () => { const t = await (await w.host.router.hydrate(SWAP)).kernel.chainTip(); return t && t.height >= topH ? t : undefined; });
    await (await claimedAt(w, R4)).configure({ fn: "enable", args: { tokenId: B, beef: Uint8Array.from(ftx.get("token_deploy")!.toAtomicBEEF()) } });
    check(!!(await until("/@B/amm/token on the relaying host", async () => (await fetch(`${R4}/@${B}/amm/token`)).status === 200 ? true : undefined, 60_000)), "relaying host: B enabled by its admin (market only)");
    await w.exchange.idle();
    // plan-ox-port F: no bootstrap — the validator's node dialled by its address (loopback).
    const dialled = await w.host.router.p2p!.connect(B, _peer, [bootstrap]).then(() => "connected", (e: Error) => e.message);
    check(dialled === "connected", `relaying host: the validator's node dialled by its address (${bootstrap}): ${dialled}`);
    const st = (await fetch(`${R4}/submit`, { method: "POST", headers: { "content-type": "application/octet-stream", "x-topics": JSON.stringify([tmB]) }, body: Uint8Array.from(ftx.get("pool_deploy")!.toBEEF()) })).status;
    const pools4 = await (await fetch(`${R4}/@${B}/amm/pools`)).json().catch(() => ({})) as { market?: { identityKey?: string } };
    const id = pools4.market?.identityKey ?? "";
    check(st === 200 && /^0[23][0-9a-f]{64}$/.test(id) && id === w.db.get(B)?.identity && (await w.host.router.p2p?.peerId(B)) !== _peer, `relaying host: the pool's deploy in its overlay (${st}); its market identity ${id.slice(0, 8)}… (its own commission keys); its own node`);
    return { run: w, home: home4, R: R4, id };
  };
  /**
   * swap's pages (plan-ox-port PX5, M5): the pages as committed (apps/swap/www, built by scripts/www.sh from the sibling
   * next worktrees) served by a next host, and the page client they are built from (skein-amm next's
   * @dcasegr/amm-client, built locally: `ammClient`) driving that host as the Settings page does — its wallet's
   * BRC-104-signed requests to /amm/claim and /amm/configure, dag-cbor {fn, args} → {fn, result}: a stranger refused
   * 403 before the claim; the claim (and a second one refused `claimed`); isRoot the claimant only (not the host's key);
   * defaults, the enable price, discovery; enable (the deploy from the wallet's basket, the token instance born and
   * started), the token's terms, disable, enable again; a fresh host of its own (the fixtures' B).
   */
  const pagesHost = async () => {
    const amm = await ammClient();
    check(!!amm, `swap's pages: the page client (${AMM_CLIENT_DIR}) loads`);
    if (!amm) return;
    const home5 = mkdtempSync(join(tmpdir(), "ox-accept-pages-"));
    writeFileSync(join(home5, "key"), `${"5e".repeat(32)}\n`, { mode: 0o600 });
    const port5 = await freePort(), hostPort5 = await freePort(), p2pPort5 = await freePort();
    writeFileSync(join(home5, "host.env"), [
      `SKEIN_KEY_FILE=${join(home5, "key")}`,
      ...(ROCKS ? [`SKEIN_STORE_ROCKSDB=${join(home5, "store-rocksdb")}`] : FILE ? [] : [`SKEIN_STORE_SQLITE=${join(home5, "store.sqlite")}`]),
      `SKEIN_ROOT_INSTANCE=${SWAP}`, "SKEIN_NETWORK=regtest", `SKEIN_ROUTER_PORT=${port5}`, `SKEIN_HOST_PORT=${hostPort5}`, `SKEIN_HEADERS_URL=${feedUrl}`,
      `SKEIN_ARC_URL=${arcade.url}`, "SKEIN_ARC_TOKEN=t", `SKEIN_ARC_EVENTS_URL=${arcade.eventsUrl}`, `SKEIN_LIBP2P_LISTEN=/ip4/127.0.0.1/tcp/${p2pPort5}`, ...P2P_OFF,
      ...(kernel ? [`SKEIN_KERNEL_BIN=${kernel}`] : []), "",
    ].join("\n"));
    const env5: Env = { vars: { HOME: process.env.HOME, PATH: process.env.PATH, SKEIN_HOME: home5 }, out: (l) => { if (process.env.VERBOSE) process.stdout.write(`  5| ${l}\n`); }, err: (l) => { process.stdout.write(`  5! ${l}\n`); } };
    const R5 = `http://127.0.0.1:${port5}`;
    let p: Running | undefined;
    try {
      const fr5 = await hosts.firstRun(sk, env5, { imagesDir });
      check(!fr5.failed, `swap's pages: a host of its own, the first run (${fr5.made.join("; ")})`);
      if (ROCKS) await sleep(1500);
      p = await hosts.startExchange(sk, settings(sk, env5, { imagesDir }), { imagesDir });
      await p.exchange.idle();
      await until("the pages host's chain at the fixtures' roots", async () => { const t = await (await p!.host.router.hydrate(SWAP)).kernel.chainTip(); return t && t.height >= topH ? t : undefined; });

      // The pages as committed, served: the AMM pages at /, the 1Color pages at /color/; the bundle is next's client.
      const html = await (await fetch(`${R5}/`)).text();
      const js = /src="\.?\/?(assets\/index-[^"]+\.js)"/.exec(html)?.[1];
      const bundle = js ? await (await fetch(`${R5}/${js}`)).text() : "";
      const committed = js ? readFileSync(join(SWAP_APP_DIR, "www", js), "utf8") : "";
      const colorTokens = await fetch(`${R5}/color/tokens/`);
      check(!!js && bundle.length > 0 && bundle === committed && bundle.includes('"/configure"') && bundle.includes('"/claim"') && bundle.includes("not admitted by this exchange's overlay") && colorTokens.status === 200,
        `swap's pages: GET / serves the committed apps/swap/www (${js}, ${bundle.length} bytes: the rows /amm/claim and /amm/configure, the E3 check), GET /color/tokens/ ${colorTokens.status}`);

      // The page client, as the Settings page holds it: a wallet (the client's @bsv/sdk 4 ProtoWallet) whose basket
      // holds B's deploy (what a deployer's wallet hands `deployBeef`), the exchange's origin.
      const S4 = amm.sdk4;
      const deployAtomic = Array.from(ftx.get("token_deploy")!.toAtomicBEEF() as number[]);
      const walletOf = (hex: string) => {
        const w = new S4.ProtoWallet(S4.PrivateKey.fromHex(hex));
        const dep = ftx.get("token_deploy")!.id("hex");
        w.listOutputs = async (a: { basket?: string }) => String(a.basket ?? "").includes(dep)
          ? { totalOutputs: 1, outputs: [{ outpoint: `${dep}.0`, satoshis: 1, spendable: true }], BEEF: deployAtomic }
          : { totalOutputs: 0, outputs: [] };
        return w;
      };
      const clientOf = (hex: string) => amm.createClient({ origin: R5, wallet: walletOf(hex) });
      const stranger = clientOf("4d".repeat(32));
      const c = clientOf(admin.toHex());
      const hostId = p.db.get(SWAP)?.identity ?? "";
      const t0 = String(await (await p.host.router.hydrate(SWAP)).kernel.tip());
      const before = await c.claimStatus();
      const refused = await stranger.setDefaultTerms({ lpBps: 1, validatorBps: 1, commissionBps: 1 }).then(() => "sent", (e: Error) => e.message);
      check(before.claimed === false && before.identity === hostId && /configure defaults: HTTP 403 ERR_FORBIDDEN/.test(refused) && String(await (await p.host.router.hydrate(SWAP)).kernel.tip()) === t0,
        `swap's pages: unclaimed (swap ${String(before.identity).slice(0, 8)}…); a stranger's /amm/configure from the client refused at the row's role, no entry (${refused.slice(0, 120)})`);
      const claimed = await c.claimExchange().then((v: boolean) => v, (e: Error) => e.message);
      await p.exchange.idle();
      const granted = await until("amm.admin granted", async () => (await p!.exchange.holders(SWAP, "amm.admin")).includes(ADMIN) ? true : undefined);
      const st = await c.claimStatus();
      check(claimed === true && !!granted && st.claimant === ADMIN.toLowerCase(), `swap's pages: claimExchange() — the wallet's signed {fn: "claim"} to /amm/claim; the host granted amm.admin (claimant ${String(st.claimant).slice(0, 8)}…)`);
      const second = await stranger.claimExchange().then(() => "claimed", (e: Error) => e.message);
      check(/claimed already: another wallet is its admin/.test(second), `swap's pages: a second claim refused 409 claimed (${second})`);
      check(await c.isRoot(ADMIN) === true && await c.isRoot(hostId) === false && await stranger.isRoot("02" + "4d".repeat(32)) === false, "swap's pages: isRoot — the claimant yes; the host's key (root on swap) no: it does not configure (Q3)");

      await c.setDefaultTerms({ lpBps: 30, validatorBps: 5, commissionBps: 25 });
      await c.setDefaultMarket(2);
      await c.setEnablePrice(2_000);
      const d1 = await c.defaults();
      await c.setEnablePrice(null);
      await c.clearDefaultMarket();
      const d2 = await c.defaults();
      check(JSON.stringify(d1) === JSON.stringify({ terms: { lpFeeBps: 30, validatorFeeBps: 5, commissionBps: 25 }, market: { minCommissionBps: 2 }, enablePriceSats: 2000 }) && JSON.stringify(d2) === JSON.stringify({ terms: { lpFeeBps: 30, validatorFeeBps: 5, commissionBps: 25 } }),
        `swap's pages: setDefaultTerms, setDefaultMarket, setEnablePrice → /amm/defaults ${JSON.stringify(d1)}; the price off and the market cleared → ${JSON.stringify(d2)}`);
      await c.setDiscovery(true);
      await p.exchange.idle();
      const on = await c.discoveryState();
      const dOn = await until("discovery started", async () => (await fetch(`${R5}/@${DISCOVERY}/1color/tokens`)).status === 200 ? true : undefined);
      await c.setDiscovery(false);
      await p.exchange.idle();
      check(on.on === true && !!dOn && (await c.discoveryState()).on === false, "swap's pages: setDiscovery(true) → on, the discovery instance started; setDiscovery(false) → off");

      const sent = await c.enableToken(B).then((v: unknown) => v, (e: Error) => e.message);
      await p.exchange.idle();
      const tokenUp = await until("/@B/amm/token on the pages host", async () => (await fetch(`${R5}/@${B}/amm/token`)).status === 200 ? true : undefined, 60_000);
      const listedB = (await c.registeredTokens()).find((t: { tokenId: string }) => t.tokenId === B);
      check(JSON.stringify(sent) === JSON.stringify({ beefFrom: "wallet" }) && !!tokenUp && listedB?.status === "enabled",
        `swap's pages: enableToken(B) — {fn: "enable", args: {tokenId, beef: the wallet basket's deploy}} to /amm/configure (${JSON.stringify(sent)}); B's instance born and answering /@B/amm/token; the list says enabled`);
      await c.setTokenTerms(B, { lpBps: 40, validatorBps: 6, commissionBps: 3 });
      await p.exchange.idle();
      const terms = await until("B's terms", async () => { const v = await c.tokenTerms(B).catch(() => null); return v && v.lpFeeBps === 40 ? v : undefined; });
      check(!!terms && terms.validatorFeeBps === 6 && terms.commissionBps === 3, `swap's pages: setTokenTerms(B) → the host sent root's terms to B; tokenTerms(B) ${JSON.stringify(terms)}`);
      await c.disableToken(B);
      await p.exchange.idle();
      const off = (await c.registeredTokens()).find((t: { tokenId: string }) => t.tokenId === B)?.status;
      const stopped = await until("B stopped", async () => (await fetch(`${R5}/@${B}/amm/token`)).status === 404 ? true : undefined);
      const again = await c.enableToken(B).then((v: unknown) => v, (e: Error) => e.message);
      await p.exchange.idle();
      const back = await until("B started again", async () => (await fetch(`${R5}/@${B}/amm/token`)).status === 200 ? true : undefined, 60_000);
      check(off === "disabled" && !!stopped && !!back && (await c.registeredTokens()).find((t: { tokenId: string }) => t.tokenId === B)?.status === "enabled",
        `swap's pages: disableToken(B) → disabled, its instance stopped; enableToken(B) again (no BEEF: the kept deploy; ${JSON.stringify(again)}) → enabled, started`);
    } finally {
      await p?.stop().catch(() => {});
      if (ROCKS) await sleep(1500);
      if (!process.env.KEEP) rmSync(home5, { recursive: true, force: true });
    }
  };
  await pagesHost();
  await raceHost(2);
  await raceHost(3);
  if ((process.env.OX_ACCEPT_CROSS ?? "").toLowerCase() !== "off") await raceHost(2, true);
  await raceHost(5, false, true);
  if ((process.env.OX_ACCEPT_CROSS ?? "").toLowerCase() !== "off") await crossCases();

  // ------------------------------------------------ M4 (plan-ox-port PX4): the relay to a validator on ANOTHER node
  // Each case on a fresh pair of hosts (the fixtures give one pool lineage to spend): the VALIDATOR's host V (the
  // fixtures' validator identity, terms set) and a RELAYING host H of its own key (market only), each claimed by the
  // admin's wallet, B enabled, the fixtures `fx` in both overlays; H dials V's node by its address (no bootstrap).
  // H's calls to V are real HTTP over the direct connection (P2PHost.fetch on /http/1.1, skein next a1894c8); the swap
  // request is unsigned (David 2026-11-30) and its outcome read by the swap's id.
  //   the lost answer, delivered (Q4): the answer dropped after V took the request → H reads V's outcome
  //     (/amm/validator/outcome?swap=<the swap's id>): 200, the page answered from it, NOTHING sent again;
  //   the lost answer, never delivered: the request dropped before V got it → the read says 404 → the SAME
  //     request sent once more → accepted;
  //   E1 (research-beef-walk-callers 1.1): a staged token transaction S the validator never saw (the taker's transfer of
  //     its tokens to itself), raw in the funding BEEF of a tokens-in swap → recorded at V's door (swapCheck → validate),
  //     judged by V's intake walk (admitted), the swap accepted; H's overlay takes it in at /amm/sync too.
  async function crossCases(): Promise<void> {
    const exchangeHost = async (tag: string, keyHex: string, o: { terms?: boolean; fx: string[]; multi?: boolean }) => {
      const home5 = mkdtempSync(join(tmpdir(), `ox-accept-${tag}-`));
      writeFileSync(join(home5, "key"), `${keyHex}\n`, { mode: 0o600 });
      const port5 = await freePort(), hostPort5 = await freePort(), p2p5 = await freePort();
      writeFileSync(join(home5, "host.env"), [
        `SKEIN_KEY_FILE=${join(home5, "key")}`, `SKEIN_STORE_SQLITE=${join(home5, "store.sqlite")}`,
        `SKEIN_ROOT_INSTANCE=${SWAP}`, "SKEIN_NETWORK=regtest", `SKEIN_ROUTER_PORT=${port5}`, `SKEIN_HOST_PORT=${hostPort5}`, `SKEIN_HEADERS_URL=${feedUrl}`,
        `SKEIN_ARC_URL=${arcade.url}`, "SKEIN_ARC_TOKEN=t", `SKEIN_ARC_EVENTS_URL=${arcade.eventsUrl}`, `SKEIN_LIBP2P_LISTEN=/ip4/127.0.0.1/tcp/${p2p5}`, ...P2P_OFF,
        ...(kernel ? [`SKEIN_KERNEL_BIN=${kernel}`] : []), "",
      ].join("\n"));
      const env5: Env = { vars: { HOME: process.env.HOME, PATH: process.env.PATH, SKEIN_HOME: home5 }, out: (l) => { if (process.env.VERBOSE) process.stdout.write(`  ${tag}| ${l}\n`); }, err: (l) => { process.stdout.write(`  ${tag}! ${l}\n`); } };
      const fr5 = await hosts.firstRun(sk, env5, { imagesDir });
      const run = await hosts.startExchange(sk, settings(sk, env5, { imagesDir }), { imagesDir });
      await run.exchange.idle();
      await until(`${tag}'s chain at the fixtures' roots`, async () => { const t = await (await run.host.router.hydrate(SWAP)).kernel.chainTip(); return t && t.height >= topH ? t : undefined; });
      const R5 = `http://127.0.0.1:${port5}`;
      const a = await claimedAt(run, R5);
      if (o.terms) {
        await a.configure({ fn: "defaults", args: { terms: { lpFeeBps: 30, validatorFeeBps: 5, commissionBps: 25 } } });
        await until(`${tag}'s defaults`, async () => ((await (await fetch(`${R5}/@${SWAP}/amm/defaults`)).json()) as { terms?: unknown }).terms ? true : undefined);
      }
      await a.configure({ fn: "enable", args: { tokenId: B, beef: Uint8Array.from(ftx.get("token_deploy")!.toAtomicBEEF()) } });
      const up = await until(`/@B/amm/token on ${tag}`, async () => (await fetch(`${R5}/@${B}/amm/token`)).status === 200 ? true : undefined, 60_000);
      await run.exchange.idle();
      if (o.multi) {
        // Several instances on the host's one node: A enabled beside B, and discovery on.
        await a.configure({ fn: "enable", args: { tokenId: A, beef: Uint8Array.from(dA.toAtomicBEEF()) } });
        await a.configure({ fn: "discovery", args: { on: true } });
        await until(`/@A/amm/token on ${tag}`, async () => (await fetch(`${R5}/@${A}/amm/token`)).status === 200 ? true : undefined, 60_000);
        await until(`discovery on ${tag}`, async () => (await fetch(`${R5}/@${DISCOVERY}/1color/tokens`)).status === 200 ? true : undefined, 60_000);
        await run.exchange.idle();
      }
      const sts: number[] = [];
      for (const n of o.fx) sts.push((await fetch(`${R5}/submit`, { method: "POST", headers: { "content-type": "application/octet-stream", "x-topics": JSON.stringify([tmB]) }, body: Uint8Array.from(ftx.get(n)!.toBEEF()) })).status);
      check(!fr5.failed && !!up && sts.every((x) => x === 200), `${tag}: its own host (first run, claimed, B enabled${o.terms ? " with terms" : ", market only"}), ${o.fx.join(" + ")} in its overlay (${sts.join(", ")})`);
      return { run, R: R5, home: home5, p2pPort: p2p5, env: env5 };
    };
    /** V (the validator) and H (the relaying host), H dialled to V's node by its address. */
    const pair = async (tag: string, fx: string[], o: { dialLater?: boolean } = {}) => {
      const v = await exchangeHost(`${tag}-v`, shared.toHex(), { terms: true, fx });
      const h = await exchangeHost(`${tag}-h`, "6e".repeat(32), { fx });
      const peerId = await v.run.host.router.p2p!.peerId(B);
      const dial = async () => {
        const d = await h.run.host.router.p2p!.connect(B, peerId, [`/ip4/127.0.0.1/tcp/${v.p2pPort}/p2p/${peerId}`]).then(() => "connected", (e: Error) => e.message);
        check(d === "connected", `${tag}: the relaying host dialled the validator's node by its address (${d})`);
      };
      if (!o.dialLater) await dial();
      return { v, h, peerId, relayId: h.run.db.get(B)!.identity!, dial };
    };
    const stop = async (p: { v: { run: Running; home: string }; h: { run: Running; home: string } }) => {
      for (const x of [p.h, p.v]) { await x.run.stop().catch(() => {}); if (!process.env.KEEP) rmSync(x.home, { recursive: true, force: true }); }
    };
    const taker = new PrivateKey("1e".repeat(32), 16);
    const TS = (sdk as unknown as { TransactionSignature: { formatBip143: (p: Record<string, unknown>) => Uint8Array } }).TransactionSignature;
    const Script = (sdk as unknown as { Script: { fromBinary: (b: number[]) => unknown } }).Script;
    /** A pool output's scriptCode (unlock.zig poolScriptCode): the lock after the 1Color value prefix, past OP_NOP OP_CODESEPARATOR. */
    const scriptCodeOf = (t: InstanceType<typeof Transaction>) => {
      const ps = t.outputs[0]!.lockingScript.toBinary();
      let off = 33;
      const nb = ps[off]!;
      off += nb >= 0x01 && nb <= 0x4b ? 1 + nb : nb === 0x4c ? 2 + ps[off + 1]! : 1;
      return Script.fromBinary(ps.slice(off + 1).slice(2));
    };
    const fxCom = Buffer.from(UnlockingScript.fromBinary(ftx.get("swap_bsv_in")!.inputs[0]!.unlockingScript!.toBinary()).chunks[6]!.data!).toString("hex");
    /**
     * The fixture swap `base` rebuilt for the relaying host `relayId`: its pool input on `pool:0` (the validator's slot
     * empty, the preimage recomputed), its other inputs `others` signed by the taker, its outputs as the fixture's with
     * the commission (push 6 and its output) paid to this relay's per-swap key.
     */
    const rebuilt = async (base: InstanceType<typeof Transaction>, pool: InstanceType<typeof Transaction>, others: Array<{ tx: InstanceType<typeof Transaction>; vout: number }>, relayId: string) => {
      const com = Buffer.from(commissionPkhFor(relayId, `${pool.id("hex")}_0`)).toString("hex");
      const t = new Transaction();
      t.version = base.version;
      t.lockTime = base.lockTime;
      t.addInput({ sourceTransaction: pool, sourceOutputIndex: 0, unlockingScript: new UnlockingScript(), sequence: 0xffffffff });
      for (const o of others) t.addInput({ sourceTransaction: o.tx, sourceOutputIndex: o.vout, unlockingScriptTemplate: new P2PKH().unlock(taker), sequence: 0xffffffff });
      for (const o of base.outputs) t.addOutput({ lockingScript: LockingScript.fromHex(o.lockingScript.toHex().replace(fxCom, com)), satoshis: o.satoshis });
      const pre = TS.formatBip143({ sourceTXID: pool.id("hex"), sourceOutputIndex: 0, sourceSatoshis: pool.outputs[0]!.satoshis!, transactionVersion: t.version, otherInputs: t.inputs.slice(1), outputs: t.outputs, inputIndex: 0, subscript: scriptCodeOf(pool), inputSequence: 0xffffffff, lockTime: t.lockTime, scope: 0x41 });
      // Push 1 the validator's signature (empty: the validator's slot), 6 the commission pkh, 11 the preimage; the change
      // pushes (9, 10) as the fixture's (its outputs are kept whole).
      const chunks = UnlockingScript.fromBinary(base.inputs[0]!.unlockingScript!.toBinary()).chunks.map((c, i) => (i === 6 ? { op: 20, data: Array.from(Buffer.from(com, "hex")) } : i === 1 ? { op: 0 } : i === 11 ? new LockingScript().writeBin(Array.from(pre)).chunks[0]! : c));
      t.inputs[0]!.unlockingScript = new UnlockingScript(chunks as never);
      await t.sign();
      return t;
    };
    const b64 = (b: number[] | Uint8Array) => ({ "/": { bytes: Buffer.from(b).toString("base64").replace(/=+$/, "") } });
    type Reply = { status?: number; ok?: boolean; reason?: string; detail?: string; txid?: string };
    const relayVia = async (origin: string, funding: number[], t: InstanceType<typeof Transaction>, pool: string, peerId: string): Promise<Reply> => {
      const res = await fetch(`${origin}/@${B}/amm/swap`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ funding: b64(funding), swap: b64(t.toBinary()), pool, validator: b64(Buffer.from(SHARED, "hex")), peerId }) });
      return { status: res.status, ...(await res.json().catch(() => ({})) as Reply) };
    };
    type Frame = { method: string; path: string; query: string; topics?: string; hex: string };
    /**
     * The relaying host's HTTP calls to the validator (P2PHost.fetch), recorded (method, path, query, body bytes); the
     * first swap request dropped `drop`: after V answered it (its answer lost) or before it was sent (V never got it).
     * Read with the function it returns. The go target (OX5): the binary's recording transport — `frames` cleared now,
     * then read; `fault {match: "/amm/validator/swap", when: drop, once}` (the same two texts thrown at the relay).
     */
    const tap = async (run: Running, drop?: "after" | "before"): Promise<() => Promise<Frame[]>> => {
      if (GO) {
        const g = run.host.router.p2p as unknown as GoP2P;
        await g.frames(true);
        if (drop) await g.fault("/amm/validator/swap", drop);
        return async () => (await g.frames()).map((f) => ({ method: f.method, path: f.path, query: f.query ? `?${f.query}` : "", ...(f.topics ? { topics: f.topics } : {}), hex: f.hex }));
      }
      const p2p = run.host.router.p2p!;
      const real = p2p.fetch.bind(p2p);
      const frames: Frame[] = [];
      let pending: "after" | "before" | undefined = drop;
      p2p.fetch = (async (h: string, peer: string, url: string | URL, init: { method?: string; headers?: Record<string, string>; body?: unknown } = {}) => {
        const u = new URL(String(url), "http://x");
        const body = init.body instanceof Uint8Array ? init.body : new Uint8Array();
        const f = { method: String(init.method ?? "GET"), path: u.pathname, query: u.search, ...(init.headers?.["x-topics"] ? { topics: init.headers["x-topics"] } : {}), hex: Buffer.from(body).toString("hex") };
        frames.push(f);
        if (pending && f.path.endsWith("/amm/validator/swap")) {
          const mode = pending;
          pending = undefined;
          if (mode === "before") throw new Error("the write failed: the request dropped by the test (the validator never got it)");
          const r = await real(h, peer, url, init as never);
          await r.arrayBuffer();
          throw new Error("the connection closed without an answer: the answer dropped by the test");
        }
        return await real(h, peer, url, init as never);
      }) as typeof p2p.fetch;
      return async () => frames;
    };
    const facts = async (origin: string, name: string) => await (await fetch(`${origin}/@${B}/events/${name}`)).json().catch(() => []) as Array<{ record?: Record<string, unknown> }>;
    const fund = ftx.get("fund")!, pd = ftx.get("pool_deploy")!, buy = ftx.get("swap_bsv_in")!;

    // ---- the lost answer (Q4), both ways, on pool_deploy:0 (the fixture's buy rebuilt for each relaying host)
    for (const drop of ["after", "before"] as const) {
      const p = await pair(`lost-${drop}`, ["pool_deploy"]);
      try {
        const frames = await tap(p.h.run, drop);
        const t = await rebuilt(buy, pd, [{ tx: fund, vout: 1 }], p.relayId);
        const id = Buffer.from(swapIdOf(Array.from(t.toBinary()))).toString("hex");
        const t0 = Date.now();
        const got = await relayVia(p.h.R, Array.from(fund.toAtomicBEEF()), t, `${pd.id("hex")}_0`, p.peerId);
        const ms = Date.now() - t0;
        const fs = await frames();
        const swaps = fs.filter((f) => f.method === "POST" && f.path === `/@${B}/amm/validator/swap`);
        const reads = fs.filter((f) => f.method === "GET" && f.path === `/@${B}/amm/validator/outcome` && f.query === `?swap=${id}`);
        const outcomes = await facts(p.v.R, `amm/swap/${id}`);
        const row = got.txid ? await (await fetch(`${p.h.R}/@${B}/amm/trades?txid=${got.txid}`)).json().catch(() => undefined) as { poolId?: string } | undefined : undefined;
        if (drop === "after") {
          check(got.status === 200 && got.ok === true && swaps.length === 1 && reads.length === 1 && outcomes.length === 1 && row?.poolId === `${pd.id("hex")}_0`,
            `M4 lost answer (delivered, real HTTP): the answer dropped after the validator took the unsigned request → the relay READ its outcome by the swap's id (200) and answered the page from it, nothing sent again (${ms} ms; ${got.ok ? `accepted ${String(got.txid).slice(0, 8)}…` : `${got.reason}: ${got.detail}`}; HTTP: ${swaps.length} request, ${reads.length} read ?swap=${id.slice(0, 8)}…; the validator's amm/swap/<id> facts ${outcomes.length}; the relaying host's trade row ${row ? "there" : "missing"})`);
        } else {
          check(got.status === 200 && got.ok === true && swaps.length === 2 && swaps[0]!.hex === swaps[1]!.hex && reads.length === 1 && outcomes.length === 1 && row?.poolId === `${pd.id("hex")}_0`,
            `M4 lost answer (never delivered, real HTTP): the request dropped before the validator got it → the outcome read said 404 → the SAME request sent once more → accepted (${ms} ms; ${got.ok ? `accepted ${String(got.txid).slice(0, 8)}…` : `${got.reason}: ${got.detail}`}; HTTP: ${swaps.length} requests ${swaps.length === 2 && swaps[0]!.hex === swaps[1]!.hex ? "byte-identical" : "DIFFERENT"}, ${reads.length} read; the validator's amm/swap/<id> facts ${outcomes.length})`);
        }
      } finally { await stop(p); }
    }

    // ---- E1 (planner's ruling 2026-11-30: token transactions reach an overlay one at a time, each its own submission):
    // the taker stages S (its 50,000 tokens, pool_deploy:1, moved to itself) and the page submits S to ITS host (the
    // relaying host H); the tokens-in swap spending S:0 relayed through H to the validator on another node.
    const sell = ftx.get("swap_tokens_in")!;
    const staged = async (lockTime = 0) => {
      const t = new Transaction();
      t.lockTime = lockTime;
      t.addInput({ sourceTransaction: pd, sourceOutputIndex: 1, unlockingScriptTemplate: new P2PKH().unlock(taker), sequence: lockTime ? 0xfffffffe : 0xffffffff });
      t.addOutput({ lockingScript: pd.outputs[1]!.lockingScript, satoshis: pd.outputs[1]!.satoshis });
      await t.sign();
      return t;
    };
    const submitTo = async (origin: string, t: InstanceType<typeof Transaction>) => {
      const r = await fetch(`${origin}/submit`, { method: "POST", headers: { "content-type": "application/octet-stream", "x-topics": JSON.stringify([tmB]) }, body: Uint8Array.from(t.toBEEF()) });
      return { status: r.status, text: await r.text() };
    };
    const verdictAt = async (origin: string, txid: string) => (await facts(origin, `amm/topic/tx/${txid}`)).at(-1)?.record?.verdict;
    const e1 = async (mode: "delivered" | "refused" | "held") => {
      // The nodes are connected only AFTER the page's submission of S to H (and past GossipSub's message cache, ~5 s):
      // connected, H's admission announcement of S would reach V by the live sync (announce → fetch → /amm/sync)
      // and the relay would find S held there already (run6: that race, the delivery skipped).
      const p = await pair(`e1-${mode}`, ["pool_deploy", "swap_bsv_in"], { dialLater: true });
      try {
        const S = await staged();
        const sId = S.id("hex");
        const page = await submitTo(p.h.R, S);
        await sleep(8_000);
        await p.dial();
        check(page.status === 200 && (await verdictAt(p.h.R, sId)) === "admitted", `E1 ${mode}: the page submitted the staged S (${sId.slice(0, 8)}…) to its host: admitted there (${page.status})`);
        if (mode === "held") check((await submitTo(p.v.R, S)).status === 200, "E1 held: S submitted to the validator's host too, beforehand");
        let rival: InstanceType<typeof Transaction> | undefined;
        if (mode === "refused") {
          // The validator's overlay took ANOTHER spend of pool_deploy:1 first: S is a double spend there.
          rival = await staged(1);
          check((await submitTo(p.v.R, rival)).status === 200, `E1 refused: a rival spend of pool_deploy:1 (${rival.id("hex").slice(0, 8)}…) admitted at the validator first`);
        }
        const before = { v: await verdictAt(p.v.R, sId), chain: (await facts(p.v.R, `chain/tx/${sId}`)).length };
        if (mode === "delivered" && (before.v !== undefined || before.chain !== 0)) process.stdout.write("  (E1: S reached the validator before the relay asked — the live sync won the race)\n");
        const tapped = await tap(p.h.run);
        const t = await rebuilt(sell, buy, [{ tx: S, vout: 0 }, { tx: fund, vout: 2 }], p.relayId);
        const got = await relayVia(p.h.R, Array.from(S.toAtomicBEEF()), t, `${buy.id("hex")}_0`, p.peerId);
        const frames = await tapped();
        const kinds = frames.map((f) => `${f.method} ${f.path.replace(`/@${B}`, "")}`);
        const submits = kinds.filter((k) => k === "POST /submit").length, swaps = kinds.filter((k) => k === "POST /amm/validator/swap").length;
        const vS = await verdictAt(p.v.R, sId);
        if (mode === "delivered") {
          check(before.v === undefined && before.chain === 0, `E1: S unknown at the validator before the swap (no topic fact, no chain/tx)`);
          const iSub = kinds.indexOf("POST /submit"), iSwap = kinds.indexOf("POST /amm/validator/swap");
          const vSwap = got.txid ? await verdictAt(p.v.R, got.txid) : undefined;
          check(got.status === 200 && got.ok === true && submits === 1 && iSub >= 0 && iSub < iSwap && frames[iSub]!.topics === tmB && vS === "admitted" && vSwap === "admitted",
            `M4 E1: the relay found the validator's overlay did not hold S, submitted it to the validator host's /submit with X-Topics tm_color_<B> over the direct connection (admitted there: ${JSON.stringify(vS ?? null)}), THEN sent the swap — accepted and admitted (${got.ok ? String(got.txid).slice(0, 8) + "…" : `${got.reason}: ${got.detail}`}; HTTP ${kinds.join(" → ")})`);
        } else if (mode === "refused") {
          check(got.status === 200 && got.ok === false && got.reason === "staged_refused" && String(got.detail).includes(sId) && swaps === 0 && submits === 1,
            `M4 E1 refused: the validator's overlay refused the staged S (a double spend there) → NO swap request sent; the taker told why (${got.reason}: ${String(got.detail).slice(0, 220)}; HTTP ${kinds.join(" → ")})`);
        } else {
          check(got.status === 200 && got.ok === true && submits === 0 && swaps === 1,
            `M4 E1 held: the validator's overlay held S already → nothing submitted, the swap sent and accepted (${got.ok ? String(got.txid).slice(0, 8) + "…" : `${got.reason}: ${got.detail}`}; HTTP ${kinds.join(" → ")})`);
        }
      } finally { await stop(p); }
    };
    await e1("delivered");
    await e1("refused");
    await e1("held");

    // ---- the same node (nothing changes there): the page submitted S to this host, whose own validator signs.
    {
      const v = await exchangeHost("e1-same", shared.toHex(), { terms: true, fx: ["pool_deploy", "swap_bsv_in"] });
      try {
        const S = await staged();
        const sub = await submitTo(v.R, S);
        const t = await rebuilt(sell, buy, [{ tx: S, vout: 0 }, { tx: fund, vout: 2 }], v.run.db.get(B)!.identity!);
        const got = await relayVia(v.R, Array.from(S.toAtomicBEEF()), t, `${buy.id("hex")}_0`, await v.run.host.router.p2p!.peerId(B));
        check(sub.status === 200 && (await verdictAt(v.R, S.id("hex"))) === "admitted" && got.ok === true,
          `same node: the staged S submitted to this host first (the page's own submission) is admitted before the swap; the tokens-in swap relayed to this node's validator accepted (${got.ok ? String(got.txid).slice(0, 8) + "…" : `${got.reason}: ${got.detail}`})`);
      } finally { await v.run.stop().catch(() => {}); if (!process.env.KEEP) rmSync(v.home, { recursive: true, force: true }); }
    }

    // ---- several instances on each node (skein next a1894c8; verify-sync-routing-2026-11-30: a node carrying two
    // instances answered every sync request 404 "name one" until sync became ordinary HTTP with X-Topics): two hosts,
    // EACH carrying tokens B and A and an enabled discovery on its one node; a transfer of B admitted on host 1 arrives
    // on host 2 by the live sync (announce → fetch), and another one admitted while host 2 is stopped arrives by the
    // reconcile after host 2's restart (the peers it remembered asked at once: locator, tail, fetch).
    {
      const h1 = await exchangeHost("multi-1", "71".repeat(32), { fx: ["pool_deploy"], multi: true });
      let h2 = await exchangeHost("multi-2", "72".repeat(32), { fx: ["pool_deploy"], multi: true });
      const homes = [h1.home, h2.home];
      let untap: (() => void) | undefined; // the restart's early tap (Node), put back in the end
      try {
        const on1 = (await h1.run.host.router.p2p!.handlesOn(B)).sort(), on2 = (await h2.run.host.router.p2p!.handlesOn(B)).sort();
        const want = [A, B, DISCOVERY].sort();
        check(JSON.stringify(on1) === JSON.stringify(want) && JSON.stringify(on2) === JSON.stringify(want),
          `several instances: each host's one node carries B, A and discovery (host 1 ${JSON.stringify(on1.map((x) => x.slice(0, 8)))}, host 2 ${JSON.stringify(on2.map((x) => x.slice(0, 8)))})`);
        const peer1 = await h1.run.host.router.p2p!.peerId(B);
        /**
         * Host 2's sync requests (P2PHost.fetch to host 1's node): method, path, X-Topics, status; read with the function
         * it returns. The go target (OX5): the binary's recording transport, every request since the process started
         * (`frames`, not cleared: a restarted binary's reconcile is recorded even when it ran before the tap's install).
         */
        const syncTap = (run: Running): () => Promise<string[]> => {
          if (GO) {
            const g = run.host.router.p2p as unknown as GoP2P;
            return async () => (await g.frames()).map((f) => f.error !== undefined ? `${f.method} ${f.path} → ${f.error}` : `${f.method} ${f.path} x-topics=${f.topics || "-"} → ${f.status}`);
          }
          const p2p = run.host.router.p2p!;
          const real = p2p.fetch.bind(p2p);
          const seen: string[] = [];
          p2p.fetch = (async (h: string, peer: string, url: string | URL, init: { method?: string; headers?: Record<string, string> } = {}) => {
            const u = new URL(String(url), "http://x");
            try {
              const r = await real(h, peer, url, init as never);
              seen.push(`${init.method ?? "GET"} ${u.pathname} x-topics=${init.headers?.["x-topics"] ?? "-"} → ${r.status}`);
              return r;
            } catch (e) { seen.push(`${init.method ?? "GET"} ${u.pathname} → ${(e as Error).message}`); throw e; }
          }) as typeof p2p.fetch;
          return async () => seen;
        };
        /**
         * The same record for a host about to START (the restart's reconcile): on the Node target the host asks its known
         * peers while it loads, inside startExchange (router.ts load → askKnownPeers), so a tap installed after
         * startExchange returns can miss every request. P2PHost.prototype.fetch (the method the sync's requests call)
         * wrapped NOW, before the host exists, keeping each call with the P2PHost that made it; read for one host's own
         * (`of(run)`), as the binary's `frames` are read from its start. `restore()` puts the method back.
         */
        const syncTapFromStart = (proto: { fetch: (...a: never[]) => Promise<{ status: number }> }) => {
          const real = proto.fetch;
          const seen: Array<{ self: unknown; line: string }> = [];
          proto.fetch = async function (this: unknown, h: string, peer: string, url: string | URL, init: { method?: string; headers?: Record<string, string> } = {}) {
            const u = new URL(String(url), "http://x");
            try {
              const r = await (real as unknown as (...a: unknown[]) => Promise<{ status: number }>).call(this, h, peer, url, init);
              seen.push({ self: this, line: `${init.method ?? "GET"} ${u.pathname} x-topics=${init.headers?.["x-topics"] ?? "-"} → ${r.status}` });
              return r;
            } catch (e) { seen.push({ self: this, line: `${init.method ?? "GET"} ${u.pathname} → ${(e as Error).message}` }); throw e; }
          } as never;
          return { of: (run: Running) => async () => seen.filter((s) => s.self === run.host.router.p2p).map((s) => s.line), restore: () => { proto.fetch = real; } };
        };
        const dial2 = async () => await h2.run.host.router.p2p!.connect(B, peer1, [`/ip4/127.0.0.1/tcp/${h1.p2pPort}/p2p/${peer1}`]).then(() => "connected", (e: Error) => e.message);
        let seen = syncTap(h2.run);
        const d = await dial2();
        // The gossip mesh between the two nodes on B's topics (the announcement's carrier).
        const meshed = await until("host 1 sees host 2 on B's topic", async () => (await h1.run.host.router.p2p!.subscribers(B, tmB)).includes(await h2.run.host.router.p2p!.peerId(B)) || (await h1.run.host.router.p2p!.subscribers(B, `${tmB}-live`)).includes(await h2.run.host.router.p2p!.peerId(B)) ? true : undefined, 30_000);
        await sleep(2_000);
        // Live: S (the taker's tokens of pool_deploy:1, moved to itself) submitted to host 1 only.
        const S = await staged();
        const sub = await submitTo(h1.R, S);
        const live = await until("S on host 2 by the live sync", async () => (await verdictAt(h2.R, S.id("hex"))) === "admitted" ? true : undefined, 60_000);
        const liveSync = (await seen()).filter((l) => l.includes("/amm/syncFrame"));
        check(d === "connected" && !!meshed && sub.status === 200 && !!live && liveSync.length > 0 && liveSync.every((l) => l.includes(`x-topics=${tmB}`) && l.endsWith("→ 200")),
          `several instances, LIVE sync: a transfer of B (${S.id("hex").slice(0, 8)}…) admitted on host 1 arrived on host 2 (admitted) — host 2's sync requests over the direct connection: ${[...new Set(liveSync)].join("; ").replaceAll(B, "<B>")}`);
        // Host 2 remembers host 1 as a peer of B's topic (its beat kept) before it stops.
        const remembered = await until("host 2 remembers host 1 on B's topic", async () => h2.run.db.topicPeers(B, tmB).some((r) => r.peer === peer1) ? true : undefined, 300_000);
        check(!!remembered, "several instances: host 2 holds host 1 as a peer of B's topic (a beat of it kept)");
        // Reconcile: host 2 stopped; host 1 admits the fixture's swap (pool_deploy:0 spent); host 2 started again.
        await h2.run.stop();
        const buyTx = ftx.get("swap_bsv_in")!;
        const sub2 = await fetch(`${h1.R}/submit`, { method: "POST", headers: { "content-type": "application/octet-stream", "x-topics": JSON.stringify([tmB]) }, body: Uint8Array.from(buyTx.toBEEF()) });
        check(sub2.status === 200 && (await verdictAt(h1.R, buyTx.id("hex"))) === "admitted", `several instances: while host 2 is stopped, host 1 admits ${buyTx.id("hex").slice(0, 8)}… (${sub2.status})`);
        const t0 = Date.now();
        // Node: host 2's requests recorded from before its restart (syncTapFromStart); the go target: the binary's from its start.
        const early = GO ? undefined : syncTapFromStart(Object.getPrototypeOf(h1.run.host.router.p2p!));
        untap = early?.restore;
        const run2 = await hosts.startExchange(sk, settings(sk, h2.env, { imagesDir }), { imagesDir });
        h2 = { ...h2, run: run2 };
        seen = early ? early.of(run2) : syncTap(run2);
        await run2.exchange.idle();
        const recon = await until("the swap on host 2 by the reconcile after its restart", async () => (await verdictAt(h2.R, buyTx.id("hex"))) === "admitted" ? true : undefined, 300_000);
        const reconSync = (await seen()).filter((l) => l.includes("/amm/syncFrame"));
        untap?.();
        untap = undefined;
        const on2b = (await run2.host.router.p2p!.handlesOn(B)).sort();
        check(!!recon && JSON.stringify(on2b) === JSON.stringify(want) && reconSync.length > 0 && reconSync.every((l) => l.includes(`x-topics=${tmB}`) && l.endsWith("→ 200")),
          `several instances, RECONCILE after a restart: host 2 (again B, A and discovery on its node) took ${buyTx.id("hex").slice(0, 8)}… admitted on host 1 while it was stopped (${Date.now() - t0} ms; its sync requests: ${[...new Set(reconSync)].join("; ").replaceAll(B, "<B>")})`);
      } finally {
        untap?.();
        for (const x of [h2.run, h1.run]) await x.stop().catch(() => {});
        if (!process.env.KEEP) for (const hm of homes) rmSync(hm, { recursive: true, force: true });
      }
    }
  }

  // ------------------------------------------------ 0.22.0: the live failure (a mined ancestor broadcast and recorded rejected) and proof over rejection
  // Token Z's deploy dZ and its first transfer X1 are mined in ONE block: the enable feeds dZ with that block's path,
  // which covers X1 too (skein-chain 0.11.0: a saved path links every transaction it covers). Then C (spends X1:0)
  // comes with X1 RAW, no BUMP: X1 is `mined` at intake (its proof is the one the instance holds through dZ's path)
  // and is NEVER broadcast; C is admitted; nothing hangs. Then R (spends C:0) is broadcast and the network rejects it:
  // the door answers 400; R is mined; R submitted again WITH its proof → admitted (David: "Proof always overrides
  // rejected").
  {
    const { Beef } = sdk as unknown as { Beef: typeof import("@bsv/sdk").Beef };
    const dZ = deploy(0x5a, "ZZZ", 0);
    const Z = `${dZ.id("hex")}_0`;
    const zId = Buffer.from(dZ.id("hex"), "hex").reverse();
    const hold = new P2PKH().lock(holder.toPublicKey().toHash());
    const X1 = new Transaction();
    X1.addInput({ sourceTransaction: dZ, sourceOutputIndex: 0, unlockingScriptTemplate: new P2PKH().unlock(holder) });
    X1.addOutput({ lockingScript: valueScript(zId, 21_000_000, hold), satoshis: 1 });
    await X1.sign();
    // One block: [coinbase, dZ, X1] (the last leaf duplicated), every leaf in the one path.
    const hZ = headers.length + 1;
    const cbz = "7a".repeat(32);
    // Every node a leaf's walk needs, given at its own level (offset 3 the duplicate X1 written out, and the level-1
    // node over offsets 2-3): the kernel's verifier walks each level's listed nodes.
    const x1x1 = Buffer.from(sha256d(Buffer.concat([internal(X1.id("hex")), internal(X1.id("hex"))]))).reverse().toString("hex");
    const cbdz = Buffer.from(sha256d(Buffer.concat([internal(cbz), internal(dZ.id("hex"))]))).reverse().toString("hex");
    const pathZ = new MerklePath(hZ, [
      [{ offset: 0, hash: cbz }, { offset: 1, hash: dZ.id("hex"), txid: true }, { offset: 2, hash: X1.id("hex"), txid: true }, { offset: 3, hash: X1.id("hex") }],
      [{ offset: 0, hash: cbdz }, { offset: 1, hash: x1x1 }],
    ]);
    // The block's merkle root, as mineAlone computes one (internal byte order): sha256d(sha256d(cb ‖ dZ) ‖ sha256d(X1 ‖ X1)).
    const rootZ = sha256d(Buffer.concat([sha256d(Buffer.concat([internal(cbz), internal(dZ.id("hex"))])), sha256d(Buffer.concat([internal(X1.id("hex")), internal(X1.id("hex"))]))]));
    headers.push(mine(sha256d(headers.at(-1)!), rootZ, 1_790_200_000 + hZ * 600));
    dZ.merklePath = pathZ;
    pushHeader();
    await until("swap's chain at Z's block", async () => { const t = await (await r.hydrate(SWAP)).kernel.chainTip(); return t && t.height >= hZ ? t : undefined; });
    await send({ fn: "enable", args: { tokenId: Z, beef: Uint8Array.from(dZ.toAtomicBEEF()) } });
    const upZ = await until("/@Z/amm/token", async () => (await get(`/@${Z}/amm/token`)).status === 200 ? true : undefined, 60_000);
    await x.exchange.idle();
    keep(x, Z);
    check(!!upZ, "Z enabled: its deploy fed with the block's path (covering X1 too)");
    if (!upZ) process.stdout.write(`  Z: host row ${JSON.stringify(x.db.get(Z)?.status ?? null)}; swap's amm/token/Z ${(await get(`/@${SWAP}/events/amm/token/${Z}?latest=1`)).text.slice(0, 300)}\n`);
    if (upZ) {
    const tmZ = `tm_color_${Z}`;
    const C = new Transaction();
    C.addInput({ sourceTransaction: X1, sourceOutputIndex: 0, unlockingScriptTemplate: new P2PKH().unlock(holder) });
    C.addOutput({ lockingScript: valueScript(zId, 21_000_000, hold), satoshis: 1 });
    await C.sign();
    const bundle = new Beef();
    bundle.mergeTransaction(dZ);
    bundle.mergeRawTx(X1.toBinary()); // X1 RAW: no BUMP
    bundle.mergeRawTx(C.toBinary());
    const postedBefore = arcade.posts.length;
    const t0 = Date.now();
    const subC = await fetch(`${R}/submit`, { method: "POST", headers: { "content-type": "application/octet-stream", "x-topics": JSON.stringify([tmZ]) }, body: Uint8Array.from(bundle.toBinary()), signal: AbortSignal.timeout(60_000) }).catch((e: Error) => ({ status: 0, json: async () => ({ error: e.name }) }));
    const steakC = await subC.json().catch(() => ({})) as Record<string, { outputsToAdmit?: number[] }>;
    const x1Status = await getJson(`/@${Z}/events/chain/tx/${X1.id("hex")}?latest=1`) as Array<{ record?: { status?: string } }> | undefined;
    const x1Posted = arcade.posts.slice(postedBefore).some((b) => FakeArcade.txOf(b).id("hex") === X1.id("hex"));
    check(subC.status === 200 && (steakC[tmZ]?.outputsToAdmit ?? []).includes(0), `C (spending X1, sent RAW beside dZ's path) admitted through the door in ${Date.now() - t0} ms (${subC.status} ${JSON.stringify(steakC)})`);
    check(x1Status?.[0]?.record?.status === "mined" && !x1Posted, `…X1 mined at intake (${JSON.stringify(x1Status?.[0]?.record?.status)}) and never broadcast (posted: ${x1Posted})`);
    // R: admitted at intake (0.23.0, one-step: the door answers its admission at once), broadcast, then the
    // broadcaster's REJECTED reaches the instance: the chain app records it rejected and the overlay reverts it.
    const Rt = new Transaction();
    Rt.addInput({ sourceTransaction: C, sourceOutputIndex: 0, unlockingScriptTemplate: new P2PKH().unlock(holder) });
    Rt.addOutput({ lockingScript: valueScript(zId, 21_000_000, hold), satoshis: 1 });
    await Rt.sign();
    const rBeef = new Beef();
    rBeef.mergeTransaction(dZ); rBeef.mergeRawTx(X1.toBinary()); rBeef.mergeRawTx(C.toBinary()); rBeef.mergeRawTx(Rt.toBinary());
    // The broadcaster refuses it at intake (ARC 465, an invalid transaction → REJECTED, skein 0.8.0 arc.ts): R is
    // recorded rejected before any status could admit it.
    arcade.mode = "reject";
    const firstR = fetch(`${R}/submit`, { method: "POST", headers: { "content-type": "application/octet-stream", "x-topics": JSON.stringify([tmZ]) }, body: Uint8Array.from(rBeef.toBinary()), signal: AbortSignal.timeout(60_000) }).then(async (q) => ({ status: q.status, body: await q.json().catch(() => ({})) as Record<string, unknown> }), (e: Error) => ({ status: 0, body: { error: e.name } as Record<string, unknown> }));
    const r1 = await firstR;
    const rPosted = await until("R at the broadcaster", async () => arcade.posts.some((b) => FakeArcade.txOf(b).id("hex") === Rt.id("hex")) ? true : undefined, 30_000);
    arcade.mode = "ok";
    const rAdmitted = r1.status === 200 && ((r1.body[tmZ] as { outputsToAdmit?: number[] } | undefined)?.outputsToAdmit ?? []).includes(0);
    const rRejected = await until("R rejected at the chain app", async () => {
      const e = await getJson(`/@${Z}/events/chain/tx/${Rt.id("hex")}?latest=1`) as Array<{ record?: { status?: string } }> | undefined;
      return e?.[0]?.record?.status === "rejected" ? true : undefined;
    }, 30_000);
    const rVerdict = await until("R reverted by the overlay", async () => {
      const e = await getJson(`/@${Z}/events/amm/topic/tx/${Rt.id("hex")}?latest=1`) as Array<{ record?: { verdict?: string } }> | undefined;
      return e?.[0]?.record?.verdict === "reverted" ? "reverted" : undefined;
    }, 30_000);
    check(rAdmitted && rPosted === true && rRejected === true && rVerdict === "reverted", `R admitted at intake (the door answers ${r1.status} ${JSON.stringify(r1.body).slice(0, 160)}), broadcast (${rPosted === true}), the broadcaster's REJECTED recorded at the chain app (${rRejected === true}), the overlay's verdict ${JSON.stringify(rVerdict)}`);
    // R mined, and submitted again with its proof: admitted.
    const hR2 = mineAlone(Rt);
    pushHeader();
    await until("Z's chain at R's block", async () => { const t = await (await r.hydrate(Z)).kernel.chainTip(); return t && t.height >= hR2 ? t : undefined; });
    const proved = new Beef();
    proved.mergeTransaction(Rt);
    const r2 = await fetch(`${R}/submit`, { method: "POST", headers: { "content-type": "application/octet-stream", "x-topics": JSON.stringify([tmZ]) }, body: Uint8Array.from(proved.toBinary()), signal: AbortSignal.timeout(60_000) }).then(async (q) => ({ status: q.status, body: await q.json().catch(() => ({})) as Record<string, { outputsToAdmit?: number[] }> }), (e: Error) => ({ status: 0, body: { error: e.name } as never }));
    const rNow = await getJson(`/@${Z}/events/chain/tx/${Rt.id("hex")}?latest=1`) as Array<{ record?: { status?: string } }> | undefined;
    check(r2.status === 200 && (r2.body[tmZ]?.outputsToAdmit ?? []).includes(0) && rNow?.[0]?.record?.status === "mined", `R recorded rejected, then submitted with its proof: admitted (${r2.status} ${JSON.stringify(r2.body)}; chain/tx ${JSON.stringify(rNow?.[0]?.record?.status)})`);
    }
  }

  // ------------------------------------------------ disable, enable again
  await send({ fn: "disable", args: { tokenId: A } });
  const off = await until("A stopped", async () => (await get(`/@${A}/amm/token`)).status === 404 ? true : undefined);
  await x.exchange.idle();
  check(!!off && x.db.get(A)?.status === "disabled" && (await getJson(`/@${SWAP}/amm/tokens`))[0].status === "disabled", "disable: swap's row disabled; the instance stopped (404 at /@<A>)");
  check(!((await getJson("/amm/pools")) as Array<{ tokenId?: string }>).some((y) => y.tokenId === A), "…GET /amm/pools after the disable: A's pools gone");
  const again1 = await send({ fn: "enable", args: { tokenId: A } });
  const on = await until("A started", async () => (await get(`/@${A}/amm/token`)).status === 200 ? true : undefined);
  await x.exchange.idle();
  check(again1.status === 200 && !!on && x.db.get(A)?.status === "enabled", "enable again by the admin (Q3: not the host's key; no BEEF: swap's kept deploy): started, /@<A>/amm/token 200");
  check(!lines.some((l) => /created from image token/.test(l) && false) && lines.filter((l) => l.includes(`${A}: token-enabled: created from image token`)).length === 1, "…created once");

  // ------------------------------------------------ one token's terms (0.12.0): swap's event token-terms → the host's root message to A
  const termsOf = async () => (await getJson(`/@${A}/amm/terms`) as { validator?: { lpFeeBps?: number; validatorFeeBps?: number; commissionBps?: number } | null } | undefined)?.validator;
  await send({ fn: "terms", args: { tokenId: A, terms: { lpFeeBps: 40, validatorFeeBps: 6, commissionBps: 3 } } });
  const tA = await until("A's terms 40/6/3", async () => { const v = await termsOf(); return v && v.lpFeeBps === 40 && v.validatorFeeBps === 6 && v.commissionBps === 3 ? v : undefined; });
  await x.exchange.idle();
  check(!!tA && lines.some((l) => l.includes(`${A}: terms 40/6/3 sent`)), `terms {tokenId: A, terms 40/6/3} in amm/admin: the host sent root's terms to A (/@<A>/amm/terms validator ${JSON.stringify(tA)})`);
  await send({ fn: "terms", args: { tokenId: A, terms: null } });
  const mo = await until("A market only", async () => (await termsOf()) === null ? true : undefined);
  await x.exchange.idle();
  check(!!mo && lines.some((l) => l.includes(`${A}: terms null (market only) sent`)), "terms {tokenId: A, terms: null}: A market only (/@<A>/amm/terms validator null)");
  const nT = lines.filter((l) => /: terms .* sent/.test(l)).length;
  await send({ fn: "terms", args: { tokenId: `${"cd".repeat(32)}_0`, terms: null } });
  await new Promise((res) => setTimeout(res, 1500));
  await x.exchange.idle();
  check(lines.filter((l) => /: terms .* sent/.test(l)).length === nT && (await termsOf()) === null, "terms for a token not on the list: refused by swap, no event, nothing sent");
  await send({ fn: "terms", args: { tokenId: A, terms: { lpFeeBps: 30, validatorFeeBps: 5, commissionBps: 25 } } });
  check(!!(await until("A's terms back to the defaults", async () => (await termsOf())?.commissionBps === 25 ? true : undefined)), "terms back to 30/5/25 for the rest of the run");

  // ------------------------------------------------ the paid enable (0.15.3): a BEEF submission — one BEEF with the deploy and the payment
  const dP = deploy(0x50, "PPP", 3);
  const P = `${dP.id("hex")}_0`;
  const dQ = deploy(0x51, "QQQ", 0);
  const Q = `${dQ.id("hex")}_0`;
  const payer = sk.hostenv.parseKey("5a".repeat(32), "payer");
  const PAYER = payer.toPublicKey().toString();
  // The payer's coins: one mined funding transaction (a coin per payment), so every payment's ancestry is proven.
  const payHold = new esm.P2PKH().lock(payer.toPublicKey().toHash());
  const PF = new esm.Transaction();
  PF.addInput({ sourceTXID: "f5".repeat(32), sourceOutputIndex: 0, unlockingScript: esm.UnlockingScript.fromHex("51"), sequence: 0xffffffff });
  for (let i = 0; i < 6; i++) PF.addOutput({ lockingScript: payHold, satoshis: 50_000 });
  const hP = mineAlone(dP);
  pushHeader();
  const hQ = mineAlone(dQ);
  pushHeader();
  const hPF = mineAlone(PF as never, esm.MerklePath);
  pushHeader();
  check(!!(await until("swap's chain at the payer's funding", async () => { const t = await (await r.hydrate(SWAP)).kernel.chainTip(); return t && t.height >= hPF ? t : undefined; })), `P's deploy mined at ${hP}, Q's at ${hQ}, the payer's funding at ${hPF}`);
  /** A payment of `sats` from funding coin `k`: to the exchange's BRC-29 key for a fresh derivation (or `to`, a wrong key). */
  const payment = (k: number, sats: number, to?: InstanceType<typeof esm.P2PKH>) => {
    const prefix = esm.Utils.toBase64([k, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]), suffix = esm.Utils.toBase64([k, 99, 98, 97, 96, 95, 94, 93, 92, 91, 90, 89]);
    const payee = new esm.KeyDeriver(payer as never).derivePublicKey([2, "3241645161d8"], `${prefix} ${suffix}`, swapId, false);
    const tx = new esm.Transaction();
    tx.addInput({ sourceTransaction: PF, sourceOutputIndex: k, unlockingScriptTemplate: new esm.P2PKH().unlock(payer as never) });
    tx.addOutput({ lockingScript: to ? to as never : new esm.P2PKH().lock(payee.toHash()), satoshis: sats });
    tx.addOutput({ lockingScript: payHold, satoshis: 50_000 - sats });
    return { tx, prefix, suffix };
  };
  const signed = async (p: ReturnType<typeof payment>) => { await p.tx.sign(); return p; };
  /** ONE BEEF: the deploy's and the payment's, each with its ancestry. */
  const bundle = (d: InstanceType<typeof Transaction>, p?: { tx: InstanceType<typeof esm.Transaction> }) => {
    const b = new esm.Beef();
    b.mergeBeef(Array.from(d.toBEEF()));
    if (p) b.mergeTransaction(p.tx);
    return Uint8Array.from(b.toBinary());
  };
  const enableUrl = (id: string, p?: { tx: InstanceType<typeof esm.Transaction>; prefix: string; suffix: string }) =>
    `${R}/amm/enable?tokenId=${encodeURIComponent(id)}${p ? `&paymentTxid=${p.tx.id("hex")}&paymentVout=0&derivationPrefix=${encodeURIComponent(p.prefix)}&derivationSuffix=${encodeURIComponent(p.suffix)}` : ""}`;
  // A stock client (signed, BRC-104) that hands a 402 back instead of paying it: this route takes the payment in its BEEF.
  const af = new esm.AuthFetch(keyWallet(payer) as never);
  (af as unknown as { handlePaymentAndRetry: (u: string, c: unknown, res: Response) => Promise<Response> }).handlePaymentAndRetry = async (_u, _c, res) => res;
  const post = async (url: string, body: Uint8Array) => { const res = await af.fetch(url, { method: "POST", headers: { "content-type": "application/octet-stream" }, body }); return { status: res.status, body: await res.json().catch(() => ({})) as Record<string, unknown> }; };
  const enableRow = async () => (await (await r.hydrate(SWAP)).kernel.routes()).rows.find((x) => (x as { path?: string }).path === "/amm/enable") as Record<string, unknown> | undefined;
  {
    const row = await enableRow();
    const cs = (row?.checks as string[] | undefined)?.join(",");
    check(cs === "chain.beef,amm.config.enableCheck" && row?.role === "user" && row?.price === undefined, `swap's row POST /amm/enable: role ${String(row?.role)}, checks ${cs}, no price on the row`);
  }
  const good = await signed(payment(2, 2000));
  const off0 = await post(enableUrl(P, good), bundle(dP, good));
  check(off0.status === 403 && off0.body.code === "ERR_PAID_ENABLE_OFF", `no price: 403 ${String(off0.body.code)}`);
  await send({ fn: "price", args: { sats: 2000 } });
  const priced = await until("/amm/defaults enablePriceSats 2000", async () => (await getJson(`/@${SWAP}/amm/defaults`) as { enablePriceSats?: number })?.enablePriceSats === 2000 ? true : undefined);
  check(!!priced && (await enableRow())?.price === undefined, "the admin's price {sats: 2000}: /amm/defaults enablePriceSats 2000 (the swap app's record; the route row unpriced)");
  const noPay = await post(enableUrl(P), bundle(dP));
  // skein next: a check refuses {status, code, reason} (rendered {status: "error", code, description}); the price is named in it.
  check(noPay.status === 402 && noPay.body.code === "ERR_PAYMENT_REQUIRED" && /satoshisRequired 2000/.test(String(noPay.body.description)), `no payment named: 402 ${String(noPay.body.code)} (${String(noPay.body.description)})`);
  const badDeploy = await post(enableUrl(`${"ab".repeat(32)}_0`, good), bundle(dP, good));
  check(badDeploy.status === 400 && badDeploy.body.code === "ERR_BAD_DEPLOY", `the BEEF holds no deploy of the named token: 400 ${String(badDeploy.body.code)}`);
  const small = await signed(payment(0, 1999));
  const tooSmall = await post(enableUrl(P, small), bundle(dP, small));
  check(tooSmall.status === 402 && tooSmall.body.code === "ERR_PAYMENT_TOO_SMALL" && /satoshisRequired 2000/.test(String(tooSmall.body.description)), `a payment under the price: 402 ${String(tooSmall.body.code)} (${String(tooSmall.body.description)})`);
  const wrong = await signed(payment(1, 2000, new esm.P2PKH().lock(esm.PrivateKey.fromRandom().toPublicKey().toHash()) as never));
  const wrongKey = await post(enableUrl(P, wrong), bundle(dP, wrong));
  check(wrongKey.status === 400 && wrongKey.body.code === "ERR_INVALID_PAYMENT" && !(await getJson(`/@${SWAP}/amm/tokens`) as Array<{ tokenId: string }>).some((t) => t.tokenId === P), `a payment to another key: 400 ${String(wrongKey.body.code)}, nothing enabled`);
  // A good bundle: enabled; the payment into the chain app (which sends it on) and filed with the wallet app (0.21.0).
  const t2 = Date.now();
  const ok = await post(enableUrl(P, good), bundle(dP, good));
  const res = ok.body.result as Record<string, unknown> | undefined;
  check(ok.status === 200 && res?.tokenId === P && res.status === "enabled" && res.paidBy === PAYER && res.paymentTxid === good.tx.id("hex") && res.satoshisPaid === 2000 && !("deploy" in res), `a good bundle: 200, P enabled, the row keeps the payment (${JSON.stringify(res)?.slice(0, 220)})`);
  const upP = await until("/@P/amm/token", async () => { const t = await get(`/@${P}/amm/token`); return t.status === 200 ? t : undefined; }, 60_000);
  await x.exchange.idle();
  keep(x, P);
  check(!!upP && (await rootOf(x, P)).join() === SHARED, `the host reacted to token-enabled: P's instance up, owned by the host's key (${Date.now() - t2} ms)`);
  const kP = (await r.hydrate(P)).kernel;
  const termsP = await until("P's amm/terms", async () => { const c = await kP.call("head", "amm/terms"); return c ? await kP.store.get(c as never) as Record<string, unknown> : undefined; });
  check(!!termsP && termsP.commissionBps === 25 && termsP.minLegSats === 1000, `…with the default terms (amm/terms ${JSON.stringify(termsP)})`);
  const listedP = (await getJson(`/@${SWAP}/amm/tokens`) as Array<Record<string, unknown>>).find((t) => t.tokenId === P);
  check(listedP?.status === "enabled" && listedP.paidBy === PAYER && listedP.satoshisPaid === 2000, "/amm/tokens: P enabled, paidBy and satoshisPaid on its row");
  check(await until("the payment at Arcade", () => arcade.txs.has(good.tx.id("hex")) ? true : undefined, 30_000) === true, "…the swap app ingested it at the chain app, which sent it on (Arcade has it)");
  // 0.21.0: filed with the WALLET APP in the basket bsv, the payer's BRC-29 derivation (the open reads).
  const outsBsv = await getJson(`/@${SWAP}/wallet/outputs?basket=bsv`) as { outputs?: Array<Record<string, unknown>> } | undefined;
  const filedPay = outsBsv?.outputs?.find((o) => o.outpoint === `${good.tx.id("hex")}.0`);
  const balBsv = await getJson(`/@${SWAP}/wallet/balance?basket=bsv`) as { satoshis?: number } | undefined;
  check(!!filedPay && balBsv?.satoshis === 2000, `…filed in swap's wallet app, basket bsv: ${JSON.stringify(filedPay)?.slice(0, 200)}; balance ${JSON.stringify(balBsv)}`);
  const replay = await post(enableUrl(Q, good), bundle(dQ, good));
  check(replay.status === 409 && replay.body.code === "ERR_PAYMENT_REPLAYED", `the same payment for another token (Q): 409 ${String(replay.body.code)}`);
  const again2 = await signed(payment(3, 2000));
  const twice = await post(enableUrl(P, again2), bundle(dP, again2));
  check(twice.status === 409 && twice.body.code === "ERR_TOKEN_ENABLED", `a second request for P: 409 ${String(twice.body.code)}`);
  // 0.15.4: a bundle whose entries are NOT parents first (the payment, then the deploy, then the payment's funding):
  // the door takes it; the wallet's internalize gets the payment's own BEEF, cut and written parents first.
  const dR = deploy(0x52, "RRR", 1);
  const R2 = `${dR.id("hex")}_0`;
  const hR = mineAlone(dR);
  pushHeader();
  await until("swap's chain at R's deploy", async () => { const t = await (await r.hydrate(SWAP)).kernel.chainTip(); return t && t.height >= hR ? t : undefined; });
  const odd = await signed(payment(5, 2000));
  const ob = new esm.Beef();
  ob.mergeBeef(Array.from(dR.toBEEF()));
  ob.mergeTransaction(odd.tx);
  const oddById = new Map(ob.txs.map((t) => [t.txid, t]));
  ob.txs.splice(0, ob.txs.length, oddById.get(odd.tx.id("hex"))!, oddById.get(dR.id("hex"))!, oddById.get(PF.id("hex"))!);
  const ow = new esm.Utils.Writer();
  ob.toWriter(ow as never);
  const oddBytes = Uint8Array.from(ow.toArray());
  const parsedOdd = esm.Beef.fromBinary(Array.from(oddBytes));
  check(parsedOdd.txs.map((t) => t.txid).join() === [odd.tx.id("hex"), dR.id("hex"), PF.id("hex")].join(), "a bundle written NOT parents first: the payment, the deploy, then the payment's funding");
  const okOdd = await post(enableUrl(R2, odd), oddBytes);
  check(okOdd.status === 200 && (okOdd.body.result as { tokenId?: string } | undefined)?.tokenId === R2, `…enabled (${okOdd.status} ${JSON.stringify(okOdd.body).slice(0, 120)})`);
  const sentOdd = await until("the odd bundle's payment at Arcade", () => arcade.txs.has(odd.tx.id("hex")) ? true : undefined, 30_000);
  check(sentOdd === true && !lines.some((l) => /wallet step 1 → errored · wallet: NotParentsFirst/.test(l)), "…the wallet took the payment's own BEEF, parents first (no NotParentsFirst; Arcade has it, through the chain app)");
  await until("R up", async () => (await get(`/@${R2}/amm/token`)).status === 200 ? true : undefined, 60_000);
  await x.exchange.idle();
  keep(x, R2);
  // Disabled by the admin: the paid route refuses it (only the admin enables it again).
  await send({ fn: "disable", args: { tokenId: P } });
  await until("P stopped", async () => (await get(`/@${P}/amm/token`)).status === 404 ? true : undefined);
  await x.exchange.idle();
  const late = await signed(payment(4, 2000));
  const dis = await post(enableUrl(P, late), bundle(dP, late));
  check(dis.status === 409 && dis.body.code === "ERR_TOKEN_DISABLED", `P disabled by the admin, then a paid enable: 409 ${String(dis.body.code)}`);

  // ------------------------------------------------ discovery on / off
  await send({ fn: "discovery", args: { on: true } });
  const dOn = await until("discovery started", async () => (await get(`/@${DISCOVERY}/1color/listTopicManagers`)).status === 200 ? true : undefined);
  await x.exchange.idle();
  const dtm = await getJson(`/@${DISCOVERY}/1color/listTopicManagers`), dls = await getJson(`/@${DISCOVERY}/1color/listLookupServiceProviders`);
  check(!!dOn && "tm_color" in (dtm ?? {}) && "ls_color" in (dls ?? {}), `discovery {on:true}: started, serves ${Object.keys(dtm ?? {}).join(", ")} · ${Object.keys(dls ?? {}).join(", ")}`);
  // 0.21.0: the door holds a submission until its verdict; 60 s here so a missing verdict is a FAIL, not the end of the run.
  const sub = await fetch(`${R}/submit`, { method: "POST", headers: { "content-type": "application/octet-stream", "x-topics": JSON.stringify(["tm_color"]) }, body: Uint8Array.from(dA.toBEEF()), signal: AbortSignal.timeout(60_000) }).catch((e: Error) => ({ status: 0, text: async () => `no answer in 60 s (${e.name})` }));
  check(sub.status === 200, `bare-host POST /submit X-Topics tm_color: routed to discovery (${sub.status} ${(await sub.text()).slice(0, 120)})`);
  if (sub.status !== 200) {
    // What discovery's facts say of the deploy (the verdict the door waits on; the chain's status).
    const tx = dA.id("hex");
    for (const n of [`1color/topic/tx/${tx}`, `chain/tx/${tx}`, ...dA.inputs.map((i) => `chain/tx/${i.sourceTXID ?? i.sourceTransaction?.id("hex")}`)]) process.stdout.write(`  discovery ${n}: ${(await get(`/@${DISCOVERY}/events/${n}?latest=1`)).text.slice(0, 1500)}\n`);
  }
  await send({ fn: "discovery", args: { on: false } });
  const dOff = await until("discovery stopped", async () => (await get(`/@${DISCOVERY}/1color/listTopicManagers`)).status === 404 ? true : undefined);
  check(!!dOff && JSON.parse((await get(`/@${SWAP}/amm/discovery`)).text).on === false, "discovery {on:false}: stopped (404)");
  await send({ fn: "discovery", args: { on: true } });
  check(!!(await until("discovery started again", async () => (await get(`/@${DISCOVERY}/1color/listTopicManagers`)).status === 200 ? true : undefined)), "discovery {on:true} again: started");
  { const t = await get(`/@${DISCOVERY}/1color/tokens`); check(t.status === 200 && Array.isArray(JSON.parse(t.text)), `discovery: GET /@discovery/1color/tokens ${t.status} (P13)`); }
  { const rowsD = await getJson(`/@${DISCOVERY}/1color/tokens?ids=${A}`) as Array<{ amount?: number; height?: number | null }> | undefined; check(rowsD?.[0]?.amount === 21_000_000 && rowsD[0].height === hA, `discovery's A row (0.13.0, D5): amount ${rowsD?.[0]?.amount}, height ${rowsD?.[0]?.height} (A's deploy mined at ${hA})`); }
  // 0.15.1 (skein-1color 0.16.0): the list's search (q: symbol or token id STARTS WITH) and cursor (after=<tokenId>).
  {
    const subP = await fetch(`${R}/submit`, { method: "POST", headers: { "content-type": "application/octet-stream", "x-topics": JSON.stringify(["tm_color"]) }, body: Uint8Array.from(dP.toBEEF()), signal: AbortSignal.timeout(60_000) }).catch(() => ({ status: 0 }));
    check(subP.status === 200, `P's deploy submitted to tm_color (${subP.status})`);
    type Row = { tokenId: string; sym: string };
    const full = await until("discovery lists A and P", async () => { const l = await getJson(`/@${DISCOVERY}/1color/tokens`) as Row[] | undefined; return l && l.length >= 2 && l.some((r) => r.tokenId === P) ? l : undefined; }) ?? [];
    const ids = (l: Row[] | undefined) => (l ?? []).map((r) => r.tokenId).join(",");
    const want = (q: string) => full.filter((r) => r.sym.toLowerCase().startsWith(q.toLowerCase()) || r.tokenId.startsWith(q)).map((r) => r.tokenId).join(",");
    for (const q of ["aA", "AAA", "ppp", "p"]) {
      const got = await getJson(`/@${DISCOVERY}/1color/tokens?q=${encodeURIComponent(q)}`) as Row[] | undefined;
      check(ids(got) === want(q) && ids(got).includes(/^a/i.test(q) ? A : P), `discovery ?q=${q} (by symbol prefix): ${ids(got).split(",").map((t) => t.slice(0, 8)).join(" ")}`);
    }
    const byId = await getJson(`/@${DISCOVERY}/1color/tokens?q=${A.slice(0, 7)}`) as Row[] | undefined;
    check(ids(byId) === want(A.slice(0, 7)) && ids(byId).includes(A), `discovery ?q=${A.slice(0, 7)} (by token id prefix): ${ids(byId).split(",").map((t) => t.slice(0, 8)).join(" ")}`);
    const p1 = await getJson(`/@${DISCOVERY}/1color/tokens?limit=1`) as Row[] | undefined;
    const p2 = await getJson(`/@${DISCOVERY}/1color/tokens?limit=1&after=${p1?.[0]?.tokenId}`) as Row[] | undefined;
    const pEnd = await getJson(`/@${DISCOVERY}/1color/tokens?after=${full.at(-1)?.tokenId}`) as Row[] | undefined;
    check(ids(p1) === full[0]?.tokenId && ids(p2) === full[1]?.tokenId && pEnd?.length === 0, `discovery paging with after: ${ids(p1).slice(0, 8)} → ${ids(p2).slice(0, 8)} → [] (the list ${ids(full).split(",").map((t) => t.slice(0, 8)).join(" ")})`);
    const qa = await getJson(`/@${DISCOVERY}/1color/tokens?q=aaa&after=${full[0]?.tokenId}`) as Row[] | undefined;
    check(ids(qa) === full.slice(1).filter((r) => want("aaa").split(",").includes(r.tokenId)).map((r) => r.tokenId).join(","), `discovery ?q=aaa&after=<first>: ${ids(qa) || "[]"}`);
    const unknown = await get(`/@${DISCOVERY}/1color/tokens?after=${"ee".repeat(32)}_0`);
    const withSkip = await get(`/@${DISCOVERY}/1color/tokens?after=${A}&skip=1`);
    check(unknown.status === 400 && withSkip.status === 400, `discovery: an unknown after ${unknown.status}, after beside skip ${withSkip.status}`);
  }
  await x.exchange.idle();

  // ------------------------------------------------ restart: reconcile
  const rows0 = x.db.list().map((r) => `${r.handle}:${r.status}`).sort().join(" ");
  const created0 = lines.filter((l) => /created \S+ .* from the/.test(l)).length;
  await x.stop();
  x = undefined;
  if (ROCKS) await sleep(1500);
  x = await hosts.startExchange(sk, settings(sk, env, { imagesDir }), { imagesDir });
  await x.exchange.idle();
  const rows1 = x.db.list().map((r) => `${r.handle}:${r.status}`).sort().join(" ");
  const created1 = lines.filter((l) => /created \S+ .* from the/.test(l)).length;
  check(rows0 === rows1 && created0 === created1, `restart: reconcile created nothing; the table as swap says (${rows1})`);
  check((await get(`/@${A}/amm/token`)).status === 200 && (await get(`/@${DISCOVERY}/1color/listTopicManagers`)).status === 200, "restart: A and discovery serve");
  // swap says A disabled → the restart stops it (the host table follows swap, not its own last state).
  await send({ fn: "disable", args: { tokenId: A } });
  await until("A stopped", async () => (await get(`/@${A}/amm/token`)).status === 404 ? true : undefined);
  await x.exchange.idle();
  if (GO) {
    // The go target: host.db is the binary's; written here between its stop and its restart.
    await x.stop();
    x = undefined;
    const w = new sk.instances.HostDb(join(home, "host.db"));
    try { w.setStatus(A, "enabled"); } finally { w.close(); }
  } else {
  x.db.setStatus(A, "enabled"); // the host's table out of step with swap (as after a crash between the fact and the reaction)
  await x.stop();
  x = undefined;
  }
  if (ROCKS) await sleep(1500);
  x = await hosts.startExchange(sk, settings(sk, env, { imagesDir }), { imagesDir });
  await x.exchange.idle();
  check(x.db.get(A)?.status === "disabled", `restart with the host's table out of step (A enabled there, disabled on swap): reconciled to swap — A ${x.db.get(A)?.status}`);

  // ------------------------------------------------ swap's pages follow the package (an upgrade)
  const pkgDir = join(mkdtempSync(join(tmpdir(), "ox-accept-app-")), "swap");
  cpSync(SWAP_APP_DIR, pkgDir, { recursive: true });
  const bumped = `${swapAppVersion()}-accept`;
  const mf = JSON.parse(readFileSync(join(pkgDir, "etc/app.json"), "utf8")) as { version: string };
  mf.version = bumped;
  writeFileSync(join(pkgDir, "etc/app.json"), `${JSON.stringify(mf, null, 2)}\n`);
  writeFileSync(join(pkgDir, "www/accept.txt"), "the bumped package\n");
  await x.stop();
  x = undefined;
  if (ROCKS) await sleep(1500);
  x = await hosts.startExchange(sk, settings(sk, env, { imagesDir }), { swapAppDir: pkgDir, imagesDir });
  await x.exchange.idle();
  const ver = async () => { const l = await x!.host.router.hydrate(SWAP); const c = await l.kernel.call("head", "amm/app"); return c ? (await l.kernel.store.get(c as never) as { version?: string }).version : undefined; };
  check(lines.some((l) => l.includes(`swap: pages updated to ${bumped} (from ${swapAppVersion()}`)) && await ver() === bumped, `restart with a packaged swap app ${bumped}: installed into swap as root (amm/app ${await ver()})`);
  check((await get("/accept.txt")).text === "the bumped package\n", "…its pages served (GET /accept.txt at the bare host)");
  {
    const o = await get("/api/openapi.json");
    const doc = o.status === 200 ? JSON.parse(o.text) as { openapi?: string; paths?: Record<string, unknown> } : undefined;
    const page = await get("/api/");
    check(doc?.openapi === "3.1.0" && !!doc.paths?.["/@{token}/amm/pools"] && page.status === 200 && page.text.includes("openapi.json"), `the API docs: GET /api/openapi.json ${o.status} (OpenAPI ${doc?.openapi}, ${Object.keys(doc?.paths ?? {}).length} paths), GET /api/ ${page.status} (P18)`);
  }
  check((await getJson(`/@${SWAP}/amm/tokens`) as Array<{ tokenId: string }>).some((t) => t.tokenId === A) && (await getJson(`/@${SWAP}/amm/admin`) as { claimant?: string }).claimant === ADMIN && (await rootOf(x, SWAP, "amm.admin")).join() === ADMIN, "…swap's state kept: A on the list, the claimant, its amm.admin grant");
  await send({ fn: "defaults", args: { market: { minCommissionBps: 3 } } });
  check(!!(await until("the admin's defaults after the upgrade", async () => (await getJson(`/@${SWAP}/amm/defaults`) as { market?: { minCommissionBps?: number } })?.market?.minCommissionBps === 3 ? true : undefined)), "…the admin's message in amm/admin runs after the upgrade (defaults market 3)");
  const n0 = lines.filter((l) => /swap: pages updated to/.test(l)).length;
  await x.stop();
  x = undefined;
  if (ROCKS) await sleep(1500);
  x = await hosts.startExchange(sk, settings(sk, env, { imagesDir }), { imagesDir });
  await x.exchange.idle();
  check(lines.filter((l) => /swap: pages updated to/.test(l)).length === n0 + 1 && await ver() === swapAppVersion(), `restart with the package's own app again: installed back (${await ver()})`);
  rmSync(dirname(pkgDir), { recursive: true, force: true });
} catch (e) {
  check(false, `threw: ${(e as Error).stack}`);
} finally {
  await x?.stop().catch(() => {});
  await arcade.close();
  for (const s of streams) s.end();
  sse.close();
  if (ROCKS) await sleep(1500);
  if (!REPLAY_DIR) process.stdout.write("  (the replays skipped: SKEIN_REPLAY_DIR names no skein checkout with the native kernel)\n");
  for (const { spec, h } of REPLAY_DIR ? stores : []) {
    const rp = spawnSync("node", ["--experimental-strip-types", "--no-warnings", join(REPLAY_DIR!, "kernel-zig/equiv/replays.ts"), spec], { encoding: "utf8", env: { ...process.env, ...(kernel ? { SKEIN_KERNEL_BIN: kernel } : {}) } });
    if (rp.status !== 0) process.stdout.write(rp.stdout.slice(-1500) + rp.stderr.slice(-1500));
    check(rp.status === 0 && /identical .*the source store reproduced exactly/.test(rp.stdout), `${h}: the store replays to itself exactly`);
  }
}
if (failures && process.env.KEEP_LOG) writeFileSync(join(tmpdir(), "ox-accept.log"), lines.join("\n"));
if (process.env.KEEP) process.stdout.write(`kept ${home}\n`); else rmSync(home, { recursive: true, force: true });
process.stdout.write(failures ? `open exchange acceptance (${BACKEND}): ${failures} FAILED\n` : `open exchange acceptance (${BACKEND}): all ok\n`);
process.exit(failures ? 1 : 0);
