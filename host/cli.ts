// `open-exchange`: the Open Exchange host (shruggr/open-exchange#1) — skein's host (`skein-host run`,
// the same settings: $SKEIN_HOME/host.env under the environment) plus the Open Exchange's wiring of
// the events its `swap` instance emits (shruggr/skein#164; exchange.ts).
//
//   open-exchange [run]                  the host: skein-host run's router, ports, libp2p node, chain feed,
//                                        Arcade, pages; swap's events wired; at start the packaged swap
//                                        app installed into swap when its version differs (the host's key
//                                        is root there), then the instances reconciled with swap's heads, then
//                                        (0.20.1) each token instance and discovery given its image's packaged
//                                        apps when their versions differ.
//                                        The first run (2026-11-02, zero config: what `setup` did) makes
//                                        what is missing first: the one key and host.env (when absent), the
//                                        host skein, `swap` from the image swap and `discovery` from the
//                                        image discovery, both owned by the host's key (the first wallet to
//                                        claim swap on Settings becomes its admin: amm.admin, not root);
//                                        discovery's topic tm_color and lookup ls_color registered by root's
//                                        requests (skein next: /1color/register, /1color/registerLookup). Everything else is a per-network default in skein's host
//                                        (the overlay's bootstrap peer, the Arcade and its token)
//
// Open Exchange runs ONE key (skein#160, SKEIN_KEY_FILE): it owns every instance it makes, swap too (0.5.0;
// David: "The host is the host … The user can issue commands that the host trusts"). Its images are
// this repository's image/ (SKEIN_IMAGES_DIR is set to it).
import { randomBytes } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { Exchange, DISCOVERY, DISCOVERY_TOPICS, SWAP } from "./exchange.ts";
import { Relay } from "./relay.ts";
import { Pools } from "./pools.ts";
import { Analytics, ANALYTICS_FILE } from "./analytics.ts";
import { IMAGES_DIR, load, skein, skeinVersion, type Router, type Skein, type StampMod } from "./skein.ts";

type Vars = Record<string, string | undefined>;
export interface Env { vars: Vars; out(l: string): void; err(l: string): void }

const USAGE = `usage:
  open-exchange [run]                   the host (skein-host run's) with swap's events wired; reconciled with swap at start.
                                        The first run makes what is missing first: the key and host.env, the host skein,
                                        swap and discovery (both owned by the host's key; the first wallet to claim swap
                                        on Settings becomes its admin), discovery's tm_color / ls_color registered
settings: $SKEIN_HOME/host.env (every SKEIN_* line; the environment wins), as skein-host's. Nothing needs setting`;

/**
 * The settings, host.env under the environment, with this repository's images. `o.imagesDir` (tests only; skein next,
 * plan-ox-port Q2: a test writes its own images folder naming the apps' folders) replaces the package's images.
 */
export function settings(sk: Skein, given: Env, o: { imagesDir?: string } = {}): Env {
  const vars = sk.hostenv.withHostEnv(given.vars);
  const images = o.imagesDir ?? IMAGES_DIR;
  if (vars.SKEIN_IMAGES_DIR && vars.SKEIN_IMAGES_DIR !== images) given.out(`open-exchange: SKEIN_IMAGES_DIR ${vars.SKEIN_IMAGES_DIR} → ${images} (Open Exchange's images are its own)`);
  vars.SKEIN_IMAGES_DIR = images;
  return { ...given, vars };
}

/** The host's key: one-key mode only (its identity owns every instance; its wallet signs root's requests). */
function hostKey(sk: Skein, vars: Vars) {
  if (!sk.signer.oneKeySetting(vars)) throw new Error("Open Exchange runs one key: set SKEIN_KEY_FILE in host.env (the first run writes it into a new host.env)");
  const signer = sk.signer.signerOf(vars, sk.hostenv.homeOf(vars));
  return { identity: signer.identity(""), wallet: signer.wallet("") };
}

export async function main(argv: string[], given: Env): Promise<number> {
  const [cmd = "run", ...rest] = argv;
  if (cmd === "help" || cmd === "-h" || cmd === "--help") { given.out(USAGE); return 0; }
  if (cmd === "setup") { given.err("open-exchange setup: gone since 0.6.0 — `open-exchange` (run) does it on its first run"); return 2; }
  if (cmd !== "run") { given.err(USAGE); return 2; }
  const sk = await load();
  return await run(sk, given, rest);
}

// ---------------------------------------------------------------- run

export interface Running { host: Awaited<ReturnType<Skein["cli"]["runHost"]>>; exchange: Exchange; pools: Pools; relay: Relay; db: InstanceType<Skein["instances"]["HostDb"]>; stop(): Promise<void> }

/**
 * The host (skein-host run's runHost: the same router options from the same settings) with swap's
 * events wired to the reactions, and the instances reconciled with swap's heads (not awaited here:
 * `exchange.idle()`). `router` options beyond the settings and `swapAppDir`: tests'.
 */
export async function startExchange(sk: Skein, env: Env, o: { router?: Record<string, unknown>; swapAppDir?: string; imagesDir?: string } = {}): Promise<Running> {
  const home = sk.hostenv.homeOf(env.vars);
  const key = hostKey(sk, env.vars);
  mkdirSync(home, { recursive: true });
  const db = new sk.instances.HostDb(join(home, "host.db"));
  // 2026-11-12: the host's analytics store, its own file beside host.db (host/analytics.ts).
  const analytics = new Analytics(join(home, ANALYTICS_FILE));
  let ex: Exchange | undefined;
  // 0.11.0: the pool reads (pools.ts) — GET /amm/pools and /@<tokenId>/amm/pools, the host's (skein's appRead);
  // 0.13.0: GET /amm/stats and /amm/positions too; 0.14.0: /amm/spends, the market candles and the pool event
  // feeds; 0.21.0: the trades, candles, /pools/at, /pools/history and positions too, all from the host's folds of the
  // token instances' `amm/hop` events (no `appEvent`: the host follows the event indexes it needs).
  let pools: Pools | undefined;
  // 0.17.0 (skein-amm 0.44.0): POST /@<tokenId>/amm/swap, the swap relay (relay.ts), the request's close its only timer.
  // skein 0.3.2: the hook is offered EVERY method, and `req.signal` fires when the client closes before the answer.
  // The reads below are GETs only: a POST to one of their routes is forwarded to the instance as before.
  let relay: Relay | undefined;
  // skein next (plan-ox-port D.4): no host door for POST /submit — the host routes a bare /submit by X-Topics to the
  // instance, whose image's root row `/submit` (chain.beef + the overlay's admits) answers STEAK at its door.
  const appRead = async (h: string, route: string, url: URL, req: Parameters<Pools["appRead"]>[3]) =>
    (await relay?.route(h, route, req, req.signal)) ??
    (req.method !== "GET" ? undefined : await pools?.appRead(h, route, url, req));
  const host = await sk.cli.runHost(db, env, { router: { ...o.router, appRead } });
  const log = (l: string) => env.out(`[open-exchange] ${l}`);
  pools = new Pools(host.router, log, sk.cid.decode, analytics);
  relay = new Relay({ router: host.router, sk, log });
  const pl = pools;
  ex = new Exchange({ sk, router: host.router, hostKey: key.identity, hostWallet: key.wallet, log, ...(o.swapAppDir ? { swapAppDir: o.swapAppDir } : {}), ...(o.imagesDir ? { imagesDir: o.imagesDir } : {}) });
  // 0.21.0: swap's facts followed from its event index from now (amm/token/…, amm/token-terms/…, amm/discovery,
  // amm/claim); what came before, the reconcile reads from swap's heads. The token instances' folds replayed.
  let unwatch: (() => void) | undefined;
  try { unwatch = await ex.watch(); } catch (e) { env.err(`open-exchange: swap's events NOT followed: ${(e as Error).message}`); }
  env.out(`open-exchange: swap's events wired (amm/token, amm/token-terms, amm/discovery, amm/claim) · skein ${skeinVersion()} · images ${IMAGES_DIR} · the host's key ${key.identity.slice(0, 8)}…`);
  void pools.follow();
  void ex.updateSwap();
  void ex.reconcile();
  // 0.20.1: the token instances' and discovery's packaged apps in place (0.21.0: no reindex).
  void ex.updateInstances();
  const exchange = ex;
  return { host, exchange, pools: pl, relay: relay!, db, stop: async () => { unwatch?.(); await exchange.idle(); pl.stop(); await host.stop(); analytics.close(); db.close(); } };
}

async function run(sk: Skein, given: Env, rest: string[]): Promise<number> {
  if (rest.length) { given.err(USAGE); return 2; }
  let first: FirstRun;
  try { first = await firstRun(sk, given); } catch (e) { given.err(`open-exchange: ${(e as Error).message}`); return 1; }
  if (first.failed) return 1;
  const env = settings(sk, given);
  let x: Running;
  try { x = await startExchange(sk, env); } catch (e) { env.err(`open-exchange: ${(e as Error).message}`); return 2; }
  if (first.made.length) {
    const port = x.host.messagebox;
    env.out(`open-exchange: ready — open ${port !== undefined ? `http://127.0.0.1:${port}/` : "this host's router (it did not listen: see above)"}, connect your wallet (Yours), and claim this exchange on Settings`);
  }
  let stopping = false;
  const stop = async (sig: string) => {
    if (stopping) return;
    stopping = true;
    env.out(`${sig}: stopping`);
    await x.stop();
    process.exit(0);
  };
  process.on("SIGINT", () => void stop("SIGINT"));
  process.on("SIGTERM", () => void stop("SIGTERM"));
  return 0;
}

// ---------------------------------------------------------------- the first run (what `setup` did until 0.6.0)

/**
 * The exchange's network for now (skein#156: its headers come from that network's Teranode mesh and data hub):
 * written into a new host.env unless SKEIN_NETWORK is in the environment at the first run. Mainnet has no
 * hosted exchange and no overlay bootstrap peer yet, so a new install is a testnet one (David to review: drop
 * it, and let skein's default network stand, once mainnet has them).
 */
export const NETWORK = "test";

/**
 * The host.env a new Open Exchange starts from (when there is none): one key, the host's one SQLite
 * database (every instance a set of it, run by the wasm kernel skein's host loads: the settled split),
 * swap at the root, and the network. Nothing else: the overlay's bootstrap peer, the Arcade and its token
 * are the network's defaults in skein's host (0.2.5; the token is made on the first run and appended here);
 * the host follows the network's Teranode mesh and syncs the chain from its data hub (skein#156).
 */
function defaultHostEnv(home: string, network: string): string {
  return [
    "# Open Exchange host settings, made on the first run. Every SKEIN_* line; the environment wins.",
    `SKEIN_KEY_FILE=${join(home, "key")}`,
    `SKEIN_STORE_SQLITE=${join(home, "store.sqlite")}`,
    `SKEIN_ROOT_INSTANCE=${SWAP}`,
    "# Testnet until mainnet has a hosted exchange to bootstrap from.",
    `SKEIN_NETWORK=${network}`,
    "",
  ].join("\n");
}

export interface FirstRun { made: string[]; failed?: boolean }

/** discovery's register rows (skein-1color next: role root, body dag-cbor {topic, program} / {service, program, topics?}). */
export const DISCOVERY_REGISTER = "/1color/register";
export const DISCOVERY_REGISTER_LOOKUP = "/1color/registerLookup";

/**
 * What a new home lacks, made before the host serves (the first run; a no-op where everything exists):
 * host.env and the one key when absent (never overwritten), then — only when swap or discovery is
 * missing — a short host of its own (the headers tracker off: it only makes instances, as `setup` did) that makes
 * them, owned by the host's key, registers discovery's names by root's requests, and stops. Its log is kept to a few lines; errors are said.
 */
export async function firstRun(sk: Skein, given: Env, o: { imagesDir?: string } = {}): Promise<FirstRun> {
  const home = sk.hostenv.homeOf(given.vars);
  const made: string[] = [];
  mkdirSync(home, { recursive: true });
  const envFile = join(home, sk.hostenv.HOST_ENV);
  if (!existsSync(envFile)) {
    const network = given.vars.SKEIN_NETWORK || NETWORK;
    writeFileSync(envFile, defaultHostEnv(home, network), { mode: 0o600 });
    made.push(`settings ${envFile} (network ${network})`);
  }
  const env = settings(sk, { ...given, out: () => {} }, o);
  const keyFile = env.vars.SKEIN_KEY_FILE;
  if (keyFile && !existsSync(keyFile)) {
    writeFileSync(keyFile, `${randomBytes(32).toString("hex")}\n`, { mode: 0o600 });
    chmodSync(keyFile, 0o600);
    made.push(`the host's key ${keyFile} (mode 0600)`);
  }
  const key = hostKey(sk, env.vars);
  const say = (l: string) => given.out(`open-exchange: ${l}`);
  {
    const db = new sk.instances.HostDb(join(home, "host.db"));
    const missing = !db.get(SWAP) || !db.get(DISCOVERY);
    db.close();
    if (!missing) {
      for (const m of made) say(`made ${m}`);
      return { made };
    }
  }
  say(`first run in ${home}: making the exchange (the host's key ${key.identity})`);
  for (const m of made) say(`made ${m}`);
  if (existsSync(join(home, sk.control.CONTROL_SOCKET))) {
    const alive = await sk.control.controlRequest(join(home, sk.control.CONTROL_SOCKET), { op: "ping" } as never, 5000).then((a) => a !== undefined, () => false);
    if (alive) { given.err("open-exchange: a host is running in this SKEIN_HOME (its control socket answers): stop it first"); return { made, failed: true }; }
  }
  const db = new sk.instances.HostDb(join(home, "host.db"));
  // The headers tracker stays off here: this host only makes instances; the run after it syncs the chain (and fills theirs).
  // Its own log is not shown (the run that follows prints the host's); its errors are.
  const quiet: Env = { ...env, out: (l) => { if (/Arcade callback token made/.test(l)) given.out(l); }, err: given.err };
  const host = await sk.cli.runHost(db, { ...quiet, vars: { ...env.vars, SKEIN_TERANODE: "off" } });
  const r = host.router;
  const ex = new Exchange({ sk, router: r, hostKey: key.identity, hostWallet: key.wallet, log: () => {} });
  try {
    // swap: the Settings and Swap pages, the admin's decisions (image swap), born owned by the host's key (0.5.0):
    // the host can always update its pages; the first wallet to claim it (the app's row /amm/claim) is granted amm.admin.
    if (!db.get(SWAP)) {
      await r.createInstance(SWAP, key.identity, { image: "swap", owned: true });
      made.push(`${SWAP} (the pages; owned by the host's key, unclaimed)`);
      // Born owned, swap boots and steps at once: let it settle before discovery's genesis is written
      // (the host's one SQLite database: a kernel worker opening it beside a large write can find it locked).
      await r.settled();
      await (await r.hydrate(SWAP)).kernel.idle().catch(() => {});
    }
    // discovery: the 1Color discovery topic (image discovery), born owned, routed by tm_color and ls_color.
    if (!db.get(DISCOVERY)) { await r.createInstance(DISCOVERY, key.identity, { image: "discovery", owned: true, topics: DISCOVERY_TOPICS }); made.push(`${DISCOVERY} (owned by the host's key)`); }
    if (db.get(DISCOVERY)!.status === "enabled") {
      const read = async (p: string) => { const x = await r.dispatch({ method: "GET", url: `${r.origin()}/@${DISCOVERY}/1color/${p}`, headers: {}, body: new Uint8Array() }); return x.status === 200 ? JSON.parse(new TextDecoder().decode(x.body)) as Record<string, unknown> : {}; };
      if (!("tm_color" in await read("listTopicManagers"))) await ex.rootRequest(DISCOVERY, DISCOVERY_REGISTER, { topic: "tm_color", program: "color-topic" });
      await r.settled();
      if (!("ls_color" in await read("listLookupServiceProviders"))) await ex.rootRequest(DISCOVERY, DISCOVERY_REGISTER_LOOKUP, { service: "ls_color", program: "color-lookup", topics: ["tm_color"] });
      await r.settled();
      const tm = await read("listTopicManagers"), ls = await read("listLookupServiceProviders");
      made.push(`${DISCOVERY}'s ${[...Object.keys(tm), ...Object.keys(ls)].join(" and ") || "nothing"} registered`);
    }
    say(`made ${made.filter((m) => !m.startsWith("settings") && !m.startsWith("the host's key")).join(", ")}`);
    return { made };
  } catch (e) {
    given.err(`open-exchange: the first run: ${(e as Error).stack ?? e}`);
    return { made, failed: true };
  } finally {
    await host.stop();
    db.close();
  }
}

if (import.meta.main) {
  // 0.23.1: `run` (the default command) stamps every line it writes (skein 0.9.1's stampLines: an ISO UTC prefix).
  const { lineWriter } = await skein<StampMod>("src/host/stamp.ts");
  const line = lineWriter((process.argv[2] ?? "run") === "run");
  process.exitCode = await main(process.argv.slice(2), { vars: process.env, out: (l) => process.stdout.write(`${line(l)}\n`), err: (l) => process.stderr.write(`${line(l)}\n`) });
}
