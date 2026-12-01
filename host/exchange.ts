// The Open Exchange host's reactions (shruggr/open-exchange#1, shruggr/skein#164). The swap instance
// records root's decisions as facts and emits each as an event (0.21.0: under the swap app's name, one name
// per item, followed from swap's event index — `watch`); the host — this — materializes them.
// Nothing answers back: swap's log is the fact, the host's instance table is derived state, rebuilt
// from swap's heads at every start (`reconcile`).
//
//   amm/token/<tokenId> {state: enabled, tokenId, beef, terms?, market?}   no instance <tokenId>: one from the image `token`,
//       born owned by the host's key (#164), routed by [tm_color_<id>, ls_color_<id>, ls_amm_<id>],
//       created DISABLED; the deploy fed in as the event amm/deploy {kind: "deploy", beef} (skein next:
//       its row's check amm.amm-setup.deployCheck hands the BEEF to the chain app's validate; the chain
//       stage records it; the step registers the token's topic and lookups), then the deploy BEEF
//       delivered to the instance's /amm/sync (the registered topic judges it), then started (enabled,
//       routed by its three names), then `terms` and `market` as root's requests (signed by the host's
//       key) to /amm/validator and /amm/market; refused at its check → the instance left disabled
//       (skein has no instance removal; an enable with a good BEEF feeds it).
//       An instance there already: started if stopped, its deploy fed in if it has no token yet.
//   amm/token/<tokenId> {state: disabled, tokenId}   the instance stopped (disabled; its libp2p node left). Not removed.
//   amm/token-terms/<tokenId> {tokenId, terms}  (0.12.0; 0.14.0 terms may carry minLegSats) root's terms for one token: sent to its instance as root's
//       `terms` request to /amm/validator (`terms` a map, or null = market only), as at creation. No
//       instance: logged, nothing else. Not replayed at start: the instance keeps its own amm/terms.
//   amm/discovery {on}           the instance `discovery` (made on the first run) started / stopped.
//   amm/claim {claimant}         (0.5.0) the first wallet's claim on swap: the role `amm.admin` granted to
//       the claimant on swap by root's request to /kernel/grant (the host's key is root on swap: swap is born
//       owned by it); the claimant configures (/amm/configure, role amm.admin), it is not root — and root
//       does not pass amm.admin's row (skein next). Already granted: nothing sent.
//
// At start (0.5.0), before the reconcile: the packaged swap app (apps/swap) installed into swap when its
// version differs from the installed one (swap's head amm/app), as the host's key (root) — the pages
// follow the package on `npm install open-exchange@<v>` + a restart. Then the reconcile re-grants
// amm.admin to swap's claimant if a crash came between the claim and the grant.
//
// At start (0.20.1), after the reconcile: every token instance and discovery (enabled) gets its image's packaged
// apps in place — each {url, hash} entry of image/<token|discovery>/etc/apps.json, fetched once (skein's
// appTarball, checked against its tree id) when the instance's installed app of that name is not that tree — when
// the packaged version differs from the installed one (its head <app>/app), as root (the host's key), as the swap
// app's. (0.21.0: no reindex — the overlay has none since 0.24.0; an instance's index is the kernel's.)
// skein next (plan-ox-port Q2): the images name their apps by folder until release, so this updates nothing
// (`imageEntries` reads only {url, hash} entries); swap's own app (a folder, apps/swap) still updates.
//
// Each reaction is idempotent and logged; they run one at a time, in the order handed over.
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { IMAGES_DIR, SWAP_APP_DIR, swapAppVersion, type Router, type Skein } from "./skein.ts";
import { followNew, latest } from "./events.ts";

export const SWAP = "swap";
export const DISCOVERY = "discovery";
/** The swap app's name: the events are its (the record's `app`, the kernel's). */
export const SWAP_APP = "amm";
export const TOKEN_IMAGE = "token";
/** The role swap's claimant is granted (the swap app's role admin, which gates its row /amm/configure). */
export const ADMIN_ROLE = `${SWAP_APP}.admin`;
const KEY = /^0[23][0-9a-f]{64}$/;
const TOKEN_ID = /^[0-9a-f]{64}_\d+$/;

/** swap's event names (0.21.0): one per item, the latest its state. */
export const TOKEN_EVENT = `${SWAP_APP}/token/`;
export const TERMS_EVENT = `${SWAP_APP}/token-terms/`;
export const DISCOVERY_EVENT = `${SWAP_APP}/discovery`;
export const CLAIM_EVENT = `${SWAP_APP}/claim`;

/** The kernel's grant row (skein's default image: role root). */
export const GRANT_PATH = "/kernel/grant";
/** The token instance's rows the host speaks to (skein-amm next): the deploy event, the sync row, root's terms and market. */
export const DEPLOY_EVENT = "amm/deploy";
export const SYNC_PATH = "/amm/sync";
export const VALIDATOR_PATH = "/amm/validator";
export const MARKET_PATH = "/amm/market";

export const tokenTopics = (id: string) => [`tm_color_${id}`, `ls_color_${id}`, `ls_amm_${id}`];
export const DISCOVERY_TOPICS = ["tm_color", "ls_color"];

type Rec = Record<string, unknown>;
/** Root's terms as the swap app carries them (0.14.0: `minLegSats`, the validator's minimum leg in sats, optional), passed through untouched. */
type Terms = { lpFeeBps: number; validatorFeeBps: number; commissionBps: number; minLegSats?: number };
type Market = { minCommissionBps: number };

export interface ExchangeOptions {
  sk: Skein;
  router: Router;
  /** The host's key (one-key mode): its identity (hex) owns every instance; its wallet signs root's requests. */
  hostKey: string;
  hostWallet: import("@dcasegr/skein/dist/host/signer.js").Signer extends { wallet(h: string): infer W } ? W : never;
  log(line: string): void;
  /** The swap app installed into swap at start when its version differs (default: the package's apps/swap; tests'). */
  swapAppDir?: string;
  /** 0.20.1: the images whose packaged apps the token instances and discovery get at start (default: the package's image/; tests'). */
  imagesDir?: string;
}

/** An image's app by release tarball (etc/apps.json `install`: `{url, hash}`, `hash` its tree's git id). */
type ImageEntry = { url: string; hash: string };
/** A packaged app as fetched: its name, version and its tree as an install reads it. */
type Packaged = { app: string; version: string; tree: Awaited<ReturnType<Skein["install"]["readApp"]>> };
/** An installed app (its head <app>/app): its version and tree id (hex). */
type Installed = { version?: string; tree?: string };

export class Exchange {
  private readonly o: ExchangeOptions;
  private chain: Promise<void> = Promise.resolve();
  /** 0.20.1: the packaged apps fetched this run, by tree id (once each). */
  private readonly fetched = new Map<string, Promise<Packaged>>();

  constructor(o: ExchangeOptions) { this.o = o; }

  private get r(): Router { return this.o.router; }
  private say(line: string): void { this.o.log(line); }
  /**
   * 0.21.0: swap's facts, followed from swap's event index (skein >= 0.5.0) instead of `appEvent` (which hands the
   * host EVERY instance's events): the names under the swap app's own `amm/`, from NOW (what is already there the
   * reconcile reads). One name per item, its latest event the item's state:
   *   amm/token/<tokenId>        {state: enabled | disabled, tokenId, beef?, terms?, market?}
   *   amm/token-terms/<tokenId>  {tokenId, terms}
   *   amm/discovery              {on}
   *   amm/claim                  {claimant}
   * Returns the function that stops following.
   */
  async watch(): Promise<() => void> {
    return await followNew(this.r, SWAP, { name: `${SWAP_APP}/`, prefix: true }, (name, rec) => this.event(name, rec), () => this.say(`${SWAP}: its event stream ended (the instance stopped)`));
  }

  /** One of swap's facts by its name; queued. */
  event(name: string, rec: Rec): void {
    const run = (): Promise<void> => {
      if (name.startsWith(TOKEN_EVENT)) return rec.state === "disabled" ? this.tokenDisabled(rec) : rec.state === "enabled" ? this.tokenEnabled(rec) : Promise.resolve(this.say(`swap: ${name}: state ${String(rec.state)}: no reaction`));
      if (name.startsWith(TERMS_EVENT)) return this.tokenTerms(rec);
      if (name === DISCOVERY_EVENT) return this.discovery(rec.on === true);
      if (name === CLAIM_EVENT) return this.claimed(rec);
      return Promise.resolve();
    };
    this.enqueue(name, run);
  }

  private enqueue(what: string, f: () => Promise<void>): Promise<void> {
    const p = this.chain.then(f).catch((e) => this.say(`${what}: ${(e as Error).stack ?? e}`));
    this.chain = p;
    return p;
  }

  /** Until every queued reaction has run. */
  async idle(): Promise<void> { let c; do { c = this.chain; await c; } while (c !== this.chain); }

  // ---------------------------------------------------------------- the reactions

  async tokenEnabled(rec: Rec): Promise<void> {
    const id = typeof rec.tokenId === "string" ? rec.tokenId : "";
    if (!TOKEN_ID.test(id)) { this.say(`token-enabled: ${JSON.stringify(rec.tokenId)} is not a token id: ignored`); return; }
    const beef = rec.beef instanceof Uint8Array ? rec.beef : undefined;
    const db = this.r.o.db;
    const row = db.get(id);
    if (row) {
      if (row.status !== "enabled") await this.start(id, tokenTopics(id));
      // An instance with no token yet (its deploy refused before, or never fed): fed now.
      if (!(await this.hasToken(id))) {
        if (!beef) { this.say(`${id}: running, no token, and no BEEF to feed it`); return; }
        if (!(await this.feedDeploy(id, beef))) { await this.stop(id); return; }
        await this.terms(id, rec);
      } else this.say(`${id}: token-enabled: its instance runs (${row.status === "enabled" ? "was running" : "started"})`);
      return;
    }
    if (!beef) { this.say(`token-enabled ${id}: no BEEF: not created`); return; }
    const t0 = Date.now();
    await this.r.createInstance(id, this.o.hostKey, { image: TOKEN_IMAGE, owned: true, publish: false, topics: tokenTopics(id) });
    if (!(await this.feedDeploy(id, beef))) {
      // skein 0.6.x (billing out) has no instance removal: left DISABLED; an enable with a good BEEF feeds it.
      await this.stop(id);
      this.say(`${id}: its deploy refused: the instance left DISABLED (an enable with a good BEEF feeds it)`);
      return;
    }
    await this.start(id, tokenTopics(id));
    await this.terms(id, rec);
    this.say(`${id}: token-enabled: created from image ${TOKEN_IMAGE}, owned by the host's key, its deploy admitted, published at ${this.r.originOf(id)} (${Date.now() - t0} ms)`);
  }

  async tokenDisabled(rec: Rec): Promise<void> {
    const id = typeof rec.tokenId === "string" ? rec.tokenId : "";
    if (!TOKEN_ID.test(id)) { this.say(`token-disabled: ${JSON.stringify(rec.tokenId)} is not a token id: ignored`); return; }
    const row = this.r.o.db.get(id);
    if (!row) { this.say(`${id}: token-disabled: no instance here: nothing to stop`); return; }
    if (row.status !== "enabled") { this.say(`${id}: token-disabled: stopped already`); return; }
    await this.stop(id);
    this.say(`${id}: token-disabled: stopped`);
  }

  /** 0.12.0: one token's terms (root's, on swap) to its instance; the instance's amm/terms is the record. */
  async tokenTerms(rec: Rec): Promise<void> {
    const id = typeof rec.tokenId === "string" ? rec.tokenId : "";
    if (!TOKEN_ID.test(id)) { this.say(`token-terms: ${JSON.stringify(rec.tokenId)} is not a token id: ignored`); return; }
    if (!this.r.o.db.get(id)) { this.say(`${id}: token-terms: no instance here: nothing sent`); return; }
    await this.sendTerms(id, (rec.terms ?? null) as Terms | null);
  }

  async discovery(on: boolean): Promise<void> {
    const row = this.r.o.db.get(DISCOVERY);
    if (!row) { this.say(`discovery-${on ? "on" : "off"}: no instance ${DISCOVERY} (the first run makes it)`); return; }
    if (on === (row.status === "enabled")) { this.say(`discovery-${on ? "on" : "off"}: ${on ? "running" : "stopped"} already`); return; }
    if (on) await this.start(DISCOVERY, DISCOVERY_TOPICS); else await this.stop(DISCOVERY);
    this.say(`discovery-${on ? "on" : "off"}: ${DISCOVERY} ${on ? "started" : "stopped"}`);
  }

  /** swap's claim: the claimant granted amm.admin on swap (root's request to /kernel/grant, signed by the host's key). */
  async claimed(rec: Rec): Promise<void> {
    const k = typeof rec.claimant === "string" ? rec.claimant.toLowerCase() : "";
    if (!KEY.test(k)) { this.say(`claimed: ${JSON.stringify(rec.claimant)} is not an identity key: ignored`); return; }
    if ((await this.holders(SWAP, ADMIN_ROLE)).includes(k)) { this.say(`claimed: ${k.slice(0, 8)}… holds ${ADMIN_ROLE} on ${SWAP} already`); return; }
    if (!(await this.holders(SWAP, "root")).includes(this.o.hostKey)) { this.say(`claimed: ${k.slice(0, 8)}… claimed ${SWAP}, but the host's key is not root on ${SWAP} (an install made by 0.3.0–0.4.5): ${ADMIN_ROLE} NOT granted`); return; }
    await this.rootRequest(SWAP, GRANT_PATH, { op: "add", role: ADMIN_ROLE, principal: Uint8Array.from(Buffer.from(k, "hex")) });
    this.say(`claimed: ${ADMIN_ROLE} on ${SWAP} granted to ${k}`);
  }

  // ---------------------------------------------------------------- the steps

  /** The keys (hex) holding `role` on an instance (its head `grants`). */
  async holders(handle: string, role: string): Promise<string[]> {
    const l = await this.r.hydrate(handle);
    const root = await l.kernel.call("head", "grants");
    if (!root) return [];
    const g = await l.kernel.store.get(root as never).catch(() => undefined) as { roles?: Record<string, Uint8Array[]> } | undefined;
    return (g?.roles?.[role] ?? []).map((k) => Buffer.from(k).toString("hex"));
  }

  /** The swap app's version installed in swap (its head amm/app), or undefined. */
  async swapVersion(): Promise<string | undefined> {
    const l = await this.r.hydrate(SWAP);
    const c = await l.kernel.call("head", `${SWAP_APP}/app`);
    if (!c) return undefined;
    const rec = await l.kernel.store.get(c as never).catch(() => undefined) as { version?: string } | undefined;
    return rec?.version;
  }

  /**
   * The packaged swap app into swap when its version differs from the installed one: planned as
   * `skein install` plans (planInstallApp: objects, the head amm/app, the rows, the grants) over swap's store,
   * each request sent as root's (the host's key). Queued; logged.
   */
  updateSwap(): Promise<void> {
    return this.enqueue("swap pages", async () => {
      const row = this.r.o.db.get(SWAP);
      if (!row || row.status !== "enabled") return;
      const dir = this.o.swapAppDir ?? SWAP_APP_DIR;
      const want = swapAppVersion(dir), have = await this.swapVersion();
      if (have === want) { this.say(`swap: pages at ${want} (the package's)`); return; }
      if (!(await this.holders(SWAP, "root")).includes(this.o.hostKey)) {
        this.say(`swap: WARNING: the package's pages are ${want}, ${SWAP} runs ${have ?? "none"}, and the host's key is not root on ${SWAP} (an install made by open-exchange 0.3.0–0.4.5): not updated`);
        return;
      }
      const n = await this.installTree(SWAP, SWAP_APP, await this.o.sk.install.readApp(dir), want);
      this.say(`swap: pages updated to ${want} (from ${have ?? "none"}; ${n} requests as root)`);
    });
  }

  /**
   * An app's tree into an instance in place: planned as `skein install` plans (planInstallApp: objects, the head
   * <app>/app, the rows, the grants) over the instance's store, each request sent as root's (the host's key); until
   * the head <app>/app names `want` (120 s). → the requests sent.
   */
  private async installTree(handle: string, app: string, tree: Packaged["tree"], want: string): Promise<number> {
    const sk = this.o.sk;
    const row = this.r.o.db.get(handle)!;
    const st = sk.stores.openStoreFile(sk.indexStore.storeSpec(row), { readOnly: true });
    let plan;
    try { plan = await sk.admin.planInstallApp(tree, await sk.install.instanceView(st as never), { modules: sk.boot.wasmDirObjects(sk.boot.WASM_DIR) }); } finally { st.close(); }
    for (const q of plan.requests) await this.rootRequest(handle, q.path, q.body as Rec);
    for (const end = Date.now() + 120_000; ;) {
      await this.r.loaded.get(handle)?.kernel.idle().catch(() => {});
      if ((await this.installedApp(handle, app)).version === want) break;
      if (Date.now() > end) throw new Error(`${handle}: ${app}/app is not ${want} 120 s after the install (${plan.requests.length} requests sent; its log says why)`);
      await new Promise((r) => setTimeout(r, 200));
    }
    return plan.requests.length;
  }

  // ---------------------------------------------------------------- the managed instances' apps (0.20.1)

  /** An installed app of an instance (its head <app>/app's record). */
  private async installedApp(handle: string, app: string): Promise<Installed> {
    const l = await this.r.hydrate(handle);
    const c = await l.kernel.call("head", `${app}/app`);
    if (!c) return {};
    const rec = await l.kernel.store.get(c as never).catch(() => undefined) as { version?: string; tree?: { multihash?: { digest?: Uint8Array } } } | undefined;
    const d = rec?.tree?.multihash?.digest;
    return { version: rec?.version, tree: d ? Buffer.from(d).toString("hex") : undefined };
  }

  /** The installed apps' tree ids (hex) on an instance: its heads <app>/app. */
  private async installedTrees(handle: string): Promise<Set<string>> {
    const sk = this.o.sk;
    const st = sk.stores.openStoreFile(sk.indexStore.storeSpec(this.r.o.db.get(handle)!), { readOnly: true });
    try {
      const v = await sk.install.instanceView(st as never);
      const out = new Set<string>();
      for (const h of v.heads) {
        if (!h.name.endsWith("/app") || h.name.indexOf("/") !== h.name.length - 4) continue;
        const rec = await v.store.get(h.root as never).catch(() => undefined) as { kind?: string; tree?: { multihash?: { digest?: Uint8Array } } } | undefined;
        const d = rec?.kind === "app" ? rec.tree?.multihash?.digest : undefined;
        if (d) out.add(Buffer.from(d).toString("hex"));
      }
      return out;
    } finally { st.close(); }
  }

  /** An image's apps by tarball (its etc/apps.json `install`, the `{url, hash}` entries, in order). */
  private imageEntries(image: string): ImageEntry[] {
    const j = JSON.parse(readFileSync(join(this.o.imagesDir ?? IMAGES_DIR, image, "etc", "apps.json"), "utf8")) as { install?: unknown[] };
    return (j.install ?? []).filter((a): a is ImageEntry => !!a && typeof a === "object" && typeof (a as ImageEntry).url === "string" && typeof (a as ImageEntry).hash === "string");
  }

  /** A packaged app by its tarball, fetched once this run (skein's appTarball: checked against its tree id) and read as an install reads a stored app. */
  private packagedApp(e: ImageEntry): Promise<Packaged> {
    let p = this.fetched.get(e.hash);
    if (!p) {
      p = (async () => {
        const sk = this.o.sk;
        const mem = new sk.boot.MemBlocks();
        const root = await sk.boot.appTarball(e, mem, mem);
        const t = await sk.install.readStoredApp(mem as never, root);
        const m = t.checked.manifest;
        return { app: m.name, version: m.version, tree: { ...t, records: [...mem.map.values()] } };
      })();
      this.fetched.set(e.hash, p);
      p.catch(() => this.fetched.delete(e.hash));
    }
    return p;
  }

  /**
   * At start, after the reconcile: each enabled token instance (image `token`) and discovery (image `discovery`)
   * gets its image's packaged apps when their versions differ from the installed ones. Queued; logged.
   */
  updateInstances(): Promise<void> {
    return this.enqueue("instances", async () => {
      for (const row of this.r.o.db.list("enabled")) {
        const h = row.handle;
        const image = TOKEN_ID.test(h) ? TOKEN_IMAGE : h === DISCOVERY ? DISCOVERY : undefined;
        if (!image) continue;
        await this.updateInstance(h, image).catch((e) => this.say(`${h}: its apps not updated: ${(e as Error).message}`));
      }
    });
  }

  private async updateInstance(h: string, image: string): Promise<void> {
    if (!(await this.holders(h, "root")).includes(this.o.hostKey)) { this.say(`${h}: WARNING: the host's key is not root here: its apps not updated`); return; }
    const trees = await this.installedTrees(h);
    for (const e of this.imageEntries(image)) {
      if (trees.has(e.hash)) continue;
      const p = await this.packagedApp(e);
      const have = await this.installedApp(h, p.app);
      if (have.version === p.version) continue;
      const n = await this.installTree(h, p.app, p.tree, p.version);
      this.say(`${h}: ${p.app} updated to ${p.version} (from ${have.version ?? "none"}; ${n} requests as root)`);
    }
  }

  /** Start (publish) an instance: the router's startInstance (enabled, routed by `topics`). */
  private async start(handle: string, topics: string[]): Promise<void> {
    await this.r.startInstance(handle, { topics });
  }

  /** Stop an instance: the router's stopInstance (disabled, its kernel stopped, off its libp2p node). */
  private async stop(handle: string): Promise<void> {
    await this.r.stopInstance(handle);
  }

  /** Whether the token instance holds its token (amm/token): GET /amm/token answers. */
  private async hasToken(id: string): Promise<boolean> {
    const l = await this.r.hydrate(id);
    return (await l.kernel.call("head", "amm/token")) != null;
  }

  /**
   * The deploy fed in (skein next): the event amm/deploy {kind: "deploy", beef} (its row's check amm.amm-setup.deployCheck
   * hands the BEEF to the chain app's validate; the chain stage records it before the step, which registers the token's
   * topic and lookups), then the same BEEF delivered to the instance's sync row /amm/sync so the topic just registered
   * judges it (CF1: a register carries no seed). The host chain's first event went into the instance inside its load.
   * true: admitted (the delivery's refusal is logged, not fatal: 409 ERR_JUDGED is a delivery judged already).
   */
  private async feedDeploy(id: string, beef: Uint8Array): Promise<boolean> {
    const { DoorAnswered } = this.o.sk.door;
    try {
      const e = await this.r.admitEvent(id, DEPLOY_EVENT, { kind: "deploy", beef });
      this.say(`${id}: its deploy admitted (event ${e.toString().slice(-8)} in ${DEPLOY_EVENT})${(await this.hasToken(id)) ? ", amm/token written" : ", but no amm/token (its log says why)"}`);
    } catch (x) {
      const why = x instanceof DoorAnswered ? `${x.answer.status}${x.answer.code ? ` ${x.answer.code}` : ""}: ${x.answer.reason ?? ""}` : (x as Error).message;
      this.say(`${id}: its deploy refused at its check: ${why}`);
      return false;
    }
    const d = await this.r.submitBeef(id, SYNC_PATH, beef);
    if (d.verdict === "accept" || d.code === "ERR_JUDGED") this.say(`${id}: its deploy delivered to ${SYNC_PATH}: ${d.verdict === "accept" ? "taken" : "judged already"}`);
    else this.say(`${id}: its deploy's delivery to ${SYNC_PATH}: ${d.verdict}${d.code ? ` ${d.code}` : ""}: ${d.reason ?? ""}`);
    return true;
  }

  /** The defaults the event carried, to a new instance: root's requests (signed by the host's key), `terms` to /amm/validator, `market` to /amm/market. */
  private async terms(id: string, rec: Rec): Promise<void> {
    const terms = rec.terms as Terms | undefined, market = rec.market as Market | undefined;
    if (terms && typeof terms === "object") await this.sendTerms(id, terms);
    if (market && typeof market === "object") await this.rootRequest(id, MARKET_PATH, { fn: "market", args: market }).then(() => this.say(`${id}: market minimum ${market.minCommissionBps} sent`), (e) => this.say(`${id}: market not taken: ${(e as Error).message}`));
  }

  /** Root's `terms` (a map, or null = market only) to the token instance's /amm/validator, signed by the host's key; logged. */
  private async sendTerms(id: string, terms: Terms | null): Promise<void> {
    await this.rootRequest(id, VALIDATOR_PATH, { fn: "terms", args: terms }).then(() => this.say(`${id}: terms ${terms ? `${terms.lpFeeBps}/${terms.validatorFeeBps}/${terms.commissionBps}${terms.minLegSats ? ` minimum leg ${terms.minLegSats} sats` : ""}` : "null (market only)"} sent`), (e) => this.say(`${id}: terms not taken: ${(e as Error).message}`));
  }

  /**
   * Root's request to `handle`'s row at `path` (skein next: a `signed` request, signed by the host's key — root on every
   * instance it made — body dag-cbor `body`), handed to the instance in process (Router.messageLocal). → the answer;
   * throws on a refusal (DoorAnswered) or a handler's answer of status ≥ 400.
   */
  async rootRequest(handle: string, path: string, body: Rec): Promise<{ status: number; type?: string; body: Uint8Array }> {
    const recipient = this.r.o.db.get(handle)?.identity;
    if (!recipient) throw new Error(`no instance ${handle}`);
    const raw = this.o.sk.raw;
    const request = await raw.signRequest(this.o.hostWallet, { recipient, payload: raw.requestPayload("POST", path, body) });
    return (await this.r.messageLocal(handle, request)).answer;
  }

  // ---------------------------------------------------------------- reconcile

  /** A read of swap's (GET /@swap/amm/<path>), in process. */
  private async swapRead(path: string): Promise<unknown> {
    const r = await this.r.dispatch({ method: "GET", url: `${this.r.origin()}/@${SWAP}/${SWAP_APP}/${path}`, headers: {}, body: new Uint8Array() });
    if (r.status !== 200) throw new Error(`GET /@${SWAP}/${SWAP_APP}/${path}: ${r.status}`);
    return JSON.parse(new TextDecoder().decode(r.body));
  }

  /**
   * At start: the instance table rebuilt from swap's heads — /amm/tokens (enabled → running, its
   * deploy fed if it has no instance yet: the BEEF from swap's latest `amm/token/<tokenId>` event, read
   * from swap's event index; disabled → stopped) and /amm/discovery (on → running, else stopped). Creates
   * nothing that exists; queued like the events.
   */
  reconcile(): Promise<void> {
    return this.enqueue("reconcile", async () => {
      const swap = this.r.o.db.get(SWAP);
      if (!swap || swap.status !== "enabled") { this.say(`reconcile: no enabled instance ${SWAP} (the first run makes it): nothing to reconcile`); return; }
      const tokens = await this.swapRead("tokens") as Array<{ tokenId?: string; status?: string }>;
      for (const t of tokens) {
        const id = t.tokenId ?? "";
        if (!TOKEN_ID.test(id)) continue;
        const row = this.r.o.db.get(id);
        if (t.status === "enabled") {
          if (row && row.status === "enabled" && await this.hasToken(id)) continue;
          const ev = await latest(this.r, SWAP, `${TOKEN_EVENT}${id}`).catch(() => undefined);
          await this.tokenEnabled({ ...(ev?.state === "enabled" ? ev : {}), tokenId: id }).catch((e) => this.say(`reconcile ${id}: ${(e as Error).message}`));
        } else if (t.status === "disabled" && row?.status === "enabled") {
          await this.tokenDisabled({ tokenId: id });
        }
      }
      const d = await this.swapRead("discovery") as { on?: boolean };
      await this.discovery(d.on === true);
      // swap's claimant holds amm.admin (the grant may have been lost between the claim and the reaction).
      const adm = await this.swapRead("admin").catch(() => ({})) as { claimant?: string };
      if (adm.claimant) await this.claimed({ claimant: adm.claimant });
      this.say(`reconcile: ${tokens.filter((t) => t.status === "enabled").length} enabled, ${tokens.filter((t) => t.status === "disabled").length} disabled on swap; discovery ${d.on ? "on" : "off"}`);
    });
  }

  // A token-terms event is not replayed here: the token instance keeps its own amm/terms across restarts.

  /** swap's last token-enabled event per token id, from its log (the host recovers by reading the log, docs/VM.md "Events are open"). */
}
