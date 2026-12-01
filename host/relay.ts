// The swap relay (open-exchange 0.17.0, skein-amm 0.44.0; David Case 2026-11-06: "the instance logs FACTS, never
// ATTEMPTS"). The HOST is the relay: a swap being forwarded is an attempt, so nothing of it is logged on the taker's
// side; the only entry there is the overlay submission of the transaction the validator returned.
//
//   POST /@<tokenId>/amm/swap      a plain route (no BRC-104 session, as /submit is plain)
//   body    {funding, swap, pool, validator, peerId}      JSON; bytes as DAG-JSON bytes ({"/": {"bytes": <base64>}})
//             funding    the taker's funding transaction, the wallet's Atomic BEEF (its ancestry with it; 0.18.0, skein-amm
//                        0.45.0: what the token's topic admitted — the pool's transaction, a swap taken in — by txid alone,
//                        the validator's instance holds it and skein 0.3.3's door admits a txid-only entry for a held one)
//             swap       the raw swap, the validator's signature slot OP_0
//             pool       the pool outpoint it spends, <txid>_<vout>
//             validator  the pool's ValidatorIdentity, 33 bytes (checked for its shape; not sent: the request is unsigned)
//             peerId     the validator's libp2p peer ID (the pools route's validatorPeerId)
//   answer  200 the validator's reply as it is (DAG-JSON):   {ok: true, tx, txid, beef?}
//                                                            {ok: false, reason, detail?, pool?, beef?}
//           200 the host's own:  {ok: false, reason: "commission_missing", detail}   the one rule it checks (nothing relayed)
//                                {ok: false, reason: "unreachable", detail}          any break in the call, named
//                                {ok: false, reason: "rejected", detail}             0.23.0: Arcade refused the signed swap as invalid
//           400 / 404 / 503 {status: "error", code, description}   a body that is not the shape, no such token here,
//                                the commission key not to be had (nothing relayed)
//
// The steps, in order, nothing written anywhere until the last:
//   1. the commission rule (skein-amm programs/amm-p2p/README.md "The commission rule"; amm-p2p 0.43.0 `checkPair`'s
//      `commission_missing`): input 0's unlocking script a Rúnar Swap call (13 pushes, the method 0), output 0 the
//      pool's continuation; its CommissionBps > 0 → the call's commissionPkh (push 6) must be hash160 of the token
//      instance's own key for [1, "amm commission"], key ID the pool outpoint the swap spends (`<txid>_<vout>` of
//      input 0; 0.21.0: a fresh key per swap, HANDOFF-2026-11-09 WALLET + SIGNER point 8), counterparty anyone,
//      forSelf. Nothing else is checked: everything else is the validator's.
//   2. the validator's request (skein next; plan-ox-port-answers Q1 and "node-to-node requests" Q2, David 2026-11-30:
//      "the partial transaction is signed by the swapper, so why do we care who the relay is?"): PLAIN HTTP, no BRC-104,
//      no sender — POST /@<tokenId>/amm/validator/swap, content-type application/cbor, body dag-cbor {funding: <the
//      page's funding BEEF, as given>, swap: <the raw unsigned swap>, pool: "<txid>_<vout>"} — the BEEF proves itself
//      (the validator's row's check hands it to its chain app's validate), the swap is authenticated by the swapper's
//      own signatures in it. The swap's id (`swapIdOf`, the derivation amm-p2p 0.43.0's `nonceOf` made, kept): the
//      first 16 bytes of sha256("amm-swap-relay" ‖ sha256(swap)), hex — the validator derives the same from the same
//      bytes (skein-amm amm-validator messages.zig `swapId`) and files its answer under it.
//   3. carried as ordinary HTTP (skein next a1894c8: real HTTP on a direct connection, the same router and handler as
//      the HTTP listener): to a peer, P2PHost.fetch(<tokenId>, <peerId>, path, init) on /http/1.1 (the token
//      instance's node sends); to this host's own node, Router.dispatch (the same handler, in process). A LOST ANSWER
//      (the call broke; Q4, David 2026-11-30: "read the outcome; no fresh nonce") is recovered by a READ: GET
//      /@<tokenId>/amm/validator/outcome?swap=<the swap's id> on the same node — 200: the reply the validator
//      answered, taken as the answer (nothing sent again); 404 (it never took the request): the request sent ONCE
//      more; anything else, or the read itself breaking: `unreachable`. (The same swap sent twice is answered by the
//      validator from its state — the same transaction, not signed again.)
//   4. a reply carrying `beef` (an accepted swap's, a pool_spent refusal's newest state) from ANOTHER node: delivered to
//      the token instance's sync row /amm/sync (Router.submitBeef: the chain stage records it, the overlay judges every
//      transaction of it its topic has not), so this host's instance holds it and broadcasts it ("every host that
//      receives an unmined transaction broadcasts it"). (The local validator's submission is this instance's already.)
//   5. the page answered. 0.23.0 (David 2026-11-11, rule 10: "The requester should be queued off of the actual
//      broadcast state"): a reply carrying a signed transaction (`tx`, an accepted swap) is answered when THIS host's
//      broadcast of it is taken by Arcade (skein Router `broadcastTaken`, held from before step 4); refused by Arcade
//      as invalid, the page gets `{ok: false, reason: "rejected", detail: <Arcade's reason>}`. On the validator's own
//      host the answer was held the same way already (skein's handler holds every answer carrying a signed
//      transaction, rule 10), so a local reply is answered as it is. A reply with no transaction (a refusal) is answered at once, after its BEEF is taken in.
//
// THE PAGE'S CONNECTION IS THE ONLY TIMER: the attempt lives exactly as long as the page's request. When the request
// closes, `signal` fires and the host stops — a dial in progress cancelled, a request not yet written never written,
// an open stream closed. Once written it is delivered: the validator answers on its stream; a signed swap lands on the
// overlay and the page's settle pass finds it. No retries, no re-offer, no host timers, nothing resumes after a restart.
// The hold on this host's broadcast (step 5) is in memory, keyed by txid, and ends with the page's request too.
import { Beef, Hash, KeyDeriver, PrivateKey, Transaction, Utils } from "@bsv/sdk";
import { PARAM_ASSET_ID, PARAM_COMMISSION_BPS, PARAM_LP_FEE_BPS, PARAM_VALIDATOR_FEE_BPS, POOL_SLOTS, POOL_TEMPLATE_HEX } from "./pool-code.ts";
import type { Router, Skein } from "./skein.ts";

type RouterRequest = import("@dcasegr/skein/dist/host/router.js").RouterRequest;
type RouterResponse = import("@dcasegr/skein/dist/host/router.js").RouterResponse;
type Rec = Record<string, unknown>;
/** An HTTP request to the validator's node: the path as sent (with its query), headers, body. */
interface Sent { method: string; path: string; headers: Record<string, string>; body?: Uint8Array }
/** Its answer: status, content type, body bytes. */
interface Got { status: number; type: string; body: Uint8Array }

const TOKEN_ID = /^[0-9a-f]{64}_\d+$/;
const OUTPOINT = /^[0-9a-f]{64}_(0|[1-9]\d{0,9})$/;
/** The host's swap route, at the token instance (`/@<tokenId>/amm/swap`). */
export const SWAP_ROUTE = "/amm/swap";
/** The token instance's app (skein-amm): its validator's rows and its overlay's sync row. */
export const TOKEN_APP = "amm";
/** The validator's swap request row (skein-amm next: request, role anyone — unsigned —, check amm.amm-validator.swapCheck). */
export const VALIDATOR_SWAP_PATH = `/${TOKEN_APP}/validator/swap`;
/** The validator's outcome read (skein-amm next: read, role anyone, ?swap=<the swap's id, 32 hex>; 404 unknown). */
export const OUTCOME_PATH = `/${TOKEN_APP}/validator/outcome`;
/** The host's public submit (the bare host's, routed by X-Topics to the topic's instance: the token image's root row
 *  /submit — chain.beef + the overlay's admission at the door, STEAK). */
export const SUBMIT_PATH = "/submit";
/** The token's topic (the X-Topics of a submission to it). */
export const tokenTopic = (tokenId: string) => `tm_color_${tokenId}`;
/** The overlay's holds read (`?txid=` → {} or {txid, tx, via, outpoint?, beef?: <Atomic BEEF hex>}). */
export const HOLDS_PATH = `/${TOKEN_APP}/holds`;
/** The token instance's sync row (the overlay's; the validator's BEEF is delivered there). */
export const SYNC_PATH = `/${TOKEN_APP}/sync`;
/** The commission key's protocol (skein-amm amm-p2p interface.zig `commission_protocol`). 0.21.0: its key ID is the
 *  pool outpoint the swap spends (`commissionKeyId`), no longer the constant "relay". */
export const COMMISSION_PROTOCOL: [1, string] = [1, "amm commission"];
/** The commission key ID of a swap: the outpoint its input 0 spends (the pool), `<txid>_<vout>` (skein-amm src/pool.zig `keyId`). */
export const commissionKeyId = (swap: Transaction): string => {
  const i = swap.inputs[0];
  if (!i) throw new Error("the swap has no input 0 (the pool)");
  const txid = i.sourceTXID ?? i.sourceTransaction?.id("hex");
  if (!txid) throw new Error("the swap's input 0 names no source transaction");
  return `${txid}_${i.sourceOutputIndex}`;
};
/** hash160 of the commission key for `keyId` under the market's identity key, as anyone derives it (BRC-42, the anyone key as the counterparty). */
export const commissionPkhFor = (identityKey: string, keyId: string): Uint8Array => {
  const child = new KeyDeriver(new PrivateKey(1)).derivePublicKey(COMMISSION_PROTOCOL, keyId, identityKey, false);
  return Uint8Array.from(Hash.hash160(child.encode(true) as number[]));
};
/** A Swap call's pushes (src/pool.zig `swap_pushes`): `_codePart, validatorSig, nextValidatorPubKey, amountIn, bsvIn,
 *  userPkh, commissionPkh, tokenChangePkh, tokenChange, _changePKH, _changeAmount, txPreimage, methodIndex`. */
const SWAP_PUSHES = 13;

const enc = (s: string) => new TextEncoder().encode(s);
const answer = (status: number, v: unknown): RouterResponse => ({ status, headers: { "content-type": "application/json", "cache-control": "no-store" }, body: enc(toDagJson(v)) });
const problem = (status: number, code: string, description: string) => answer(status, { status: "error", code, description });
const hex = (b: Uint8Array | number[]) => Buffer.from(b).toString("hex");
/** A broken call's text: undici's "fetch failed" with its cause (the dial refused, the connection reset…). */
const errText = (e: unknown): string => {
  const m = (e as Error)?.message ?? String(e);
  const c = (e as { cause?: unknown })?.cause;
  const cm = c instanceof Error ? c.message : c === undefined ? "" : String(c);
  return cm && !m.includes(cm) ? `${m}: ${cm}` : m;
};

/** A value as DAG-JSON: bytes `{"/": {"bytes": <base64, unpadded>}}`, a CID `{"/": <text>}`, a bigint a JSON number. */
export function toDagJson(v: unknown): string {
  const walk = (x: unknown): unknown => {
    if (x instanceof Uint8Array) return { "/": { bytes: Buffer.from(x).toString("base64").replace(/=+$/, "") } };
    if (Array.isArray(x)) return x.map(walk);
    if (x && typeof x === "object") {
      const c = x as { asCID?: unknown; toString(): string };
      if (c.asCID === x) return { "/": c.toString() };
      return Object.fromEntries(Object.entries(x as Rec).map(([k, y]) => [k, walk(y)]));
    }
    return x;
  };
  return JSON.stringify(walk(v), (_k, x) => typeof x === "bigint" ? (JSON as unknown as { rawJSON(t: string): unknown }).rawJSON(x.toString()) : x);
}

/** DAG-JSON bytes → bytes, or undefined. */
function dagBytes(x: unknown): Uint8Array | undefined {
  const b = (x as { "/"?: { bytes?: unknown } } | null)?.["/"]?.bytes;
  if (typeof b !== "string" || !/^[A-Za-z0-9+/]*={0,2}$/.test(b)) return undefined;
  return new Uint8Array(Buffer.from(b, "base64"));
}

// ---------------------------------------------------------------- script reading (skein-1color brc162, skein-amm src/pool.zig)

interface Push { op: number; data: Uint8Array; next: number }
function readPush(s: Uint8Array, pos: number): Push | null {
  if (pos >= s.length) return null;
  const op = s[pos]!;
  let at = pos + 1;
  let len: number;
  if (op === 0x00) len = 0;
  else if (op >= 0x01 && op <= 0x4b) len = op;
  else if (op === 0x4c) { if (at + 1 > s.length) return null; len = s[at]!; at += 1; }
  else if (op === 0x4d) { if (at + 2 > s.length) return null; len = s[at]! | (s[at + 1]! << 8); at += 2; }
  else if (op === 0x4e) { if (at + 4 > s.length) return null; len = (s[at]! | (s[at + 1]! << 8) | (s[at + 2]! << 16)) + s[at + 3]! * 0x1000000; at += 4; }
  else if (op === 0x4f || (op >= 0x51 && op <= 0x60)) return { op, data: new Uint8Array(), next: at };
  else return null;
  if (len > s.length - at) return null;
  return { op, data: s.subarray(at, at + len), next: at + len };
}
/** A minimal script number (src/pool.zig `canonicalNum`), or null. */
function canonicalNum(p: Push): bigint | null {
  if (p.op === 0x00) return 0n;
  if (p.op === 0x4f) return -1n;
  if (p.op >= 0x51 && p.op <= 0x60) return BigInt(p.op - 0x50);
  if (p.op < 0x01 || p.op > 0x08) return null;
  const b = p.data;
  const last = b[b.length - 1]!;
  if ((last & 0x7f) === 0 && (b.length === 1 || (b[b.length - 2]! & 0x80) === 0)) return null;
  let mag = 0n;
  for (let i = 0; i < b.length; i++) mag |= BigInt(i === b.length - 1 ? b[i]! & 0x7f : b[i]!) << BigInt(8 * i);
  const neg = (last & 0x80) !== 0;
  if ((!neg && mag >= 1n && mag <= 16n) || (neg && mag === 1n)) return null;
  return neg ? -mag : mag;
}
/** A non-negative script number, minimal or not (src/pool.zig `numOf`), or null. */
function numOf(p: Push): bigint | null {
  if (p.op === 0x00) return 0n;
  if (p.op >= 0x51 && p.op <= 0x60) return BigInt(p.op - 0x50);
  if (p.op < 0x01 || p.op > 0x09) return null;
  const b = p.data;
  if ((b[b.length - 1]! & 0x80) !== 0) return null;
  if (b.length > 8 && b[8] !== 0) return null;
  let v = 0n;
  for (let i = 0; i < Math.min(b.length, 8); i++) v |= BigInt(b[i]!) << BigInt(8 * i);
  return v;
}

/** The Swap call input 0's unlocking script carries (src/pool.zig `methodOf` 0 + `parseSwapCall`), or null. */
export function swapCallOf(script: Uint8Array): { amountIn: bigint; commissionPkh: Uint8Array } | null {
  const pushes: Push[] = [];
  for (let pos = 0; pos < script.length; ) {
    const p = readPush(script, pos);
    if (!p) return null;
    pushes.push(p);
    pos = p.next;
  }
  if (pushes.length !== SWAP_PUSHES || canonicalNum(pushes[SWAP_PUSHES - 1]!) !== 0n) return null;
  const amountIn = numOf(pushes[3]!);
  if (amountIn === null || pushes[6]!.data.length !== 20) return null;
  return { amountIn, commissionPkh: pushes[6]!.data };
}

const TEMPLATE = new Uint8Array(Buffer.from(POOL_TEMPLATE_HEX, "hex"));

/** A pool output's fee rates: its 1Color value prefix, then the Pool code with the constructor args at the slots
 *  (src/pool.zig `parse`, the code part; brc162 `decode`'s value role); null when it is not one. */
export function poolFeesOf(script: Uint8Array): { lpFeeBps: bigint; validatorFeeBps: bigint; commissionBps: bigint } | null {
  // <push id (32 bytes)> <push amount> OP_2DROP [<payload> OP_DROP] <lock>
  const id = readPush(script, 0);
  if (!id || id.op !== 0x20) return null;
  const amt = readPush(script, id.next);
  if (!amt) return null;
  let pos = amt.next;
  if (script[pos] !== 0x6d) return null;
  pos += 1;
  const pl = readPush(script, pos);
  if (pl && script[pl.next] === 0x75) pos = pl.next + 1;
  const lock = script.subarray(pos);
  const fees = new Map<number, bigint>();
  let tpos = 0, at = 0;
  for (const s of POOL_SLOTS) {
    const seg = TEMPLATE.subarray(tpos, s.offset);
    if (lock.length - at < seg.length || Buffer.compare(lock.subarray(at, at + seg.length), seg) !== 0) return null;
    at += seg.length;
    tpos = s.offset + 1;
    const p = readPush(lock, at);
    if (!p) return null;
    at = p.next;
    if (s.param === PARAM_ASSET_ID) { if (p.op !== 0x20) return null; continue; }
    if (s.param !== PARAM_LP_FEE_BPS && s.param !== PARAM_VALIDATOR_FEE_BPS && s.param !== PARAM_COMMISSION_BPS) return null;
    const v = canonicalNum(p);
    if (v === null || (fees.has(s.param) && fees.get(s.param) !== v)) return null;
    fees.set(s.param, v);
  }
  const tail = TEMPLATE.subarray(tpos);
  if (lock.length - at < tail.length || Buffer.compare(lock.subarray(at, at + tail.length), tail) !== 0) return null;
  const lp = fees.get(PARAM_LP_FEE_BPS), val = fees.get(PARAM_VALIDATOR_FEE_BPS), com = fees.get(PARAM_COMMISSION_BPS);
  return lp === undefined || val === undefined || com === undefined ? null : { lpFeeBps: lp, validatorFeeBps: val, commissionBps: com };
}

/** The contract's fee (src/pool.zig `feeOf`): ⌈amount · bps / 10 000⌉. */
const feeOf = (amount: bigint, bps: bigint) => (amount * bps + 9999n) / 10000n;

/**
 * The commission rule (skein-amm programs/amm-p2p/README.md "The commission rule"): null when the swap may be
 * relayed; else the refusal `{reason, detail}`.
 */
export function commissionRule(swap: Transaction, ours: Uint8Array): { reason: string; detail: string } | null {
  const unlock = swap.inputs[0]?.unlockingScript?.toBinary();
  const call = unlock ? swapCallOf(Uint8Array.from(unlock)) : null;
  if (!call) return { reason: "commission_missing", detail: "input 0 is not a Rúnar call of the pool's Swap: the commission cannot be shown" };
  const cont = swap.outputs[0] ? poolFeesOf(Uint8Array.from(swap.outputs[0].lockingScript.toBinary())) : null;
  if (!cont) return { reason: "commission_missing", detail: "output 0 is not the pool's continuation: the commission cannot be shown" };
  if (cont.commissionBps < 0n) return { reason: "commission_missing", detail: "commissionBps is negative" };
  if (feeOf(call.amountIn, cont.commissionBps) > 0n && Buffer.compare(Buffer.from(call.commissionPkh), Buffer.from(ours)) !== 0)
    return { reason: "commission_missing", detail: `the commission pays ${hex(call.commissionPkh)}, not ${hex(ours)}` };
  return null;
}

// ---------------------------------------------------------------- the request

/**
 * The validator's swap request's body (skein-amm next; plan-ox-port-answers Q1): dag-cbor {funding, swap, pool} — the
 * funding BEEF as the page gave it (its proof: the validator's row's check validates it), the raw unsigned swap, the pool.
 */
export function swapRequestBody(funding: Uint8Array, swapRaw: Uint8Array, pool: string): { funding: Uint8Array; swap: Uint8Array; pool: string } {
  return { funding, swap: swapRaw, pool };
}

/**
 * The swap's id (the outcome read's key; David 2026-11-30: the request is unsigned, so the outcome is read by the swap's
 * own hash): the first 16 bytes of sha256("amm-swap-relay" ‖ sha256(swap)), `swap` the raw unsigned swap exactly as the
 * request's body carries it — amm-p2p 0.43.0's `nonceOf` derivation, kept; skein-amm amm-validator `swapId` the same.
 */
export function swapIdOf(swapRaw: number[]): Uint8Array {
  const id = Hash.sha256(swapRaw);
  return Uint8Array.from(Hash.sha256([...Utils.toArray("amm-swap-relay", "utf8"), ...id]).slice(0, 16));
}

// ---------------------------------------------------------------- the route

/** The txid of the signed transaction a validator's reply carries (`tx`: an accepted swap), else undefined (a refusal). */
export function signedTxid(reply: Rec): string | undefined {
  if (!(reply.tx instanceof Uint8Array) || !reply.tx.length) return undefined;
  try { return Transaction.fromBinary(Array.from(reply.tx)).id("hex"); } catch { return undefined; }
}

/** What the relay needs of the host (skein 0.3.1's Router and P2PHost; tests' fakes). */
export interface RelayHost {
  router: Router;
  sk: Skein;
  log(line: string): void;
}

export class Relay {
  private readonly o: RelayHost;
  constructor(o: RelayHost) { this.o = o; }
  private get r(): Router { return this.o.router; }

  /** `POST /@<tokenId>/amm/swap`, or undefined when the request is not this route's. */
  async route(handle: string, route: string, req: RouterRequest, signal?: AbortSignal): Promise<RouterResponse | undefined> {
    if (route !== SWAP_ROUTE || req.method !== "POST") return undefined;
    return await this.swap(handle, req.body, signal);
  }

  /** One swap relayed: the commission rule, the package, the call, the validator's BEEF into this overlay, the answer. */
  async swap(tokenId: string, raw: Uint8Array, signal?: AbortSignal): Promise<RouterResponse> {
    const row = TOKEN_ID.test(tokenId) ? this.r.o.db.get(tokenId) : undefined;
    if (!row || row.status !== "enabled") return problem(404, "ERR_NOT_FOUND", `no enabled token ${tokenId} on this exchange`);
    let body: Rec;
    try { body = JSON.parse(new TextDecoder().decode(raw)) as Rec; } catch { return problem(400, "ERR_BAD_REQUEST", "the body is not JSON {funding, swap, pool, validator, peerId}"); }
    if (!body || typeof body !== "object" || Array.isArray(body)) return problem(400, "ERR_BAD_REQUEST", "the body is not {funding, swap, pool, validator, peerId}");
    const extra = Object.keys(body).filter((k) => !["funding", "swap", "pool", "validator", "peerId"].includes(k));
    if (extra.length) return problem(400, "ERR_BAD_REQUEST", `${extra[0]}: not in the shape {funding, swap, pool, validator, peerId}`);
    const funding = dagBytes(body.funding), swapRaw = dagBytes(body.swap), validator = dagBytes(body.validator);
    const pool = body.pool, peerId = body.peerId;
    if (!funding?.length) return problem(400, "ERR_BAD_REQUEST", "funding: want bytes (the funding transaction's Atomic BEEF)");
    if (!swapRaw?.length) return problem(400, "ERR_BAD_REQUEST", "swap: want bytes (the raw swap)");
    if (typeof pool !== "string" || !OUTPOINT.test(pool)) return problem(400, "ERR_BAD_REQUEST", "pool: want <txid>_<vout>");
    if (!validator || validator.length !== 33 || (validator[0] !== 2 && validator[0] !== 3)) return problem(400, "ERR_BAD_REQUEST", "validator: want 33 bytes, a compressed identity key");
    if (typeof peerId !== "string" || !peerId) return problem(400, "ERR_BAD_REQUEST", "peerId: want the validator's libp2p peer ID");
    let swap: Transaction;
    try { swap = Transaction.fromBinary(Array.from(swapRaw)); } catch (e) { return problem(400, "ERR_BAD_REQUEST", `swap: not a transaction: ${(e as Error).message}`); }
    if (Buffer.compare(Buffer.from(swap.toBinary()), Buffer.from(swapRaw)) !== 0) return problem(400, "ERR_BAD_REQUEST", "swap: the raw transaction, nothing else");

    // 1. The commission rule (the one check that is the exchange's).
    let ours: Uint8Array;
    try { ours = await this.commissionPkh(tokenId, commissionKeyId(swap)); } catch (e) { return problem(503, "ERR_UNAVAILABLE", `this exchange's commission key: ${(e as Error).message}`); }
    const refused = commissionRule(swap, ours);
    if (refused) { this.o.log(`${tokenId}: swap on ${pool}: refused, nothing relayed (${refused.reason}: ${refused.detail})`); return answer(200, { ok: false, ...refused }); }

    // 2. The request: plain HTTP, unsigned (the swapper's signatures are in the swap); its outcome keyed by the swap's id.
    const local = this.isLocal(tokenId, peerId);
    const id = swapIdOf(Array.from(swapRaw));
    const request: Sent = { method: "POST", path: `/@${tokenId}${VALIDATOR_SWAP_PATH}`, headers: { "content-type": "application/cbor" }, body: this.o.sk.cid.encode(swapRequestBody(funding, swapRaw, pool)).bytes };

    // 2b. (planner's ruling 2026-11-30: token transactions reach an overlay one at a time, parents first, each its own
    //     submission) A validator on ANOTHER node: every staged token transaction the funding depends on delivered to its
    //     overlay first, or the swap is not sent.
    if (!local) {
      const staged = await this.deliverStaged(tokenId, peerId, funding, signal);
      if (staged) {
        this.o.log(`${tokenId}: swap on ${pool} to ${peerId}: not sent (${staged.reason}: ${staged.detail})`);
        return answer(200, { ok: false, ...staged });
      }
    }

    // 3. Carried: HTTP to the peer over the direct connection, or to this node's own handler; a lost answer read.
    const got = await this.carry(tokenId, peerId, local, request, id, signal);
    if ("unreachable" in got) {
      this.o.log(`${tokenId}: swap on ${pool} to ${peerId}: ${got.unreachable}`);
      return answer(200, { ok: false, reason: "unreachable", detail: got.unreachable });
    }
    const reply = got.reply;

    // 4. Its BEEF into this instance (another node's state): this host broadcasts what it takes in. A signed
    //    transaction's hold on that broadcast is registered first (no status between is missed).
    const txid = signedTxid(reply);
    let held: ReturnType<Router["broadcastTaken"]> | undefined;
    if (!local && reply.beef instanceof Uint8Array && reply.beef.length) {
      if (txid) held = this.r.broadcastTaken(tokenId, txid, signal);
      await this.takeIn(tokenId, reply.beef);
    }
    // 5. The page answered: a signed swap once this host's broadcast of it is taken by Arcade (or refused as invalid).
    if (held) {
      const t = await held;
      if ("gone" in t) return answer(200, { ok: false, reason: "unreachable", detail: "the request closed before this host's broadcast was taken" });
      if (!t.taken) {
        this.o.log(`${tokenId}: swap on ${pool} via ${peerId}: ${txid!.slice(0, 8)}… refused by Arcade (${t.reason})`);
        return answer(200, { ok: false, reason: "rejected", detail: t.reason });
      }
    }
    this.o.log(`${tokenId}: swap on ${pool} via ${local ? "this node's validator" : peerId}: ${reply.ok ? `accepted ${String(reply.txid).slice(0, 8)}…` : `refused ${String(reply.reason)}`}`);
    return answer(200, reply);
  }

  /** hash160 of the token instance's own key for this swap's commission (its signer: [1, "amm commission"], the pool outpoint, anyone, forSelf). */
  private async commissionPkh(tokenId: string, keyId: string): Promise<Uint8Array> {
    const l = await this.r.hydrate(tokenId);
    const { publicKey } = await l.wallet.getPublicKey({ protocolID: COMMISSION_PROTOCOL, keyID: keyId, counterparty: "anyone", forSelf: true });
    return Uint8Array.from(Hash.hash160(Utils.toArray(publicKey, "hex")));
  }

  /** Whether `peerId` is this host's own node for the token instance (one node per key). */
  private isLocal(tokenId: string, peerId: string): boolean {
    try { return this.r.p2p?.peerId(tokenId) === peerId; } catch { return false; }
  }

  /**
   * The request to the validator and its reply (step 3). Sent; its answer read. The call broke (the answer lost: Q4) →
   * the outcome READ by the swap's id: 200 → the reply it holds (nothing sent again); 404 → sent once more (a second
   * break, or a second 404: unreachable); else unreachable. The page's signal ends it at any point.
   */
  private async carry(tokenId: string, peerId: string, local: boolean, request: Sent, id: Uint8Array, signal?: AbortSignal): Promise<{ reply: Rec } | { unreachable: string }> {
    for (let sends = 1; ; sends++) {
      let got: Got;
      try {
        if (signal?.aborted) throw new Error("the call was cancelled: the page's request closed");
        got = await this.http(tokenId, peerId, local, request, signal);
      } catch (e) {
        const why = errText(e);
        if (signal?.aborted) return { unreachable: /cancelled/.test(why) ? why : `the call was cancelled: the page's request closed (${why})` };
        // The answer lost (or the request never written): READ what the validator holds for this swap.
        const o = await this.outcome(tokenId, peerId, local, id, signal);
        if ("reply" in o) { this.o.log(`${tokenId}: the validator's answer was lost (${why}): read by its outcome`); return o; }
        if ("unknown" in o && sends < 2) { this.o.log(`${tokenId}: the validator's answer was lost (${why}); its outcome unknown (404): sent once more`); continue; }
        return { unreachable: "unknown" in o ? `${why} (the outcome read: unknown)` : `${why} (the outcome read: ${o.unreachable})` };
      }
      const a = this.answerOf(got);
      if ("reply" in a) return a;
      return { unreachable: a.detail };
    }
  }

  /**
   * Step 2b (planner's ruling 2026-11-30 — David to review: "Why are we submitting more than one hierarchical piece from
   * a beef to the overlay all at once instead of them being submitted separately to the overlay?"). For a validator on
   * another node: each UNMINED transaction of the funding BEEF (no BUMP, not txid-only), parents first, that THIS host's
   * overlay for the token holds (its `/amm/holds?txid=`: the page submitted the staged transaction here; a sats-only
   * transaction no topic took is never held, never sent) — the validator's overlay asked the same (its `/amm/holds`, a
   * plain GET); not held there: this host's own Atomic BEEF of it (the holds answer's `beef`, back to proven
   * transactions) POSTed to the validator host's public `/submit` with `X-Topics: tm_color_<tokenId>` (plain HTTP over
   * the direct connection: the bare host routes it to the token instance by its topic, as at the HTTP listener), then
   * held there required. → undefined: all held there; else the taker's answer
   * {reason: "staged_refused" (the validator's overlay did not take it, or this host cannot give its BEEF) |
   * "unreachable" (the node did not answer), detail naming the transaction}.
   */
  private async deliverStaged(tokenId: string, peerId: string, funding: Uint8Array, signal?: AbortSignal): Promise<{ reason: string; detail: string } | undefined> {
    let b: Beef;
    try { b = Beef.fromBinary(Array.from(funding)); b.sortTxs(); } catch { return undefined; } // not a BEEF: the validator's check answers it
    for (const t of b.txs) {
      if (t.isTxidOnly || t.bumpIndex !== undefined) continue;
      const txid = t.txid;
      const mine = await this.localHolds(tokenId, txid);
      if (!mine) continue;
      const theirs = await this.remoteHolds(tokenId, peerId, txid, signal);
      if ("unreachable" in theirs) return { reason: "unreachable", detail: `asking the validator's overlay for the staged ${txid}: ${theirs.unreachable}` };
      if (theirs.held) continue;
      if (!mine.beef) return { reason: "staged_refused", detail: `${txid}: this host's overlay holds it but cannot give its BEEF (an ancestor its chain state does not hold)` };
      const sent = await this.remoteSubmit(tokenId, peerId, mine.beef, signal);
      if ("unreachable" in sent) return { reason: "unreachable", detail: `submitting the staged ${txid} to the validator's overlay: ${sent.unreachable}` };
      if (sent.status !== 200 && sent.code !== "ERR_JUDGED") return { reason: "staged_refused", detail: `${txid}: the validator's overlay refused it (${sent.status}${sent.code ? ` ${sent.code}` : ""}${sent.description ? `: ${sent.description}` : ""})` };
      const now = await this.remoteHolds(tokenId, peerId, txid, signal);
      if ("unreachable" in now) return { reason: "unreachable", detail: `asking the validator's overlay for the staged ${txid}: ${now.unreachable}` };
      if (!now.held) return { reason: "staged_refused", detail: `${txid}: submitted to the validator's overlay (${sent.status}), which does not hold it (not admitted)` };
      this.o.log(`${tokenId}: the staged ${txid.slice(0, 8)}… delivered to the validator's overlay (${peerId}) before the swap`);
    }
    return undefined;
  }

  /** This host's overlay's holds read for the token (in process): {beef?} when it holds `txid`, else undefined. */
  private async localHolds(tokenId: string, txid: string): Promise<{ beef?: Uint8Array } | undefined> {
    const r = await this.r.dispatch({ method: "GET", url: `${this.r.origin()}/@${tokenId}${HOLDS_PATH}?txid=${txid}`, headers: {}, body: new Uint8Array() });
    if (r.status !== 200) return undefined;
    let v: { txid?: unknown; beef?: unknown };
    try { v = JSON.parse(new TextDecoder().decode(r.body)) as typeof v; } catch { return undefined; }
    if (!v || typeof v.txid !== "string") return undefined;
    return typeof v.beef === "string" && /^[0-9a-f]+$/.test(v.beef) ? { beef: new Uint8Array(Buffer.from(v.beef, "hex")) } : {};
  }

  /** The validator's overlay's holds read for `txid` (plain HTTP, GET /@<tokenId>/amm/holds?txid=). */
  private async remoteHolds(tokenId: string, peerId: string, txid: string, signal?: AbortSignal): Promise<{ held: boolean } | { unreachable: string }> {
    let f: Got;
    try { f = await this.http(tokenId, peerId, false, { method: "GET", path: `/@${tokenId}${HOLDS_PATH}?txid=${txid}`, headers: {} }, signal); } catch (e) { return { unreachable: errText(e) }; }
    if (f.status !== 200) return { unreachable: `the holds read answered ${f.status}` };
    let v: { txid?: unknown };
    try { v = JSON.parse(new TextDecoder().decode(f.body)) as typeof v; } catch { return { unreachable: "the holds read answered no JSON" }; }
    return { held: !!v && typeof v.txid === "string" };
  }

  /** A BEEF POSTed to the validator host's public /submit, X-Topics the token's topic (unsigned, content-proven) → its status and refusal. */
  private async remoteSubmit(tokenId: string, peerId: string, beef: Uint8Array, signal?: AbortSignal): Promise<{ status: number; code?: string; description?: string } | { unreachable: string }> {
    let f: Got;
    try { f = await this.http(tokenId, peerId, false, { method: "POST", path: SUBMIT_PATH, headers: { "content-type": "application/octet-stream", "x-topics": tokenTopic(tokenId) }, body: beef }, signal); } catch (e) { return { unreachable: errText(e) }; }
    let p: { code?: unknown; description?: unknown } | undefined;
    try { p = JSON.parse(new TextDecoder().decode(f.body)) as typeof p; } catch { /* not JSON */ }
    return { status: f.status, ...(typeof p?.code === "string" ? { code: p.code } : {}), ...(typeof p?.description === "string" ? { description: p.description } : {}) };
  }

  /**
   * One HTTP request to the validator's node (skein next a1894c8: the same router and handler as the HTTP listener):
   * a peer over the direct connection (P2PHost.fetch on /http/1.1, the token instance's node sending; an undici
   * Response), or this host's own node in process (Router.dispatch). → status, content type and body bytes; a broken
   * call (the dial refused, the connection reset, the body cut) throws.
   */
  private async http(tokenId: string, peerId: string, local: boolean, q: Sent, signal?: AbortSignal): Promise<Got> {
    if (local) {
      const r = await this.r.dispatch({ method: q.method, url: `${this.r.origin()}${q.path}`, headers: q.headers, body: q.body ?? new Uint8Array(), ...(signal ? { signal } : {}) });
      return { status: r.status, type: r.headers["content-type"] ?? "", body: r.body };
    }
    const res = await this.r.p2p!.fetch(tokenId, peerId, q.path, { method: q.method, headers: q.headers, ...(q.body ? { body: q.body } : {}), ...(signal ? { signal } : {}) });
    return { status: res.status, type: res.headers.get("content-type") ?? "", body: new Uint8Array(await res.arrayBuffer()) };
  }

  /** The validator's answer: its reply (status 200, body dag-cbor {ok, …}), or why not (a refusal: JSON {status, code, description}). */
  private answerOf(got: Got): { reply: Rec } | { status: number; code?: string; detail: string } {
    const { status, body } = got;
    if (status === 200) {
      let reply: Rec | undefined;
      try { reply = this.o.sk.cid.decode(body) as Rec; } catch { /* below */ }
      if (reply && typeof reply === "object" && typeof reply.ok === "boolean") return { reply };
      return { status, detail: "the validator's answer has no ok" };
    }
    let p: { code?: unknown; description?: unknown } | undefined;
    try { p = JSON.parse(new TextDecoder().decode(body)) as typeof p; } catch { /* not JSON */ }
    const code = typeof p?.code === "string" ? p.code : undefined;
    return { status, ...(code ? { code } : {}), detail: `the validator's host: ${status}${code ? ` ${code}` : ""}${typeof p?.description === "string" ? `: ${p.description}` : ""}` };
  }

  /** The validator's outcome for the swap with `id` (GET /@<tokenId>/amm/validator/outcome?swap=<hex>, plain HTTP, the same node). */
  private async outcome(tokenId: string, peerId: string, local: boolean, id: Uint8Array, signal?: AbortSignal): Promise<{ reply: Rec } | { unknown: true } | { unreachable: string }> {
    let got: Got;
    try { got = await this.http(tokenId, peerId, local, { method: "GET", path: `/@${tokenId}${OUTCOME_PATH}?swap=${hex(id)}`, headers: {} }, signal); } catch (e) { return { unreachable: errText(e) }; }
    const a = this.answerOf(got);
    if ("reply" in a) return a;
    if (a.status === 404) return { unknown: true };
    return { unreachable: a.detail };
  }

  /**
   * The validator's BEEF into the token instance: delivered to its sync row (Router.submitBeef, /amm/sync: the chain
   * stage records it, the overlay judges what its topic has not). A refusal is logged (409 ERR_JUDGED: judged already,
   * taken); nothing is awaited beyond the verdict on the entry.
   */
  private async takeIn(tokenId: string, beef: Uint8Array): Promise<void> {
    const a = await this.r.submitBeef(tokenId, SYNC_PATH, beef).catch((e: Error) => ({ verdict: "ignore", reason: e.message, code: undefined }) as const);
    if (a.verdict !== "accept" && a.code !== "ERR_JUDGED") this.o.log(`${tokenId}: the validator's BEEF into this instance: ${a.verdict}${a.code ? ` ${a.code}` : ""}${a.reason ? `: ${a.reason}` : ""}`);
  }
}
