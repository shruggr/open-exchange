// The TypeScript swap relay's own outputs, as vectors for the Go relay (plan-go-host-g3-g5.md G5(e) OX3: "the requests
// the relay sends ... and its answers to the page are the contract: equal to the TypeScript relay's, exactly"). Runs
// host/relay.ts UNCHANGED: its pure functions (swapIdOf, swapCallOf, poolFeesOf, commissionRule, commissionPkhFor) and
// @bsv/sdk's readings it rests on (Transaction.fromBinary, Beef.fromBinary + sortTxs), and Relay.swap over a stub host in
// relay.test.ts's shape — each scenario's every request sent (method, path with query, headers, body), the calls on the
// host (dispatch, fetch, the holds read here, the hold, the take-in), the log lines, and the page's answer (status,
// headers, body bytes). Written to host-go/testdata/relay-vectors.json; package relay's TestVectors* replay each with
// the Go relay and compare byte for byte.
//
//   node --experimental-strip-types --no-warnings host-go/fixtures/relay-vectors.ts
import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { Beef, Hash, LockingScript, MerklePath, P2PKH, PrivateKey, ProtoWallet, Transaction, UnlockingScript, Utils } from "@bsv/sdk";
import { POOL_SLOTS, POOL_TEMPLATE_HEX, PARAM_ASSET_ID, PARAM_COMMISSION_BPS } from "../../host/pool-code.ts";
import { commissionPkhFor, commissionRule, poolFeesOf, Relay, swapCallOf, swapIdOf, toDagJson } from "../../host/relay.ts";
import { OX_ROOT, skein } from "../../host/skein.ts";

const cid = await skein<typeof import("@dcasegr/skein/dist/runtime/cid.js")>("src/runtime/cid.ts");
const hex = (b: Uint8Array | number[]) => Buffer.from(b).toString("hex");
const unhex = (s: string) => new Uint8Array(Buffer.from(s, "hex"));
const b64 = (b: Uint8Array | number[]) => ({ "/": { bytes: Buffer.from(b).toString("base64").replace(/=+$/, "") } });

const TOKEN = `${"ab".repeat(32)}_0`;
const POOL = `${"22".repeat(32)}_0`;
const VALIDATOR = PrivateKey.fromHex("33".repeat(32)).toPublicKey().encode(true) as number[];
/** The token instance's wallet (the stub's hydrate): its commission key is what the rule compares. */
const TOKEN_KEY = PrivateKey.fromHex("77".repeat(32));
const tokenWallet = new ProtoWallet(TOKEN_KEY);

// ---------------------------------------------------------------- transactions (relay.test.ts swapTx, with knobs)

const push = (b: Uint8Array | number[]) => {
  const d = Buffer.from(b);
  if (d.length <= 0x4b) return Buffer.concat([Buffer.from([d.length]), d]);
  if (d.length <= 0xff) return Buffer.concat([Buffer.from([0x4c, d.length]), d]);
  return Buffer.concat([Buffer.from([0x4d, d.length & 0xff, d.length >> 8]), d]);
};
/** A pool continuation: the 1Color value prefix, then the Pool code with `fee` at the three fee slots. */
function poolLock(o: { fees?: [Buffer, Buffer, Buffer]; payload?: boolean } = {}): Buffer {
  const tpl = Buffer.from(POOL_TEMPLATE_HEX, "hex");
  const fees = o.fees ?? [Buffer.from([0]), Buffer.from([0]), Buffer.from([0])];
  const parts: Buffer[] = [Buffer.from([0x20]), Buffer.alloc(32, 7), Buffer.from([0x01, 0x05, 0x6d])];
  if (o.payload) parts.push(Buffer.from([0x02, 0xaa, 0xbb, 0x75]));
  let at = 0;
  for (const s of POOL_SLOTS) {
    parts.push(tpl.subarray(at, s.offset));
    parts.push(s.param === PARAM_ASSET_ID ? Buffer.concat([Buffer.from([0x20]), Buffer.alloc(32, 9)]) : fees[s.param - 9]!);
    at = s.offset + 1;
  }
  parts.push(tpl.subarray(at));
  return Buffer.concat(parts);
}
/** A Swap call's 13 pushes (amountIn at 3, commissionPkh at 6, the method index last). */
function swapCall(o: { amountIn?: Buffer; com?: Buffer; method?: Buffer; count?: number } = {}): Buffer {
  const pushes: Buffer[] = [];
  for (let i = 0; i < (o.count ?? 13); i++) {
    if (i === 3) pushes.push(o.amountIn ?? Buffer.from([0x01, 0x05]));
    else if (i === 6) pushes.push(push(o.com ?? Buffer.alloc(20, 1)));
    else if (i === 12) pushes.push(o.method ?? Buffer.from([0x00]));
    else pushes.push(Buffer.from([0x00]));
  }
  return Buffer.concat(pushes);
}
const k42 = new PrivateKey(42);
const funding = new Transaction();
funding.addInput({ sourceTXID: "11".repeat(32), sourceOutputIndex: 0, unlockingScript: UnlockingScript.fromHex("51"), sequence: 0xffffffff });
funding.addOutput({ lockingScript: new P2PKH().lock(k42.toPublicKey().toHash()), satoshis: 1000 });
function swapOf(unlock: Buffer, lock: Buffer, o: { noInputs?: boolean; noOutputs?: boolean } = {}): Transaction {
  const t = new Transaction();
  if (!o.noInputs) {
    t.addInput({ sourceTXID: "22".repeat(32), sourceOutputIndex: 0, unlockingScript: UnlockingScript.fromBinary([...unlock]), sequence: 0xffffffff });
    t.addInput({ sourceTXID: funding.id("hex"), sourceOutputIndex: 0, unlockingScript: UnlockingScript.fromHex("51"), sequence: 0xffffffff });
  }
  if (!o.noOutputs) t.addOutput({ lockingScript: LockingScript.fromBinary([...lock]), satoshis: 1 });
  return t;
}
const swap = swapOf(swapCall(), poolLock());
const swapRaw = Uint8Array.from(swap.toBinary());
const T = swap.id("hex");
const F = funding.id("hex");
const fundingRaw = Uint8Array.from(funding.toBinary());

// ---------------------------------------------------------------- BEEF bytes, hand-laid (the order on the wire is ours)

const varint = (n: number) => n < 0xfd ? Buffer.from([n]) : Buffer.from([0xfd, n & 0xff, n >> 8]);
/** A BEEF V2: the bumps, then each entry as given (raw, raw + bump index, or txid only), in this order. */
function beefV2(bumps: Uint8Array[], entries: Array<{ raw?: Uint8Array; bump?: number; txid?: string }>, atomic?: string): Uint8Array {
  const parts: Buffer[] = [];
  if (atomic) parts.push(Buffer.from([1, 1, 1, 1]), Buffer.from(atomic, "hex").reverse());
  parts.push(Buffer.from([0x02, 0x00, 0xbe, 0xef]), varint(bumps.length), ...bumps.map((b) => Buffer.from(b)), varint(entries.length));
  for (const e of entries) {
    if (e.txid) parts.push(Buffer.from([2]), Buffer.from(e.txid, "hex").reverse());
    else if (e.bump !== undefined) parts.push(Buffer.from([1]), varint(e.bump), Buffer.from(e.raw!));
    else parts.push(Buffer.from([0]), Buffer.from(e.raw!));
  }
  return Uint8Array.from(Buffer.concat(parts));
}
const bumpOf = (txid: string, height = 100) => Uint8Array.from(new MerklePath(height, [[{ offset: 0, hash: txid, txid: true }]]).toBinary());
/** A chain of transactions: each spends the previous one's output 0 (the first spends `from`). */
function chain(n: number, from: string, salt: number): Transaction[] {
  const out: Transaction[] = [];
  let prev = from;
  for (let i = 0; i < n; i++) {
    const t = new Transaction();
    t.addInput({ sourceTXID: prev, sourceOutputIndex: 0, unlockingScript: UnlockingScript.fromHex("51"), sequence: 0xffffffff });
    t.addOutput({ lockingScript: LockingScript.fromHex(`6a${(salt * 16 + i).toString(16).padStart(2, "0")}`), satoshis: 1 });
    out.push(t);
    prev = t.id("hex");
  }
  return out;
}
const raw = (t: Transaction) => Uint8Array.from(t.toBinary());

// The beef vectors: Beef.fromBinary then sortTxs (the relay's walk), or a refusal.
const root = chain(1, "aa".repeat(32), 1)[0]!; // a mined root
const kids = chain(3, root.id("hex"), 2); // unmined, root → k0 → k1 → k2
const orphan = chain(1, "cc".repeat(32), 3)[0]!; // its parent nowhere
const offOrphan = chain(1, orphan.id("hex"), 4)[0]!; // depends on the orphan
const known = chain(1, "dd".repeat(32), 5)[0]!; // its txid only
const onKnown = chain(1, known.id("hex"), 6)[0]!;
const twoLeaves = (a: string, b: string) => Uint8Array.from(new MerklePath(7, [[{ offset: 0, hash: a, txid: true }, { offset: 1, hash: b }]]).toBinary());
const badBump = Uint8Array.from(new MerklePath(7, [[{ offset: 0, hash: root.id("hex"), txid: true }], [{ offset: 1, hash: "ee".repeat(32) }]], false, false).toBinary().map((x, i, a) => i === a.length - 1 ? x ^ 1 : x));
const beefs: Array<{ name: string; beef: Uint8Array }> = [
  { name: "the funding raw (its input nowhere)", beef: (() => { const b = new Beef(); b.mergeRawTx(funding.toBinary()); return Uint8Array.from(b.toBinary()); })() },
  { name: "children before parents, a proven root last", beef: beefV2([bumpOf(root.id("hex"))], [{ raw: raw(kids[2]!) }, { raw: raw(kids[0]!) }, { raw: raw(kids[1]!) }, { raw: raw(root), bump: 0 }]) },
  { name: "an orphan, its child, a txid-only parent and its child, a chain", beef: beefV2([bumpOf(root.id("hex"))], [{ raw: raw(offOrphan) }, { raw: raw(onKnown) }, { raw: raw(kids[1]!) }, { raw: raw(orphan) }, { txid: known.id("hex") }, { raw: raw(root), bump: 0 }, { raw: raw(kids[0]!) }]) },
  { name: "atomic, two-leaf bump", beef: beefV2([twoLeaves(root.id("hex"), "ef".repeat(32))], [{ raw: raw(root), bump: 0 }, { raw: raw(kids[0]!) }], kids[0]!.id("hex")) },
  { name: "V1 (the wallet's)", beef: (() => { const b = new Beef(1 as never); b.version = 4022206465; b.mergeBump(new MerklePath(100, [[{ offset: 0, hash: root.id("hex"), txid: true }]])); b.mergeRawTx(root.toBinary(), 0); b.mergeRawTx(kids[0]!.toBinary()); return Uint8Array.from(b.toBinary()); })() },
  { name: "trailing bytes (fromBinary reads the first BEEF)", beef: Uint8Array.from([...beefV2([], [{ raw: raw(kids[0]!) }]), 1, 2, 3]) },
  { name: "a bump whose leaves do not meet (mismatched roots)", beef: beefV2([badBump], [{ raw: raw(root), bump: 0 }, { raw: raw(kids[0]!) }]) },
  { name: "a bump missing a sibling", beef: beefV2([Uint8Array.from(new MerklePath(7, [[{ offset: 0, hash: root.id("hex"), txid: true }], [{ offset: 1, hash: "ee".repeat(32) }]], false, false).toBinary())], [{ raw: raw(kids[0]!) }]) },
  { name: "not a BEEF", beef: unhex("0100000000") },
  { name: "a non-canonical varint", beef: Uint8Array.from([0x02, 0x00, 0xbe, 0xef, 0xfd, 0x01, 0x00]) },
  { name: "cut short", beef: beefV2([], [{ raw: raw(kids[0]!) }]).subarray(0, 30) },
];
const beefVectors = beefs.map(({ name, beef }) => {
  try {
    const b = Beef.fromBinary(Array.from(beef));
    b.sortTxs();
    return { name, beef: hex(beef), order: b.txs.map((t) => ({ txid: t.txid, txidOnly: t.isTxidOnly, ...(t.bumpIndex !== undefined ? { bump: t.bumpIndex } : {}) })) };
  } catch (e) {
    return { name, beef: hex(beef), error: (e as Error).message };
  }
});

// ---------------------------------------------------------------- the pure functions

const swapIdVectors = [[], [0x01, 0x00], [...Buffer.alloc(300, 0x5a)], [...swapRaw]].map((b) => ({ swap: hex(b), id: hex(swapIdOf(b)) }));

const scripts: Array<{ name: string; script: Buffer }> = [
  { name: "the call", script: swapCall() },
  { name: "amountIn 9 bytes, the 9th 0", script: swapCall({ amountIn: Buffer.from([0x09, 1, 2, 3, 4, 5, 6, 7, 0xff, 0]) }) },
  { name: "amountIn 9 bytes, the 9th not 0", script: swapCall({ amountIn: Buffer.from([0x09, 1, 2, 3, 4, 5, 6, 7, 0x7f, 1]) }) },
  { name: "amountIn negative", script: swapCall({ amountIn: Buffer.from([0x01, 0x85]) }) },
  { name: "amountIn OP_16", script: swapCall({ amountIn: Buffer.from([0x60]) }) },
  { name: "amountIn non-minimal", script: swapCall({ amountIn: Buffer.from([0x02, 0x05, 0x00]) }) },
  { name: "amountIn by PUSHDATA1", script: swapCall({ amountIn: Buffer.from([0x4c, 0x01, 0x05]) }) },
  { name: "method 1", script: swapCall({ method: Buffer.from([0x51]) }) },
  { name: "method 0 non-minimal", script: swapCall({ method: Buffer.from([0x01, 0x00]) }) },
  { name: "method -0", script: swapCall({ method: Buffer.from([0x01, 0x80]) }) },
  { name: "12 pushes", script: swapCall({ count: 12 }) },
  { name: "commissionPkh 19 bytes", script: swapCall({ com: Buffer.alloc(19, 1) }) },
  { name: "commissionPkh by PUSHDATA2", script: Buffer.concat([swapCall().subarray(0, 6), Buffer.from([0x4d, 20, 0]), Buffer.alloc(20, 3), swapCall().subarray(6 + 21)]) },
  { name: "an opcode", script: Buffer.concat([swapCall().subarray(0, -1), Buffer.from([0x76])]) },
  { name: "a push cut short", script: Buffer.from([0x05, 1, 2]) },
  { name: "PUSHDATA4 cut short", script: Buffer.from([0x4e, 1, 0]) },
  { name: "empty", script: Buffer.alloc(0) },
];
const one = Buffer.from([0x01, 0x19]);
const locks: Array<{ name: string; script: Buffer }> = [
  { name: "the pool, fees 0", script: poolLock() },
  { name: "the pool, fees 30/5/25", script: poolLock({ fees: [Buffer.from([0x01, 30]), Buffer.from([0x55]), one] }) },
  { name: "with a payload", script: poolLock({ payload: true, fees: [Buffer.from([0x00]), Buffer.from([0x00]), Buffer.from([0x02, 0x10, 0x27])] }) },
  { name: "commission negative", script: poolLock({ fees: [Buffer.from([0]), Buffer.from([0]), Buffer.from([0x4f])] }) },
  { name: "commission non-minimal", script: poolLock({ fees: [Buffer.from([0]), Buffer.from([0]), Buffer.from([0x02, 0x19, 0x00])] }) },
  { name: "a trailing byte", script: Buffer.concat([poolLock(), Buffer.from([0x00])]) },
  { name: "the tail cut", script: poolLock().subarray(0, -1) },
  { name: "no 1Color prefix", script: poolLock().subarray(38) },
  { name: "a P2PKH", script: Buffer.from(new P2PKH().lock(k42.toPublicKey().toHash()).toBinary()) },
  { name: "empty", script: Buffer.alloc(0) },
];
const big = (v: bigint) => v.toString();
const callVectors = scripts.map(({ name, script }) => { const c = swapCallOf(Uint8Array.from(script)); return { name, script: hex(script), call: c ? { amountIn: big(c.amountIn), commissionPkh: hex(c.commissionPkh) } : null }; });
const feeVectors = locks.map(({ name, script }) => { const f = poolFeesOf(Uint8Array.from(script)); return { name, script: hex(script), fees: f ? { lp: big(f.lpFeeBps), validator: big(f.validatorFeeBps), commission: big(f.commissionBps) } : null }; });

const ours = Uint8Array.from(Hash.hash160(Utils.toArray((await tokenWallet.getPublicKey({ protocolID: [1, "amm commission"], keyID: POOL, counterparty: "anyone", forSelf: true })).publicKey, "hex")));
const comBps = [Buffer.from([0]), Buffer.from([0]), one] as [Buffer, Buffer, Buffer];
const ruleTxs: Array<{ name: string; tx: Transaction; ours: Uint8Array }> = [
  { name: "fees 0: passes", tx: swap, ours },
  { name: "commission 25, paid to another key", tx: swapOf(swapCall(), poolLock({ fees: comBps })), ours },
  { name: "commission 25, paid to ours", tx: swapOf(swapCall({ com: Buffer.from(ours) }), poolLock({ fees: comBps })), ours },
  { name: "commission 25, amountIn 0: no fee, passes", tx: swapOf(swapCall({ amountIn: Buffer.from([0x00]) }), poolLock({ fees: comBps })), ours },
  { name: "commission negative", tx: swapOf(swapCall(), poolLock({ fees: [Buffer.from([0]), Buffer.from([0]), Buffer.from([0x4f])] })), ours },
  { name: "input 0 not a call", tx: swapOf(Buffer.from([0x51]), poolLock()), ours },
  { name: "output 0 not the pool", tx: swapOf(swapCall(), Buffer.from([0x6a])), ours },
  { name: "no outputs", tx: swapOf(swapCall(), poolLock(), { noOutputs: true }), ours },
];
const ruleVectors = ruleTxs.map(({ name, tx, ours }) => ({ name, swap: hex(tx.toBinary()), ours: hex(ours), refused: commissionRule(tx, ours) }));

const pkhVectors = [
  { identityKey: TOKEN_KEY.toPublicKey().toString(), keyID: POOL },
  { identityKey: PrivateKey.fromHex("7f".repeat(32)).toPublicKey().toString(), keyID: `${"de".repeat(32)}_7` },
].map((v) => ({ ...v, pkh: hex(commissionPkhFor(v.identityKey, v.keyID)) }));

const txs: Array<{ name: string; raw: Uint8Array }> = [
  { name: "the swap", raw: swapRaw },
  { name: "cut short", raw: swapRaw.subarray(0, 50) },
  { name: "a trailing byte", raw: Uint8Array.from([...swapRaw, 0]) },
  { name: "empty", raw: new Uint8Array() },
  { name: "a non-canonical input count", raw: unhex("01000000fd0100") },
  { name: "satoshis past 2^53", raw: unhex("0100000000010000000000002000000000000000") },
];
const txVectors = txs.map(({ name, raw }) => { try { const t = Transaction.fromBinary(Array.from(raw)); return { name, raw: hex(raw), txid: t.id("hex"), roundTrips: hex(t.toBinary()) === hex(raw) }; } catch (e) { return { name, raw: hex(raw), error: (e as Error).message }; } });

// ---------------------------------------------------------------- Relay.swap over a stub host (relay.test.ts's host())

type Ans = { status: number; type: string; body: string /* hex */ } | { error: string };
interface Scenario {
  name: string;
  token?: string;
  body: Uint8Array;
  local?: boolean;
  answers?: Ans[];
  holdsHere?: Record<string, unknown>;
  holdsStatus?: number;
  taken?: { taken: true } | { taken: false; reason: string } | { gone: true };
  submit?: { verdict: string; reason?: string; code?: string };
  wallet?: "fails";
}
const reply = (v: Record<string, unknown>): Ans => ({ status: 200, type: "application/cbor", body: hex(cid.encode(v).bytes) });
const json = (status: number, v: unknown): Ans => ({ status, type: "application/json", body: hex(new TextEncoder().encode(JSON.stringify(v))) });
const problemAns = (status: number, code: string, description: string) => json(status, { status: "error", code, description });
const err = (m: string): Ans => ({ error: m });
const req = (o: { funding?: unknown; swap?: unknown; pool?: unknown; validator?: unknown; peerId?: unknown; extra?: Record<string, unknown> } = {}) => new TextEncoder().encode(JSON.stringify({
  ...(o.extra ?? {}),
  funding: o.funding === undefined ? b64(fundingRaw) : o.funding,
  swap: o.swap === undefined ? b64(swapRaw) : o.swap,
  pool: o.pool === undefined ? POOL : o.pool,
  validator: o.validator === undefined ? b64(VALIDATOR) : o.validator,
  peerId: o.peerId === undefined ? "QmPeerV" : o.peerId,
}));
const text = (s: string) => new TextEncoder().encode(s);
const fundingBeef = (() => { const b = new Beef(); b.mergeRawTx(funding.toBinary()); return Uint8Array.from(b.toBinary()); })();
const accepted = { ok: true, tx: swapRaw, txid: T, beef: Uint8Array.from([1, 2, 3]) };
const heldF = { [F]: { txid: F, via: "admitted", beef: "beef01" } };
const richReply = { ok: false, reason: "pool_spent", detail: "the pool moved: \"quoted\"   é", pool: { outpoint: `${"cd".repeat(32)}_0`, reserve: 2n ** 60n, neg: -5, f: 1.5, link: cid.encode({ a: 1 }).cid, nested: [1, "a", Uint8Array.from([0xff, 0xfe]), null, true] }, "10": true, "2": null, zz: [], beef: Uint8Array.from([9]) };
const scenarios: Scenario[] = [
  // relay.test.ts, case for case
  { name: "T1 the request (unsigned, plain HTTP to the peer)", body: req(), answers: [reply({ ok: false, reason: "pool_spent" })] },
  { name: "T3 accepted, held until taken, the hold before the take-in", body: req(), answers: [reply(accepted)], taken: { taken: true } },
  { name: "T4 Arcade refuses as invalid → rejected", body: req(), answers: [reply({ ok: true, tx: swapRaw, txid: T, beef: Uint8Array.from([1]) })], taken: { taken: false, reason: "fee is too low" } },
  { name: "T5 a refusal answered at once, its BEEF taken in", body: req(), answers: [reply({ ok: false, reason: "pool_spent", beef: Uint8Array.from([1]) })] },
  { name: "T6 the local validator by dispatch", body: req(), local: true, answers: [reply({ ok: true, tx: swapRaw, txid: T, beef: Uint8Array.from([1]) })] },
  { name: "T7 Q4 lost answer → outcome 200, nothing resent", body: req(), answers: [err("the stream closed without an answer: reset"), reply(accepted)], taken: { taken: true } },
  { name: "T8 Q4 never reached → outcome 404 → the same request once more", body: req(), answers: [err("the write failed: reset"), problemAns(404, "ERR_NOT_FOUND", "unknown"), reply({ ok: false, reason: "pool_spent" })] },
  { name: "T9a unknown twice → unreachable after one resend", body: req(), answers: [err("the stream closed without an answer"), problemAns(404, "ERR_NOT_FOUND", "unknown"), err("the stream closed without an answer"), problemAns(404, "ERR_NOT_FOUND", "unknown")] },
  { name: "T9b the validator's host gone → unreachable at once", body: req(), answers: [err("the dial was refused: connect ECONNREFUSED"), err("the dial was refused: connect ECONNREFUSED")] },
  { name: "T10 a door refusal (400 ERR_BEEF) → unreachable with the reason, nothing read", body: req(), answers: [problemAns(400, "ERR_BEEF", "the funding does not validate")] },
  { name: "T11 staged: delivered to the validator's /submit, held there, then the swap", body: req({ funding: b64(fundingBeef) }), holdsHere: heldF, answers: [json(200, {}), json(200, { [`tm_color_${TOKEN}`]: { outputsToAdmit: [0] } }), json(200, { txid: F, via: "admitted" }), reply({ ok: false, reason: "pool_spent" })] },
  { name: "T12 staged: refused there → staged_refused, no swap", body: req({ funding: b64(fundingBeef) }), holdsHere: heldF, answers: [json(200, {}), json(409, { status: "error", code: "ERR_SPENT", description: "an input is spent by a held transaction" })] },
  { name: "T13a staged: held there already → nothing submitted", body: req({ funding: b64(fundingBeef) }), holdsHere: { [F]: { txid: F, via: "admitted", beef: "00" } }, answers: [json(200, { txid: F, via: "admitted" }), reply({ ok: false, reason: "pool_spent" })] },
  { name: "T13b staged: sats only (not held here) → never asked", body: req({ funding: b64(fundingBeef) }), answers: [reply({ ok: false, reason: "pool_spent" })] },
  { name: "T14a staged: the validator's node gone while asking → unreachable", body: req({ funding: b64(fundingBeef) }), holdsHere: { [F]: { txid: F, via: "admitted", beef: "00" } }, answers: [err("the dial was refused: ECONNREFUSED")] },
  { name: "T14b staged: a validator on THIS node → nothing asked", body: req({ funding: b64(fundingBeef) }), local: true, holdsHere: { [F]: { txid: F, via: "admitted", beef: "00" } }, answers: [reply({ ok: false, reason: "pool_spent" })] },
  // the page's body, refused
  { name: "B1 no such token here", token: `${"ac".repeat(32)}_0`, body: req() },
  { name: "B2 not a token id", token: "swap", body: req() },
  { name: "B3 not JSON", body: text("{funding") },
  { name: "B4 JSON, not an object (an array)", body: text("[1,2]") },
  { name: "B5 JSON null", body: text("null") },
  { name: "B6 a key not in the shape (an index key first)", body: req({ extra: { zz: 1, "5": 2 } }) },
  { name: "B7 funding missing", body: text(JSON.stringify({ swap: b64(swapRaw), pool: POOL, validator: b64(VALIDATOR), peerId: "QmPeerV" })) },
  { name: "B8 funding not base64", body: req({ funding: { "/": { bytes: "@@" } } }) },
  { name: "B9 funding one character (Node decodes nothing)", body: req({ funding: { "/": { bytes: "Q" } } }) },
  { name: "B10 swap a string", body: req({ swap: "00" }) },
  { name: "B11 pool not an outpoint", body: req({ pool: `${"22".repeat(32)}_01` }) },
  { name: "B12 pool a number", body: req({ pool: 5 }) },
  { name: "B13 validator 32 bytes", body: req({ validator: b64(VALIDATOR.slice(1)) }) },
  { name: "B14 validator not compressed", body: req({ validator: b64([4, ...VALIDATOR.slice(1)]) }) },
  { name: "B15 peerId empty", body: req({ peerId: "" }) },
  { name: "B16 swap cut short", body: req({ swap: b64(swapRaw.subarray(0, 50)) }) },
  { name: "B17 swap with a trailing byte", body: req({ swap: b64([...swapRaw, 0]) }) },
  { name: "B18 swap with no inputs → the commission key's 503", body: req({ swap: b64(swapOf(swapCall(), poolLock(), { noInputs: true }).toBinary()) }) },
  { name: "B19 the wallet fails → 503", body: req(), wallet: "fails" },
  { name: "B20 padded base64, a BOM and spaces", body: Uint8Array.from([0xef, 0xbb, 0xbf, ...text(`  ${JSON.stringify({ funding: { "/": { bytes: Buffer.from(fundingRaw).toString("base64") } }, swap: b64(swapRaw), pool: POOL, validator: b64(VALIDATOR), peerId: "QmPeerV" })}\n`)]), answers: [reply({ ok: false, reason: "pool_spent" })] },
  // the commission rule
  { name: "C1 commission paid to another key → commission_missing, nothing relayed", body: req({ swap: b64(ruleTxs[1]!.tx.toBinary()) }) },
  { name: "C2 commission paid to ours → relayed", body: req({ swap: b64(ruleTxs[2]!.tx.toBinary()) }), answers: [reply({ ok: false, reason: "pool_spent" })] },
  { name: "C3 input 0 not a call", body: req({ swap: b64(ruleTxs[5]!.tx.toBinary()) }) },
  { name: "C4 output 0 not the pool", body: req({ swap: b64(ruleTxs[6]!.tx.toBinary()) }) },
  // the validator's answers
  { name: "R1 a reply of every kind (DAG-JSON: keys, bytes, a link, big and negative ints, a float)", body: req(), answers: [reply(richReply)] },
  { name: "R2 200 but not dag-cbor → unreachable, no ok", body: req(), answers: [{ status: 200, type: "application/json", body: hex(text("{\"ok\":true}")) }] },
  { name: "R3 200 dag-cbor without ok", body: req(), answers: [reply({ ok: "yes" })] },
  { name: "R4 500 not JSON", body: req(), answers: [{ status: 500, type: "text/plain", body: hex(text("boom")) }] },
  { name: "R5 503 JSON with a code and no description", body: req(), answers: [json(503, { status: "error", code: "ERR_UNAVAILABLE" })] },
  { name: "R6 lost, then the outcome read refused (500)", body: req(), answers: [err("socket hang up"), problemAns(500, "ERR_INTERNAL", "x")] },
  { name: "R7 lost, then the outcome read lost too", body: req(), answers: [err("socket hang up"), err("connection reset")] },
  { name: "R8 lost, 404, then answered refused at the door", body: req(), answers: [err("socket hang up"), problemAns(404, "ERR_NOT_FOUND", "unknown"), problemAns(400, "ERR_BEEF", "x")] },
  { name: "R9 the take-in refused (logged), the page answered", body: req(), answers: [reply({ ok: false, reason: "pool_spent", beef: Uint8Array.from([1]) })], submit: { verdict: "reject", reason: "bad beef", code: "ERR_BEEF" } },
  { name: "R10 the take-in judged already (not logged)", body: req(), answers: [reply({ ok: false, reason: "pool_spent", beef: Uint8Array.from([1]) })], submit: { verdict: "reject", reason: "judged", code: "ERR_JUDGED" } },
  { name: "R11 the page gone while held", body: req(), answers: [reply(accepted)], taken: { gone: true } },
  { name: "R12 accepted with no beef: no hold, answered as it is", body: req(), answers: [reply({ ok: true, tx: swapRaw, txid: T })] },
  { name: "R13 a reply whose tx is not a transaction: taken in, no hold", body: req(), answers: [reply({ ok: true, tx: Uint8Array.from([1, 2]), txid: "x", beef: Uint8Array.from([1]) })] },
  { name: "R14 local: a door refusal", body: req(), local: true, answers: [problemAns(400, "ERR_BEEF", "the funding does not validate")] },
  { name: "R15 local: lost, outcome 404, resent, answered", body: req(), local: true, answers: [err("the write failed"), problemAns(404, "ERR_NOT_FOUND", "unknown"), reply({ ok: false, reason: "pool_spent" })] },
  // staged, more
  { name: "S1 staged: a chain, children first on the wire, the proven root skipped; the middle one held there", body: req({ funding: b64(beefV2([bumpOf(root.id("hex"))], [{ raw: raw(kids[2]!) }, { raw: raw(kids[0]!) }, { raw: raw(kids[1]!) }, { raw: raw(root), bump: 0 }])) }), holdsHere: Object.fromEntries(kids.map((k, i) => [k.id("hex"), { txid: k.id("hex"), via: "admitted", beef: `0${i}` }])), answers: [json(200, {}), json(200, {}), json(200, { txid: kids[0]!.id("hex") }), json(200, { txid: kids[1]!.id("hex") }), json(200, {}), json(409, { status: "error", code: "ERR_JUDGED", description: "judged" }), json(200, { txid: kids[2]!.id("hex") }), reply({ ok: false, reason: "pool_spent" })] },
  { name: "S2 staged: held here without a BEEF → staged_refused", body: req({ funding: b64(fundingBeef) }), holdsHere: { [F]: { txid: F, via: "admitted" } }, answers: [json(200, {})] },
  { name: "S3 staged: submitted, then not held there → staged_refused", body: req({ funding: b64(fundingBeef) }), holdsHere: heldF, answers: [json(200, {}), json(200, {}), json(200, {})] },
  { name: "S4 staged: the holds read answers 500", body: req({ funding: b64(fundingBeef) }), holdsHere: heldF, answers: [json(500, {})] },
  { name: "S5 staged: the holds read answers no JSON", body: req({ funding: b64(fundingBeef) }), holdsHere: heldF, answers: [{ status: 200, type: "text/plain", body: hex(text("nope")) }] },
  { name: "S6 staged: the submit lost", body: req({ funding: b64(fundingBeef) }), holdsHere: heldF, answers: [json(200, {}), err("connection reset")] },
  { name: "S7 staged: a refusal with no code", body: req({ funding: b64(fundingBeef) }), holdsHere: heldF, answers: [json(200, {}), { status: 422, type: "text/plain", body: hex(text("no")) }] },
  { name: "S8 staged: the funding not a BEEF → the swap sent", body: req(), holdsHere: heldF, answers: [reply({ ok: false, reason: "pool_spent" })] },
  { name: "S9 staged: the holds read here answers 404 → not held", body: req({ funding: b64(fundingBeef) }), holdsHere: heldF, holdsStatus: 404, answers: [reply({ ok: false, reason: "pool_spent" })] },
  { name: "S10 staged: a bump that does not validate → the BEEF unread, the swap sent", body: req({ funding: b64(beefV2([badBump], [{ raw: raw(root), bump: 0 }, { raw: raw(kids[0]!) }])) }), holdsHere: { [kids[0]!.id("hex")]: { txid: kids[0]!.id("hex"), beef: "00" } }, answers: [reply({ ok: false, reason: "pool_spent" })] },
];

async function run(s: Scenario) {
  const calls: string[] = [];
  const sent: Array<{ method: string; path: string; headers: Record<string, string>; body?: string }> = [];
  const logs: string[] = [];
  const answers = [...(s.answers ?? [])];
  const next = (q: { method: string; path: string; headers: Record<string, string>; body?: Uint8Array }) => {
    sent.push({ method: q.method, path: q.path, headers: q.headers, ...(q.body?.length ? { body: hex(q.body) } : {}) });
    const a = answers.shift();
    if (!a) throw new Error("the stub has no answer left");
    if ("error" in a) throw new Error(a.error);
    return { status: a.status, type: a.type, body: unhex(a.body) };
  };
  const router = {
    o: { db: { get: (h: string) => (h === TOKEN ? { status: "enabled" } : undefined) } },
    origin: () => "http://127.0.0.1:1",
    dispatch: async (q: { method: string; url: string; headers: Record<string, string>; body: Uint8Array }) => {
      const u = new URL(q.url);
      if (u.pathname === `/@${TOKEN}/amm/holds` && !s.local) {
        calls.push(`local ${q.method} ${u.pathname}${u.search}`);
        const t = u.searchParams.get("txid") ?? "";
        return { status: s.holdsStatus ?? 200, headers: {}, body: new TextEncoder().encode(JSON.stringify(s.holdsHere?.[t] ?? {})) };
      }
      calls.push(`dispatch ${q.method} ${u.pathname}${u.search}`);
      const a = next({ method: q.method, path: `${u.pathname}${u.search}`, headers: q.headers, ...(q.body.length ? { body: q.body } : {}) });
      return { status: a.status, headers: { "content-type": a.type }, body: a.body };
    },
    hydrate: async () => { if (s.wallet === "fails") throw new Error("the instance is not loaded"); return { wallet: tokenWallet }; },
    p2p: {
      peerId: () => (s.local ? "QmPeerV" : "QmPeerX"),
      fetch: async (h: string, peer: string, path: string, init: { method?: string; headers?: Record<string, string>; body?: Uint8Array }) => {
        calls.push(`fetch ${h} ${peer} ${init.method ?? "GET"} ${path}`);
        const a = next({ method: init.method ?? "GET", path, headers: init.headers ?? {}, ...(init.body ? { body: init.body } : {}) });
        return { status: a.status, headers: { get: (k: string) => (k.toLowerCase() === "content-type" ? a.type : null) }, arrayBuffer: async () => a.body.slice().buffer };
      },
    },
    submitBeef: async (h: string, path: string, beef: Uint8Array) => { calls.push(`takeIn ${h} ${path} ${hex(beef)}`); return s.submit ?? { verdict: "accept" }; },
    broadcastTaken: (h: string, txid: string) => { calls.push(`hold ${h} ${txid}`); return Promise.resolve(s.taken ?? { taken: true }); },
  };
  const relay = new Relay({ router: router as never, sk: { cid } as never, log: (l) => logs.push(l) });
  const r = await relay.swap(s.token ?? TOKEN, s.body);
  return { name: s.name, token: s.token ?? TOKEN, body: hex(s.body), local: !!s.local, answers: s.answers ?? [], holdsHere: s.holdsHere ?? {}, holdsStatus: s.holdsStatus ?? 200, taken: s.taken ?? { taken: true }, submit: s.submit ?? { verdict: "accept" }, walletFails: s.wallet === "fails",
    out: { status: r.status, headers: r.headers, body: new TextDecoder().decode(r.body) }, sent, calls, logs };
}
const relayVectors = [];
for (const s of scenarios) relayVectors.push(await run(s));

const out = {
  note: "host/relay.ts and @bsv/sdk 2.8.11 as the TypeScript host runs them (host-go/fixtures/relay-vectors.ts)",
  tokenKey: TOKEN_KEY.toHex(),
  swapId: swapIdVectors, calls: callVectors, fees: feeVectors, rule: ruleVectors, pkh: pkhVectors, txs: txVectors, beefs: beefVectors,
  dagJson: [{ cbor: hex(cid.encode(richReply).bytes), json: toDagJson(cid.decode(cid.encode(richReply).bytes)) }],
  relay: relayVectors,
};
writeFileSync(join(OX_ROOT, "host-go", "testdata", "relay-vectors.json"), `${JSON.stringify(out, null, 1)}\n`);
console.log(`relay-vectors.json: ${relayVectors.length} relay scenarios, ${beefVectors.length} BEEFs, ${callVectors.length + feeVectors.length + ruleVectors.length} script vectors`);
