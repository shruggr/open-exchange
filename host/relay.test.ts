// The swap relay against a stub host (skein next, plan-ox-port PX4). The answer (0.23.0, rule 10): a relayed reply
// carrying a signed transaction is answered once THIS host's broadcast of it is taken by Arcade (Router.broadcastTaken,
// held before the take-in); refused by Arcade as invalid, the page gets {ok: false, reason: "rejected", detail}; a
// refusal (no transaction) is answered at once after its BEEF is taken in; the local validator's reply (held in skein's
// p2pInbound) as it is. The request (Q1): a signed request to /@<tokenId>/amm/validator/swap, body dag-cbor {funding,
// swap, pool}, nonce nonceOf(swap), on /skein/request/1.0.0; the validator's BEEF delivered to /amm/sync. A lost answer
// (Q4): READ by the outcome row — 200: the reply, nothing sent again; 404: sent once more; the host gone: unreachable.
import { test } from "node:test";
import assert from "node:assert/strict";
import { P2PKH, PrivateKey, Transaction, UnlockingScript, LockingScript } from "@bsv/sdk";
import { POOL_SLOTS, POOL_TEMPLATE_HEX, PARAM_ASSET_ID } from "./pool-code.ts";
import { nonceOf, Relay } from "./relay.ts";
import { skein } from "./skein.ts";

const cid = await skein<typeof import("@dcasegr/skein/dist/runtime/cid.js")>("src/runtime/cid.ts");
const raw = await skein<typeof import("@dcasegr/skein/dist/client/raw.js")>("src/client/raw.ts");
const REQUEST_PROTOCOL = "/skein/request/1.0.0";
const enc = (v: unknown) => cid.encode(v).bytes;
const dec = (b: Uint8Array) => cid.decode(b) as Record<string, any>;

type Taken = { taken: true } | { taken: false; reason: string } | { gone: true };
const TOKEN = `${"ab".repeat(32)}_0`;
const b64 = (b: Uint8Array) => ({ "/": { bytes: Buffer.from(b).toString("base64").replace(/=+$/, "") } });

/** A pool continuation (1Color prefix + the Pool code, every fee 0) and a Swap call's 13 pushes: the commission rule passes. */
function swapTx(): { swap: Transaction; funding: Transaction } {
  const tpl = Buffer.from(POOL_TEMPLATE_HEX, "hex");
  const parts: Buffer[] = [Buffer.from([0x20]), Buffer.alloc(32, 7), Buffer.from([0x01, 0x05, 0x6d])];
  let at = 0;
  for (const s of POOL_SLOTS) {
    parts.push(tpl.subarray(at, s.offset));
    parts.push(s.param === PARAM_ASSET_ID ? Buffer.concat([Buffer.from([0x20]), Buffer.alloc(32, 9)]) : Buffer.from([0x00]));
    at = s.offset + 1;
  }
  parts.push(tpl.subarray(at));
  const pushes: Buffer[] = [];
  for (let i = 0; i < 13; i++) {
    if (i === 3) pushes.push(Buffer.from([0x01, 0x05]));
    else if (i === 6) pushes.push(Buffer.concat([Buffer.from([0x14]), Buffer.alloc(20, 1)]));
    else pushes.push(Buffer.from([0x00]));
  }
  const k = new PrivateKey(42);
  const funding = new Transaction();
  funding.addInput({ sourceTXID: "11".repeat(32), sourceOutputIndex: 0, unlockingScript: UnlockingScript.fromHex("51"), sequence: 0xffffffff });
  funding.addOutput({ lockingScript: new P2PKH().lock(k.toPublicKey().toHash()), satoshis: 1000 });
  const swap = new Transaction();
  swap.addInput({ sourceTXID: "22".repeat(32), sourceOutputIndex: 0, unlockingScript: UnlockingScript.fromBinary([...Buffer.concat(pushes)]), sequence: 0xffffffff });
  swap.addInput({ sourceTXID: funding.id("hex"), sourceOutputIndex: 0, unlockingScript: UnlockingScript.fromHex("51"), sequence: 0xffffffff });
  swap.addOutput({ lockingScript: LockingScript.fromBinary([...Buffer.concat(parts)]), satoshis: 1 });
  return { swap, funding };
}

/** An answer frame as skein's host writes it: dag-cbor {status, type, body}. */
const frameOf = (status: number, body: Uint8Array, type = "application/cbor") => enc({ status, type, body });
const replyFrame = (reply: Record<string, unknown>) => frameOf(200, enc(reply));
const problemFrame = (status: number, code: string, description: string) => frameOf(status, new TextEncoder().encode(JSON.stringify({ status: "error", code, description })), "application/json");

/**
 * A stub host: each call to the validator's node (a peer's stream, or this node's inbound frame) answered by `answers`
 * in turn (a frame, or an Error thrown: the stream broke); every frame sent recorded; the take-in recorded; the hold on
 * this host's broadcast controlled.
 */
function host(answers: Array<Uint8Array | Error>, o: { local?: boolean } = {}) {
  const calls: string[] = [];
  const sent: Array<Record<string, any>> = [];
  let release: ((t: Taken) => void) | undefined;
  const next = (body: Uint8Array) => {
    sent.push(dec(body));
    const a = answers.shift();
    if (!a) throw new Error("the stub has no answer left");
    if (a instanceof Error) throw a;
    return a;
  };
  const router = {
    o: { db: { get: (h: string) => (h === TOKEN ? { status: "enabled" } : undefined) } },
    hydrate: async () => ({ wallet: { getPublicKey: async () => ({ publicKey: PrivateKey.fromRandom().toPublicKey().toString() }) } }),
    signRequest: async (_h: string, r: { recipient: Uint8Array; payload: unknown; nonce: Uint8Array }) => ({ kind: "request", payload: r.payload, signature: { scheme: "signed", recipient: r.recipient, nonce: r.nonce } }),
    p2p: { peerId: () => (o.local ? "QmPeerV" : "QmPeerX"), call: async (_h: string, _p: string, protocol: string, body: Uint8Array) => { calls.push(`call ${protocol === REQUEST_PROTOCOL}`); return { body: next(body) }; } },
    p2pInbound: async (_h: string, c: { protocol: string; body: Uint8Array }) => { calls.push(`p2pInbound ${c.protocol === REQUEST_PROTOCOL}`); return { verdict: "accept", body: next(c.body) }; },
    submitBeef: async (h: string, path: string) => { calls.push(`takeIn ${h === TOKEN} ${path}`); return { verdict: "accept" }; },
    broadcastTaken: (_h: string, txid: string) => { calls.push(`hold ${txid}`); return new Promise<Taken>((r) => { release = r; }); },
  };
  const sk = { cid, raw, p2p: { REQUEST_PROTOCOL } };
  const relay = new Relay({ router: router as never, sk: sk as never, log: () => {} });
  return { relay, calls, sent, release: (t: Taken) => release!(t), held: () => release !== undefined };
}

function request(swap: Transaction, funding: Transaction): Uint8Array {
  return new TextEncoder().encode(JSON.stringify({
    funding: b64(Uint8Array.from(funding.toBinary())), swap: b64(Uint8Array.from(swap.toBinary())), pool: `${"22".repeat(32)}_0`,
    validator: b64(Uint8Array.from(PrivateKey.fromRandom().toPublicKey().encode(true) as number[])), peerId: "QmPeerV",
  }));
}

const answerOf = (body: Uint8Array) => JSON.parse(new TextDecoder().decode(body)) as Record<string, unknown>;

test("relay: the request (Q1) — signed, POST /@<tokenId>/amm/validator/swap, body dag-cbor {funding, swap, pool}, nonce nonceOf(swap), on /skein/request/1.0.0", async () => {
  const { swap, funding } = swapTx();
  const h = host([replyFrame({ ok: false, reason: "pool_spent" })]);
  await h.relay.swap(TOKEN, request(swap, funding));
  assert.equal(h.sent.length, 1);
  const r = h.sent[0]!;
  assert.equal(r.kind, "request");
  assert.equal(r.payload.method, "POST");
  assert.equal(r.payload.path, `/@${TOKEN}/amm/validator/swap`);
  assert.equal(r.payload.headers["content-type"], "application/cbor");
  assert.deepEqual(Object.keys(dec(r.payload.body)).sort(), ["funding", "pool", "swap"]);
  const body = dec(r.payload.body);
  assert.deepEqual(Buffer.from(body.funding), Buffer.from(funding.toBinary()), "the funding as the page gave it");
  assert.deepEqual(Buffer.from(body.swap), Buffer.from(swap.toBinary()), "the raw unsigned swap, not a BEEF ending in it");
  assert.equal(body.pool, `${"22".repeat(32)}_0`);
  assert.deepEqual(Buffer.from(r.signature.nonce), Buffer.from(nonceOf(swap.toBinary())));
  assert.deepEqual(h.calls, ["call true"], "a reply with no BEEF: nothing taken in");
});

test("relay: a relayed accepted swap is answered once this host's broadcast of it is taken; the hold before the take-in at /amm/sync", async () => {
  const { swap, funding } = swapTx();
  const signed = Uint8Array.from(swap.toBinary());
  const T = swap.id("hex");
  const h = host([replyFrame({ ok: true, tx: signed, txid: T, beef: Uint8Array.from([1, 2, 3]) })]);
  let out: Record<string, unknown> | undefined;
  const p = h.relay.swap(TOKEN, request(swap, funding)).then((r) => { out = answerOf(r.body); });
  for (let i = 0; i < 50 && !h.held(); i++) await new Promise((r) => setTimeout(r, 5));
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(out, undefined, "held: this host's broadcast not taken yet");
  assert.deepEqual(h.calls, ["call true", `hold ${T}`, "takeIn true /amm/sync"], "the hold registered, then the BEEF delivered to this instance's sync row");
  h.release({ taken: true });
  await p;
  assert.equal(out!.ok, true);
  assert.equal(out!.txid, T, "the validator's reply as it is");
});

test("relay: a relayed swap Arcade refuses as invalid → {ok: false, reason: rejected, detail: Arcade's reason}", async () => {
  const { swap, funding } = swapTx();
  const h = host([replyFrame({ ok: true, tx: Uint8Array.from(swap.toBinary()), txid: swap.id("hex"), beef: Uint8Array.from([1]) })]);
  const p = h.relay.swap(TOKEN, request(swap, funding));
  for (let i = 0; i < 50 && !h.held(); i++) await new Promise((r) => setTimeout(r, 5));
  h.release({ taken: false, reason: "fee is too low" });
  assert.deepEqual(answerOf((await p).body), { ok: false, reason: "rejected", detail: "fee is too low" });
});

test("relay: a refusal (no signed transaction: nothing broadcast) is answered at once, its BEEF taken in", async () => {
  const { swap, funding } = swapTx();
  const h = host([replyFrame({ ok: false, reason: "pool_spent", beef: Uint8Array.from([1]) })]);
  const r = answerOf((await h.relay.swap(TOKEN, request(swap, funding))).body);
  assert.equal(r.reason, "pool_spent");
  assert.deepEqual(h.calls, ["call true", "takeIn true /amm/sync"], "no hold");
});

test("relay: the local validator's reply (held already in skein's p2pInbound) is answered as it is: the path without /@, no take-in, no second hold", async () => {
  const { swap, funding } = swapTx();
  const h = host([replyFrame({ ok: true, tx: Uint8Array.from(swap.toBinary()), txid: swap.id("hex"), beef: Uint8Array.from([1]) })], { local: true });
  const r = answerOf((await h.relay.swap(TOKEN, request(swap, funding))).body);
  assert.equal(r.ok, true);
  assert.deepEqual(h.calls, ["p2pInbound true"]);
  assert.equal(h.sent[0]!.payload.path, "/amm/validator/swap");
});

test("relay (Q4): the answer lost after the validator took the request → its outcome READ (200): the reply, nothing sent again", async () => {
  const { swap, funding } = swapTx();
  const T = swap.id("hex");
  const reply = { ok: true, tx: Uint8Array.from(swap.toBinary()), txid: T, beef: Uint8Array.from([1]) };
  const h = host([new Error("the stream closed without an answer: reset"), replyFrame(reply)]);
  const p = h.relay.swap(TOKEN, request(swap, funding));
  for (let i = 0; i < 50 && !h.held(); i++) await new Promise((r) => setTimeout(r, 5));
  h.release({ taken: true });
  const r = answerOf((await p).body);
  assert.equal(r.ok, true);
  assert.equal(r.txid, T);
  assert.equal(h.sent.length, 2, "the request once, then the read: no resend");
  const read = h.sent[1]!;
  assert.equal(read.kind, "request");
  assert.equal(read.signature, undefined, "the read is unsigned (role anyone)");
  assert.equal(read.payload.method, "GET");
  assert.equal(read.payload.path, `/@${TOKEN}/amm/validator/outcome`);
  assert.equal(read.payload.query, `?nonce=${Buffer.from(nonceOf(swap.toBinary())).toString("hex")}`);
  assert.deepEqual(h.calls, ["call true", "call true", `hold ${T}`, "takeIn true /amm/sync"]);
});

test("relay (Q4): the request never reached the validator → its outcome READ (404 unknown) → the SAME request sent once more", async () => {
  const { swap, funding } = swapTx();
  const h = host([new Error("the write failed: reset"), problemFrame(404, "ERR_NOT_FOUND", "unknown"), replyFrame({ ok: false, reason: "pool_spent" })]);
  const r = answerOf((await h.relay.swap(TOKEN, request(swap, funding))).body);
  assert.equal(r.reason, "pool_spent");
  assert.equal(h.sent.length, 3);
  assert.equal(h.sent[1]!.payload.method, "GET");
  assert.deepEqual(Buffer.from(cid.encode(h.sent[2]).bytes), Buffer.from(cid.encode(h.sent[0]).bytes), "the same signed request, byte for byte (no fresh nonce)");
});

test("relay (Q4): unknown twice → unreachable after one resend; the validator's host gone (every dial refused) → unreachable at once, nothing resent", async () => {
  const { swap, funding } = swapTx();
  const nf = () => problemFrame(404, "ERR_NOT_FOUND", "unknown");
  const twice = host([new Error("the stream closed without an answer"), nf(), new Error("the stream closed without an answer"), nf()]);
  const a = answerOf((await twice.relay.swap(TOKEN, request(swap, funding))).body);
  assert.equal(a.reason, "unreachable");
  assert.equal(twice.sent.length, 4, "send, read, send again, read: no third send");
  const gone = host([new Error("the dial was refused: connect ECONNREFUSED"), new Error("the dial was refused: connect ECONNREFUSED")]);
  const g = answerOf((await gone.relay.swap(TOKEN, request(swap, funding))).body);
  assert.equal(g.reason, "unreachable");
  assert.match(String(g.detail), /the dial was refused/);
  assert.equal(gone.sent.length, 2, "the request and the read only");
});

test("relay (Q4): the same swap relayed again (409 ERR_REPLAYED: its answer lost to the page) → the outcome READ answers it; a door refusal of the request is answered as unreachable with the validator's host's reason", async () => {
  const { swap, funding } = swapTx();
  const reply = { ok: false, reason: "pool_spent" };
  const h = host([problemFrame(409, "ERR_REPLAYED", "an identical signed request was taken"), replyFrame(reply)]);
  assert.deepEqual(answerOf((await h.relay.swap(TOKEN, request(swap, funding))).body), reply);
  assert.equal(h.sent.length, 2);
  const bad = host([problemFrame(400, "ERR_BEEF", "the funding does not validate")]);
  const b = answerOf((await bad.relay.swap(TOKEN, request(swap, funding))).body);
  assert.equal(b.reason, "unreachable");
  assert.equal(b.detail, "the validator's host: 400 ERR_BEEF: the funding does not validate");
  assert.equal(bad.sent.length, 1, "no read: the request was answered");
});
