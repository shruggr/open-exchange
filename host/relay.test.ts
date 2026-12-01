// The swap relay against a stub host (skein next, plan-ox-port PX4). The answer (0.23.0, rule 10): a relayed reply
// carrying a signed transaction is answered once THIS host's broadcast of it is taken by Arcade (Router.broadcastTaken,
// held before the take-in); refused by Arcade as invalid, the page gets {ok: false, reason: "rejected", detail}; a
// refusal (no transaction) is answered at once after its BEEF is taken in; the local validator's reply (held in skein's
// handler) as it is. The request (Q1; David 2026-11-30, node-to-node Q2: no relay signature): PLAIN HTTP, POST
// /@<tokenId>/amm/validator/swap, body dag-cbor {funding, swap, pool}, no BRC-104 — to a peer by P2PHost.fetch (real HTTP
// on a direct connection, skein next a1894c8), to this node by Router.dispatch; the validator's BEEF delivered to
// /amm/sync. A lost answer (Q4): READ by the outcome row keyed by the swap's id — 200: the reply, nothing sent again;
// 404: sent once more; the host gone: unreachable.
import { test } from "node:test";
import assert from "node:assert/strict";
import { Beef, P2PKH, PrivateKey, Transaction, UnlockingScript, LockingScript } from "@bsv/sdk";
import { POOL_SLOTS, POOL_TEMPLATE_HEX, PARAM_ASSET_ID } from "./pool-code.ts";
import { Relay, swapIdOf } from "./relay.ts";
import { skein } from "./skein.ts";

const cid = await skein<typeof import("@dcasegr/skein/dist/runtime/cid.js")>("src/runtime/cid.ts");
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

/** An HTTP answer as skein's handler gives it: status, content type, body. */
type Ans = { status: number; type: string; body: Uint8Array };
const answerWith = (status: number, body: Uint8Array, type = "application/cbor"): Ans => ({ status, type, body });
const replyFrame = (reply: Record<string, unknown>) => answerWith(200, enc(reply));
const problemFrame = (status: number, code: string, description: string) => answerWith(status, new TextEncoder().encode(JSON.stringify({ status: "error", code, description })), "application/json");
/** A request as the relay sent it: method, the path as sent (with its query), headers, body. */
type Sent = { method: string; path: string; headers: Record<string, string>; body?: Uint8Array };

/**
 * A stub host: each HTTP request to the validator's node (P2PHost.fetch to a peer, or Router.dispatch to this node)
 * answered by `answers` in turn (an answer, or an Error thrown: the call broke); every request sent recorded; this host's
 * own holds read (Router.dispatch GET /@<token>/amm/holds) answered by `holdsHere`; the take-in recorded; the hold on
 * this host's broadcast controlled.
 */
function host(answers: Array<Ans | Error>, o: { local?: boolean; holdsHere?: (txid: string) => Record<string, unknown> } = {}) {
  const calls: string[] = [];
  const sent: Sent[] = [];
  let release: ((t: Taken) => void) | undefined;
  const next = (q: Sent): Ans => {
    sent.push(q);
    const a = answers.shift();
    if (!a) throw new Error("the stub has no answer left");
    if (a instanceof Error) throw a;
    return a;
  };
  const router = {
    o: { db: { get: (h: string) => (h === TOKEN ? { status: "enabled" } : undefined) } },
    origin: () => "http://127.0.0.1:1",
    dispatch: async (q: { method: string; url: string; headers: Record<string, string>; body: Uint8Array }) => {
      const u = new URL(q.url);
      if (u.pathname === `/@${TOKEN}/amm/holds` && !o.local) { calls.push(`local ${u.pathname}`); return { status: 200, headers: {}, body: new TextEncoder().encode(JSON.stringify(o.holdsHere?.(u.searchParams.get("txid") ?? "") ?? {})) }; }
      calls.push(`dispatch ${q.method} ${u.pathname}`);
      const a = next({ method: q.method, path: `${u.pathname}${u.search}`, headers: q.headers, ...(q.body.length ? { body: q.body } : {}) });
      return { status: a.status, headers: { "content-type": a.type }, body: a.body };
    },
    hydrate: async () => ({ wallet: { getPublicKey: async () => ({ publicKey: PrivateKey.fromRandom().toPublicKey().toString() }) } }),
    p2p: {
      peerId: () => (o.local ? "QmPeerV" : "QmPeerX"),
      fetch: async (h: string, peer: string, path: string, init: { method?: string; headers?: Record<string, string>; body?: Uint8Array }) => {
        calls.push(`fetch ${h === TOKEN} ${peer}`);
        const a = next({ method: init.method ?? "GET", path, headers: init.headers ?? {}, ...(init.body ? { body: init.body } : {}) });
        return { status: a.status, headers: { get: (k: string) => (k.toLowerCase() === "content-type" ? a.type : null) }, arrayBuffer: async () => a.body.slice().buffer };
      },
    },
    submitBeef: async (h: string, path: string) => { calls.push(`takeIn ${h === TOKEN} ${path}`); return { verdict: "accept" }; },
    broadcastTaken: (_h: string, txid: string) => { calls.push(`hold ${txid}`); return new Promise<Taken>((r) => { release = r; }); },
  };
  const sk = { cid };
  const relay = new Relay({ router: router as never, sk: sk as never, log: () => {} });
  return { relay, calls, sent, release: (t: Taken) => release!(t), held: () => release !== undefined };
}

function request(swap: Transaction, funding: Transaction, fundingBytes?: Uint8Array): Uint8Array {
  return new TextEncoder().encode(JSON.stringify({
    funding: b64(fundingBytes ?? Uint8Array.from(funding.toBinary())), swap: b64(Uint8Array.from(swap.toBinary())), pool: `${"22".repeat(32)}_0`,
    validator: b64(Uint8Array.from(PrivateKey.fromRandom().toPublicKey().encode(true) as number[])), peerId: "QmPeerV",
  }));
}

const answerOf = (body: Uint8Array) => JSON.parse(new TextDecoder().decode(body)) as Record<string, unknown>;

test("relay: the request (Q1, unsigned) — plain HTTP by P2PHost.fetch from the token instance's node to the validator's peer: POST /@<tokenId>/amm/validator/swap, content-type application/cbor, body dag-cbor {funding, swap, pool}, no BRC-104", async () => {
  const { swap, funding } = swapTx();
  const h = host([replyFrame({ ok: false, reason: "pool_spent" })]);
  await h.relay.swap(TOKEN, request(swap, funding));
  assert.equal(h.sent.length, 1);
  const r = h.sent[0]!;
  assert.equal(r.method, "POST");
  assert.equal(r.path, `/@${TOKEN}/amm/validator/swap`);
  assert.deepEqual(r.headers, { "content-type": "application/cbor" }, "no x-bsv-auth-* (no relay signature)");
  const body = dec(r.body!);
  assert.deepEqual(Object.keys(body).sort(), ["funding", "pool", "swap"]);
  assert.deepEqual(Buffer.from(body.funding), Buffer.from(funding.toBinary()), "the funding as the page gave it");
  assert.deepEqual(Buffer.from(body.swap), Buffer.from(swap.toBinary()), "the raw unsigned swap, not a BEEF ending in it");
  assert.equal(body.pool, `${"22".repeat(32)}_0`);
  assert.deepEqual(h.calls, ["fetch true QmPeerV"], "a reply with no BEEF: nothing taken in");
});

test("relay: the swap's id (the outcome read's key) — the first 16 bytes of sha256(\"amm-swap-relay\" ‖ sha256(swap)), the same vector as skein-amm amm-validator's swapId", () => {
  assert.equal(Buffer.from(swapIdOf([0x01, 0x00])).toString("hex"), "bfb034080e961663efdcdfedaa68b604");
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
  assert.deepEqual(h.calls, ["fetch true QmPeerV", `hold ${T}`, "takeIn true /amm/sync"], "the hold registered, then the BEEF delivered to this instance's sync row");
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
  assert.deepEqual(h.calls, ["fetch true QmPeerV", "takeIn true /amm/sync"], "no hold");
});

test("relay: the local validator (this host's node) by Router.dispatch — the same request, its reply (held already by skein's handler) answered as it is: no take-in, no second hold", async () => {
  const { swap, funding } = swapTx();
  const h = host([replyFrame({ ok: true, tx: Uint8Array.from(swap.toBinary()), txid: swap.id("hex"), beef: Uint8Array.from([1]) })], { local: true });
  const r = answerOf((await h.relay.swap(TOKEN, request(swap, funding))).body);
  assert.equal(r.ok, true);
  assert.deepEqual(h.calls, [`dispatch POST /@${TOKEN}/amm/validator/swap`]);
  assert.deepEqual(h.sent[0]!.headers, { "content-type": "application/cbor" });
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
  assert.equal(read.method, "GET");
  assert.deepEqual(read.headers, {}, "the read is plain (role anyone)");
  assert.equal(read.path, `/@${TOKEN}/amm/validator/outcome?swap=${Buffer.from(swapIdOf(swap.toBinary())).toString("hex")}`, "keyed by the swap's id");
  assert.deepEqual(h.calls, ["fetch true QmPeerV", "fetch true QmPeerV", `hold ${T}`, "takeIn true /amm/sync"]);
});

test("relay (Q4): the request never reached the validator → its outcome READ (404 unknown) → the SAME request sent once more", async () => {
  const { swap, funding } = swapTx();
  const h = host([new Error("the write failed: reset"), problemFrame(404, "ERR_NOT_FOUND", "unknown"), replyFrame({ ok: false, reason: "pool_spent" })]);
  const r = answerOf((await h.relay.swap(TOKEN, request(swap, funding))).body);
  assert.equal(r.reason, "pool_spent");
  assert.equal(h.sent.length, 3);
  assert.equal(h.sent[1]!.method, "GET");
  assert.deepEqual(h.sent[2], h.sent[0], "the same request, byte for byte");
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

test("relay: a door refusal of the request (the validator's check: 400 ERR_BEEF) is answered as unreachable with the validator's host's reason, nothing read or resent", async () => {
  const { swap, funding } = swapTx();
  const bad = host([problemFrame(400, "ERR_BEEF", "the funding does not validate")]);
  const b = answerOf((await bad.relay.swap(TOKEN, request(swap, funding))).body);
  assert.equal(b.reason, "unreachable");
  assert.equal(b.detail, "the validator's host: 400 ERR_BEEF: the funding does not validate");
  assert.equal(bad.sent.length, 1, "no read: the request was answered");
});

// ---------------------------------------------------------------- the staged token transactions (planner's ruling 2026-11-30)

const jsonFrame = (status: number, v: unknown) => answerWith(status, new TextEncoder().encode(JSON.stringify(v)), "application/json");
/** A funding BEEF holding the funding transaction RAW (unmined: a staged transaction). */
const fundingBeef = (funding: Transaction) => { const b = new Beef(); b.mergeRawTx(funding.toBinary()); return Uint8Array.from(b.toBinary()); };
const pathsOf = (sent: Sent[]) => sent.map((r) => `${r.method} ${r.path.replace(`/@${TOKEN}`, "")}`);

test("relay (staged, another node): a token transaction this host's overlay holds and the validator's does not → its own BEEF to the validator host's bare /submit with X-Topics tm_color_<token>, held there, THEN the swap", async () => {
  const { swap, funding } = swapTx();
  const F = funding.id("hex");
  const h = host([jsonFrame(200, {}), jsonFrame(200, { [`tm_color_${TOKEN}`]: { outputsToAdmit: [0] } }), jsonFrame(200, { txid: F, via: "admitted" }), replyFrame({ ok: false, reason: "pool_spent" })],
    { holdsHere: (t) => (t === F ? { txid: F, via: "admitted", beef: "beef01" } : {}) });
  const r = answerOf((await h.relay.swap(TOKEN, request(swap, funding, fundingBeef(funding)))).body);
  assert.equal(r.reason, "pool_spent", "the swap sent after the delivery");
  assert.deepEqual(pathsOf(h.sent), [`GET /amm/holds?txid=${F}`, "POST /submit", `GET /amm/holds?txid=${F}`, "POST /amm/validator/swap"]);
  assert.deepEqual(Buffer.from(h.sent[1]!.body!), Buffer.from("beef01", "hex"), "this host's own BEEF of it (its holds read's beef)");
  assert.deepEqual(h.sent[1]!.headers, { "content-type": "application/octet-stream", "x-topics": `tm_color_${TOKEN}` }, "an unsigned, content-proven submission to the token's topic");
  assert.deepEqual(h.calls.filter((c) => c.startsWith("local")), ["local /@" + TOKEN + "/amm/holds"]);
});

test("relay (staged): the validator's overlay refuses it → the swap is NOT sent; the taker gets staged_refused naming the transaction", async () => {
  const { swap, funding } = swapTx();
  const F = funding.id("hex");
  const h = host([jsonFrame(200, {}), jsonFrame(409, { status: "error", code: "ERR_SPENT", description: "an input is spent by a held transaction" })],
    { holdsHere: (t) => (t === F ? { txid: F, via: "admitted", beef: "beef01" } : {}) });
  const r = answerOf((await h.relay.swap(TOKEN, request(swap, funding, fundingBeef(funding)))).body);
  assert.equal(r.ok, false);
  assert.equal(r.reason, "staged_refused");
  assert.match(String(r.detail), new RegExp(`${F}: the validator's overlay refused it \\(409 ERR_SPENT`));
  assert.deepEqual(pathsOf(h.sent), [`GET /amm/holds?txid=${F}`, "POST /submit"], "no swap request");
});

test("relay (staged): held by the validator's overlay already → nothing submitted; a transaction this host's overlay does not hold (sats only) → never asked about", async () => {
  const { swap, funding } = swapTx();
  const F = funding.id("hex");
  const held = host([jsonFrame(200, { txid: F, via: "admitted" }), replyFrame({ ok: false, reason: "pool_spent" })], { holdsHere: () => ({ txid: F, via: "admitted", beef: "00" }) });
  await held.relay.swap(TOKEN, request(swap, funding, fundingBeef(funding)));
  assert.deepEqual(pathsOf(held.sent), [`GET /amm/holds?txid=${F}`, "POST /amm/validator/swap"]);
  const sats = host([replyFrame({ ok: false, reason: "pool_spent" })]);
  await sats.relay.swap(TOKEN, request(swap, funding, fundingBeef(funding)));
  assert.deepEqual(pathsOf(sats.sent), ["POST /amm/validator/swap"]);
});

test("relay (staged): the validator's node gone while asking → unreachable, the swap not sent; a validator on THIS node: nothing asked (the page submitted to this host)", async () => {
  const { swap, funding } = swapTx();
  const F = funding.id("hex");
  const gone = host([new Error("the dial was refused: ECONNREFUSED")], { holdsHere: () => ({ txid: F, via: "admitted", beef: "00" }) });
  const g = answerOf((await gone.relay.swap(TOKEN, request(swap, funding, fundingBeef(funding)))).body);
  assert.equal(g.reason, "unreachable");
  assert.equal(gone.sent.length, 1);
  const local = host([replyFrame({ ok: false, reason: "pool_spent" })], { local: true, holdsHere: () => ({ txid: F, via: "admitted", beef: "00" }) });
  await local.relay.swap(TOKEN, request(swap, funding, fundingBeef(funding)));
  assert.deepEqual(pathsOf(local.sent), ["POST /amm/validator/swap"]);
  assert.equal(local.calls.some((c) => c.startsWith("local")), false);
});
