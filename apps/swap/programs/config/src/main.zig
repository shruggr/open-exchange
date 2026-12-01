//! The swap app's program `config` (Open Exchange, shruggr/open-exchange#1; skein-amm's amm-config
//! 0.22.0 moved here and CHANGED, shruggr/skein#164): the admin's decisions recorded as facts under the
//! app's own heads and emitted as events the Open Exchange host reacts to. The decisions are tokens.zig's,
//! discovery.zig's, claim.zig's and paid.zig's; this file wires them to the VM.
//!
//! skein next (plan-ox-port PX4): rows, not boxes; a request row's handler answers its request.
//!
//! **request /amm/configure** (role `amm.admin`: the claimant, granted by the host; root does not pass it;
//! check `amm.config.configureCheck`; handler `amm.config.configure`), body dag-cbor `{fn, args}`:
//!     {fn: "enable", args: {tokenId, beef?}}   `beef` the deploy's Atomic BEEF (bytes): the CHECK (door 2,
//!                       the chain stage 2026-11-30 point 5) refuses a bad token id (400 ERR_BAD_REQUEST) or a
//!                       BEEF whose subject is not the token id's deploy (400 ERR_BAD_DEPLOY), then hands it to
//!                       the chain app's `validate` (its refusal the check's, 400 ERR_BEEF; nothing written) and
//!                       the request on with `args.beef` the chain app's envelope; the chain stage records the
//!                       BEEF before the handler, which reads it back (`chain.record.wireOf`). `beef` may be left
//!                       out for a token already on the list (its kept `deploy`). The row `enabled` (since now,
//!                       the envelope kept as `deploy`) and the event `amm/token/<tokenId>` `{state: "enabled",
//!                       tokenId, beef, terms?, market?}` (the defaults at this step). An enabled token enabled
//!                       again: the same fact again (the host's reaction is idempotent).
//!     {fn: "disable", args: {tokenId}}   a token on the list: the row `disabled`, the event
//!                       `amm/token/<tokenId>` `{state: "disabled", tokenId}`.
//!     {fn: "terms", args: {tokenId, terms}}   a token on the list: the event `amm/token-terms/<tokenId>`
//!                       `{tokenId, terms}` (the host sends it to the token instance as root's `terms`).
//!     {fn: "defaults", args: {terms?, market?}}   the head `amm/defaults` (tokens.zig `withDefaults`).
//!     {fn: "discovery", args: {on}}   the head `amm/discovery` `{on, since}` and the event `amm/discovery` `{on}`.
//!     {fn: "price", args: {sats | null}}   the price to enable a token: the head `amm/enable-price`.
//!   Answered application/cbor `{fn, result}` (200) or `{fn, error: {code, message}}` (400).
//! **request /amm/claim** (role `user`: any proven sender, the kernel's `caller`), body `{fn: "claim"}`: the
//!   first: the head `amm/claim` `{claimant, since}` and the event `amm/claim` `{claimant: <hex>}` (the host
//!   grants it amm.admin); answered `{fn: "claim", result: {claimant: <hex>}}`. A later one: 409 `claimed`,
//!   nothing written, no event.
//! **request /amm/enable** (the paid enable; role `user`; checks `chain.beef`, `amm.config.enableCheck`;
//!   handler `amm.config.enablePaid`): `?tokenId=&paymentTxid=&paymentVout=&derivationPrefix=&derivationSuffix=`,
//!   the body ONE BEEF with the token's deploy and the payment. `enableCheck` refuses in order (paid.zig
//!   `check`: 403, 400, 409, 400, 402, 402, 409); the chain stage records the whole BEEF before the handler
//!   (no `ingest` here: the handler only reads). The handler: (1) the payee key, BRC-29 for the signed sender,
//!   from the SIGNER APP under any name (manifest `calls: {signer: "*"}`); (2) the payment output must pay it
//!   (else 400); (3) filed with the WALLET APP, `callAs(file, "bsv", {outpoint, protocol: [2, "3241645161d8"],
//!   keyID: "<prefix> <suffix>", counterparty: <the sender>})` (manifest `calls: {wallet: ["bsv"]}`; `filed:
//!   false` → 409); (4) what the admin's enable does, keeping `{paidBy, paymentTxid, satoshisPaid}`; answered
//!   application/json `{fn: "enable", result: <the row>}`.
//! **Reads** (role anyone, nothing logged; input `read: true`): `/amm/tokens` (tokens.zig `tokensJson`),
//!   `/amm/defaults` (`defaultsJson`), `/amm/discovery` (discovery.zig `json`), `/amm/admin` (claim.zig `json`);
//!   `serve`, the Swap pages (www/ of the app's own tree, skein-sdk `files.serve`), named by the image's root
//!   read row `/` (prefix, `root: "www"`, `index: "index.html"`).
const std = @import("std");
const w = @import("chain");
const vm = @import("overlay_sk");
const tokens = @import("tokens.zig");
const discovery = @import("discovery.zig");
const claim = @import("claim.zig");
const paid = @import("paid.zig");
const wl = @import("wallet");
const app = @import("app");
const files = @import("files");
const scbor = @import("sdk_cbor");
const signer = @import("signer");
const sk20 = @import("sk20");

const cbor = w.cbor;
const Value = cbor.Value;
const Allocator = std.mem.Allocator;
const eql = std.mem.eql;

pub const app_name = "amm";
const app_head = "amm/app";

pub fn main() u8 {
    return vm.main("config", run);
}

fn run(a: Allocator) anyerror!void {
    const in = try vm.input(a);
    if (eql(u8, in.getText("kind") orelse "", "call")) return call(a, in);
    return step(a, in);
}

// ---------------------------------------------------------------- reads and checks (calls)

fn httpJson(a: Allocator, status: u16, body: []const u8) !Value {
    return .{ .map = try a.dupe(cbor.Entry, &.{
        .{ .key = "status", .value = .{ .uint = status } },
        .{ .key = "type", .value = .{ .text = "application/json" } },
        .{ .key = "body", .value = .{ .bytes = body } },
    }) };
}

fn headRecord(a: Allocator, name: []const u8) !?Value {
    const c = (try vm.head(a, name)) orelse return null;
    return try vm.store().getValue(a, c);
}

/// A call (input kind "call"): a read row's handler (`read: true`, arg {caller?, method, path, query, headers,
/// body, row}) or a row's check (`check: true`, arg {request, row, caller?, method, path, query, headers, body}).
fn call(a: Allocator, in: Value) !void {
    const func = in.getText("fn") orelse return error.BadInput;
    const arg = try vm.callArg(a, in);
    const ans: Value = if (eql(u8, func, "tokens"))
        try httpJson(a, 200, try tokens.tokensJson(a, tokens.rowsOf(try headRecord(a, tokens.tokens_head))))
    else if (eql(u8, func, "defaults"))
        try httpJson(a, 200, try tokens.defaultsJson(a, try headRecord(a, tokens.defaults_head), paid.priceOf(try headRecord(a, paid.price_head))))
    else if (eql(u8, func, "discovery"))
        try httpJson(a, 200, try discovery.json(a, try headRecord(a, discovery.head)))
    else if (eql(u8, func, "admin"))
        try httpJson(a, 200, try claim.json(a, try headRecord(a, claim.head)))
    else if (eql(u8, func, "serve"))
        try servePages(a, arg)
    else if (eql(u8, func, "enableCheck"))
        try enableCheck(a, arg)
    else if (eql(u8, func, "configureCheck"))
        try configureCheck(a, arg)
    else
        return error.UnknownFunction;
    return vm.answer(a, ans);
}

/// The request body's BEEF as the door handed it (its envelope: the wire bytes back), or null: no BEEF.
fn bodyWire(a: Allocator, arg: Value) ?[]const u8 {
    const env = arg.get("body") orelse return null;
    if (env != .map) return null;
    return w.record.wireOf(a, vm.store(), env) catch null;
}

/// Whether a payment was used for a listing already — a row of this app's own list keeps it (`paymentTxid`): the
/// filter's early refusal (nothing logged). The authority is the wallet app's: `file` answers `filed: false` for an
/// output it holds (the handler's 409).
fn paymentUsed(a: Allocator, txid: [32]u8) !bool {
    const hex = std.fmt.bytesToHex(txid, .lower);
    for (tokens.rowsOf(try headRecord(a, tokens.tokens_head))) |r| if (eql(u8, r.getText("paymentTxid") orelse "", &hex)) return true;
    return false;
}

/// The wallet app's basket the listing payments are filed in (the instance's ONE BSV basket, HANDOFF-2026-11-09
/// "BASKETS PER INSTANCE"); the manifest's `calls: {wallet: ["bsv"]}` is its approval.
pub const bsv_basket = "bsv";

/// An installed app's program by its app record (head `<name>/app`, `programs.<prog>`), or null.
fn appProgram(a: Allocator, name: []const u8, prog: []const u8) !?[]const u8 {
    const rec = (try headRecord(a, try std.fmt.allocPrint(a, "{s}/app", .{name}))) orelse return null;
    const ps = rec.get("programs") orelse return null;
    return ps.getCid(prog);
}

/// The kernel's name-carrying in-VM call (skein call permissions; skein-sdk 0.20.0 `sk.callAs`): the kernel checks this
/// app is approved to call the callee under `name`.
fn callAs(a: Allocator, prog: []const u8, func: []const u8, name: []const u8, arg: []const u8) ![]u8 {
    return sk20.callAs(a, prog, func, name, arg);
}

fn problemJson(a: Allocator, status: u16, code: []const u8, description: []const u8) !Value {
    var out: std.Io.Writer.Allocating = .init(a);
    var jw: std.json.Stringify = .{ .writer = &out.writer };
    try jw.write(.{ .status = "error", .code = code, .description = description });
    return httpJson(a, status, out.written());
}

/// The filter `enable-check` (0.15.3): the paid enable's refusals, before anything is recorded (paid.zig `check`).
fn enableCheck(a: Allocator, arg: Value) !Value {
    const query = arg.getText("query") orelse "";
    const held = if (try paid.queryPayment(a, query)) |n| try paymentUsed(a, n.txid) else false;
    return switch (try paid.check(a, paid.priceOf(try headRecord(a, paid.price_head)), tokens.rowsOf(try headRecord(a, tokens.tokens_head)), query, bodyWire(a, arg), held)) {
        .refused => |r| try paid.rejectAnswer(a, r),
        .ok => try paid.passAnswer(a),
    };
}

/// The handler `enablePaid` (0.15.3): the payment's output must pay the BRC-29 key derived for the signed sender
/// (key id "<prefix> <suffix>", counterparty the sender, for self) — else 400, nothing enabled; then the payment into
/// the chain app and filed with the wallet app, and the admin's enable: the row with the payment,
/// the event token-enabled with the defaults (its BEEF the deploy's, Atomic); answered `{fn: "enable", result: <the row>}`.
fn enablePaid(a: Allocator, in: Value, arg: Value) !Value {
    const query = arg.getText("query") orelse "";
    const wire = bodyWire(a, arg) orelse return problemJson(a, 400, "ERR_BAD_DEPLOY", "want the body: one BEEF holding the token's deploy and the payment");
    const rows = tokens.rowsOf(try headRecord(a, tokens.tokens_head));
    const held = if (try paid.queryPayment(a, query)) |n| try paymentUsed(a, n.txid) else false;
    const ok = switch (try paid.check(a, paid.priceOf(try headRecord(a, paid.price_head)), rows, query, wire, held)) {
        .refused => |r| return problemJson(a, r.status, r.code, r.reason),
        .ok => |x| x,
    };
    const sender = arg.getBytes("caller") orelse return problemJson(a, 401, "ERR_UNAUTHORIZED", "a paid enable is signed: its sender is the payer");
    if (sender.len != 33) return problemJson(a, 401, "ERR_UNAUTHORIZED", "the sender is not an identity key");
    const np = ok.payment;
    const out = (try paid.outputIn(a, wire, np.txid, np.vout)).?;
    // 1. The key this payment must pay: BRC-29, the standard way (counterparty the sender, for self), from the SIGNER
    //    APP under any name (the payer is anyone: the swap app's approval is `calls: {signer: "*"}`, root's grant).
    const frame = try wl.wire.getPublicKeyFrameFor(a, wl.brc29.security_level, wl.brc29.protocol_name, try wl.brc29.keyId(a, np.prefix, np.suffix), .{ .other = sender[0..33].* }, true);
    const kf = signer.requestAny(a, frame) catch |e| return problemJson(a, 503, "ERR_UNAVAILABLE", try std.fmt.allocPrint(a, "the signer app did not derive the payee key: {s}", .{@errorName(e)}));
    const key = try wl.wire.publicKeyResult(kf);
    // 2. The output pays it.
    if (!eql(u8, out.script, &wl.brc29.p2pkh(key))) return problemJson(a, 400, "ERR_INVALID_PAYMENT", "the payment output does not pay this exchange's BRC-29 key for the sender and the named derivation");
    const sender_hex = try a.dupe(u8, &std.fmt.bytesToHex(sender[0..33].*, .lower));
    // 3. (skein next, the chain stage 2026-11-30) The payment is in the chain app already: the row's check
    //    `chain.beef` validated the body's BEEF and the chain stage recorded it (and announced it for broadcast)
    //    before this handler. The handler only reads: no `ingest` of the arrival.
    // 4. Filed with the wallet app as ours, under the BSV basket, with the payer's BRC-29 derivation (HANDOFF-2026-11-09
    //    WALLET + SIGNER point 9 and its CORRECTION: "listing payment → filed as ours with the payer's derivation").
    const wallet_prog = (try appProgram(a, "wallet", "wallet")) orelse return problemJson(a, 503, "ERR_UNAVAILABLE", "no wallet app is installed (no head wallet/app)");
    const outpoint = try std.fmt.allocPrint(a, "{s}.{d}", .{ np.txid_hex, np.vout });
    const filed_out = callAs(a, wallet_prog, "file", bsv_basket, try cbor.encode(a, .{ .map = try a.dupe(cbor.Entry, &.{
        .{ .key = "outpoint", .value = .{ .text = outpoint } },
        .{ .key = "protocol", .value = .{ .array = try a.dupe(Value, &.{ .{ .uint = wl.brc29.security_level }, .{ .text = wl.brc29.protocol_name } }) } },
        .{ .key = "keyID", .value = .{ .text = try wl.brc29.keyId(a, np.prefix, np.suffix) } },
        .{ .key = "counterparty", .value = .{ .text = sender_hex } },
    }) })) catch |e| return problemJson(a, 503, "ERR_UNAVAILABLE", try std.fmt.allocPrint(a, "the wallet app did not file the payment: {s}", .{@errorName(e)}));
    // "Already held" is the wallet app's word: a filing of an output it holds answers `filed: false`.
    const filed = cbor.decode(a, filed_out) catch return problemJson(a, 503, "ERR_UNAVAILABLE", "the wallet app's answer does not decode");
    if (filed.get("filed")) |f| if (f == .boolean and !f.boolean) return problemJson(a, 409, "ERR_PAYMENT_REPLAYED", "this payment is in the exchange's wallet already");
    // 5. The admin's enable, the payment kept on the row.
    const row = try paid.paidRow(a, try tokens.enabledRow(a, ok.deploy, now(in), .{ .bytes = ok.deploy_beef }), sender, np.txid_hex, out.satoshis);
    try saveRow(a, row);
    _ = try vm.emitEvent(a, try tokens.enabledEvent(a, ok.deploy.token_id, ok.deploy_beef, try headRecord(a, tokens.defaults_head)));
    var o: std.Io.Writer.Allocating = .init(a);
    var jw: std.json.Stringify = .{ .writer = &o.writer };
    try jw.beginObject();
    try jw.objectField("fn");
    try jw.write("enable");
    try jw.objectField("result");
    try tokens.writeJson(&jw, try tokens.shown(a, row));
    try jw.endObject();
    return httpJson(a, 200, o.written());
}

fn toSdk(a: Allocator, v: Value) !scbor.Value {
    return scbor.decode(a, try cbor.encode(a, v));
}

fn fromSdk(a: Allocator, v: scbor.Value) !Value {
    return cbor.decode(a, try scbor.encode(a, v));
}

/// The read `/` (the image's root read row, prefix, its settings `root` and `index`): the pages from the app's own
/// tree (the installed app record's `tree`). skein next: the read's input names its row (`row`: path, prefix,
/// root, index); the SDK's `files.serve` takes the matched row as `match` ({prefix, address, root, index}).
fn servePages(a: Allocator, arg: Value) !Value {
    var es: std.ArrayList(cbor.Entry) = .empty;
    for (arg.map) |e| if (!eql(u8, e.key, "match")) try es.append(a, e);
    if (arg.get("row")) |row| if (row == .map) {
        var ms: std.ArrayList(cbor.Entry) = .empty;
        if (row.get("prefix")) |p| try ms.append(a, .{ .key = "prefix", .value = p });
        if (row.get("path")) |p| try ms.append(a, .{ .key = "address", .value = p });
        if (row.get("root")) |p| try ms.append(a, .{ .key = "root", .value = p });
        if (row.get("index")) |p| try ms.append(a, .{ .key = "index", .value = p });
        try es.append(a, .{ .key = "match", .value = .{ .map = ms.items } });
    };
    const req = try toSdk(a, .{ .map = es.items });
    const m = try app.manifestOf(a, app_name);
    return fromSdk(a, try files.serve(a, req, scbor.Value.cidOf(m.get("tree")), files.rowOptions(req)));
}

// ---------------------------------------------------------------- the check of /amm/configure (door 2)

fn reject(a: Allocator, status: u16, code: []const u8, reason: []const u8) !Value {
    return .{ .map = try a.dupe(cbor.Entry, &.{.{ .key = "reject", .value = .{ .map = try a.dupe(cbor.Entry, &.{
        .{ .key = "status", .value = .{ .uint = status } },
        .{ .key = "code", .value = .{ .text = code } },
        .{ .key = "reason", .value = .{ .text = reason } },
    }) } }}) };
}

fn passUntouched(a: Allocator) !Value {
    return .{ .map = try a.dupe(cbor.Entry, &.{.{ .key = "pass", .value = .{ .map = &.{} } }}) };
}

/// The row's check `configureCheck` (door 2, the chain stage 2026-11-30 point 5): the admin's request
/// `{fn, args}` (dag-cbor). Only `enable` with `args.beef` (bytes) carries a BEEF: the token id and the
/// deploy in its subject checked (tokens.zig `deployOf`, an app condition on top), then the BEEF to the chain
/// app's `validate` — its refusal is this check's (400 ERR_BEEF, nothing written); passed, the request
/// handed on with `args.beef` the chain app's envelope (the chain stage records the BEEF before the
/// handler). Every other request passes untouched (the handler answers its own refusals).
fn configureCheck(a: Allocator, arg: Value) !Value {
    const req = arg.get("request") orelse return reject(a, 400, "ERR_BAD_REQUEST", "configureCheck is a request row's check");
    const payload = req.get("payload") orelse return reject(a, 400, "ERR_BAD_REQUEST", "a request with no payload");
    const body = cbor.decode(a, payload.getBytes("body") orelse "") catch return reject(a, 400, "ERR_BAD_REQUEST", "want a dag-cbor body {fn, args}");
    if (body != .map) return reject(a, 400, "ERR_BAD_REQUEST", "want a dag-cbor body {fn, args}");
    if (!eql(u8, body.getText("fn") orelse "", "enable")) return passUntouched(a);
    const fargs = body.get("args") orelse return passUntouched(a);
    if (fargs != .map) return passUntouched(a);
    const given = fargs.get("beef") orelse return passUntouched(a);
    const bytes = switch (given) {
        .bytes => |b| b,
        else => return reject(a, 400, "ERR_BAD_REQUEST", "args.beef: want the deploy's Atomic BEEF (bytes)"),
    };
    const id = (try tokenIdArg(a, body)) orelse return reject(a, 400, "ERR_BAD_REQUEST", "want args {tokenId: <txid>_<vout>, beef}");
    switch (try tokens.deployOf(a, id, bytes)) {
        .refused => |why| return reject(a, 400, "ERR_BAD_DEPLOY", why),
        .ok => {},
    }
    const chain_prog = (try appProgram(a, "chain", "chain")) orelse return reject(a, 503, "ERR_UNAVAILABLE", "no chain app is installed (no head chain/app)");
    const out = try vm.call(a, chain_prog, "validate", .{ .map = try a.dupe(cbor.Entry, &.{.{ .key = "beef", .value = .{ .bytes = bytes } }}) });
    if (out.get("reject") != null) return out;
    const pass = out.get("pass") orelse return error.ChainAnsweredNeither;
    const env = pass.get("envelope") orelse return error.ChainAnsweredNoEnvelope;
    return .{ .map = try a.dupe(cbor.Entry, &.{.{ .key = "pass", .value = .{ .map = try a.dupe(cbor.Entry, &.{
        .{ .key = "request", .value = try withBeef(a, req, body, env) },
    }) } }}) };
}

/// The request record with its payload's body re-encoded: `args.beef` replaced by `beef`.
fn withBeef(a: Allocator, req: Value, body: Value, beef: Value) !Value {
    var as: std.ArrayList(cbor.Entry) = .empty;
    for (body.get("args").?.map) |e| try as.append(a, if (eql(u8, e.key, "beef")) .{ .key = "beef", .value = beef } else e);
    var bs: std.ArrayList(cbor.Entry) = .empty;
    for (body.map) |e| try bs.append(a, if (eql(u8, e.key, "args")) .{ .key = "args", .value = .{ .map = as.items } } else e);
    const bytes = try cbor.encode(a, .{ .map = bs.items });
    var ps: std.ArrayList(cbor.Entry) = .empty;
    for (req.get("payload").?.map) |e| try ps.append(a, if (eql(u8, e.key, "body")) .{ .key = "body", .value = .{ .bytes = bytes } } else e);
    var rs: std.ArrayList(cbor.Entry) = .empty;
    for (req.map) |e| try rs.append(a, if (eql(u8, e.key, "payload")) .{ .key = "payload", .value = .{ .map = ps.items } } else e);
    return .{ .map = rs.items };
}

// ---------------------------------------------------------------- the request rows' handlers (steps)

fn resultRecord(a: Allocator, op: []const u8, fields: []const cbor.Entry) !Value {
    var es: std.ArrayList(cbor.Entry) = .empty;
    try es.appendSlice(a, &.{
        .{ .key = "kind", .value = .{ .text = "amm-config-result" } },
        .{ .key = "op", .value = .{ .text = op } },
    });
    try es.appendSlice(a, fields);
    return .{ .map = es.items };
}

/// A request row's handler (skein next): input kind "step", args {fn, caller?, method, path, query, headers, body,
/// row, request}. `configure` (row /amm/configure, role amm.admin) and `claim` (row /amm/claim, role user) take a
/// dag-cbor body {fn, args}; `enablePaid` (row /amm/enable) takes the BEEF the chain stage recorded (the body the
/// chain app's envelope, chain.beef).
fn step(a: Allocator, in: Value) !void {
    const args = in.get("args") orelse return error.BadInput;
    const handler = args.getText("fn") orelse "";
    if (eql(u8, handler, "enablePaid")) {
        const ans = try enablePaid(a, in, args);
        try vm.keep(try vm.store().putValue(a, try resultRecord(a, "enablePaid", &.{.{ .key = "status", .value = ans.get("status").? }})));
        return vm.answer(a, ans);
    }
    const is_claim = eql(u8, handler, "claim");
    if (!is_claim and !eql(u8, handler, "configure")) return error.UnknownFunction;
    const body = cbor.decode(a, bodyBytes(args) orelse "") catch Value.null;
    const func = if (body == .map) body.getText("fn") orelse "" else "";
    if (is_claim) {
        if (eql(u8, func, "claim")) return claimSet(a, in, args);
        return answerRoot(a, func, try tokens.refusal(a, func, "unknown-fn", "/amm/claim takes {fn: \"claim\"}"));
    }
    if (eql(u8, func, "enable")) return enable(a, in, body);
    if (eql(u8, func, "disable")) return disable(a, in, body);
    if (eql(u8, func, "terms")) return termsSet(a, body);
    if (eql(u8, func, "defaults")) return defaults(a, body);
    if (eql(u8, func, "discovery")) return discoverySet(a, in, body);
    if (eql(u8, func, "price")) return priceSet(a, body);
    return answerRoot(a, func, try tokens.refusal(a, func, "unknown-fn", "/amm/configure takes {fn, args}: enable, disable, terms, defaults, discovery and price"));
}

fn bodyBytes(args: Value) ?[]const u8 {
    return args.getBytes("body");
}

/// The request's answer `{status, type: application/cbor, body: dag-cbor {fn, result} | {fn, error: {code,
/// message}}}` (200; a refusal 400, a claim of a claimed exchange 409), its result record kept.
fn answerRoot(a: Allocator, op: []const u8, answer: Value) !void {
    const status: u16 = if (answer.get("error")) |e| blk: {
        std.log.err("{s}: refused: {s}", .{ op, e.getText("message") orelse "" });
        break :blk if (eql(u8, e.getText("code") orelse "", "claimed")) 409 else 400;
    } else 200;
    try vm.keep(try vm.store().putValue(a, try resultRecord(a, op, &.{.{ .key = "answer", .value = answer }})));
    return vm.answer(a, .{ .map = try a.dupe(cbor.Entry, &.{
        .{ .key = "status", .value = .{ .uint = status } },
        .{ .key = "type", .value = .{ .text = "application/cbor" } },
        .{ .key = "body", .value = .{ .bytes = try cbor.encode(a, answer) } },
    }) });
}

fn saveRow(a: Allocator, row: Value) !void {
    const s = vm.store();
    const rec = try tokens.withRow(a, tokens.rowsOf(try headRecord(a, tokens.tokens_head)), row);
    try vm.advance(tokens.tokens_head, try s.putValue(a, rec));
}

fn tokenIdArg(a: Allocator, body: Value) !?[]const u8 {
    const fargs = body.get("args") orelse return null;
    if (fargs != .map) return null;
    return tokens.canonicalId(a, fargs.getText("tokenId") orelse return null);
}

fn now(in: Value) u64 {
    return in.getUint("at") orelse in.getUint("now") orelse 0;
}

/// `enable {tokenId, beef?}`: `beef` the chain app's envelope (the row's check `configureCheck` validated it and
/// the chain stage recorded it before this step), or left out for a token on the list (its kept `deploy`).
fn enable(a: Allocator, in: Value, body: Value) !void {
    const s = vm.store();
    const id = (try tokenIdArg(a, body)) orelse return answerRoot(a, "enable", try tokens.refusal(a, "enable", "bad-args", "want args {tokenId: <txid>_<vout>, beef}"));
    const prev = tokens.find(tokens.rowsOf(try headRecord(a, tokens.tokens_head)), id);
    const fargs = body.get("args").?;
    // The BEEF given, else the one kept on the token's row.
    const env: Value = fargs.get("beef") orelse (if (prev) |p| p.get("deploy") else null) orelse return answerRoot(a, "enable", try tokens.refusal(a, "enable", "bad-args", "want args {tokenId, beef}: the deploy's Atomic BEEF"));
    // The chain app's envelope (its exact wire bytes back through `wireOf`); bytes only on a row kept before.
    const wire: []const u8 = switch (env) {
        .bytes => |b| b,
        .map => w.record.wireOf(a, s, env) catch |e| return answerRoot(a, "enable", try tokens.refusal(a, "enable", "bad-args", try std.fmt.allocPrint(a, "beef: not a BEEF the chain app read ({s})", .{@errorName(e)}))),
        else => return answerRoot(a, "enable", try tokens.refusal(a, "enable", "bad-args", "beef: want the deploy's Atomic BEEF (bytes)")),
    };
    const d = switch (try tokens.deployOf(a, id, wire)) {
        .refused => |why| return answerRoot(a, "enable", try tokens.refusal(a, "enable", "bad-args", why)),
        .ok => |x| x,
    };
    const row = try tokens.enabledRow(a, d, now(in), env);
    try saveRow(a, row);
    _ = try vm.emitEvent(a, try tokens.enabledEvent(a, d.token_id, wire, try headRecord(a, tokens.defaults_head)));
    return answerRoot(a, "enable", try tokens.answer(a, "enable", try tokens.shown(a, row)));
}

/// `disable {tokenId}`.
fn disable(a: Allocator, in: Value, body: Value) !void {
    const id = (try tokenIdArg(a, body)) orelse return answerRoot(a, "disable", try tokens.refusal(a, "disable", "bad-args", "want args {tokenId: <txid>_<vout>}"));
    const prev = tokens.find(tokens.rowsOf(try headRecord(a, tokens.tokens_head)), id) orelse return answerRoot(a, "disable", try tokens.refusal(a, "disable", "bad-args", try std.fmt.allocPrint(a, "{s} is not on the list", .{id})));
    const row = try tokens.updated(a, prev, .disabled, &.{.{ .key = "since", .value = .{ .uint = now(in) } }}, &.{});
    try saveRow(a, row);
    _ = try vm.emitEvent(a, try tokens.disabledEvent(a, id));
    return answerRoot(a, "disable", try tokens.answer(a, "disable", try tokens.shown(a, row)));
}

/// `terms {tokenId, terms}`: the event only.
fn termsSet(a: Allocator, body: Value) !void {
    switch (try tokens.termsChange(a, tokens.rowsOf(try headRecord(a, tokens.tokens_head)), body.get("args"))) {
        .bad => |why| return answerRoot(a, "terms", try tokens.refusal(a, "terms", "bad-args", why)),
        .ok => |c| {
            const ev = try tokens.termsEvent(a, c.token_id, c.terms);
            _ = try vm.emitEvent(a, ev);
            return answerRoot(a, "terms", try tokens.answer(a, "terms", ev));
        },
    }
}

/// `defaults {terms?, market?}`.
fn defaults(a: Allocator, body: Value) !void {
    const s = vm.store();
    switch (try tokens.withDefaults(a, try headRecord(a, tokens.defaults_head), body.get("args"))) {
        .bad => |why| return answerRoot(a, "defaults", try tokens.refusal(a, "defaults", "bad-args", why)),
        .ok => |rec| {
            try vm.advance(tokens.defaults_head, try s.putValue(a, rec));
            return answerRoot(a, "defaults", try tokens.answer(a, "defaults", rec));
        },
    }
}

/// `discovery {on}`: the record and the event.
fn discoverySet(a: Allocator, in: Value, body: Value) !void {
    const on = discovery.onArg(body.get("args")) orelse return answerRoot(a, "discovery", try tokens.refusal(a, "discovery", "bad-args", "want args {on: true | false}"));
    const rec = try discovery.record(a, on, now(in));
    try vm.advance(discovery.head, try vm.store().putValue(a, rec));
    _ = try vm.emitEvent(a, try discovery.event(a, on));
    return answerRoot(a, "discovery", try tokens.answer(a, "discovery", rec));
}

/// `price {sats | null}` (0.15.0; 0.15.3: the record only).
fn priceSet(a: Allocator, body: Value) !void {
    const sats = switch (paid.priceArg(body.get("args"))) {
        .bad => |why| return answerRoot(a, "price", try tokens.refusal(a, "price", "bad-args", why)),
        .ok => |n| n,
    };
    const rec = try paid.priceRecord(a, sats);
    try vm.advance(paid.price_head, try vm.store().putValue(a, rec));
    return answerRoot(a, "price", try tokens.answer(a, "price", rec));
}

/// `claim` (row /amm/claim, role user: any proven sender, the kernel's `caller`): the first claim recorded and
/// emitted; a later one refused (409 `claimed`).
fn claimSet(a: Allocator, in: Value, args: Value) !void {
    const sender = args.getBytes("caller") orelse return answerRoot(a, "claim", try tokens.refusal(a, "claim", "no-sender", "a claim is a signed request: its sender is the claimant"));
    if (claim.claimantOf(try headRecord(a, claim.head))) |held| {
        return answerRoot(a, "claim", try tokens.refusal(a, "claim", "claimed", try std.fmt.allocPrint(a, "this exchange is claimed: its admin is {s}", .{try claim.hex(a, held)})));
    }
    try vm.advance(claim.head, try vm.store().putValue(a, try claim.record(a, sender, now(in))));
    _ = try vm.emitEvent(a, try claim.event(a, sender));
    return answerRoot(a, "claim", try tokens.answer(a, "claim", try claim.result(a, sender)));
}
