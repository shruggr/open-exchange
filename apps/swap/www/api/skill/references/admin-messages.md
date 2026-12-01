# Administering an Open Exchange

skein next (open-exchange `next`, plan-ox-port PX4/PX5): no messages and no boxes. The admin's
changes are signed REQUESTS to the swap app's rows; the client sends them.

## Roles

- **root**: the host's key (`SKEIN_KEY_FILE` in `$SKEIN_HOME`). Owns `swap`, every token
  instance and `discovery`. On skein next root passes only a row that names root: it does NOT
  configure the exchange (David 2026-11-30: the host's key is never used as the admin).
- **admin**: the first wallet to send `claim` (the row `POST /amm/claim`, role user: any signed
  sender). The host grants it the role `amm.admin` on `swap`. It configures and enables; it is not
  root. A second claim is refused 409 `claimed`: to get the admin role back, start again in a fresh
  `SKEIN_HOME`.
- Read the claim at `GET <origin>/amm/admin` → `{claimant, since}` or `{}`. `isRoot(key)` is
  true for the claimant only.

The row `POST /amm/configure` is gated by `amm.admin` (anyone else, the host's key included:
403 `ERR_FORBIDDEN`). Each request is BRC-104-signed by the sending wallet (AuthFetch), body
dag-cbor `{fn, args}`, answered dag-cbor `{fn, result}` (200) or `{fn, error: {code, message}}`
(400; 409 `claimed`); the host's own refusals are JSON `{status: "error", code, description}`.
AuthFetch hands the caller no content-type: read a CBOR map as dag-cbor, else JSON. Send them
through the client (each method below), never by hand.

## Requests (swap's app `amm`, row `/amm/configure`) and the client calls

Table from the open-exchange README. "Verified" = run through the client against a next host
(scripts/accept/ox-accept.ts, "swap's pages: the page client").

| `fn` | client call | swap records | event | the host does | verified |
|---|---|---|---|---|---|
| `claim` (row `/amm/claim`, any signed sender, first only) | `claimExchange()` | `{claimant, since}` under `amm/claim` | `amm/claim {claimant}` | grants `amm.admin` to the claimant (root's request to `/kernel/grant`) | yes |
| `defaults {terms?, market?}` | `setDefaultTerms(t)`, `clearDefaultTerms()`, `setDefaultMarket(minCommissionBps)`, `clearDefaultMarket()` | `amm/defaults` | none | the next `amm/token/<id>` enable carries them | yes (terms) |
| `terms {tokenId, terms \| null}` | `setTokenTerms(id, t \| null)` | nothing (the instance's `amm/terms` is the record) | `amm/token-terms/<id>` | sends root's request `/amm/validator {fn: "terms"}` to the instance; not replayed at start | yes |
| `discovery {on}` | `setDiscovery(on)` | `{on, since}` under `amm/discovery` | `amm/discovery {on}` | starts / stops `discovery` | yes |
| `enable {tokenId, beef?}` | `enableToken(id)` | row `enabled` under `amm/tokens`, the BEEF kept (the row's check has the chain app validate it first: 400 `ERR_BEEF` / `ERR_BAD_DEPLOY`) | `amm/token/<id> {state: "enabled", tokenId, beef, terms?, market?}` | creates or starts the instance (below) | yes |
| `disable {tokenId}` | `disableToken(id)` | row `disabled` | `amm/token/<id> {state: "disabled"}` | stops the instance; never removes it | yes |
| `price {sats \| null}` | `setEnablePrice(sats \| null)` | `{sats}` under `amm/enable-price` (read as `enablePriceSats` on `/amm/defaults`) | none | nothing | yes |

Reads for the admin: `defaults()`, `tokenTerms(id)`, `validatorTerms(id)`, `discoveryState()`,
`exchangeBalance()` (read-only `{sats, outputs}`: what the paid enables paid in; there is no
withdraw), `claimStatus()`, `isRoot(key)`.

## Terms: two spellings

`TermsInput` (what the client takes):

```ts
{ lpBps: 35, validatorBps: 10, commissionBps: 5, minLegSats: 100_000 }
```

The wire and every read (`/amm/defaults`, `/@<token>/amm/terms`, `tokenTerms`) say
`{lpFeeBps, validatorFeeBps, commissionBps, minLegSats}`. Passing the wire names to
`setDefaultTerms` / `setTokenTerms` is a silent mistake. Basis points are integers 0..10000;
`minLegSats` is the validator's minimum leg on the sats side (absent or 0: none).

## The admin sequence (fresh exchange)

Order matters. Run `examples/admin-setup.ts`, or:

```ts
await client.claimExchange();                                    // 1. become admin
await client.setDefaultTerms({ lpBps: 35, validatorBps: 10, commissionBps: 5, minLegSats: 100_000 }); // 2.
await client.setDiscovery(true);                                 // 3. deploys must be indexed
await client.enableToken(tokenId);                               // 4a. admin enable, free
await client.setEnablePrice(100_000_000);                        // 4b. or sell listings (sats; null = off)
```

- Set terms BEFORE enabling. A token enabled with no terms answers `validatorTerms` with no
  validator (`hasTerms(t) === false`, text "This exchange validates nothing: no terms are set.")
  and refuses pool deploys. Fix an already-enabled token with `setTokenTerms(id, terms)`.
- `enableToken` finds the deploy BEEF in the wallet (the deployer's basket) else at
  `/@discovery/1color/<token>/deploy`, so discovery must be on and have seen the deploy.

## What an enable does on the host (docs)

New token (skein next): create instance `<tokenId>` from image `token`, owned by the host's key →
the deploy BEEF as the event `amm/deploy` (its check has the chain app validate it; the setup step
registers `tm_color_<id>`, `ls_color_<id>`, `ls_amm_<id>`) → the deploy delivered to the
instance's `/amm/sync` → the instance started with its three names → root's requests
`/amm/validator {fn: "terms"}` and `/amm/market {fn: "market"}`. A refused deploy: the
instance stays stopped. Existing instance: a stopped one is started; one with no
token gets its deploy fed in. Every reaction is idempotent. At start the host reconciles its
instance table with swap's `amm/tokens` and `amm/discovery` heads.

## The paid enable (any signed wallet)

`enableTokenPaid(tokenId, {deployBeef?})` does it all: reads `enablePriceSats` from
`/amm/defaults`, builds a BRC-29 payment to the exchange as a protected noSend (BRC-177 label
`p nosend expiry seconds 600`: the wallet reclaims it if nobody sends it in 600 s), puts the
deploy and payment in ONE BEEF, and `POST`s `/amm/enable?tokenId=&paymentTxid=&paymentVout=&
derivationPrefix=&derivationSuffix=` signed (BRC-104). The exchange internalizes the payment,
which broadcasts it. On any refusal the client aborts the unsent payment (`abortAction`).
Wallet prompts: one for the BRC-177 label, one for the spend. Cost: the price plus two small
fees. The hosted testnet price is 1 BSV (`enablePriceSats` 100000000). Default terms apply.

Refusals arrive as `ClientError` kind `refused`, message `"<CODE>: <text>"`:

| code | status | meaning |
|---|---|---|
| `ERR_PAID_ENABLE_OFF` | 403 | no price set; only the admin enables |
| `ERR_BAD_REQUEST` | 400 | no `tokenId` |
| `ERR_TOKEN_ENABLED` | 409 | already listed |
| `ERR_TOKEN_DISABLED` | 409 | the admin disabled it; only the admin re-enables |
| `ERR_BAD_DEPLOY` | 400 | the BEEF holds no deploy of that token |
| `ERR_PAYMENT_REQUIRED` | 402 | no payment named or not in the BEEF |
| `ERR_PAYMENT_TOO_SMALL` | 402 | under the price: re-read the price |
| `ERR_PAYMENT_REPLAYED` | 409 | the exchange already holds that payment |
| `ERR_INVALID_PAYMENT` | 400 | the output does not pay the key derived for the signer |
| `ERR_BEEF` | 400 | the BEEF did not validate (the chain app, at the row's check) |

skein next: a 402 carries no `satoshisRequired` field (a check answers only `{status: "error",
code, description}`; the description names `satoshisRequired <n>`). The price is
`enablePriceSats` on `GET /amm/defaults`; the client reads it again on a 402 and says it. The
stock AuthFetch throws on a 402 that is not its own payment wire: the client maps that to
`ERR_PAYMENT_REQUIRED`.

Parse the code: `/^([A-Z_]+):\s*(.*)$/s.exec(e.message)`.

## Upgrading a host (docs)

`npx open-exchange@<newer> run` (or `npm install -g open-exchange@latest`), then restart. At
start the host installs the packaged swap app into `swap` as root when its version differs, so
the pages follow the package.
