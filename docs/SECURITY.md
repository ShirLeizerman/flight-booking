# Security

What the system protects, how, and what is left open. Every finding below is fixed, except two marked
**partly mitigated** (2 and 17), which say what is still possible, and those listed under "Kept on purpose / still open".

## Review findings and fixes

| # | Finding | Fix | Where |
|---|---|---|---|
| 1 | **No access control.** Knowing an order ID (in the URL, the logs, the Temporal UI) was enough to read, change and pay for the order, and the client chose its own order ID | The server derives the order ID from the Idempotency-Key with an HMAC secret, and returns an **order access token** = HMAC(secret, order ID) once, at creation. Every order call checks it (constant-time) before reaching Temporal. Stateless: nothing is stored. The browser keeps it in `sessionStorage` for that tab only, never in the URL | `internal/api/auth.go`, `server.go` |
| 2 | **Seat hoarding.** Refreshing a hold every 14 min (or adding and removing a seat) kept seats forever; 46 orders of 9 seats can hold all 410 seats of the three flights | **Partly mitigated.** One order can hold seats for at most 1 hour in total, however often a seat change restarts its countdown (`MAX_HOLD_DURATION`), and creating orders is limited to 6/min per client (burst 3). **Still possible:** one client can hold every seat. At 6 orders a minute, one IPv4 address keeps about 90 orders open at once even without refreshing (360 if it refreshes each up to the 1-hour cap), far more than the 46 needed, and re-creating orders as they end keeps the seats held. Rate limits cannot fix this without knowing who the client is: the real fix is a cap on open orders and held seats per **account** (or a card authorization when seats are held). Without accounts, it is a known limit of this design | `order.go` `nextExpiry`, `server.go` |
| 3 | **Code guessing.** Unlimited Pay clicks made the Pay button a guessing oracle for a 5-digit code | **3 Pay clicks per order** (`MAX_PAYMENT_CYCLES`), then the order fails; a provider's definite decline (`PaymentDeclined`) is never retried | `order.go`, `config/payment.go` |
| 4 | API listened on all interfaces, plain HTTP | Default `127.0.0.1:8080`; optional TLS (`TLS_CERT_FILE`/`TLS_KEY_FILE`, TLS ≥ 1.2) with HSTS; a warning is logged when serving plain HTTP | `cmd/server`, `middleware.go` |
| 5 | No Content-Security-Policy | Strict CSP for the app (`script-src 'self'`, no inline code, `frame-ancestors 'none'`) and `default-src 'none'` for JSON; COOP and Permissions-Policy | `middleware.go` |
| 6 | Any `Content-Type` accepted | `415` unless `application/json`, which a cross-site HTML form cannot send | `server.go` `decode` |
| 7 | Rate limiter: IPv6 per address (unlimited buckets, unbounded memory); wrong behind a proxy | IPv6 keyed by /64; table capped at 100 000 clients with a shared overflow bucket; `TRUSTED_PROXIES` for `X-Forwarded-For` (right-most untrusted hop) | `middleware.go` |
| 8 | Plain gRPC to Temporal | Optional TLS / mTLS (`TEMPORAL_TLS*`); a warning is logged when unencrypted | `temporalx/dial.go` |
| 9 | Code field shown in clear text | `type="password"`, `autocomplete="off"` | `OrderPage.tsx` |
| 10 | An Idempotency-Key reused with another body (or endpoint) silently returned the first result | Update ID = HMAC(key, operation, body); an HMAC because the body can contain the code, and a plain hash of 5 digits is reversible | `auth.go` |
| 11 | Activity error messages passed to the user unfiltered | Allow-list of user-facing error types; anything else becomes a generic message | `order.go` `userError` |
| 12 | `npm install` (can change the lockfile); no vulnerability scan | `npm ci` everywhere; `make audit` runs `govulncheck` and `npm audit` | `Makefile` |
| 13 | `/readyz` said why it failed | Generic "not ready"; the reason is logged | `server.go` |
| 14 | The codec accepted unencrypted payloads, so anyone who can reach the Temporal frontend could inject plain workflow input or Update arguments: encryption gave confidentiality but not authenticity | Unencrypted payloads are refused; `ALLOW_PLAINTEXT_PAYLOADS=true` only to migrate history written before encryption | `temporalx/codec.go` |
| 15 | Failure messages and stack traces were stored in plain text in Temporal history | Encrypted too (failure converter with `EncodeCommonAttributes`); the API decodes them with the same keys | `temporalx/codec.go`, `dial.go` |
| 16 | Key files readable by other users only logged a warning (encryption key) or were not checked (HMAC secret) | Both refused at startup unless mode 600, like ssh | `config/secretfile.go` |
| 17 | Rate limiter: once the table of clients is full (100,000 entries), all new clients share one overflow bucket, so an attacker who fills it locks new users out | **Partly mitigated.** Each IPv6 /48 also has one shared bucket (8 × a client), checked first, so one /48 cannot create new /64 entries quickly. **Still possible:** every /48 gets its own entry, so an attacker with a handful of /48s (one /44, or a few free tunnel-broker allocations) can still fill the table within minutes, and from then on every new client, IPv4 or IPv6, shares the overflow bucket. A real fix: evict the least recently used entries instead of sharing an overflow bucket, add a bucket per /32, and rate-limit at the edge (load balancer or CDN), which sees more than one server | `middleware.go` |
| 18 | Unsafe settings were accepted silently: a rate of `0` turned limiting off, a burst of `0` refused everything, `TRUSTED_PROXIES=0.0.0.0/0` made `X-Forwarded-For` forgeable, `ALLOWED_ORIGINS="a, b"` never matched `b` | All refused or normalised at startup | `config/config.go` |
| 19 | A terminated flight workflow was silently replaced by an empty one on the next boot, which would sell booked seats again | Startup refuses (`WorkflowIDReusePolicy: RejectDuplicate`) and says why | `api/backend.go` |
| 20 | **Guessable Idempotency-Keys.** The key decides the order ID, and any UUID was accepted, including the nil UUID and time-based (v1) ones. A client with predictable keys could collide with another client's order and receive its access token | Only random (version 4) UUIDs are accepted as keys (`400` otherwise), and only the server's own (version 8) UUIDs as order IDs. Still true: the same key returns the same order and token again, so a key must be kept as secret as the token (the web app makes a fresh random key per action and never stores it) | `server.go` `idempotencyKey`, `validUUID` |

## Kept on purpose / still open
- **Manual refund settlement is an operator action, outside the REST API.** `cmd/ops settle-refund` makes an order stop retrying a refund and tell the customer it was refunded, so it must not be reachable by customers: it goes to Temporal directly and needs both Temporal access and the payload encryption key (the worker refuses unencrypted payloads, so the plain `temporal` CLI cannot send it). The order accepts it only while a refund is actually pending, requires the operator's name and a reference, and keeps both in its encrypted history. Still open: the name is self-declared; in production the tool would run under the operator's own Temporal identity (mTLS or SSO), and settlements would need a second person's approval.
- **No user accounts.** The token proves "I created this order", not "I am this customer". With accounts, orders would be bound to the user's session, and the token could move to an `HttpOnly; Secure; SameSite=Strict` cookie, out of reach of JavaScript.
- A token in `sessionStorage` can be read by script running on the page. The strict CSP is what stops such script from running.
- The order ID is logged in request paths; it is no longer a credential, so this is fine and useful for support.
- `/healthz` and `/readyz` are public; in production they would be reachable only from the load balancer's network.
- **Abandoned validation holds no money here, but would with a real provider.** At the grace limit (or a cancel) the running `ValidatePayment` attempt is cancelled and stops within ~2 s thanks to heartbeats, but nothing is sent to the provider. That is correct for this simulation, where validating only checks the code. Many real providers implement "validate" as an **authorization hold** on the card; abandoning one would leave a pending charge on the customer's statement. The fix is a `VoidAuthorization` activity run exactly like `CancelBooking` (disconnected context, retried until the provider confirms) whenever a cycle ends without a charge, keyed by the attempt's idempotency key so a void that races a late authorization still matches it.
- Rotating the API secret invalidates open orders' tokens (an order lives at most about an hour, so this is acceptable).

## The payment code in Temporal history: encrypted with a payload codec
**The risk.** Temporal stores everything a workflow receives or sends, and keeps it until retention deletes the closed
workflow. Without encryption, the code appeared twice in each Pay click's history, in plain text: once as the `SubmitPayment`
Update argument and once as the `ValidatePayment` activity input. Anyone with the Temporal UI (no login in dev mode), the
CLI or the database file could read it.

**The fix** (`internal/temporalx/codec.go`). The REST server and the worker both connect through `temporalx.Dial`, which
installs an AES-256-GCM `PayloadCodec`. Every payload is encrypted inside our processes before it is sent, so the
Temporal server only stores and forwards ciphertext:
- Each payload (data **and** metadata) is sealed with a random nonce. The key ID is bound as authenticated data, so
  changing the ciphertext or swapping the key ID makes decryption fail instead of returning wrong data.
- Keys come from `TEMPORAL_ENCRYPTION_KEY_FILE`, one `keyID:base64key` per line. `make keys` creates it (mode 600,
  git-ignored), and every run target depends on it. A missing or invalid file, or one that other users can read,
  stops the process at startup.
- **Rotation:** put a new key on the first line. New payloads use it; older keys stay in the file only to decrypt
  existing history.
- A payload that is not encrypted is refused on decode. History written before encryption was turned on needs
  `ALLOW_PLAINTEXT_PAYLOADS=true` until those workflows have finished (or continued-as-new, which re-encrypts the
  state of a flight). A replay test shows the effect on a real database: of 137 recorded histories, the 118 written
  before encryption fail with the setting off and all 137 replay with it on.
- The additional data binds only the key ID, so a ciphertext copied from one workflow into another still decrypts.
  Accepted: copying needs write access to the Temporal frontend, which also lets an attacker cancel workflows.
- Checked on the running system: a new order's history had 15 payloads, all `binary/encrypted`, and the code in none
  of them. `make chaos` still recovers (15.0 s).

**What the codec does not cover**, so none of these may hold a secret, and none does: workflow and Update IDs,
activity names, timer summaries and search attributes. (Failure messages are covered: they are encrypted by the failure converter.) (The payment Update ID is derived from the request body, which
contains the code, but only through an HMAC with the server secret, so the code cannot be recovered from it.) The code is validated at the REST layer and kept in a private
workflow field that the query never returns, and it is cleared once the payment cycle ends. It is still in the
(encrypted) history, as the Update argument and the validation input.

**Operational notes.**
- **Losing the key makes the stored history unreadable**, including open orders. In production the key lives in a
  KMS (key management service) or secret manager, not a file next to the code.
- The Temporal UI now shows encrypted data. To let trusted staff read it, run a codec server (the same codec behind
  login), not a shared key.
- Also needed in production: mTLS and authorization on Temporal, and a short retention period for orders.

**The production design for real card data: tokenization.** The REST server, which is where the spec's diagram places
the "Payment Gateway", would send the code straight to the payment provider's vault and pass only the returned token
to the workflow. Temporal would never see the secret at all, which also keeps it out of PCI DSS scope. I did not build
it here because it needs a real external vault. A vault inside our REST server would make that server keep state.
