# Flight Booking System — Go + Temporal + React

A user picks a flight, selects seats, holds them for 15 minutes while reviewing,
and pays with a 5-digit code. Temporal runs the booking: the seat inventory,
the hold timer, payment retries and every failure path.

More detail: [design notes and failure matrix](docs/DESIGN.md) · [security](docs/SECURITY.md) ·
[configuration](docs/CONFIGURATION.md).

## Run it

Requires Go 1.26+, Node 22.18+ (`.nvmrc`), the Temporal CLI and `openssl` (`brew install go node temporal`).
The crash test also needs `curl`, `jq` and `python3`.

```bash
make temporal   # terminal 1: Temporal dev server (persisted to .temporal/), UI on http://localhost:8233
make worker     # terminal 2: workflows + activities (creates the encryption key in .secrets/ on first run)
make server     # terminal 3: REST API on http://127.0.0.1:8080, loopback only (creates the API secret)
make web        # terminal 4: React app on http://localhost:5173
```

Or with three terminals: `make temporal`, `make worker`, `make serve` (API + built UI on http://127.0.0.1:8080).
`make help` lists every target; `make test` runs all checks; `make chaos` kills the worker mid-payment and measures
recovery (stop `make worker` first); `make audit` scans dependencies for known vulnerabilities (needs network).

### Try it
1. Pick a flight, click seats on the map, then **Reserve seats**. The 15-minute countdown starts.
2. Enter **any 5 digits** and pay. The provider is simulated: the code is not checked, and about **15 % of payments
   fail by design** to show the retry path ("We could not validate your payment. Please try again."). Pay again.
3. Open the same flight in a second tab to see your seats as held by someone else; try to take one.
4. To see a hold expire without waiting 15 minutes: `HOLD_DURATION=2m make server` (or `make demo-short`).
5. Watch the workflows in the Temporal UI (payloads show as encrypted, see [security](docs/SECURITY.md)).

## Operations

Some failures cannot be finished on the spot. The order then ends anyway, tells the user what is still to happen
("the seats **will be** released", "the amount **will be** refunded"), and keeps retrying in the background until it
is done. Such orders carry a Temporal search attribute, so operators can find them:

| Attribute | Set when | Cleared when |
|---|---|---|
| `OrderRefundPending` | The payment provider did not confirm a refund within 20 s, or refused it | The provider confirms it, or an operator settles it by hand |
| `OrderCleanupPending` | The flight did not release or cancel the order's seats within 20 s (an outage, or a flight stuck on a bug), or refused to | The flight does it (for example, once a fix is deployed) |

```bash
make ops ARGS=pending       # list orders still retrying a refund or a seat cleanup
# The provider keeps refusing a refund: refund it by hand in its dashboard, then record it.
# The order stops retrying and tells the customer the charge was refunded.
make ops ARGS='settle-refund -order <order ID> -by "<your name>" -reference <refund ID or ticket>'
```

In the Temporal UI, filter with `OrderRefundPending = true` or `OrderCleanupPending = true`. Many marked orders on
one flight point at that flight. `cmd/ops` uses Temporal directly with the payload encryption key, so it needs both;
the REST API cannot settle anything. The order refuses a settlement unless a refund is pending, and records who
settled it and the reference in its (encrypted) history. Both attributes are registered by `make temporal` on a new
database; on an existing one the worker refuses to start and prints the command that registers the missing one.

## Architecture

```
React (Vite, :5173) ──/api──▶ REST server (Go, :8080) ──SDK──▶ Temporal (:7233) ◀──poll── Worker (Go)
   polls order 1/s             stateless, access tokens,        state, timers,          FlightWorkflow ×N
   countdown from expiresAt    validation, rate limits,          history (encrypted      OrderWorkflow ×N
   token in sessionStorage     error → HTTP mapping              payloads)               activities
```

| Component | Role |
|---|---|
| `web/` | Flight list → seat map → review with live countdown → pay → result. The order ID is in the URL and the order's access token in this tab's `sessionStorage`, so a reload resumes the booking. |
| `cmd/server`, `internal/api` | No business logic and no state. Checks the order's access token, validates input, rate-limits, starts workflows, sends Updates, runs Queries. Order IDs, tokens and Update IDs are derived from a server secret, so nothing is stored. |
| `cmd/worker` | Runs both workflows and all activities. Holds no state: kill it any time. |
| `cmd/ops` | Operators' tool (`make ops`): lists orders still retrying a refund or a seat cleanup, and records a refund made by hand. Talks to Temporal directly with the encryption key; see [Operations](#operations). |
| `FlightWorkflow` (`flight-<id>`) | **Seat inventory** as an entity workflow. Owns the seat map and holds, and is the **only** owner of which seats each order holds: the order keeps a copy of the flight's last answer. |
| `OrderWorkflow` (`order-<uuid>`) | **The whole order** (the mandatory workflow): seats → hold timer → payment → confirm / expire. |

The spec's "Seat Reservation Workflow" is the hold phase of `OrderWorkflow` (timer, refresh rules, release)
together with `FlightWorkflow` (the shared inventory that makes a hold exclusive). Its "Payment Validation" is the
`ValidatePayment` activity with Temporal's retry policy.

**How the pieces talk.**
- **Browser → REST:** creating an order returns an access token; every later call about that order sends it as `Authorization: Bearer …` and is refused (`401`) without it.
- **REST → Temporal:** `ExecuteWorkflow` creates an order; `UpdateWorkflow` changes seats, starts payment and cancels (the caller gets a synchronous yes/no); `QueryWorkflow` reads order status and the seat map.
- **Order → Flight:** a workflow cannot send an Update to another workflow, so the `HoldSeats` / `ReleaseSeats` / `ConfirmSeats` / `CancelBooking` / `SyncHolds` activities call the flight's Updates through the Temporal client. The Update ID is derived from the activity ID, so an activity retry never applies twice.
- **One owner for "which seats does this order hold".** Every answer from the flight carries the order's seats and a *generation* that moves on with each change to them. The order sends the generation its change is based on, and the flight refuses a change based on an older one (`StaleHolds`), so a late or repeated old request cannot overwrite newer state. When an answer is lost, the order does not write its copy back: it asks the flight (`SyncHolds`, which also fences off older requests still on their way) and adopts the answer. `ConfirmSeats` books what the flight holds at the order's generation and returns it, and the order charges for that booking. See [DESIGN.md](docs/DESIGN.md#one-owner-for-an-orders-seats).

## How the assignment maps to the code

| Rule | Implementation |
|---|---|
| Seat inventory, no double booking | `FlightWorkflow`; its update validators reject taken seats **before** anything is recorded (`409`, the previous hold is untouched). Handlers never block, so two orders asking for one seat are strictly serialized. |
| 15-minute hold, auto-release | Durable timer in `OrderWorkflow`; on expiry the seats are released and the order is `EXPIRED`. The flight also has a backup expiry per hold. |
| Timer refresh on seat change | Every seat change restarts the 15-minute countdown (`nextExpiry`), capped at first hold + 1 hour (`MAX_HOLD_DURATION`) so adding and removing a seat cannot hold seats forever. Sending the seats already held (in any spelling) is not a change: it starts no new countdown. The page shows that limit. `HOLD_REFRESH_ON_CHANGE=false` gives one countdown per order instead. |
| Payment: 10 s timeout, 3 attempts, 15 % failure | `ValidatePayment` activity, `StartToCloseTimeout=10s` per attempt, `RetryPolicy{MaximumAttempts:3, 1s→2s backoff}`, 2 s heartbeat timeout. **15 % of payments fail** (a payment = one Pay click = up to 3 attempts): each attempt fails with 0.15^(1/3) ≈ 53.1 %. A 200 000-payment simulation test measures 14.9 %. |
| Cancel an open order (added) | `POST /api/orders/{id}/cancel` → `CancelOrder` update. Releases the seats **before it answers**, ends `CANCELLED`, nothing charged. If the flight does not answer within 20 s, it answers anyway and says the seats *will be* released (then retries, see [Operations](#operations)). Refused while a payment runs. Idempotent. |
| Real-time status | UI polls the order every second and the seat map every 2 s; the countdown runs in the browser from `expiresAt`, corrected for clock skew with `serverNow`. Every order view carries a `revision` that goes up with each visible change, so answers that arrive out of order (a slow Pay answer, a retry answered from its first result, a poll sent before a click) never move the screen back. Why polling and not SSE: [design notes](docs/DESIGN.md#design-choices-and-trade-offs). |
| Graceful failure handling | Every path ends with a clear user message: [failure matrix](docs/DESIGN.md#failure-matrix). |
| Abuse limits (added) | At most 3 Pay clicks per order; at most 1 hour of holding per order, however often the countdown restarts; 9 seats per order; new orders limited to 6 per minute per client; only the order's access token can read or change an order. |

### Where this differs from the spec
| Spec says | This system does | Why | To follow the spec exactly |
|---|---|---|---|
| "After 3 failures, **order fails** with indicative message" | One Pay click = 3 automatic attempts. If they all fail and time is left, the order returns to `SEATS_HELD` so the user can fix the code; the **3rd failed Pay click** fails the order (`FAILED`, seats released) | A mistyped code or a flaky gateway should not cost the user their seats; the 3-click limit keeps the code from being guessed | `MAX_PAYMENT_CYCLES=1` |
| "Failure (15%): Retry up to 3 times". Literally, 15 % per check | **15 % of payments** fail (each attempt ≈ 53.1 %) | A product requirement: the user sees the per-payment rate | `PAYMENT_FAILURE_RATE=0.003375` (= 0.15³) gives 15 % per attempt |
| "10sec timeout" | 10 s **per attempt**, so one Pay click takes at most 3 × 10 s + 3 s of backoff | A per-click limit would leave the 2nd and 3rd attempts almost no time after a slow 1st one | `PAYMENT_ATTEMPT_TIMEOUT` |
| "Timer refreshes on changes" | It does, but an order can hold seats for at most **1 hour** in total, from its first hold | Otherwise adding and removing a seat every 14 minutes would hold seats forever | `MAX_HOLD_DURATION` (set it very high to remove the cap) |
| "Charge user → Order Management → Confirmation" | Validate → **ConfirmSeats → Charge** → Confirmation | Never charged without seats; no refunds needed for seats we could not deliver | `PAYMENT_CONFIRM_BEFORE_CHARGE=false` (with an automatic refund) |
| No seat limit | At most **9 seats** per order (`domain.MaxSeatsPerOrder`) | One order should not be able to hold a whole flight | Change the constant |
| Diagram: "**Payment Gateway**" inside the RESTful Server | The REST server is the **payment edge**: it checks the token and the 5-digit format, turns the Idempotency-Key into the Update ID and returns `202`. The calls to the provider are **worker activities** | The same diagram puts the 10 s timeout, the retries and "Payment Processing" under Temporal and the Workers. Calling the provider from the REST server would hold an HTTP request open for up to ~33 s, and a server crash mid-payment would lose it | By **tokenization** ([security](docs/SECURITY.md)): the REST server sends the code to the provider's vault and passes only a token on. Not built: it needs a real external vault |

## API

| Method & path | Body | Notes |
|---|---|---|
| `GET /api/flights` | | Seeded flights |
| `GET /api/flights/{id}/seats?orderId=` | | Seat map: free / held / booked. With `orderId` (needs that order's token) its seats are marked `mine`. Other orders' IDs are never exposed |
| `POST /api/orders` | `{"flightId":"LY001"}` | `201` with the order **and its `accessToken`** (the only response that contains it). The order ID is derived from the `Idempotency-Key`, a random (version 4) UUID (`400` otherwise): a retried create returns the same order and token. Without the header every create is a new order. 6 per minute per client (`429`) |
| `GET /api/orders/{id}` | | Token. Status, seats, `expiresAt`, `holdLimitAt`, message, `serverNow`, `revision` (every order answer carries it; show a view only if its revision is not lower than the one shown) |
| `PUT /api/orders/{id}/seats` | `{"legs":[{"flightId":"LY001","seats":["3C"]}]}` | Token. Replaces the order's seats in one step (seats kept across the change are never released in between). A change restarts the 15-minute countdown, never past `holdLimitAt` (first hold + 1 h); sending the seats already held changes nothing, not even `expiresAt`. `409` seat taken / payment in progress / closed / hold expired |
| `POST /api/orders/{id}/payment` | `{"code":"12345"}` | Token. `202`, payment runs in the background. `422` bad code. `409` no Pay clicks left / closed. A second click while paying is a no-op |
| `POST /api/orders/{id}/cancel` | none | Token. `200` with the `CANCELLED` order, after its seats were released (or, if the flight does not answer within 20 s, saying they *will be* released). `409` while a payment is in progress / order closed. Repeating it returns the cancelled order |
| `GET /healthz`, `GET /readyz` | | Liveness / readiness (ready = Temporal reachable; the reason is logged, not returned) |

"Token" = `Authorization: Bearer <accessToken>`. A missing token, a wrong token and an order that does not exist all
get the same `401`, so the API does not reveal which orders exist. `POST`/`PUT` bodies must be
`Content-Type: application/json` (`415` otherwise) and at most 16 KB (`413`).

Errors: `{"error":{"code":"SeatUnavailable","message":"seat 3D is no longer available"}}`. Infrastructure problems
return `503` + `Retry-After` without internal details. `PUT`/`POST` accept an optional `Idempotency-Key`, which must be a
random (version 4) UUID; without one, the request is never de-duplicated. The key is turned into the
Temporal Update ID together with the operation and the exact body (HMAC with the server secret): an identical retry
is de-duplicated, and the same key with a different body is a different request. The web app retries network
errors, `429` and `503` with the same key, honouring `Retry-After`.

## Tests

`make test` runs `gofmt`, `go vet`, 142 Go tests with the race detector, and the web unit tests, type check and build.

| Where | What it proves |
|---|---|
| `internal/workflows` (Temporal test env, time-skipping) | The booking rules end to end: countdown and its refresh cap, retries and Pay-click limit, hold expiring mid-payment, cancel, two orders racing for one seat, flight backup expiry and ContinueAsNew. `grace_test.go`: what happens when a payment is cut off at `expiresAt + Grace` (cancel sent to the running attempt, not waited for; the seats freed at that moment; a charge never cut off). `charge_test.go`: unknown charge outcome → retry with the same key → refund by key → release; lost reply recovered by the key; slow-provider notice. `revision_test.go`: along a whole booking the view's revision never goes down, goes up with every visible change (including the slow-charge notice set by the payment goroutine) and stays put otherwise; a repeated update is answered with its older revision. `singleowner_test.go`: a seat change whose answer is lost is settled by asking the flight (change done, or old seats kept and the user told so); if the flight cannot be asked, the order checks before taking a payment, and releases on every way it ends; the order books by generation and charges for what the flight booked; a stale confirm books and charges nothing; sending the seats already held starts no new countdown (and, if the order is unsure of its seats, asks the flight but keeps the deadline); after lost answers, the countdown and the first-hold time come from the flight's hold, not from the last request sent. `flight_test.go` also covers generations, `SyncHolds` fencing, pruning at ContinueAsNew. `flightsim_test.go`: the flight stand-in used by the order tests is checked against the real `FlightWorkflow`, step by step. `consistency_test.go`: an operator cancel waits for running handlers, and one that arrives while a seat change or a Pay click is still asking the flight waits for it and then releases what the flight holds; grace is frozen per order. `cleanup_test.go`: a release or cancel the flight refuses for good, or a flight stuck for hours, never holds the user or the order: the cancel answers within 20 s, the order says the seats will be released, marks itself for operators and retries until the flight does it, even for booked seats; a short blip is simply waited out. `refund_test.go`: a refund the provider does not answer or refuses never keeps the order in `PAYING` and is never claimed before it happens ("will be refunded"); it is retried until confirmed, or until an operator settles it by hand (only with a pending refund, a name and a reference). |
| `internal/workflows/replay_test.go` | **Upgrade safety tool**: replays exported histories through the current code (`REPLAY_HISTORY_DIR`), so a change that would break running workflows is caught before a deploy. Skipped without histories: nothing is deployed yet, so the code carries no `workflow.GetVersion` branches; the first change after a real deploy would need them, checked with this test. |
| `internal/activities` | 200 000 simulated payments fail 15 % (±0.4 %); an attempt waiting on a gateway that never answers heartbeats, and stops right after a cancel (sent at 1.2 s; stopped well before its 10 s timeout); flight rejections become non-retryable with their type, infrastructure errors stay retryable; the fake provider's idempotency; an invalid amount is not reported as a decline. |
| `internal/api` | Access tokens on every order route; only random (version 4) Idempotency-Keys and the server's own (version 8) order IDs; Update IDs bound to operation and body; JSON-only, size limit; CORS only for configured origins, security headers; rate limits (per client, per IPv6 /48, bounded memory, idle clients forgotten); `X-Forwarded-For` only from trusted proxies; error → HTTP mapping; the Temporal backend against a mocked client (idempotent create, closed vs missing order, idempotent cancel, a closed flight stops startup). |
| `internal/config`, `internal/temporalx` | Grace covers the slowest cycle for 120 policy combinations; seat changes refresh the hold by default; unsafe settings refused; key files must be mode 600; payload and failure encryption, tampering, key rotation, plaintext refused. |
| `web/src/*.test.ts` (`npm test`, Node's test runner) | Seat-taken detection, seat names in words, countdown announcements, Idempotency-Key generation with and without `crypto.randomUUID`, which order view to show when answers arrive out of order (a late Pay answer never covers the confirmed booking). There are no component (DOM) tests. |
| `internal/integration` (`make test-integration`) | The real workflows, activities and API backend against a throwaway Temporal dev server (started from the `temporal` CLI on a free port, in memory). What only the real server does: a seat change whose reply from the flight is lost is retried with the same Update ID and answered from the first result, so the flight applies it once; when no answer arrives at all, the order asks the flight (`SyncHolds`), adopts what it holds and books that; a late, older seat change is refused by its generation; a retried request answered from its first result carries that older revision; a browser retry with the same Idempotency-Key is not run twice; an update to an order that does not exist is reported as not found. Not part of `make test`, which needs no Temporal installation. |
| `scripts/chaos-payment.sh` (`make chaos`) | Real crash test: `kill -9` the worker during a payment attempt, restart it 3 s later; the order was confirmed about 13 s after the kill (13.0 s in the last run). |

## What I would do next
A real payment provider's sandbox in place of the simulated one ([its limits](docs/DESIGN.md#the-simulated-payment-provider-what-it-is-and-what-it-is-not));
user accounts with orders bound to the session (token in an HttpOnly cookie); KMS-managed keys and a codec server for
the Temporal UI; tokenizing the payment code; a seat-map read model in a database so a flight can be restored;
replay tests with committed histories in CI; component tests and ESLint (react-hooks, jsx-a11y) for the web app;
Prometheus metrics; docker-compose; SSE once many order pages are open at once; the multi-flight saga.
