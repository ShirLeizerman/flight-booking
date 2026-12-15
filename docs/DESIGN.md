# Design notes

The README covers running the system, its architecture and how the assignment maps to the code. This file
explains the decisions behind it, the grace time, the simulated payment provider and what happens on each
failure. Security is in [SECURITY.md](SECURITY.md), settings in [CONFIGURATION.md](CONFIGURATION.md).

## Product decisions (deliberate, beyond the spec)
1. **Intentional: the code is validated automatically, up to 3 times per Pay click.** A failed attempt does not have to mean the code is wrong. The cause can be in our own system: the gateway not answering within 10 s, a network error, or a worker crash in the middle of an attempt. The user should not have to type the code again for a failure that is ours. So the system tries again by itself with the same code. The user never sees how many attempts were made or why one failed, only "Processing payment…"; the count is in the worker logs and the Temporal UI. A code that is not 5 digits is rejected at once (`422`) and never retried, because retrying cannot fix it. The same goes for a payment provider's definite "this code is wrong" (`PaymentDeclined`): only failures a retry can fix are retried.
2. **Intentional: after 3 failed attempts, the user goes back to the same page and may pay again, up to 3 Pay clicks per order.** The order returns to `SEATS_HELD`: same page, same seats, the countdown still running, and an empty code field with "We could not validate your payment. Please try again." (it does not say "check your code": only the code's format is checked, before paying, so a failed cycle says nothing about the code). The user can click Pay again, which starts a new cycle of 3 automatic attempts. **The 3rd failed Pay click ends the order** (`FAILED`, seats released, "Payment failed. Your seats were released and you were not charged."), so the Pay button cannot be used to guess a 5-digit code. The order also ends (`EXPIRED`) if a cycle fails after the hold time ran out. The user is never told how many attempts or clicks were used.
3. **Intentional: the 15-minute countdown keeps running.** It is not paused during the attempts and not extended after a failure. With 14:00 left and a failed 33 s cycle, the user comes back to 13:27.
4. **A seat change restarts the countdown, as the spec asks, but an order can hold seats for at most 1 hour.** The countdown starts at the first hold; each seat change starts a fresh 15 minutes, never past first hold + `MAX_HOLD_DURATION` (1 h). Without the cap, adding and removing a seat every 14 minutes would hold seats forever. A seat kept across a change is never released in between (the flight swaps the order's holds in one step). Example: hold 1A at 10:00, add 2A at 10:05 → released at 10:20 if unpaid; keep changing seats and the hold still ends at 11:00. Sending the seats already held (the API normalizes " 1a " to "1A") is not a change and starts no new countdown; the web app does not even offer it (Update seats is disabled until the selection differs). The page says until when seats can be held, and once the countdown reaches that limit, "Changing seats won't add time". (`HOLD_REFRESH_ON_CHANGE=false` gives one countdown per order instead.)
5. **A payment that started before time ran out may finish.** If the hold expires mid-cycle, the remaining attempts still run; success books the seats, failure releases them. The cycle is cut off at `expiresAt + Grace`.
6. **Confirm seats before charging** (spec order: charge → confirm). Validate → **ConfirmSeats → Charge** → SendConfirmation. If anything fails before the charge, the user is simply not charged; we never need a refund for seats we could not deliver. (`PAYMENT_CONFIRM_BEFORE_CHARGE=false` restores the spec's order, with an automatic refund.)
7. **Cancel is not possible during a payment.** Once Pay is clicked the cycle may already have booked the seats and be charging the card; letting a cancel race it would need a refund path for a booking the user just paid for. The button is hidden while `PAYING`, and the server refuses it there too.

## Who does the retry: business logic sets the rule, the Temporal server enforces it
The spec's diagram lists "10sec timeout, 3 retry attempts" in the **Business Logic** layer, and its rule list is titled "Business Rules **Implemented by Temporal**". It gives the Temporal Server "Workflow Orchestration, Timeout Management" and the Workers "handle business logic". The code follows that split:

| Layer (spec) | Role | Code |
|---|---|---|
| Business logic | Defines the rule: 3 attempts, 10 s each, 1 s → 2 s backoff; a malformed code or a provider's definite decline is never retried | `config.PaymentPolicy` → `ValidationRetryPolicy()` (`internal/config/payment.go`) |
| Worker: workflow | Makes **one** call and gets **one** result: success as soon as any attempt passes, an error only after all attempts fail | `runPaymentCycle` (`internal/workflows/order.go`) |
| Worker: activity | Performs **one** attempt; reads the attempt number only to log it | `ValidatePayment` (`internal/activities/activities.go`) |
| Temporal Server | Counts the attempts, runs the 10 s timer for each one, waits out the backoff, schedules the next attempt | The `RetryPolicy` and `StartToCloseTimeout`, stored in the workflow history |

The attempt count is stored in Temporal's history, not in the worker's memory. A worker crash during attempt 2 leads to attempt 3, not back to attempt 1 (`make chaos`). The 10 s timeout has to be enforced by the server for the same reason: a worker that crashed or hangs cannot time itself out.

*Other option:* `MaximumAttempts: 1` plus a `for` loop with `workflow.Sleep` in the workflow. That is also durable, and it could stop retrying for a business reason, for example "the seats were lost". But it rewrites counting, backoff and timeouts that Temporal already provides, so I kept the retry policy.

## Grace time: one value, one function
`config.PaymentGrace(PaymentPolicy)` is computed once when an order starts and frozen in its input (`OrderInput.Grace`), so a deploy that changes the formula never moves the cutoff of a running order. It is used for **both** the order's hard limit on a payment cycle and the flight's backup expiry of held seats (`holdDeadline = expiresAt + Grace`). The same `PaymentPolicy` also builds the Temporal retry policy, so retries and grace can never drift apart.

```
Grace = MaxAttempts × AttemptTimeout          3 × 10s = 30s
      + backoff waits                          1s + 2s =  3s
      + ConfirmSeatsTimeout                              5s   (+ ChargeTimeout if charging first)
      + SchedulingBuffer                                 2s
      + RecoveryBudget                                  26s   = WorkflowTaskTimeout 10s
                                                                 + WorkerRestartTime 15s
                                                                 + ReplayAllowance   1s
      = 66s with the defaults
```

`RecoveryBudget` covers **one** worker crash. `make chaos` measured it: with the worker
killed (`kill -9`) during attempt 1 and restarted after 3 s, the order was confirmed
**12.9 s** after the kill (14.9 s before attempts heartbeated); with a 15 s outage, **20.5 s**, both well inside 66 s.
A crash inside an attempt costs one of the 3 tries. Temporal notices it when the heartbeats stop
(2 s heartbeat timeout, `TIMEOUT_TYPE_HEARTBEAT` in the history) instead of waiting out the 10 s attempt
timeout. Up to ~5 s more go to moving the workflow off the dead worker's sticky task queue.

Grace tunes the **user experience**, not correctness: if an outage outlasts it, the flight
refuses the late `ConfirmSeats` (its deadline passed), and because seats are confirmed before
charging the worst case is *no seats and no charge* — never *charged without seats*, never a
seat sold twice. In production, set it from the P99 of `workflow_task_schedule_to_start_latency`
and replay latency.

## The simulated payment provider: what it is and what it is not
There is no real payment provider. The worker contains a stand-in (`internal/activities/activities.go`: `ValidatePayment`,
`ChargePayment`, `RefundPayment` and `fakeProvider`) that is good enough to exercise the workflow's timeouts, retries and
idempotency, but it is **not** a model of a real provider. Its limits, and what each one means for the results described here:

**Validating the code**
| Limitation | Consequence |
|---|---|
| **The code is never checked.** Any 5-digit code passes or fails at random (the 15 % per-payment rate); only the format is checked (`422`). | Any well-formed code can succeed, and a failed cycle says nothing about the code, so the message after one is "We could not validate your payment. Please try again.", not "check your code". With a real provider that reports a wrong code, that answer would be a definite decline (`PaymentDeclined`, not retried) with its own message. |
| **It never answers "this code is wrong".** The `PaymentDeclined` path (final, not retried) exists and is tested with mocks, but the simulation never produces it. | In the running demo, every failure is retried; only the tests show a definite decline stopping the retries. |
| **Failures are independent per attempt.** Each attempt fails with 53.1 % on its own (`decideAttempt`); 10 % of failing attempts hang until the 10 s timeout. | A real outage is correlated: all 3 attempts, and many users, fail together. The 15 % rate is a property of the simulation, not a prediction of real failure rates. |
| **Validating holds no money.** | A real provider's "validate" is often an authorization hold; an abandoned one would need voiding (see "Kept on purpose / still open" in [SECURITY.md](SECURITY.md#kept-on-purpose--still-open)). |
| **No network, TLS or vault.** The "gateway" is a function call inside the worker; latency is 100–800 ms plus `PAYMENT_LATENCY`. | Network failures are only simulated as errors and hangs; tokenization is described, not built. |

**Charging and refunding**
| Limitation | Consequence |
|---|---|
| **Idempotency keys live only in the worker's memory** (`fakeProvider.charges`, one map per worker process). | A worker restart forgets every key, and two workers do not share them. A retried charge that lands on a restarted or different worker would create a **second** charge in the simulation. A real provider stores keys on its side, which is what the code relies on: the "lost reply" protection is only as good as the provider's idempotency. The crash test (`make chaos`) kills the worker during validation, not during the charge, so it does not hit this. |
| **It cannot simulate a lost reply or a charge outage.** `ChargePayment` either succeeds at once or is declined (`CHARGE_FAILURE_RATE`, default `0`); `PAYMENT_LATENCY` affects validation only. | "Charged but the reply was lost", "provider down for minutes", the slow-provider notice and the refund-on-no-answer path are covered **only by workflow tests with mocks** (`charge_test.go`), not by anything you can trigger in the running demo. |
| **A charge attempt cannot still be in flight after the workflow gives up.** The simulation answers instantly. | With a real provider, the last attempt's request can still be on its way when `PAYMENT_CHARGE_GIVE_UP_AFTER` runs out, and land **after** the refund by key: a refund of a key with no charge yet does nothing, and the late charge stands (paid, no seats). A real integration needs the provider to refuse further charges on a refunded key (a "void the key" call), or a reconciliation job that matches charges to orders by key. |
| **Refund is by idempotency key, always succeeds, instantly, and forgets the key.** A refund of a key that was never charged does nothing. | The workflow does not rely on "always succeeds": a refund that a real provider refuses or does not answer is retried until it is confirmed, and the user is told it *will be* refunded until then (failure matrix: "Refund not confirmed"). The unknown-outcome path relies on "refund by key" being safe. Many real providers refund by **charge ID**: a real integration would first look the charge up by its idempotency key (or replay the charge request with the same key to get its ID), then refund that ID, and treat "no such charge" as done. After a real refund, the same key returns the original (refunded) charge; in the simulation it would charge again. The workflow never charges with a key after refunding it, so this difference is not reached. |
| **Simplified money.** Amount in cents, no currency, no 3-D Secure / SCA step, no partial capture; charge IDs (`ch_000001`, …) restart from 1 when the worker restarts. | Charge IDs are only meaningful within one worker run. They appear only in the worker log (and its confirmation log line), never in the API or the UI, and are never used to find a charge. |
| **The confirmation is a log line.** `SendConfirmation` writes to the worker log; no e-mail is sent. | "A confirmation is on its way" means the log line was written. |

What would change with a real provider: a sandbox account behind the same three activities, keys and refunds handled on the
provider's side as above, `PaymentDeclined` mapped from its "wrong code" answer, a `VoidAuthorization` activity if
validating places a hold, and tokenization in the REST server so the code never reaches Temporal.

## Failure matrix

| Component | Failure | What the user sees | Handling |
|---|---|---|---|
| Worker | Crash / restart | A few seconds' delay | All state is in Temporal; work resumes by replay. Covered by `RecoveryBudget`; tested by `make chaos`. A crash during a validation attempt is noticed by the missing heartbeat after 2 s and the attempt is retried. |
| Payment cycle | Still running at `expiresAt + Grace` (e.g. the worker stayed down longer than the recovery budget) | "Your payment could not be completed in time. Your seats were released and you were not charged." (`EXPIRED`) | The workflow cancels the cycle and does **not** wait for the attempt to acknowledge it: validating moves no money. The cancel still reaches the running attempt on its next heartbeat, so it stops calling the gateway within ~2 s (measured live: 1.5 s). What the workflow **does** wait for is `CancelBooking`, retried until the flight confirms the seats are free. A late `ConfirmSeats` is refused by the flight (hold gone, deadline passed), and a charge already in progress is never cut off (seats are booked by then). |
| Payment gateway | Attempt fails / hangs | "Processing payment…" | 3 attempts × 10 s timeout; then "We could not validate your payment. Please try again.", or the order ends after the 3rd failed Pay click or if time is up. A provider's definite decline (`PaymentDeclined`) is not retried. |
| Operator | Cancels the workflow (Temporal UI/CLI) while the card is being charged | `CONFIRMED` if the charge succeeded, otherwise "This order was cancelled… not charged." | `onOutsideCancel` waits for the running cycle before releasing anything (the charge cannot be cancelled half-way); a successful charge keeps the booking. Users cannot reach this path: their Cancel button is refused during a payment. The workflow then **completes** (its status shows the outcome) rather than ending as Temporal "Canceled", and it still waits for any update handler that is answering a user (e.g. a `CancelOrder` releasing seats) before it finishes. |
| Flight workflow | A `HoldSeats` call gets no answer (timeout, cancel), so the order cannot know whether the flight applied it | If the flight applied it: the change succeeds as usual. If not: "Your seat change did not go through. You still hold seats 1A." If the flight cannot be reached at all: "temporary problem, please try again" | A refusal by the flight (seat taken) changed nothing. Otherwise the order asks the flight (`SyncHolds`) what it holds, and until when, and adopts that answer: the countdown ends when the flight's hold does, even if the seats were set by an earlier request than the last one sent; it never writes its old copy back (see [One owner](#one-owner-for-an-orders-seats)). If the flight cannot be asked either, the order marks its copy uncertain: before taking a payment it asks again, and if the seats differ it refuses the click with the real seats ("Your seats are 2A. Please check them and pay again.", no Pay cycle used). Every way the order ends releases whatever the flight holds for it, and the flight's backup expiry frees the seats in any case. |
| Flight workflow | A late or repeated old `HoldSeats` (sent earlier, delayed in the network) | Nothing | It names an older generation than the flight has, so the flight refuses it (`StaleHolds`) and changes nothing. A repeat of exactly what the order already holds is accepted and changes nothing, not even the backup expiry. |
| Flight workflow | `ConfirmSeats` refused because the order's copy is out of date (`StaleHolds`) | "We could not book your seats because your last seat change could not be confirmed. The seats were released and you were not charged." (`FAILED`; "…the charge was refunded" when charging first) | Nothing is booked. The amount was computed from the order's copy, and the flight books only if that copy is current, so what is booked is always what was charged. Not reachable in normal operation (a payment first settles an uncertain copy); kept as the safety net. |
| Payment provider | Charge went through but the reply was lost (tested with mocks only; the simulated provider cannot lose a reply, and keeps keys only in worker memory) | Nothing (still "Finishing your payment…") | Every attempt sends the same idempotency key `charge-<orderId>`: the retry gets the existing charge back, so the order is `CONFIRMED` with one charge, no refund. |
| Payment provider | No answer at all to the charge (outage; tested with mocks only) | "Finishing your payment…" while it retries, and after 15 s (3 charge timeouts) also "The payment provider is slow to answer. Your seats are booked and we are still trying; you don't need to do anything." (in charge-first mode without "your seats are booked"); if it never answers: "We could not confirm your payment with the payment provider. Your seats were released, and if your card was charged, the amount has been refunded." (`FAILED`) | The seats are booked and do not expire, so the charge keeps being retried with the same key for up to `PAYMENT_CHARGE_GIVE_UP_AFTER` (1 h). If the provider answers in time, the order is confirmed. If not, the outcome is **unknown**, not "declined": the charge is refunded by its key (a no-op if it never happened), then the seats are released. The refund waits at most 20 s for the provider (see "Refund not confirmed"). In charge-first mode the seats are only held, so the charge may retry only until `expiresAt + Grace` (minus the confirm step). |
| Payment provider | **Refund not confirmed**: the provider does not answer the refund within 20 s, or refuses it for good (tested with mocks only; the simulated provider always refunds) | The order ends as it would (`FAILED` / `EXPIRED`), but says the amount "**will be** refunded" until the provider confirms it, then "has been refunded" / "was refunded". It never claims a refund that did not happen | `refundWait` (20 s) keeps the order from waiting in `PAYING` on a provider outage. The failure is logged at error level and the order sets `OrderRefundPending=true` (registered like `OrderCleanupPending`; the worker checks both at startup). The workflow stays open and retries: an unanswered refund continuously, inside one activity; a refused one after 5, 10, 20, 40 min, then hourly. Refunds are retried before seat cleanups (money first). |
| Flight workflow | Slow or unavailable while the user cancels (or the hold expires, or a payment fails) | A blip (under 20 s): "Order cancelled… the seats were released", as usual. Longer: "Order cancelled… the seats **will be** released", within 20 s | Ending an order waits at most `cleanupWait` (20 s, below the API's 25 s request limit) for the flight to release the seats. If the flight has not answered by then, the order ends anyway, is marked `OrderCleanupPending=true`, and keeps retrying in the background (inside one activity, so no history grows) until the flight answers; then it says "were released", clears the mark and completes. |
| Flight workflow | Refuses a release or cancel **for good** (a non-retryable error: a bug or a deploy mismatch, not an outage) | The order ends as it would (`CANCELLED`, `EXPIRED`, `FAILED`), but says the seats "will be released" until they are, then "were released". "Not charged" stays true | Never ignored: logged at error level, and the order sets the search attribute `OrderCleanupPending=true` (find them in the UI with `OrderCleanupPending = true`; `make temporal` registers it on a new database, and the worker refuses to start without it, printing the one command that registers it on an existing one). The workflow stays open and retries after 5, 10, 20, 40 min, then hourly, so a deployed fix finishes the cleanup by itself; then it clears the mark and completes. Held seats are also freed by the flight's backup expiry meanwhile; **booked** seats (a cancel after a declined charge) have none, so only this retry frees them. |
| Payment provider | Charge declined (a definite "no", `ChargeDeclined`) | "Your payment was declined. The seats were released and you were not charged." (`FAILED`) | No money moved, so no refund. `CancelBooking` frees the seats, booked or only held (also in charge-first mode). |
| Confirmation sender | Fails | Order already `CONFIRMED` | Retries without limit; never fails the order. |
| OrderWorkflow | Terminated / stuck by a bug | Order stops | Flight's **backup expiry** frees its seats at `expiresAt + Grace`. |
| Order ↔ Flight | Race at the deadline | "No seats, not charged" at worst | Flight refuses `ConfirmSeats` after the deadline; confirm happens before charge. |
| FlightWorkflow | History grows | Nothing | `ContinueAsNew` when Temporal suggests it or after `FLIGHT_HISTORY_LIMIT` events, after in-flight updates finish. |
| Activities | Run twice | Nothing | All idempotent (keyed by order ID / stable Update ID). |
| REST server | Crash after Temporal acted | Browser retries, same result | The `Idempotency-Key` deterministically gives the same order ID / Update ID (HMAC with the server secret). Server is stateless. |
| REST server | Temporal unreachable | "Temporarily unavailable" | `503` + `Retry-After`; `/readyz` fails so a load balancer stops routing. |
| Browser | Reload / network drop / wrong clock | Resumes / "Reconnecting…" banner / correct countdown | Order ID in URL, token in this tab's `sessionStorage`; polling with banner after 2 failures; every request times out after 8 s; `serverNow` offset taken from the fastest poll. Answers can arrive out of order (a slow Pay answer after the poll that already showed `CONFIRMED`, a retry answered from its first result, a poll sent before Cancel). Every order view carries a `revision`, which the workflow moves on with each visible change, and the page ignores a view older than the one shown, and never replaces a finished order with an unfinished one. Before this, a late Pay answer could cover the confirmed booking after polling had stopped, leaving "Processing payment…" until a reload. Opening the link in another tab or device shows "can't be opened here", by design (the browser's "Duplicate tab" copies `sessionStorage`, so a duplicated tab does work). |
| Browser | A selected seat is taken by another customer before "Reserve seats" | "Seat 1A was just taken by another customer, so it was removed from your selection." | The flight refuses the reservation (`409`, nothing changes, held seats and countdown untouched). The seat map is polled every 2 s and refreshed after a refusal; selected seats that are now held or booked by someone else are dropped from the selection, and until then they are shown crossed out and can still be clicked to remove them (`takenSeats` in `web/src/logic.ts`). |
| Abuse | Request floods | `429` (the web app waits for `Retry-After`, with jitter) | Per-client token buckets (all API calls and `/readyz`, and a stricter one for new orders); IPv6 grouped by /64, and each /48 also capped as a whole so a large IPv6 block cannot fill the table; bounded limiter memory; worker concurrency limits; body size limit (`413`); strict JSON; UUID-only IDs. |
| Abuse | Seat hoarding / code guessing | Seats freed 15 min after the first hold / order fails after 3 Pay clicks | Per-order countdown, `MAX_PAYMENT_CYCLES`, order-creation limit. |
| Temporal dev server | Restart | Nothing | Run with `--db-filename` (`make temporal`). |
| **Not covered (production work)** | | | |
| FlightWorkflow | Code bug / bad deploy: the flight is stuck (its workflow task keeps failing) and answers nothing until a fix is deployed | On that flight only: seat map and seat changes answer "temporarily unavailable"; a payment ends at its grace limit, not charged; cancels and expiries still end the order within 20 s ("the seats will be released") | No order waits on it without limit: seat changes give up after 20 s, payments at `expiresAt + Grace`, releases after `cleanupWait` (then retried in the background, see above). Operators see it as many `OrderCleanupPending = true` orders on one flight, and the flight's failing workflow task in the Temporal UI. Temporal keeps the flight's state and retries its task, so deploying the fix resumes it where it stopped: it first frees every hold whose backup expiry passed meanwhile, then answers the waiting releases. Prevention: replay tests in CI, `workflow.GetVersion` / worker versioning. |
| FlightWorkflow | Terminated by an operator | **Seat map lost**; the API server then refuses to start rather than start an empty flight that would sell booked seats again | Restrict terminate permission; mirror the seat map to a DB so it can be restored. Biggest weakness of the entity-workflow choice. |
| Temporal cluster | Down | No bookings, no seat map | HA cluster / Temporal Cloud; read-only seat cache. |

## One owner for an order's seats

Before this change, two places recorded which seats an order holds: the order (`legs`) and the flight (its holds). A lost answer made them disagree, and the order "repaired" it by writing its own copy back to the flight, which can be wrong (the old seat may be gone, and the write can fail too). Now:

- **The flight is the only owner.** It keeps, per order, a *generation* that moves on with every change to that order's holds or bookings (hold, release, cancel, confirm, backup expiry). Every answer is `{generation, held, booked, heldUntil}`. The order's `legs` is only a copy of the latest answer, and so is its countdown: `expiresAt` = `heldUntil` − Grace, and before the first hold is known, first hold = `expiresAt` − 15 min. The order never assumes its last request is the one that set the seats; after a lost answer it may have been an earlier one, with an earlier deadline.
- **Changes name their base.** `HoldSeats` and `ConfirmSeats` carry `ExpectedGeneration`. The flight's update validator refuses a stale one (`StaleHolds`), and refused updates are not even written to history. Asking for exactly what the order already holds is accepted whatever the generation and changes nothing (not even the deadline), so a retry is harmless.
- **Repair by reading, not writing.** After a lost answer, the order calls `SyncHolds`: the flight answers with the order's seats and moves the generation on, which also fences off any older request still in the network. The order adopts the answer and tells the user whether the change went through.
- **Book what the owner holds.** `ConfirmSeats` has no seat list: the flight books what it holds for the order at that generation and returns it; the order shows and charges that.
- **State and deploys.** The flight's `generations` are carried across ContinueAsNew, and entries of orders that hold and booked nothing are dropped after 24 h idle. Both workflows run in the same worker binary, so they are always deployed together. Nothing has been deployed, so there are no running workflows to stay compatible with and no `workflow.GetVersion` branches; after a real deploy, changes like this one would need them, checked with the replay test.
- **Payment by analogy (not built).** The same rule would apply to the provider: before refunding an unknown charge, look it up by its idempotency key and act on the answer, instead of refunding blind.

## Design choices and trade-offs

**Why an entity workflow for seats (vs. in-memory map or a database)?**
In-memory state in the worker breaks the stateless-worker rule (lost on restart, wrong with two workers).
A database works and scales but adds a second source of truth to keep in sync with Temporal.
The flight workflow gives serialized, durable seat state with no locks and survives crashes.
Limits: one flight handles requests one at a time (tens/s — fine per flight, not for a 50k-seat flash sale; shard per cabin),
history must be trimmed with ContinueAsNew, and cross-flight queries ("all flights with 2 window seats") need a read model.

**Why polling every second, not SSE or WebSockets (intentional).** The countdown does not depend on the polling.
The server sends a fixed deadline (`expiresAt`), and the browser counts down to it on its own, 4 times a second,
corrected by the `serverNow` clock offset. The payment attempts never move that deadline, because the countdown
continues no matter how long the attempts take. So while a payment runs, the only thing the user waits for is the
status change (`PAYING` → `CONFIRMED`, back to `SEATS_HELD`, or `EXPIRED`), and seeing it up to 1 s late is not noticeable
for a payment that takes seconds. The only other thing that moves the deadline is a seat change, and that request's
response carries the new `expiresAt` immediately. SSE would add a long-lived connection, reconnect logic and proxy
settings to gain less than one second. For this exercise, polling every second is enough. The cost is one
Temporal Query per second per open order page; with many open pages at once, SSE would become worth it.

**Multi-flight orders.** The model already carries `legs[]` (today exactly one is accepted). The design for two legs:
hold legs in a fixed order (sorted by flight ID, to avoid two orders blocking each other), undo earlier legs if a later
one fails (saga), one timer for the whole order, confirm all legs before charging and `CancelBooking` on the others if one
confirm fails. A seat hold is already a self-expiring "prepare" step of two-phase commit, so no distributed lock is needed.

**Known small costs.** Every wake of the order and flight loops starts a fresh timer and cancels the old one, which adds
two history events per update even when the deadline did not change. Harmless at these volumes, so it was left as is.
