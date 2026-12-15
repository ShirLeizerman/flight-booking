# Configuration

Every setting is an environment variable, read once at startup. Invalid or unsafe values stop the process with a
message saying which variable is wrong. Payment settings are copied into each order when it starts, so changing
them affects new orders only.


| Variable | Default | |
|---|---|---|
| `HOLD_DURATION` | `15m` | Seat hold |
| `PAYMENT_MAX_ATTEMPTS`, `PAYMENT_ATTEMPT_TIMEOUT` | `3`, `10s` | Validation attempts |
| `PAYMENT_RETRY_INITIAL_INTERVAL`, `PAYMENT_RETRY_BACKOFF`, `PAYMENT_RETRY_MAX_INTERVAL` | `1s`, `2`, `5s` | Backoff |
| `PAYMENT_HEARTBEAT_TIMEOUT` | `2s` | A validation attempt heartbeats while it waits for the gateway: a cancelled payment stops within ~2 s instead of running on to its 10 s timeout, and a worker that dies mid-attempt is noticed after 2 s. `0` disables it; must be below `PAYMENT_ATTEMPT_TIMEOUT` |
| `PAYMENT_CONFIRM_BEFORE_CHARGE` | `true` | Step order |
| `CONFIRM_SEATS_TIMEOUT`, `CHARGE_TIMEOUT`, `SCHEDULING_BUFFER` | `5s`, `5s`, `2s` | Grace inputs |
| `PAYMENT_CHARGE_GIVE_UP_AFTER` | `1h` | How long an unanswered charge is retried (same idempotency key) before it is refunded by its key and the seats released. Not part of Grace: booked seats have no deadline. Must be at least `CHARGE_TIMEOUT` |
| `WORKFLOW_TASK_TIMEOUT`, `WORKER_RESTART_TIME`, `REPLAY_ALLOWANCE` | `10s`, `15s`, `1s` | Recovery budget |
| `PAYMENT_FAILURE_RATE`, `PAYMENT_SLOW_SHARE`, `PAYMENT_LATENCY` | `0.15`, `0.1`, `0` | Simulation (worker): share of **payments** that fail validation; share of failing attempts that hang; extra latency per validation attempt (not the charge). See "The simulated payment provider" in [DESIGN.md](DESIGN.md) |
| `CHARGE_FAILURE_RATE` | `0` | Simulation (worker): share of charges the fake provider declines (a definite "no"). There is no setting for a lost reply or a charge outage |
| `HOLD_REFRESH_ON_CHANGE` | `true` | `true` = every seat change restarts the countdown, as the spec asks (capped by `MAX_HOLD_DURATION`); `false` = one countdown per order, from the first hold |
| `MAX_HOLD_DURATION` | `1h` | With refresh on: total hold per order, however often it is refreshed |
| `MAX_PAYMENT_CYCLES` | `3` | Pay clicks per order (each up to `PAYMENT_MAX_ATTEMPTS` automatic attempts) |
| `RATE_LIMIT_RPS`, `RATE_LIMIT_BURST` | `10`, `30` | Per client, all API calls and `/readyz` (must be positive) |
| `ORDER_CREATE_PER_MINUTE`, `ORDER_CREATE_BURST` | `6`, `3` | Per client, new orders (must be positive) |
| `TRUSTED_PROXIES` | (none) | CIDRs of our reverse proxies; only their `X-Forwarded-For` is believed. A catch-all (`0.0.0.0/0`, `::/0`) is refused |
| `HTTP_ADDR` | `127.0.0.1:8080` | Use `:8080` only behind a TLS proxy (e.g. in a container) |
| `TLS_CERT_FILE`, `TLS_KEY_FILE` | (none) | Serve HTTPS directly; enables HSTS |
| `ALLOWED_ORIGINS` | `http://localhost:5173` | CORS; comma-separated origins (spaces are trimmed, `*` is refused) |
| `API_SECRET_FILE` | `.secrets/api-hmac.key` | HMAC secret for order IDs, access tokens and Update IDs (`make keys`); REST server only; must be mode 600 |
| `TEMPORAL_HOSTPORT`, `TEMPORAL_NAMESPACE` | `localhost:7233`, `default` | |
| `TEMPORAL_TLS`, `TEMPORAL_TLS_CERT_FILE`, `TEMPORAL_TLS_KEY_FILE`, `TEMPORAL_TLS_CA_FILE`, `TEMPORAL_TLS_SERVER_NAME` | off | TLS / mTLS to Temporal |
| `TEMPORAL_ENCRYPTION_KEY_FILE` | `.secrets/temporal-encryption.keys` | Payload encryption keys (`make keys`); required by server and worker; must be mode 600 |
| `ALLOW_PLAINTEXT_PAYLOADS` | `false` | Accept unencrypted payloads. Only to run workflows started before encryption was turned on; see [SECURITY.md](SECURITY.md) |
| `STATIC_DIR` | (none) | Serve the built web app from this folder (`make serve` sets `web/dist`) |
| `WORKER_MAX_CONCURRENT_ACTIVITIES`, `WORKER_MAX_CONCURRENT_WORKFLOW_TASKS` | `200`, `100` | Worker concurrency limits |
| `FLIGHT_HISTORY_LIMIT` | `5000` | A flight workflow continues-as-new after this many history events (at least 100) |
