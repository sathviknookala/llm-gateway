# llmgw

LLM gateway with a double-entry credit ledger and a Postgres-backed job queue.

**Status:** milestones 1–7 implemented: the ledger (schema, API, concurrency tests, a Hypothesis state machine); the synchronous path, an OpenAI-compatible streaming endpoint that holds credits up front and settles exact usage, tested against a deterministic mock provider; Redis rate limits per team and a shared provider budget per model; a sweeper that expires abandoned holds; a Postgres job queue with atomic enqueue, fenced leases, retries, dead letters and retry-loss accounting; a deployable stack (one container image, Docker Compose, Caddy) with Prometheus metrics, alerts, a Grafana dashboard, JSON logs, and a stated load test and fault test ([bench/RESULTS.md](bench/RESULTS.md)); fair scheduling: weighted fair queuing across teams in tokens, a reserve of the provider budget for interactive calls, AIMD on provider 429s, and a stated comparison of FIFO, round robin and fair queuing; signed webhooks for finished jobs through a transactional outbox; and a reconciler that compares the books with the provider's usage export and can post corrections (tested against the mock's export, and run once against OpenAI's: 311 finished calls matched token for token). Every load, fault and scheduling number is test traffic against the mock provider.

## Layout

| Path | What |
|---|---|
| `db/migrations/` | Flyway migrations, plain SQL only (tests apply them without Flyway, so no `${placeholders}`) |
| `src/llmgw/ledger/` | Ledger operations: accounts, idempotent postings, holds, and `check_ledger` |
| `src/llmgw/gateway/` | `POST /v1/chat/completions`: authenticate, hold, stream through, settle; `POST /v1/jobs`, `GET /v1/jobs/{id}` |
| `src/llmgw/jobs/` | Job queue operations, fair scheduling (`sched.py`) and the worker |
| `src/llmgw/ratelimit.py` | Redis token buckets: per-team limits, the shared provider budget, the interactive reserve and AIMD |
| `src/llmgw/sweeper.py` | Expires holds nobody closed, reclaims lost job leases, dead-letters overdue jobs |
| `src/llmgw/webhooks.py` | The webhook outbox and its signed, at-least-once delivery (runs in the sweeper process) |
| `src/llmgw/calls.py`, `reconcile.py` | One record per provider call, and the reconciler that compares them with the provider's usage export |
| `src/llmgw/pricing.py` | Price table and token estimates |
| `src/llmgw/mock_provider.py`, `mock_scenario.py` | Deterministic OpenAI-compatible provider with injectable faults and seeded scenario files |
| `src/llmgw/db.py` | asyncpg pool and transaction helpers |
| `tests/ledger/` | Schema invariant tests, operation tests, concurrency tests, Hypothesis state machine |
| `tests/gateway/` | End-to-end tests against the mock provider on real sockets |
| `tests/jobs/` | Queue operations, sweeper passes and the worker against Postgres and the mock |
| `tests/test_ratelimit.py`, `tests/test_sweeper.py` | Limiter against real Redis; sweeper against real Postgres |
| `tests/test_reconcile.py` | The reconciler against the mock's usage export |
| `src/llmgw/metrics.py`, `looplag.py`, `stats.py`, `logs.py` | Prometheus metrics, event-loop lag, database gauges and the periodic ledger check, JSON logging |
| `tests/test_cli.py` | CLI modes as real processes, including SIGTERM mid-stream |
| `Dockerfile`, `docker-compose.yml`, `ops/` | One image for every mode; the Compose stack with Prometheus, alert rules and Grafana |
| `deploy/` | Single-VM deploy overlay (Caddy for TLS), script and setup notes |
| `bench/` | k6 load test, fault harness with toxiproxy, scheduling scenarios and their runner, and the stated results |

## Invariants enforced by the database

- Every posting's entries sum to zero, with at least two entries (deferred constraint trigger, checked at `COMMIT`).
- `entries` and `postings` are append-only (triggers reject `UPDATE` and `DELETE`).
- Each account's balance row is updated by a trigger in the same transaction as its entries, and a `CHECK` keeps every balance except the `external` funding account at or above zero.
- A hold's state, closing posting, and settled amount stay consistent (`CHECK`s on `holds`).
- A job has exactly one hold; a job's lease, result and finish time match its state (`CHECK`s on `jobs`); each attempt is recorded once and backs at most one retry-loss posting.
- A provider call is recorded once per synchronous hold and once per job attempt; a finished job has at most one webhook event.
- Reconciliation runs and their lines are append-only, and a line's drift always equals export cost minus what was booked and already corrected.

On top of that, `llmgw.ledger.checks.check_ledger` verifies the whole ledger: balances match their entries, every posting balances, team held balances match open holds, every hold and close posting has its hold row, every retry-loss posting has its job attempt, every job's hold is open while the job is live and closed the matching way once it finishes, every recorded provider call matches its hold or attempt, and every correction equals the lines that explain it.

## Running

Requires [uv](https://docs.astral.sh/uv/) and Docker.

```bash
uv sync
uv run pytest
```

Tests start a throwaway Postgres and Redis with testcontainers. For a local database with migrations applied:

```bash
docker compose up -d postgres && docker compose run --rm flyway
```

## The synchronous path

Every request places a hold for its worst case (estimated prompt plus the output cap), streams the provider's bytes through untouched, and closes the hold exactly once:

| What happened | Hold closes as |
|---|---|
| Stream finished with a usage block | settle at exact cost (capped at the hold, flagged if above it) |
| Provider unreachable, or answered with an error status | release, full refund |
| Client disconnected, upstream cut off, timeout, or no usage block | settle on prompt estimate plus counted output, flagged for reconciliation |

The close runs in its own task under a shielded cancel scope, so a cancelled request still settles. Tests cover each row, cancellation of the request task, and concurrent mixed traffic.

To try it locally, start the database and apply migrations, then start the mock provider:

```bash
docker compose up -d postgres && docker compose run --rm flyway
uv run llmgw mock-provider &
```

Create an org with funded teams; this prints each team's id and API key (amounts in micro-credits):

```bash
uv run llmgw seed --org demo --teams 1 --fund 10000000 --grant 1000000
```

Further keys for an existing team: `uv run llmgw create-key --team-id N`. Then start the gateway and stream a reply (the hold settles at the mock's reported usage):

```bash
uv run llmgw gateway &
curl -N localhost:8000/v1/chat/completions -H "authorization: Bearer $KEY" \
  -d '{"model": "mock-small", "messages": [{"role": "user", "content": "hello"}], "stream": true}'
```

## Rate limits

With `LLMGW_REDIS_URL` set, each request is checked against token buckets in Redis before its hold is placed:

| Bucket | Setting | Refused with |
|---|---|---|
| Team tokens and requests per minute (same for every team) | `LLMGW_TEAM_TPM`, `LLMGW_TEAM_RPM` | 429 `team_rate_limited` |
| Per-model provider budget, shared by all teams | `LLMGW_PROVIDER_LIMITS='{"mock-small": {"tpm": 200000, "rpm": 500}}'` | 429 `provider_budget_exhausted` |

A request is charged its worst case (estimated prompt plus the output cap, the same number that sizes the hold) against every bucket at once, all or nothing, and the unused part is refunded when the call ends. A request that could never fit a bucket gets 400 `request_exceeds_rate_limit`. If Redis is unreachable the gateway lets requests through: rate limiting goes loose for a while, but the ledger stays correct.

Every bucket starts full and refills over `LLMGW_RATE_WINDOW_S` (default 60; shorten it only to compress time in experiments, since the limits are then per that window). So against a provider that counts fixed one-minute windows, the gateway can admit up to twice its budget in one window: set the budget to half the provider's limit to rule out 429s from that.

**Interactive reserve.** Job workers (batch) can't take a model bucket below `LLMGW_INTERACTIVE_RESERVE` (default 0.2) of its capacity; synchronous calls can use all of it. Batch still gets the whole refill rate when interactive traffic is idle: what's kept back is burst room, so a spike of interactive calls during a batch backlog finds budget waiting. A job that would only fit inside the reserve is refused at submit.

**Adapting to the provider (AIMD).** When the provider answers 429, the gateway or worker that saw it halves that model's buckets (capacity and refill) and pauses the model until the provider's `retry-after`; while paused, synchronous calls get 429 `provider_budget_exhausted` and workers stop leasing that model's jobs. The scale then grows back linearly. So a configured budget is an upper bound that the gateway shrinks to whatever the provider actually allows.

| Setting | Default | |
|---|---|---|
| `LLMGW_AIMD_DECREASE` | 0.5 | scale multiplier per provider 429 |
| `LLMGW_AIMD_COOLDOWN_S` | 1 | at most one cut per cooldown (a burst of 429s is one signal) |
| `LLMGW_AIMD_MIN_SCALE` | 0.1 | floor |
| `LLMGW_AIMD_INCREASE_PER_S` | 0.01 | linear recovery (0.5 back to 1.0 in 50 s) |

The mock provider can enforce its own limits (`LLMGW_MOCK_TPM`, `LLMGW_MOCK_RPM`), returning 429 like a real provider. A test checks that a gateway budget below the provider's limit means the provider never refuses. With `LLMGW_MOCK_SCENARIO` it loads a seeded scenario file (output-length distributions per job type, latency, limits, fault rates, the limit window, and timed events such as cutting the limit mid-run); see `src/llmgw/mock_scenario.py` and `bench/scenarios/`.

## The job queue

`POST /v1/jobs` takes the same body as chat completions, without streaming. The job's hold (estimated prompt plus the output cap) and the job row are written in one Postgres transaction, so a job never exists without its hold or the other way round. The response is 202 with the job; poll `GET /v1/jobs/{id}` for its state and, once it succeeded, its `chat.completion` result. An `Idempotency-Key` header makes a resubmit return the stored job (200), or 409 if the body differs.

```bash
uv run llmgw worker &
curl localhost:8000/v1/jobs -H "authorization: Bearer $KEY" \
  -d '{"model": "mock-small", "messages": [{"role": "user", "content": "classify this"}]}'
curl localhost:8000/v1/jobs/1 -H "authorization: Bearer $KEY"
```

Workers lease jobs with `FOR UPDATE SKIP LOCKED` and renew the lease with a heartbeat while the call runs. Every lease bumps a fencing token; a worker that lost its lease can't settle, requeue or fail the job, only report its cost. Each attempt ends one of these ways:

| What happened | Job | Ledger |
|---|---|---|
| Stream finished | `succeeded`, result stored | hold settled at usage (or a flagged estimate), in the same transaction |
| Provider unreachable, 429, 5xx | queued again after backoff | nothing: providers don't bill those |
| Stream cut, timeout, lease lost, worker shut down | queued again after backoff | the counted estimate is posted to the org's `retry_loss` account, flagged; the team isn't charged |
| Provider 4xx | `failed` | hold released |
| Out of attempts, or past the deadline | `dead` | hold released |
| Rate limit refused before sending | queued again, attempt given back | nothing |

The team pays only for the attempt that succeeds. Retry losses are posted against the org's `external` account, so they can't fail when the org pool is empty; org spend to reconcile against the provider's bill is provider spend plus retry loss (see [Reconciliation](#reconciliation)).

| Setting | Default | |
|---|---|---|
| `LLMGW_JOB_MAX_ATTEMPTS` | 5 | attempts before a job goes `dead` |
| `LLMGW_JOB_TTL_S` | 86400 | deadline from submission |
| `LLMGW_JOB_LEASE_S`, `LLMGW_JOB_HEARTBEAT_S` | 30, 10 | lease length and renewal interval (heartbeat ≤ half the lease) |
| `LLMGW_JOB_RETRY_BASE_S`, `LLMGW_JOB_RETRY_CAP_S` | 1, 60 | full-jitter backoff, at least the provider's `retry-after` |
| `LLMGW_WORKER_CONCURRENCY`, `LLMGW_WORKER_POLL_S` | 8, 1 | jobs in flight per worker process, idle poll interval |
| `LLMGW_WORKER_ID` | `host:pid` | recorded on leased jobs |

### Scheduling

Which queued job a worker leases next is set by `LLMGW_SCHED_POLICY`:

- `wfq` (default): weighted fair queuing across teams, in tokens. Each team has a virtual time; leasing a job adds its estimate (prompt estimate plus the output cap) divided by the team's weight, and the next lease goes to the team whose next job would finish earliest in virtual time. When the attempt is over, the charge is corrected to the tokens the provider actually used: schedule on estimates, correct on actuals. A team that bursts 5,000 jobs can't starve one that submits 5, one huge job can't jump ahead of a stream of small ones, and a team that was idle rejoins at the current virtual time rather than cashing in its idle period.
- `rr`: round robin over teams with a ready job, one job each, ignoring size and weight.
- `fifo`: oldest ready job first.

Weights are per team (`teams.weight`): `llmgw seed --weights 1,1,3`, or `llmgw set-weight --team-id N --weight W`. A team refused by its own rate limit is skipped until it can fit, so it can't hold up the others. Fair leases take one Postgres advisory lock, so each pick sees the previous one's charge (exact, at a few hundred leases per second); jobs record `started_at`, their first lease.

## Webhooks

A team can have one endpoint, set by an operator. When one of its jobs ends (`succeeded`, `failed` or `dead`), an event is written in the same transaction and delivered from there, so an event is never lost and never sent for a job that didn't end.

```bash
uv run llmgw set-webhook --team-id 1 --url https://example.com/llmgw   # prints the signing secret, once
```

Changing the URL keeps the secret; `--rotate-secret` replaces it, `--remove` deletes the webhook, and `--allow-http` permits a plain `http://` URL for local testing. The body names the job and its state; fetch the result with `GET /v1/jobs/{id}`:

```json
{"type": "job.succeeded", "timestamp": "2026-12-22T10:00:00+00:00", "data": {"job_id": 1, "state": "succeeded"}}
```

Messages follow [Standard Webhooks](https://www.standardwebhooks.com/), so its libraries can verify them. By hand: `webhook-signature` is `v1,` plus the base64 HMAC-SHA256 of `{webhook-id}.{webhook-timestamp}.{body}`, keyed with the base64-decoded part of the secret after `whsec_`. Reject old timestamps.

Delivery is **at least once**: deduplicate on `webhook-id`, which stays the same across retries. Any 2xx within `LLMGW_WEBHOOK_TIMEOUT_S` counts as delivered; redirects are not followed. Anything else is retried with backoff and jitter, about five hours in all by default, and then the event is marked `dead`. Events can arrive out of order.

| Setting | Default | |
|---|---|---|
| `LLMGW_WEBHOOK_TIMEOUT_S`, `LLMGW_WEBHOOK_LEASE_S` | 10, 30 | one attempt's deadline; how long an attempt owns its event (must exceed the timeout plus `LLMGW_SETTLE_TIMEOUT_S`) |
| `LLMGW_WEBHOOK_MAX_ATTEMPTS` | 15 | attempts before an event is `dead` |
| `LLMGW_WEBHOOK_RETRY_BASE_S`, `LLMGW_WEBHOOK_RETRY_CAP_S` | 10, 3600 | doubling backoff |
| `LLMGW_WEBHOOK_CONCURRENCY`, `LLMGW_WEBHOOK_PER_TEAM` | 8, 2 | attempts in flight per sweeper process, and per team, so one slow receiver can't take every slot |
| `LLMGW_WEBHOOK_POLL_S` | 1 | idle poll interval |

## Reconciliation

The books can differ from what the provider bills: a cut stream is charged on an estimate, a call above its hold is capped, and a call whose process died was never booked. Each provider call is recorded with its model, tokens and price in the same transaction as its ledger write, and the reconciler compares those records with the provider's usage export (OpenAI's `/v1/organization/usage/completions`; the mock serves the same shape), per model and hour, at our own prices.

```bash
uv run llmgw reconciler --org-id 1            # report on the last 72 whole hours that are old enough
uv run llmgw reconciler --org-id 1 --apply    # also post corrections
```

It is a one-shot command meant for a daily cron (in Compose: `docker compose --profile stack run --rm sweeper reconciler --org-id 1`). `--from` and `--to` pick a window of whole UTC hours. It exits 0 when nothing is off or corrections were posted, 1 when a report found drift or a reason `--apply` would refuse, and 2 when it was refused or failed.

`--apply` posts one correction per model between the org's `external` and `provider_spend` accounts. Team balances never change: an export only has totals, so it can't show whose call was misjudged. Each run subtracts earlier corrections, so running it again, over an overlapping window, or after late export data posts only the difference.

It writes nothing and says why if:

- another org made calls in the window (use one org per provider key), or another reconciler is running;
- a call in the window is still open or was made before calls were recorded (the message gives the earliest usable `--from`);
- the export has no usage for an hour we have reported calls in (`--allow-missing-hours` overrides), or names a model with no price (`LLMGW_PRICES`, `LLMGW_MODEL_ALIASES`);
- drift is above `--max-drift-pct` (5) of the booked cost, since an empty export or the wrong key looks just like that (`inf` removes the limit);
- a negative correction would take `provider_spend` below zero, which can happen when most of the cost was booked to `retry_loss`.

| Setting | Default | |
|---|---|---|
| `LLMGW_USAGE_URL`, `LLMGW_USAGE_API_KEY` | the upstream URL, none | where the export is, and its key (OpenAI needs an admin key) |
| `LLMGW_USAGE_PROJECT_IDS` | all | comma-separated projects to read |
| `LLMGW_MODEL_ALIASES` | `{}` | JSON, export model name → the name it is priced under |
| `LLMGW_RECONCILE_LAG_S` | 7200 | how old an hour must be; at least `LLMGW_HOLD_TTL_S` |

Not covered: cached-token discounts (cached tokens are shown, and priced as normal input) and the provider's invoice in dollars. Prices are whole micro-credits per token, so for a cheap real model pick a credit worth less than a dollar: at $0.15 per million input tokens and 1 credit = $0.01, a token costs 15 micro-credits.

## The sweeper

`uv run llmgw sweeper` runs every `LLMGW_SWEEP_INTERVAL_S` (default 5 s), one row per transaction under `FOR UPDATE SKIP LOCKED`, so rows being worked on are skipped and several sweepers can run at once:

- expires holds past their `expires_at`, returning the credits to the team: the backstop for a close that failed or a gateway that died mid-stream. Job holds are left to the job paths;
- reclaims jobs whose lease expired (a worker died), recording the attempt as lost and queueing the job again, or dead-lettering it when it is out of attempts;
- dead-letters queued jobs past their deadline and releases their holds.

The same process delivers webhooks as a separate task, so a slow receiver doesn't delay any of this.

Ports: gateway `LLMGW_PORT` (8000), mock `LLMGW_MOCK_PORT` (8100), and the gateway's upstream `LLMGW_UPSTREAM_URL` (`http://127.0.0.1:8100`). Settings are in `src/llmgw/config.py`; these are the ones not covered in another section:

| Setting | Default | |
|---|---|---|
| `LLMGW_DATABASE_URL` | `postgresql://llmgw:llmgw@localhost:5432/llmgw` | Postgres, for every mode but the mock |
| `LLMGW_DB_POOL_MIN`, `LLMGW_DB_POOL_MAX` | 1, 10 | connections per process |
| `LLMGW_HOST`, `LLMGW_MOCK_HOST` | `127.0.0.1` | bind address of the gateway and the mock |
| `LLMGW_DEFAULT_MAX_TOKENS` | 1024 | output cap sent upstream when the client sets none; the hold covers it |
| `LLMGW_MAX_INFLIGHT` | 256 | streams in flight per gateway process; past it, 429 |
| `LLMGW_UPSTREAM_CONNECT_TIMEOUT_S`, `LLMGW_UPSTREAM_TIMEOUT_S` | 5, 600 | connecting, and the whole stream; a stream past its deadline is cut and settled on an estimate. `LLMGW_HOLD_TTL_S` must exceed the second plus `LLMGW_SETTLE_TIMEOUT_S` |
| `LLMGW_REDIS_TIMEOUT_S` | 0.25 | per Redis call; past it, rate limiting fails open |
| `LLMGW_SWEEP_BATCH` | 500 | most rows of each kind the sweeper handles in one pass |

## Running the whole stack

One image runs every mode (`llmgw gateway`, `worker`, `sweeper`, `reconciler`, `mock-provider`, `seed`, `set-webhook`, `check-ledger`). The `stack` profile starts all of it next to Postgres, Redis, Prometheus and Grafana; Flyway applies migrations before any app service starts:

```bash
docker compose --profile stack up -d --build --scale worker=2
docker compose --profile stack exec gateway llmgw seed --teams 2
docker compose --profile stack exec gateway llmgw check-ledger   # exit 0: the books balance
```

The gateway listens on `LLMGW_GATEWAY_PORT` (default 8000). Prometheus is at 127.0.0.1:9090 and Grafana at 127.0.0.1:3000 (dashboard `llmgw`; password `LLMGW_GRAFANA_PASSWORD`, default `admin` locally).

Shutdown is clean on `docker stop`: the gateway gives streams `LLMGW_SHUTDOWN_GRACE_S` (20 s), then cancels them and still closes their holds before exiting; workers finish the attempt in progress (requeueing it) before they exit.

To deploy on a single VM behind Caddy with TLS, see [deploy/README.md](deploy/README.md).

## Observability

Every mode logs one JSON object per line (`LLMGW_LOG_FORMAT=json`; `console` by default outside Docker), with `request_id`/`team_id` or `job_id`/`attempt` bound to every line of a request or attempt.

Metrics: the gateway serves `GET /metrics`; the worker and sweeper serve them on `LLMGW_METRICS_PORT` (9100 in Compose). `GET /readyz` answers 503 when Postgres is down (Redis being down doesn't fail it: rate limiting fails open).

| Metric | What it shows |
|---|---|
| `llmgw_http_requests_total{route,status}`, `llmgw_refusals_total{code}` | Gateway responses, and refusals before any hold by error code |
| `llmgw_admission_seconds` | Gateway-added latency before the upstream call: auth, parse, rate limits, hold commit |
| `llmgw_hold_closes_total{path,op,flagged}`, `llmgw_hold_close_failures_total` | Holds settled or released (sync, job, sweeper), and closes left to the sweeper |
| `llmgw_job_attempts_total{outcome}`, `llmgw_job_queue_wait_seconds`, `llmgw_lease_lost_total`, `llmgw_job_finish_failures_total` | Job attempts, time from ready to leased, lost leases, and results that couldn't be recorded |
| `llmgw_provider_backoffs_total{path,cut}` | Provider 429s fed back to the model's budget, and whether each one cut it |
| `llmgw_sweep_pass_failures_total` | Sweeper passes that raised |
| `llmgw_jobs{state}`, `llmgw_job_oldest_ready_seconds`, `llmgw_holds_open{kind}`, `llmgw_hold_oldest_open_seconds{kind}` | Queue depth and backlog age; open holds and the oldest (set by the sweeper from the database) |
| `llmgw_retry_loss_microcredits`, `llmgw_flagged_postings` | Money booked to retry loss; postings ever settled on an estimate or capped at the hold (never goes down) |
| `llmgw_webhook_deliveries_total{outcome}`, `llmgw_webhooks_pending`, `llmgw_webhook_oldest_pending_seconds`, `llmgw_webhooks_dead` | Webhook attempts (`delivered`, `retry`, `dead`, `stale`), and the outbox's backlog and dead events |
| `llmgw_reconcile_drift_microcredits`, `llmgw_reconcile_export_cost_microcredits`, `llmgw_reconcile_last_run_timestamp_seconds` | The last reconciler run: drift left after corrections, the export's cost, and when |
| `llmgw_ledger_violations` | Problems found by `check_ledger`, which the sweeper runs every `LLMGW_LEDGER_CHECK_INTERVAL_S` (300 s) |
| `llmgw_event_loop_lag_seconds` | How late the event loop wakes up, per process |

Alert rules (`ops/prometheus/alerts.yml`, shown in Prometheus; no notifications are wired up): ledger violations, a sync hold open past its TTL, hold close failures, new dead letters, an old job backlog, repeated sweeper failures, job results that couldn't be recorded, webhook events given up on, reconciliation drift above 1% of the export, event-loop lag p99 over 100 ms, and a scrape target down.

| Setting | Default | |
|---|---|---|
| `LLMGW_LOG_FORMAT`, `LLMGW_LOG_LEVEL` | `console`, `info` | `json` in Compose |
| `LLMGW_METRICS_PORT`, `LLMGW_METRICS_HOST` | off, `0.0.0.0` | worker and sweeper metrics side port |
| `LLMGW_LOOP_LAG_INTERVAL_S` | 0.5 | loop-lag sample interval |
| `LLMGW_LEDGER_CHECK_INTERVAL_S` | 300 | sweeper's `check_ledger` interval; 0 = off |
| `LLMGW_SHUTDOWN_GRACE_S` | 20 | gateway: time streams get on SIGTERM |

## Load, fault and scheduling tests

The first three run against the local Compose stack, bring it up themselves, and write raw output to `bench/results/` (gitignored). Stated numbers, with methodology, are in [bench/RESULTS.md](bench/RESULTS.md).

```bash
uv run python bench/run_load.py --rate 500 --job-rate 200 --duration 60s
uv run python bench/faults.py --seed 42 --duration 300
uv run python bench/scenarios.py --scenario bench/scenarios/burst.yaml --time-scale 4   # fifo, rr and wfq
uv run python bench/real_provider.py run --target mock --phase A   # rehearsal; without --target it calls OpenAI
```

- **Load** (k6): the same streaming load straight at the mock and through the gateway, so the difference is what the gateway adds; then job submissions until the queue drains. Ends with `check-ledger`.
- **Faults**: traffic with mock faults mixed in (cuts, missing usage, provider errors, streams that outlast the upstream timeout), while a seeded schedule SIGKILLs and SIGTERMs the gateway and workers, cuts Redis for 10 s and Postgres for 2 s (toxiproxy, `docker-compose.faults.yml`). Afterwards: `check_ledger` is clean, every job is terminal, every stream read to the end was charged exactly its reported usage (or its close was lost to a crash and the hold expired, which is counted), and refused requests placed no hold. It also states how far the books are from the mock's own bill.
- **Scheduling** (`bench/scenarios.py`): a seeded scenario under fifo, rr and wfq (or one `--policy`), each from an empty database in its own Compose project (`bench/docker-compose.sched.yml`). Scenarios: one team bursts while another sends steady jobs; outputs that run far past or short of their estimates; the provider's limit cut mid-run (compare `--aimd-decrease 0.99`, pause only); interactive calls during a batch backlog (compare `--reserve 0`). `--time-scale 4` runs everything four times faster and reports in scenario seconds. Reports Jain's fairness index over tokens ÷ weight, queue waits and completion times per team, interactive latency and refusals by code, goodput against the budget, provider 429s, and `check-ledger`.
- **Real provider** (`bench/real_provider.py`): about 380 short `gpt-4o-mini` calls through the gateway, then the books against OpenAI's usage export. Run once, on 2026-12-23 ([results](bench/RESULTS.md#real-provider-2026-12-23)). Phases, each in its own UTC hour because the export is an hourly total: calls that finish (A), streams the client drops (B), the gateway killed mid-stream (C), the worker killed mid-job (D). It refuses to start when the worst case of all runs together is above `--max-usd` (default 1), and stops on the first unexpected provider error or the third 429.
  - Use an OpenAI project with no other traffic. Put `LLMGW_UPSTREAM_API_KEY` in `~/.config/llmgw/openai.env`, and `LLMGW_USAGE_API_KEY` (an organization admin key) and `LLMGW_USAGE_PROJECT_IDS` in `~/.config/llmgw/openai-admin.env`, both mode 600. The admin key never reaches a container.
  - Order: `run --phase smoke`, `export --phase smoke` and `export --phase smoke --check-filter`; then `run` for A to D; `watch` until the export stops changing; `report` and `reconcile` for each phase. The reconciler accepts an hour once it ended two hours ago.
  - The mock bills a cut stream up to the cut, so a rehearsal says nothing about what OpenAI bills for one.
