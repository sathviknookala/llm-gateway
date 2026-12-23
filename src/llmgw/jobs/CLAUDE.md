# src/llmgw/jobs
Responsibility: the asynchronous path. Atomic enqueue (hold + job row in one transaction), fair scheduling across teams (which job is leased next), leases with a fencing token, the worker's attempt loop, retries with backoff, dead letters, and booking failed attempts' provider cost to retry_loss.
Not responsible for: the HTTP routes (`llmgw/gateway/jobs.py`), ledger rules (`llmgw/ledger`), lease reclaim and deadline sweeps as a loop (`llmgw/sweeper.py` calls `queue.reclaim` / `queue.expire_deadline`), bucket logic, the interactive reserve and AIMD (`llmgw/ratelimit.py`).

## Contract
- `queue.py`: SQL only. Writers take a connection inside the caller's transaction (`require_transaction`); `lease` and `renew` are single statements and take a pool or connection.
  - `enqueue` → `(Job, created)`. With an idempotency key: same request → stored job; different → `JobConflict`. `InsufficientCredits` and, for a concurrent same-key submit with a different amount, `IdempotencyConflict` come from `place_hold`.
  - `enqueue` also runs `_activate`: a team with no other *ready* queued job rejoins the schedule at the system clock (`team_sched.vtime = greatest(own, sched_clock.vclock)`). Running jobs and jobs in backoff don't count as waiting.
  - `lease` (the fifo policy) → next queued job with `run_after <= now()` and `deadline > now()`, FIFO by `(run_after, id)`, `FOR UPDATE SKIP LOCKED`; bumps `attempts` and `lease_token`, sets `started_at` on the first lease. `exclude_models` (always a `text[]`, never NULL) skips models the worker is waiting on; their rows are scanned past, so a big backlog for one makes each lease O(backlog). `lease_id` leases one picked job for `sched`.
  - `renew` raises `LeaseLost` on a stale token.
  - Finishes take `(job_id, token, attempt)`: `complete` (settle + result + `succeeded`), `fail_attempt` (retry loss if `cost > 0`, then queued / `failed` / `dead`), `requeue_unstarted` (nothing sent: give the attempt back). They return an `Outcome`. `complete` and `fail_attempt` take the attempt's `CallReport` and `sent_at` (the worker's own `leased_at`) and record the provider call with the attempt row; `reclaim` records it as `unknown`, which a late fenced report replaces.
- `sched.py`: `lease(pool, policy=, ...)` → `Leased(job, policy, weight, charge, start)` or None. `fifo` is `queue.lease`. `rr` / `wfq` take a transaction-scoped advisory lock (`LEASE_LOCK`), pick the team whose head of line (first ready job by `(run_after, id)`) has the smallest finish tag `vtime + cost` (wfq: estimate ÷ weight; rr: 1), ties to the lower team id, skipping teams with `blocked_until > now()`; lease that job, add the charge to the team's vtime, raise `sched_clock.vclock` to the start tag. `correct(pool, leased, used_tokens=, sent=)` adds `(used − estimate) ÷ weight` (wfq) or gives back an unsent rr charge. `block_team(pool, team_id, wait_s)` sets `blocked_until`.
- `worker.py`: `Worker.run_one()` does one attempt and returns its `Outcome` (None if nothing was ready); `Worker.run()` runs `worker_concurrency` loops; `serve(settings)` is the CLI mode (metrics side port when `LLMGW_METRICS_PORT` is set, loop-lag monitor). The CLI cancels `serve` on the first SIGTERM/SIGINT, so pending finishes drain; a second signal gets the default action.
- Metrics: `llmgw_provider_backoffs_total{path="job",cut}`, `llmgw_job_attempts_total{outcome}`, `llmgw_job_finish_failures_total`, `llmgw_job_queue_wait_seconds` (ready → leased, from `locked_until − lease_s − run_after`, both on the DB clock), `llmgw_lease_lost_total`, `llmgw_upstream_errors_total{path="job",kind}`, and `llmgw_hold_closes_total{path="job",op}`.
- `last_error` codes: `upstream_<status>`, `upstream_unreachable`, `upstream_cut`, `upstream_timeout`, `lease_lost`, `deadline`, `hold_closed`, `request_exceeds_rate_limit`, `model_not_found`, `team_rate_limited`, `provider_budget_exhausted`, `interrupted`.

## Invariants
- Lock order: job row → hold row → balance rows → `provider_calls`. Every finish locks the job row first (`_lock_attempt`), even when fenced.
- `lease_token` is the fencing token: +1 per lease, never decremented. A finish whose token doesn't match a running job is fenced: it books its cost to retry_loss and touches neither the job nor its hold.
- `attempts` is the retry budget and numbers `job_attempts` rows and `retry_loss:{job}:{attempt}` keys. An attempt number is reused only after `requeue_unstarted`, which writes no attempt row and no posting; that is what keeps those keys unique.
- A finish retried after it committed finds its own attempt row (outcome ≠ `lost`) and returns the stored outcome, writing nothing. Without this, a retried `complete` would charge retry_loss for a call already settled.
- A job ends only in `complete` or `_finish`, and both write its webhook event (`llmgw.webhooks.enqueue`) in the same transaction, so there is exactly one event per finished job of a team with a webhook.
- The team pays only for the attempt that succeeds. Billed failures (cut, timeout, lost lease, shutdown after sending) are costed at prompt estimate + counted output, flagged, and posted external → retry_loss. Connect errors, 429 and 5xx cost 0; other 4xx are permanent and cost 0 (`fail_attempt` refuses a permanent failure with a cost).
- A job's hold is closed only by job paths: `complete` settles; `failed` / `dead` release (only if still held). The hold sweeper skips job holds; `check_ledger` flags a job whose hold state doesn't match.
- Lease reclaim counts as an attempt (outcome `lost`, cost unknown, left to reconciliation), so a job that kills its workers still dead-letters.
- The worker's finish runs as its own task under `anyio.CancelScope(shield=True)` + `asyncio.shield`, like the gateway's close; `run()` drains pending finishes before returning. The provider call and heartbeat share an anyio task group; `LeaseLost` cancels the call and is caught with `except*`.
- Nothing network-shaped inside a transaction: lease, rate-limit acquire, call + heartbeat, finish, refund, the provider-429 backoff and the scheduling update are separate steps.
- Scheduling lock order: lease is advisory lock → job row → `team_sched` row → `sched_clock` row; enqueue locks `team_sched` only after its hold and job, and only when the team was idle; `correct` and `block_team` are autocommit statements on `team_sched` alone. No cycle with the job → hold → balances order.
- Schedule on estimates, correct on actuals: the lease charges prompt estimate + max_tokens; after the finish the worker corrects by `_used_tokens` (0 if nothing was sent, so a refused or unsent attempt gets its whole charge back). One correction per lease; a reclaimed lease (worker died) keeps its charge. Scheduling state is not money: a lost correction only skews scheduling.
- Backlogged teams are never clamped to the clock, only teams activating from idle, so the clock can't starve anyone; a team activating is at most one maximum job charge behind the best team.
- A team refused by its own bucket alone (`decision.blocked == ("team",)`) is blocked for the wait; a mixed or model-only refusal is the model's problem and goes to `model_wait_until`. Otherwise the refused team keeps the lowest vtime (its charge came back) and wins every pick, churning its backlog while others wait.

## Entry points
- `sched.py` — `lease`, `correct`, `block_team`, `vtime`; `Policy`, `Leased`.
- `queue.py` — `enqueue`, `lease`, `lease_id`, `renew`, `complete`, `fail_attempt`, `requeue_unstarted`, `reclaim`, `expire_deadline`, `get_job`, `backoff`; `Job`, `JobState`, `Outcome`.
- `worker.py` — `Worker`, `serve`.
- `errors.py` — `JobNotFound`, `JobConflict`, `LeaseLost`.

## Testing here
- `uv run pytest tests/jobs`. Queue tests run against Postgres; worker tests also run the mock provider on uvicorn and call `run_one()` directly, so each attempt is a deterministic step.
- Make a requeued job due with SQL (`make_due`), and expire a lease with `expire_lease`; never sleep for it.
- A job re-sends the same body each attempt; vary behaviour per attempt with the mock's `key` + `script`.

## Gotchas
- `requeue_unstarted` decrements `attempts`, which is why fencing can't use `attempts`.
- A lease past `locked_until` that nobody reclaimed can still be renewed and finished; correctness rests on the token.
- A heartbeat that can't reach the database for a whole lease raises `LeaseLost`, but the lease may still be ours. The worker then calls the token-checked `fail_attempt`, never `_record_fenced` directly.
- The worker's rate-limit acquire uses the same buckets as the synchronous path with `batch=True`: model buckets keep `interactive_reserve` of their (scaled) capacity back for interactive calls.
- `Worker.model_wait_until`: when a model bucket refuses an acquire or the provider answers 429, this process leases none of that model's jobs for the wait (`exclude_models`), and keeps running other models'. Each process makes one refused lease per paused model before its entry exists, and between a team refusal's requeue and its `block_team` another process may lease one more of that team's jobs.
- Settings default `sched_policy="wfq"`, so worker tests run under wfq unless they pass `sched_policy=`.
- `Worker.before_finish` is a test hook awaited inside the shielded finish.
- Job hold closes are counted from what the worker already knows, never a read after the commit (another worker may have finished the job since): SUCCEEDED → settle; PERMANENT → release unless `a.hold_closed`; RETRYABLE → release only when `attempts >= max_attempts`. Sweeper dead-letters count as `path="job_sweeper"`.
