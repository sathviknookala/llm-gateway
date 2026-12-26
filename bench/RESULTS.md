# Stated results

All numbers here are **test traffic** on one machine, not real users. The load, fault and scheduling runs use the **mock provider**; only the [last section](#real-provider-2026-12-23) calls OpenAI. The mock runs measure the gateway's own cost, its behaviour under faults, and how it shares a limited budget. In the load runs provider latency is taken out by design (the mock replies in about a millisecond); the scheduling runs simulate it.

Reproduce with `uv run python bench/run_load.py`, `uv run python bench/faults.py`, `uv run python bench/scenarios.py` and `uv run python bench/real_provider.py` (see the README). Raw output lands in `bench/results/` (gitignored).

## Setup

| | |
|---|---|
| Machine | AMD Ryzen 9 7950X (16 cores, 32 threads), 124 GB RAM, Linux 6.8; everything in Docker Compose on the same host |
| Runtime | Python 3.13 (`python:3.13-slim`); gateway on uvicorn with uvloop, worker and sweeper on the default asyncio loop |
| Processes | One process per container: 1 gateway, 2 workers (concurrency 8 each), 1 sweeper, 1 mock provider |
| Pools | Postgres connections: gateway 20, each worker 10, sweeper 4. Gateway `max_inflight` 256 |
| Store | Postgres 17, Redis 7 (rate limits configured but no buckets set in the load runs, so no Redis calls) |
| Load | k6 0.55.0, constant arrival rate; each reply is 64 tokens with no per-token delay |

## Load (2026-12-22)

### Stated run: 200 streams/s and 200 jobs/s, 60 s each

| Synchronous path | p50 | p95 | p99 |
|---|---|---|---|
| Baseline: k6 straight to the mock | 1.2 ms | 1.5 ms | 1.6 ms |
| Through the gateway | 3.6 ms | 4.3 ms | 39.5 ms |
| **Added by the gateway** | **2.4 ms** | **2.7 ms** | |

- 12,000 streams, 200.0/s achieved, 0 failed checks (every response was 200 and carried a usage block).
- The p99 is start-up cost: the run begins on a gateway that has just started; the likely cause is each new database connection preparing its first queries. Four 20 s runs in a row against one gateway gave p99 54.5 ms, then 5.9, 6.2 and 6.3 ms.
- Recording each provider call (milestone 7: one more INSERT and UPDATE in existing transactions) costs about 0.2 ms at p50 and 0.2–0.3 ms at p95 on a warm gateway. Warm p99 is unchanged (the same four runs on the code before it: 41.0, then 6.1, 6.1 and 5.9 ms).
- Replacing `orjson` with the standard library's `json` (2026-12-25, because of unpatched CVEs) left the added p50 at 2.6 ms and moved the added p95 from 3.1 to 3.4 ms: one 60 s run of each version, back to back. The table above is from before the change.
- The gateway's own admission histogram (auth, parse, hold commit, up to the upstream send) agrees: p95 2.4 ms.
- Gateway event-loop lag p99 during the run: 1.0 ms, so the p95 above measures the design, not a starved loop.

| Asynchronous path | |
|---|---|
| Submitted | 12,000 at 200/s, all accepted (202) |
| Finished | 12,000 succeeded, 0 failed or dead; drained 61.9 s after the first submit (194 jobs/s) |
| Queue wait, ready → leased | p50 42 ms, p95 877 ms |
| Worker event-loop lag p99 | 4.7 ms |

The tail of the queue wait is dominated by the worker's idle poll (`LLMGW_WORKER_POLL_S`, 1 s): a loop that finds nothing sleeps for a second, so a job arriving into an idle loop waits up to that long. Throughput kept pace with submissions.

`llmgw check-ledger` afterwards: **0 problems**.

### Where it bends

The same synchronous load at other rates (30–60 s runs, same setup), measured 2026-11-12, before call records were added, and not re-run since:

| Rate | Gateway-added p50 | Gateway-added p95 | Admission p95 | Loop lag p99 | Refused |
|---|---|---|---|---|---|
| 100/s | 2.6 ms | 2.9 ms | 2.4 ms | 4.5 ms | 0 |
| 200/s | 2.2 ms | 2.5 ms | 2.4 ms | 1.0 ms | 0 |
| 300/s | 4.7 ms | 75.7 ms | 68.4 ms | 2.2 ms | 0 |
| 500/s | 394 ms | 1,512 ms | ≥ 1 s | 5.0 ms | 35% (429 `capacity`) |

Past about 250/s, admission time climbs while event-loop lag stays low, which points at waiting for one of the gateway's 20 Postgres connections (a stream uses the pool three times: key lookup, hold, close) rather than CPU. At 500/s the gateway reached `max_inflight` (256) and refused the excess with 429 `capacity` instead of queueing without limit, as designed; one `/readyz` probe timed out on the busy pool. `check-ledger` reported 0 problems after every run, including the overloaded one. Raising the pool, caching key lookups, or running more gateway processes would move this point; none of that is measured here.

## Faults (2026-12-22)

`bench/faults.py --seed 42 --duration 300` on the Compose stack with `docker-compose.faults.yml`: toxiproxy in front of Postgres, Redis and the provider; 1 gateway, 4 workers, 1 sweeper; hold TTL 40 s, upstream timeout 20 s, lease 6 s, sweep every 2 s.

**Traffic:** 16 streaming clients and 4 job clients for 300 s. Each request picks a mock behaviour: normal (50%), cut mid-stream (10%), no usage block (10%), provider 503 / 429 / 400 (5% each), a 4 s stream (15%), or a 30 s stream that outlasts the 20 s upstream timeout (3%).

**Injected faults** (21, seeded schedule every 5–12 s):

| Fault | Count |
|---|---|
| SIGKILL the gateway, then restart | 3 |
| SIGKILL every worker, then restart | 4 |
| SIGTERM the gateway (graceful), then restart | 3 |
| SIGTERM every worker (graceful), then restart | 3 |
| Redis unreachable for 10 s (limiter fails open) | 5 |
| Postgres unreachable for 2 s (every app connection dropped) | 3 |

**Result: pass.** After traffic stopped and faults healed, everything settled in 86 s, and:

- `check_ledger`: **0 problems** (balances match entries, every posting sums to zero, held balances match open holds, every job's hold matches its state).
- **2,653 streams read to the end with a usage block: all 2,653 charged exactly their reported usage**, unflagged. None needed the expired-hold allowance.
- Sync holds: 4,222 created for 4,222 admitted responses, plus 2,127 requests that got no response at all (gateway down or killed; most were clients retrying a dead port). 3,575 settled, 599 released, 48 expired by the sweeper (their close was lost: a gateway SIGKILL mid-stream, or a Postgres cut longer than the close's retries). None left open.
- Every provider error that must release (429, passthrough 4xx; 403 of them) was covered by released or expired holds; settled holds stayed within the 200s, timeouts and cut-offs that may settle.
- 1,008 jobs accepted: 718 succeeded, 50 failed (provider 400), 240 dead. The dead ones are the bodies that fail every attempt (always 503, always 429, always cut, always slower than the timeout), which run out of their 5 attempts. Every succeeded job's hold is settled; nothing was left queued or running.
- Billed failed attempts went to retry loss (44,078 micro-credits); 1,628 calls were booked on an estimate.

**How far the books drift from the bill.** The mock keeps its own bill, which the books never see. It billed 701,537 micro-credits and the books said 728,158: **3.8% too high**. A cut stream is booked on a deliberately pessimistic prompt estimate, which outweighs the 93 calls nobody reported (booked at 0). A quarter of the finished calls here were estimated, by design of the traffic, so this is not a rate to expect in normal use. `llmgw reconciler` found the same 26,621, `--apply` posted the correction, a second run found 0, and `check_ledger` stayed clean. This is the mock's export, not a real provider's.

**Not covered:** a provider that slows down mid-run through the network (a toxiproxy latency toxic added under live streams wedged toxiproxy 2.9.0's control API, so slow providers come from the mock instead), a SIGKILL timed exactly inside a commit (kills land at random points; the window is narrow), and anything multi-host.

## Scheduling (2026-12-22)

`bench/scenarios.py` against the mock provider: 1 gateway, 2 workers (concurrency 8 each), a fresh database per run. The gateway's provider budget is 30,000 TPM / 500 RPM and the mock allows 60,000 / 1,000. Each number is **one run**, so small differences mean little.

**Time is compressed 4x** (`--time-scale 4`): limit windows, provider latency, arrivals and AIMD timings all run four times faster, and the times below are converted back to scenario seconds. Database and Redis round trips don't compress, so they weigh four times more than in real time. Burst was also run in real time as a check (below).

**How to read it.** Share is each team's part of the tokens served in 10 s windows where both teams had jobs waiting throughout. Jain's index is over tokens ÷ weight in those windows: 1.0 is perfectly fair, 0.5 is one of two teams getting everything. Every run below drained, no job was lost, and `check-ledger` reported **0 problems**.

### Fairness: fifo, rr and wfq

| Scenario | Policy | Share A / B (fair is 50 / 50) | Jain | Windows | Median completion A / B |
|---|---|---|---|---|---|
| Burst: A sends 700 small jobs at once, B a steady stream of jobs about 8x larger | fifo | 86% / 14% | 0.653 | 6 | 12 s / 35 s |
| | rr | 19% / 81% | 0.724 | 17 | 18 s / 14 s |
| | **wfq** | **52% / 48%** | **0.998** | 7 | 18 s / 26 s |
| Overrun: same estimates, but A's outputs run about 18x longer than B's | fifo | 64% / 36% | 0.928 | 19 | 24 s / 10 s |
| | rr | 76% / 24% | 0.787 | 15 | 20 s / 25 s |
| | **wfq** | **54% / 46%** | **0.994** | 15 | 32 s / 7 s |

- fifo favours whoever queued first or asked for more. rr takes turns by job, so it favours the team with bigger jobs. wfq counts tokens and corrects each estimate after the job finishes, so neither helps a team.
- Fairness moves waiting between teams rather than removing it. Goodput was about the same under every policy (572–598 tokens/s in burst, 515–526 in overrun, against a budget of 500/s plus a bucket that starts full).
- With weights 1 : 2 (the limit-drop scenario below), wfq gave 34% / 66%, Jain 1.000 over 18 windows.

**Compression check:** burst in real time gave the same ordering, with fifo 81% / 19% (0.724), rr 22% / 78% (0.758) and wfq 57% / 43% (0.983), and goodput within 2%. The shares differ from the 4x run by 3–5 points, so read the shares above as good to about that.

### A provider limit that drops mid-run: no measurable gain from the AIMD cut

The mock's limit falls from 60,000 to 15,000 TPM (half the gateway's budget) from 60 s to 180 s. wfq, weights 1 : 2:

| On a provider 429 | Provider 429s / requests | Goodput | p95 completion A / B |
|---|---|---|---|
| Halve the budget, and pause until `retry-after` (default) | 3 / 251 | 470 tokens/s | 111 s / 105 s |
| Pause only (`--aimd-decrease 0.99`) | 3 / 251 | 477 tokens/s | 106 s / 77 s |

Honouring `retry-after` did the work here: both runs saw 3 refusals and similar goodput. Team B finished later with the cut, which fits a budget still recovering after the limit is restored, though one run each can't confirm that. The mock counts fixed windows and reports exactly when the next one opens, which is the easiest case for a pause. A provider with a sliding limit, or a missing or too-short `retry-after`, is where a cut should matter, and that isn't measured.

### Interactive calls during a batch backlog: a small gain from the reserve

160 batch jobs at the start, then about 1 interactive call per second from 30 s to 150 s (121 calls):

| Interactive reserve | Refused (429 `provider_budget_exhausted`) | Interactive p95 | Batch goodput |
|---|---|---|---|
| 0.2 (default) | 0 of 121 | 0.86 s | 569 tokens/s |
| 0 | 4 of 121 | 0.89 s | 628 tokens/s |

The reserve removed the refusals, but there were few to remove: interactive calls here are about 80 tokens against batch jobs of about 800, so they often fit in what the bucket has refilled. Batch goodput was 9% lower with the reserve, partly because batch can't use the reserved fifth of the initially full bucket.

### Budget sizing

The gateway's budget is set to half the provider's limit on purpose. Its token bucket starts full, so in one fixed provider window it can admit up to twice its per-minute budget. Earlier runs with the budget at 90% of the limit drew provider 429s; at 50%, the runs with a steady limit drew none.

**Not covered:** repeated runs or confidence intervals, more than two competing teams, real output-length distributions (these are illustrative), and a real provider.

## Real provider (2026-12-23)

A few hundred short `gpt-4o-mini` calls to OpenAI through the gateway and the job queue, then the reconciler against OpenAI's usage export. It checks the books, not speed or load. 1 credit = $0.05 here, so list prices are 3 and 12 micro-credits per input and output token.

**Every call that finished matched the export token for token: 311 calls, 18,131 input and 78,995 output tokens.** OpenAI's separate cost report shows the same tokens and $0.05011665, which is list price for exactly those calls.

| Phase | What happened | Calls | OpenAI's export, at list price | Books | Drift |
|---|---|---|---|---|---|
| Smoke | 2 streams and 1 job | 3 | 7,749 | 7,749 | 0 |
| A | 200 streams and 100 jobs, read to the end | 300 | 917,040 | 917,040 | 0 |
| B | client drops 50 streams after 20 chunks | 50 | 0 | 19,518 | **−19,518** |
| C | gateway SIGKILLed during 20 streams | 20 | 0 | 0 | 0 |
| D | worker SIGKILLed during 8 jobs, then restarted | 8 killed, 8 retried | 77,544 | 77,544 | 0 |

Micro-credits. Each phase had its own UTC hour, because the export is an hourly total. `check-ledger` was clean after every phase.

- **OpenAI reported no usage for any of the 78 cut or killed calls.** In B and C the clients had already received 1,001 and 411 chunks, so output had been generated. In D the 8 retries appeared in the same hour's export while the 8 killed attempts did not.
- **So the books overcharge for dropped streams.** The gateway books a cut stream at an estimate (a pessimistic prompt count plus the chunks it saw), and OpenAI billed nothing. That is 1.9% of this run's cost, but the share depends entirely on how many streams are dropped. The mock bills a cut stream up to the cut, so the fault run's 3.8% above does not carry over to OpenAI.
- **The reconciler found the difference and corrected it.** Its 5% limit refused B, as designed, since the correction reverses everything booked in that hour; it was posted with the limit lifted for that phase, and a second pass found 0.
- **Reporting delay:** finished calls appeared in the export within minutes. The cut and killed calls were still absent at the last check, 27 to 29 hours after they ran; OpenAI's documentation gives no upper bound that we found.

**Not covered:** other models or providers, reasoning or cached tokens, streams cut late in a long reply, volume beyond a few hundred calls, and the invoice itself.
