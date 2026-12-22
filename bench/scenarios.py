"""Scheduling experiment: run a seeded scenario under fifo, rr and wfq, and compare.

    uv run python bench/scenarios.py --scenario bench/scenarios/burst.yaml [--policy all] [--reserve 0]
        [--aimd-decrease 0.99] [--time-scale 4]

Test traffic against the mock provider. For each policy:

1. Brings up its own Compose project (`llmgw-sched`, overlay
   bench/docker-compose.sched.yml) from empty volumes: the mock loads the
   scenario without its events, and the gateway and workers get the
   scenario's provider budget, interactive reserve, AIMD cut and the policy.
2. Seeds one funded team per workload team, with its weight.
3. Drives the workload with a seeded generator: job arrivals per team (bursts,
   Poisson), each job's type, prompt length and max_tokens; optional
   interactive (synchronous, streamed) traffic, timed per request. The true
   output length lives only in the mock's scenario. The scenario's events
   (e.g. a halved provider limit) are applied by this runner through
   /mock/config on the workload's clock, since the mock's own clock starts
   when its container does.
4. Stops arrivals at duration_s, waits for the queue to drain (bounded), runs
   check-ledger, then tears the project down.

Measures, per policy:
- fairness: tokens served (prompt + completion of succeeded jobs) per team in
  10 s windows where at least two teams were continuously backlogged; Jain's
  index over tokens ÷ weight summed over those windows (and the mean of the
  per-window indexes), and each team's share of those tokens;
- queue wait (created → the lease that ran, read from the workers' JSON
  logs: a lease refused by the budget requeues the job) and completion
  (created → finished) p50 / p95 per team;
- interactive latency p50 / p95 and refusals by error code, during a backlog
  and outside one;
- goodput: tokens of succeeded jobs per second, over the seconds when some job
  was waiting, against the gateway's provider budget per second; provider 429s,
  gateway backoffs.

Time compression (--time-scale k): the provider's and the gateway's limit
windows, the mock's latency, arrivals, events, the AIMD timings, the worker's
idle poll and its retry backoff all run k times faster; token counts and
limits per window are unchanged. Every time measured is multiplied back by k,
so the report reads in scenario seconds. What doesn't compress (a lease's
database round trips, the mock's whole-second retry-after) weighs k times more.

Writes bench/results/<UTC time>-sched-<scenario>.md and prints it. Not CI.
"""

import argparse
import asyncio
import copy
import json
import math
import os
import platform
import random
import statistics
import subprocess
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import yaml

from llmgw import mock_scenario

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "bench" / "results"
PROJECT = "llmgw-sched"
COMPOSE = ["docker", "compose", "-p", PROJECT, "-f", "docker-compose.yml", "-f", "bench/docker-compose.sched.yml",
           "--profile", "stack"]
SERVICES = ["postgres", "redis", "flyway", "mock-provider", "gateway", "worker", "sweeper"]
DB = "postgresql://llmgw:llmgw@127.0.0.1:15432/llmgw"
GATEWAY = "http://127.0.0.1:18000"
MOCK = "http://127.0.0.1:18100"
MODEL = "mock-small"
WINDOW_S = 10.0


def compose(*args: str, env: dict[str, str] | None = None, capture: bool = True, check: bool = True) -> str:
    r = subprocess.run([*COMPOSE, *args], cwd=ROOT, env={**os.environ, **(env or {})},
                       capture_output=capture, text=True)
    if check and r.returncode != 0:
        sys.exit(f"failed: docker compose {' '.join(args)}\n{r.stdout}\n{r.stderr}")
    return r.stdout if capture else ""


def sample(spec: Any, rng: random.Random) -> float:
    return mock_scenario.Dist.parse(spec, "workload").sample(rng)


# --- time compression ---

def scale_dist(spec: Any, f: float) -> Any:
    """A distribution spec with its values multiplied by f (lognormal sigma is a ratio and stays)."""
    if isinstance(spec, (int, float)):
        return spec * f
    out = dict(spec)
    for k in ("value", "low", "high", "mean", "sd", "median"):
        if k in out:
            out[k] = float(out[k]) * f
    return out


def scale_scenario(raw: dict, k: float) -> dict:
    """The scenario with time compressed k-fold: windows, latency, arrivals and events k times shorter."""
    out = copy.deepcopy(raw)
    prov = out["provider"]
    limits = prov.setdefault("limits", {})
    limits["window_s"] = float(limits.get("window_s", 60)) / k
    lat = prov.get("latency") or {}
    if lat.get("ttft_ms") is not None:
        lat["ttft_ms"] = scale_dist(lat["ttft_ms"], 1 / k)
    if lat.get("tokens_per_s") is not None:
        lat["tokens_per_s"] = float(lat["tokens_per_s"]) * k
    spans = [a for t in out["workload"]["teams"] for a in t.get("arrivals") or []]
    spans += out["workload"].get("interactive") or []
    for a in spans:
        for key in ("at_s", "start_s", "end_s"):
            if key in a:
                a[key] = float(a[key]) / k
        if "rate_per_s" in a:
            a["rate_per_s"] = float(a["rate_per_s"]) * k
    for e in out.get("events") or []:
        e["at_s"] = float(e["at_s"]) / k
    return out


# --- the workload ---

@dataclass
class Interactive:
    at: float
    latency_s: float
    status: int
    code: str


@dataclass
class Run:
    t0: float = 0.0
    submitted: dict[str, int] = field(default_factory=dict)
    submit_errors: dict[str, int] = field(default_factory=dict)
    interactive: list[Interactive] = field(default_factory=list)


def job_body(team: str, i: int, kind: str, spec: dict, rng: random.Random) -> dict:
    tokens = max(1, round(sample(spec["prompt_tokens"], rng)))
    text = f"[{team}-{i}] " + "lorem " * max(0, (4 * tokens - 12) // 6)
    return {"model": MODEL, "messages": [{"role": "user", "content": text}],
            "max_tokens": int(spec["max_tokens"]), "mock": {"type": kind}}


def arrivals(team: dict, rng: random.Random) -> list[float]:
    """Arrival times (s after the start) for one team, from its arrival specs."""
    out: list[float] = []
    for a in team.get("arrivals") or []:
        if a["type"] == "burst":
            out += [float(a["at_s"])] * int(a["jobs"])
        elif a["type"] == "poisson":
            t, end = float(a["start_s"]), float(a["end_s"])
            while (t := t + rng.expovariate(float(a["rate_per_s"]))) < end:
                out.append(t)
        else:
            raise ValueError(f"unknown arrival type {a['type']!r}")
    return sorted(out)


def pick(mix: dict[str, float], rng: random.Random) -> str:
    kinds = list(mix)
    return rng.choices(kinds, weights=[float(mix[k]) for k in kinds])[0]


async def submit_jobs(client: httpx.AsyncClient, run: Run, team: dict, key: str, types: dict,
                      rng: random.Random, sem: asyncio.Semaphore) -> None:
    name = team["name"]
    times = arrivals(team, rng)
    kinds = [pick(team["mix"], rng) for _ in times]
    bodies = [job_body(name, i, k, types[k], rng) for i, k in enumerate(kinds)]

    async def one(at: float, body: dict) -> None:
        delay = run.t0 + at - time.monotonic()
        if delay > 0:
            await asyncio.sleep(delay)
        async with sem:
            try:
                r = await client.post("/v1/jobs", json=body, headers={"authorization": f"Bearer {key}"})
                ok = r.status_code in (200, 202)
            except httpx.HTTPError:
                ok = False
        bucket = run.submitted if ok else run.submit_errors
        bucket[name] = bucket.get(name, 0) + 1

    await asyncio.gather(*(one(at, b) for at, b in zip(times, bodies, strict=True)))


async def interactive(client: httpx.AsyncClient, run: Run, spec: dict, key: str, types: dict,
                      rng: random.Random) -> None:
    t, end = float(spec["start_s"]), float(spec["end_s"])
    tasks = []
    i = 0
    while (t := t + rng.expovariate(float(spec["rate_per_s"]))) < end:
        body = {**job_body(f"{spec['team']}-sync", i, spec["type"], types[spec["type"]], rng), "stream": True}
        tasks.append(asyncio.create_task(_stream(client, run, t, body, key)))
        i += 1
    await asyncio.gather(*tasks)


async def _stream(client: httpx.AsyncClient, run: Run, at: float, body: dict, key: str) -> None:
    delay = run.t0 + at - time.monotonic()
    if delay > 0:
        await asyncio.sleep(delay)
    start = time.monotonic()
    try:
        async with client.stream("POST", "/v1/chat/completions", json=body,
                                 headers={"authorization": f"Bearer {key}"}) as r:
            await r.aread()
            status, code = r.status_code, ""
            if status != 200:
                try:
                    code = r.json()["error"]["code"]
                except (ValueError, KeyError, TypeError):
                    code = "unparsed"
    except httpx.HTTPError:
        status, code = 0, "transport"
    run.interactive.append(Interactive(start - run.t0, time.monotonic() - start, status, code))


async def drive_events(run: Run, events: list[mock_scenario.Event], applied: list[dict]) -> None:
    """Apply the scenario's events to the mock at t0 + at_s, through /mock/config."""
    async with httpx.AsyncClient(base_url=MOCK) as c:
        for e in events:
            delay = run.t0 + e.at_s - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
            body: dict[str, dict[str, Any]] = {}
            for k, v in e.set.items():
                group, name = k.split(".", 1)
                body.setdefault(group, {})[name] = v
            (await c.post("/mock/config", json=body)).raise_for_status()
            applied.append({"at_s": round(time.monotonic() - run.t0, 1), "set": e.set})


# --- measuring ---

def pct(xs: list[float], q: float) -> float | None:
    if not xs:
        return None
    xs = sorted(xs)
    return xs[min(len(xs) - 1, max(0, math.ceil(q * len(xs)) - 1))]


def jain(xs: list[float]) -> float:
    return sum(xs) ** 2 / (len(xs) * sum(x * x for x in xs)) if any(xs) else 1.0


@dataclass
class JobRow:
    team: int
    created: float
    admitted: float | None  # the job's last lease: the attempt that ran (or its final one)
    finished: float | None
    state: str
    tokens: int


def waiting_at(rows: list[JobRow], t: float) -> set[int]:
    """Teams with a job submitted but not yet admitted at time t (requeued jobs count as waiting)."""
    return {r.team for r in rows if r.created <= t and (r.admitted is None or r.admitted > t)}


def last_leases() -> dict[int, float]:
    """Each job's last lease time, from the workers' `job_leased` log lines.

    `jobs.started_at` is the first lease, and a lease the budget refuses
    requeues the job, so it can't say when a job stopped waiting.
    """
    out: dict[int, float] = {}
    for line in compose("logs", "--no-log-prefix", "--no-color", "worker").splitlines():
        if '"job_leased"' not in line:
            continue
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        if rec.get("event") == "job_leased":
            job, at = int(rec["job_id"]), datetime.fromisoformat(rec["timestamp"]).timestamp()
            out[job] = max(out.get(job, at), at)
    return out


def fairness(rows: list[JobRow], weights: dict[int, int]) -> dict[str, Any]:
    """Weighted fairness over 10 s windows where ≥ 2 teams were continuously backlogged.

    A team counts as backlogged in a window only if it had a job waiting at
    every 1 s sample in it: a team asking for less than its fair share is
    served as it asks, and isn't an unfairness. Windows are grouped by which
    teams were backlogged; the most common group is scored. The headline index
    sums each team's tokens over those windows (one job finishing just either
    side of a window edge moves a single window's index a lot); the mean of
    the per-window indexes is reported beside it.
    """
    empty = {"jain": None, "jain_windows": None, "windows": 0, "share": {}}
    if not rows:
        return empty
    start = min(r.created for r in rows)
    end = max((r.finished or r.created) for r in rows)
    groups: dict[frozenset[int], list[dict[int, int]]] = {}
    t = start
    while t < end:
        w_end = t + WINDOW_S
        samples = [t + i for i in range(int(WINDOW_S) + 1)]
        backlogged = set.intersection(*(waiting_at(rows, x) for x in samples))
        if len(backlogged) >= 2:
            served = {team: 0 for team in backlogged}
            for r in rows:
                if r.team in served and r.state == "succeeded" and r.finished is not None and t <= r.finished < w_end:
                    served[r.team] += r.tokens
            groups.setdefault(frozenset(backlogged), []).append(served)
        t = w_end
    if not groups:
        return empty
    windows = max(groups.values(), key=len)
    total = {team: sum(w[team] for w in windows) for team in windows[0]}
    scores = [jain([w[team] / weights[team] for team in w]) for w in windows if any(w.values())]
    served_all = sum(total.values())
    return {
        "jain": jain([total[team] / weights[team] for team in total]),
        "jain_windows": statistics.mean(scores) if scores else None,
        "windows": len(windows),
        "share": {team: (n / served_all if served_all else None) for team, n in total.items()},
    }


def goodput(rows: list[JobRow]) -> tuple[float | None, int]:
    """Tokens of succeeded jobs finishing in seconds when some job was waiting, per such second."""
    if not rows:
        return None, 0
    start = min(r.created for r in rows)
    end = max((r.finished or r.created) for r in rows)
    busy = {s for s in range(int(end - start) + 1) if waiting_at(rows, start + s)}
    if not busy:
        return None, 0
    tokens = sum(r.tokens for r in rows
                 if r.state == "succeeded" and r.finished is not None and int(r.finished - start) in busy)
    return tokens / len(busy), len(busy)


async def wait_ready(timeout: float = 180) -> None:
    async with httpx.AsyncClient() as c, asyncio.timeout(timeout):
        while True:
            try:
                if (await c.get(f"{GATEWAY}/readyz")).status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            await asyncio.sleep(1)


async def wait_drained(conn: asyncpg.Connection, timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await conn.fetchval("SELECT count(*) FROM jobs WHERE state IN ('queued', 'running')") == 0:
            return True
        await asyncio.sleep(2)
    return False


def backoffs() -> float:
    """llmgw_provider_backoffs_total summed over the gateway and every worker replica."""
    total = 0.0
    script = ("import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:{port}/metrics').read().decode())")
    for service, port in (("gateway", 8000), ("worker", 9100)):
        replicas = compose("ps", "-q", service).split()
        for i in range(1, len(replicas) + 1):
            out = compose("exec", "-T", "--index", str(i), service, "python", "-c", script.format(port=port),
                          check=False)
            for line in out.splitlines():
                if line.startswith("llmgw_provider_backoffs_total{"):
                    total += float(line.rsplit(" ", 1)[1])
    return total


async def run_policy(raw: dict, path: Path, policy: str, reserve: float, aimd_decrease: float,
                     scale: float = 1.0) -> dict[str, Any]:
    gw = raw.get("gateway") or {}
    scaled = scale_scenario(raw, scale)
    wl = scaled["workload"]
    sc = mock_scenario.parse(scaled)
    scenario_dir = RESULTS / "scenario"
    scenario_dir.mkdir(parents=True, exist_ok=True)
    (scenario_dir / path.name).write_text(yaml.safe_dump({k: v for k, v in scaled.items() if k != "events"}))
    env = {
        "LLMGW_SCHED_POLICY": policy,
        "LLMGW_PROVIDER_LIMITS": json.dumps(gw.get("provider_limits") or {}),
        "LLMGW_INTERACTIVE_RESERVE": str(reserve),
        "LLMGW_AIMD_DECREASE": str(aimd_decrease),
        "LLMGW_BENCH_SCENARIOS_DIR": str(scenario_dir),
        "LLMGW_TEAM_TPM": str(gw.get("team_tpm") or ""),
        "LLMGW_WORKER_CONCURRENCY": str(gw.get("worker_concurrency", 8)),
        "LLMGW_BENCH_SCENARIO": path.name,
        "LLMGW_RATE_WINDOW_S": repr(60 / scale),
        "LLMGW_AIMD_COOLDOWN_S": repr(1 / scale),
        "LLMGW_AIMD_INCREASE_PER_S": repr(0.01 * scale),
        "LLMGW_WORKER_POLL_S": repr(0.1 / scale),
        "LLMGW_JOB_RETRY_BASE_S": repr(1 / scale),
        "LLMGW_JOB_RETRY_CAP_S": repr(10 / scale),
    }
    compose("down", "-v", "--remove-orphans", check=False)
    compose("up", "-d", "--build", "--scale", f"worker={gw.get('workers', 2)}", *SERVICES, env=env, capture=False)
    try:
        await wait_ready()
        teams = wl["teams"]
        seeded = json.loads(compose("exec", "-T", "gateway", "llmgw", "seed", "--org", "sched", "--teams",
                                    str(len(teams)), "--weights", ",".join(str(t.get("weight", 1)) for t in teams),
                                    "--fund", str(10**15), "--grant", str(10**13)))
        keys = {t["name"]: s["key"] for t, s in zip(teams, seeded["teams"], strict=True)}
        ids = {t["name"]: s["team_id"] for t, s in zip(teams, seeded["teams"], strict=True)}

        rng = random.Random(int(raw.get("seed", 0)))
        run = Run()
        applied: list[dict] = []
        limits = httpx.Limits(max_connections=512, max_keepalive_connections=128)
        async with httpx.AsyncClient(base_url=GATEWAY, timeout=httpx.Timeout(300, connect=10), limits=limits) as c:
            sem = asyncio.Semaphore(64)
            run.t0 = time.monotonic() + 1
            wall0 = time.time() + 1
            tasks = [submit_jobs(c, run, t, keys[t["name"]], wl["job_types"], random.Random(rng.random()), sem)
                     for t in teams]
            tasks += [interactive(c, run, s, keys[s["team"]], wl["job_types"], random.Random(rng.random()))
                      for s in wl.get("interactive") or []]
            tasks.append(drive_events(run, sc.events, applied))
            await asyncio.gather(*tasks)
        conn = await asyncpg.connect(DB)
        try:
            drained = await wait_drained(conn, float(raw.get("drain_timeout_s", 300)))
            elapsed = time.time() - wall0
            db_rows = await conn.fetch(
                """
                SELECT id, team_id, extract(epoch FROM created_at)::float8 AS c,
                       extract(epoch FROM started_at)::float8 AS s, extract(epoch FROM finished_at)::float8 AS f,
                       state::text, coalesce((result->'usage'->>'total_tokens')::int, 0) AS tokens
                  FROM jobs
                """)
        finally:
            await conn.close()
        async with httpx.AsyncClient() as c:
            mock = (await c.get(f"{MOCK}/mock/stats")).json()
        ledger = subprocess.run([*COMPOSE, "exec", "-T", "gateway", "llmgw", "check-ledger"], cwd=ROOT,
                                capture_output=True, text=True)
        n_backoffs = backoffs()
        leases = last_leases()
    finally:
        compose("down", "-v", "--remove-orphans", check=False)

    def stretch(t: float | None) -> float | None:
        """A wall-clock time, mapped to scenario time (k times further from the start)."""
        return None if t is None else wall0 + (t - wall0) * scale

    rows = [JobRow(r["team_id"], stretch(r["c"]), stretch(leases.get(r["id"], r["s"])), stretch(r["f"]),
                   r["state"], r["tokens"]) for r in db_rows]
    run.interactive = [Interactive(i.at * scale, i.latency_s * scale, i.status, i.code) for i in run.interactive]
    applied = [{**a, "at_s": round(a["at_s"] * scale, 1)} for a in applied]
    elapsed *= scale
    weights = {ids[t["name"]]: int(t.get("weight", 1)) for t in teams}
    names = {v: k for k, v in ids.items()}
    fair = fairness(rows, weights)
    rate, busy_s = goodput(rows)
    budget = ((gw.get("provider_limits") or {}).get(MODEL) or {}).get("tpm")
    per_team = {}
    for team_id, name in names.items():
        mine = [r for r in rows if r.team == team_id]
        if not mine:
            continue
        waits = [r.admitted - r.created for r in mine if r.admitted is not None]
        done = [r.finished - r.created for r in mine if r.state == "succeeded" and r.finished is not None]
        per_team[name] = {
            "weight": weights[team_id], "jobs": len(mine),
            "succeeded": sum(r.state == "succeeded" for r in mine),
            "tokens": sum(r.tokens for r in mine),
            "wait_p50": pct(waits, 0.5), "wait_p95": pct(waits, 0.95),
            "done_p50": pct(done, 0.5), "done_p95": pct(done, 0.95),
            "share": fair["share"].get(team_id),
        }
    # A backlog: some job created but not yet leased, at the request's start (DB clock ≈ host clock).
    def backlogged(at: float) -> bool:
        t = wall0 + at
        return any(r.created <= t and (r.admitted is None or r.admitted > t) for r in rows)

    inter = {}
    for label, sel in (("backlog", True), ("idle", False)):
        xs = [i for i in run.interactive if backlogged(i.at) is sel]
        ok = [i.latency_s for i in xs if i.status == 200]
        inter[label] = {"n": len(xs), "ok": len(ok), "refused": dict(Counter(i.code for i in xs if i.status != 200)),
                        "p50": pct(ok, 0.5), "p95": pct(ok, 0.95)}
    return {
        "policy": policy, "reserve": reserve, "aimd_decrease": aimd_decrease, "time_scale": scale,
        "drained": drained,
        "elapsed_s": elapsed, "events": applied,
        "jain": fair["jain"], "jain_windows": fair["jain_windows"], "fair_windows": fair["windows"],
        "teams": per_team, "interactive": inter,
        "submitted": run.submitted, "submit_errors": run.submit_errors,
        "tokens_served": mock["tokens_served"],
        "goodput": rate, "busy_s": busy_s, "budget_per_s": budget / 60 if budget else None,
        "provider_requests": mock["requests"], "provider_429": mock["rate_limited"],
        "backoffs": n_backoffs, "faulted": mock["faulted"],
        "ledger": f"exit {ledger.returncode}, {ledger.stderr.strip()}",
    }


def fmt(v: float | None, spec: str, unit: str = "") -> str:
    return "n/a" if v is None else f"{v:{spec}}{unit}"


def report(path: Path, raw: dict, results: list[dict], stamp: str) -> str:
    gw = raw.get("gateway") or {}
    lines = [
        f"# Scheduling: {path.stem} ({stamp})", "",
        "Test traffic against the mock provider (local Compose stack), not a real provider.", "",
        "## Setup",
        f"- Scenario `{path.relative_to(ROOT)}`, seed {raw.get('seed')}; arrivals for {raw.get('duration_s')} s, "
        f"then drained (bounded at {raw.get('drain_timeout_s')} s)",
        f"- Machine: {platform.processor() or platform.machine()}, {os.cpu_count()} CPUs; Python 3.13 in the image",
        f"- Time compressed {results[0]['time_scale']:g}x (see the runner's docstring); every time below is in "
        "scenario seconds" if results and results[0]["time_scale"] != 1 else "- Real time (no compression)",
        f"- {gw.get('workers', 2)} workers × concurrency {gw.get('worker_concurrency', 8)}, idle poll 0.1 s; "
        f"gateway provider budget {json.dumps(gw.get('provider_limits'))}",
        f"- Provider (mock) limits TPM {raw['provider']['limits'].get('tpm')}, RPM "
        f"{raw['provider']['limits'].get('rpm')} (fixed 60 s windows); events: "
        f"{json.dumps(results[0]['events']) if results and results[0]['events'] else 'none'} (s after the start)", "",
        "## Summary",
        "Jain's index: tokens ÷ weight per team, summed over the 10 s windows where the same two or more teams "
        "were continuously backlogged (1.0 = perfectly weighted-fair); in brackets the mean of the per-window "
        "indexes and the number of windows. Share: each team's part of those tokens. Goodput: tokens of "
        "succeeded jobs per second over the seconds when a job was waiting, against the gateway's provider "
        "budget per second (its bucket also starts full, one minute's worth, so a short run can exceed 100 %).", "",
        "| policy | reserve | AIMD cut | Jain (per-window, windows) | share | goodput (of budget) "
        "| provider 429s / requests | backoffs | drained | ledger |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in results:
        share = ", ".join(f"{n} {fmt(t['share'], '.0%')}" for n, t in r["teams"].items() if t["share"] is not None)
        good = fmt(r["goodput"], ".0f", " tok/s")
        if r["goodput"] is not None and r["budget_per_s"]:
            good += f" ({r['goodput'] / r['budget_per_s']:.0%})"
        lines.append(
            f"| {r['policy']} | {r['reserve']} | {r['aimd_decrease']} | {fmt(r['jain'], '.3f')} "
            f"({fmt(r['jain_windows'], '.3f')}, {r['fair_windows']}) | {share or 'n/a'} | {good} | "
            f"{r['provider_429']} / {r['provider_requests']} | {r['backoffs']:.0f} | {r['drained']} | {r['ledger']} |"
        )
    lines += ["", "## Per team",
              "| policy | team | weight | jobs | succeeded | tokens | wait p50 | wait p95 | done p50 | done p95 |",
              "|---|---|---|---|---|---|---|---|---|---|"]
    for r in results:
        for name, t in r["teams"].items():
            lines.append(f"| {r['policy']} | {name} | {t['weight']} | {t['jobs']} | {t['succeeded']} | "
                         f"{t['tokens']} | {fmt(t['wait_p50'], '.2f', ' s')} | {fmt(t['wait_p95'], '.2f', ' s')} | "
                         f"{fmt(t['done_p50'], '.2f', ' s')} | {fmt(t['done_p95'], '.2f', ' s')} |")
    if any(r["interactive"]["backlog"]["n"] or r["interactive"]["idle"]["n"] for r in results):
        lines += ["", "## Interactive (synchronous) calls",
                  "| policy | reserve | AIMD cut | when | requests | 200 | refused (code: n) | p50 | p95 |",
                  "|---|---|---|---|---|---|---|---|---|"]
        for r in results:
            for when, i in r["interactive"].items():
                if i["n"]:
                    refused = ", ".join(f"{k}: {v}" for k, v in sorted(i["refused"].items())) or "none"
                    lines.append(f"| {r['policy']} | {r['reserve']} | {r['aimd_decrease']} | {when} | {i['n']} | "
                                 f"{i['ok']} | {refused} | {fmt(i['p50'], '.2f', ' s')} | "
                                 f"{fmt(i['p95'], '.2f', ' s')} |")
    errs = {r["policy"]: r["submit_errors"] for r in results if r["submit_errors"]}
    if errs:
        lines += ["", f"Submit errors: {errs}"]
    return "\n".join(lines) + "\n"


async def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", required=True, type=Path)
    ap.add_argument("--policy", default="all", choices=["all", "fifo", "rr", "wfq"])
    ap.add_argument("--reserve", type=float, help="override the scenario's interactive reserve")
    ap.add_argument("--aimd-decrease", type=float, default=0.5,
                    help="LLMGW_AIMD_DECREASE; 0.99 leaves only the retry-after pause")
    ap.add_argument("--time-scale", type=float, default=1.0, help="run k times faster (see the docstring)")
    args = ap.parse_args()
    path = args.scenario.resolve()
    if path.parent != ROOT / "bench" / "scenarios":
        sys.exit("scenarios must live in bench/scenarios (the mock mounts that directory)")
    raw = yaml.safe_load(path.read_text())
    reserve = args.reserve if args.reserve is not None else float((raw.get("gateway") or {}).get("interactive_reserve", 0.2))
    policies = ["fifo", "rr", "wfq"] if args.policy == "all" else [args.policy]
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    results = []
    for policy in policies:
        print(f"--- {path.stem}: {policy} (reserve {reserve}, AIMD cut {args.aimd_decrease}, "
              f"time x{args.time_scale:g})", flush=True)
        results.append(await run_policy(raw, path, policy, reserve, args.aimd_decrease, args.time_scale))
        print(json.dumps(results[-1], default=str), flush=True)
    text = report(path, raw, results, stamp)
    RESULTS.mkdir(parents=True, exist_ok=True)
    suffix = "" if args.reserve is None else f"-reserve{args.reserve:g}"
    suffix += "" if args.aimd_decrease == 0.5 else f"-aimd{args.aimd_decrease:g}"
    suffix += "" if args.time_scale == 1 else f"-x{args.time_scale:g}"
    (RESULTS / f"{stamp}-sched-{path.stem}{suffix}.json").write_text(json.dumps(results, default=str, indent=1))
    (RESULTS / f"{stamp}-sched-{path.stem}{suffix}.md").write_text(text)
    print(text)
    return 0 if all(r["ledger"].startswith("exit 0") for r in results) else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
