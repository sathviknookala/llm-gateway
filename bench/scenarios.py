"""Scheduling experiment: run a seeded scenario under fifo, rr and wfq, and compare.

    uv run python bench/scenarios.py --scenario bench/scenarios/burst.yaml [--policy all] [--reserve 0]

Test traffic against the mock provider. For each policy:

1. Brings up its own Compose project (`llmgw-sched`, overlay
   bench/docker-compose.sched.yml) from empty volumes: the mock loads the
   scenario, and the gateway and workers get the scenario's provider budget,
   interactive reserve and the policy.
2. Seeds one funded team per workload team, with its weight.
3. Drives the workload with a seeded generator: job arrivals per team (bursts,
   Poisson), each job's type, prompt length and max_tokens; optional
   interactive (synchronous, streamed) traffic, timed per request. The true
   output length lives only in the mock's scenario.
4. Stops arrivals at duration_s, waits for the queue to drain (bounded), runs
   check-ledger, then tears the project down.

Measures, per policy:
- fairness: tokens served (prompt + completion of succeeded jobs) per team in
  10 s windows where at least two teams were backlogged; Jain's index over
  tokens ÷ weight, averaged over those windows;
- queue wait (created → first lease) p50 / p95 per team;
- interactive latency p50 / p95 and 429s, during a backlog and outside one;
- provider budget utilization (tokens the mock served ÷ its TPM over the run,
  following its events), provider 429 rate, gateway backoffs.

Writes bench/results/<UTC time>-sched-<scenario>.md and prints it. Not CI.
"""

import argparse
import asyncio
import json
import math
import os
import platform
import random
import statistics
import subprocess
import sys
import time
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


# --- the workload ---

@dataclass
class Interactive:
    at: float
    latency_s: float
    status: int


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
            status = r.status_code
    except httpx.HTTPError:
        status = 0
    run.interactive.append(Interactive(start - run.t0, time.monotonic() - start, status))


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
    started: float | None
    finished: float | None
    state: str
    tokens: int


def waiting_at(rows: list[JobRow], t: float) -> set[int]:
    """Teams with a job submitted but not yet leased at time t."""
    return {r.team for r in rows if r.created <= t and (r.started is None or r.started > t)}


def fairness(rows: list[JobRow], weights: dict[int, int]) -> tuple[float | None, int]:
    """Mean Jain's index over windows where ≥ 2 teams were continuously backlogged.

    A team counts as backlogged in a window only if it had a job waiting at
    every 1 s sample in it: a team asking for less than its fair share is
    served as it asks, and isn't an unfairness.
    """
    if not rows:
        return None, 0
    start = min(r.created for r in rows)
    end = max((r.finished or r.created) for r in rows)
    scores = []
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
            if any(served.values()):
                scores.append(jain([served[team] / weights[team] for team in backlogged]))
        t = w_end
    return (statistics.mean(scores) if scores else None), len(scores)


def allowance(sc: mock_scenario.Scenario, seconds: float) -> float:
    """Tokens the provider allows over the run: it counts fixed 60 s windows, so
    each window started allows its TPM (the lowest in effect during it, as
    the scenario's events change it)."""
    total, k = 0.0, 0
    while k * 60 < seconds:
        lo, hi = k * 60, (k + 1) * 60
        tpms = [sc.tpm or 0]
        for e in sc.events:
            if "limits.tpm" in e.set and e.at_s <= lo:
                tpms = [e.set["limits.tpm"]]
        tpms += [e.set["limits.tpm"] for e in sc.events if "limits.tpm" in e.set and lo < e.at_s < hi]
        total += min(tpms)
        k += 1
    return total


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


async def run_policy(raw: dict, path: Path, policy: str, reserve: float) -> dict[str, Any]:
    gw = raw.get("gateway") or {}
    wl = raw["workload"]
    sc = mock_scenario.parse(raw)
    env = {
        "LLMGW_SCHED_POLICY": policy,
        "LLMGW_PROVIDER_LIMITS": json.dumps(gw.get("provider_limits") or {}),
        "LLMGW_INTERACTIVE_RESERVE": str(reserve),
        "LLMGW_TEAM_TPM": str(gw.get("team_tpm") or ""),
        "LLMGW_WORKER_CONCURRENCY": str(gw.get("worker_concurrency", 8)),
        "LLMGW_BENCH_SCENARIO": path.name,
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
        limits = httpx.Limits(max_connections=512, max_keepalive_connections=128)
        async with httpx.AsyncClient(base_url=GATEWAY, timeout=httpx.Timeout(300, connect=10), limits=limits) as c:
            sem = asyncio.Semaphore(64)
            run.t0 = time.monotonic() + 1
            wall0 = time.time() + 1
            tasks = [submit_jobs(c, run, t, keys[t["name"]], wl["job_types"], random.Random(rng.random()), sem)
                     for t in teams]
            tasks += [interactive(c, run, s, keys[s["team"]], wl["job_types"], random.Random(rng.random()))
                      for s in wl.get("interactive") or []]
            await asyncio.gather(*tasks)
        conn = await asyncpg.connect(DB)
        try:
            drained = await wait_drained(conn, float(raw.get("drain_timeout_s", 300)))
            elapsed = time.time() - wall0
            rows = [JobRow(r["team_id"], r["c"], r["s"], r["f"], r["state"], r["tokens"]) for r in await conn.fetch(
                """
                SELECT team_id, extract(epoch FROM created_at)::float8 AS c,
                       extract(epoch FROM started_at)::float8 AS s, extract(epoch FROM finished_at)::float8 AS f,
                       state::text, coalesce((result->'usage'->>'total_tokens')::int, 0) AS tokens
                  FROM jobs
                """)]
        finally:
            await conn.close()
        async with httpx.AsyncClient() as c:
            mock = (await c.get(f"{MOCK}/mock/stats")).json()
        ledger = subprocess.run([*COMPOSE, "exec", "-T", "gateway", "llmgw", "check-ledger"], cwd=ROOT,
                                capture_output=True, text=True)
        n_backoffs = backoffs()
    finally:
        compose("down", "-v", "--remove-orphans", check=False)

    weights = {ids[t["name"]]: int(t.get("weight", 1)) for t in teams}
    names = {v: k for k, v in ids.items()}
    fair, windows = fairness(rows, weights)
    per_team = {}
    for team_id, name in names.items():
        mine = [r for r in rows if r.team == team_id]
        if not mine:
            continue
        waits = [r.started - r.created for r in mine if r.started is not None]
        per_team[name] = {
            "weight": weights[team_id], "jobs": len(mine),
            "succeeded": sum(r.state == "succeeded" for r in mine),
            "tokens": sum(r.tokens for r in mine),
            "wait_p50": pct(waits, 0.5), "wait_p95": pct(waits, 0.95),
        }
    # A backlog: some job created but not yet leased, at the request's start (DB clock ≈ host clock).
    def backlogged(at: float) -> bool:
        t = wall0 + at
        return any(r.created <= t and (r.started is None or r.started > t) for r in rows)

    inter = {}
    for label, sel in (("backlog", True), ("idle", False)):
        xs = [i for i in run.interactive if backlogged(i.at) is sel]
        ok = [i.latency_s for i in xs if i.status == 200]
        inter[label] = {"n": len(xs), "ok": len(ok), "429": sum(i.status == 429 for i in xs),
                        "p50": pct(ok, 0.5), "p95": pct(ok, 0.95)}
    return {
        "policy": policy, "reserve": reserve, "drained": drained, "elapsed_s": elapsed,
        "fairness": fair, "fair_windows": windows, "teams": per_team, "interactive": inter,
        "submitted": run.submitted, "submit_errors": run.submit_errors,
        "tokens_served": mock["tokens_served"],
        "utilization": mock["tokens_served"] / allowance(sc, elapsed) if elapsed > 0 else None,
        "provider_requests": mock["requests"], "provider_429": mock["rate_limited"],
        "backoffs": n_backoffs, "faulted": mock["faulted"],
        "ledger": f"exit {ledger.returncode}, {ledger.stderr.strip()}",
    }


def fmt_s(v: float | None) -> str:
    return "n/a" if v is None else f"{v:.2f} s"


def report(path: Path, raw: dict, results: list[dict], stamp: str) -> str:
    gw = raw.get("gateway") or {}
    lines = [
        f"# Scheduling: {path.stem} ({stamp})", "",
        "Test traffic against the mock provider (local Compose stack), not a real provider.", "",
        "## Setup",
        f"- Scenario `{path.relative_to(ROOT)}`, seed {raw.get('seed')}; arrivals for {raw.get('duration_s')} s, "
        f"then drained (bounded at {raw.get('drain_timeout_s')} s)",
        f"- Machine: {platform.processor() or platform.machine()}, {os.cpu_count()} CPUs; Python 3.13 in the image",
        f"- {gw.get('workers', 2)} workers × concurrency {gw.get('worker_concurrency', 8)}, idle poll 0.1 s; "
        f"gateway provider budget {json.dumps(gw.get('provider_limits'))}",
        f"- Provider (mock) limits TPM {raw['provider']['limits'].get('tpm')}, RPM "
        f"{raw['provider']['limits'].get('rpm')}; events: {raw.get('events') or 'none'}", "",
        "## Summary",
        "Jain's index: tokens ÷ weight per team in 10 s windows where at least two teams were continuously "
        "backlogged (1.0 = perfectly weighted-fair). Utilization: tokens the mock served ÷ what its fixed 60 s "
        "windows allowed over the run (arrivals plus drain).", "",
        "| policy | reserve | Jain (windows) | utilization | provider 429s / requests | backoffs | drained | ledger |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for r in results:
        j = "n/a" if r["fairness"] is None else f"{r['fairness']:.3f}"
        lines.append(
            f"| {r['policy']} | {r['reserve']} | {j} ({r['fair_windows']}) | {r['utilization']:.0%} | "
            f"{r['provider_429']} / {r['provider_requests']} | {r['backoffs']:.0f} | {r['drained']} | {r['ledger']} |"
        )
    lines += ["", "## Per team", "| policy | team | weight | jobs | succeeded | tokens | wait p50 | wait p95 |",
              "|---|---|---|---|---|---|---|---|"]
    for r in results:
        for name, t in r["teams"].items():
            lines.append(f"| {r['policy']} | {name} | {t['weight']} | {t['jobs']} | {t['succeeded']} | "
                         f"{t['tokens']} | {fmt_s(t['wait_p50'])} | {fmt_s(t['wait_p95'])} |")
    if any(r["interactive"]["backlog"]["n"] or r["interactive"]["idle"]["n"] for r in results):
        lines += ["", "## Interactive (synchronous) calls",
                  "| policy | reserve | when | requests | 200 | 429 | p50 | p95 |", "|---|---|---|---|---|---|---|---|"]
        for r in results:
            for when, i in r["interactive"].items():
                if i["n"]:
                    lines.append(f"| {r['policy']} | {r['reserve']} | {when} | {i['n']} | {i['ok']} | {i['429']} | "
                                 f"{fmt_s(i['p50'])} | {fmt_s(i['p95'])} |")
    errs = {r["policy"]: r["submit_errors"] for r in results if r["submit_errors"]}
    if errs:
        lines += ["", f"Submit errors: {errs}"]
    return "\n".join(lines) + "\n"


async def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", required=True, type=Path)
    ap.add_argument("--policy", default="all", choices=["all", "fifo", "rr", "wfq"])
    ap.add_argument("--reserve", type=float, help="override the scenario's interactive reserve")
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
        print(f"--- {path.stem}: {policy} (reserve {reserve})", flush=True)
        results.append(await run_policy(raw, path, policy, reserve))
        print(json.dumps(results[-1], default=str), flush=True)
    text = report(path, raw, results, stamp)
    RESULTS.mkdir(parents=True, exist_ok=True)
    suffix = "" if args.reserve is None else f"-reserve{args.reserve:g}"
    (RESULTS / f"{stamp}-sched-{path.stem}{suffix}.json").write_text(json.dumps(results, default=str, indent=1))
    (RESULTS / f"{stamp}-sched-{path.stem}{suffix}.md").write_text(text)
    print(text)
    return 0 if all(r["ledger"].startswith("exit 0") for r in results) else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
