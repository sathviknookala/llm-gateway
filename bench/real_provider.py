"""Real-provider run: a few hundred OpenAI calls, then the books against OpenAI's usage export.

    uv run python bench/real_provider.py run --phase smoke     # then A, B, C, D, each in its own hour
    uv run python bench/real_provider.py watch                 # poll the export until it stops changing
    uv run python bench/real_provider.py report --phase A      # tokens: export vs books
    uv run python bench/real_provider.py reconcile --phase A [--apply] [--max-drift-pct inf]
    uv run python bench/real_provider.py export --phase smoke [--check-filter]

`--target mock` rehearses the same commands against the mock provider, one Compose
project per phase, with short timings. The mock bills a cut stream up to the cut, so
a rehearsal checks the harness and says nothing about what OpenAI bills.

The export is a total per model and hour, so each phase owns a UTC hour: `run` starts
between :05 and :35, refuses an hour that already has calls, and stops the gateway and
the workers by :50 whatever happens.

  smoke  2 streams and 1 job
  A      180 short and 20 long streams, 100 short jobs, all read to the end
  B      50 long streams, each dropped by the client after 20 chunks
  C      20 long streams; the gateway is SIGKILLed once all are under way
  D      8 long jobs; the worker is SIGKILLed while all run, then started again

Every long call sends the same prompt and cap, so A's long streams give the true prompt
count and show that a long reply reaches the cap. B, C and D are judged on raw tokens:
in credits, the pessimistic prompt estimate would hide what a cut costs.

Keys come from two files, mode 600, outside the repo:
  ~/.config/llmgw/openai.env        LLMGW_UPSTREAM_API_KEY  (gateway and workers)
  ~/.config/llmgw/openai-admin.env  LLMGW_USAGE_API_KEY, LLMGW_USAGE_PROJECT_IDS  (this process only)

Manifests go to bench/results/real-provider/<target>/ and hold no keys, prompts or
provider error bodies. `--max-usd` bounds the worst case of every run so far together.
"""

import argparse
import asyncio
import json
import os
import subprocess
import sys
import time
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import asyncpg
import httpx
import orjson

from llmgw.config import Settings
from llmgw.gateway.meter import StreamMeter
from llmgw.pricing import estimate_prompt_tokens
from llmgw.reconcile import USAGE_PATH, Usage, fetch_usage

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "bench" / "results" / "real-provider"
KEYS = Path.home() / ".config" / "llmgw"
OPENAI = "https://api.openai.com"

MODEL = "gpt-4o-mini"
ALIASES = {"gpt-4o-mini-2024-07-18": MODEL}
PRICES = {MODEL: {"input": 3, "output": 12}}
USD_PER_TOKEN = (0.15e-6, 0.60e-6)
JOB_ATTEMPTS = 2
ORG = "real-provider-run"

SHORT = ("Explain, for a reader new to the subject, how a double-entry ledger records a payment between two "
         "accounts, why every posting has to sum to zero, and what an auditor can check from the entries alone. "
         "Use plain sentences and one small example. Variation {n}.")
LONG = "Write a detailed, continuous story about a lighthouse keeper, at least 3000 words long. Do not stop early."
SHORT_CAP, LONG_CAP = 200, 800
CUT_CHUNKS = 20
UNDER_WAY_CHUNKS = 10
MAX_429 = 3

START_MINUTES = (5, 35)
STOP_MINUTE = 50
HOUR = timedelta(hours=1)


@dataclass(frozen=True)
class Phase:
    short_streams: int = 0
    long_streams: int = 0
    short_jobs: int = 0
    long_jobs: int = 0
    action: str | None = None  # "cut", "kill_gateway" or "kill_worker"
    concurrency: int = 8


PHASES = {
    "smoke": Phase(short_streams=2, short_jobs=1),
    "A": Phase(short_streams=180, long_streams=20, short_jobs=100),
    "B": Phase(long_streams=50, action="cut"),
    "C": Phase(long_streams=20, action="kill_gateway", concurrency=20),
    "D": Phase(long_jobs=8, action="kill_worker"),
}


class Stop(Exception):
    """The phase can't go on; the gateway and workers are stopped."""


# --- guards ---


def hour_of(t: datetime) -> datetime:
    return t.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def check_start(now: datetime) -> None:
    first, last = START_MINUTES
    if not first <= now.minute < last:
        raise Stop(f"start between :{first:02} and :{last:02}; it is :{now.minute:02}")


async def check_fresh_hour(conn: asyncpg.Connection, hour: datetime) -> None:
    used = await conn.fetchval(
        "SELECT count(*) FROM provider_calls WHERE sent_at >= $1 AND sent_at < $2", hour, hour + HOUR)
    if used:
        raise Stop(f"{used} call(s) already recorded in the hour from {hour.isoformat()}; wait for the next one")


def worst_usd(phase: Phase) -> float:
    """Every call at its estimated prompt and full cap, every job at every attempt."""
    total = 0.0
    for content, cap, n in (
        (SHORT.format(n=999), SHORT_CAP, phase.short_streams + JOB_ATTEMPTS * phase.short_jobs),
        (LONG, LONG_CAP, phase.long_streams + JOB_ATTEMPTS * phase.long_jobs),
    ):
        prompt = estimate_prompt_tokens([{"role": "user", "content": content}])
        total += n * (prompt * USD_PER_TOKEN[0] + cap * USD_PER_TOKEN[1])
    return total


def check_budget(phase: Phase, earlier: list[dict], max_usd: float) -> float:
    worst = worst_usd(phase)
    total = worst + sum(m["worst_usd"] for m in earlier)
    if total > max_usd:
        raise Stop(f"worst case ${total:.3f} over all runs is above --max-usd {max_usd:g}")
    return worst


def read_keys(path: Path, required: set[str]) -> dict[str, str]:
    """A KEY=value file holding exactly `required`, readable by its owner only."""
    if not path.exists():
        raise Stop(f"{path} doesn't exist; it should set {', '.join(sorted(required))}")
    if path.stat().st_mode & 0o077:
        raise Stop(f"{path} is readable by others; chmod 600 it")
    lines = [x.strip() for x in path.read_text().splitlines()]
    values = dict(x.split("=", 1) for x in lines if x and not x.startswith("#") and "=" in x)
    values = {k.strip(): v.strip() for k, v in values.items()}
    if set(values) != required or not all(values.values()):
        raise Stop(f"{path} must set exactly {', '.join(sorted(required))}")
    return values


class Tripwire:
    """Stops the phase on errors that repeating would only make worse."""

    def __init__(self) -> None:
        self.refused = 0

    def seen(self, status: int | None, code: str | None) -> None:
        if status == 429 or code == "upstream_429":
            # The gateway hides the provider's body, so an exhausted quota looks like a rate limit.
            self.refused += 1
            if self.refused >= MAX_429:
                raise Stop(f"{self.refused} refusals with 429: rate limited, or out of quota")
        elif (status is not None and status != 200) or code is not None:
            raise Stop(f"a call failed: status {status}, {code}")


# --- manifests ---


def manifests(target: str) -> list[dict]:
    return [json.loads(p.read_text()) for p in sorted((RESULTS / target).glob("*-phase-*.json"))]


def latest(target: str, name: str) -> dict:
    found = [m for m in manifests(target) if m["phase"] == name and m["complete"]]
    if not found:
        raise Stop(f"no complete run of phase {name} against {target}")
    return found[-1]


def save(manifest: dict) -> Path:
    folder = RESULTS / manifest["target"]
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{manifest['started']}-phase-{manifest['phase']}.json"
    path.write_text(json.dumps(manifest, indent=1))
    return path


# --- the stack ---


class Stack:
    def __init__(self, target: str, phase: str) -> None:
        self.mock = target == "mock"
        self.project = f"llmgw-real-mock-{phase.lower()}" if self.mock else "llmgw-real"
        self.hold_ttl_s, self.upstream_timeout_s, self.lag_s = (40, 20, 40) if self.mock else (180, 120, 7200)
        self.env = {
            **os.environ,
            "LLMGW_REAL_UPSTREAM_URL": "http://mock-provider:8100" if self.mock else OPENAI,
            "LLMGW_REAL_KEY_FILE": "./no-key-file" if self.mock else str(KEYS / "openai.env"),
            "LLMGW_REAL_HOLD_TTL_S": str(self.hold_ttl_s),
            "LLMGW_REAL_UPSTREAM_TIMEOUT_S": str(self.upstream_timeout_s),
        }

    def compose(self, *args: str) -> str:
        r = subprocess.run(
            ["docker", "compose", "-p", self.project, "-f", "docker-compose.yml", "-f",
             "bench/docker-compose.real.yml", "--profile", "stack", *args],
            cwd=ROOT, env=self.env, capture_output=True, text=True)
        if r.returncode != 0:
            raise Stop(f"docker compose {' '.join(args)} failed:\n{r.stderr[-2000:]}")
        return r.stdout

    async def do(self, *args: str) -> str:
        return await asyncio.to_thread(self.compose, *args)

    def port(self, service: str, port: int) -> int:
        return int(self.compose("port", service, str(port)).strip().rsplit(":", 1)[1])

    @property
    def db(self) -> str:
        return f"postgresql://llmgw:llmgw@127.0.0.1:{self.port('postgres', 5432)}/llmgw"

    def usage_env(self) -> dict[str, str]:
        if self.mock:
            return {"LLMGW_USAGE_URL": f"http://127.0.0.1:{self.port('mock-provider', 8100)}"}
        keys = read_keys(KEYS / "openai-admin.env", {"LLMGW_USAGE_API_KEY", "LLMGW_USAGE_PROJECT_IDS"})
        return {"LLMGW_USAGE_URL": OPENAI, **keys}

    def usage_settings(self) -> Settings:
        env = self.usage_env()
        return Settings(
            database_url="", db_pool_min=1, db_pool_max=1, usage_url=env["LLMGW_USAGE_URL"],
            usage_api_key=env.get("LLMGW_USAGE_API_KEY"), model_aliases=ALIASES,
            usage_project_ids=tuple(p for p in env.get("LLMGW_USAGE_PROJECT_IDS", "").split(",") if p),
        )


async def wait_ready(url: str) -> None:
    async with httpx.AsyncClient(timeout=2) as c:
        for _ in range(120):
            try:
                if (await c.get(f"{url}/readyz")).status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            await asyncio.sleep(1)
    raise Stop("the gateway never became ready")


async def team_key(stack: Stack, conn: asyncpg.Connection) -> str:
    """A key for the run's one team. One org for good: the reconciler refuses a window with two."""
    team = await conn.fetchval("SELECT t.id FROM teams t JOIN orgs o ON o.id = t.org_id WHERE o.name = $1", ORG)
    if team is None:
        out = await stack.do("exec", "-T", "gateway", "llmgw", "seed", "--org", ORG)
        return json.loads(out)["teams"][0]["key"]
    return (await stack.do("exec", "-T", "gateway", "llmgw", "create-key", "--team-id", str(team))).split()[-1]


# --- traffic ---


def request(content: str, cap: int, *, mock: bool) -> dict:
    body = {"model": MODEL, "messages": [{"role": "user", "content": content}], "max_completion_tokens": cap}
    if mock:
        body["mock"] = {"tokens": 5000, "delay_ms": 10} if cap == LONG_CAP else {"tokens": 120}
    return body


async def stream(client: httpx.AsyncClient, body: dict, *, long: bool, cut_after: int | None, trip: Tripwire,
                 progress: Counter) -> dict:
    """One streamed call, as the client saw it."""
    meter = StreamMeter(collect=True)
    out = {"kind": "stream", "long": long, "status": None, "code": None, "request_id": None, "end": "error"}
    me = object()
    try:
        async with client.stream("POST", "/v1/chat/completions", json={**body, "stream": True}) as r:
            out.update(status=r.status_code, request_id=r.headers.get("x-llmgw-request-id"))
            if r.status_code != 200:
                raw = await r.aread()
                try:
                    out["code"] = orjson.loads(raw)["error"].get("code")
                except (orjson.JSONDecodeError, KeyError, TypeError, AttributeError):
                    out["code"] = "unreadable"
                trip.seen(r.status_code, out["code"])
                return out
            async for chunk in r.aiter_raw():
                meter.feed(chunk)
                progress[me] = meter.content_chunks
                if cut_after is not None and meter.content_chunks >= cut_after:
                    out["end"] = "cut"
                    break
            else:
                out["end"] = "done" if meter.done else "dropped"
    except httpx.HTTPError:
        out["end"] = "dropped"
    out.update(chunks=meter.content_chunks, model=meter.meta.get("model"), finish_reason=meter.finish_reason,
               usage=[meter.usage.prompt_tokens, meter.usage.completion_tokens] if meter.usage else None)
    return out


async def submit(client: httpx.AsyncClient, body: dict, trip: Tripwire) -> int:
    r = await client.post("/v1/jobs", json=body)
    if r.status_code != 202:
        trip.seen(r.status_code, None)
        raise Stop(f"a job was refused with {r.status_code}")
    return r.json()["id"]


async def wait_quiet(conn: asyncpg.Connection, trip: Tripwire) -> None:
    """Until nothing is held or live. Failed attempts count against the tripwire."""
    counted = 0
    while True:
        failed = await conn.fetch(
            "SELECT error FROM job_attempts WHERE error LIKE 'upstream\\_4%' ORDER BY finished_at")
        for r in failed[counted:]:
            trip.seen(None, r["error"])
        counted = len(failed)
        held = await conn.fetchval("SELECT count(*) FROM holds WHERE state = 'held'")
        live = await conn.fetchval("SELECT count(*) FROM jobs WHERE state IN ('queued', 'running')")
        if not held and not live:
            return
        await asyncio.sleep(1)


async def until(check, what: str, timeout: float = 60) -> None:
    deadline = time.monotonic() + timeout
    while not await check():
        if time.monotonic() > deadline:
            raise Stop(f"timed out waiting for {what}")
        await asyncio.sleep(0.05)


async def drive(stack: Stack, conn: asyncpg.Connection, client: httpx.AsyncClient, phase: Phase,
                calls: list[dict]) -> None:
    trip, progress, gate = Tripwire(), Counter(), asyncio.Semaphore(phase.concurrency)
    cut_after = CUT_CHUNKS if phase.action == "cut" else None

    async def one(content: str, cap: int) -> None:
        async with gate:
            calls.append(await stream(client, request(content, cap, mock=stack.mock), long=cap == LONG_CAP,
                                      cut_after=cut_after, trip=trip, progress=progress))

    try:
        async with asyncio.TaskGroup() as tg:
            for i in range(phase.short_streams):
                tg.create_task(one(SHORT.format(n=i), SHORT_CAP))
            for _ in range(phase.long_streams):
                tg.create_task(one(LONG, LONG_CAP))
            for i in range(phase.short_jobs):
                await submit(client, request(SHORT.format(n=i), SHORT_CAP, mock=stack.mock), trip)
            for _ in range(phase.long_jobs):
                await submit(client, request(LONG, LONG_CAP, mock=stack.mock), trip)

            if phase.action == "kill_gateway":
                async def under_way() -> bool:
                    return sum(n >= UNDER_WAY_CHUNKS for n in progress.values()) == phase.long_streams
                await until(under_way, "every stream to be under way")
                await stack.do("kill", "-s", "KILL", "gateway")
            elif phase.action == "kill_worker":
                async def all_leased() -> bool:
                    n = await conn.fetchval("SELECT count(*) FROM jobs WHERE state = 'running'")
                    return n == phase.long_jobs
                await until(all_leased, "every job to be running")
                await asyncio.sleep(2)  # running starts at the lease; let the requests go out
                await stack.do("kill", "-s", "KILL", "worker")
                await stack.do("start", "worker")
            await wait_quiet(conn, trip)
    except* Stop as group:
        first: BaseException = group
        while isinstance(first, BaseExceptionGroup):
            first = first.exceptions[0]
        raise first from None


async def strays(conn: asyncpg.Connection, hour: datetime) -> int:
    """Calls since `hour` that didn't stay inside it. An unknown call is closed later by the sweeper."""
    return await conn.fetchval(
        "SELECT count(*) FROM provider_calls WHERE sent_at >= $1"
        " AND (sent_at >= $2 OR (finished_at >= $2 AND state <> 'unknown'))", hour, hour + HOUR)


async def run(target: str, name: str, max_usd: float) -> int:
    phase, stack = PHASES[name], Stack(target, name)
    check_start(datetime.now(UTC))
    worst = check_budget(phase, manifests(target), max_usd)
    if not stack.mock:
        read_keys(KEYS / "openai.env", {"LLMGW_UPSTREAM_API_KEY"})
        stack.usage_env()
    print(f"phase {name} against {target}: worst case ${worst:.4f}", flush=True)
    # The mock keeps its bill in memory: recreating it would lose an earlier run's.
    keep, extra = (["--no-recreate"], ["mock-provider"]) if stack.mock else ([], [])
    await stack.do("up", "-d", "--build", "--wait", *keep, "postgres", "redis", "sweeper", *extra)
    conn = await asyncpg.connect(stack.db)
    now = datetime.now(UTC)
    hour = hour_of(now)
    try:
        check_start(now)
        await check_fresh_hour(conn, hour)
    except Stop:
        await conn.close()
        raise
    manifest = dict(target=target, phase=name, started=f"{now:%Y%m%dT%H%M%SZ}", hour=hour.isoformat(),
                    model=MODEL, worst_usd=0 if stack.mock else worst, complete=False, error=None, calls=[])
    try:
        await stack.do("up", "-d", *keep, "gateway", "worker")
        url = f"http://127.0.0.1:{stack.port('gateway', 8000)}"
        await wait_ready(url)
        key = await team_key(stack, conn)
        save(manifest)  # before any call, so a crash still counts against --max-usd
        left = (hour + timedelta(minutes=STOP_MINUTE) - datetime.now(UTC)).total_seconds()
        async with asyncio.timeout(left), httpx.AsyncClient(
            base_url=url, headers={"authorization": f"Bearer {key}"}, timeout=httpx.Timeout(150, connect=5),
        ) as client:
            await drive(stack, conn, client, phase, manifest["calls"])
        if n := await strays(conn, hour):
            raise Stop(f"{n} call(s) ran outside the hour")
        manifest["complete"] = True
    except TimeoutError:
        manifest["error"] = f"stopped at :{STOP_MINUTE}"
    except Stop as e:
        manifest["error"] = str(e)
    finally:
        await stack.do("stop", "gateway", "worker")
        manifest["states"] = {r["state"]: r["n"] for r in await conn.fetch(
            "SELECT state::text, count(*) AS n FROM provider_calls WHERE sent_at >= $1 GROUP BY 1", hour)}
        print(f"wrote {save(manifest).relative_to(ROOT)}")
        await conn.close()
    ends = dict(Counter(c["end"] for c in manifest["calls"]))
    models = sorted({c["model"] for c in manifest["calls"] if c.get("model")})
    print(f"streams {ends}, recorded calls {manifest['states']}, models {models}")
    print("complete" if manifest["complete"] else f"INCOMPLETE: {manifest['error']}")
    return 0 if manifest["complete"] else 1


# --- after the hour ---


def cut_verdict(billed: int, to_cut: int, full: int) -> str:
    """Which billing rule the output tokens of the cut calls fit."""
    if billed <= 0.1 * to_cut:
        return "nothing"
    if billed >= 0.9 * full:
        return "the whole reply"
    if billed <= 3 * to_cut:
        return "about what was generated by the cut"
    return "more than the cut, less than the whole reply"


def long_prompt_tokens(target: str) -> int | None:
    """The provider's own count for the long prompt, from phase A."""
    try:
        counts = {c["usage"][0] for c in latest(target, "A")["calls"] if c["long"] and c.get("usage")}
    except Stop:
        return None
    return counts.pop() if len(counts) == 1 else None


async def hour_usage(stack: Stack, hour: datetime) -> Usage:
    async with httpx.AsyncClient(timeout=60) as http:
        usage = await fetch_usage(http, stack.usage_settings(), hour, hour + HOUR)
    others = {m for m, _ in usage} - {MODEL}
    if others:
        raise Stop(f"the export has models this run didn't use: {', '.join(sorted(others))}; is the project shared?")
    return usage.get((MODEL, hour), Usage())


async def report(target: str, name: str) -> int:
    m, stack = latest(target, name), Stack(target, name)
    hour = datetime.fromisoformat(m["hour"])
    export = await hour_usage(stack, hour)
    conn = await asyncpg.connect(stack.db)
    rows = {r["state"]: r for r in await conn.fetch(
        "SELECT state::text, count(*) AS n, coalesce(sum(prompt_tokens), 0)::bigint AS input,"
        " coalesce(sum(completion_tokens), 0)::bigint AS output, sum(booked)::bigint AS booked"
        " FROM provider_calls WHERE sent_at >= $1 AND sent_at < $2 GROUP BY 1", hour, hour + HOUR)}
    await conn.close()
    print(f"phase {name} against {target}, hour {hour.isoformat()}")
    print(f"{'':12}{'calls':>8}{'input':>10}{'output':>10}{'booked':>12}")
    print(f"{'export':12}{export.requests:>8}{export.input:>10}{export.output:>10}")
    for state, r in sorted(rows.items()):
        print(f"{state:12}{r['n']:>8}{r['input']:>10}{r['output']:>10}{r['booked']:>12}")
    known = rows.get("reported")
    rest = Usage(export.requests - (known["n"] if known else 0), export.input - (known["input"] if known else 0),
                 export.output - (known["output"] if known else 0))
    print(f"{'unexplained':12}{rest.requests:>8}{rest.input:>10}{rest.output:>10}   (export - reported)")

    open_calls = sum(r["n"] for s, r in rows.items() if s in ("estimated", "unknown"))
    if not open_calls:
        clean = rest == Usage()
        print("every reported call matches the export token for token" if clean else "MISMATCH on reported calls")
        return 0 if clean else 1
    prompt = long_prompt_tokens(target)
    print(f"{open_calls} call(s) without usage; the export counts {rest.requests} of them")
    if prompt is not None:
        print(f"input: {rest.input} billed, {open_calls * prompt} if every prompt is billed ({prompt} each)")
    full = open_calls * LONG_CAP
    seen = sum(c.get("chunks", 0) for c in m["calls"] if c["long"] and not c.get("usage"))
    if seen:
        print(f"output: {rest.output} billed, {seen} chunks seen by the cut, {full} if billed to the cap:"
              f" {cut_verdict(rest.output, seen, full)}")
    else:
        print(f"output: {rest.output} billed, {full} if billed to the cap; nobody saw how much was generated")
    return 0


def reconcile(target: str, name: str, extra: list[str]) -> int:
    """`llmgw reconciler` on the phase's hour. The admin key goes to this child process only."""
    stack, hour = Stack(target, name), datetime.fromisoformat(latest(target, name)["hour"])
    env = {
        **os.environ, **stack.usage_env(), "LLMGW_DATABASE_URL": stack.db, "LLMGW_PRICES": json.dumps(PRICES),
        "LLMGW_MODEL_ALIASES": json.dumps(ALIASES), "LLMGW_HOLD_TTL_S": str(stack.hold_ttl_s),
        "LLMGW_UPSTREAM_TIMEOUT_S": str(stack.upstream_timeout_s), "LLMGW_RECONCILE_LAG_S": str(stack.lag_s),
    }

    def llmgw(*args: str) -> int:
        return subprocess.run([sys.executable, "-m", "llmgw", *args], cwd=ROOT, env=env).returncode

    code = llmgw("reconciler", "--org-id", "1", "--from", hour.isoformat(), "--to", (hour + HOUR).isoformat(), *extra)
    ledger = llmgw("check-ledger")
    print("check-ledger: " + ("clean" if ledger == 0 else "PROBLEMS"))
    return code or ledger


async def export(target: str, name: str, check_filter: bool) -> int:
    """The export for the phase's hour as the provider sends it: to a file, with its field names printed."""
    stack, hour = Stack(target, name), datetime.fromisoformat(latest(target, name)["hour"])
    s = stack.usage_settings()
    projects = ["proj_llmgw_no_such_project"] if check_filter else list(s.usage_project_ids)
    params = {"start_time": int(hour.timestamp()), "end_time": int((hour + HOUR).timestamp()),
              "bucket_width": "1h", "group_by": ["model"], "limit": 1, "project_ids": projects}
    headers = {"authorization": f"Bearer {s.usage_api_key}"} if s.usage_api_key else {}
    async with httpx.AsyncClient(timeout=60) as http:
        r = await http.get(s.usage_url + USAGE_PATH, params=params, headers=headers)
    if check_filter:
        results = [x for b in r.json()["data"] for x in b["results"]] if r.status_code == 200 else []
        print(f"unknown project: status {r.status_code}, {len(results)} result(s)")
        print("the project filter is ignored" if results else "the project filter is honoured")
        return 1 if results else 0
    if r.status_code != 200:
        raise Stop(f"the export answered {r.status_code}")
    path = RESULTS / target / f"export-{hour:%Y%m%dT%H}.json"
    path.write_text(json.dumps(r.json(), indent=1))
    fields = sorted({k for b in r.json()["data"] for x in b["results"] for k in x})
    print(f"wrote {path.relative_to(ROOT)}\nresult fields: {', '.join(fields) or '(no results yet)'}")
    return 0


async def watch(target: str, every_s: float, stable: int) -> int:
    """Poll each phase's hour until its totals are non-zero and repeat `stable` times; log every change."""
    pending = {n: latest(target, n) for n in PHASES if any(m["phase"] == n and m["complete"] for m in manifests(target))}
    if not pending:
        raise Stop("nothing to watch")
    seen: dict[str, tuple[Usage, int]] = {}
    log = RESULTS / target / "watch.jsonl"
    while True:
        for name, m in list(pending.items()):
            hour, now = datetime.fromisoformat(m["hour"]), datetime.now(UTC)
            try:
                usage = await hour_usage(Stack(target, name), hour)
            except httpx.HTTPError as e:
                print(f"{now:%H:%M} {name}: {type(e).__name__}, retrying")
                continue
            before, repeats = seen.get(name, (None, 0))
            repeats = repeats + 1 if usage == before else 0
            seen[name] = usage, repeats
            if usage != before:
                line = dict(at=now.isoformat(), phase=name, minutes_after_hour=round((now - hour - HOUR).total_seconds() / 60),
                            requests=usage.requests, input=usage.input, output=usage.output)
                with log.open("a") as f:
                    f.write(json.dumps(line) + "\n")
                print(line, flush=True)
            if repeats >= stable and usage.requests and now >= hour + HOUR:
                print(f"{name}: stable")
                del pending[name]
        if not pending:
            return 0
        await asyncio.sleep(every_s)


def down(target: str, name: str, discard_books: bool) -> int:
    if target != "mock" and not discard_books:
        raise Stop("this deletes the books of the real run; pass --discard-books once they are reconciled")
    Stack(target, name).compose("down", "-v")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=("run", "watch", "report", "reconcile", "export", "down"))
    ap.add_argument("--target", choices=("openai", "mock"), default="openai")
    ap.add_argument("--phase", choices=tuple(PHASES))
    ap.add_argument("--max-usd", type=float, default=1.0, help="run: worst case of all runs together (default 1)")
    ap.add_argument("--apply", action="store_true", help="reconcile: post corrections")
    ap.add_argument("--max-drift-pct", help="reconcile: passed to llmgw reconciler")
    ap.add_argument("--check-filter", action="store_true", help="export: ask for a project that doesn't exist")
    ap.add_argument("--every", type=float, default=600, help="watch: seconds between polls")
    ap.add_argument("--stable", type=int, default=3, help="watch: unchanged polls before a phase counts as final")
    ap.add_argument("--discard-books", action="store_true", help="down: delete the real run's database")
    a = ap.parse_args()
    if a.command != "watch" and a.phase is None:
        ap.error("--phase is required")
    try:
        match a.command:
            case "run":
                return asyncio.run(run(a.target, a.phase, a.max_usd))
            case "watch":
                return asyncio.run(watch(a.target, a.every, a.stable))
            case "report":
                return asyncio.run(report(a.target, a.phase))
            case "reconcile":
                extra = ["--apply"] if a.apply else []
                extra += ["--max-drift-pct", a.max_drift_pct] if a.max_drift_pct else []
                return reconcile(a.target, a.phase, extra)
            case "export":
                return asyncio.run(export(a.target, a.phase, a.check_filter))
            case _:
                return down(a.target, a.phase, a.discard_books)
    except Stop as e:
        print(f"stopped: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
