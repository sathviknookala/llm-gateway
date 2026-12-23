"""Reconciler: compare the provider's usage export with the calls we recorded, and
optionally post the difference.

The export is a total per model and hour (UTC), so that is what a line compares:

    drift = export cost - booked - corrections earlier runs posted for the line

Costs are tokens at our own prices. Tokens our calls account for are valued at
each call's own price; the rest at the line's residual price, which is stored
and reused, so a later price change creates no drift.

Runs converge. A line subtracts what earlier runs corrected, so repeating a
window, overlapping it, or reading a more complete export posts only what
changed, and a model-hour that vanished from the export gets its correction
reversed.

One run at a time: a session advisory lock, taken before the export is fetched
on the connection that later writes, so an older export can't be applied over a
newer one. The fetch itself runs outside any transaction.

`--apply` refuses, writing nothing, whenever the books may be incomplete or the
export looks wrong; the same conditions are notes on a plain report.
"""

import math
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import httpx

from llmgw.config import Settings
from llmgw.ledger.corrections import post_correction
from llmgw.ledger.errors import InsufficientCredits
from llmgw.pricing import Price, cost

# pg_try_advisory_lock key ("llmgw" + "RC"); jobs.sched uses its own.
RUN_LOCK = 0x6C6D6777_5243

HOUR = timedelta(hours=1)
DEFAULT_WINDOW = timedelta(hours=72)
USAGE_PATH = "/v1/organization/usage/completions"
PAGE_HOURS = 168

Key = tuple[str, datetime]  # model, hour


class Refused(Exception):
    """The run can't be done, or not safely. Nothing was written."""


# --- the window ---


def _floor(t: datetime) -> datetime:
    return t.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def _parse(raw: str) -> datetime:
    t = datetime.fromisoformat(raw)
    return t.replace(tzinfo=UTC) if t.tzinfo is None else t.astimezone(UTC)


def window(start: str | None, end: str | None, *, lag_s: float, now: datetime | None = None) -> tuple[datetime, datetime]:
    latest = _floor((now or datetime.now(UTC)) - timedelta(seconds=lag_s))
    to = _parse(end) if end else latest
    since = _parse(start) if start else to - DEFAULT_WINDOW
    if since != _floor(since) or to != _floor(to) or since >= to:
        raise Refused("--from and --to must be whole hours, --from first")
    if to > latest:
        raise Refused(f"--to must be at most {latest.isoformat()}: later calls may still be reporting")
    return since, to


# --- the export ---


@dataclass(frozen=True)
class Usage:
    requests: int = 0
    input: int = 0
    output: int = 0
    cached: int = 0  # part of input; shown, not used

    def __add__(self, other: "Usage") -> "Usage":
        return Usage(self.requests + other.requests, self.input + other.input, self.output + other.output,
                     self.cached + other.cached)


async def fetch_usage(
    http: httpx.AsyncClient, settings: Settings, start: datetime, end: datetime
) -> dict[Key, Usage]:
    """Every page of the export for [start, end), by our model names."""
    url = (settings.usage_url or settings.upstream_url).rstrip("/") + USAGE_PATH
    headers = {"authorization": f"Bearer {settings.usage_api_key}"} if settings.usage_api_key else {}
    params: dict[str, Any] = {
        "start_time": int(start.timestamp()), "end_time": int(end.timestamp()),
        "bucket_width": "1h", "group_by": ["model"], "limit": PAGE_HOURS,
    }
    if settings.usage_project_ids:
        params["project_ids"] = list(settings.usage_project_ids)
    out: dict[Key, Usage] = defaultdict(Usage)
    pages: set[str] = set()
    while True:
        response = await http.get(url, params=params, headers=headers)
        if response.status_code != 200:
            raise Refused(f"the usage export answered {response.status_code}")
        try:
            page = response.json()
            for bucket in page["data"]:
                hour = datetime.fromtimestamp(bucket["start_time"], UTC)
                for r in bucket["results"]:
                    usage = Usage(r["num_model_requests"], r["input_tokens"], r["output_tokens"],
                                  r.get("input_cached_tokens") or 0)
                    if not r.get("model") or hour != _floor(hour) or not start <= hour < end:
                        raise ValueError(f"unexpected result {r} at {hour.isoformat()}")
                    out[settings.model_aliases.get(r["model"], r["model"]), hour] += usage
            more, token = page["has_more"], page.get("next_page")
        except (KeyError, TypeError, ValueError) as e:
            raise Refused(f"the usage export isn't in the expected shape: {e!r}") from e
        if not more:
            return dict(out)
        if not token or token in pages:
            raise Refused("the usage export's paging doesn't advance")
        pages.add(token)
        params["page"] = token


# --- the books ---


@dataclass(frozen=True)
class Books:
    """What we recorded for one model and hour of sent_at."""

    calls: int = 0
    estimated: int = 0
    unknown: int = 0
    booked: int = 0
    input: int = 0
    output: int = 0
    cost: int = 0  # recorded tokens, each call at its own price
    contained: int = 0  # reported calls that also finished within the hour


_BOOKS = """
SELECT model, date_trunc('hour', sent_at, 'UTC') AS hour,
       count(*) AS calls,
       count(*) FILTER (WHERE state = 'estimated') AS estimated,
       count(*) FILTER (WHERE state = 'unknown') AS unknown,
       sum(booked)::bigint AS booked,
       coalesce(sum(prompt_tokens), 0)::bigint AS input,
       coalesce(sum(completion_tokens), 0)::bigint AS output,
       coalesce(sum(prompt_tokens * price_input + completion_tokens * price_output), 0)::bigint AS cost,
       count(*) FILTER (WHERE state = 'reported' AND prompt_tokens + completion_tokens > 0
                          AND finished_at < date_trunc('hour', sent_at, 'UTC') + interval '1 hour') AS contained
  FROM provider_calls
 WHERE org_id = $1 AND sent_at >= $2 AND sent_at < $3
 GROUP BY 1, 2
"""

_PRIOR = """
SELECT l.model, l.hour, sum(l.correction)::bigint AS corrected,
       (array_agg(l.price_input ORDER BY l.run_id DESC))[1] AS price_input,
       (array_agg(l.price_output ORDER BY l.run_id DESC))[1] AS price_output
  FROM reconciliation_lines l JOIN reconciliations r ON r.id = l.run_id
 WHERE r.org_id = $1 AND r.applied AND l.hour >= $2 AND l.hour < $3
 GROUP BY 1, 2
"""

# The latest price a call for this model was made at, up to the end of the hour.
_SNAPSHOT = """
SELECT price_input, price_output FROM provider_calls
 WHERE model = $1 AND sent_at < $2 AND price_input IS NOT NULL
 ORDER BY sent_at DESC, id DESC LIMIT 1
"""


# --- lines ---


@dataclass(frozen=True)
class Line:
    model: str
    hour: datetime
    export: Usage
    books: Books
    prior: int
    price: Price  # residual: values the tokens no recorded call accounts for
    correction: int = 0
    posting_id: int | None = None

    @property
    def export_cost(self) -> int:
        if self.export.input == 0 and self.export.output == 0:
            return 0
        rest = cost(self.price, self.export.input - self.books.input, self.export.output - self.books.output)
        return self.books.cost + rest

    @property
    def drift(self) -> int:
        return self.export_cost - self.books.booked - self.prior


def diff(
    export: Mapping[Key, Usage], books: Mapping[Key, Books], prior: Mapping[Key, int], prices: Mapping[Key, Price]
) -> list[Line]:
    """One line per model-hour that any of the three knows about."""
    keys = sorted(export.keys() | books.keys() | prior.keys())
    return [
        Line(k[0], k[1], export.get(k, Usage()), books.get(k, Books()), prior.get(k, 0), prices[k]) for k in keys
    ]


def nets(lines: list[Line]) -> dict[str, int]:
    """Drift by model. Hour-boundary differences inside the window cancel out here."""
    out: dict[str, int] = defaultdict(int)
    for line in lines:
        out[line.model] += line.drift
    return dict(out)


@dataclass(frozen=True)
class Report:
    org_id: int
    start: datetime
    end: datetime
    applied: bool
    lines: list[Line]
    notes: list[str] = field(default_factory=list)  # why --apply would have refused

    @property
    def drift(self) -> int:
        return sum(abs(n) for n in nets(self.lines).values())

    @property
    def exit_code(self) -> int:
        return 0 if self.applied or (self.drift == 0 and not self.notes) else 1

    def render(self) -> str:
        rows = [("model", "export cost", "booked", "corrected", "drift", "calls", "estimated", "unknown",
                 "export reqs", "cached tokens")]
        for model, net in nets(self.lines).items():
            of = [line for line in self.lines if line.model == model]
            rows.append((model, *(str(n) for n in (
                sum(x.export_cost for x in of), sum(x.books.booked for x in of), sum(x.prior for x in of), net,
                sum(x.books.calls for x in of), sum(x.books.estimated for x in of), sum(x.books.unknown for x in of),
                sum(x.export.requests for x in of), sum(x.export.cached for x in of),
            ))))
        widths = [max(len(r[i]) for r in rows) for i in range(len(rows[0]))]
        table = ["  ".join(c.ljust(w) if i == 0 else c.rjust(w) for i, (c, w) in enumerate(zip(r, widths, strict=True)))
                 for r in rows]
        total = sum(line.export_cost for line in self.lines)
        share = f"{100 * self.drift / total:.3f}% of export cost" if total > 0 else "no export cost"
        verb = "corrected" if self.applied else "found, not applied" if self.drift else "found"
        return "\n".join([
            f"org {self.org_id}, {self.start.isoformat()} to {self.end.isoformat()} (micro-credits)", *table,
            f"drift {verb}: {self.drift / 1_000_000:.6f} credits ({share})",
            *(f"note: --apply would refuse: {n}" for n in self.notes),
        ])


# --- guards ---


def _next_hour(t: datetime) -> datetime:
    return _floor(t) + HOUR


async def _incomplete(conn: asyncpg.Connection, start: datetime, end: datetime, hold_ttl_s: float) -> list[str]:
    """Why the recorded calls may not cover the window, if anything says so."""
    problems = []
    held = await conn.fetchval(
        """
        SELECT count(*) FROM provider_calls c JOIN holds h ON h.id = c.hold_id
         WHERE c.state = 'open' AND h.state = 'held' AND c.sent_at >= $1 AND c.sent_at < $2
        """,
        start, end,
    )
    if held:
        problems.append(f"{held} synchronous call(s) in the window are still open; is the sweeper running?")
    # A process from before V6 records no calls, or leaves a stale one. An attempt has no
    # start time, so one finished up to a hold's lifetime after the window may belong to it.
    row = await conn.fetchrow(
        """
        SELECT count(*) AS n, max(at) AS latest FROM (
            SELECT h.created_at AS at FROM holds h
             WHERE h.created_at >= $1 AND h.created_at < $2
               AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.hold_id = h.id)
               AND NOT EXISTS (SELECT 1 FROM provider_calls c WHERE c.hold_id = h.id)
            UNION ALL
            SELECT a.finished_at FROM job_attempts a
             WHERE a.finished_at >= $1 AND a.finished_at <= $2::timestamptz + make_interval(secs => $3)
               AND (a.outcome = 'succeeded' OR a.cost > 0)
               AND NOT EXISTS (SELECT 1 FROM provider_calls c WHERE c.job_id = a.job_id AND c.attempt = a.attempt)
            UNION ALL
            SELECT c.sent_at FROM provider_calls c JOIN holds h ON h.id = c.hold_id
             WHERE c.sent_at >= $1 AND c.sent_at < $2 AND c.state = 'open' AND h.state <> 'held'
            UNION ALL
            SELECT c.sent_at FROM provider_calls c
              JOIN job_attempts a ON a.job_id = c.job_id AND a.attempt = c.attempt
             WHERE c.sent_at >= $1 AND c.sent_at < $2 AND c.state = 'unknown' AND a.cost > 0
        ) x
        """,
        start, end, hold_ttl_s,
    )
    if row["n"]:
        problems.append(
            f"{row['n']} call(s) were not recorded completely, by a version from before call records;"
            f" the earliest usable --from is {_next_hour(row['latest']).isoformat()}"
        )
    return problems


def _suspicious(
    lines: list[Line], unpriced: set[Key], *, max_drift_pct: float, allow_missing_hours: bool
) -> list[str]:
    """Why the export may be wrong or can't be valued."""
    problems = []
    if unpriced:
        problems.append(f"no price for {', '.join(sorted({m for m, _ in unpriced}))}: set LLMGW_PRICES or LLMGW_MODEL_ALIASES")
    missing = [x for x in lines if x.books.contained and x.export.input == 0 and x.export.output == 0]
    if missing and not allow_missing_hours:
        problems.append(
            f"the export has no usage for {len(missing)} model-hour(s) we have reported calls in, first"
            f" {missing[0].model} at {missing[0].hour.isoformat()} (--allow-missing-hours overrides)"
        )
    total = sum(abs(n) for n in nets(lines).values())
    base = sum(x.books.booked + x.prior for x in lines)
    if not math.isinf(max_drift_pct) and total * 100 > max_drift_pct * base:
        share = f"{100 * total / base:.1f}% of" if base > 0 else "against no"
        problems.append(
            f"drift of {total} is {share} booked cost, above --max-drift-pct {max_drift_pct:g} (inf removes the limit)"
        )
    return problems


# --- the run ---


async def _prices(
    conn: asyncpg.Connection, settings: Settings, keys: set[Key], stored: Mapping[Key, Price]
) -> tuple[dict[Key, Price], set[Key]]:
    """Each line's residual price: the last applied run's, else the latest snapshot
    up to the end of the hour, else today's table. Also the keys with none."""
    prices, unpriced = {}, set()
    for model, hour in keys:
        price = stored.get((model, hour))
        if price is None:
            row = await conn.fetchrow(_SNAPSHOT, model, hour + HOUR)
            price = Price(row["price_input"], row["price_output"]) if row else settings.prices.get(model)
        if price is None:
            unpriced.add((model, hour))
            price = Price(0, 0)
        prices[model, hour] = price
    return prices, unpriced


async def _apply(conn: asyncpg.Connection, org_id: int, run_id: int, lines: list[Line]) -> list[Line]:
    """Post each model's net drift; the lines with what they corrected."""
    posted: dict[str, int] = {}
    # Positive first: they can cover a negative one, since provider_spend can't go below zero.
    for model, net in sorted(nets(lines).items(), key=lambda kv: (-kv[1], kv[0])):
        if net:
            posted[model] = (await post_correction(conn, org_id=org_id, run_id=run_id, model=model, amount=net)).id
    return [
        replace(x, correction=x.drift, posting_id=posted.get(x.model) if x.drift else None) for x in lines
    ]


async def _reconcile(
    conn: asyncpg.Connection, settings: Settings, export: dict[Key, Usage], *, org_id: int, start: datetime,
    end: datetime, apply: bool, max_drift_pct: float, allow_missing_hours: bool,
) -> Report:
    others = await conn.fetchval(
        "SELECT count(DISTINCT org_id) FROM provider_calls WHERE org_id <> $1 AND sent_at >= $2 AND sent_at < $3",
        org_id, start, end,
    )
    if others:
        raise Refused(f"{others} other org(s) made calls in the window: the export can't tell their usage apart")

    books = {}
    for r in await conn.fetch(_BOOKS, org_id, start, end):
        fields = dict(r)
        key = (fields.pop("model"), fields.pop("hour"))
        books[key] = Books(**fields)
    prior, stored = {}, {}
    for r in await conn.fetch(_PRIOR, org_id, start, end):
        key = (r["model"], r["hour"])
        prior[key], stored[key] = r["corrected"], Price(r["price_input"], r["price_output"])
    prices, unpriced = await _prices(conn, settings, export.keys() | books.keys() | prior.keys(), stored)
    lines = diff(export, books, prior, prices)

    problems = await _incomplete(conn, start, end, settings.hold_ttl_s) + _suspicious(
        lines, unpriced, max_drift_pct=max_drift_pct, allow_missing_hours=allow_missing_hours
    )
    if apply and problems:
        raise Refused("; ".join(problems))

    run_id = await conn.fetchval(
        "INSERT INTO reconciliations (org_id, window_from, window_to, applied) VALUES ($1, $2, $3, $4) RETURNING id",
        org_id, start, end, apply,
    )
    if apply:
        lines = await _apply(conn, org_id, run_id, lines)
    await conn.executemany(
        """
        INSERT INTO reconciliation_lines
            (run_id, model, hour, export_requests, export_input, export_output, export_cached, export_cost,
             calls, calls_estimated, calls_unknown, booked, prior_corrections, price_input, price_output,
             drift, correction, posting_id)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)
        """,
        [(run_id, x.model, x.hour, x.export.requests, x.export.input, x.export.output, x.export.cached,
          x.export_cost, x.books.calls, x.books.estimated, x.books.unknown, x.books.booked, x.prior,
          x.price.input, x.price.output, x.drift, x.correction, x.posting_id) for x in lines],
    )
    return Report(org_id, start, end, apply, lines, problems)


async def run(
    settings: Settings, *, org_id: int, start: datetime, end: datetime, apply: bool = False,
    max_drift_pct: float = 5.0, allow_missing_hours: bool = False, http: httpx.AsyncClient | None = None,
) -> Report:
    """One reconciliation of [start, end). Refused if it can't be done; nothing is written then."""
    conn = await asyncpg.connect(settings.database_url)
    try:
        if not await conn.fetchval("SELECT EXISTS (SELECT 1 FROM orgs WHERE id = $1)", org_id):
            raise Refused(f"no org {org_id}")
        if not await conn.fetchval("SELECT pg_try_advisory_lock($1)", RUN_LOCK):
            raise Refused("another reconciler is running")
        if http is None:
            async with httpx.AsyncClient(timeout=60) as client:
                export = await fetch_usage(client, settings, start, end)
        else:
            export = await fetch_usage(http, settings, start, end)
        try:
            async with conn.transaction():
                return await _reconcile(
                    conn, settings, export, org_id=org_id, start=start, end=end, apply=apply,
                    max_drift_pct=max_drift_pct, allow_missing_hours=allow_missing_hours,
                )
        except InsufficientCredits as e:
            raise Refused(
                "a correction would take provider_spend below zero: most of the booked cost is in retry_loss"
            ) from e
    finally:
        await conn.close()
