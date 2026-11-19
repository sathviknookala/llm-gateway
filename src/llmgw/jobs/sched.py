"""Fair scheduling across teams: which queued job a worker leases next.

Policies (`LLMGW_SCHED_POLICY`):
- `fifo`: `queue.lease`, by (run_after, id). No scheduling state.
- `rr`:   round robin over teams with a ready job; each lease costs 1.
- `wfq`:  weighted fair queuing in tokens. Each lease costs the job's
          estimate (prompt estimate + max_tokens) divided by the team's weight.

rr and wfq keep a virtual time per team (`team_sched.vtime`). The pick takes,
over every team with a ready head (first ready job by run_after, id), the one
with the smallest finish tag `vtime + cost(head)`, ties to the lower team id.
Ordering by the finish tag keeps one huge job from jumping ahead of a stream
of small ones. Backlogged teams are never clamped at the pick; a team that
was idle is raised to the system clock (`sched_clock.vclock`, the start tag
of the last lease) when it next enqueues (`queue._activate`).

Schedule on estimates, correct on actuals: the lease charges the estimate,
and once the attempt is over `correct` adds (used - estimate) / weight, so a
team is charged for the tokens the provider actually spent. An attempt that
never reached the provider gets its whole charge back.

Leases under rr / wfq take one transaction-scoped advisory lock, so each pick
sees the previous pick's charge: exact WFQ, at the cost of serializing leases
(a lease is a few statements, ~1-2 ms). Lock order inside: advisory lock ->
job row -> team_sched row -> sched_clock row. `correct` and `block_team` are
autocommit statements on team_sched alone, and enqueue locks team_sched only
after its hold and job, so there is no cycle.

None of this is money: losing a correction (a crash) only skews scheduling.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum

import asyncpg

from llmgw.db import transaction
from llmgw.jobs import queue
from llmgw.jobs.queue import Job

# pg_advisory_xact_lock key for rr / wfq leases ("llmgw.sched" in spirit).
LEASE_LOCK = 0x6C6D6777_5343


class Policy(StrEnum):
    FIFO = "fifo"
    RR = "rr"
    WFQ = "wfq"


@dataclass(frozen=True)
class Leased:
    job: Job
    policy: Policy
    weight: int
    charge: float  # added to the team's vtime at lease; 0 under fifo
    start: float = 0.0  # the team's vtime when it was picked (its start tag)

    @property
    def estimate(self) -> int:
        return self.job.prompt_estimate + self.job.max_tokens


def cost(policy: Policy, estimate: int, weight: int) -> float:
    if policy is Policy.WFQ:
        return estimate / weight
    if policy is Policy.RR:
        return 1.0
    return 0.0


# The pick: every team's head of line, its weight and its finish tag.
# $1 policy cost mode ('wfq' or 'rr'), $2 excluded models, $3 excluded job ids.
_PICK = """
SELECT h.id, t.id AS team_id, t.weight, coalesce(s.vtime, 0) AS vtime
  FROM teams t
  LEFT JOIN team_sched s ON s.team_id = t.id
 CROSS JOIN LATERAL (
        SELECT j.id, j.prompt_estimate + j.max_tokens AS estimate
          FROM jobs j
         WHERE j.team_id = t.id AND j.state = 'queued'
           AND j.run_after <= now() AND j.deadline > now()
           AND j.model <> ALL($2::text[]) AND j.id <> ALL($3::bigint[])
         ORDER BY j.run_after, j.id
         LIMIT 1
       ) h
 WHERE s.blocked_until IS NULL OR s.blocked_until <= now()
 ORDER BY coalesce(s.vtime, 0)
          + CASE WHEN $1 = 'wfq' THEN h.estimate::double precision / t.weight ELSE 1 END,
          t.id
 LIMIT 1
"""


async def lease(
    pool: asyncpg.Pool, *, policy: Policy, worker: str, lease_s: float,
    exclude_models: Sequence[str] = (),
) -> Leased | None:
    """Lease the next job under `policy`. None if nothing is ready."""
    policy = Policy(policy)
    if policy is Policy.FIFO:
        job = await queue.lease(pool, worker=worker, lease_s=lease_s, exclude_models=exclude_models)
        return None if job is None else Leased(job, policy, 1, 0.0)
    async with transaction(pool) as conn:
        await conn.execute("SELECT pg_advisory_xact_lock($1)", LEASE_LOCK)
        skipped: list[int] = []
        # Only the sweeper's expire_deadline can hold a queued job's row; retry once past it.
        for _ in range(2):
            pick = await conn.fetchrow(_PICK, str(policy), list(exclude_models), skipped)
            if pick is None:
                return None
            job = await queue.lease_id(conn, pick["id"], worker=worker, lease_s=lease_s)
            if job is not None:
                break
            skipped.append(pick["id"])
        else:
            return None
        start = pick["vtime"]
        charge = cost(policy, job.prompt_estimate + job.max_tokens, pick["weight"])
        await conn.execute(
            """
            INSERT INTO team_sched (team_id, vtime) VALUES ($1, $2)
            ON CONFLICT (team_id) DO UPDATE SET vtime = team_sched.vtime + $3
            """,
            job.team_id, start + charge, charge,
        )
        await conn.execute(
            """
            INSERT INTO sched_clock (id, vclock) VALUES (true, $1)
            ON CONFLICT (id) DO UPDATE SET vclock = greatest(sched_clock.vclock, EXCLUDED.vclock)
            """,
            start,
        )
        return Leased(job, policy, pick["weight"], charge, start)


def correction(leased: Leased, *, used_tokens: int, sent: bool) -> float:
    """What to add to the team's vtime once the attempt is over."""
    if leased.policy is Policy.WFQ:
        return ((used_tokens if sent else 0) - leased.estimate) / leased.weight
    if leased.policy is Policy.RR:
        return 0.0 if sent else -leased.charge
    return 0.0


async def correct(pool: asyncpg.Pool | asyncpg.Connection, leased: Leased, *, used_tokens: int, sent: bool) -> float:
    """Apply `correction` (autocommit, team_sched only). Returns the delta applied."""
    delta = correction(leased, used_tokens=used_tokens, sent=sent)
    if delta:
        await pool.execute(
            """
            INSERT INTO team_sched (team_id, vtime) VALUES ($1, $2)
            ON CONFLICT (team_id) DO UPDATE SET vtime = team_sched.vtime + EXCLUDED.vtime
            """,
            leased.job.team_id, delta,
        )
    return delta


async def block_team(pool: asyncpg.Pool | asyncpg.Connection, team_id: int, wait_s: float) -> None:
    """The team's own rate limit refused it: leave it out of rr / wfq picks for `wait_s`.

    Without this a team over its own limit keeps the lowest vtime (the refused
    attempt's charge comes back) and wins every pick, churning its backlog
    through lease -> refuse -> requeue while other teams wait.
    """
    await pool.execute(
        """
        INSERT INTO team_sched (team_id, blocked_until) VALUES ($1, now() + make_interval(secs => $2))
        ON CONFLICT (team_id) DO UPDATE
           SET blocked_until = greatest(coalesce(team_sched.blocked_until, now()), EXCLUDED.blocked_until)
        """,
        team_id, wait_s,
    )


async def vtime(conn: asyncpg.Connection | asyncpg.Pool, team_id: int) -> float:
    """A team's virtual time (0 if it has no row). For tests and the bench."""
    return float(await conn.fetchval("SELECT coalesce((SELECT vtime FROM team_sched WHERE team_id = $1), 0)", team_id))
