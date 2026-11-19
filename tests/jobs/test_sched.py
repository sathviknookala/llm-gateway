"""Fair scheduling (llmgw.jobs.sched) against real Postgres, leases stepped one by one.

Every test job from `put` has the same estimate E = prompt 10 + max_tokens 50
unless it says otherwise, so under wfq a lease charges E / weight.
"""

import asyncio
from collections import Counter

import pytest

from llmgw.jobs import queue, sched
from llmgw.jobs.queue import Outcome
from llmgw.jobs.sched import Policy
from llmgw.ledger import accounts, postings
from llmgw.ledger.checks import check_ledger
from llmgw.mock_provider import count_prompt_tokens
from llmgw.ratelimit import RateLimiter, RateLimits

from .conftest import body, worker_env

E = 60  # prompt_estimate 10 + max_tokens 50


async def make_teams(conn, *weights: int) -> list[int]:
    """An org and one funded team per weight, created in order (ids ascending)."""
    async with conn.transaction():
        org = await accounts.create_org(conn, "org")
        await postings.fund_org(conn, org_id=org.org_id, amount=10**9, idempotency_key="fund")
        ids = []
        for i, w in enumerate(weights):
            t = await accounts.create_team(conn, org.org_id, f"t{i}", weight=w)
            await postings.grant(conn, team_id=t.team_id, amount=10**8, idempotency_key=f"grant{i}")
            ids.append(t.team_id)
    return ids


async def put(conn, team_id: int, n: int = 1, *, max_tokens: int = 50, request: dict | None = None) -> list[int]:
    out = []
    for _ in range(n):
        async with conn.transaction():
            j, _ = await queue.enqueue(
                conn, team_id=team_id, model="mock-small", request=request or body(),
                prompt_estimate=10, max_tokens=max_tokens, amount=100, idempotency_key=None,
                max_attempts=3, ttl_s=3600.0, hold_grace_s=60.0,
            )
        out.append(j.id)
    return out


async def take(pool, n: int, policy: Policy = Policy.WFQ) -> list[sched.Leased]:
    out = []
    for _ in range(n):
        leased = await sched.lease(pool, policy=policy, worker="w", lease_s=30.0)
        assert leased is not None
        out.append(leased)
    return out


def teams_of(leases: list[sched.Leased]) -> list[int]:
    return [x.job.team_id for x in leases]


async def vclock(conn) -> float:
    return float(await conn.fetchval("SELECT coalesce((SELECT vclock FROM sched_clock), 0)"))


# --- wfq ordering ---

async def test_weights_share_tokens(conn, pool):
    a, b = await make_teams(conn, 1, 3)
    await put(conn, a, 40)
    await put(conn, b, 40)
    got = Counter(teams_of(await take(pool, 20)))
    assert got == {a: 5, b: 15}


@pytest.mark.parametrize("policy", [Policy.WFQ, Policy.FIFO])
async def test_a_burst_cannot_starve_a_small_team(conn, pool, policy):
    a, b = await make_teams(conn, 1, 1)
    await put(conn, a, 50)
    await put(conn, b, 5)
    got = Counter(teams_of(await take(pool, 10, policy)))
    # The comparison the experiment makes: fifo serves the burst first.
    assert got == ({a: 5, b: 5} if policy is Policy.WFQ else {a: 10})


async def test_a_huge_job_does_not_jump_ahead(conn, pool):
    a, b = await make_teams(conn, 1, 1)
    [huge] = await put(conn, a, max_tokens=9_990)  # 10,000 tokens
    await put(conn, b, 20, max_tokens=90)  # 100 each: finish tags up to 2,000
    leases = await take(pool, 21)
    assert teams_of(leases[:20]) == [b] * 20
    assert leases[20].job.id == huge


async def test_an_idle_team_cannot_bank_credit(conn, pool):
    a, b = await make_teams(conn, 1, 1)
    await put(conn, a, 60)
    await take(pool, 30)
    assert await sched.vtime(conn, a) == 30 * E and await vclock(conn) == 29 * E
    await put(conn, b, 30)
    assert await sched.vtime(conn, b) == 29 * E  # joined at the clock, not at 0
    # B's tags 30E, 31E, ...; A's 31E, 32E, ...; ties go to A.
    assert teams_of(await take(pool, 10)) == [b, a] * 5


async def test_a_straggler_in_backoff_does_not_drag_the_clock(conn, pool):
    a, b, z = await make_teams(conn, 1, 1, 1)
    [straggler] = await put(conn, z)
    await conn.execute("UPDATE jobs SET run_after = now() + interval '60 seconds' WHERE id = $1", straggler)
    await conn.execute("UPDATE team_sched SET vtime = 100 WHERE team_id = $1", z)
    await put(conn, a, 40)
    await take(pool, 20)
    assert await vclock(conn) == 19 * E
    await put(conn, b, 20)
    assert await sched.vtime(conn, b) == 19 * E  # not Z's stale 100
    assert Counter(teams_of(await take(pool, 10))) == {a: 5, b: 5}
    # Z's only job is waiting out a backoff, so Z wasn't backlogged: a burst rejoins at the clock.
    await put(conn, z, 5)
    assert await sched.vtime(conn, z) == await vclock(conn)


async def test_a_team_whose_only_job_is_running_rejoins_at_the_clock(conn, pool):
    a, b = await make_teams(conn, 1, 1)
    await put(conn, a, 1)
    await put(conn, b, 10)
    leases = await take(pool, 5)
    assert teams_of(leases) == [a, b, b, b, b]  # A's tag ties B's first, then A has nothing ready
    assert await sched.vtime(conn, a) == E and await vclock(conn) == 3 * E
    await put(conn, a, 1)  # A's first job is still running
    assert await sched.vtime(conn, a) == 3 * E


async def test_a_backlogged_team_is_never_clamped(conn, pool):
    a, b = await make_teams(conn, 1, 3)
    await put(conn, a, 10)
    await put(conn, b, 10)
    assert teams_of(await take(pool, 2)) == [b, b]  # B's tags E/3, 2E/3 beat A's E; clock E/3 > A's 0
    before = await sched.vtime(conn, a)
    assert before < await vclock(conn)
    await put(conn, a, 1)  # A still has ready jobs
    assert await sched.vtime(conn, a) == before


# --- corrections ---

async def test_correction_charges_actual_tokens(conn, pool):
    [a] = await make_teams(conn, 2)
    await put(conn, a, 2)
    [first] = await take(pool, 1)
    assert first.charge == E / 2 and await sched.vtime(conn, a) == E / 2
    await sched.correct(pool, first, used_tokens=20, sent=True)
    assert await sched.vtime(conn, a) == 20 / 2
    [second] = await take(pool, 1)
    await sched.correct(pool, second, used_tokens=0, sent=False)  # never reached the provider
    assert await sched.vtime(conn, a) == 20 / 2


async def test_rr_correction_only_gives_back_unsent(conn, pool):
    [a] = await make_teams(conn, 1)
    await put(conn, a, 2)
    [first] = await take(pool, 1, Policy.RR)
    await sched.correct(pool, first, used_tokens=999, sent=True)
    assert await sched.vtime(conn, a) == 1
    [second] = await take(pool, 1, Policy.RR)
    await sched.correct(pool, second, used_tokens=0, sent=False)
    assert await sched.vtime(conn, a) == 1


async def test_corrections_made_while_leases_are_in_flight_are_kept(conn, pool):
    a, b, c = await make_teams(conn, 1, 1, 1)
    await put(conn, a, 4)
    await put(conn, b, 4)
    leases = await take(pool, 4)
    assert teams_of(leases) == [a, b, a, b]
    for x in leases[1::2]:
        await sched.correct(pool, x, used_tokens=E // 10, sent=True)
    assert await sched.vtime(conn, b) == pytest.approx(2 * E / 10)
    assert teams_of(await take(pool, 2)) == [b, b]  # B's tags 1.2E, 2.2E beat A's 3E
    clock = await vclock(conn)
    assert clock == pytest.approx(1.2 * E)  # B's second start tag
    await put(conn, c, 1)
    assert await sched.vtime(conn, c) == clock
    assert await sched.vtime(conn, a) == 2 * E


# --- rr and fifo ---

async def test_rr_alternates_whatever_the_size_and_weight(conn, pool):
    a, b = await make_teams(conn, 1, 3)
    await put(conn, a, 10)
    await put(conn, b, 10, max_tokens=990)
    assert teams_of(await take(pool, 10, Policy.RR)) == [a, b] * 5


async def test_fifo_keeps_no_scheduling_state(conn, pool):
    [a] = await make_teams(conn, 1)
    ids = await put(conn, a, 3)
    leases = await take(pool, 3, Policy.FIFO)
    assert [x.job.id for x in leases] == ids and all(x.charge == 0 for x in leases)
    assert await conn.fetchval("SELECT count(*) FROM team_sched WHERE vtime <> 0") == 0


# --- eligibility ---

async def test_only_ready_jobs_are_picked(conn, pool):
    a, b = await make_teams(conn, 1, 1)
    [later] = await put(conn, a)
    [expired] = await put(conn, b)
    await conn.execute("UPDATE jobs SET run_after = now() + interval '1 hour' WHERE id = $1", later)
    await conn.execute("UPDATE jobs SET deadline = now() - interval '1 second' WHERE id = $1", expired)
    assert await sched.lease(pool, policy=Policy.WFQ, worker="w", lease_s=30.0) is None


async def test_a_locked_head_is_skipped(conn, pool):
    a, b = await make_teams(conn, 1, 1)
    [held] = await put(conn, a)
    [other] = await put(conn, b)
    async with pool.acquire() as locker, locker.transaction():
        await locker.execute("SELECT 1 FROM jobs WHERE id = $1 FOR UPDATE", held)
        [leased] = await take(pool, 1)
    assert leased.job.id == other


async def test_a_blocked_team_is_skipped_until_its_block_passes(conn, pool):
    a, b = await make_teams(conn, 1, 1)
    await put(conn, a, 3)
    await put(conn, b, 3)
    await sched.block_team(pool, a, 60.0)
    assert teams_of(await take(pool, 3)) == [b, b, b]
    assert await sched.lease(pool, policy=Policy.WFQ, worker="w", lease_s=30.0) is None
    await conn.execute("UPDATE team_sched SET blocked_until = now() - interval '1 second' WHERE team_id = $1", a)
    assert teams_of(await take(pool, 1)) == [a]


async def test_models_can_be_excluded(conn, pool):
    [a] = await make_teams(conn, 1)
    await put(conn, a, 1)
    for policy in Policy:
        got = await sched.lease(pool, policy=policy, worker="w", lease_s=30.0, exclude_models=["mock-small"])
        assert got is None


async def test_started_at_is_the_first_lease(conn, pool):
    [a] = await make_teams(conn, 1)
    [jid] = await put(conn, a)
    [first] = await take(pool, 1)
    assert first.job.started_at is not None
    await conn.execute(
        "UPDATE jobs SET state = 'queued', locked_until = NULL, started_at = started_at - interval '1 hour'"
        " WHERE id = $1", jid,
    )
    [second] = await take(pool, 1)
    assert second.job.id == jid and second.job.started_at is not None
    assert first.job.started_at is not None and second.job.started_at < first.job.started_at


# --- concurrency ---

async def test_concurrent_leases_take_each_job_once_and_lose_no_charge(conn, pool):
    a, b = await make_teams(conn, 1, 1)
    ids = await put(conn, a, 20) + await put(conn, b, 20)

    async def drain():
        out = []
        while (x := await sched.lease(pool, policy=Policy.WFQ, worker="w", lease_s=30.0)) is not None:
            out.append(x)
        return out

    leases = [x for batch in await asyncio.gather(*(drain() for _ in range(8))) for x in batch]
    assert sorted(x.job.id for x in leases) == sorted(ids)
    # Leases are serialized, so every pick saw the previous charge: each team's
    # start tags are exactly 0, E, 2E, ... (concurrent picks would repeat one).
    for team in (a, b):
        assert sorted(x.start for x in leases if x.job.team_id == team) == [i * E for i in range(20)]
    assert await sched.vtime(conn, a) == 20 * E and await sched.vtime(conn, b) == 20 * E


# --- the worker ---

async def test_worker_charges_the_tokens_used(conn, database_url, pool, mock):
    [a] = await make_teams(conn, 1)
    await put(conn, a, request=body(mock={"tokens": 3}))
    async with worker_env(database_url, pool, mock.url, sched_policy="wfq") as w:
        assert await w.run_one() == Outcome.SUCCEEDED
    assert await sched.vtime(conn, a) == count_prompt_tokens(body()["messages"]) + 3
    assert await check_ledger(conn) == []


async def test_a_team_over_its_own_limit_does_not_hog_the_queue(conn, database_url, pool, mock, redis_client):
    z, a = await make_teams(conn, 1, 1)
    limiter = RateLimiter(redis_client, RateLimits(team_tpm=1000), timeout_s=1)
    assert (await limiter.acquire(z, "mock-small", 1000)).allowed  # Z's bucket is empty: ~3.6 s for one job
    await put(conn, z, 50)
    await put(conn, a, 5, request=body(mock={"tokens": 2}))
    async with worker_env(database_url, pool, mock.url, limiter=limiter, sched_policy="wfq") as w:
        outcomes = [await w.run_one() for _ in range(6)]
    assert outcomes == [Outcome.RATE_LIMITED] + [Outcome.SUCCEEDED] * 5
    assert await sched.vtime(conn, z) == 0  # the refused attempt's charge came back
    assert await conn.fetchval("SELECT blocked_until > now() FROM team_sched WHERE team_id = $1", z)
    assert await check_ledger(conn) == []
