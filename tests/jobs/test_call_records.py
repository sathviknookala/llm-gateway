"""Every job attempt that reached the provider leaves one provider_calls row."""

import asyncio

from llmgw import sweeper
from llmgw.calls import CallReport, CallState
from llmgw.jobs import queue
from llmgw.jobs.queue import Outcome
from llmgw.ledger import holds
from llmgw.ledger.checks import check_ledger
from llmgw.mock_provider import count_prompt_tokens
from llmgw.pricing import cost

from .conftest import NO_BACKOFF, enqueue, expire_lease, in_tx
from .test_worker import MESSAGES, PRICE, PROMPT_EST, _at_least, counted_cost, poll, submit, usage_cost


async def recorded(conn):
    return await conn.fetch("SELECT * FROM provider_calls ORDER BY job_id, attempt")


async def test_each_attempt_is_recorded_with_its_cost(conn, team, worker):
    script = [{"status": 503}, {"cut_after": 3}, {}]
    j = await submit(conn, team, tokens=6, key="k", script=script)
    leased_at = []
    for _ in script:
        await worker.run_one()
        leased_at.append(await conn.fetchval("SELECT leased_at FROM jobs WHERE id = $1", j.id))

    refused, cut, done = await recorded(conn)
    assert [r["attempt"] for r in (refused, cut, done)] == [1, 2, 3]
    assert [r["sent_at"] for r in (refused, cut, done)] == leased_at
    assert refused["state"] == "unbilled" and refused["booked"] == 0
    assert cut["state"] == "estimated" and cut["prompt_tokens"] == PROMPT_EST and cut["booked"] == counted_cost(3)
    assert done["state"] == "reported" and done["booked"] == usage_cost(6)
    assert (done["prompt_tokens"], done["completion_tokens"]) == (count_prompt_tokens(MESSAGES), 6)
    assert {(r["price_input"], r["price_output"]) for r in (refused, cut, done)} == {(PRICE.input, PRICE.output)}
    assert await check_ledger(conn) == []


async def test_attempt_refused_before_sending_records_nothing(conn, team, worker, mock):
    await submit(conn, team)
    worker.settings.prices.pop("mock-small")
    assert await worker.run_one() == Outcome.PERMANENT
    assert await recorded(conn) == [] and mock.state.requests == []


async def test_hold_closed_elsewhere_is_reported_with_nothing_booked(conn, team, worker):
    j = await submit(conn, team, tokens=3)

    async def close_hold(a):
        worker.before_finish = None
        await in_tx(conn, holds.release, hold_id=j.hold_id)

    worker.before_finish = close_hold
    assert await worker.run_one() == Outcome.PERMANENT
    [row] = await recorded(conn)
    assert row["state"] == "reported" and row["completion_tokens"] == 3 and row["booked"] == 0
    assert await check_ledger(conn) == []


async def lost_job(conn, pool, team):
    await enqueue(conn, team)
    j = await queue.lease(conn, worker="w", lease_s=30.0)
    await expire_lease(conn, j.id)
    assert await sweeper.reclaim_once(pool, **NO_BACKOFF) == 1
    return j


async def test_reclaimed_attempt_is_unknown_since_its_lease(conn, pool, team):
    j = await lost_job(conn, pool, team)
    [row] = await recorded(conn)
    assert row["state"] == "unknown" and row["booked"] == 0 and row["price_input"] is None
    assert row["sent_at"] == j.leased_at
    assert await check_ledger(conn) == []


async def test_late_report_replaces_unknown_and_keeps_its_time(conn, pool, team):
    for report, cost_ in (
        (CallReport(CallState.REPORTED, PRICE, 7, 2), cost(PRICE, 7, 2)),
        (CallReport(CallState.UNBILLED, PRICE), 0),
    ):
        j = await lost_job(conn, pool, team)
        # A newer lease moves the row's leased_at on; the late report is about the old one.
        await conn.execute("UPDATE jobs SET leased_at = now() + interval '1 hour' WHERE id = $1", j.id)
        finish = dict(
            job_id=j.id, token=j.lease_token, attempt=j.attempts, permanent=False, cost=cost_, flagged=False,
            error="late", retry_after_s=None, **NO_BACKOFF, call=report, sent_at=j.leased_at,
        )
        assert await in_tx(conn, queue.fail_attempt, **finish) == Outcome.FENCED
        row = (await recorded(conn))[-1]
        assert row["state"] == report.state and row["booked"] == cost_ and row["sent_at"] == j.leased_at
        assert await in_tx(conn, queue.fail_attempt, **finish) == Outcome.FENCED  # a replay
        assert (await recorded(conn))[-1] == row
        await conn.execute("UPDATE jobs SET run_after = now() + interval '1 day' WHERE id = $1", j.id)
    assert await check_ledger(conn) == []


async def test_lost_lease_without_a_reclaim_keeps_its_own_lease_time(conn, team, worker, mock):
    j = await submit(conn, team, tokens=200, delay_ms=20)
    run = asyncio.create_task(worker.run_one())
    await poll(lambda: _at_least(mock, 2))
    leased_at = await conn.fetchval(
        """
        UPDATE jobs j SET lease_token = j.lease_token + 100, leased_at = now() + interval '1 hour'
          FROM jobs old WHERE j.id = $1 AND old.id = j.id RETURNING old.leased_at
        """, j.id,
    )
    assert await run == Outcome.FENCED
    [row] = await recorded(conn)
    assert row["state"] == "estimated" and row["booked"] > 0 and row["sent_at"] == leased_at


async def test_job_leased_by_an_older_worker_still_gets_a_time(conn, pool, team):
    await enqueue(conn, team)
    j = await queue.lease(conn, worker="w", lease_s=30.0)
    await conn.execute("UPDATE jobs SET leased_at = NULL WHERE id = $1", j.id)
    await expire_lease(conn, j.id)
    await sweeper.reclaim_once(pool, **NO_BACKOFF)
    [row] = await recorded(conn)
    assert row["sent_at"] is not None
