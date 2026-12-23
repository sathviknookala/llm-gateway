"""Every exit path of the synchronous route leaves the matching provider_calls row."""

import asyncio
import socket

import asyncpg
import pytest

from llmgw import calls, sweeper
from llmgw.calls import CallReport, CallState
from llmgw.db import transaction
from llmgw.ledger import holds as ledger_holds
from llmgw.ledger.checks import check_ledger
from llmgw.ledger.errors import InvalidHoldState

from .conftest import gateway_env
from .test_chat_completions import PRICE, PROMPT_EST, PROMPT_REAL, body, chat, tokens, wait_closed
from llmgw.pricing import cost, estimate_output_tokens


async def the_call(conn):
    [row] = await conn.fetch("SELECT * FROM provider_calls")
    assert (row["price_input"], row["price_output"]) == (PRICE.input, PRICE.output)
    assert row["model"] == "mock-small" and row["job_id"] is None
    return row


@pytest.mark.parametrize(
    ("mock_fields", "state", "used"),
    [
        ({}, "reported", (PROMPT_REAL, 16)),
        ({"no_usage": True}, "estimated", (PROMPT_EST, estimate_output_tokens(*tokens(16)))),
        ({"cut_after": 5}, "estimated", (PROMPT_EST, estimate_output_tokens(*tokens(5)))),
        ({"status": 429}, "unbilled", None),
        ({"status": 400}, "unbilled", None),
        ({"status": 500}, "unbilled", None),
    ],
)
async def test_each_ending_records_the_call(conn, env, mock, mock_fields, state, used):
    await chat(env.client, body(**mock_fields))
    [hold] = await wait_closed(conn)
    row = await the_call(conn)
    assert row["hold_id"] == hold["id"] and row["state"] == state and row["finished_at"] is not None
    if used is None:
        assert row["prompt_tokens"] is None and row["booked"] == 0
    else:
        assert (row["prompt_tokens"], row["completion_tokens"]) == used
        assert row["booked"] == cost(PRICE, *used) == hold["settled_amount"]
    assert await check_ledger(conn) == []


async def test_usage_above_the_hold_keeps_the_real_tokens(conn, env, mock):
    await chat(env.client, body(prompt_tokens=10_000))
    [hold] = await wait_closed(conn)
    row = await the_call(conn)
    assert row["prompt_tokens"] == 10_000 and row["state"] == "reported"
    assert row["booked"] == hold["amount"] < cost(PRICE, 10_000, 16)
    assert await check_ledger(conn) == []


async def test_unreachable_provider_is_unbilled(conn, database_url, pool, funded):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        dead = f"http://127.0.0.1:{s.getsockname()[1]}"
    async with gateway_env(database_url, pool, dead, funded) as env:
        await chat(env.client, body())
        await wait_closed(conn)
    assert (await the_call(conn))["state"] == "unbilled"


async def test_disconnect_is_estimated(conn, env, mock):
    async with env.client.stream(
        "POST", "/v1/chat/completions", json=body(max_tokens=200, tokens=200, delay_ms=20)
    ) as r:
        async for piece in r.aiter_text():
            if "tok3 " in piece:
                break
            assert (await the_call(conn))["state"] == "open"
    [hold] = await wait_closed(conn)
    row = await the_call(conn)
    assert row["state"] == "estimated" and row["booked"] == hold["settled_amount"]
    assert await check_ledger(conn) == []


async def test_refusal_before_the_hold_records_nothing(conn, env, mock):
    await chat(env.client, {**body(), "model": "nope"})
    await chat(env.client, body(max_tokens=10_000_000))
    assert await conn.fetchval("SELECT count(*) FROM provider_calls") == 0


async def test_close_retried_after_a_lost_ack_keeps_the_first_record(conn, env, mock, monkeypatch):
    real, lost = transaction, []

    def flaky(pool):
        import contextlib

        @contextlib.asynccontextmanager
        async def tx():
            async with real(pool) as c:
                yield c
            if await conn.fetchval("SELECT count(*) FROM holds WHERE state = 'settled'") and not lost:
                lost.append(True)
                raise asyncpg.ConnectionDoesNotExistError("ack lost after commit")

        return tx()

    monkeypatch.setattr("llmgw.gateway.app.transaction", flaky)
    await chat(env.client, body())
    [hold] = await wait_closed(conn)
    async with asyncio.timeout(5):
        while env.gw.closing:
            await asyncio.sleep(0.01)
    assert lost
    row = await the_call(conn)
    assert row["state"] == "reported" and row["booked"] == hold["settled_amount"]
    assert await check_ledger(conn) == []


async def open_call(conn, team, request_id):
    async with conn.transaction():
        hold = await ledger_holds.place_hold(
            conn, team_id=team.team_id, amount=100, request_id=request_id,
            expires_at=await conn.fetchval("SELECT now() - interval '1 second'"),
        )
        await calls.open_sync(conn, hold_id=hold.id, team_id=team.team_id, model="mock-small", price=PRICE)
    return hold


async def test_expired_hold_leaves_an_unknown_call_with_its_price(conn, pool, funded):
    await open_call(conn, funded[1], "r")
    assert await sweeper.sweep_once(pool) == 1
    row = await the_call(conn)
    assert row["state"] == "unknown" and row["booked"] == 0 and row["finished_at"] is not None
    assert await check_ledger(conn) == []


async def test_close_racing_expiry_records_whichever_won(conn, pool, funded):
    held = [await open_call(conn, funded[1], f"r{i}") for i in range(20)]

    async def close(hold):
        try:
            async with transaction(pool) as c:
                settled = await ledger_holds.settle(c, hold_id=hold.id, actual=9)
                await calls.finish_sync(
                    c, hold_id=hold.id, report=CallReport(CallState.REPORTED, PRICE, 5, 1), booked=settled.charged
                )
        except InvalidHoldState:
            pass

    await asyncio.gather(*(close(h) for h in held), sweeper.sweep_once(pool), sweeper.sweep_once(pool))
    await sweeper.sweep_once(pool)
    pairs = {(r["hold"], r["call"]) for r in await conn.fetch(
        "SELECT h.state AS hold, c.state AS call FROM holds h JOIN provider_calls c ON c.hold_id = h.id"
    )}
    assert pairs <= {("settled", "reported"), ("expired", "unknown")}
    assert await check_ledger(conn) == []
