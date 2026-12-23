"""llmgw.ledger.checks.check_ledger."""

from llmgw.ledger import holds
from llmgw.ledger.checks import check_ledger

from .conftest import future


async def test_clean_ledger_has_no_problems(conn, tx, team):
    hold = await tx(holds.place_hold, team_id=team.team_id, amount=100, expires_at=future(), request_id="r1")
    await tx(holds.place_hold, team_id=team.team_id, amount=50, expires_at=future(), request_id="r2")
    await tx(holds.settle, hold_id=hold.id, actual=30)
    assert await check_ledger(conn) == []


async def test_detects_corrupted_balance(conn, team):
    # balances is the one ledger table that isn't append-only; corrupt it directly.
    await conn.execute("UPDATE balances SET amount = amount + 7 WHERE account_id = $1", team.available)
    problems = await check_ledger(conn)
    assert any(f"account {team.available}" in p for p in problems)
    assert any("balances sum to 7" in p for p in problems)


async def test_detects_held_balance_without_open_hold(conn, tx, team):
    hold = await tx(holds.place_hold, team_id=team.team_id, amount=100, expires_at=future(), request_id="r1")
    # A hold marked closed without a refund posting (bypassing the API).
    await conn.execute(
        "UPDATE holds SET state = 'released', close_posting_id = hold_posting_id, closed_at = now()"
        " WHERE id = $1",
        hold.id,
    )
    problems = await check_ledger(conn)
    assert any(f"team {team.team_id}: held balance 100 != open holds 0" in p for p in problems)


async def test_detects_retry_loss_without_job_attempt(conn, tx, team):
    from llmgw.ledger import losses

    p = await tx(losses.post_retry_loss, team_id=team.team_id, job_id=9, attempt=1, amount=5, flagged=False)
    problems = await check_ledger(conn)
    assert any(f"retry_loss posting {p.id} has no matching job attempt" in p_ for p_ in problems)


async def test_detects_job_whose_hold_state_does_not_match(conn, tx, team):
    hold = await tx(holds.place_hold, team_id=team.team_id, amount=100, expires_at=future(), request_id="j")
    job_id = await conn.fetchval(
        "INSERT INTO jobs (team_id, hold_id, request_hash, model, request, prompt_estimate,"
        " max_tokens, max_attempts, deadline, state, result, finished_at)"
        " VALUES ($1, $2, '\\x00', 'm', '{}', 1, 1, 1, now(), 'succeeded', '{}', now()) RETURNING id",
        team.team_id, hold.id,
    )
    problems = await check_ledger(conn)
    assert f"job {job_id} is succeeded but its hold is held" in problems


async def _open_call(tx, team, request_id):
    from llmgw import calls
    from llmgw.pricing import Price

    hold = await tx(holds.place_hold, team_id=team.team_id, amount=100, expires_at=future(), request_id=request_id)
    await tx(calls.open_sync, hold_id=hold.id, team_id=team.team_id, model="m", price=Price(1, 4))
    return hold


async def test_detects_a_call_that_disagrees_with_its_hold(conn, tx, team):
    hold = await _open_call(tx, team, "r1")
    assert await check_ledger(conn) == []
    await tx(holds.settle, hold_id=hold.id, actual=30)
    assert any("is open with 0 booked, but its hold is settled at 30" in p for p in await check_ledger(conn))
    await conn.execute(
        "UPDATE provider_calls SET state = 'reported', prompt_tokens = 1, completion_tokens = 1, booked = 29,"
        " finished_at = now()"
    )
    assert any("with 29 booked" in p for p in await check_ledger(conn))
    await conn.execute("UPDATE provider_calls SET booked = 30")
    assert await check_ledger(conn) == []


async def _job_call(conn, tx, team, *, outcome, cost, state):
    hold = await tx(holds.place_hold, team_id=team.team_id, amount=100, expires_at=future(), request_id="j")
    job_id = await conn.fetchval(
        "INSERT INTO jobs (team_id, hold_id, request_hash, model, request, prompt_estimate,"
        " max_tokens, max_attempts, deadline)"
        " VALUES ($1, $2, '\\x00', 'm', '{}', 1, 1, 1, now()) RETURNING id",
        team.team_id, hold.id,
    )
    await conn.execute(
        "INSERT INTO job_attempts (job_id, attempt, outcome, cost) VALUES ($1, 1, $2, $3)", job_id, outcome, cost
    )
    await conn.execute(
        "INSERT INTO provider_calls (org_id, team_id, hold_id, job_id, attempt, model, price_input, price_output,"
        " state, sent_at, finished_at) VALUES ($1, $2, $3, $4, 1, 'm', 1, 4, $5, now(), now())",
        team.org_id, team.team_id, hold.id, job_id, state,
    )


async def test_detects_a_call_that_disagrees_with_its_attempt(conn, tx, team):
    await _job_call(conn, tx, team, outcome="retryable", cost=9, state="unbilled")
    assert any("booked 0, but job" in p for p in await check_ledger(conn))


async def test_tolerates_what_an_older_process_leaves_during_a_deploy(conn, tx, team):
    # An older worker fenced a lost attempt without updating its call; an older
    # sweeper expired a hold without closing its call.
    await _job_call(conn, tx, team, outcome="fenced", cost=9, state="unknown")
    hold = await _open_call(tx, team, "r1")
    await conn.execute("UPDATE holds SET expires_at = now() - interval '1 second' WHERE id = $1", hold.id)
    await tx(holds.expire, hold_id=hold.id)
    assert await check_ledger(conn) == []
