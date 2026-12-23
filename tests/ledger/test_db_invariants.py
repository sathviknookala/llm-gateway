"""The database enforces the ledger invariants on its own, even against raw SQL.

These tests bypass llmgw.ledger on purpose: if application code has a bug,
the schema must still refuse to lose or invent credits.
"""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest

HASH = b"\x00"


@dataclass
class Accounts:
    org_id: int
    team_id: int
    external: int
    org_pool: int
    provider_spend: int
    team_available: int
    team_held: int


@pytest.fixture
async def accts(conn) -> Accounts:
    org_id = await conn.fetchval("INSERT INTO orgs (name) VALUES ('org') RETURNING id")
    team_id = await conn.fetchval(
        "INSERT INTO teams (org_id, name) VALUES ($1, 'A') RETURNING id", org_id
    )
    ids = {}
    for kind in ("external", "org_pool", "provider_spend", "retry_loss"):
        ids[kind] = await conn.fetchval(
            "INSERT INTO accounts (org_id, kind) VALUES ($1, $2) RETURNING id", org_id, kind
        )
    for kind in ("team_available", "team_held"):
        ids[kind] = await conn.fetchval(
            "INSERT INTO accounts (org_id, team_id, kind) VALUES ($1, $2, $3) RETURNING id",
            org_id, team_id, kind,
        )
    return Accounts(
        org_id=org_id,
        team_id=team_id,
        external=ids["external"],
        org_pool=ids["org_pool"],
        provider_spend=ids["provider_spend"],
        team_available=ids["team_available"],
        team_held=ids["team_held"],
    )


async def insert_posting(conn, org_id: int, kind: str, key: str, legs: list[tuple[int, int]]) -> int:
    pid = await conn.fetchval(
        "INSERT INTO postings (org_id, kind, idempotency_key, request_hash)"
        " VALUES ($1, $2, $3, $4) RETURNING id",
        org_id, kind, key, HASH,
    )
    for account_id, amount in sorted(legs):
        await conn.execute(
            "INSERT INTO entries (posting_id, account_id, amount) VALUES ($1, $2, $3)",
            pid, account_id, amount,
        )
    return pid


async def post(conn, *args) -> int:
    async with conn.transaction():
        return await insert_posting(conn, *args)


async def balance(conn, account_id: int) -> int:
    return await conn.fetchval("SELECT amount FROM balances WHERE account_id = $1", account_id)


async def test_every_account_gets_a_zero_balance_row(conn, accts):
    rows = await conn.fetch("SELECT amount, non_negative FROM balances ORDER BY account_id")
    assert len(rows) == 6
    assert all(r["amount"] == 0 for r in rows)
    external = await conn.fetchval(
        "SELECT non_negative FROM balances WHERE account_id = $1", accts.external
    )
    assert external is False


async def test_balanced_posting_commits_and_moves_balances(conn, accts):
    await post(conn, accts.org_id, "fund", "fund-1", [(accts.external, -10_000), (accts.org_pool, 10_000)])
    await post(conn, accts.org_id, "grant", "grant-1", [(accts.org_pool, -1_000), (accts.team_available, 1_000)])

    assert await balance(conn, accts.external) == -10_000
    assert await balance(conn, accts.org_pool) == 9_000
    assert await balance(conn, accts.team_available) == 1_000


async def test_unbalanced_posting_fails_at_commit_not_before(conn, accts):
    tx = conn.transaction()
    await tx.start()
    # The inserts succeed: the sum-zero check is deferred.
    await insert_posting(conn, accts.org_id, "fund", "bad", [(accts.external, -100), (accts.org_pool, 90)])
    with pytest.raises(asyncpg.CheckViolationError, match="unbalanced"):
        await tx.commit()

    assert await conn.fetchval("SELECT count(*) FROM postings") == 0
    assert await balance(conn, accts.org_pool) == 0


async def test_posting_with_no_entries_fails_at_commit(conn, accts):
    with pytest.raises(asyncpg.CheckViolationError, match="0 entries"):
        async with conn.transaction():
            await insert_posting(conn, accts.org_id, "fund", "empty", [])


async def test_zero_amount_entry_rejected(conn, accts):
    with pytest.raises(asyncpg.CheckViolationError):
        await post(conn, accts.org_id, "fund", "zero", [(accts.external, 0), (accts.org_pool, 0)])


async def test_overdraft_rejected_immediately(conn, accts):
    await post(conn, accts.org_id, "fund", "fund-1", [(accts.external, -100), (accts.org_pool, 100)])

    with pytest.raises(asyncpg.CheckViolationError) as exc:
        await post(conn, accts.org_id, "grant", "grant-big", [(accts.org_pool, -101), (accts.team_available, 101)])
    assert exc.value.constraint_name == "balance_non_negative"
    assert await balance(conn, accts.org_pool) == 100
    assert await balance(conn, accts.team_available) == 0


async def test_duplicate_idempotency_key_rejected(conn, accts):
    legs = [(accts.external, -100), (accts.org_pool, 100)]
    await post(conn, accts.org_id, "fund", "same-key", legs)
    with pytest.raises(asyncpg.UniqueViolationError):
        await post(conn, accts.org_id, "fund", "same-key", legs)
    assert await balance(conn, accts.org_pool) == 100


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE entries SET amount = amount * 2",
        "DELETE FROM entries",
        "UPDATE postings SET flagged = true",
        "DELETE FROM postings",
    ],
)
async def test_ledger_is_append_only(conn, accts, sql):
    await post(conn, accts.org_id, "fund", "fund-1", [(accts.external, -100), (accts.org_pool, 100)])
    with pytest.raises(asyncpg.RestrictViolationError, match="append-only"):
        await conn.execute(sql)


async def test_team_account_requires_team(conn, accts):
    with pytest.raises(asyncpg.CheckViolationError):
        await conn.execute(
            "INSERT INTO accounts (org_id, kind) VALUES ($1, 'team_available')", accts.org_id
        )


async def test_one_account_per_kind(conn, accts):
    with pytest.raises(asyncpg.UniqueViolationError):
        await conn.execute("INSERT INTO accounts (org_id, kind) VALUES ($1, 'org_pool')", accts.org_id)


async def _open_hold(conn, accts, amount: int = 120) -> tuple[int, int]:
    await post(conn, accts.org_id, "fund", "fund-1", [(accts.external, -1_000), (accts.org_pool, 1_000)])
    await post(conn, accts.org_id, "grant", "grant-1", [(accts.org_pool, -1_000), (accts.team_available, 1_000)])
    hold_pid = await post(
        conn, accts.org_id, "hold", "hold-1", [(accts.team_available, -amount), (accts.team_held, amount)]
    )
    hold_id = await conn.fetchval(
        "INSERT INTO holds (team_id, amount, hold_posting_id, expires_at)"
        " VALUES ($1, $2, $3, $4) RETURNING id",
        accts.team_id, amount, hold_pid, datetime.now(UTC) + timedelta(minutes=5),
    )
    return hold_id, hold_pid


async def test_hold_cannot_close_without_posting(conn, accts):
    hold_id, _ = await _open_hold(conn, accts)
    with pytest.raises(asyncpg.CheckViolationError):
        await conn.execute(
            "UPDATE holds SET state = 'released', closed_at = now() WHERE id = $1", hold_id
        )


async def test_settled_amount_cannot_exceed_hold(conn, accts):
    hold_id, _ = await _open_hold(conn, accts, amount=120)
    settle_pid = await post(
        conn, accts.org_id, "settle", "settle-1",
        [(accts.team_held, -120), (accts.provider_spend, 120)],
    )
    with pytest.raises(asyncpg.CheckViolationError):
        await conn.execute(
            "UPDATE holds SET state = 'settled', settled_amount = 121, close_posting_id = $2,"
            " closed_at = now() WHERE id = $1",
            hold_id, settle_pid,
        )


async def test_worked_example(conn, accts):
    """Worked example: fund 10,000, grant 1,000, hold 120, settle at 45."""
    await post(conn, accts.org_id, "fund", "fund-1", [(accts.external, -10_000), (accts.org_pool, 10_000)])
    await post(conn, accts.org_id, "grant", "grant-1", [(accts.org_pool, -1_000), (accts.team_available, 1_000)])
    await post(conn, accts.org_id, "hold", "hold-1", [(accts.team_available, -120), (accts.team_held, 120)])
    await post(
        conn, accts.org_id, "settle", "settle-1",
        [(accts.team_available, 75), (accts.team_held, -120), (accts.provider_spend, 45)],
    )

    assert await balance(conn, accts.org_pool) == 9_000
    assert await balance(conn, accts.team_available) == 955
    assert await balance(conn, accts.team_held) == 0
    assert await balance(conn, accts.provider_spend) == 45
    total = await conn.fetchval("SELECT sum(amount) FROM balances")
    assert total == 0


async def test_api_key_hash_is_32_bytes_and_unique(conn, accts):
    insert = "INSERT INTO api_keys (team_id, key_hash, prefix) VALUES ($1, $2, 'llmgw_x')"
    with pytest.raises(asyncpg.CheckViolationError):
        await conn.execute(insert, accts.team_id, b"\x01" * 31)
    await conn.execute(insert, accts.team_id, b"\x01" * 32)
    with pytest.raises(asyncpg.UniqueViolationError):
        await conn.execute(insert, accts.team_id, b"\x01" * 32)


async def test_retry_loss_posting_from_external(conn, accts):
    retry_loss = await conn.fetchval(
        "SELECT id FROM accounts WHERE org_id = $1 AND kind = 'retry_loss'", accts.org_id
    )
    await post(conn, accts.org_id, "retry_loss", "retry_loss:1:1", [(accts.external, -30), (retry_loss, 30)])
    assert await balance(conn, retry_loss) == 30
    assert await balance(conn, accts.external) == -30


async def _job(conn, accts, **cols) -> int:
    hold_id, _ = await _open_hold(conn, accts)
    fields = {
        "team_id": accts.team_id, "hold_id": hold_id, "request_hash": HASH, "model": "m",
        "request": "{}", "prompt_estimate": 10, "max_tokens": 10, "max_attempts": 3,
        "deadline": datetime.now(UTC) + timedelta(hours=1), **cols,
    }
    names = ", ".join(fields)
    params = ", ".join(f"${i}" for i in range(1, len(fields) + 1))
    return await conn.fetchval(
        f"INSERT INTO jobs ({names}) VALUES ({params}) RETURNING id", *fields.values()
    )


@pytest.mark.parametrize(
    "cols",
    [
        {"state": "running"},  # running needs locked_until
        {"locked_until": datetime.now(UTC)},  # only running has a lease
        {"state": "succeeded", "finished_at": datetime.now(UTC)},  # succeeded needs a result
        {"state": "failed"},  # finished states need finished_at
        {"finished_at": datetime.now(UTC)},  # queued isn't finished
        {"attempts": 4},  # over max_attempts
    ],
)
async def test_job_state_checks(conn, accts, cols):
    with pytest.raises(asyncpg.CheckViolationError):
        await _job(conn, accts, **cols)


async def test_one_job_per_hold_and_per_idempotency_key(conn, accts):
    job_id = await _job(conn, accts, idempotency_key="k")
    hold_id = await conn.fetchval("SELECT hold_id FROM jobs WHERE id = $1", job_id)
    insert = (
        "INSERT INTO jobs (team_id, hold_id, idempotency_key, request_hash, model, request,"
        " prompt_estimate, max_tokens, max_attempts, deadline)"
        " VALUES ($1, $2, $3, $4, 'm', '{}', 10, 10, 3, now() + interval '1 hour')"
    )
    with pytest.raises(asyncpg.UniqueViolationError):
        await conn.execute(insert, accts.team_id, hold_id, None, HASH)
    other_hold = await post(
        conn, accts.org_id, "hold", "hold-2", [(accts.team_available, -1), (accts.team_held, 1)]
    )
    other = await conn.fetchval(
        "INSERT INTO holds (team_id, amount, hold_posting_id, expires_at)"
        " VALUES ($1, 1, $2, now() + interval '1 hour') RETURNING id",
        accts.team_id, other_hold,
    )
    with pytest.raises(asyncpg.UniqueViolationError):
        await conn.execute(insert, accts.team_id, other, "k", HASH)


async def test_one_row_per_attempt_and_posting(conn, accts):
    job_id = await _job(conn, accts)
    retry_loss = await conn.fetchval(
        "SELECT id FROM accounts WHERE org_id = $1 AND kind = 'retry_loss'", accts.org_id
    )
    pid = await post(conn, accts.org_id, "retry_loss", "rl", [(accts.external, -5), (retry_loss, 5)])
    insert = (
        "INSERT INTO job_attempts (job_id, attempt, outcome, cost, retry_loss_posting_id)"
        " VALUES ($1, $2, $3, 5, $4)"
    )
    await conn.execute(insert, job_id, 1, "retryable", pid)
    with pytest.raises(asyncpg.UniqueViolationError):
        await conn.execute(insert, job_id, 1, "lost", None)
    with pytest.raises(asyncpg.UniqueViolationError):
        await conn.execute(insert, job_id, 2, "retryable", pid)
    # Only retryable and fenced attempts carry a retry-loss posting.
    with pytest.raises(asyncpg.CheckViolationError):
        await conn.execute(insert, job_id, 3, "succeeded", pid)


HOUR = datetime(2026, 1, 1, 10, tzinfo=UTC)


async def _insert(conn, table: str, fields: dict) -> asyncpg.Record:
    names = ", ".join(fields)
    params = ", ".join(f"${i}" for i in range(1, len(fields) + 1))
    return await conn.fetchrow(f"INSERT INTO {table} ({names}) VALUES ({params}) RETURNING *", *fields.values())


async def _call(conn, accts, hold_id: int, **cols) -> asyncpg.Record:
    return await _insert(conn, "provider_calls", {
        "org_id": accts.org_id, "team_id": accts.team_id, "hold_id": hold_id, "model": "m",
        "price_input": 1, "price_output": 4, "state": "open", "sent_at": HOUR, **cols,
    })


REPORTED = {"state": "reported", "prompt_tokens": 3, "completion_tokens": 2, "finished_at": HOUR}


@pytest.mark.parametrize(
    ("cols", "constraint"),
    [
        ({"job_id": 1}, "call_job_and_attempt"),
        ({"finished_at": HOUR}, "call_finished_at"),
        ({**REPORTED, "finished_at": None}, "call_finished_at"),
        ({**REPORTED, "prompt_tokens": None}, "call_tokens"),
        ({**REPORTED, "completion_tokens": None}, "call_tokens"),
        ({"state": "unbilled", "finished_at": HOUR, "prompt_tokens": 1, "completion_tokens": 1}, "call_tokens"),
        ({"price_input": None, "price_output": None}, "call_price"),
        ({"price_output": None}, "call_price"),
        ({"state": "unknown", "finished_at": HOUR, "booked": 5}, "call_booked"),
        ({**REPORTED, "booked": -1}, "provider_calls_booked_check"),
    ],
)
async def test_provider_call_checks(conn, accts, cols, constraint):
    hold_id, _ = await _open_hold(conn, accts)
    with pytest.raises(asyncpg.CheckViolationError) as exc:
        await _call(conn, accts, hold_id, **cols)
    assert exc.value.constraint_name == constraint


async def test_one_call_per_sync_hold_and_per_attempt(conn, accts):
    job_id = await _job(conn, accts)
    hold_id = await conn.fetchval("SELECT hold_id FROM jobs WHERE id = $1", job_id)
    await _call(conn, accts, hold_id)
    with pytest.raises(asyncpg.UniqueViolationError):
        await _call(conn, accts, hold_id)

    attempt = {"job_id": job_id, "attempt": 1}
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        await _call(conn, accts, hold_id, **REPORTED, **attempt)
    await conn.execute("INSERT INTO job_attempts (job_id, attempt, outcome) VALUES ($1, 1, 'lost')", job_id)
    with pytest.raises(asyncpg.CheckViolationError, match="call_open_is_sync"):
        await _call(conn, accts, hold_id, **attempt)
    await _call(conn, accts, hold_id, **REPORTED, **attempt)
    with pytest.raises(asyncpg.UniqueViolationError):
        await _call(conn, accts, hold_id, **REPORTED, **attempt)


async def test_unknown_call_may_have_no_price(conn, accts):
    hold_id, _ = await _open_hold(conn, accts)
    row = await _call(
        conn, accts, hold_id, state="unknown", finished_at=HOUR, price_input=None, price_output=None
    )
    assert row["booked"] == 0


async def test_one_webhook_event_per_job(conn, accts):
    job_id = await _job(conn, accts)
    event = {"team_id": accts.team_id, "job_id": job_id, "type": "job.dead", "body": "{}"}
    first = await _insert(conn, "webhook_outbox", event)
    assert first["state"] == "pending" and first["event_id"] is not None
    with pytest.raises(asyncpg.UniqueViolationError):
        await _insert(conn, "webhook_outbox", event)
    for sql, constraint in (
        ("state = 'delivered'", "webhook_finished_at"),
        ("finished_at = now()", "webhook_finished_at"),
        ("state = 'dead', finished_at = now(), locked_until = now()", "webhook_lease"),
    ):
        with pytest.raises(asyncpg.CheckViolationError, match=constraint):
            await conn.execute(f"UPDATE webhook_outbox SET {sql}")


async def test_one_webhook_per_team(conn, accts):
    hook = {"team_id": accts.team_id, "url": "https://example.com", "secret": "s"}
    await _insert(conn, "team_webhooks", hook)
    with pytest.raises(asyncpg.UniqueViolationError):
        await _insert(conn, "team_webhooks", hook)


async def _run(conn, accts, **cols) -> int:
    row = await _insert(conn, "reconciliations", {
        "org_id": accts.org_id, "window_from": HOUR, "window_to": HOUR + timedelta(hours=1), "applied": True, **cols,
    })
    return row["id"]


def _line(run_id: int, **cols) -> dict:
    return {
        "run_id": run_id, "model": "m", "hour": HOUR, "export_requests": 1, "export_input": 10, "export_output": 0,
        "export_cached": 0, "export_cost": 10, "calls": 1, "calls_estimated": 0, "calls_unknown": 0, "booked": 7,
        "prior_corrections": 1, "price_input": 1, "price_output": 4, "drift": 2, "correction": 2, **cols,
    }


@pytest.mark.parametrize(
    "cols",
    [
        {"window_to": HOUR},
        {"window_from": HOUR - timedelta(minutes=30)},
        {"window_to": HOUR + timedelta(hours=1, microseconds=1)},
    ],
)
async def test_reconciliation_window_is_whole_hours(conn, accts, cols):
    with pytest.raises(asyncpg.CheckViolationError, match="reconciliation_window"):
        await _run(conn, accts, **cols)


async def test_reconciliation_line_checks(conn, accts):
    run_id = await _run(conn, accts)
    pid = await post(conn, accts.org_id, "correction", "c", [(accts.external, -2), (accts.provider_spend, 2)])
    for cols, constraint in (
        ({"drift": 3, "correction": 3}, "line_drift"),
        ({"correction": 1}, "line_correction"),
        ({"correction": 0, "posting_id": pid}, "line_posting"),
        ({"hour": HOUR + timedelta(minutes=1)}, "reconciliation_lines_hour_check"),
    ):
        with pytest.raises(asyncpg.CheckViolationError, match=constraint):
            await _insert(conn, "reconciliation_lines", _line(run_id, **cols))
    await _insert(conn, "reconciliation_lines", _line(run_id, posting_id=pid))
    with pytest.raises(asyncpg.UniqueViolationError):
        await _insert(conn, "reconciliation_lines", _line(run_id))


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE reconciliations SET applied = false",
        "DELETE FROM reconciliations",
        "UPDATE reconciliation_lines SET correction = 0",
        "DELETE FROM reconciliation_lines",
    ],
)
async def test_reconciliations_are_append_only(conn, accts, sql):
    await _insert(conn, "reconciliation_lines", _line(await _run(conn, accts)))
    with pytest.raises(asyncpg.RestrictViolationError, match="append-only"):
        await conn.execute(sql)
