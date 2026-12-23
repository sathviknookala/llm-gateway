"""One row per provider call: model, tokens, the price it was valued at, and what
the ledger booked for it. The reconciler compares these with the provider's
usage export.

SQL only, inside the caller's transaction: a call is recorded in the same
transaction as the ledger write that opens or closes it, so the two can't
disagree. Lock order: provider_calls last, after the balances, on every path.

A synchronous call is opened with its hold and finished with the hold's close.
A job's call is written once, when its attempt finishes or its lease is
reclaimed: until then the running job is the record that it exists.
"""

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

import asyncpg

from llmgw.db import require_transaction
from llmgw.pricing import Price


class CallState(StrEnum):
    """Mirrors the `call_state` enum."""

    OPEN = "open"
    REPORTED = "reported"
    ESTIMATED = "estimated"
    UNBILLED = "unbilled"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class CallReport:
    """What the process that made a call knows about it once it is over."""

    state: CallState
    price: Price | None
    prompt_tokens: int | None = None
    completion_tokens: int | None = None


async def open_sync(conn: asyncpg.Connection, *, hold_id: int, team_id: int, model: str, price: Price) -> None:
    """Record a synchronous call about to be sent, with its hold."""
    require_transaction(conn)
    await conn.execute(
        """
        INSERT INTO provider_calls (org_id, team_id, hold_id, model, price_input, price_output, state, sent_at)
        SELECT org_id, id, $1, $3, $4, $5, 'open', now() FROM teams WHERE id = $2
        """,
        hold_id, team_id, model, price.input, price.output,
    )


async def finish_sync(conn: asyncpg.Connection, *, hold_id: int, report: CallReport, booked: int) -> None:
    """Close the call with its hold. A replayed close finds it closed and changes nothing."""
    require_transaction(conn)
    await conn.execute(
        """
        UPDATE provider_calls
           SET state = $2::text::call_state, prompt_tokens = $3, completion_tokens = $4, booked = $5, finished_at = now()
         WHERE hold_id = $1 AND job_id IS NULL AND state = 'open'
        """,
        hold_id, str(report.state), report.prompt_tokens, report.completion_tokens, booked,
    )


async def mark_unknown(conn: asyncpg.Connection, *, hold_id: int) -> None:
    """The hold expired before anyone reported the call. It keeps its price."""
    require_transaction(conn)
    await conn.execute(
        """
        UPDATE provider_calls SET state = 'unknown', finished_at = now()
         WHERE hold_id = $1 AND job_id IS NULL AND state = 'open'
        """,
        hold_id,
    )


async def record_attempt(
    conn: asyncpg.Connection, *, job_id: int, attempt: int, team_id: int, hold_id: int, model: str,
    sent_at: datetime | None, report: CallReport, booked: int,
) -> None:
    """Record a job attempt's call, after its `job_attempts` row.

    A worker that reports after its lease was reclaimed replaces the `unknown`
    row; the row keeps the time the reclaim recorded.
    """
    require_transaction(conn)
    price = report.price
    await conn.execute(
        """
        INSERT INTO provider_calls (org_id, team_id, hold_id, job_id, attempt, model, price_input, price_output,
                                    state, prompt_tokens, completion_tokens, booked, sent_at, finished_at)
        SELECT org_id, id, $2, $3, $4, $5, $6, $7, $8::text::call_state, $9, $10, $11, coalesce($12, now()), now()
          FROM teams WHERE id = $1
        ON CONFLICT (job_id, attempt) DO UPDATE
           SET price_input = EXCLUDED.price_input, price_output = EXCLUDED.price_output, state = EXCLUDED.state,
               prompt_tokens = EXCLUDED.prompt_tokens, completion_tokens = EXCLUDED.completion_tokens,
               booked = EXCLUDED.booked, finished_at = EXCLUDED.finished_at
         WHERE provider_calls.state = 'unknown'
        """,
        team_id, hold_id, job_id, attempt, model, price.input if price else None, price.output if price else None,
        str(report.state), report.prompt_tokens, report.completion_tokens, booked, sent_at,
    )
