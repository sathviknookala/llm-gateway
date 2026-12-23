"""Correction postings: what reconciliation found the provider billed beyond, or
short of, what the ledger booked.

external -> provider_spend for the amount, reversed when it is negative. Team
accounts never move: a usage export is a total, so it can't say whose call was
misjudged. A negative correction can't take provider_spend below zero
(InsufficientCredits).

Key: `correction:{run_id}:{model}`.
"""

import asyncpg

from llmgw.db import require_transaction
from llmgw.ledger.accounts import org_accounts
from llmgw.ledger.models import EntrySpec, Posting, PostingKind
from llmgw.ledger.postings import post


async def post_correction(conn: asyncpg.Connection, *, org_id: int, run_id: int, model: str, amount: int) -> Posting:
    if amount == 0:
        raise ValueError("amount must not be zero")
    require_transaction(conn)
    org = await org_accounts(conn, org_id)
    posting, _ = await post(
        conn,
        org_id=org_id,
        kind=PostingKind.CORRECTION,
        idempotency_key=f"correction:{run_id}:{model}",
        request={"op": "correction", "run_id": run_id, "model": model, "amount": amount},
        entries=[EntrySpec(org.external, -amount), EntrySpec(org.provider_spend, amount)],
    )
    return posting
