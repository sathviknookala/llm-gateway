"""Whole-ledger consistency check. Read-only.

Returns a list of human-readable violations; an empty list means the books
are consistent. Used by the property and concurrency tests after every step,
and later by fault tests and an ops `check-ledger` mode. Run it in a
REPEATABLE READ transaction for a consistent snapshot under live traffic.
"""

import asyncpg


async def check_ledger(conn: asyncpg.Connection) -> list[str]:
    problems: list[str] = []

    for r in await conn.fetch(
        """
        SELECT b.account_id, b.amount, coalesce(sum(e.amount), 0) AS from_entries
        FROM balances b LEFT JOIN entries e ON e.account_id = b.account_id
        GROUP BY b.account_id, b.amount
        HAVING b.amount <> coalesce(sum(e.amount), 0)
        """
    ):
        problems.append(
            f"account {r['account_id']}: balance {r['amount']} != sum of entries {r['from_entries']}"
        )

    for r in await conn.fetch(
        """
        SELECT p.id, count(e.id) AS n, coalesce(sum(e.amount), 0) AS total
        FROM postings p LEFT JOIN entries e ON e.posting_id = p.id
        GROUP BY p.id
        HAVING count(e.id) < 2 OR coalesce(sum(e.amount), 0) <> 0
        """
    ):
        problems.append(f"posting {r['id']}: {r['n']} entries summing to {r['total']}")

    total = await conn.fetchval("SELECT coalesce(sum(amount), 0) FROM balances")
    if total != 0:
        problems.append(f"balances sum to {total}, not 0")

    for r in await conn.fetch(
        """
        SELECT a.team_id, b.amount AS held,
               coalesce((SELECT sum(h.amount) FROM holds h
                          WHERE h.team_id = a.team_id AND h.state = 'held'), 0) AS open_holds
        FROM accounts a JOIN balances b ON b.account_id = a.id
        WHERE a.kind = 'team_held'
        """
    ):
        if r["held"] != r["open_holds"]:
            problems.append(
                f"team {r['team_id']}: held balance {r['held']} != open holds {r['open_holds']}"
            )

    for r in await conn.fetch(
        """
        SELECT p.id, p.kind FROM postings p
        WHERE (p.kind = 'hold' AND NOT EXISTS (SELECT 1 FROM holds h WHERE h.hold_posting_id = p.id))
           OR (p.kind IN ('settle', 'release', 'expire')
               AND NOT EXISTS (SELECT 1 FROM holds h WHERE h.close_posting_id = p.id))
        """
    ):
        problems.append(f"{r['kind']} posting {r['id']} has no matching hold")

    for r in await conn.fetch(
        """
        SELECT p.id FROM postings p
        WHERE p.kind = 'retry_loss'
          AND NOT EXISTS (SELECT 1 FROM job_attempts a WHERE a.retry_loss_posting_id = p.id)
        """
    ):
        problems.append(f"retry_loss posting {r['id']} has no matching job attempt")

    # A live job's hold is open; a finished job's hold is closed the matching way.
    for r in await conn.fetch(
        """
        SELECT j.id, j.state, h.state AS hold_state FROM jobs j JOIN holds h ON h.id = j.hold_id
        WHERE h.state <> CASE j.state
                           WHEN 'queued' THEN 'held'
                           WHEN 'running' THEN 'held'
                           WHEN 'succeeded' THEN 'settled'
                           ELSE 'released'
                         END::hold_state
        """
    ):
        problems.append(f"job {r['id']} is {r['state']} but its hold is {r['hold_state']}")

    # A correction posting is the net of its lines; lines without one net to zero.
    for r in await conn.fetch(
        """
        SELECT p.id, coalesce(e.amount, 0) AS posted, coalesce(l.amount, 0) AS lines
        FROM postings p
        LEFT JOIN (SELECT e.posting_id, sum(e.amount) AS amount
                     FROM entries e JOIN accounts a ON a.id = e.account_id AND a.kind = 'provider_spend'
                    GROUP BY e.posting_id) e ON e.posting_id = p.id
        LEFT JOIN (SELECT posting_id, sum(correction) AS amount FROM reconciliation_lines GROUP BY posting_id) l
               ON l.posting_id = p.id
        WHERE p.kind = 'correction' AND coalesce(e.amount, 0) <> coalesce(l.amount, 0)
        """
    ):
        problems.append(f"correction posting {r['id']} moved {r['posted']}, but its lines sum to {r['lines']}")

    for r in await conn.fetch(
        """
        SELECT run_id, model, sum(correction) AS amount FROM reconciliation_lines
        WHERE posting_id IS NULL GROUP BY run_id, model HAVING sum(correction) <> 0
        """
    ):
        problems.append(f"reconciliation {r['run_id']}: {r['model']} corrections of {r['amount']} have no posting")

    # Every recorded call agrees with what the ledger did about it. Tolerated,
    # because a process from before V6 can leave them during a deploy and nothing
    # would clear them: an open call whose hold expired, and an unknown call whose
    # attempt was later fenced with a cost. `reconciler --apply` refuses on both.
    for r in await conn.fetch(
        """
        SELECT c.id, c.state, c.booked, h.state AS hold_state, h.settled_amount
        FROM provider_calls c JOIN holds h ON h.id = c.hold_id
        WHERE c.job_id IS NULL AND NOT CASE h.state
                WHEN 'held' THEN c.state = 'open'
                WHEN 'settled' THEN c.state IN ('reported', 'estimated') AND c.booked = h.settled_amount
                WHEN 'released' THEN c.state = 'unbilled'
                ELSE c.state IN ('unknown', 'open')
              END
        """
    ):
        problems.append(
            f"call {r['id']} is {r['state']} with {r['booked']} booked, but its hold is {r['hold_state']}"
            f" at {r['settled_amount']}"
        )

    for r in await conn.fetch(
        """
        SELECT c.id, c.booked, a.cost, a.job_id, a.attempt
        FROM provider_calls c JOIN job_attempts a ON a.job_id = c.job_id AND a.attempt = c.attempt
        WHERE c.booked <> a.cost AND NOT (c.state = 'unknown' AND a.outcome = 'fenced')
        """
    ):
        problems.append(
            f"call {r['id']} booked {r['booked']}, but job {r['job_id']} attempt {r['attempt']} cost {r['cost']}"
        )

    return problems
