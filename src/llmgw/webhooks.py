"""Webhooks for finished jobs, through a transactional outbox.

`enqueue` writes one event in the transaction that ends a job, so an event
exists exactly when the job ended. `Deliverer` sends events from the sweeper
process, beside the sweep loop, so a slow receiver can't delay hold expiry.

Delivery is at least once. Each attempt leases a row (one statement, bumping
`lease_token`), sends it with no transaction open, and records the outcome only
if it still holds the token. A process that dies mid-send lets the lease expire
and the event is sent again, with the same `webhook-id` and the same body.

Messages follow the Standard Webhooks spec: `webhook-id`, `webhook-timestamp`
and `webhook-signature: v1,<base64 HMAC-SHA256>` over `id.timestamp.body`. The
body names the job and its state only; the receiver fetches the job itself.
"""

import asyncio
import base64
import hashlib
import hmac
import random
import secrets
import time
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from urllib.parse import urlsplit

import asyncpg
import httpx
import orjson
import structlog

from llmgw import metrics
from llmgw.config import Settings
from llmgw.db import require_transaction

log = structlog.get_logger("llmgw.webhooks")

SECRET_PREFIX = "whsec_"


# --- the outbox ---


async def enqueue(
    conn: asyncpg.Connection, *, job_id: int, team_id: int, state: str, finished_at: datetime
) -> None:
    """Record that a job ended, if its team has a webhook. Same transaction as the ending."""
    require_transaction(conn)
    event = f"job.{state}"
    body = orjson.dumps({
        "type": event, "timestamp": finished_at.isoformat(), "data": {"job_id": job_id, "state": state},
    }).decode()
    await conn.execute(
        """
        INSERT INTO webhook_outbox (team_id, job_id, type, body)
        SELECT team_id, $2, $3, $4 FROM team_webhooks WHERE team_id = $1
        """,
        team_id, job_id, event, body,
    )


# --- endpoints ---


def check_url(url: str, *, allow_http: bool = False) -> None:
    parts = urlsplit(url)
    if parts.scheme not in (("https", "http") if allow_http else ("https",)) or not parts.hostname:
        raise ValueError("the webhook URL must be https://host/..." + ("" if allow_http else " (--allow-http permits http)"))


def new_secret() -> str:
    return SECRET_PREFIX + base64.b64encode(secrets.token_bytes(32)).decode()


async def set_webhook(conn: asyncpg.Connection, *, team_id: int, url: str, rotate: bool = False) -> str | None:
    """Create or change a team's endpoint. Returns the secret only when it is new."""
    secret = new_secret()
    stored = await conn.fetchval(
        """
        INSERT INTO team_webhooks AS w (team_id, url, secret) VALUES ($1, $2, $3)
        ON CONFLICT (team_id) DO UPDATE
           SET url = EXCLUDED.url, secret = CASE WHEN $4 THEN EXCLUDED.secret ELSE w.secret END, updated_at = now()
        RETURNING secret
        """,
        team_id, url, secret, rotate,
    )
    return secret if stored == secret else None


async def remove_webhook(conn: asyncpg.Connection, team_id: int) -> bool:
    return await conn.fetchval("DELETE FROM team_webhooks WHERE team_id = $1 RETURNING true", team_id) is True


# --- delivery ---


def sign(secret: str, message_id: str, timestamp: int, body: str) -> str:
    key = base64.b64decode(secret.removeprefix(SECRET_PREFIX))
    digest = hmac.new(key, f"{message_id}.{timestamp}.{body}".encode(), hashlib.sha256).digest()
    return "v1," + base64.b64encode(digest).decode()


def backoff(attempt: int, *, base_s: float, cap_s: float, rand: Callable[[], float]) -> float:
    """Seconds before the attempt after `attempt` (1-based): half the ceiling plus jitter over the other half."""
    ceiling = min(cap_s, base_s * 2 ** min(attempt - 1, 62))
    return ceiling / 2 * (1 + rand())


@dataclass(frozen=True)
class Delivery:
    id: int
    event_id: str
    team_id: int
    job_id: int
    body: str
    attempt: int
    lease_token: int
    url: str | None  # None: the team's webhook was removed after the job ended
    secret: str | None


async def lease(
    conn: asyncpg.Connection | asyncpg.Pool, *, lease_s: float, exclude_teams: Sequence[int] = ()
) -> Delivery | None:
    """Claim the next due event. An event whose lease expired is due again."""
    row = await conn.fetchrow(
        """
        UPDATE webhook_outbox o
           SET attempts = attempts + 1, lease_token = lease_token + 1,
               locked_until = now() + make_interval(secs => $1)
         WHERE id = (SELECT id FROM webhook_outbox
                      WHERE state = 'pending' AND next_attempt_at <= now()
                        AND (locked_until IS NULL OR locked_until <= now())
                        AND team_id <> ALL($2::bigint[])
                      ORDER BY next_attempt_at, id
                      LIMIT 1
                        FOR UPDATE SKIP LOCKED)
        RETURNING id, event_id, team_id, job_id, body, attempts, lease_token,
                  (SELECT url FROM team_webhooks w WHERE w.team_id = o.team_id) AS url,
                  (SELECT secret FROM team_webhooks w WHERE w.team_id = o.team_id) AS secret
        """,
        lease_s, list(exclude_teams),
    )
    if row is None:
        return None
    return Delivery(
        id=row["id"], event_id=str(row["event_id"]), team_id=row["team_id"], job_id=row["job_id"], body=row["body"],
        attempt=row["attempts"], lease_token=row["lease_token"], url=row["url"], secret=row["secret"],
    )


async def finish(
    conn: asyncpg.Connection | asyncpg.Pool, d: Delivery, *, state: str, error: str | None, retry_in_s: float = 0.0
) -> bool:
    """Record an attempt's outcome. False if the lease moved on: another attempt owns the event."""
    return await conn.fetchval(
        """
        UPDATE webhook_outbox
           SET state = $3::text::webhook_state, locked_until = NULL, last_error = $4,
               next_attempt_at = CASE WHEN $3 = 'pending' THEN now() + make_interval(secs => $5) ELSE next_attempt_at END,
               finished_at = CASE WHEN $3 = 'pending' THEN NULL ELSE now() END
         WHERE id = $1 AND lease_token = $2 AND state = 'pending'
        RETURNING true
        """,
        d.id, d.lease_token, state, error, retry_in_s,
    ) is True


def http_client(settings: Settings) -> httpx.AsyncClient:
    """Ignores proxy variables and never follows redirects: only the registered URL is called."""
    return httpx.AsyncClient(timeout=settings.webhook_timeout_s, trust_env=False, follow_redirects=False)


class Deliverer:
    def __init__(
        self, settings: Settings, *, pool: asyncpg.Pool, http: httpx.AsyncClient,
        rand: Callable[[], float] = random.random, wall: Callable[[], float] = time.time,
    ) -> None:
        self.settings = settings
        self.pool = pool
        self.http = http
        self.rand = rand
        self.wall = wall
        self.sending: Counter[int] = Counter()  # attempts in flight, by team
        self.tasks: set[asyncio.Task[None]] = set()

    async def run(self) -> None:
        """Deliver forever. On cancellation, cut the sends in flight: their leases expire and they are sent again."""
        try:
            while True:
                try:
                    await self._fill()
                except Exception:
                    log.exception("webhook_lease_failed")
                if self.tasks:
                    await asyncio.wait(
                        self.tasks, timeout=self.settings.webhook_poll_s, return_when=asyncio.FIRST_COMPLETED
                    )
                else:
                    await asyncio.sleep(self.settings.webhook_poll_s)
        finally:
            for t in self.tasks:
                t.cancel()
            await asyncio.gather(*self.tasks, return_exceptions=True)

    async def _fill(self) -> None:
        while len(self.tasks) < self.settings.webhook_concurrency:
            d = await self._lease()
            if d is None:
                return
            self.sending[d.team_id] += 1
            task = asyncio.create_task(self._send_leased(d))
            self.tasks.add(task)
            task.add_done_callback(self.tasks.discard)

    async def _lease(self) -> Delivery | None:
        busy = [team for team, n in self.sending.items() if n >= self.settings.webhook_per_team]
        return await lease(self.pool, lease_s=self.settings.webhook_lease_s, exclude_teams=busy)

    async def _send_leased(self, d: Delivery) -> None:
        try:
            await self.deliver(d)
        except Exception:
            # Left leased: it is due again once the lease expires.
            log.exception("webhook_finish_failed", event_id=d.event_id)
        finally:
            self.sending[d.team_id] -= 1
            if not self.sending[d.team_id]:
                del self.sending[d.team_id]

    async def run_one(self) -> str | None:
        """Lease and deliver one event; its outcome, or None if nothing was due."""
        d = await self._lease()
        return None if d is None else await self.deliver(d)

    async def deliver(self, d: Delivery) -> str:
        """Send one leased event and record the outcome: delivered, retry, dead or stale."""
        s = self.settings
        if d.url is None or d.secret is None:
            error, outcome = "webhook_removed", "dead"
        else:
            error = await self._post(d)
            outcome = "delivered" if error is None else "dead" if d.attempt >= s.webhook_max_attempts else "retry"
        delay = backoff(d.attempt, base_s=s.webhook_retry_base_s, cap_s=s.webhook_retry_cap_s, rand=self.rand)
        async with asyncio.timeout(s.settle_timeout_s):
            recorded = await finish(
                self.pool, d, state="pending" if outcome == "retry" else outcome, error=error, retry_in_s=delay
            )
        if not recorded:
            outcome = "stale"
        metrics.WEBHOOK_DELIVERIES.labels(outcome).inc()
        log.info("webhook_attempt", event_id=d.event_id, team_id=d.team_id, job_id=d.job_id, attempt=d.attempt,
                 outcome=outcome, error=error)
        return outcome

    async def _post(self, d: Delivery) -> str | None:
        """None if the receiver answered 2xx, else what went wrong. The response body is not read."""
        message_id, timestamp = f"msg_{d.event_id}", int(self.wall())
        headers = {
            "content-type": "application/json",
            "webhook-id": message_id,
            "webhook-timestamp": str(timestamp),
            "webhook-signature": sign(d.secret, message_id, timestamp, d.body),
        }
        try:
            async with asyncio.timeout(self.settings.webhook_timeout_s):
                async with self.http.stream("POST", d.url, content=d.body.encode(), headers=headers) as response:
                    return None if response.is_success else f"status_{response.status_code}"
        except (TimeoutError, httpx.TimeoutException):
            return "timeout"
        except Exception as e:
            return type(e).__name__
