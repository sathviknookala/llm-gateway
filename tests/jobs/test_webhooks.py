"""Webhooks: one outbox event per finished job, and signed at-least-once delivery
to a receiver on a real uvicorn server. Retries are made due with SQL."""

import asyncio
from dataclasses import dataclass, field

import orjson
import pytest
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import RedirectResponse, Response
from starlette.routing import Route

from conftest import metric
from gateway.conftest import make_settings, serve
from llmgw import stats, sweeper, webhooks
from llmgw.jobs import queue
from llmgw.ledger import accounts
from llmgw.ledger.checks import check_ledger

from .conftest import NO_BACKOFF, complete, enqueue, expire_lease, fail

LEASE = dict(worker="w", lease_s=30.0)
URL = "https://example.com/hook"


@pytest.fixture
async def hook(conn, team) -> str:
    """The team's signing secret; its URL is a placeholder until a test sets one."""
    return await webhooks.set_webhook(conn, team_id=team.team_id, url=URL)


async def outbox(conn):
    return await conn.fetch("SELECT * FROM webhook_outbox ORDER BY id")


async def leased(conn, team, **kw):
    await enqueue(conn, team, **kw)
    return await queue.lease(conn, **LEASE)


# --- the outbox -------------------------------------------------------------


async def succeed(conn, pool, team):
    j = await leased(conn, team)
    await complete(conn, j)
    return j.id


async def refuse(conn, pool, team):
    j = await leased(conn, team)
    await fail(conn, j, permanent=True)
    return j.id


async def run_out(conn, pool, team):
    j = await leased(conn, team, max_attempts=1)
    await fail(conn, j)
    return j.id


async def crash_out(conn, pool, team):
    j = await leased(conn, team, max_attempts=1)
    await expire_lease(conn, j.id)
    await sweeper.reclaim_once(pool, **NO_BACKOFF)
    return j.id


async def miss_deadline(conn, pool, team):
    j, _ = await enqueue(conn, team, ttl_s=-1)
    await sweeper.expire_deadlines_once(pool)
    return j.id


@pytest.mark.parametrize(
    ("end", "state"),
    [(succeed, "succeeded"), (refuse, "failed"), (run_out, "dead"), (crash_out, "dead"), (miss_deadline, "dead")],
)
async def test_each_ending_writes_one_event(conn, pool, team, hook, end, state):
    job_id = await end(conn, pool, team)
    finished_at = await conn.fetchval("SELECT finished_at FROM jobs WHERE id = $1", job_id)
    [row] = await outbox(conn)
    assert row["type"] == f"job.{state}" and row["job_id"] == job_id and row["state"] == "pending"
    assert orjson.loads(row["body"]) == {
        "type": f"job.{state}", "timestamp": finished_at.isoformat(), "data": {"job_id": job_id, "state": state},
    }
    assert await check_ledger(conn) == []


async def test_no_webhook_no_event(conn, pool, team):
    await succeed(conn, pool, team)
    assert await outbox(conn) == []


async def test_a_retried_attempt_writes_no_event(conn, team, hook):
    await fail(conn, await leased(conn, team))
    assert await outbox(conn) == []


async def test_rolled_back_finish_writes_no_event(conn, team, hook):
    j = await leased(conn, team)
    with pytest.raises(RuntimeError, match="crash"):
        async with conn.transaction():
            await queue.complete(conn, job_id=j.id, token=j.lease_token, attempt=j.attempts, actual=1,
                                 flagged=False, result={})
            assert len(await outbox(conn)) == 1
            raise RuntimeError("crash before commit")
    assert await outbox(conn) == []


async def test_replayed_finish_adds_no_event(conn, team, hook):
    j = await leased(conn, team)
    await complete(conn, j)
    await complete(conn, j)
    assert len(await outbox(conn)) == 1


# --- endpoints and signing ----------------------------------------------------


async def test_changing_the_url_keeps_the_secret_unless_rotated(conn, team, hook):
    assert hook.startswith("whsec_")
    assert await webhooks.set_webhook(conn, team_id=team.team_id, url="https://b.example") is None
    row = await conn.fetchrow("SELECT url, secret FROM team_webhooks")
    assert row["url"] == "https://b.example" and row["secret"] == hook
    rotated = await webhooks.set_webhook(conn, team_id=team.team_id, url=URL, rotate=True)
    assert rotated not in (None, hook)
    assert await webhooks.remove_webhook(conn, team.team_id) and not await webhooks.remove_webhook(conn, team.team_id)


def test_url_must_be_https_unless_allowed():
    webhooks.check_url("https://example.com/x")
    webhooks.check_url("http://127.0.0.1:1/x", allow_http=True)
    for url in ("http://example.com", "ftp://example.com", "example.com", "https://", ""):
        with pytest.raises(ValueError):
            webhooks.check_url(url)


def test_signature_matches_the_published_vector():
    assert webhooks.sign(
        "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw", "msg_p5jXN8AQM9LWM0D4loKWxJek", 1614265330, '{"test": 2432232314}'
    ) == "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="


def test_backoff_keeps_at_least_half_the_ceiling():
    params = dict(base_s=10.0, cap_s=3600.0)
    assert webhooks.backoff(1, **params, rand=lambda: 0.0) == 5
    assert webhooks.backoff(1, **params, rand=lambda: 1.0) == 10
    assert webhooks.backoff(3, **params, rand=lambda: 0.0) == 20
    assert webhooks.backoff(40, **params, rand=lambda: 1.0) == 3600


# --- delivery -------------------------------------------------------------------


@dataclass
class Receiver:
    url: str = ""
    answers: list[int] = field(default_factory=list)  # one status per request; 200 once empty
    seen: list[tuple[dict[str, str], bytes]] = field(default_factory=list)
    hang: asyncio.Event = field(default_factory=asyncio.Event)  # /hang answers once set
    paths: list[str] = field(default_factory=list)


@pytest.fixture
async def receiver():
    r = Receiver()

    async def ok(request: Request) -> Response:
        r.paths.append(request.url.path)
        r.seen.append((dict(request.headers), await request.body()))
        return Response(status_code=r.answers.pop(0) if r.answers else 200)

    async def hang(request: Request) -> Response:
        r.paths.append(request.url.path)
        await r.hang.wait()
        return Response()

    async def redirect(request: Request) -> Response:
        r.paths.append(request.url.path)
        return RedirectResponse("/ok", status_code=307)

    app = Starlette(routes=[Route(p, f, methods=["POST"]) for p, f in
                            (("/ok", ok), ("/hang", hang), ("/redirect", redirect))])
    async with serve(app) as url:
        r.url = url
        try:
            yield r
        finally:
            r.hang.set()


@pytest.fixture
async def make_deliverer(database_url, pool):
    clients = []

    def make(**overrides) -> webhooks.Deliverer:
        settings = make_settings(database_url, "http://unused", **{"webhook_poll_s": 0.02, **overrides})
        clients.append(webhooks.http_client(settings))
        return webhooks.Deliverer(settings, pool=pool, http=clients[-1], rand=lambda: 0.0)

    yield make
    for c in clients:
        await c.aclose()


async def point_at(conn, team, url: str) -> None:
    await webhooks.set_webhook(conn, team_id=team.team_id, url=url)


async def due(conn) -> None:
    await conn.execute("UPDATE webhook_outbox SET next_attempt_at = now()")


async def second_team(conn, team):
    async with conn.transaction():
        return await accounts.create_team(conn, team.org_id, "B")


async def add_events(conn, pool, team, n: int) -> None:
    """n events for `team`, on jobs of whichever team can pay (the outbox doesn't care)."""
    payer = await accounts.team_accounts(conn, await conn.fetchval("SELECT min(id) FROM teams"))
    for _ in range(n):
        j, _ = await enqueue(conn, payer)
        await conn.execute(
            "INSERT INTO webhook_outbox (team_id, job_id, type, body) VALUES ($1, $2, 'job.dead', '{}')",
            team.team_id, j.id,
        )


async def until(predicate, timeout=5.0):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.01)


async def test_delivers_a_verifiable_message(conn, pool, team, hook, receiver, make_deliverer):
    await point_at(conn, team, f"{receiver.url}/ok")
    await succeed(conn, pool, team)
    before = metric("llmgw_webhook_deliveries_total", outcome="delivered")
    d = make_deliverer()
    assert await d.run_one() == "delivered"

    [row] = await outbox(conn)
    [(headers, sent)] = receiver.seen
    assert sent.decode() == row["body"] and headers["content-type"] == "application/json"
    assert headers["webhook-id"] == f"msg_{row['event_id']}"
    assert headers["webhook-signature"] == webhooks.sign(
        hook, headers["webhook-id"], int(headers["webhook-timestamp"]), sent.decode()
    )
    assert row["state"] == "delivered" and row["finished_at"] is not None and row["last_error"] is None
    assert metric("llmgw_webhook_deliveries_total", outcome="delivered") == before + 1
    assert await d.run_one() is None


async def test_retry_repeats_the_message_with_a_new_timestamp(conn, pool, team, hook, receiver, make_deliverer):
    await point_at(conn, team, f"{receiver.url}/ok")
    await succeed(conn, pool, team)
    receiver.answers = [500]
    d = make_deliverer()
    d.wall = lambda: 1_000.0
    assert await d.run_one() == "retry"
    [row] = await outbox(conn)
    assert row["state"] == "pending" and row["last_error"] == "status_500" and row["locked_until"] is None
    wait = await conn.fetchval("SELECT extract(epoch FROM next_attempt_at - now())::float8 FROM webhook_outbox")
    assert 3 < wait <= 5
    assert await d.run_one() is None  # not due yet

    await due(conn)
    d.wall = lambda: 2_000.0
    assert await d.run_one() == "delivered"
    (first, body1), (second, body2) = receiver.seen
    assert body1 == body2 and first["webhook-id"] == second["webhook-id"]
    assert (first["webhook-timestamp"], second["webhook-timestamp"]) == ("1000", "2000")
    assert first["webhook-signature"] != second["webhook-signature"]


async def test_dead_after_the_last_attempt(conn, pool, team, hook, receiver, make_deliverer):
    await point_at(conn, team, f"{receiver.url}/ok")
    await succeed(conn, pool, team)
    receiver.answers = [500, 503, 500]
    d = make_deliverer(webhook_max_attempts=2, webhook_retry_base_s=0, webhook_retry_cap_s=0)
    assert [await d.run_one() for _ in range(3)] == ["retry", "dead", None]
    [row] = await outbox(conn)
    assert row["state"] == "dead" and row["attempts"] == 2 and row["last_error"] == "status_503"


async def test_removed_webhook_is_dead_without_a_request(conn, pool, team, hook, receiver, make_deliverer):
    await succeed(conn, pool, team)
    await webhooks.remove_webhook(conn, team.team_id)
    assert await make_deliverer().run_one() == "dead"
    [row] = await outbox(conn)
    assert row["last_error"] == "webhook_removed" and receiver.paths == []


async def test_redirects_are_not_followed(conn, pool, team, hook, receiver, make_deliverer):
    await point_at(conn, team, f"{receiver.url}/redirect")
    await succeed(conn, pool, team)
    assert await make_deliverer().run_one() == "retry"
    assert receiver.paths == ["/redirect"]
    assert (await outbox(conn))[0]["last_error"] == "status_307"


async def test_hung_receiver_times_out(conn, pool, team, hook, receiver, make_deliverer):
    await point_at(conn, team, f"{receiver.url}/hang")
    await succeed(conn, pool, team)
    assert await make_deliverer(webhook_timeout_s=0.2).run_one() == "retry"
    assert (await outbox(conn))[0]["last_error"] == "timeout"


async def test_unreachable_receiver_is_retried(conn, pool, team, hook, make_deliverer):
    await point_at(conn, team, "http://127.0.0.1:1/x")
    await succeed(conn, pool, team)
    assert await make_deliverer().run_one() == "retry"
    assert (await outbox(conn))[0]["last_error"] == "ConnectError"


async def test_a_slow_team_does_not_block_another(conn, pool, team, hook, receiver, make_deliverer):
    other = await second_team(conn, team)
    await point_at(conn, team, f"{receiver.url}/hang")
    await point_at(conn, other, f"{receiver.url}/ok")
    await add_events(conn, pool, team, 6)
    await add_events(conn, pool, other, 3)
    run = asyncio.create_task(make_deliverer(webhook_concurrency=3, webhook_per_team=2).run())
    try:
        await until(lambda: receiver.paths.count("/ok") == 3)
        assert receiver.paths.count("/hang") == 2
    finally:
        run.cancel()
        await asyncio.gather(run, return_exceptions=True)


async def test_cancelled_send_is_leased_again_after_its_lease(conn, pool, team, hook, receiver, make_deliverer):
    await point_at(conn, team, f"{receiver.url}/hang")
    await succeed(conn, pool, team)
    d = make_deliverer()
    run = asyncio.create_task(d.run())
    await until(lambda: receiver.paths == ["/hang"])
    run.cancel()
    await asyncio.gather(run, return_exceptions=True)
    assert not d.tasks
    [row] = await outbox(conn)
    assert row["state"] == "pending" and row["locked_until"] is not None

    await point_at(conn, team, f"{receiver.url}/ok")
    assert await d.run_one() is None  # still leased
    await conn.execute("UPDATE webhook_outbox SET locked_until = now()")
    assert await d.run_one() == "delivered"


async def test_stale_token_cannot_record_an_outcome(conn, pool, team, hook, receiver, make_deliverer):
    await point_at(conn, team, f"{receiver.url}/ok")
    await succeed(conn, pool, team)
    old = await webhooks.lease(conn, lease_s=30)
    await conn.execute("UPDATE webhook_outbox SET locked_until = now()")
    new = await webhooks.lease(conn, lease_s=30)
    assert (old.id, new.lease_token) == (new.id, old.lease_token + 1)
    d = make_deliverer()
    assert await d.deliver(old) == "stale"
    assert (await outbox(conn))[0]["state"] == "pending"
    assert await d.deliver(new) == "delivered"


async def test_concurrent_leases_take_each_event_once(conn, pool, team, hook):
    await add_events(conn, pool, team, 20)
    got = await asyncio.gather(*(webhooks.lease(pool, lease_s=30) for _ in range(30)))
    ids = [d.id for d in got if d is not None]
    assert len(ids) == len(set(ids))
    while (d := await webhooks.lease(pool, lease_s=30)) is not None:
        ids.append(d.id)
    assert sorted(ids) == [r["id"] for r in await outbox(conn)]


async def test_lease_skips_a_locked_row(conn, pool, team, hook):
    await add_events(conn, pool, team, 2)
    first, second = await outbox(conn)
    async with conn.transaction():
        await conn.execute("SELECT 1 FROM webhook_outbox WHERE id = $1 FOR UPDATE", first["id"])
        async with asyncio.timeout(2):
            d = await webhooks.lease(pool, lease_s=30)
    assert d is not None and d.id == second["id"]


async def test_gauges(conn, pool, team, hook):
    await add_events(conn, pool, team, 3)
    await conn.execute("UPDATE webhook_outbox SET created_at = now() - interval '40 seconds' WHERE id = 1")
    await conn.execute("UPDATE webhook_outbox SET state = 'dead', finished_at = now() WHERE id = 3")
    await stats.collect(pool)
    assert metric("llmgw_webhooks_pending") == 2 and metric("llmgw_webhooks_dead") == 1
    assert 39 < metric("llmgw_webhook_oldest_pending_seconds") < 60
