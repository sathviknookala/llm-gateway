"""The reconciler against the mock provider's usage export.

Everything happens in one past hour, H: the mock's wall clock is pinned there,
and `pin` moves the times the reconciler reads. Traffic goes through the real
gateway and worker where the point is how a call ends; the rest builds calls
through the ledger API and edits the mock's bill directly.
"""

import asyncio
import math
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from conftest import metric
from gateway.conftest import TEAM_GRANT, Mock, funded, gateway_env, make_settings, serve  # noqa: F401
from gateway.test_chat_completions import body, chat, wait_closed
from jobs.conftest import enqueue, expire_lease, worker_env
from jobs.conftest import body as job_body
from llmgw import calls, mock_provider, reconcile, stats, sweeper
from llmgw.calls import CallReport, CallState
from llmgw.jobs.queue import Outcome
from llmgw.ledger import accounts, holds, losses
from llmgw.ledger.checks import check_ledger
from llmgw.mock_provider import Billed
from llmgw.pricing import DEFAULT_PRICES, Price, cost
from llmgw.reconcile import Books, Refused, Usage

H = datetime(2026, 1, 5, 10, tzinfo=UTC)
AT = H + timedelta(minutes=10)
HOUR = timedelta(hours=1)
SMALL = "mock-small"
PRICE = DEFAULT_PRICES[SMALL]
ANY = dict(apply=True, max_drift_pct=math.inf)


@pytest.fixture
async def mock():
    app = mock_provider.create_app(wall=AT.timestamp)
    async with serve(app) as url:
        yield Mock(url, app.state.mock)


@pytest.fixture
def org(funded):  # noqa: F811
    return funded[0]


@pytest.fixture
def team(funded):  # noqa: F811
    return funded[1]


@pytest.fixture
def reconcile_(database_url, mock, org):
    async def go(start=H, end=H + HOUR, *, settings=None, http=None, org_id=org.org_id, **kw):
        s = make_settings(database_url, mock.url, **(settings or {}))
        return await reconcile.run(s, org_id=org_id, start=start, end=end, http=http, **kw)

    return go


def bill(mock, prompt: int, completion: int, *, model=SMALL, hour=H, requests=1) -> None:
    b = mock.state.billed.setdefault((int(hour.timestamp()), model), Billed())
    b.requests, b.input, b.output = b.requests + requests, b.input + prompt, b.output + completion


async def pin(conn, at=AT) -> None:
    """Move everything recorded just now to `at`."""
    recent = datetime.now(UTC) - timedelta(hours=1)
    await conn.execute("UPDATE provider_calls SET sent_at = $1, finished_at = $1 WHERE sent_at > $2", at, recent)
    await conn.execute("UPDATE holds SET created_at = $1 WHERE created_at > $2", at, recent)
    await conn.execute("UPDATE job_attempts SET finished_at = $1 WHERE finished_at > $2", at, recent)


async def place(conn, team, *, expired=False):
    n = await conn.fetchval("SELECT count(*) FROM holds")
    return await holds.place_hold(
        conn, team_id=team.team_id, amount=50_000, request_id=f"r{n}",
        expires_at=datetime.now(UTC) + timedelta(minutes=-1 if expired else 10),
    )


async def call(conn, team, prompt: int, completion: int, *, model=SMALL, price=PRICE, at=AT, billed=None) -> None:
    """A synchronous call that reported its usage; `billed` is the mock whose bill it goes on."""
    async with conn.transaction():
        hold = await place(conn, team)
        await calls.open_sync(conn, hold_id=hold.id, team_id=team.team_id, model=model, price=price)
        settled = await holds.settle(conn, hold_id=hold.id, actual=cost(price, prompt, completion))
        await calls.finish_sync(
            conn, hold_id=hold.id, report=CallReport(CallState.REPORTED, price, prompt, completion),
            booked=settled.charged,
        )
    await pin(conn, at)
    if billed is not None:
        bill(billed, prompt, completion, model=model, hour=at.replace(minute=0))


async def lost_job(conn, pool, team) -> None:
    from llmgw.jobs import queue

    j, _ = await enqueue(conn, team)
    await queue.lease(conn, worker="w", lease_s=30)
    await expire_lease(conn, j.id)
    assert await sweeper.reclaim_once(pool, base_s=3600, cap_s=3600) == 1
    await pin(conn)


async def spend(conn, org) -> int:
    return await accounts.balance(conn, org.provider_spend)


async def corrections(conn) -> list[int]:
    return [r["amount"] for r in await conn.fetch(
        """
        SELECT e.amount FROM postings p JOIN entries e ON e.posting_id = p.id
          JOIN accounts a ON a.id = e.account_id AND a.kind = 'provider_spend'
         WHERE p.kind = 'correction' ORDER BY p.id
        """
    )]


# --- arithmetic ------------------------------------------------------------------


def test_diff_covers_every_source_and_values_the_rest_at_the_residual_price():
    p = Price(2, 10)
    export = {("a", H): Usage(3, 100, 10), ("b", H): Usage(1, 5, 0)}
    books = {("a", H): Books(calls=2, booked=150, input=90, output=12, cost=210), ("c", H): Books(calls=1, booked=7)}
    prior = {("a", H): 20, ("d", H): -4}
    lines = {x.model: x for x in reconcile.diff(export, books, prior, {(m, H): p for m in "abcd"})}
    assert lines["a"].export_cost == 210 + 10 * 2 - 2 * 10
    assert lines["a"].drift == 210 - 150 - 20
    assert (lines["b"].drift, lines["c"].drift, lines["d"].drift) == (10, -7, 4)


def test_no_export_costs_nothing_whatever_the_prices():
    line = reconcile.Line("m", H, Usage(), Books(calls=1, booked=9, input=3, output=1, cost=9), 0, Price(50, 50))
    assert line.export_cost == 0 and line.drift == -9


def test_window_defaults_to_72_whole_hours_behind_the_lag():
    now = H + timedelta(minutes=30)
    assert reconcile.window(None, None, lag_s=7200, now=now) == (H - 74 * HOUR, H - 2 * HOUR)
    assert reconcile.window("2026-01-05T06:00", "2026-01-05T08:00", lag_s=7200, now=now) == (H - 4 * HOUR, H - 2 * HOUR)
    for start, end in (("2026-01-05T06:30", None), (None, "2026-01-05T09:00"), ("2026-01-05T08:00", "2026-01-05T08:00")):
        with pytest.raises(Refused):
            reconcile.window(start, end, lag_s=7200, now=now)


# --- real traffic ------------------------------------------------------------------


async def test_clean_traffic_has_no_drift(conn, database_url, pool, mock, funded, org, team, reconcile_):  # noqa: F811
    async with gateway_env(database_url, pool, mock.url, funded) as env:
        for fields in ({}, {"tokens": 5}, {"status": 429}, {"status": 500}):
            await chat(env.client, body(**fields))
        await wait_closed(conn)
    async with worker_env(database_url, pool, mock.url) as w:
        await enqueue(conn, team, request=job_body(mock={"tokens": 7}))
        assert await w.run_one() == Outcome.SUCCEEDED
    await pin(conn)
    report = await reconcile_()
    assert report.drift == 0 and report.notes == [] and report.exit_code == 0
    [line] = report.lines
    assert line.books.calls == 5 and line.export.requests == 3 and line.export_cost == await spend(conn, org) > 0


async def test_drift_is_exact_and_applying_it_settles_it(
    conn, database_url, pool, mock, funded, org, team, reconcile_  # noqa: F811
):
    async with gateway_env(database_url, pool, mock.url, funded) as env:
        await chat(env.client, body())
        await chat(env.client, body(cut_after=5))  # booked on the prompt over-estimate
        await chat(env.client, body(prompt_tokens=5_000))  # above its hold: the rest is uncovered
        await wait_closed(conn)

        async def die(call):
            raise RuntimeError("gateway died before the close committed")

        env.gw.before_close = die
        await chat(env.client, body())
        async with asyncio.timeout(5):
            while env.gw.inflight or env.gw.closing:
                await asyncio.sleep(0.01)
    await conn.execute("UPDATE holds SET expires_at = now() WHERE state = 'held'")
    assert await sweeper.sweep_once(pool) == 1

    async with worker_env(database_url, pool, mock.url) as w:
        j, _ = await enqueue(conn, team, request=job_body(mock={"tokens": 6}))

        async def crash(a):
            w.before_finish = None
            raise RuntimeError("worker died before the finish committed")

        w.before_finish = crash
        assert await w.run_one() == Outcome.LOST
        await expire_lease(conn, j.id)
        assert await sweeper.reclaim_once(pool, base_s=0, cap_s=0) == 1
        assert await w.run_one() == Outcome.SUCCEEDED
    await pin(conn)

    [b] = mock.state.billed.values()
    billed = cost(PRICE, b.input, b.output)
    booked = await spend(conn, org)
    available, held = await accounts.balance(conn, team.available), await accounts.balance(conn, team.held)

    report = await reconcile_()
    assert report.drift == billed - booked > 0 and report.exit_code == 1
    assert (report.lines[0].books.estimated, report.lines[0].books.unknown) == (1, 2)
    assert await spend(conn, org) == booked  # a report posts nothing

    applied = await reconcile_(**ANY)
    assert applied.applied and applied.exit_code == 0
    assert await spend(conn, org) == billed and await corrections(conn) == [billed - booked]
    assert (await accounts.balance(conn, team.available), await accounts.balance(conn, team.held)) == (available, held)

    again = await reconcile_(apply=True)
    assert again.drift == 0 and await corrections(conn) == [billed - booked]
    assert await check_ledger(conn) == []


# --- converging --------------------------------------------------------------------


async def test_late_export_data_posts_only_the_difference(conn, mock, org, team, reconcile_):
    await call(conn, team, 1_000, 100)
    await call(conn, team, 1_000, 100, at=AT - HOUR, billed=mock)
    bill(mock, 400, 40)  # the export is still filling in
    await reconcile_(**ANY)
    assert await spend(conn, org) == cost(PRICE, 1_400, 140)
    bill(mock, 600, 60)
    await reconcile_(H - 2 * HOUR, H + HOUR, **ANY)  # an overlapping window
    assert await spend(conn, org) == cost(PRICE, 2_000, 200)
    assert await corrections(conn) == [-cost(PRICE, 600, 60), cost(PRICE, 600, 60)]
    assert (await reconcile_(H - 5 * HOUR, H + HOUR)).drift == 0
    assert await check_ledger(conn) == []


async def test_vanished_export_row_reverses_its_correction(conn, mock, org, team, reconcile_):
    await call(conn, team, 1_000, 100, billed=mock)
    bill(mock, 500, 0, model="mock-large")  # usage we have no call for
    await reconcile_(**ANY)
    assert await corrections(conn) == [2_500]
    del mock.state.billed[int(H.timestamp()), "mock-large"]
    report = await reconcile_(**ANY)
    assert {x.model: x.correction for x in report.lines} == {SMALL: 0, "mock-large": -2_500}
    assert await corrections(conn) == [2_500, -2_500]
    assert await spend(conn, org) == cost(PRICE, 1_000, 100)
    assert await check_ledger(conn) == []


async def test_changed_alias_moves_the_correction(conn, mock, org, team, reconcile_):
    await call(conn, team, 1_000, 100, billed=mock)
    bill(mock, 100, 0, model="snapshot-1")
    await reconcile_(settings={"model_aliases": {"snapshot-1": "mock-large"}}, **ANY)
    assert await corrections(conn) == [500]
    await reconcile_(settings={"model_aliases": {"snapshot-1": SMALL}}, **ANY)
    assert await corrections(conn) == [500, 100, -500]
    assert await spend(conn, org) == cost(PRICE, 1_100, 100)
    assert await check_ledger(conn) == []


async def test_price_change_between_runs_creates_no_drift(conn, pool, mock, org, team, reconcile_):
    # Only a lost attempt in the hour and no earlier call: nothing but the applied line knows the old price.
    await lost_job(conn, pool, team)
    bill(mock, 100, 10)
    await reconcile_(settings={"prices": {SMALL: Price(1, 4)}}, **ANY)
    assert await spend(conn, org) == 140
    again = await reconcile_(settings={"prices": {SMALL: Price(3, 9)}}, **ANY)
    assert again.drift == 0 and await corrections(conn) == [140]


async def test_mixed_price_hour_has_no_drift(conn, mock, org, team, reconcile_):
    await call(conn, team, 1_000, 100, price=Price(1, 4), billed=mock)
    await call(conn, team, 1_000, 100, price=Price(3, 9), at=AT + timedelta(minutes=5), billed=mock)
    assert (await reconcile_()).drift == 0
    assert (await reconcile_(apply=True)).drift == 0
    assert (await reconcile_()).drift == 0 and await corrections(conn) == []


async def test_residual_uses_the_nearest_earlier_price(conn, pool, mock, team, reconcile_):
    await call(conn, team, 10, 1, price=Price(1, 1), at=AT - 3 * HOUR)
    await call(conn, team, 10, 1, price=Price(7, 7), at=AT - 2 * HOUR)
    await lost_job(conn, pool, team)
    bill(mock, 10, 0)
    assert (await reconcile_()).drift == 70


async def test_offsetting_hours_post_nothing_but_stay_recorded(conn, mock, org, team, reconcile_):
    await call(conn, team, 1_000, 0, at=AT)
    bill(mock, 900, 0)
    bill(mock, 100, 0, hour=H + HOUR)  # the provider put the tail in the next hour
    report = await reconcile_(H, H + 2 * HOUR, apply=True)
    assert report.drift == 0 and [x.correction for x in report.lines] == [-100, 100]
    assert await corrections(conn) == [] and await spend(conn, org) == 1_000
    assert (await reconcile_(H, H + HOUR)).drift == 0  # one of the two hours alone still balances
    assert await check_ledger(conn) == []


# --- one at a time -----------------------------------------------------------------


async def test_second_run_is_refused_while_one_fetches(conn, mock, team, reconcile_):
    await call(conn, team, 1_000, 100, billed=mock)
    inner = []

    async def during_fetch(request: httpx.Request) -> httpx.Response:
        with pytest.raises(Refused, match="another reconciler") as exc:
            await reconcile_()
        inner.append(exc.value)
        async with httpx.AsyncClient() as real:
            r = await real.get(request.url)
        return httpx.Response(r.status_code, content=r.content)

    async with httpx.AsyncClient(transport=httpx.MockTransport(during_fetch)) as http:
        assert (await reconcile_(http=http)).drift == 0
    assert len(inner) == 1
    assert await conn.fetchval("SELECT count(*) FROM reconciliations") == 1
    await reconcile_()  # the lock went with its connection


# --- refusals ----------------------------------------------------------------------


async def refused(conn, reconcile_, match: str, *, report_too=False, start=H, end=H + HOUR, **kw) -> str:
    """--apply is refused and writes nothing; a plain report says why (or is refused too)."""
    before = await conn.fetchval("SELECT count(*) FROM postings")
    runs = await conn.fetchval("SELECT count(*) FROM reconciliations")
    with pytest.raises(Refused, match=match) as exc:
        await reconcile_(start, end, **{**ANY, **kw})
    assert await conn.fetchval("SELECT count(*) FROM postings") == before
    assert await conn.fetchval("SELECT count(*) FROM reconciliations") == runs
    kw.pop("apply", None)
    if report_too:
        with pytest.raises(Refused, match=match):
            await reconcile_(start, end, **kw)
    return str(exc.value)


async def noted(reconcile_, start=H, end=H + HOUR, **kw) -> list[str]:
    report = await reconcile_(start, end, **kw)
    assert report.exit_code == 1
    return report.notes


async def test_refuses_when_another_org_shares_the_key(conn, mock, team, reconcile_):
    await call(conn, team, 1_000, 100, billed=mock)
    async with conn.transaction():
        other = await accounts.create_org(conn, "other")
        await conn.execute("UPDATE provider_calls SET org_id = $1", other.org_id)
    await refused(conn, reconcile_, "other org", report_too=True)


async def test_refuses_an_unknown_org(conn, mock, reconcile_):
    with pytest.raises(Refused, match="no org 999"):
        await reconcile_(org_id=999)


async def test_refuses_while_a_call_is_open(conn, mock, team, reconcile_):
    async with conn.transaction():
        hold = await place(conn, team)
        await calls.open_sync(conn, hold_id=hold.id, team_id=team.team_id, model=SMALL, price=PRICE)
    await conn.execute("UPDATE provider_calls SET sent_at = $1", AT)
    await conn.execute("UPDATE holds SET created_at = $1", AT)
    await refused(conn, reconcile_, "still open")
    assert any("still open" in n for n in await noted(reconcile_))


async def test_refuses_holds_without_a_call_and_says_where_to_start(conn, mock, team, reconcile_):
    async with conn.transaction():
        hold = await place(conn, team)
        await holds.settle(conn, hold_id=hold.id, actual=5)
    await pin(conn)
    message = await refused(conn, reconcile_, "not recorded completely", end=H + 3 * HOUR)
    assert (H + HOUR).isoformat() in message
    assert (await reconcile_(H + HOUR, H + 3 * HOUR, apply=True)).drift == 0


async def attempt_without_call(conn, team, *, outcome, cost_, finished_at):
    j, _ = await enqueue(conn, team)
    posting = None
    if cost_ and outcome != "succeeded":
        async with conn.transaction():
            posting = (await losses.post_retry_loss(
                conn, team_id=team.team_id, job_id=j.id, attempt=1, amount=cost_, flagged=True)).id
    await conn.execute(
        "INSERT INTO job_attempts (job_id, attempt, outcome, cost, retry_loss_posting_id, finished_at)"
        " VALUES ($1, 1, $2, $3, $4, $5)", j.id, outcome, cost_, posting, finished_at,
    )
    return j


async def test_refuses_attempts_without_a_call_even_just_after_the_window(conn, mock, team, reconcile_):
    after = H + HOUR + timedelta(seconds=30)  # hold_ttl_s is 60 here
    await attempt_without_call(conn, team, outcome="retryable", cost_=40, finished_at=after)
    await refused(conn, reconcile_, "not recorded completely")
    await conn.execute("UPDATE job_attempts SET finished_at = $1", H + HOUR + timedelta(seconds=90))
    assert (await reconcile_(apply=True)).drift == 0


async def test_attempts_that_cost_nothing_need_no_call(conn, mock, team, reconcile_):
    await attempt_without_call(conn, team, outcome="retryable", cost_=0, finished_at=AT)
    assert (await reconcile_(apply=True)).drift == 0


async def test_refuses_what_an_older_process_left_during_a_deploy(conn, pool, mock, team, reconcile_):
    async with conn.transaction():
        hold = await place(conn, team, expired=True)
        await calls.open_sync(conn, hold_id=hold.id, team_id=team.team_id, model=SMALL, price=PRICE)
        await holds.expire(conn, hold_id=hold.id)  # an older sweeper: no mark_unknown
    await conn.execute("UPDATE provider_calls SET sent_at = $1", AT)
    await conn.execute("UPDATE holds SET created_at = $1", AT)
    await refused(conn, reconcile_, "not recorded completely")
    async with conn.transaction():
        await calls.mark_unknown(conn, hold_id=hold.id)
    assert (await reconcile_(apply=True)).drift == 0

    await lost_job(conn, pool, team)
    await conn.execute("UPDATE job_attempts SET outcome = 'fenced', cost = 9")  # an older worker: call left unknown
    await refused(conn, reconcile_, "not recorded completely")


async def test_refuses_a_missing_hour_unless_allowed(conn, mock, org, team, reconcile_):
    await call(conn, team, 1_000, 100)
    await refused(conn, reconcile_, "no usage for 1 model-hour")
    assert any("no usage for" in n for n in await noted(reconcile_))
    await reconcile_(allow_missing_hours=True, **ANY)
    assert await spend(conn, org) == 0


async def test_a_call_crossing_the_hour_is_not_a_missing_hour(conn, mock, team, reconcile_):
    await call(conn, team, 1_000, 100, at=H + timedelta(minutes=59))
    await conn.execute("UPDATE provider_calls SET finished_at = $1", H + HOUR + timedelta(minutes=1))
    bill(mock, 1_000, 100, hour=H + HOUR)
    report = await reconcile_(H, H + 2 * HOUR, apply=True)
    assert report.drift == 0 and await corrections(conn) == []


async def test_refuses_a_model_without_a_price(conn, mock, team, reconcile_):
    await call(conn, team, 1_000, 100, billed=mock)
    bill(mock, 10, 1, model="gpt-unheard-of")
    await refused(conn, reconcile_, "no price for gpt-unheard-of")
    assert any("no price for" in n for n in await noted(reconcile_))


async def test_refuses_drift_above_the_limit(conn, mock, org, team, reconcile_):
    await call(conn, team, 1_000, 0, billed=mock)
    bill(mock, 51, 0)
    await refused(conn, reconcile_, "above --max-drift-pct 5", max_drift_pct=5)
    mock.state.billed[int(H.timestamp()), SMALL].input = 1_050
    await reconcile_(apply=True)
    assert await spend(conn, org) == 1_050


async def test_refuses_to_take_provider_spend_below_zero(conn, mock, org, team, reconcile_):
    """Most of the booked cost is an over-estimated failed attempt, in retry_loss."""
    await call(conn, team, 10, 0, billed=mock)
    j = await attempt_without_call(conn, team, outcome="retryable", cost_=1_000, finished_at=AT)
    async with conn.transaction():
        await calls.record_attempt(
            conn, job_id=j.id, attempt=1, team_id=team.team_id, hold_id=j.hold_id, model=SMALL, sent_at=AT,
            report=CallReport(CallState.ESTIMATED, PRICE, 1_000, 0), booked=1_000,
        )
    bill(mock, 100, 0)
    await refused(conn, reconcile_, "below zero")
    assert await spend(conn, org) == 10 and await check_ledger(conn) == []


async def test_positive_corrections_can_cover_negative_ones(conn, mock, org, team, reconcile_):
    await call(conn, team, 1_000, 0, model="mock-large", price=Price(1, 1))
    bill(mock, 2_000, 0, model="zz-more")
    j = await attempt_without_call(conn, team, outcome="retryable", cost_=1_500, finished_at=AT)
    async with conn.transaction():
        await calls.record_attempt(
            conn, job_id=j.id, attempt=1, team_id=team.team_id, hold_id=j.hold_id, model="mock-large", sent_at=AT,
            report=CallReport(CallState.ESTIMATED, Price(1, 1), 1_500, 0), booked=1_500,
        )
    settings = {"prices": {"zz-more": Price(1, 1)}}
    await reconcile_(settings=settings, allow_missing_hours=True, **ANY)
    assert await corrections(conn) == [2_000, -2_500] and await spend(conn, org) == 500


# --- the export --------------------------------------------------------------------


async def test_reads_every_page(conn, mock, team, reconcile_):
    start = H - timedelta(hours=400)
    for hour in (start, H - timedelta(hours=200), H):
        await call(conn, team, 1_000, 100, at=hour + timedelta(minutes=5), billed=mock)
    report = await reconcile_(start, H + HOUR)
    assert len(report.lines) == 3 and report.drift == 0


@pytest.mark.parametrize(
    ("response", "match"),
    [
        (httpx.Response(401), "answered 401"),
        (httpx.Response(200, json={"data": "nope"}), "expected shape"),
        (httpx.Response(200, json={"data": [], "has_more": True, "next_page": "p"}), "paging"),
        (httpx.Response(200, json={"has_more": False, "data": [{"start_time": int(H.timestamp()), "results": [
            {"model": None, "input_tokens": 1, "output_tokens": 1, "num_model_requests": 1}]}]}), "expected shape"),
    ],
)
async def test_bad_exports_are_refused(conn, mock, reconcile_, response, match):
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _: response)) as http:
        with pytest.raises(Refused, match=match):
            await reconcile_(http=http)
    assert await conn.fetchval("SELECT count(*) FROM reconciliations") == 0


async def test_export_request_carries_the_key_and_projects(conn, mock, reconcile_):
    seen = []

    def answer(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"data": [], "has_more": False, "next_page": None})

    settings = {"usage_url": "https://usage.example/", "usage_api_key": "k", "usage_project_ids": ("p1", "p2")}
    async with httpx.AsyncClient(transport=httpx.MockTransport(answer)) as http:
        await reconcile_(settings=settings, http=http)
    [r] = seen
    assert r.url.host == "usage.example" and r.url.path == reconcile.USAGE_PATH
    assert r.headers["authorization"] == "Bearer k"
    q = r.url.params
    assert q.get_list("project_ids") == ["p1", "p2"] and q["group_by"] == "model" and q["bucket_width"] == "1h"
    assert (int(q["start_time"]), int(q["end_time"])) == (H.timestamp(), (H + HOUR).timestamp())


# --- what the rest of the system sees ------------------------------------------------


async def test_gauges_follow_the_last_run(conn, pool, mock, team, reconcile_):
    await stats.collect(pool)
    assert metric("llmgw_reconcile_last_run_timestamp_seconds") == 0
    await call(conn, team, 1_000, 0, billed=mock)
    bill(mock, 30, 0)
    await reconcile_()
    await stats.collect(pool)
    assert metric("llmgw_reconcile_drift_microcredits") == 30
    assert metric("llmgw_reconcile_export_cost_microcredits") == 1_030
    assert metric("llmgw_reconcile_last_run_timestamp_seconds") > 0
    await reconcile_(apply=True)
    await stats.collect(pool)
    assert metric("llmgw_reconcile_drift_microcredits") == 0


async def test_check_ledger_compares_corrections_with_their_lines(conn, mock, org, team, reconcile_):
    from llmgw.ledger.corrections import post_correction

    async with conn.transaction():
        p = await post_correction(conn, org_id=org.org_id, run_id=99, model=SMALL, amount=5)
    assert f"correction posting {p.id} moved 5, but its lines sum to 0" in await check_ledger(conn)
