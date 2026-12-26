"""Synchronous path: authenticate, hold, stream through, settle.

POST /v1/chat/completions (OpenAI-compatible, `stream: true` only for now).
The job routes (POST /v1/jobs, GET /v1/jobs/{id}) live in `gateway/jobs.py`.

Every hold placed here is closed exactly once, on every exit path:

- release: the call never reached the provider (connect failure) or the
  provider refused it with an error status. Providers don't bill those.
- settle on reported usage: the stream finished with a usage block.
- settle on an estimate, flagged: anything else after the request was sent
  (client disconnect, upstream cut, timeout, no usage block). The estimate is
  the hold's prompt estimate plus the output counted so far; reconciliation
  corrects flagged postings later.

The close runs in `finally` under `anyio.CancelScope(shield=True)` with a
timeout inside it. The provider call's row (`llmgw.calls`) is written with the
hold and finished with its close. Cancellation in anyio is level-triggered: without the
shield, the first await in the settle would be cancelled too. If the process
dies before the close commits, the hold-expiry sweeper refunds the hold.

The endpoint is a raw ASGI app rather than a StreamingResponse so that it
owns disconnect handling: a watcher task reads `receive()` and cancels the
stream when the client leaves, whatever ASGI spec version the server speaks.
Nothing network-shaped runs inside a ledger transaction.

Rate limits (when `LLMGW_REDIS_URL` is set) run after validation and before
the hold, so a refused request never touches the ledger. The TPM buckets are
charged the same worst case that sizes the hold; once the call is over, the
close task refunds the unused tokens. The refund follows what happened
upstream (tokens the provider used), not whether the ledger write succeeded,
and runs only if the acquire actually debited Redis.
"""

import asyncio
import contextlib
import math
import time
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import anyio
import asyncpg
import httpx
import structlog
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.requests import Request
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from starlette.types import Receive, Scope, Send

from llmgw import auth, calls, jsonio, looplag, metrics
from llmgw.calls import CallReport, CallState
from llmgw.config import Settings
from llmgw.db import create_pool, transaction
from llmgw.gateway import jobs
from llmgw.gateway.meter import StreamMeter
from llmgw.ledger import holds
from llmgw.ledger.errors import InsufficientCredits
from llmgw.gateway.request import Refusal, parse_chat
from llmgw.pricing import Price, cost, estimate_output_tokens
from llmgw.ratelimit import RateLimiter, parse_retry_after

log = structlog.get_logger("llmgw.gateway")

CLOSE_ATTEMPTS = 3


def _set_event() -> asyncio.Event:
    e = asyncio.Event()
    e.set()
    return e


@dataclass
class Gateway:
    settings: Settings
    pool: asyncpg.Pool | None = None
    http: httpx.AsyncClient | None = None
    limiter: RateLimiter | None = None
    inflight: int = 0
    # Test hook: awaited inside the shielded close, before the ledger write.
    before_close: Any = None
    # Hold closes still running; shutdown waits for them before closing the pool.
    closing: set[asyncio.Future[None]] = field(default_factory=set)
    # Set while no chat request is in flight. Shutdown waits for it before the
    # drain: uvicorn cancels request tasks without awaiting them, and a
    # cancelled request only creates its close task once it has unwound.
    idle: asyncio.Event = field(default_factory=_set_event)


@dataclass
class _Call:
    """What the close needs to know about one request."""

    hold_id: int
    request_id: str
    team_id: int
    model: str
    price: Price
    prompt_estimate: int
    reserved_tokens: int  # charged to the TPM buckets at admission
    debited: bool  # the rate-limit acquire debited Redis, so a refund is owed
    meter: StreamMeter = field(default_factory=StreamMeter)
    sent_upstream: bool = False
    refused: bool = False  # connect failure or upstream error status: release
    client_gone: bool = False
    started: bool = False  # response headers sent to the client
    finished: bool = False
    arrived: float = 0.0  # perf_counter at request arrival, for the admission histogram


def _error_body(message: str, code: str) -> bytes:
    return jsonio.dumps({"error": {"message": message, "type": "llmgw", "code": code}})


async def _send_json(send: Send, status: int, body: bytes, headers: dict[str, str] | None = None) -> None:
    raw_headers = [(b"content-type", b"application/json"), (b"content-length", str(len(body)).encode())]
    raw_headers += [(k.encode(), v.encode()) for k, v in (headers or {}).items()]
    await send({"type": "http.response.start", "status": status, "headers": raw_headers})
    await send({"type": "http.response.body", "body": body})


async def _send_error(send: Send, status: int, message: str, code: str, headers: dict[str, str] | None = None) -> None:
    await _send_json(send, status, _error_body(message, code), headers)


async def _refuse(send: Send, status: int, message: str, code: str, headers: dict[str, str] | None = None) -> None:
    """An error before any hold: counted by code."""
    metrics.REFUSALS.labels(code).inc()
    await _send_error(send, status, message, code, headers)


class ChatCompletions:
    def __init__(self, gw: Gateway) -> None:
        self.gw = gw

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        gw, settings = self.gw, self.gw.settings
        arrived = time.perf_counter()
        request = Request(scope, receive)

        key = request.headers.get("authorization", "").removeprefix("Bearer ").strip()
        team_id = await auth.team_for_key(gw.pool, key) if key else None
        if team_id is None:
            return await _refuse(send, 401, "invalid API key", "invalid_api_key")

        parsed = parse_chat(await request.body(), settings, stream=True)
        if isinstance(parsed, Refusal):
            return await _refuse(send, parsed.status, parsed.message, parsed.code)
        body, model, price = parsed.body, parsed.model, parsed.price
        cap_field, max_tokens = parsed.cap_field, parsed.max_tokens

        if gw.inflight >= settings.max_inflight:
            return await _refuse(send, 429, "gateway at capacity", "capacity", {"retry-after": "1"})

        gw.inflight += 1
        gw.idle.clear()
        metrics.INFLIGHT.inc()
        try:
            prompt_estimate = parsed.prompt_estimate
            reserved_tokens = parsed.reserved_tokens
            debited = False
            # Built before the hold: nothing that can fail on the client's input runs after it.
            upstream_body = jsonio.dumps({
                **body,
                cap_field: max_tokens,
                "stream": True,
                "stream_options": {**(body.get("stream_options") or {}), "include_usage": True},
            })
            if gw.limiter is not None:
                if gw.limiter.oversized(team_id, model, reserved_tokens):
                    return await _refuse(
                        send, 400,
                        f"request needs up to {reserved_tokens} tokens, more than a rate-limit bucket holds",
                        "request_exceeds_rate_limit",
                    )
                decision = await gw.limiter.acquire(team_id, model, reserved_tokens)
                if not decision.allowed:
                    provider = "model" in decision.blocked
                    retry = str(max(1, math.ceil(decision.wait_ms / 1000)))
                    return await _refuse(
                        send, 429,
                        "provider budget exhausted" if provider else "team rate limit exceeded",
                        "provider_budget_exhausted" if provider else "team_rate_limited",
                        {"retry-after": retry},
                    )
                debited = decision.debited

            amount = max(1, cost(price, prompt_estimate, max_tokens))
            request_id = uuid.uuid4().hex
            try:
                async with transaction(gw.pool) as conn:
                    hold = await holds.place_hold(
                        conn,
                        team_id=team_id,
                        amount=amount,
                        expires_at=datetime.now(UTC) + timedelta(seconds=settings.hold_ttl_s),
                        request_id=request_id,
                    )
                    await calls.open_sync(conn, hold_id=hold.id, team_id=team_id, model=model, price=price)
            except InsufficientCredits:
                await self._refund_tokens(team_id, model, reserved_tokens, debited)
                return await _refuse(
                    send, 402, f"insufficient credits: this request holds {amount}", "insufficient_credits"
                )
            except BaseException:
                # No hold, so no close task to refund later: give the tokens back now.
                await self._refund_tokens(team_id, model, reserved_tokens, debited)
                raise

            call = _Call(hold.id, request_id, team_id, model, price, prompt_estimate, reserved_tokens, debited)
            call.arrived = arrived
            # Bound for the stream and the close: the close task copies this context.
            with structlog.contextvars.bound_contextvars(request_id=request_id, team_id=team_id):
                try:
                    await self._proxy(call, upstream_body, receive, send)
                finally:
                    # Its own task, so even repeated Task.cancel() on this request
                    # can't stop the commit; the lifespan drains these on shutdown.
                    close = asyncio.ensure_future(self._close(call))
                    gw.closing.add(close)
                    close.add_done_callback(gw.closing.discard)
                    with anyio.CancelScope(shield=True):
                        await asyncio.shield(close)
        finally:
            gw.inflight -= 1
            metrics.INFLIGHT.dec()
            if gw.inflight == 0:
                gw.idle.set()

    async def _proxy(self, call: _Call, upstream_body: bytes, receive: Receive, send: Send) -> None:
        """Forward the request and stream the reply. Returns normally on cut-offs and disconnects."""
        async with anyio.create_task_group() as tg:
            tg.start_soon(self._watch_disconnect, receive, tg.cancel_scope, call)
            try:
                with anyio.fail_after(self.gw.settings.upstream_timeout_s):
                    await self._stream(call, upstream_body, send)
            except TimeoutError:
                metrics.UPSTREAM_ERRORS.labels("sync", "timeout").inc()
                log.warning("upstream_timeout", request_id=call.request_id)
                await self._end_stream(call, send, 504, "provider timed out", "upstream_timeout")
            except httpx.TransportError as e:
                # The request was sent, so the provider may bill it: settle on an estimate.
                metrics.UPSTREAM_ERRORS.labels("sync", "cut").inc()
                log.warning("upstream_cut", request_id=call.request_id, error=repr(e))
                await self._end_stream(call, send, 502, "provider connection failed", "upstream_error")
            tg.cancel_scope.cancel()

    async def _watch_disconnect(self, receive: Receive, scope: anyio.CancelScope, call: _Call) -> None:
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                if not call.finished:
                    call.client_gone = True
                    log.info("client_disconnected", request_id=call.request_id)
                scope.cancel()
                return

    async def _stream(self, call: _Call, upstream_body: bytes, send: Send) -> None:
        gw, settings = self.gw, self.gw.settings
        headers = {"content-type": "application/json", "accept-encoding": "identity"}
        if settings.upstream_api_key:
            headers["authorization"] = f"Bearer {settings.upstream_api_key}"
        req = gw.http.build_request(
            "POST", settings.upstream_url.rstrip("/") + "/v1/chat/completions",
            content=upstream_body, headers=headers,
        )
        metrics.ADMISSION.observe(time.perf_counter() - call.arrived)
        call.sent_upstream = True
        try:
            resp = await gw.http.send(req, stream=True)
        except (httpx.ConnectError, httpx.ConnectTimeout) as e:
            call.refused = True
            metrics.UPSTREAM_ERRORS.labels("sync", "unreachable").inc()
            log.warning("upstream_unreachable", request_id=call.request_id, error=repr(e))
            return await _send_error(send, 502, "provider unreachable", "upstream_unreachable")
        try:
            if resp.status_code != 200:
                call.refused = True
                detail = await resp.aread()
                metrics.UPSTREAM_ERRORS.labels("sync", _status_kind(resp.status_code)).inc()
                log.warning("upstream_error", request_id=call.request_id, status=resp.status_code)
                if resp.status_code == 429:
                    await self._provider_429(call.model, resp.headers.get("retry-after"))
                    retry = {"retry-after": resp.headers["retry-after"]} if "retry-after" in resp.headers else None
                    return await _send_error(send, 429, "provider rate limited", "upstream_rate_limited", retry)
                if 400 <= resp.status_code < 500:
                    return await _send_json(send, resp.status_code, detail)
                return await _send_error(send, 502, f"provider returned {resp.status_code}", "upstream_error")

            call.started = True
            await send({
                "type": "http.response.start",
                "status": 200,
                "headers": [
                    (b"content-type", b"text/event-stream"),
                    (b"cache-control", b"no-cache"),
                    (b"x-llmgw-request-id", call.request_id.encode()),
                ],
            })
            async for raw in resp.aiter_raw():
                call.meter.feed(raw)
                await send({"type": "http.response.body", "body": raw, "more_body": True})
            await self._end_stream(call, send)
        finally:
            with anyio.CancelScope(shield=True), anyio.move_on_after(1):
                await resp.aclose()

    async def _end_stream(
        self, call: _Call, send: Send, status: int = 502, message: str = "", code: str = ""
    ) -> None:
        """Finish the client response: end the stream, or send an error if it never started."""
        call.finished = True
        with contextlib.suppress(OSError):
            if call.started:
                await send({"type": "http.response.body", "body": b"", "more_body": False})
            else:
                await _send_error(send, status, message, code)

    async def _provider_429(self, model: str, retry_after: str | None) -> None:
        """Feed a provider 429 back to the model's budget (AIMD cut + pause). Never raises."""
        if self.gw.limiter is None:
            return
        with anyio.CancelScope(shield=True):
            cut = await self.gw.limiter.provider_429(model, parse_retry_after(retry_after))
        if cut is not None:
            metrics.PROVIDER_BACKOFFS.labels("sync", str(cut).lower()).inc()

    async def _refund_tokens(self, team_id: int, model: str, tokens: int, debited: bool) -> None:
        """Give unused tokens back to the TPM buckets. Best effort, shielded, never raises."""
        if not debited or tokens <= 0 or self.gw.limiter is None:
            return
        with anyio.CancelScope(shield=True):
            await self.gw.limiter.refund(team_id, model, tokens)

    async def _close(self, call: _Call) -> None:
        """Close the hold exactly once, then refund unused tokens. Runs shielded; never raises."""
        meter = call.meter
        if call.refused:
            op, actual, flagged = "release", 0, False
            used_tokens = 0
            report = CallReport(CallState.UNBILLED, call.price)
        elif meter.usage is not None:
            op, flagged = "settle", False
            actual = cost(call.price, meter.usage.prompt_tokens, meter.usage.completion_tokens)
            used_tokens = meter.usage.prompt_tokens + meter.usage.completion_tokens
            report = CallReport(
                CallState.REPORTED, call.price, meter.usage.prompt_tokens, meter.usage.completion_tokens
            )
        else:
            op, flagged = "settle", True
            output = estimate_output_tokens(meter.content_chunks, meter.content_chars)
            actual = cost(call.price, call.prompt_estimate, output)
            used_tokens = call.prompt_estimate + output if call.sent_upstream else 0
            report = CallReport(CallState.ESTIMATED, call.price, call.prompt_estimate, output)

        try:
            await self._close_hold(call, op, actual, flagged, report)
        finally:
            # Outside the close's timeout, with its own: tokens follow what the
            # provider used, whether or not the ledger write went through.
            await self._refund_tokens(
                call.team_id, call.model, max(0, call.reserved_tokens - used_tokens), call.debited
            )

    async def _close_hold(
        self, call: _Call, op: str, actual: int, flagged: bool, report: CallReport
    ) -> None:
        fields = dict(request_id=call.request_id, hold_id=call.hold_id, team_id=call.team_id,
                      op=op, actual=actual, flagged=flagged, client_gone=call.client_gone)
        try:
            with anyio.fail_after(self.gw.settings.settle_timeout_s):
                if self.gw.before_close is not None:
                    await self.gw.before_close(call)
                for attempt in range(1, CLOSE_ATTEMPTS + 1):
                    try:
                        async with transaction(self.gw.pool) as conn:
                            if op == "release":
                                await holds.release(conn, hold_id=call.hold_id)
                                booked = 0
                            else:
                                settled = await holds.settle(
                                    conn, hold_id=call.hold_id, actual=actual, flagged=flagged
                                )
                                booked = settled.charged
                            await calls.finish_sync(conn, hold_id=call.hold_id, report=report, booked=booked)
                        break
                    except (asyncpg.PostgresConnectionError, asyncpg.InterfaceError, OSError):
                        # Closes are idempotent by key, so a retry after an unknown outcome is safe.
                        if attempt == CLOSE_ATTEMPTS:
                            raise
                        await asyncio.sleep(0.05 * attempt)
            metrics.HOLD_CLOSES.labels("sync", op, str(flagged).lower()).inc()
            log.info("hold_closed", **fields)
        except Exception:
            # Left open: the sweeper expires it and reconciliation books the cost.
            metrics.HOLD_CLOSE_FAILURES.labels("sync").inc()
            log.exception("hold_close_failed", **fields)


def _status_kind(status: int) -> str:
    if status == 429:
        return "status_429"
    return "status_4xx" if 400 <= status < 500 else "status_5xx"


async def _healthz(request: Request) -> JSONResponse:
    return JSONResponse({"ok": True})


async def _readyz(request: Request) -> JSONResponse:
    """Ready when Postgres answers. Redis is reported but never fails readiness:
    the limiter fails open by design."""
    gw: Gateway = request.app.state.gateway
    body = {"db": "ok", "redis": "off"}
    try:
        async with asyncio.timeout(1):
            await gw.pool.fetchval("SELECT 1")
    except Exception:
        body["db"] = "down"
    if gw.limiter is not None:
        body["redis"] = "ok" if await gw.limiter.ping() else "down"
    return JSONResponse(body, status_code=200 if body["db"] == "ok" else 503)


async def _metrics(request: Request) -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


_ROUTES = {"/v1/chat/completions", "/v1/jobs", "/healthz", "/readyz", "/metrics"}


def _route(path: str) -> str:
    if path in _ROUTES:
        return path
    return "/v1/jobs/{id}" if path.startswith("/v1/jobs/") else "other"


class _CountResponses:
    """Counts responses by route template and status ("none" if nothing was sent)."""

    def __init__(self, app) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        status = "none"

        async def counting_send(message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = str(message["status"])
            await send(message)

        try:
            await self.app(scope, receive, counting_send)
        finally:
            metrics.HTTP_REQUESTS.labels(_route(scope["path"]), status).inc()


def create_app(
    settings: Settings,
    *,
    pool: asyncpg.Pool | None = None,
    http: httpx.AsyncClient | None = None,
    limiter: RateLimiter | None = None,
) -> Starlette:
    gw = Gateway(settings, pool=pool, http=http, limiter=limiter)

    @contextlib.asynccontextmanager
    async def lifespan(app: Starlette) -> AsyncIterator[None]:
        async with contextlib.AsyncExitStack() as stack:
            if gw.pool is None:
                gw.pool = await create_pool(settings)
                stack.push_async_callback(gw.pool.close)
            if gw.limiter is None and settings.redis_url:
                gw.limiter = RateLimiter.from_url(
                    settings.redis_url, settings.rate_limits, timeout_s=settings.redis_timeout_s
                )
                stack.push_async_callback(gw.limiter.aclose)
            lag = asyncio.create_task(looplag.monitor(settings.loop_lag_interval_s))
            stack.push_async_callback(looplag.stop, lag)
            if gw.http is None:
                gw.http = httpx.AsyncClient(
                    timeout=httpx.Timeout(settings.upstream_timeout_s, connect=settings.upstream_connect_timeout_s),
                    limits=httpx.Limits(max_connections=None, max_keepalive_connections=100),
                )
                stack.push_async_callback(gw.http.aclose)
            try:
                yield
            finally:
                # Requests uvicorn cancelled may not have reached their close yet.
                try:
                    async with asyncio.timeout(2 + settings.settle_timeout_s + settings.redis_timeout_s):
                        await gw.idle.wait()
                except TimeoutError:
                    log.warning("shutdown_requests_pending", inflight=gw.inflight)
                if gw.closing:
                    # A close is the ledger write plus a token refund, each with its own timeout.
                    await asyncio.wait(gw.closing, timeout=settings.settle_timeout_s + settings.redis_timeout_s + 1)

    app = Starlette(
        routes=[
            Route("/v1/chat/completions", ChatCompletions(gw), methods=["POST"]),
            Route("/v1/jobs", jobs.submit, methods=["POST"]),
            Route("/v1/jobs/{job_id:int}", jobs.get, methods=["GET"]),
            Route("/healthz", _healthz),
            Route("/readyz", _readyz),
            Route("/metrics", _metrics),
        ],
        lifespan=lifespan,
        middleware=[Middleware(_CountResponses)],
    )
    app.state.gateway = gw
    return app
