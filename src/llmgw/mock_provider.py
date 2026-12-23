"""Deterministic OpenAI-compatible provider for tests, CI and load tests.

POST /v1/chat/completions. Output is `tok0 tok1 ...`, one token per chunk.
Behaviour is chosen per request by a `mock` object in the body, which the
gateway forwards untouched:

    tokens         output tokens to generate (default 16), capped by max_tokens
    delay_ms       sleep before each token
    status         reply with this HTTP error instead (429 adds Retry-After)
    retry_after    seconds in that Retry-After (default 1)
    cut_after      drop the connection after this many tokens, before usage
    no_usage       finish normally but leave out the usage chunk
    prompt_tokens  report this prompt count instead of the mock's own count
    key, script    per-attempt behaviour for a body that is re-sent unchanged
                   (job retries): the i-th request carrying `key` merges
                   script[min(i, len - 1)] over the fields above

    type           the job type a scenario samples output length from

Scenarios (`create_app(scenario=)`, or LLMGW_MOCK_SCENARIO for `llmgw
mock-provider`): seeded output lengths per job type, latency, limits, fault
rates and timed events; see `llmgw.mock_scenario`. Explicit `mock` fields
above override what the scenario would do. Events fire on the app's clock
(`create_app(clock=)`, default time.monotonic), checked at each request.

Admin: `POST /mock/config` {"limits": {"tpm", "rpm"}, "faults": {...}} changes
limits or fault rates now; `GET /mock/stats` returns the counters below.

Provider limits (off unless set): `create_app(tpm=, rpm=)`, a scenario's
`limits`, or LLMGW_MOCK_TPM / LLMGW_MOCK_RPM (which win over the scenario) for
`llmgw mock-provider`. Fixed 60 s windows.
RPM counts each admitted request; TPM counts prompt + completion tokens when a
stream ends, which is what the gateway refunds against. A request arriving
when the window's RPM is used up, or its counted tokens already reach TPM, gets
429 with `retry-after` = seconds to the window's end.

Usage export: `GET /v1/organization/usage/completions` answers like OpenAI's
(hourly buckets grouped by model, paged). It bills what the TPM limit counts,
in the hour the call ended on `create_app(wall=)`: cut, disconnected and
missing-usage streams included, errors not.

The mock's tokenizer: ceil(chars / 4) per message plus 3, plus 3 per request.
The gateway's estimate (llmgw.pricing) is built to stay at or above it.

`app.state.mock` records requests, finished streams and client disconnects
so tests can assert what the provider saw.
"""

import asyncio
import math
import time
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import asdict, dataclass, field
from typing import Any

import orjson
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.routing import Route

from llmgw import mock_scenario
from llmgw.mock_scenario import Scenario

DEFAULT_TOKENS = 16


class MockCut(Exception):
    """Raised mid-stream to make the server drop the connection."""


@dataclass
class Billed:
    requests: int = 0
    input: int = 0
    output: int = 0


@dataclass
class MockState:
    requests: list[dict[str, Any]] = field(default_factory=list)
    completed: int = 0
    cut: int = 0
    disconnected: int = 0
    rate_limited: int = 0  # 429s from the mock's own TPM/RPM limits
    script_calls: dict[str, int] = field(default_factory=dict)  # requests seen per `mock.key`
    sent_chunks: int = 0  # content chunks sent, all streams; lets tests wait for a stream in progress
    tokens_served: int = 0  # prompt + completion tokens counted against the TPM window
    faulted: int = 0  # requests a scenario turned into an error, a drop or missing usage
    events_applied: int = 0
    body_calls: dict[str, int] = field(default_factory=dict)  # requests seen per body (scenario draws)
    billed: dict[tuple[int, str], "Billed"] = field(default_factory=dict)  # (hour's epoch seconds, model)


@dataclass
class _Window:
    """Fixed-window TPM/RPM counters, like a provider's per-minute limits."""

    tpm: int | None
    rpm: int | None
    window_s: float
    clock: Callable[[], float] = time.monotonic
    start: float = 0.0
    requests: int = 0
    tokens: int = 0

    def _roll(self) -> float:
        now = self.clock()
        if now - self.start >= self.window_s:
            self.start, self.requests, self.tokens = now, 0, 0
        return now

    def admit(self) -> float | None:
        """Count a request; return seconds until the window resets if it's refused."""
        now = self._roll()
        if (self.rpm is not None and self.requests >= self.rpm) or (
            self.tpm is not None and self.tokens >= self.tpm
        ):
            return self.start + self.window_s - now
        self.requests += 1
        return None

    def used(self, tokens: int) -> None:
        self._roll()
        self.tokens += tokens


def count_prompt_tokens(messages: list[dict[str, Any]]) -> int:
    total = 3
    for m in messages:
        content = m.get("content") or ""
        chars = len(content) if isinstance(content, str) else len(orjson.dumps(content))
        total += 3 + math.ceil(chars / 4)
    return total


def _sse(obj: object) -> bytes:
    return b"data: " + orjson.dumps(obj) + b"\n\n"


def create_app(
    *, tpm: int | None = None, rpm: int | None = None, window_s: float | None = None,
    scenario: Scenario | None = None, clock: Callable[[], float] = time.monotonic,
    wall: Callable[[], float] = time.time,
) -> Starlette:
    state = MockState()
    if scenario is not None:
        tpm = tpm if tpm is not None else scenario.tpm
        rpm = rpm if rpm is not None else scenario.rpm
        window_s = window_s if window_s is not None else scenario.window_s
    window = _Window(tpm, rpm, window_s if window_s is not None else 60.0, clock)
    faults = dict(scenario.faults) if scenario is not None else {}
    pending = list(scenario.events) if scenario is not None else []
    started = clock()

    def bill(model: str, prompt: int, completion: int) -> None:
        window.used(prompt + completion)
        state.tokens_served += prompt + completion
        hour = state.billed.setdefault((int(wall()) // 3600 * 3600, model), Billed())
        hour.requests += 1
        hour.input += prompt
        hour.output += completion

    def apply(changes: dict[str, Any]) -> None:
        for k, v in changes.items():
            group, name = k.split(".", 1)
            if group == "limits":
                setattr(window, name, None if v is None else int(v))
            else:
                faults[name] = float(v)

    def apply_due_events() -> None:
        elapsed = clock() - started
        while pending and pending[0].at_s <= elapsed:
            apply(pending.pop(0).set)
            state.events_applied += 1

    def scenario_fields(body: dict[str, Any]) -> dict[str, Any]:
        """What the scenario does with this body, as `mock` fields (explicit ones override)."""
        digest = mock_scenario.body_digest(body).hex()
        n = state.body_calls.get(digest, 0)
        state.body_calls[digest] = n + 1
        plan = mock_scenario.plan(scenario, body, n, faults)
        out: dict[str, Any] = {"tokens": plan.tokens, "_ttft_s": plan.ttft_s, "_per_token_s": plan.per_token_s}
        if plan.fault is not None:
            state.faulted += 1
        if plan.fault == "error":
            out["status"] = 503
        elif plan.fault == "drop":
            out["cut_after"] = plan.cut_after
        elif plan.fault == "missing_usage":
            out["no_usage"] = True
        return out

    async def chat(request: Request) -> Response:
        body = await request.json()
        state.requests.append(body)
        apply_due_events()
        sc: dict[str, Any] = body.get("mock") or {}
        if (key := sc.get("key")) is not None and sc.get("script"):
            i = state.script_calls.get(key, 0)
            state.script_calls[key] = i + 1
            sc = {**sc, **sc["script"][min(i, len(sc["script"]) - 1)]}
        if scenario is not None:
            explicit = sc
            sc = {**scenario_fields(body), **explicit}
            if "delay_ms" in explicit:
                sc.pop("_ttft_s", None)
                sc.pop("_per_token_s", None)

        if (wait := window.admit()) is not None:
            state.rate_limited += 1
            return JSONResponse(
                {"error": {"message": "mock rate limit", "type": "rate_limit"}},
                status_code=429, headers={"retry-after": str(max(1, math.ceil(wait)))},
            )

        if status := sc.get("status"):
            headers = {"retry-after": str(sc.get("retry_after", 1))} if status == 429 else None
            return JSONResponse(
                {"error": {"message": f"mock error {status}", "type": "mock"}},
                status_code=status, headers=headers,
            )

        model = body.get("model", "mock")
        cap = body.get("max_completion_tokens") or body.get("max_tokens")
        wanted = sc.get("tokens", DEFAULT_TOKENS)
        n = wanted if cap is None else min(wanted, cap)
        finish = "length" if cap is not None and wanted > cap else "stop"
        prompt = sc.get("prompt_tokens") or count_prompt_tokens(body.get("messages", []))
        usage = {"prompt_tokens": prompt, "completion_tokens": n, "total_tokens": prompt + n}
        cid = f"chatcmpl-mock-{uuid.uuid4().hex[:12]}"
        created = int(time.time())
        delay = sc.get("delay_ms", 0) / 1000
        ttft = sc.get("_ttft_s", 0.0)
        per_token: tuple[float, ...] = sc.get("_per_token_s", ())
        cut_after = sc.get("cut_after")

        if not body.get("stream"):
            bill(model, prompt, n)
            text = "".join(f"tok{i} " for i in range(n))
            return JSONResponse({
                "id": cid, "object": "chat.completion", "created": created, "model": model,
                "choices": [{"index": 0, "finish_reason": finish,
                             "message": {"role": "assistant", "content": text}}],
                "usage": usage,
            })

        include_usage = bool((body.get("stream_options") or {}).get("include_usage"))

        def chunk(delta: dict[str, Any], finish_reason: str | None = None) -> bytes:
            return _sse({
                "id": cid, "object": "chat.completion.chunk", "created": created, "model": model,
                "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}],
            })

        async def events() -> AsyncIterator[bytes]:
            sent = 0
            try:
                if ttft:
                    await asyncio.sleep(ttft)
                yield chunk({"role": "assistant", "content": ""})
                for i in range(n):
                    if cut_after is not None and i >= cut_after:
                        state.cut += 1
                        raise MockCut(f"cut after {cut_after} tokens")
                    if delay:
                        await asyncio.sleep(delay)
                    elif i < len(per_token) and per_token[i] > 0:
                        await asyncio.sleep(per_token[i])
                    yield chunk({"content": f"tok{i} "})
                    sent += 1
                    state.sent_chunks += 1
                yield chunk({}, finish)
                if include_usage and not sc.get("no_usage"):
                    yield _sse({
                        "id": cid, "object": "chat.completion.chunk", "created": created,
                        "model": model, "choices": [], "usage": usage,
                    })
                yield b"data: [DONE]\n\n"
                state.completed += 1
            except asyncio.CancelledError:
                state.disconnected += 1
                raise
            finally:
                bill(model, prompt, sent)

        return StreamingResponse(events(), media_type="text/event-stream")

    async def config(request: Request) -> Response:
        raw = await request.json()
        changes: dict[str, Any] = {}
        for k, v in (raw.get("limits") or {}).items():
            if k not in ("tpm", "rpm") or (v is not None and int(v) <= 0):
                return JSONResponse({"error": f"bad limit {k}={v!r}"}, status_code=400)
            changes[f"limits.{k}"] = v
        for k, v in (raw.get("faults") or {}).items():
            if k not in ("error_rate", "drop_stream_rate", "missing_usage_rate") or not 0 <= float(v) <= 1:
                return JSONResponse({"error": f"bad fault {k}={v!r}"}, status_code=400)
            changes[f"faults.{k}"] = v
        apply(changes)
        return JSONResponse({"tpm": window.tpm, "rpm": window.rpm, "faults": faults})

    async def stats(request: Request) -> Response:
        out = {k: v for k, v in asdict(state).items() if k not in ("requests", "script_calls", "body_calls", "billed")}
        out.update(requests=len(state.requests), tpm=window.tpm, rpm=window.rpm, faults=faults)
        return JSONResponse(out)

    async def usage_export(request: Request) -> Response:
        q = request.query_params
        try:
            start, end = int(q["start_time"]), int(q.get("end_time") or wall())
            limit = int(q.get("limit", 24))
            first = int(q["page"].removeprefix("page_")) if "page" in q else start // 3600 * 3600
        except (KeyError, ValueError):
            return JSONResponse({"error": {"message": "bad start_time, end_time, limit or page"}}, status_code=400)
        if q.get("bucket_width") != "1h" or q.getlist("group_by") != ["model"] or not 1 <= limit <= 168:
            return JSONResponse(
                {"error": {"message": "the mock serves bucket_width=1h, group_by=model, limit 1-168"}}, status_code=400
            )
        hours = range(first, end, 3600)
        data = [{
            "object": "bucket", "start_time": hour, "end_time": hour + 3600,
            "results": [{
                "object": "organization.usage.completions.result",
                "input_tokens": b.input, "output_tokens": b.output, "input_cached_tokens": 0,
                "input_audio_tokens": 0, "output_audio_tokens": 0, "num_model_requests": b.requests,
                "project_id": None, "user_id": None, "api_key_id": None, "model": model, "batch": None,
            } for (h, model), b in sorted(state.billed.items()) if h == hour],
        } for hour in hours[:limit]]
        more = len(hours) > limit
        return JSONResponse({
            "object": "page", "data": data, "has_more": more, "next_page": f"page_{hours[limit]}" if more else None,
        })

    app = Starlette(routes=[
        Route("/v1/organization/usage/completions", usage_export, methods=["GET"]),
        Route("/v1/chat/completions", chat, methods=["POST"]),
        Route("/mock/config", config, methods=["POST"]),
        Route("/mock/stats", stats, methods=["GET"]),
    ])
    app.state.mock = state
    return app
