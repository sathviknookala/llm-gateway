"""The mock provider: its own TPM/RPM limits and per-key attempt scripts."""

import asyncio

import httpx
import orjson

from llmgw import mock_provider


def client(app) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://mock")


def body(tokens: int = 4) -> dict:
    return {"model": "mock-small", "stream": True, "messages": [{"role": "user", "content": "hi"}],
            "stream_options": {"include_usage": True}, "mock": {"tokens": tokens}}


async def stream(c: httpx.AsyncClient, tokens: int = 4) -> httpx.Response:
    r = await c.post("/v1/chat/completions", content=orjson.dumps(body(tokens)))
    await r.aread()
    return r


async def test_rpm_limit_returns_429_with_retry_after():
    app = mock_provider.create_app(rpm=2)
    async with client(app) as c:
        assert (await stream(c)).status_code == 200
        assert (await stream(c)).status_code == 200
        r = await stream(c)
    assert r.status_code == 429
    assert 1 <= int(r.headers["retry-after"]) <= 60
    assert app.state.mock.rate_limited == 1


async def test_tpm_counts_reported_usage_at_completion():
    prompt = mock_provider.count_prompt_tokens(body()["messages"])
    app = mock_provider.create_app(tpm=2 * (prompt + 4))
    async with client(app) as c:
        assert (await stream(c)).status_code == 200
        assert (await stream(c)).status_code == 200
        assert (await stream(c)).status_code == 429


async def test_window_resets():
    app = mock_provider.create_app(rpm=1, window_s=0.05)
    async with client(app) as c:
        assert (await stream(c)).status_code == 200
        assert (await stream(c)).status_code == 429
        await asyncio.sleep(0.06)
        assert (await stream(c)).status_code == 200


async def test_no_limits_by_default():
    app = mock_provider.create_app()
    async with client(app) as c:
        for _ in range(20):
            assert (await stream(c)).status_code == 200


def scripted(key: str) -> dict:
    b = body()
    b["mock"] = {"tokens": 4, "key": key, "script": [{"status": 503}, {"tokens": 2}, {}]}
    return b


async def test_script_steps_per_key_and_repeats_the_last_step():
    app = mock_provider.create_app()
    async with client(app) as c:
        async def send(key):
            r = await c.post("/v1/chat/completions", content=orjson.dumps(scripted(key)))
            await r.aread()
            return r

        assert (await send("a")).status_code == 503
        second = await send("a")
        assert second.status_code == 200 and second.text.count('"content":"tok') == 2
        assert (await send("a")).text.count('"content":"tok') == 4  # last step {} keeps the top-level tokens
        assert (await send("a")).text.count('"content":"tok') == 4
        assert (await send("b")).status_code == 503  # a new key starts at step 0
    assert app.state.mock.script_calls == {"a": 4, "b": 1}
    assert app.state.mock.sent_chunks == 2 + 4 + 4


# --- seeded scenarios (llmgw.mock_scenario) ---

import statistics  # noqa: E402

import pytest  # noqa: E402

from llmgw import mock_scenario  # noqa: E402

SCENARIO = {
    "seed": 42,
    "provider": {
        "default_type": "generate",
        "job_types": {
            "classify": {"output_tokens": {"dist": "lognormal", "median": 5, "sigma": 0.5}},
            "generate": {"output_tokens": {"dist": "lognormal", "median": 350, "sigma": 0.6}},
        },
        "latency": {"tokens_per_s": 60, "jitter": 0.2},
    },
}


def scenario(**provider) -> mock_scenario.Scenario:
    return mock_scenario.parse({**SCENARIO, "provider": {**SCENARIO["provider"], **provider}})


def prompt(i: int, kind: str = "generate") -> dict:
    return {"model": "mock-small", "messages": [{"role": "user", "content": f"job {i}"}], "mock": {"type": kind}}


def test_lengths_depend_on_seed_and_body_only():
    a, b = scenario(), scenario()
    bodies = [prompt(i) for i in range(50)]
    forward = [mock_scenario.plan(a, x, 0).tokens for x in bodies]
    backward = [mock_scenario.plan(b, x, 0).tokens for x in reversed(bodies)][::-1]
    assert forward == backward
    # Retries of one body keep its length.
    assert {mock_scenario.plan(a, bodies[0], n).tokens for n in range(5)} == {forward[0]}
    other = mock_scenario.parse({**SCENARIO, "seed": 7})
    assert [mock_scenario.plan(other, x, 0).tokens for x in bodies] != forward


def test_lengths_follow_the_job_type_distribution():
    sc = scenario()
    gen = [mock_scenario.plan(sc, prompt(i), 0).tokens for i in range(2000)]
    cls = [mock_scenario.plan(sc, prompt(i, "classify"), 0).tokens for i in range(2000)]
    assert statistics.median(gen) == pytest.approx(350, rel=0.1)
    assert statistics.median(cls) == pytest.approx(5, abs=1)


def test_faults_are_drawn_per_attempt_and_repeat_with_the_seed():
    sc = scenario(faults={"error_rate": 0.5})
    draws = [mock_scenario.plan(sc, prompt(1), n).fault for n in range(20)]
    assert set(draws) == {"error", None}
    assert draws == [mock_scenario.plan(scenario(faults={"error_rate": 0.5}), prompt(1), n).fault for n in range(20)]


def test_latency_has_jitter_around_the_token_rate():
    p = mock_scenario.plan(scenario(), prompt(3), 0)
    assert len(p.per_token_s) == p.tokens
    assert all(0.8 / 60 <= d <= 1.2 / 60 for d in p.per_token_s)
    assert statistics.mean(p.per_token_s) == pytest.approx(1 / 60, rel=0.05)


@pytest.mark.parametrize("bad", [
    {"job_types": {}},
    {"job_types": {"x": {"output_tokens": {"dist": "zipf"}}}},
    {"job_types": {"x": {"output_tokens": {"dist": "normal", "mean": 5}}}},
    {"faults": {"error_rate": 1.5}},
    {"faults": {"error_rate": 0.6, "drop_stream_rate": 0.6}},
    {"limits": {"tpm": -1}},
    {"limits": {"window_s": 0}},
    {"default_type": "missing"},
])
def test_bad_scenarios_are_refused(bad):
    with pytest.raises(ValueError):
        scenario(**bad)


def test_bad_events_are_refused():
    with pytest.raises(ValueError):
        mock_scenario.parse({**SCENARIO, "events": [{"at_s": 1, "set": {"limits.qps": 5}}]})


def test_load_reads_yaml(tmp_path):
    path = tmp_path / "s.yaml"
    path.write_text("seed: 3\nprovider:\n  job_types:\n    a: {output_tokens: 7}\n  limits: {rpm: 9}\nworkload: ignored\n")
    sc = mock_scenario.load(path)
    assert (sc.seed, sc.default_type, sc.rpm) == (3, "a", 9)
    assert mock_scenario.plan(sc, prompt(1, "a"), 0).tokens == 7


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def fast(**provider) -> mock_scenario.Scenario:
    """Fixed short outputs and no latency, so app tests are quick."""
    base = {"job_types": {"a": {"output_tokens": 3}}}
    return mock_scenario.parse({"seed": 1, "provider": {**base, **provider},
                                "events": provider.pop("_events", [])})


async def chat_status(c, i: int, **mock) -> int:
    b = {**prompt(i, "a"), "stream": True, "stream_options": {"include_usage": True}}
    b["mock"] = {**b["mock"], **mock}
    r = await c.post("/v1/chat/completions", content=orjson.dumps(b))
    await r.aread()
    return r.status_code


async def test_the_app_streams_the_scenario_length_and_explicit_fields_win():
    app = mock_provider.create_app(scenario=fast())
    async with client(app) as c:
        r = await c.post("/v1/chat/completions", content=orjson.dumps(
            {**prompt(1, "a"), "stream": True, "stream_options": {"include_usage": True}}))
        assert r.text.count('"content":"tok') == 3 and '"completion_tokens":3' in r.text
        assert await chat_status(c, 2, status=418) == 418
        r = await c.post("/v1/chat/completions", content=orjson.dumps(
            {**prompt(3, "a"), "stream": True, "mock": {"type": "a", "tokens": 5}}))
        assert r.text.count('"content":"tok') == 5  # explicit tokens beat the scenario's 3


async def test_events_fire_on_the_injected_clock():
    clock = Clock()
    sc = mock_scenario.parse({"seed": 1, "provider": {"job_types": {"a": {"output_tokens": 3}}, "limits": {"rpm": 100}},
                              "events": [{"at_s": 30, "set": {"limits.rpm": 2}}]})
    app = mock_provider.create_app(scenario=sc, clock=clock)
    async with client(app) as c:
        assert [await chat_status(c, i) for i in range(3)] == [200] * 3  # rpm 100
        clock.now += 30  # the event fires; same window (60 s), 3 requests already counted
        assert await chat_status(c, 9) == 429
    assert app.state.mock.events_applied == 1


async def test_scenario_window_sets_the_limit_window():
    clock = Clock()
    app = mock_provider.create_app(scenario=fast(limits={"rpm": 1, "window_s": 15}), clock=clock)
    async with client(app) as c:
        assert await chat_status(c, 1) == 200
        b = {**prompt(2, "a"), "stream": True}
        r = await c.post("/v1/chat/completions", content=orjson.dumps(b))
        assert r.status_code == 429 and r.headers["retry-after"] == "15"
        clock.now += 15  # a 60 s window would still be closed
        assert await chat_status(c, 3) == 200


async def test_scenario_faults_reach_the_client():
    app = mock_provider.create_app(scenario=fast(faults={"error_rate": 1.0}))
    async with client(app) as c:
        assert await chat_status(c, 1) == 503
    assert app.state.mock.faulted == 1


async def test_admin_config_and_stats():
    app = mock_provider.create_app(rpm=100)
    async with client(app) as c:
        assert (await c.post("/mock/config", json={"limits": {"rpm": 1}})).json()["rpm"] == 1
        assert (await stream(c)).status_code == 200
        assert (await stream(c)).status_code == 429
        assert (await c.post("/mock/config", json={"limits": {"rpm": 0}})).status_code == 400
        stats = (await c.get("/mock/stats")).json()
    assert stats["requests"] == 2 and stats["rate_limited"] == 1 and stats["completed"] == 1
    prompt_tokens = mock_provider.count_prompt_tokens(body()["messages"])
    assert stats["tokens_served"] == prompt_tokens + 4


# --- usage export ---------------------------------------------------------------

HOUR = 1_767_225_600  # 2026-01-01T00:00:00Z
EXPORT = "/v1/organization/usage/completions"


def usage(**overrides) -> dict:
    return {"start_time": HOUR, "end_time": HOUR + 3 * 3600, "bucket_width": "1h", "group_by": "model", **overrides}


async def test_usage_export_bills_streams_by_hour_and_model_but_not_errors():
    now = [HOUR + 60.0]
    app = mock_provider.create_app(wall=lambda: now[0])
    prompt = mock_provider.count_prompt_tokens(body()["messages"])

    async def send(**mock):
        payload = {**body(), "mock": {"tokens": 4, **mock}}
        await c.post("/v1/chat/completions", content=orjson.dumps(payload))

    async with client(app) as c:
        await send()
        await send(no_usage=True)
        await send(status=500)
        try:
            await send(cut_after=1)
        except mock_provider.MockCut:
            pass
        now[0] += 3600
        await send(prompt_tokens=1000)
        data = (await c.get(EXPORT, params=usage())).json()
    assert [b["start_time"] for b in data["data"]] == [HOUR, HOUR + 3600, HOUR + 7200]
    first, second, third = (b["results"] for b in data["data"])
    assert [(r["model"], r["num_model_requests"], r["input_tokens"], r["output_tokens"]) for r in first] == [
        ("mock-small", 3, 3 * prompt, 4 + 4 + 1)
    ]
    assert (second[0]["input_tokens"], second[0]["output_tokens"]) == (1000, 4) and third == []
    assert data["has_more"] is False and data["next_page"] is None


async def test_usage_export_pages_and_checks_its_parameters():
    app = mock_provider.create_app(wall=lambda: HOUR)
    async with client(app) as c:
        first = (await c.get(EXPORT, params=usage(limit=2))).json()
        assert len(first["data"]) == 2 and first["has_more"]
        rest = (await c.get(EXPORT, params=usage(limit=2, page=first["next_page"]))).json()
        assert [b["start_time"] for b in rest["data"]] == [HOUR + 7200] and not rest["has_more"]
        for bad in ({"bucket_width": "1d"}, {"group_by": "project_id"}, {"limit": 169}, {"start_time": "x"}):
            assert (await c.get(EXPORT, params=usage(**bad))).status_code == 400
        assert (await c.get("/mock/stats")).status_code == 200
