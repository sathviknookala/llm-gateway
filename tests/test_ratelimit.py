"""llmgw.ratelimit against a real Redis. Tests pass `now_ms`, so refill is deterministic."""

import asyncio
import socket

import pytest

from conftest import metric

from llmgw.ratelimit import ModelLimit, RateLimiter, RateLimits, aimd_key, model_key, team_key

TEAM = 1
MODEL = "mock-small"


def limiter(client, **kw) -> RateLimiter:
    provider = kw.pop("provider", {})
    return RateLimiter(client, RateLimits(provider=provider, **kw), timeout_s=1)


async def test_refill_is_linear_and_wait_is_exact(redis_client):
    rl = limiter(redis_client, team_tpm=600)  # 0.01 tokens per ms

    assert (await rl.acquire(TEAM, MODEL, 600, now_ms=0)).allowed
    d = await rl.acquire(TEAM, MODEL, 1, now_ms=0)
    assert not d.allowed and d.blocked == ("team",) and d.wait_ms == 100
    assert not (await rl.acquire(TEAM, MODEL, 1, now_ms=99)).allowed
    assert (await rl.acquire(TEAM, MODEL, 1, now_ms=100)).allowed


async def test_window_sets_refill_and_key_expiry(redis_client):
    """window_s 15: a limit of 600 refills over 15 s (0.04 per ms), and idle keys expire after two windows."""
    rl = limiter(redis_client, team_tpm=600, provider={MODEL: ModelLimit(tpm=600)}, window_s=15)

    assert (await rl.acquire(TEAM, MODEL, 600, now_ms=0)).allowed
    d = await rl.acquire(TEAM, MODEL, 4, now_ms=0)
    assert not d.allowed and d.blocked == ("team", "model") and d.wait_ms == 100
    assert (await rl.acquire(TEAM, MODEL, 4, now_ms=100)).allowed
    assert 0 < await redis_client.pttl(team_key(TEAM, "tpm")) <= 30_000
    assert 0 < await redis_client.pttl(model_key(MODEL, "tpm")) <= 30_000


def test_window_must_be_positive():
    with pytest.raises(ValueError, match="window_s"):
        RateLimits(window_s=0)


async def test_slow_bucket_refills_under_frequent_calls(redis_client):
    """RPM 60 refills 0.001 per ms; calls every 0.5 ms must not round that away."""
    rl = limiter(redis_client, team_rpm=60)
    for _ in range(60):
        assert (await rl.acquire(TEAM, MODEL, 0, now_ms=0)).allowed

    first_allowed = None
    for i in range(1, 2001):
        if (await rl.acquire(TEAM, MODEL, 0, now_ms=i * 0.5)).allowed:
            first_allowed = i * 0.5
            break
    assert first_allowed == 1000


async def test_all_or_nothing_across_team_and_model(redis_client):
    rl = limiter(redis_client, team_tpm=1000, provider={MODEL: ModelLimit(tpm=200)})
    assert (await rl.acquire(TEAM, MODEL, 150, now_ms=0)).allowed

    d = await rl.acquire(TEAM, MODEL, 100, now_ms=0)

    assert not d.allowed and d.blocked == ("model",)
    assert await rl.level(team_key(TEAM, "tpm")) == 850
    assert await rl.level(model_key(MODEL, "tpm")) == 50


async def test_model_budget_is_shared_across_teams(redis_client):
    rl = limiter(redis_client, team_tpm=1000, provider={MODEL: ModelLimit(tpm=200)})
    assert (await rl.acquire(1, MODEL, 150, now_ms=0)).allowed
    d = await rl.acquire(2, MODEL, 100, now_ms=0)
    assert not d.allowed and d.blocked == ("model",)
    assert (await rl.acquire(2, "mock-large", 100, now_ms=0)).allowed


async def test_wait_is_the_max_over_blocking_buckets(redis_client):
    # team refills 0.02/ms, model 0.01/ms
    rl = limiter(redis_client, team_tpm=1200, provider={MODEL: ModelLimit(tpm=600)})
    assert (await rl.acquire(TEAM, MODEL, 600, now_ms=0)).allowed  # team 600 left, model 0

    d = await rl.acquire(TEAM, MODEL, 700, now_ms=0)

    assert set(d.blocked) == {"team", "model"}
    assert d.wait_ms == 70_000  # model: 700 / 0.01; team alone would be 100 / 0.02 = 5,000


async def test_rpm_counts_requests_not_tokens(redis_client):
    rl = limiter(redis_client, provider={MODEL: ModelLimit(rpm=2)})
    assert (await rl.acquire(TEAM, MODEL, 10_000, now_ms=0)).allowed
    assert (await rl.acquire(TEAM, MODEL, 10_000, now_ms=0)).allowed
    d = await rl.acquire(TEAM, MODEL, 1, now_ms=0)
    assert not d.allowed and d.blocked == ("model",) and d.wait_ms == 30_000


async def test_refund_is_capped_and_never_negative(redis_client):
    rl = limiter(redis_client, team_tpm=1000, team_rpm=10)
    key = team_key(TEAM, "tpm")
    assert (await rl.acquire(TEAM, MODEL, 800, now_ms=0)).allowed

    await rl.refund(TEAM, MODEL, 500, now_ms=0)
    assert await rl.level(key) == 700
    await rl.refund(TEAM, MODEL, -50, now_ms=0)
    assert await rl.level(key) == 700
    await rl.refund(TEAM, MODEL, 10_000, now_ms=0)
    assert await rl.level(key) == 1000
    # RPM is never refunded
    assert await rl.level(team_key(TEAM, "rpm")) == 9


async def test_refund_into_a_missing_bucket_is_a_no_op(redis_client):
    rl = limiter(redis_client, team_tpm=1000)
    await rl.refund(TEAM, MODEL, 100, now_ms=0)
    assert not await redis_client.exists(team_key(TEAM, "tpm"))


async def test_concurrent_acquires_never_overspend(redis_client):
    rl = limiter(redis_client, team_tpm=1000)
    results = await asyncio.gather(*(rl.acquire(TEAM, MODEL, 30, now_ms=0) for _ in range(100)))
    assert sum(d.allowed for d in results) == 1000 // 30
    assert await rl.level(team_key(TEAM, "tpm")) == pytest.approx(1000 % 30)


async def test_survives_script_flush(redis_client):
    rl = limiter(redis_client, team_tpm=1000)
    assert (await rl.acquire(TEAM, MODEL, 1, now_ms=0)).allowed
    await redis_client.script_flush()
    assert (await rl.acquire(TEAM, MODEL, 1, now_ms=0)).debited


async def test_redis_clock_path(redis_client):
    rl = limiter(redis_client, team_tpm=600)
    assert (await rl.acquire(TEAM, MODEL, 600)).allowed
    d = await rl.acquire(TEAM, MODEL, 1)
    assert not d.allowed and 0 < d.wait_ms <= 100


async def test_oversized_checks_configured_token_buckets_only(redis_client):
    rl = limiter(redis_client, team_tpm=1000, provider={MODEL: ModelLimit(tpm=500)})
    assert rl.oversized(TEAM, MODEL, 501)
    assert not rl.oversized(TEAM, MODEL, 500)
    assert not rl.oversized(TEAM, "mock-large", 900)
    assert not limiter(redis_client).oversized(TEAM, MODEL, 10**9)


async def test_no_buckets_allows_without_debit(redis_client):
    d = await limiter(redis_client).acquire(TEAM, MODEL, 100)
    assert d.allowed and not d.debited


def _closed_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


async def test_fails_open_when_redis_is_unreachable():
    rl = RateLimiter.from_url(
        f"redis://127.0.0.1:{_closed_port()}/0", RateLimits(team_tpm=10), timeout_s=0.25
    )
    try:
        acquire0 = metric("llmgw_ratelimit_unavailable_total", op="acquire")
        refund0 = metric("llmgw_ratelimit_unavailable_total", op="refund")
        d = await rl.acquire(TEAM, MODEL, 1_000)
        assert d.allowed and not d.debited
        await rl.refund(TEAM, MODEL, 1_000)  # never raises
        assert metric("llmgw_ratelimit_unavailable_total", op="acquire") == acquire0 + 1
        assert metric("llmgw_ratelimit_unavailable_total", op="refund") == refund0 + 1
        assert await rl.ping() is False
    finally:
        await rl.aclose()


# --- interactive reserve (batch acquires leave burst room on model buckets) ---

def reserved(client, tpm=1000, reserve=0.2, **kw) -> RateLimiter:
    limits = RateLimits(provider={MODEL: ModelLimit(tpm=tpm)}, interactive_reserve=reserve, **kw)
    return RateLimiter(client, limits, timeout_s=1)


async def test_batch_cannot_take_the_interactive_reserve(redis_client):
    rl = reserved(redis_client)
    d = await rl.acquire(TEAM, MODEL, 900, batch=True, now_ms=0)
    assert not d.allowed and d.blocked == ("model",)
    assert d.wait_ms == 6000  # 100 short of level 1000 - floor 200, at 1/60 per ms
    assert (await rl.acquire(TEAM, MODEL, 900, now_ms=0)).allowed  # interactive may


async def test_interactive_uses_what_batch_left(redis_client):
    rl = reserved(redis_client)
    assert (await rl.acquire(TEAM, MODEL, 800, batch=True, now_ms=0)).allowed
    assert not (await rl.acquire(TEAM, MODEL, 1, batch=True, now_ms=0)).allowed
    assert (await rl.acquire(TEAM, MODEL, 200, now_ms=0)).allowed
    assert await rl.level(model_key(MODEL, "tpm")) == 0


async def test_batch_borrows_the_whole_refill_rate(redis_client):
    rl = reserved(redis_client)
    assert (await rl.acquire(TEAM, MODEL, 800, batch=True, now_ms=0)).allowed  # down to the floor
    admitted = 0
    for i in range(1, 51):  # 100 tokens every 6 s for 5 minutes
        if (await rl.acquire(TEAM, MODEL, 100, batch=True, now_ms=i * 6000)).allowed:
            admitted += 100
    assert admitted == 5000  # all of 1000/min, not 80 % of it


async def test_team_buckets_have_no_reserve(redis_client):
    rl = RateLimiter(redis_client, RateLimits(team_tpm=1000, interactive_reserve=0.2), timeout_s=1)
    assert (await rl.acquire(TEAM, MODEL, 1000, batch=True, now_ms=0)).allowed


async def test_oversized_for_batch_leaves_out_the_reserve(redis_client):
    rl = reserved(redis_client, team_tpm=5000)
    assert not rl.oversized(TEAM, MODEL, 800, batch=True)
    assert rl.oversized(TEAM, MODEL, 801, batch=True)
    assert not rl.oversized(TEAM, MODEL, 1000)
    assert rl.oversized(TEAM, MODEL, 1001)


def test_reserve_must_be_a_fraction():
    with pytest.raises(ValueError):
        RateLimits(interactive_reserve=1.0)


# --- AIMD on provider 429s ---

def adaptive(client, tpm=1000, **kw) -> RateLimiter:
    provider = kw.pop("provider", {MODEL: ModelLimit(tpm=tpm)})
    return RateLimiter(client, RateLimits(provider=provider, **kw), timeout_s=1)


async def test_a_429_halves_the_model_budget(redis_client):
    rl = adaptive(redis_client)
    assert await rl.provider_429(MODEL, None, now_ms=0) is True
    assert not (await rl.acquire(TEAM, MODEL, 600, now_ms=0)).allowed
    assert (await rl.acquire(TEAM, MODEL, 500, now_ms=0)).allowed  # a missing key starts at the scaled 500


async def test_cuts_are_at_most_one_per_cooldown(redis_client):
    rl = adaptive(redis_client, aimd_increase_per_s=1e-9)  # recovery negligible
    assert await rl.provider_429(MODEL, None, now_ms=0) is True
    assert await rl.provider_429(MODEL, None, now_ms=500) is False
    assert await rl.scale(MODEL, now_ms=500) == pytest.approx(0.5, abs=1e-6)
    assert await rl.provider_429(MODEL, None, now_ms=1500) is True
    assert await rl.scale(MODEL, now_ms=1500) == pytest.approx(0.25, abs=1e-6)


async def test_the_scale_bottoms_out_at_the_minimum(redis_client):
    rl = adaptive(redis_client, aimd_increase_per_s=1e-9)
    for i in range(10):
        await rl.provider_429(MODEL, None, now_ms=i * 1000)
    assert await rl.scale(MODEL, now_ms=10_000) == pytest.approx(0.1, abs=1e-6)


async def test_the_scale_recovers_linearly(redis_client):
    rl = adaptive(redis_client)  # +0.01 per second
    await rl.provider_429(MODEL, None, now_ms=0)
    assert await rl.scale(MODEL, now_ms=25_000) == pytest.approx(0.75)
    assert not (await rl.acquire(TEAM, MODEL, 760, now_ms=25_000)).allowed
    assert (await rl.acquire(TEAM, MODEL, 750, now_ms=25_000)).allowed
    assert await rl.scale(MODEL, now_ms=50_000) == 1.0


async def test_retry_after_pauses_the_model(redis_client):
    rl = adaptive(redis_client)
    await rl.provider_429(MODEL, 5.0, now_ms=0)
    d = await rl.acquire(TEAM, MODEL, 1, now_ms=4_900)
    assert not d.allowed and d.blocked == ("model",) and d.wait_ms == 100
    assert (await rl.acquire(TEAM, MODEL, 1, now_ms=5_000)).allowed


async def test_a_later_429_never_shortens_a_pause(redis_client):
    rl = adaptive(redis_client)
    await rl.provider_429(MODEL, 30.0, now_ms=0)
    await rl.provider_429(MODEL, 1.0, now_ms=2_000)
    assert not (await rl.acquire(TEAM, MODEL, 1, now_ms=10_000)).allowed


async def test_a_request_that_fits_only_after_recovery_waits_for_it(redis_client):
    """TPM 1000, reserve 0.2, scale cut to 0.5. Batch 600 fits the configured 800
    but not the scaled 400: it needs s* = 0.75 (25 s at 0.01/s), then a refill
    from 500 to 750 at 0.75 × 1/60 per ms (20 s)."""
    rl = adaptive(redis_client, interactive_reserve=0.2)
    await rl.provider_429(MODEL, None, now_ms=0)
    d = await rl.acquire(TEAM, MODEL, 600, batch=True, now_ms=0)
    assert not d.allowed and d.wait_ms == 45_000
    assert (await rl.acquire(TEAM, MODEL, 600, batch=True, now_ms=45_000)).allowed


async def test_a_missing_bucket_starts_at_the_scaled_capacity(redis_client):
    other = "mock-large"
    rl = adaptive(redis_client, provider={other: ModelLimit(tpm=1000)})
    await rl.provider_429(other, None, now_ms=0)
    assert not (await rl.acquire(TEAM, other, 600, now_ms=0)).allowed
    assert (await rl.acquire(TEAM, other, 500, now_ms=0)).allowed


async def test_team_buckets_ignore_the_model_scale_and_pause(redis_client):
    rl = adaptive(redis_client, team_tpm=1000)
    await rl.provider_429(MODEL, 60.0, now_ms=0)
    d = await rl.acquire(TEAM, MODEL, 1, now_ms=0)
    assert not d.allowed and d.blocked == ("model",)
    assert (await rl.acquire(TEAM, "mock-large", 1000, now_ms=0)).allowed  # no model bucket there


async def test_no_model_bucket_means_no_backoff(redis_client):
    rl = RateLimiter(redis_client, RateLimits(team_tpm=1000), timeout_s=1)
    assert await rl.provider_429(MODEL, 5.0, now_ms=0) is None
    assert await redis_client.exists(aimd_key(MODEL)) == 0


async def test_backoff_fails_open_when_redis_is_unreachable():
    rl = RateLimiter.from_url(
        f"redis://127.0.0.1:{_closed_port()}/0", RateLimits(provider={MODEL: ModelLimit(tpm=10)}), timeout_s=0.25
    )
    try:
        before = metric("llmgw_ratelimit_unavailable_total", op="backoff")
        assert await rl.provider_429(MODEL, 1.0) is None
        assert metric("llmgw_ratelimit_unavailable_total", op="backoff") == before + 1
    finally:
        await rl.aclose()


@pytest.mark.parametrize("bad", [
    {"aimd_decrease": 1.0}, {"aimd_decrease": 0}, {"aimd_min_scale": 0}, {"aimd_increase_per_s": 0},
    {"aimd_cooldown_s": -1},
])
def test_rejects_bad_aimd_settings(bad):
    with pytest.raises(ValueError):
        RateLimits(**bad)
