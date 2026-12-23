"""Settings guards."""

import pytest

from llmgw.config import Settings, load

BASE = dict(database_url="postgresql://x", db_pool_min=1, db_pool_max=1)


def test_defaults_are_valid():
    s = Settings(**BASE)
    assert s.job_hold_grace_s == s.upstream_timeout_s + s.settle_timeout_s + s.job_lease_s + 60


@pytest.mark.parametrize(
    "bad",
    [
        {"job_heartbeat_s": 20, "job_lease_s": 30},  # heartbeat must be at most half the lease
        {"job_max_attempts": 0},
        {"job_lease_s": 0},
        {"worker_concurrency": 0},
        {"job_retry_base_s": 10, "job_retry_cap_s": 5},
        {"job_retry_base_s": -1},
        {"log_format": "xml"},
        {"loop_lag_interval_s": 0},
        {"shutdown_grace_s": -1},
        {"sched_policy": "lottery"},
        {"webhook_concurrency": 0},
        {"reconcile_lag_s": 60},  # calls from the window could still be reporting
        {"webhook_retry_base_s": 10, "webhook_retry_cap_s": 5},
        {"webhook_timeout_s": 26, "webhook_lease_s": 30},  # the lease must cover the send and its finish
    ],
)
def test_rejects_bad_settings(bad):
    with pytest.raises(ValueError):
        Settings(**BASE, **bad)


def test_rate_window_comes_from_the_environment(monkeypatch):
    monkeypatch.setenv("LLMGW_DATABASE_URL", "postgresql://x")
    monkeypatch.setenv("LLMGW_RATE_WINDOW_S", "15")
    assert load().rate_limits.window_s == 15
    monkeypatch.delenv("LLMGW_RATE_WINDOW_S")
    assert load().rate_limits.window_s == 60
