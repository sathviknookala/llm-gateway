"""Settings read from the environment."""

import json
import os
import socket
from dataclasses import dataclass, field

from llmgw.pricing import Price, load_prices
from llmgw.ratelimit import RateLimits, parse_provider_limits


@dataclass(frozen=True)
class Settings:
    database_url: str
    db_pool_min: int
    db_pool_max: int
    # Gateway
    host: str = "127.0.0.1"
    port: int = 8000
    upstream_url: str = "http://127.0.0.1:8100"
    upstream_api_key: str | None = None
    prices: dict[str, Price] = field(default_factory=lambda: load_prices(None))
    # Output cap forwarded upstream when the client sets none; the hold covers it.
    default_max_tokens: int = 1024
    # Open holds outlive the longest stream plus the settle, or the sweeper
    # would expire a hold whose stream is still running.
    hold_ttl_s: float = 900.0
    upstream_connect_timeout_s: float = 5.0
    # Whole-stream deadline; a stream past it is cut and settled on an estimate.
    upstream_timeout_s: float = 600.0
    settle_timeout_s: float = 5.0
    # Streams in flight per process; past it the gateway answers 429.
    max_inflight: int = 256
    # Rate limits (Redis). No redis_url → limiter off.
    redis_url: str | None = None
    redis_timeout_s: float = 0.25
    rate_limits: RateLimits = field(default_factory=RateLimits)
    # Sweeper
    sweep_interval_s: float = 5.0
    sweep_batch: int = 500
    # Job queue
    job_max_attempts: int = 5
    # A job not finished by its deadline is dead-lettered and its hold released.
    job_ttl_s: float = 86_400.0
    job_lease_s: float = 30.0
    job_heartbeat_s: float = 10.0
    # Backoff before retry n: uniform(0, min(cap, base * 2**(n-1))), at least retry-after.
    job_retry_base_s: float = 1.0
    job_retry_cap_s: float = 60.0
    worker_concurrency: int = 8
    # Which queued job a worker leases next: fifo, rr (round robin over teams)
    # or wfq (weighted fair queuing in tokens). See llmgw.jobs.sched.
    sched_policy: str = "wfq"
    worker_poll_s: float = 1.0
    worker_id: str = field(default_factory=lambda: f"{socket.gethostname()}:{os.getpid()}")
    # Webhook delivery (sweeper process). About 5 hours of retries before `dead`.
    webhook_timeout_s: float = 10.0
    webhook_lease_s: float = 30.0
    webhook_max_attempts: int = 15
    webhook_retry_base_s: float = 10.0
    webhook_retry_cap_s: float = 3600.0
    webhook_concurrency: int = 8
    # Attempts in flight for one team, so a slow receiver can't take every slot.
    webhook_per_team: int = 2
    webhook_poll_s: float = 1.0
    # Reconciler. The usage export is read from usage_url (None: the upstream URL).
    usage_url: str | None = None
    usage_api_key: str | None = None
    usage_project_ids: tuple[str, ...] = ()
    # Export model name (a dated snapshot, say) -> the name calls are priced under.
    model_aliases: dict[str, str] = field(default_factory=dict)
    # How far behind now a window must end, so none of its calls can still be reporting.
    reconcile_lag_s: float = 7200.0
    # Observability
    log_format: str = "console"
    log_level: str = "info"
    # Worker and sweeper metrics side port; None = off (the gateway serves /metrics itself).
    metrics_port: int | None = None
    metrics_host: str = "0.0.0.0"
    loop_lag_interval_s: float = 0.5
    # Sweeper: how often to run check_ledger and export the violation count; 0 = off.
    ledger_check_interval_s: float = 300.0
    # Gateway: on SIGTERM, how long streams get before uvicorn cancels them.
    shutdown_grace_s: float = 20.0

    def __post_init__(self) -> None:
        if self.sched_policy not in ("fifo", "rr", "wfq"):
            raise ValueError("sched_policy must be 'fifo', 'rr' or 'wfq'")
        if self.log_format not in ("console", "json"):
            raise ValueError("log_format must be 'console' or 'json'")
        if self.upstream_timeout_s + self.settle_timeout_s >= self.hold_ttl_s:
            raise ValueError("hold_ttl_s must exceed upstream_timeout_s + settle_timeout_s")
        positive = (
            self.job_max_attempts, self.job_ttl_s, self.job_lease_s, self.job_heartbeat_s,
            self.worker_concurrency, self.worker_poll_s, self.loop_lag_interval_s,
        )
        if any(x <= 0 for x in positive):
            raise ValueError("job and worker settings must be positive")
        if self.ledger_check_interval_s < 0 or self.shutdown_grace_s < 0:
            raise ValueError("ledger_check_interval_s and shutdown_grace_s must be non-negative")
        if self.job_retry_base_s < 0 or self.job_retry_cap_s < self.job_retry_base_s:
            raise ValueError("job_retry_cap_s must be at least job_retry_base_s, both non-negative")
        if self.job_heartbeat_s * 2 > self.job_lease_s:
            raise ValueError("job_heartbeat_s must be at most half of job_lease_s")
        webhook = (
            self.webhook_timeout_s, self.webhook_max_attempts, self.webhook_concurrency, self.webhook_per_team,
            self.webhook_poll_s,
        )
        if any(x <= 0 for x in webhook):
            raise ValueError("webhook settings must be positive")
        if self.webhook_retry_base_s < 0 or self.webhook_retry_cap_s < self.webhook_retry_base_s:
            raise ValueError("webhook_retry_cap_s must be at least webhook_retry_base_s, both non-negative")
        if self.reconcile_lag_s < self.hold_ttl_s:
            raise ValueError("reconcile_lag_s must be at least hold_ttl_s")
        if self.webhook_timeout_s + self.settle_timeout_s >= self.webhook_lease_s:
            raise ValueError("webhook_lease_s must exceed webhook_timeout_s + settle_timeout_s")

    @property
    def job_hold_grace_s(self) -> float:
        """How long a job's hold outlives its deadline: one last attempt plus its finish.

        The hold sweeper skips job holds, so this only bounds the hold on paper;
        the job paths (finish, reclaim, deadline) are what close it.
        """
        return self.upstream_timeout_s + self.settle_timeout_s + self.job_lease_s + 60.0


def _opt_int(raw: str | None) -> int | None:
    return int(raw) if raw else None


def load() -> Settings:
    env = os.environ.get
    return Settings(
        database_url=env("LLMGW_DATABASE_URL", "postgresql://llmgw:llmgw@localhost:5432/llmgw"),
        db_pool_min=int(env("LLMGW_DB_POOL_MIN", "1")),
        db_pool_max=int(env("LLMGW_DB_POOL_MAX", "10")),
        host=env("LLMGW_HOST", "127.0.0.1"),
        port=int(env("LLMGW_PORT", "8000")),
        upstream_url=env("LLMGW_UPSTREAM_URL", "http://127.0.0.1:8100"),
        upstream_api_key=env("LLMGW_UPSTREAM_API_KEY") or None,
        prices=load_prices(env("LLMGW_PRICES")),
        default_max_tokens=int(env("LLMGW_DEFAULT_MAX_TOKENS", "1024")),
        hold_ttl_s=float(env("LLMGW_HOLD_TTL_S", "900")),
        upstream_connect_timeout_s=float(env("LLMGW_UPSTREAM_CONNECT_TIMEOUT_S", "5")),
        upstream_timeout_s=float(env("LLMGW_UPSTREAM_TIMEOUT_S", "600")),
        settle_timeout_s=float(env("LLMGW_SETTLE_TIMEOUT_S", "5")),
        max_inflight=int(env("LLMGW_MAX_INFLIGHT", "256")),
        redis_url=env("LLMGW_REDIS_URL") or None,
        redis_timeout_s=float(env("LLMGW_REDIS_TIMEOUT_S", "0.25")),
        rate_limits=RateLimits(
            team_tpm=_opt_int(env("LLMGW_TEAM_TPM")),
            team_rpm=_opt_int(env("LLMGW_TEAM_RPM")),
            provider=parse_provider_limits(env("LLMGW_PROVIDER_LIMITS")),
            interactive_reserve=float(env("LLMGW_INTERACTIVE_RESERVE", "0.2")),
            aimd_decrease=float(env("LLMGW_AIMD_DECREASE", "0.5")),
            aimd_increase_per_s=float(env("LLMGW_AIMD_INCREASE_PER_S", "0.01")),
            aimd_min_scale=float(env("LLMGW_AIMD_MIN_SCALE", "0.1")),
            aimd_cooldown_s=float(env("LLMGW_AIMD_COOLDOWN_S", "1")),
            window_s=float(env("LLMGW_RATE_WINDOW_S", "60")),
        ),
        sweep_interval_s=float(env("LLMGW_SWEEP_INTERVAL_S", "5")),
        sweep_batch=int(env("LLMGW_SWEEP_BATCH", "500")),
        job_max_attempts=int(env("LLMGW_JOB_MAX_ATTEMPTS", "5")),
        job_ttl_s=float(env("LLMGW_JOB_TTL_S", "86400")),
        job_lease_s=float(env("LLMGW_JOB_LEASE_S", "30")),
        job_heartbeat_s=float(env("LLMGW_JOB_HEARTBEAT_S", "10")),
        job_retry_base_s=float(env("LLMGW_JOB_RETRY_BASE_S", "1")),
        job_retry_cap_s=float(env("LLMGW_JOB_RETRY_CAP_S", "60")),
        worker_concurrency=int(env("LLMGW_WORKER_CONCURRENCY", "8")),
        sched_policy=env("LLMGW_SCHED_POLICY", "wfq"),
        worker_poll_s=float(env("LLMGW_WORKER_POLL_S", "1")),
        worker_id=env("LLMGW_WORKER_ID") or f"{socket.gethostname()}:{os.getpid()}",
        webhook_timeout_s=float(env("LLMGW_WEBHOOK_TIMEOUT_S", "10")),
        webhook_lease_s=float(env("LLMGW_WEBHOOK_LEASE_S", "30")),
        webhook_max_attempts=int(env("LLMGW_WEBHOOK_MAX_ATTEMPTS", "15")),
        webhook_retry_base_s=float(env("LLMGW_WEBHOOK_RETRY_BASE_S", "10")),
        webhook_retry_cap_s=float(env("LLMGW_WEBHOOK_RETRY_CAP_S", "3600")),
        webhook_concurrency=int(env("LLMGW_WEBHOOK_CONCURRENCY", "8")),
        webhook_per_team=int(env("LLMGW_WEBHOOK_PER_TEAM", "2")),
        webhook_poll_s=float(env("LLMGW_WEBHOOK_POLL_S", "1")),
        usage_url=env("LLMGW_USAGE_URL") or None,
        usage_api_key=env("LLMGW_USAGE_API_KEY") or None,
        usage_project_ids=tuple(p.strip() for p in env("LLMGW_USAGE_PROJECT_IDS", "").split(",") if p.strip()),
        model_aliases=json.loads(env("LLMGW_MODEL_ALIASES") or "{}"),
        reconcile_lag_s=float(env("LLMGW_RECONCILE_LAG_S", "7200")),
        log_format=env("LLMGW_LOG_FORMAT", "console"),
        log_level=env("LLMGW_LOG_LEVEL", "info"),
        metrics_port=_opt_int(env("LLMGW_METRICS_PORT")),
        metrics_host=env("LLMGW_METRICS_HOST", "0.0.0.0"),
        loop_lag_interval_s=float(env("LLMGW_LOOP_LAG_INTERVAL_S", "0.5")),
        ledger_check_interval_s=float(env("LLMGW_LEDGER_CHECK_INTERVAL_S", "300")),
        shutdown_grace_s=float(env("LLMGW_SHUTDOWN_GRACE_S", "20")),
    )
