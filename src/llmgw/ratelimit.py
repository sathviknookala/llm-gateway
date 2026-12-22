"""Token-bucket rate limits in Redis: per team, and the shared provider budget per model.

Buckets:
- team TPM and RPM, one pair per team (same limits for every team);
- model TPM and RPM, shared by every team: the provider's budget.

A bucket's capacity is its per-minute limit and it refills at limit / 60 s, so
a full bucket allows one minute's worth in a burst. Levels are floats: slow
buckets (RPM = 60 is 0.001 per ms) must not lose fractional refill to rounding.

Adapting to the provider (AIMD): `provider_429` shrinks a model's buckets
multiplicatively and pauses the model for its retry-after; the scale then
recovers linearly with time. Both are applied inside the acquire script.

`acquire` runs one Lua script over every bucket the request touches. It is
all-or-nothing: if any bucket is short, nothing is debited, and the caller gets
the blocking buckets and how long until the request would fit. TPM buckets are
charged the request's worst case (prompt estimate + max_tokens, the same number
that sizes the hold); `refund` returns the unused part once the real usage is
known. RPM debits are never refunded.

Redis is not the source of truth. If it is unreachable or slow, `acquire`
allows the request (`debited=False`) and logs; money stays correct because the
ledger lives in Postgres. A request whose acquire didn't debit is never refunded.

The script reads the clock with Redis TIME, so every gateway process shares
one clock (needs Redis >= 5 for effects replication; we pin redis:7). Tests
pass an explicit `now_ms` instead. All keys must live on one Redis node: a
team key and a model key can't share a cluster slot.
"""

import asyncio
import math
from dataclasses import dataclass, field

import orjson
import redis.asyncio as aioredis
import structlog
from redis.exceptions import RedisError

from llmgw import metrics

log = structlog.get_logger("llmgw.ratelimit")


# Layout shared by every script (loops run to nbuckets, never #KEYS):
# KEYS: the nbuckets bucket keys, then (acquire only, when a model bucket is
# present) the model's AIMD key as KEYS[nbuckets + 1].
# ARGV[1]: now in ms, or "" to use Redis TIME; ARGV[2]: nbuckets; ARGV[3]:
# reserve (fraction of a model bucket a batch acquire may not take; 0 for
# interactive); ARGV[4]: AIMD recovery per ms. Then per bucket, stride 5:
# capacity, rate per ms, cost (or refund amount), ttl ms, scope (1 model, 0 team).
_ARGS = 4
_STRIDE = 5

# Model buckets run at the AIMD scale s (1 unless the provider answered 429):
# capacity and rate times s, a missing key starts at the scaled capacity, and a
# stored level is clamped to it. While the model is paused (retry-after), every
# model bucket blocks. The wait is a time by which the request fits, absent
# other traffic: the pause, and, when the request can't fit until the scale
# recovers, the recovery to the scale it needs plus a refill at that scale.
# Returns {1, 0} when admitted, else {0, wait_ms, i, j, ...} (1-based blocking indexes).
_ACQUIRE = """
local now
if ARGV[1] ~= '' then
  now = tonumber(ARGV[1])
else
  local t = redis.call('TIME')
  now = tonumber(t[1]) * 1000 + tonumber(t[2]) / 1000
end
local n, reserve, inc = tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
local s, paused = 1, 0
if #KEYS > n then
  local a = redis.call('HMGET', KEYS[n + 1], 'scale', 'ts', 'paused_until')
  local sc, sts, pu = tonumber(a[1]), tonumber(a[2]), tonumber(a[3])
  if sc ~= nil and sts ~= nil then
    s = sc
    if now > sts then s = math.min(1, sc + (now - sts) * inc) end
  end
  if pu ~= nil and pu > now then paused = pu - now end
end
local levels, stamps, blocked, wait = {}, {}, {}, 0
for i = 1, n do
  local b = 4 + (i - 1) * 5
  local cap, rate, cost = tonumber(ARGV[b + 1]), tonumber(ARGV[b + 2]), tonumber(ARGV[b + 3])
  local model = tonumber(ARGV[b + 5]) == 1
  local r = 0
  if model then
    cap, rate, r = cap * s, rate * s, reserve
  end
  local floor = r * cap
  local h = redis.call('HMGET', KEYS[i], 'level', 'ts')
  local level, ts = tonumber(h[1]), tonumber(h[2])
  if level == nil or ts == nil then level, ts = cap, now end
  level = math.min(cap, level)
  if now > ts then
    level = math.min(cap, level + (now - ts) * rate)
    ts = now
  end
  levels[i], stamps[i] = level, ts
  local short = level - cost < floor
  if short or (model and paused > 0) then
    blocked[#blocked + 1] = i
    local w = 0
    if model then w = paused end
    if short then
      local full, fullrate = tonumber(ARGV[b + 1]), tonumber(ARGV[b + 2])
      local sstar = cost / (full * (1 - r))
      local fill
      if cost + floor <= cap or sstar > 1 then
        -- Fits at this scale (or never fits: the caller's oversized check).
        fill = math.ceil((cost + floor - level) / rate)
      else
        -- Fits only once the scale recovers. At s* = cost / (C (1 - r)) the
        -- request plus the floor is exactly the scaled capacity C s*: recover
        -- to s*, then refill from the current level at the s* rate (a bound:
        -- the bucket also refills while the scale recovers).
        fill = math.ceil((sstar - s) / inc + (full * sstar - level) / (fullrate * sstar))
      end
      if fill > w then w = fill end
    end
    if w > wait then wait = w end
  end
end
if #blocked > 0 then
  local out = {0, wait}
  for _, i in ipairs(blocked) do out[#out + 1] = i end
  return out
end
for i = 1, n do
  local b = 4 + (i - 1) * 5
  local cost, ttl = tonumber(ARGV[b + 3]), tonumber(ARGV[b + 4])
  redis.call('HSET', KEYS[i], 'level', string.format('%.17g', levels[i] - cost),
             'ts', string.format('%.17g', stamps[i]))
  redis.call('PEXPIRE', KEYS[i], ttl)
end
return {1, 0}
"""

# A provider 429 for a model. KEYS[1]: its AIMD key. ARGV: now ("" = Redis
# TIME), decrease, min scale, cooldown ms, recovery per ms, retry-after ms.
# Multiplies the current (recovered) scale by `decrease`, at most once per
# cooldown and never below the minimum, and pauses the model until
# now + retry-after (never shortening a pause). A missing key is scale 1.
# Returns {cut (1/0), scale as a string} (Lua numbers would reply as integers).
_BACKOFF = """
local now
if ARGV[1] ~= '' then
  now = tonumber(ARGV[1])
else
  local t = redis.call('TIME')
  now = tonumber(t[1]) * 1000 + tonumber(t[2]) / 1000
end
local dec, smin, cool, inc, ra = tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4]),
                                 tonumber(ARGV[5]), tonumber(ARGV[6])
local a = redis.call('HMGET', KEYS[1], 'scale', 'ts', 'paused_until', 'last_cut')
local sc, sts, pu, lc = tonumber(a[1]), tonumber(a[2]), tonumber(a[3]), tonumber(a[4])
local s = 1
if sc ~= nil and sts ~= nil then
  s = sc
  if now > sts then s = math.min(1, sc + (now - sts) * inc) end
end
local cut = 0
if lc == nil or now - lc >= cool then
  s = math.max(smin, s * dec)
  lc, cut = now, 1
end
if pu == nil or pu < now + ra then pu = now + ra end
redis.call('HSET', KEYS[1], 'scale', string.format('%.17g', s), 'ts', string.format('%.17g', now),
           'paused_until', string.format('%.17g', pu), 'last_cut', string.format('%.17g', lc))
redis.call('PEXPIRE', KEYS[1], math.ceil((1 - s) / inc + (pu - now)) + 60000)
return {cut, string.format('%.17g', s)}
"""

# Same layout as _ACQUIRE, with the per-bucket cost being the amount to give
# back; the reserve is ignored. A missing key is a full bucket, so there is
# nothing to refund into it.
_REFUND = """
local now
if ARGV[1] ~= '' then
  now = tonumber(ARGV[1])
else
  local t = redis.call('TIME')
  now = tonumber(t[1]) * 1000 + tonumber(t[2]) / 1000
end
local n = tonumber(ARGV[2])
for i = 1, n do
  local b = 4 + (i - 1) * 5
  local cap, rate, amount, ttl = tonumber(ARGV[b + 1]), tonumber(ARGV[b + 2]),
                                 tonumber(ARGV[b + 3]), tonumber(ARGV[b + 4])
  local h = redis.call('HMGET', KEYS[i], 'level', 'ts')
  local level, ts = tonumber(h[1]), tonumber(h[2])
  if level ~= nil and ts ~= nil then
    if now > ts then
      level = level + (now - ts) * rate
      ts = now
    end
    level = math.min(cap, level + amount)
    redis.call('HSET', KEYS[i], 'level', string.format('%.17g', level),
               'ts', string.format('%.17g', ts))
    redis.call('PEXPIRE', KEYS[i], ttl)
  end
end
return 1
"""


@dataclass(frozen=True)
class ModelLimit:
    tpm: int | None = None
    rpm: int | None = None


@dataclass(frozen=True)
class RateLimits:
    """Limits per window (a minute unless `window_s` says otherwise). None means no bucket (unlimited)."""

    team_tpm: int | None = None
    team_rpm: int | None = None
    provider: dict[str, ModelLimit] = field(default_factory=dict)
    # Share of each model bucket that batch (job) acquires may not take: burst
    # room kept for interactive calls. Batch still gets the whole refill rate
    # when interactive traffic is idle. Team buckets have no reserve.
    interactive_reserve: float = 0.0
    # AIMD on provider 429s, per model: multiply the model buckets' scale by
    # `aimd_decrease` (at most once per cooldown, never below the minimum),
    # then recover linearly by `aimd_increase_per_s` per second.
    aimd_decrease: float = 0.5
    aimd_increase_per_s: float = 0.01
    aimd_min_scale: float = 0.1
    aimd_cooldown_s: float = 1.0
    # Every bucket refills from empty over this window; the "tpm" / "rpm"
    # limits are per window. Shorter than 60 s only to compress time in
    # experiments against the mock.
    window_s: float = 60.0

    def __post_init__(self) -> None:
        if self.window_s <= 0:
            raise ValueError("window_s must be positive")
        if not 0 <= self.interactive_reserve < 1:
            raise ValueError("interactive_reserve must be in [0, 1)")
        if not 0 < self.aimd_decrease < 1 or not 0 < self.aimd_min_scale <= 1:
            raise ValueError("aimd_decrease must be in (0, 1) and aimd_min_scale in (0, 1]")
        if self.aimd_increase_per_s <= 0 or self.aimd_cooldown_s < 0:
            raise ValueError("aimd_increase_per_s must be positive and aimd_cooldown_s non-negative")
        limits = [self.team_tpm, self.team_rpm]
        limits += [x for m in self.provider.values() for x in (m.tpm, m.rpm)]
        if any(x is not None and x <= 0 for x in limits):
            raise ValueError("rate limits must be positive")


def parse_provider_limits(raw: str | None) -> dict[str, ModelLimit]:
    """LLMGW_PROVIDER_LIMITS: {"model": {"tpm": n, "rpm": n}, ...}. Unset → none."""
    if not raw:
        return {}
    table = orjson.loads(raw)
    return {
        model: ModelLimit(
            tpm=int(v["tpm"]) if v.get("tpm") is not None else None,
            rpm=int(v["rpm"]) if v.get("rpm") is not None else None,
        )
        for model, v in table.items()
    }


@dataclass(frozen=True)
class Bucket:
    scope: str  # "team" or "model": which limit blocked, for the 429 code
    key: str
    capacity: int
    window_ms: float

    @property
    def rate(self) -> float:
        return self.capacity / self.window_ms

    @property
    def ttl_ms(self) -> int:
        """A bucket refills from empty in one window, so an idle key can expire
        after that without losing anything: a missing key reads as full."""
        return math.ceil(2 * self.window_ms)


@dataclass(frozen=True)
class Decision:
    allowed: bool
    # True only when the script actually debited the buckets. A request let
    # through because Redis was unavailable has debited=False and is never refunded.
    debited: bool
    blocked: tuple[str, ...] = ()  # scopes of the buckets that were short
    wait_ms: int = 0


def team_key(team_id: int, unit: str) -> str:
    return f"llmgw:rl:team:{team_id}:{unit}"


def aimd_key(model: str) -> str:
    return f"llmgw:rl:model:{model}:aimd"


def parse_retry_after(raw: str | None) -> float | None:
    """A provider's retry-after in seconds (the delta form); None if absent or unparseable."""
    try:
        return max(0.0, float(raw)) if raw is not None else None
    except ValueError:
        return None


def model_key(model: str, unit: str) -> str:
    return f"llmgw:rl:model:{model}:{unit}"


class RateLimiter:
    def __init__(self, client: aioredis.Redis, limits: RateLimits, *, timeout_s: float) -> None:
        self.client = client
        self.limits = limits
        self.timeout_s = timeout_s
        self._acquire = client.register_script(_ACQUIRE)
        self._refund = client.register_script(_REFUND)
        self._backoff = client.register_script(_BACKOFF)

    @classmethod
    def from_url(cls, url: str, limits: RateLimits, *, timeout_s: float) -> "RateLimiter":
        client = aioredis.from_url(url, socket_timeout=timeout_s, socket_connect_timeout=timeout_s)
        return cls(client, limits, timeout_s=timeout_s)

    async def aclose(self) -> None:
        await self.client.aclose()

    async def ping(self) -> bool:
        """True if Redis answers within the limiter's timeout. Never raises."""
        try:
            async with asyncio.timeout(self.timeout_s):
                return bool(await self.client.ping())
        except (RedisError, OSError, TimeoutError):
            return False

    def token_buckets(self, team_id: int, model: str) -> list[Bucket]:
        out = []
        if self.limits.team_tpm is not None:
            out.append(Bucket("team", team_key(team_id, "tpm"), self.limits.team_tpm, self._window_ms))
        m = self.limits.provider.get(model)
        if m is not None and m.tpm is not None:
            out.append(Bucket("model", model_key(model, "tpm"), m.tpm, self._window_ms))
        return out

    def request_buckets(self, team_id: int, model: str) -> list[Bucket]:
        out = []
        if self.limits.team_rpm is not None:
            out.append(Bucket("team", team_key(team_id, "rpm"), self.limits.team_rpm, self._window_ms))
        m = self.limits.provider.get(model)
        if m is not None and m.rpm is not None:
            out.append(Bucket("model", model_key(model, "rpm"), m.rpm, self._window_ms))
        return out

    @property
    def _window_ms(self) -> float:
        return self.limits.window_s * 1000

    def _reserve(self, batch: bool) -> float:
        return self.limits.interactive_reserve if batch else 0.0

    def oversized(self, team_id: int, model: str, tokens: int, *, batch: bool = False) -> bool:
        """True if `tokens` exceeds what a TPM bucket could ever admit: it never fits.

        For batch, a model bucket admits at most capacity × (1 − reserve).
        Always the configured capacity, never a temporarily reduced one.
        """
        reserve = self._reserve(batch)
        return any(
            tokens > b.capacity * (1 - reserve if b.scope == "model" else 1)
            for b in self.token_buckets(team_id, model)
        )

    async def acquire(
        self, team_id: int, model: str, tokens: int, *, batch: bool = False, now_ms: float | None = None
    ) -> Decision:
        """Debit `tokens` from the TPM buckets and 1 from the RPM buckets, all or nothing.

        `batch` (job workers): model buckets keep `interactive_reserve` of
        their capacity back for interactive calls.
        """
        charges = [(b, tokens) for b in self.token_buckets(team_id, model)]
        charges += [(b, 1) for b in self.request_buckets(team_id, model)]
        if not charges:
            return Decision(allowed=True, debited=False)
        keys, args = _layout(charges, now_ms, self._reserve(batch), self._inc_per_ms)
        if any(b.scope == "model" for b, _ in charges):
            keys.append(aimd_key(model))
        try:
            async with asyncio.timeout(self.timeout_s):
                result = await self._acquire(keys=keys, args=args)
        except (RedisError, OSError, TimeoutError) as e:
            metrics.RATELIMIT_UNAVAILABLE.labels("acquire").inc()
            log.warning("ratelimit_unavailable", op="acquire", error=repr(e))
            return Decision(allowed=True, debited=False)
        if int(result[0]) == 1:
            return Decision(allowed=True, debited=True)
        blocked = tuple(dict.fromkeys(charges[int(i) - 1][0].scope for i in result[2:]))
        return Decision(allowed=False, debited=False, blocked=blocked, wait_ms=int(result[1]))

    async def refund(self, team_id: int, model: str, tokens: int, *, now_ms: float | None = None) -> None:
        """Give `tokens` back to the TPM buckets, capped at capacity. Best effort; never raises."""
        if tokens <= 0:
            return
        charges = [(b, tokens) for b in self.token_buckets(team_id, model)]
        if not charges:
            return
        keys, args = _layout(charges, now_ms)
        try:
            async with asyncio.timeout(self.timeout_s):
                await self._refund(keys=keys, args=args)
        except (RedisError, OSError, TimeoutError) as e:
            metrics.RATELIMIT_UNAVAILABLE.labels("refund").inc()
            log.warning("ratelimit_unavailable", op="refund", error=repr(e))

    @property
    def _inc_per_ms(self) -> float:
        return self.limits.aimd_increase_per_s / 1000

    async def provider_429(self, model: str, retry_after_s: float | None, *, now_ms: float | None = None) -> bool | None:
        """The provider answered 429 for `model`: shrink its budget and pause it.

        Returns True if the scale was cut, False if a cut within the cooldown
        already covered it, None if there was nothing to do (no model bucket
        configured) or Redis failed (logged; never raises).
        """
        if not any(b.scope == "model" for b in self.token_buckets(0, model) + self.request_buckets(0, model)):
            return None
        lim = self.limits
        args = [
            "" if now_ms is None else repr(float(now_ms)), repr(lim.aimd_decrease), repr(lim.aimd_min_scale),
            repr(lim.aimd_cooldown_s * 1000), repr(self._inc_per_ms), repr((retry_after_s or 0.0) * 1000),
        ]
        try:
            async with asyncio.timeout(self.timeout_s):
                result = await self._backoff(keys=[aimd_key(model)], args=args)
        except (RedisError, OSError, TimeoutError) as e:
            metrics.RATELIMIT_UNAVAILABLE.labels("backoff").inc()
            log.warning("ratelimit_unavailable", op="backoff", error=repr(e))
            return None
        cut = int(result[0]) == 1
        log.info("provider_backoff", model=model, cut=cut, scale=float(result[1]), retry_after_s=retry_after_s)
        return cut

    async def scale(self, model: str, *, now_ms: float) -> float:
        """The model's effective scale at `now_ms` (1 if no key). For tests and the bench."""
        raw = await self.client.hmget(aimd_key(model), "scale", "ts")
        if raw[0] is None or raw[1] is None:
            return 1.0
        sc, ts = float(raw[0]), float(raw[1])
        return min(1.0, sc + max(0.0, now_ms - ts) * self._inc_per_ms)

    async def level(self, key: str) -> float | None:
        """A bucket's stored level (before refill); None if the key is absent (full). For tests."""
        raw = await self.client.hget(key, "level")
        return None if raw is None else float(raw)


def _layout(
    charges: list[tuple[Bucket, int]], now_ms: float | None, reserve: float = 0.0, inc_per_ms: float = 0.0
) -> tuple[list[str], list[str]]:
    keys = [b.key for b, _ in charges]
    args = ["" if now_ms is None else repr(float(now_ms)), str(len(charges)), repr(float(reserve)), repr(inc_per_ms)]
    for b, amount in charges:
        args += [str(b.capacity), repr(b.rate), str(amount), str(b.ttl_ms), "1" if b.scope == "model" else "0"]
    return keys, args
