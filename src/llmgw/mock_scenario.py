"""Seeded scenarios for the mock provider: what a run's provider looks like.

A scenario file (YAML) holds a whole experiment; the mock reads `seed`,
`provider` and `events`, and ignores the rest (`workload`, `gateway`, ... are
for the bench's load generator):

    seed: 42
    provider:
      default_type: generate
      job_types:
        classify: {output_tokens: {dist: lognormal, median: 5, sigma: 0.5}}
        generate: {output_tokens: {dist: lognormal, median: 350, sigma: 0.6}}
      latency: {ttft_ms: {dist: lognormal, median: 400, sigma: 0.3}, tokens_per_s: 60, jitter: 0.2}
      limits: {tpm: 200000, rpm: 500}
      faults: {error_rate: 0.01, drop_stream_rate: 0.005, missing_usage_rate: 0.002}
    events:
      - {at_s: 180, set: {limits.tpm: 100000}}

`limits.window_s` (default 60) is the length of the fixed window the TPM and
RPM limits count over; experiments shorten it, with the gateway's
`LLMGW_RATE_WINDOW_S`, to compress time.

Distributions: `fixed` (value), `uniform` (low, high), `normal` (mean, sd),
`lognormal` (median, sigma). Token counts are rounded and at least 1.

Determinism, whatever order requests arrive in:
- the output length comes from Random(seed, body): the same body always gets
  the same length (the true length stays hidden from the gateway, which
  schedules on its own estimate);
- faults and latency come from Random(seed, body, n), n = how many times the
  mock has seen that body, so a retried job gets a fresh draw instead of
  failing the same way on every attempt.
A job type is chosen by `mock.type` in the body, else `default_type`.
"""

import hashlib
import math
import random
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import orjson
import yaml

_DISTS = {"fixed": ("value",), "uniform": ("low", "high"), "normal": ("mean", "sd"), "lognormal": ("median", "sigma")}
_SETTABLE = {"limits.tpm", "limits.rpm", "faults.error_rate", "faults.drop_stream_rate", "faults.missing_usage_rate"}


@dataclass(frozen=True)
class Dist:
    kind: str
    params: tuple[float, ...]

    @classmethod
    def parse(cls, raw: Any, where: str) -> "Dist":
        if isinstance(raw, (int, float)):
            return cls("fixed", (float(raw),))
        if not isinstance(raw, dict) or raw.get("dist") not in _DISTS:
            raise ValueError(f"{where}: dist must be one of {sorted(_DISTS)}")
        names = _DISTS[raw["dist"]]
        try:
            params = tuple(float(raw[n]) for n in names)
        except (KeyError, TypeError, ValueError) as e:
            raise ValueError(f"{where}: {raw['dist']} needs {', '.join(names)}") from e
        if any(p < 0 for p in params) or (raw["dist"] == "uniform" and params[0] > params[1]):
            raise ValueError(f"{where}: bad parameters {params}")
        return cls(raw["dist"], params)

    def sample(self, rng: random.Random) -> float:
        p = self.params
        if self.kind == "fixed":
            return p[0]
        if self.kind == "uniform":
            return rng.uniform(p[0], p[1])
        if self.kind == "normal":
            return rng.gauss(p[0], p[1])
        return p[0] * math.exp(rng.gauss(0.0, p[1]))  # lognormal: median * e^(sigma Z)


@dataclass(frozen=True)
class Event:
    at_s: float
    set: dict[str, float | None]


@dataclass
class Scenario:
    seed: int
    default_type: str
    output_tokens: dict[str, Dist]
    ttft_ms: Dist | None = None
    tokens_per_s: float | None = None
    jitter: float = 0.0
    tpm: int | None = None
    rpm: int | None = None
    window_s: float = 60.0
    faults: dict[str, float] = field(default_factory=dict)
    events: list[Event] = field(default_factory=list)


@dataclass(frozen=True)
class Plan:
    """What the mock does with one request, before explicit `mock` fields override it."""

    tokens: int
    ttft_s: float
    per_token_s: tuple[float, ...]
    fault: str | None  # "error", "drop" or "missing_usage"
    cut_after: int | None = None


def _rate(raw: Any, name: str) -> float:
    x = float(raw or 0)
    if not 0 <= x <= 1:
        raise ValueError(f"faults.{name} must be in [0, 1]")
    return x


def parse(raw: dict[str, Any]) -> Scenario:
    if not isinstance(raw, dict):
        raise ValueError("a scenario is a mapping")
    prov = raw.get("provider") or {}
    types = prov.get("job_types") or {}
    if not types:
        raise ValueError("provider.job_types must name at least one job type")
    output = {name: Dist.parse((t or {}).get("output_tokens"), f"job_types.{name}.output_tokens")
              for name, t in types.items()}
    default = prov.get("default_type") or next(iter(output))
    if default not in output:
        raise ValueError(f"default_type {default!r} is not a job type")
    lat = prov.get("latency") or {}
    tps = lat.get("tokens_per_s")
    if tps is not None and float(tps) <= 0:
        raise ValueError("latency.tokens_per_s must be positive")
    jitter = float(lat.get("jitter") or 0)
    if not 0 <= jitter < 1:
        raise ValueError("latency.jitter must be in [0, 1)")
    limits = prov.get("limits") or {}
    for k in ("tpm", "rpm"):
        if limits.get(k) is not None and int(limits[k]) <= 0:
            raise ValueError(f"limits.{k} must be positive")
    window_s = float(limits.get("window_s", 60))
    if window_s <= 0:
        raise ValueError("limits.window_s must be positive")
    faults_raw = prov.get("faults") or {}
    faults = {k: _rate(faults_raw.get(k), k) for k in ("error_rate", "drop_stream_rate", "missing_usage_rate")}
    if sum(faults.values()) > 1:
        raise ValueError("fault rates must sum to at most 1")
    events = []
    for e in raw.get("events") or []:
        unknown = set(e.get("set") or {}) - _SETTABLE
        if unknown or float(e.get("at_s", -1)) < 0:
            raise ValueError(f"bad event {e!r}: at_s >= 0, set keys from {sorted(_SETTABLE)}")
        events.append(Event(float(e["at_s"]), dict(e["set"])))
    return Scenario(
        seed=int(raw.get("seed", 0)),
        default_type=default,
        output_tokens=output,
        ttft_ms=Dist.parse(lat["ttft_ms"], "latency.ttft_ms") if lat.get("ttft_ms") is not None else None,
        tokens_per_s=float(tps) if tps is not None else None,
        jitter=jitter,
        tpm=int(limits["tpm"]) if limits.get("tpm") is not None else None,
        rpm=int(limits["rpm"]) if limits.get("rpm") is not None else None,
        window_s=window_s,
        faults=faults,
        events=sorted(events, key=lambda e: e.at_s),
    )


def load(path: str | Path) -> Scenario:
    return parse(yaml.safe_load(Path(path).read_text()))


def body_digest(body: dict[str, Any]) -> bytes:
    """A stable hash of the request body (key order doesn't matter)."""
    return hashlib.sha256(orjson.dumps(body, option=orjson.OPT_SORT_KEYS)).digest()


def _rng(seed: int, digest: bytes, *extra: int) -> random.Random:
    h = hashlib.sha256(seed.to_bytes(8, "big", signed=True) + digest)
    for x in extra:
        h.update(x.to_bytes(8, "big"))
    return random.Random(int.from_bytes(h.digest()[:8], "big"))


def plan(sc: Scenario, body: dict[str, Any], n: int, faults: dict[str, float] | None = None) -> Plan:
    """The provider's behaviour for the n-th time (0-based) it sees `body`.

    `faults` overrides the scenario's rates (events change them mid-run).
    """
    digest = body_digest(body)
    kind = ((body.get("mock") or {}).get("type")) or sc.default_type
    dist = sc.output_tokens.get(kind)
    if dist is None:
        raise ValueError(f"unknown job type {kind!r}")
    tokens = max(1, round(dist.sample(_rng(sc.seed, digest))))
    rng = _rng(sc.seed, digest, n + 1)
    ttft_s = max(0.0, sc.ttft_ms.sample(rng)) / 1000 if sc.ttft_ms is not None else 0.0
    if sc.tokens_per_s is not None:
        base = 1 / sc.tokens_per_s
        per_token = tuple(base * (1 + sc.jitter * rng.uniform(-1, 1)) for _ in range(tokens))
    else:
        per_token = ()
    rates = faults if faults is not None else sc.faults
    u = rng.random()
    err, drop = rates.get("error_rate", 0.0), rates.get("drop_stream_rate", 0.0)
    missing = rates.get("missing_usage_rate", 0.0)
    if u < err:
        return Plan(tokens, ttft_s, per_token, "error")
    if u < err + drop:
        return Plan(tokens, ttft_s, per_token, "drop", cut_after=rng.randrange(tokens))
    if u < err + drop + missing:
        return Plan(tokens, ttft_s, per_token, "missing_usage")
    return Plan(tokens, ttft_s, per_token, None)
