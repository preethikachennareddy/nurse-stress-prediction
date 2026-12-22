"""API keys and per-client rate limiting.

    API_KEYS            comma-separated ``name:key`` or ``name:key:limit`` entries. The name is
                        what logs and metrics show; the key never appears in either. ``limit`` is
                        requests per minute for that key (0 = unlimited; default RATE_LIMIT_PER_MIN).
                        Empty: authentication is off (a warning is logged at start).
    API_ANONYMOUS_READ  true: GET requests without a key are allowed (rate-limited per client IP).
                        Writes (POST) always need a key while API_KEYS is set.
    RATE_LIMIT_PER_MIN  default limit per key and per anonymous client IP (default 600).

Keys are compared in constant time. /health, /metrics and the OpenAPI docs are always open.
"""
from __future__ import annotations

import hmac
import os
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Tuple

PUBLIC_PATHS = frozenset({"/health", "/metrics", "/docs", "/docs/oauth2-redirect", "/openapi.json", "/redoc"})
HEADER = "X-API-Key"


@dataclass(frozen=True)
class ApiKey:
    name: str
    key: str
    limit_per_min: int


def parse_keys(spec: str, default_limit: int) -> List[ApiKey]:
    keys: List[ApiKey] = []
    names = set()
    for entry in (e.strip() for e in spec.split(",")):
        if not entry:
            continue
        parts = entry.split(":")
        if len(parts) not in (2, 3) or not parts[0] or not parts[1]:
            raise ValueError("API_KEYS entries are name:key or name:key:limit")
        if parts[0] in names:
            raise ValueError(f"API_KEYS: duplicate name {parts[0]!r}")
        names.add(parts[0])
        limit = int(parts[2]) if len(parts) == 3 else default_limit
        if limit < 0:
            raise ValueError("API_KEYS: limit must be >= 0")
        keys.append(ApiKey(parts[0], parts[1], limit))
    return keys


@dataclass
class _Bucket:
    tokens: float
    updated: float


@dataclass
class RateLimiter:
    """Token bucket per principal: holds up to ``limit`` requests, refills ``limit`` per minute."""
    clock: Callable[[], float] = time.monotonic
    _buckets: Dict[str, _Bucket] = field(default_factory=dict)
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def check(self, principal: str, limit_per_min: int) -> Tuple[bool, float]:
        """(allowed, seconds until the next request would be allowed)."""
        if limit_per_min <= 0:
            return True, 0.0
        now = self.clock()
        rate = limit_per_min / 60.0
        with self._lock:
            b = self._buckets.get(principal)
            if b is None:
                b = self._buckets[principal] = _Bucket(float(limit_per_min), now)
            b.tokens = min(float(limit_per_min), b.tokens + (now - b.updated) * rate)
            b.updated = now
            if b.tokens >= 1.0:
                b.tokens -= 1.0
                return True, 0.0
            return False, (1.0 - b.tokens) / rate


@dataclass
class Decision:
    allowed: bool
    principal: str
    status: int = 200
    detail: str = ""
    retry_after_s: float = 0.0


class Security:
    def __init__(self, keys: List[ApiKey], anonymous_read: bool, default_limit: int,
                 limiter: Optional[RateLimiter] = None):
        self.keys = keys
        self.anonymous_read = anonymous_read
        self.default_limit = default_limit
        self.limiter = limiter or RateLimiter()

    @classmethod
    def from_env(cls) -> "Security":
        limit = int(os.getenv("RATE_LIMIT_PER_MIN", "600"))
        return cls(parse_keys(os.getenv("API_KEYS", ""), limit),
                   os.getenv("API_ANONYMOUS_READ", "false").lower() == "true", limit)

    @property
    def enabled(self) -> bool:
        return bool(self.keys)

    def _match(self, presented: str) -> Optional[ApiKey]:
        found = None
        for k in self.keys:  # check every key: timing does not reveal which one matched
            if hmac.compare_digest(k.key.encode(), presented.encode()):
                found = k
        return found

    def decide(self, method: str, path: str, presented: Optional[str], client_ip: str) -> Decision:
        if path in PUBLIC_PATHS:
            return Decision(True, "public")
        key = self._match(presented) if presented else None
        if presented and key is None and self.enabled:
            return Decision(False, "invalid-key", 401, "invalid API key")
        if key is not None:
            principal, limit = key.name, key.limit_per_min
        elif not self.enabled or (self.anonymous_read and method in ("GET", "HEAD")):
            principal, limit = f"anon:{client_ip}", self.default_limit
        else:
            return Decision(False, "anonymous", 401, f"missing {HEADER} header")
        ok, wait = self.limiter.check(principal, limit)
        if not ok:
            return Decision(False, principal, 429, "rate limit exceeded", wait)
        return Decision(True, principal)
