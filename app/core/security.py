import time
from collections import defaultdict, deque
from typing import ClassVar

from fastapi import Header, HTTPException, Request

from app.core.config import settings


def client_ip(request: Request) -> str:
    """Real client IP. On Vercel the edge sets x-real-ip / x-forwarded-for (not spoofable there)."""
    real = request.headers.get("x-real-ip")
    if real:
        return real.strip()
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


class RateLimit:
    """Sliding-window, per-IP rate limit used as a FastAPI dependency.

    State is per process, so on serverless it is a first line of defence; the database-backed
    hourly cap in the incidents router is the global backstop.
    """

    enabled: ClassVar[bool] = settings.rate_limit_enabled
    _instances: ClassVar[list["RateLimit"]] = []

    def __init__(self, name: str, *rules: tuple[int, int]) -> None:
        self.name = name
        self.rules = rules  # (max_requests, window_seconds)
        self._hits: dict[str, deque[float]] = defaultdict(deque)
        RateLimit._instances.append(self)

    async def __call__(self, request: Request) -> None:
        if not RateLimit.enabled:
            return
        now = time.monotonic()
        hits = self._hits[client_ip(request)]
        longest = max(window for _, window in self.rules)
        while hits and now - hits[0] > longest:
            hits.popleft()
        for limit, window in self.rules:
            in_window = [t for t in hits if now - t <= window]
            if len(in_window) >= limit:
                retry = int(window - (now - in_window[0])) + 1
                raise HTTPException(
                    status_code=429,
                    detail=f"Rate limit exceeded: {limit} per {window}s",
                    headers={"Retry-After": str(retry)},
                )
        hits.append(now)

    @classmethod
    def reset_all(cls) -> None:
        for instance in cls._instances:
            instance._hits.clear()


create_incident_limit = RateLimit("create_incident", (6, 60), (30, 3600))
mutate_limit = RateLimit("mutate", (30, 60))
reset_limit = RateLimit("reset", (3, 60))
geocode_limit = RateLimit("geocode", (20, 60))


async def verify_api_key(x_api_key: str = Header(default="")):
    if settings.api_key and x_api_key != settings.api_key:
        raise HTTPException(status_code=403, detail="Invalid API key")
