import time
import uuid

from fastapi import Request, Response
from loguru import logger
from starlette.middleware.base import BaseHTTPMiddleware

from app.core import metrics


class RequestTracingMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next) -> Response:
        request_id = str(uuid.uuid4())[:8]
        start = time.perf_counter()

        request.state.request_id = request_id

        try:
            response = await call_next(request)
        except Exception:
            self._count(request, 500, time.perf_counter() - start)
            raise

        duration_ms = (time.perf_counter() - start) * 1000
        self._count(request, response.status_code, duration_ms / 1000)
        response.headers["X-Request-ID"] = request_id
        response.headers["X-Response-Time"] = f"{duration_ms:.1f}ms"

        logger.info(
            "{method} {path} → {status} ({ms:.1f}ms) [{rid}]",
            method=request.method,
            path=request.url.path,
            status=response.status_code,
            ms=duration_ms,
            rid=request_id,
        )
        return response

    @staticmethod
    def _count(request: Request, status: int, seconds: float) -> None:
        # The matched route's template; requests that matched nothing share one label.
        route = getattr(request.scope.get("route"), "path", "unmatched")
        metrics.HTTP_REQUESTS.labels(request.method, route, str(status)).inc()
        metrics.HTTP_DURATION.labels(request.method, route).observe(seconds)
