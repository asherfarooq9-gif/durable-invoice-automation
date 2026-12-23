"""What every HTTP service here shares: health, readiness, metrics, body limits, auth and error shape."""

import hashlib
import hmac
import logging
import time
from collections.abc import Awaitable, Callable, Mapping
from typing import Annotated, Any

from fastapi import FastAPI, Header, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from starlette.exceptions import HTTPException as StarletteHTTPException

from invoiceflow.config import ApiKey

MAX_BODY_BYTES = 64 * 1024
REQUESTS = Counter("http_requests_total", "HTTP requests", ["service", "method", "route", "status"])
LATENCY = Histogram("http_request_seconds", "HTTP request duration", ["service", "route"])
logger = logging.getLogger(__name__)


def failure(status: int, message: str) -> JSONResponse:
    return JSONResponse({"success": False, "data": None, "error": message, "meta": None}, status)


def _body_refusal(request: Request) -> JSONResponse | None:
    """The HTTP server enforces Content-Length, so checking the header is enough once chunked is refused."""
    if "transfer-encoding" in request.headers:
        return failure(411, "Content-Length is required")
    length = request.headers.get("content-length", "0")
    if not length.isdecimal() or int(length) > MAX_BODY_BYTES:
        return failure(413, f"body must be at most {MAX_BODY_BYTES} bytes")
    return None


def _add_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(StarletteHTTPException)
    async def http_error(_: Request, error: StarletteHTTPException) -> JSONResponse:
        return failure(error.status_code, str(error.detail))

    @app.exception_handler(RequestValidationError)
    async def invalid(_: Request, error: RequestValidationError) -> JSONResponse:
        messages = [f"{'.'.join(map(str, item['loc']))}: {item['msg']}" for item in error.errors()]
        return failure(422, "; ".join(messages))


def create_app(service: str, ready: Callable[[], Awaitable[None]], **options: Any) -> FastAPI:
    app = FastAPI(title=service, **options)
    _add_error_handlers(app)

    @app.middleware("http")
    async def guard(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
        started = time.perf_counter()
        response = _body_refusal(request) or await call_next(request)
        route = getattr(request.scope.get("route"), "path", "unmatched")
        REQUESTS.labels(service, request.method, route, response.status_code).inc()
        LATENCY.labels(service, route).observe(time.perf_counter() - started)
        return response

    @app.get("/healthz", include_in_schema=False)
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz", include_in_schema=False)
    async def readyz() -> dict[str, str]:
        try:
            await ready()
        except Exception as error:
            logger.warning("not ready", extra={"error": repr(error)})
            raise HTTPException(503, "not ready") from error
        return {"status": "ready"}

    @app.get("/metrics", include_in_schema=False)
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


def authenticator(keys: Mapping[str, ApiKey]) -> Callable[[str], Awaitable[str]]:
    """Return a dependency giving the caller's name. Every key is compared, each in constant time."""

    async def authenticate(authorization: Annotated[str, Header()] = "") -> str:
        scheme, _, token = authorization.partition(" ")
        digest = hashlib.sha256(token.encode()).hexdigest()
        names = [name for name, key in keys.items() if hmac.compare_digest(key.sha256, digest)]
        if scheme.lower() != "bearer" or not names:
            raise HTTPException(401, "invalid API key")
        return names[0]

    return authenticate
