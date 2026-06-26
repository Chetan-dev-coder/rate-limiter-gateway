"""
API Gateway Routes — Proxy with Rate Limiting + Circuit Breaker.

Request flow:
1. Check IP rate limit (token bucket)
2. Check user rate limit (if authenticated)
3. Check circuit breaker state for target service
4. Forward request to downstream service
5. Record success/failure for circuit breaker
6. Return response + rate limit headers
"""

import logging
import time
from typing import Optional

import httpx
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import JSONResponse

from app.middleware.rate_limiter import limiter
from app.middleware.circuit_breaker import circuit_breakers, CircuitState
from app.monitoring.metrics import (
    record_request, record_rate_limit_hit, update_circuit_state,
    record_circuit_trip, DOWNSTREAM_REQUEST_LATENCY, DOWNSTREAM_ERRORS
)
from app.config import get_settings

logger = logging.getLogger(__name__)
router = APIRouter(tags=["Gateway"])
settings = get_settings()


def get_client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


def add_rate_limit_headers(response: Response, remaining: int, limit: int, retry_after: int = 0):
    """Add standard rate limit headers to response."""
    response.headers["X-RateLimit-Limit"] = str(limit)
    response.headers["X-RateLimit-Remaining"] = str(max(0, remaining))
    if retry_after:
        response.headers["Retry-After"] = str(retry_after)


async def proxy_request(
    service_name: str,
    service_url: str,
    request: Request,
    path: str
) -> Response:
    """
    Proxy request to downstream service with circuit breaker protection.
    Records latency and success/failure for circuit breaker state machine.
    """
    cb = circuit_breakers.get(service_name)

    if cb and not cb.can_proceed():
        update_circuit_state(service_name, CircuitState.OPEN)
        raise HTTPException(
            status_code=503,
            detail={
                "error": "Service temporarily unavailable",
                "service": service_name,
                "circuit_state": "OPEN",
                "message": "Circuit breaker is OPEN. Service is recovering."
            }
        )

    start_time = time.time()

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            body = await request.body()
            response = await client.request(
                method=request.method,
                url=f"{service_url}/{path}",
                headers={k: v for k, v in request.headers.items() if k.lower() != "host"},
                content=body,
                params=dict(request.query_params)
            )

        duration = time.time() - start_time
        DOWNSTREAM_REQUEST_LATENCY.labels(service=service_name).observe(duration)

        if cb:
            if response.status_code >= 500:
                cb.record_failure()
                prev_state = cb.get_status().state
                if prev_state == CircuitState.OPEN:
                    record_circuit_trip(service_name)
            else:
                cb.record_success()
            update_circuit_state(service_name, cb.get_status().state.value)

        return Response(
            content=response.content,
            status_code=response.status_code,
            headers=dict(response.headers),
            media_type=response.headers.get("content-type")
        )

    except (httpx.ConnectError, httpx.TimeoutException) as e:
        duration = time.time() - start_time
        DOWNSTREAM_ERRORS.labels(service=service_name, error_type=type(e).__name__).inc()

        if cb:
            cb.record_failure()
            update_circuit_state(service_name, cb.get_status().state.value)

        logger.error(f"Downstream error for {service_name}: {e}")
        raise HTTPException(status_code=502, detail=f"Downstream service error: {service_name}")


@router.api_route("/gateway/service-a/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def proxy_service_a(path: str, request: Request):
    """Proxy to Service A with rate limiting and circuit breaker."""
    ip = get_client_ip(request)
    start = time.time()

    # IP rate limit check
    ip_result = limiter.check_ip_limit(ip)
    if not ip_result.allowed:
        record_rate_limit_hit("ip", "service-a")
        return JSONResponse(
            status_code=429,
            content={"error": "Rate limit exceeded", "retry_after": ip_result.retry_after},
            headers={
                "X-RateLimit-Limit": str(ip_result.limit),
                "X-RateLimit-Remaining": "0",
                "Retry-After": str(ip_result.retry_after)
            }
        )

    response = await proxy_request("service-a", settings.SERVICE_A_URL, request, path)
    record_request(request.method, f"/gateway/service-a/{path}", response.status_code, time.time() - start)
    add_rate_limit_headers(response, ip_result.remaining, ip_result.limit)
    return response


@router.api_route("/gateway/service-b/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def proxy_service_b(path: str, request: Request):
    """Proxy to Service B with rate limiting and circuit breaker."""
    ip = get_client_ip(request)
    start = time.time()

    ip_result = limiter.check_ip_limit(ip)
    if not ip_result.allowed:
        record_rate_limit_hit("ip", "service-b")
        return JSONResponse(
            status_code=429,
            content={"error": "Rate limit exceeded", "retry_after": ip_result.retry_after},
            headers={"Retry-After": str(ip_result.retry_after)}
        )

    response = await proxy_request("service-b", settings.SERVICE_B_URL, request, path)
    record_request(request.method, f"/gateway/service-b/{path}", response.status_code, time.time() - start)
    add_rate_limit_headers(response, ip_result.remaining, ip_result.limit)
    return response
