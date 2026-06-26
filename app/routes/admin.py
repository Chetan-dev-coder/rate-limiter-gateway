"""
Admin & Monitoring Routes — Rate limit status, circuit breaker management, metrics.
"""

import logging
from fastapi import APIRouter, HTTPException
from fastapi.responses import PlainTextResponse
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST

from app.middleware.rate_limiter import limiter
from app.middleware.circuit_breaker import circuit_breakers, CircuitState
from app.monitoring.metrics import update_circuit_state
from app.config import get_settings

logger = logging.getLogger(__name__)
router = APIRouter(tags=["Admin & Monitoring"])
settings = get_settings()


@router.get("/metrics", response_class=PlainTextResponse)
def prometheus_metrics():
    """
    Prometheus metrics endpoint.
    Scraped by Prometheus every 15s. Visualized in Grafana dashboards.

    Key metrics:
    - gateway_requests_total: Request counts by endpoint and status
    - gateway_request_duration_seconds: Latency histogram (p50, p95, p99)
    - gateway_rate_limit_hits_total: Rate limit rejection counts
    - gateway_circuit_breaker_state: Current CB state per service
    - gateway_downstream_request_duration_seconds: Downstream latency
    """
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@router.get("/admin/rate-limit/status/{identifier}")
def get_rate_limit_status(identifier: str):
    """Get current token bucket status for a specific identifier."""
    status = limiter.get_bucket_status(identifier)
    return status


@router.post("/admin/rate-limit/reset/{identifier}")
def reset_rate_limit(identifier: str):
    """Reset rate limit bucket for an identifier (admin operation)."""
    try:
        r = limiter._get_redis()
        r.delete(f"rate_limit:{identifier}")
        return {"message": f"Rate limit reset for {identifier}"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/admin/circuit-breakers")
def get_circuit_breakers():
    """Get status of all circuit breakers."""
    statuses = []
    for name, cb in circuit_breakers.items():
        status = cb.get_status()
        update_circuit_state(name, status.state.value)
        statuses.append({
            "service": name,
            "state": status.state.value,
            "failure_count": status.failure_count,
            "success_count": status.success_count,
            "last_failure_time": status.last_failure_time,
            "next_attempt_time": status.next_attempt_time,
            "healthy": status.state == CircuitState.CLOSED
        })
    return {"circuit_breakers": statuses}


@router.post("/admin/circuit-breakers/{service}/reset")
def reset_circuit_breaker(service: str):
    """Manually reset a circuit breaker to CLOSED state."""
    cb = circuit_breakers.get(service)
    if not cb:
        raise HTTPException(status_code=404, detail=f"Service '{service}' not found")
    cb.reset()
    update_circuit_state(service, CircuitState.CLOSED.value)
    return {"message": f"Circuit breaker for '{service}' reset to CLOSED", "state": "CLOSED"}


@router.post("/admin/circuit-breakers/{service}/trip")
def trip_circuit_breaker(service: str):
    """Manually trip a circuit breaker to OPEN state (for testing)."""
    cb = circuit_breakers.get(service)
    if not cb:
        raise HTTPException(status_code=404, detail=f"Service '{service}' not found")
    for _ in range(settings.CB_FAILURE_THRESHOLD):
        cb.record_failure()
    update_circuit_state(service, cb.get_status().state.value)
    return {"message": f"Circuit breaker for '{service}' tripped to OPEN", "state": "OPEN"}


@router.get("/admin/dashboard")
def dashboard():
    """High-level gateway health dashboard."""
    cb_statuses = {}
    for name, cb in circuit_breakers.items():
        status = cb.get_status()
        cb_statuses[name] = status.state.value

    all_healthy = all(s == CircuitState.CLOSED.value for s in cb_statuses.values())

    return {
        "gateway": "Distributed Rate Limiter & API Gateway",
        "status": "healthy" if all_healthy else "degraded",
        "circuit_breakers": cb_statuses,
        "rate_limiting": {
            "algorithm": "Token Bucket",
            "per_ip_limit": f"{settings.PER_IP_RATE_LIMIT} req/min",
            "per_user_limit": f"{settings.PER_USER_RATE_LIMIT} req/min",
            "backend": "Redis"
        },
        "observability": {
            "prometheus": "/metrics",
            "grafana": "http://localhost:3000"
        }
    }
