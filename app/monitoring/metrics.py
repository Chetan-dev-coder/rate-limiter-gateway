"""
Prometheus Metrics for Real-Time Observability.

Metrics tracked:
- Request rates (per endpoint, per status code)
- Rate limit decisions (allowed vs rejected)
- Circuit breaker state changes
- Latency percentiles (p50, p95, p99)
- Error rates per downstream service

These metrics are scraped by Prometheus and visualized in Grafana dashboards.
"""

from prometheus_client import Counter, Histogram, Gauge, Summary, CollectorRegistry

# Use default registry
REQUEST_COUNT = Counter(
    "gateway_requests_total",
    "Total requests processed by the API gateway",
    ["method", "endpoint", "status_code"]
)

REQUEST_LATENCY = Histogram(
    "gateway_request_duration_seconds",
    "Request latency in seconds",
    ["method", "endpoint"],
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0]
)

RATE_LIMIT_HITS = Counter(
    "gateway_rate_limit_hits_total",
    "Total rate limit rejections",
    ["identifier_type", "limit_type"]
)

RATE_LIMIT_REMAINING = Gauge(
    "gateway_rate_limit_remaining_tokens",
    "Remaining tokens in rate limit bucket",
    ["identifier"]
)

CIRCUIT_BREAKER_STATE = Gauge(
    "gateway_circuit_breaker_state",
    "Circuit breaker state (0=CLOSED, 1=HALF_OPEN, 2=OPEN)",
    ["service"]
)

CIRCUIT_BREAKER_TRIPS = Counter(
    "gateway_circuit_breaker_trips_total",
    "Total circuit breaker trips (CLOSED→OPEN)",
    ["service"]
)

DOWNSTREAM_REQUEST_LATENCY = Histogram(
    "gateway_downstream_request_duration_seconds",
    "Downstream service request latency",
    ["service"],
    buckets=[0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0]
)

DOWNSTREAM_ERRORS = Counter(
    "gateway_downstream_errors_total",
    "Total downstream service errors",
    ["service", "error_type"]
)

ACTIVE_CONNECTIONS = Gauge(
    "gateway_active_connections",
    "Current active connections to the gateway"
)


def record_request(method: str, endpoint: str, status_code: int, duration: float):
    REQUEST_COUNT.labels(method=method, endpoint=endpoint, status_code=str(status_code)).inc()
    REQUEST_LATENCY.labels(method=method, endpoint=endpoint).observe(duration)


def record_rate_limit_hit(identifier_type: str, limit_type: str):
    RATE_LIMIT_HITS.labels(identifier_type=identifier_type, limit_type=limit_type).inc()


def update_circuit_state(service: str, state: str):
    state_map = {"CLOSED": 0, "HALF_OPEN": 1, "OPEN": 2}
    CIRCUIT_BREAKER_STATE.labels(service=service).set(state_map.get(state, 0))


def record_circuit_trip(service: str):
    CIRCUIT_BREAKER_TRIPS.labels(service=service).inc()
