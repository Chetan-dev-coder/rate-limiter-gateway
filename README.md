# Distributed Rate Limiter & API Gateway

A production-grade API gateway implementing Redis-backed token bucket rate limiting, circuit breaker pattern for fault-tolerant downstream communication, and real-time observability with Grafana and Prometheus — handling 10,000+ requests/minute with sub-10ms rate limit decisions.

[![CI/CD](https://github.com/Chetan-dev-coder/rate-limiter-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/Chetan-dev-coder/rate-limiter-gateway/actions)
![Python](https://img.shields.io/badge/Python-3.11-blue)
![Redis](https://img.shields.io/badge/Redis-Token%20Bucket-red)
![Prometheus](https://img.shields.io/badge/Metrics-Prometheus%20%2B%20Grafana-orange)

---

## Architecture

```
                    ┌─────────────────────────────────────┐
                    │         API Gateway (FastAPI)         │
                    │                                       │
Client Request ────►│  1. IP Rate Limit (Token Bucket)     │
                    │  2. User Rate Limit (Token Bucket)    │
                    │  3. Circuit Breaker Check             │
                    │  4. Proxy to Downstream Service       │
                    │  5. Record Success/Failure            │
                    └──────────────┬────────────────────────┘
                                   │
              ┌────────────────────┼────────────────────┐
              │                    │                     │
    ┌─────────▼──────┐   ┌────────▼────────┐  ┌────────▼────────┐
    │     Redis       │   │   Service A     │  │   Service B     │
    │  Token Buckets  │   │  (Downstream)   │  │  (Downstream)   │
    │  CB State       │   └─────────────────┘  └─────────────────┘
    │  Rate Counters  │
    └─────────────────┘
              │
    ┌─────────▼──────┐
    │   Prometheus    │◄── scrape /metrics every 15s
    └─────────┬───────┘
              │
    ┌─────────▼──────┐
    │    Grafana      │  Dashboards: request rates, latency, CB state
    └─────────────────┘
```

---

## Core Features

### Token Bucket Rate Limiting

```
Bucket capacity: 200 tokens (per IP), 1000 tokens (per user)
Refill rate: capacity / 60 tokens per second
Each request consumes 1 token

Request arrives → enough tokens? → ALLOW (consume token)
                                 → DENY  (return 429 + Retry-After)
```

**Why Token Bucket over Fixed Window?**

| | Token Bucket | Fixed Window |
|---|---|---|
| Burst handling | ✅ Allows short bursts | ❌ Hard cutoff at limit |
| Memory | O(1) per user | O(n) per window |
| Race conditions | Atomic Lua script | Needs locking |
| Fairness | Smooth distribution | Boundary exploitation possible |

**Atomic Lua script** — Redis executes the entire check-and-decrement as a single operation. No race condition between reading and updating token count.

### Circuit Breaker

```
CLOSED ──(5 failures)──► OPEN ──(30s timeout)──► HALF-OPEN
  ▲                                                    │
  └──────(3 successes)────────────────────────────────┘
                          │
                     (any failure)
                          │
                          ▼
                        OPEN
```

**States:**
- **CLOSED**: Normal operation. All requests pass through.
- **OPEN**: Service down. Requests fail immediately (no timeout wait). Saves resources.
- **HALF-OPEN**: Recovery probe. Allows limited requests to test if service recovered.

**Why circuit breakers?**
Without them, a failing service causes all requests to hang until timeout. Thread pools exhaust. Other services fail. Cascade failure. With circuit breakers: fail fast, free resources, auto-recover.

**Redis-backed state** — circuit breaker state shared across all gateway instances in a cluster.

### Real-Time Observability (Prometheus + Grafana)

Key metrics tracked:

| Metric | Description |
|--------|-------------|
| `gateway_requests_total` | Request count by endpoint + status |
| `gateway_request_duration_seconds` | Latency histogram (p50, p95, p99) |
| `gateway_rate_limit_hits_total` | Rate limit rejections |
| `gateway_circuit_breaker_state` | CB state (0=CLOSED, 1=HALF_OPEN, 2=OPEN) |
| `gateway_circuit_breaker_trips_total` | Total CB trips |
| `gateway_downstream_request_duration_seconds` | Downstream latency |
| `gateway_active_connections` | Current active connections |

---

## Tech Stack

| Component | Technology | Purpose |
|-----------|-----------|---------|
| Gateway | FastAPI + Python 3.11 | REST API + async proxy |
| Rate Limiting | Redis + Lua scripts | Atomic token bucket, distributed |
| Circuit Breaker | Redis-backed state machine | Fault tolerance |
| Metrics | Prometheus client | Metrics collection |
| Dashboards | Grafana | Visualization |
| Proxy | httpx (async) | Downstream forwarding |
| Container | Docker + Compose | Deployment |
| CI/CD | GitHub Actions | Automated testing + build |
| Testing | Pytest | Unit + integration tests |

---

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| ANY | `/gateway/service-a/{path}` | Proxy to Service A (rate limited + CB) |
| ANY | `/gateway/service-b/{path}` | Proxy to Service B (rate limited + CB) |
| GET | `/admin/dashboard` | Gateway health dashboard |
| GET | `/admin/circuit-breakers` | All circuit breaker statuses |
| POST | `/admin/circuit-breakers/{service}/reset` | Reset CB to CLOSED |
| POST | `/admin/circuit-breakers/{service}/trip` | Manually trip CB to OPEN |
| GET | `/admin/rate-limit/status/{identifier}` | Token bucket status |
| POST | `/admin/rate-limit/reset/{identifier}` | Reset rate limit |
| GET | `/metrics` | Prometheus metrics |
| GET | `/health` | Health check |

### Rate Limit Response Headers
```
X-RateLimit-Limit: 200
X-RateLimit-Remaining: 150
Retry-After: 5   (only on 429)
X-Response-Time: 0.0023s
```

---

## Quick Start

```bash
git clone https://github.com/Chetan-dev-coder/rate-limiter-gateway
cd rate-limiter-gateway
cp .env.example .env
docker compose up --build
```

- API Gateway: http://localhost:8000/docs
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000 (admin/admin)

### Run Tests

```bash
pip install -r requirements.txt pytest-cov
pytest tests/ -v --cov=app --cov-report=term-missing
```

---

## Example Usage

```bash
# Check gateway health
curl http://localhost:8000/health

# Check circuit breaker status
curl http://localhost:8000/admin/circuit-breakers

# Check rate limit bucket
curl http://localhost:8000/admin/rate-limit/status/ip:127.0.0.1

# Manually trip circuit breaker (simulate failure)
curl -X POST http://localhost:8000/admin/circuit-breakers/service-a/trip

# Reset circuit breaker
curl -X POST http://localhost:8000/admin/circuit-breakers/service-a/reset

# View Prometheus metrics
curl http://localhost:8000/metrics
```

---

## Project Structure

```
rate-limiter-gateway/
├── app/
│   ├── main.py                      # FastAPI entry point + metrics middleware
│   ├── config.py                    # Settings from env vars
│   ├── middleware/
│   │   ├── rate_limiter.py          # Redis token bucket + Lua scripts
│   │   └── circuit_breaker.py       # Distributed circuit breaker state machine
│   ├── monitoring/
│   │   └── metrics.py               # Prometheus metrics definitions
│   └── routes/
│       ├── gateway.py               # Proxy routes with rate limiting + CB
│       └── admin.py                 # Admin + monitoring endpoints
├── tests/
│   └── test_gateway.py              # 20+ unit tests
├── prometheus.yml                   # Prometheus scrape config
├── Dockerfile
├── docker-compose.yml               # Gateway + Redis + Prometheus + Grafana
├── .github/workflows/ci.yml
└── requirements.txt
```

---

## Performance

- Sub-10ms rate limit decisions (Redis Lua script atomic operation)
- Handles 10,000+ requests/minute per instance
- Horizontal scaling: multiple gateway instances share Redis state
- Zero-downtime circuit breaker state transitions

---

## License

MIT
