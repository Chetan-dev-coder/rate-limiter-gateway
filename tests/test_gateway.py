"""
Tests for Distributed Rate Limiter & API Gateway.
Covers: token bucket algorithm, circuit breaker state machine, metrics.
"""

import time
import pytest
from unittest.mock import MagicMock, patch


# ─── Token Bucket Rate Limiter Tests ─────────────────────────────────────────

class TestTokenBucket:
    def test_rate_limit_result_allowed(self):
        from app.middleware.rate_limiter import RateLimitResult
        result = RateLimitResult(allowed=True, remaining=99, limit=100, identifier="ip:127.0.0.1")
        assert result.allowed is True
        assert result.remaining == 99

    def test_rate_limit_result_denied(self):
        from app.middleware.rate_limiter import RateLimitResult
        result = RateLimitResult(allowed=False, remaining=0, retry_after=5, limit=100, identifier="ip:127.0.0.1")
        assert result.allowed is False
        assert result.retry_after == 5

    def test_rate_limiter_fail_open_on_redis_error(self):
        """If Redis is down, requests should be allowed (fail open)."""
        from app.middleware.rate_limiter import TokenBucketLimiter
        lim = TokenBucketLimiter()
        mock_redis = MagicMock()
        import redis as redis_lib
        mock_redis.script_load.side_effect = redis_lib.RedisError("Connection refused")
        with patch.object(lim, '_get_redis', return_value=mock_redis):
            result = lim.check_rate_limit("test", 100, 1.0)
            assert result.allowed is True  # Fail open

    def test_check_ip_limit_uses_correct_key(self):
        from app.middleware.rate_limiter import TokenBucketLimiter
        lim = TokenBucketLimiter()
        results = []

        def mock_check(identifier, capacity, refill_rate, requested=1):
            results.append(identifier)
            from app.middleware.rate_limiter import RateLimitResult
            return RateLimitResult(allowed=True, remaining=100, identifier=identifier)

        with patch.object(lim, 'check_rate_limit', side_effect=mock_check):
            lim.check_ip_limit("192.168.1.1")
            assert results[0] == "ip:192.168.1.1"

    def test_check_user_limit_uses_correct_key(self):
        from app.middleware.rate_limiter import TokenBucketLimiter
        lim = TokenBucketLimiter()
        results = []

        def mock_check(identifier, capacity, refill_rate, requested=1):
            results.append(identifier)
            from app.middleware.rate_limiter import RateLimitResult
            return RateLimitResult(allowed=True, remaining=100, identifier=identifier)

        with patch.object(lim, 'check_rate_limit', side_effect=mock_check):
            lim.check_user_limit("user42")
            assert results[0] == "user:user42"

    def test_rate_limit_result_fields(self):
        from app.middleware.rate_limiter import RateLimitResult
        r = RateLimitResult(allowed=True, remaining=50, retry_after=0, limit=100, identifier="test")
        assert r.limit == 100
        assert r.identifier == "test"
        assert r.retry_after == 0


# ─── Circuit Breaker Tests ────────────────────────────────────────────────────

class TestCircuitBreaker:
    def _make_cb(self, name="test-service"):
        from app.middleware.circuit_breaker import CircuitBreaker
        cb = CircuitBreaker(name)
        # Mock Redis
        mock_redis = MagicMock()
        mock_redis.hgetall.return_value = {}
        mock_redis.hset.return_value = True
        mock_redis.expire.return_value = True
        cb._redis = mock_redis
        return cb, mock_redis

    def test_initial_state_is_closed(self):
        from app.middleware.circuit_breaker import CircuitBreaker, CircuitState
        cb, mock_redis = self._make_cb()
        mock_redis.hgetall.return_value = {}
        status = cb.get_status()
        assert status.state == CircuitState.CLOSED

    def test_can_proceed_when_closed(self):
        from app.middleware.circuit_breaker import CircuitBreaker, CircuitState
        cb, mock_redis = self._make_cb()
        mock_redis.hgetall.return_value = {"state": "CLOSED", "failure_count": "0"}
        assert cb.can_proceed() is True

    def test_cannot_proceed_when_open_recent(self):
        from app.middleware.circuit_breaker import CircuitBreaker, CircuitState
        cb, mock_redis = self._make_cb()
        mock_redis.hgetall.return_value = {
            "state": "OPEN",
            "failure_count": "5",
            "last_failure_time": str(time.time())  # Just failed
        }
        assert cb.can_proceed() is False

    def test_transitions_to_half_open_after_timeout(self):
        from app.middleware.circuit_breaker import CircuitBreaker, CircuitState
        cb, mock_redis = self._make_cb()
        # Last failure was 60 seconds ago (well past recovery timeout)
        mock_redis.hgetall.return_value = {
            "state": "OPEN",
            "failure_count": "5",
            "last_failure_time": str(time.time() - 60)
        }
        result = cb.can_proceed()
        assert result is True  # HALF_OPEN allows requests

    def test_can_proceed_when_half_open(self):
        from app.middleware.circuit_breaker import CircuitBreaker, CircuitState
        cb, mock_redis = self._make_cb()
        mock_redis.hgetall.return_value = {
            "state": "HALF_OPEN",
            "failure_count": "3",
            "success_count": "1"
        }
        assert cb.can_proceed() is True

    def test_record_success_in_closed_state(self):
        from app.middleware.circuit_breaker import CircuitBreaker
        cb, mock_redis = self._make_cb()
        mock_redis.hgetall.return_value = {"state": "CLOSED", "failure_count": "2", "success_count": "0"}
        cb.record_success()
        # Should call hset to reset
        assert mock_redis.hset.called

    def test_record_failure_opens_circuit(self):
        from app.middleware.circuit_breaker import CircuitBreaker, CircuitState
        cb, mock_redis = self._make_cb()
        # Already at threshold - 1 failures
        mock_redis.hgetall.return_value = {
            "state": "CLOSED",
            "failure_count": str(5 - 1),  # One away from threshold
            "last_failure_time": "0"
        }
        cb.record_failure()
        # Should have called hset with OPEN state
        call_args = mock_redis.hset.call_args
        assert call_args is not None

    def test_reset_sets_closed_state(self):
        from app.middleware.circuit_breaker import CircuitBreaker, CircuitState
        cb, mock_redis = self._make_cb()
        cb.reset()
        call_args = mock_redis.hset.call_args
        mapping = call_args[1].get('mapping', {})
        assert mapping.get('state') == CircuitState.CLOSED.value

    def test_circuit_state_enum_values(self):
        from app.middleware.circuit_breaker import CircuitState
        assert CircuitState.CLOSED == "CLOSED"
        assert CircuitState.OPEN == "OPEN"
        assert CircuitState.HALF_OPEN == "HALF_OPEN"


# ─── Metrics Tests ────────────────────────────────────────────────────────────

class TestMetrics:
    def test_record_request_does_not_raise(self):
        from app.monitoring.metrics import record_request
        record_request("GET", "/health", 200, 0.001)

    def test_record_rate_limit_hit_does_not_raise(self):
        from app.monitoring.metrics import record_rate_limit_hit
        record_rate_limit_hit("ip", "service-a")

    def test_update_circuit_state_closed(self):
        from app.monitoring.metrics import update_circuit_state, CIRCUIT_BREAKER_STATE
        update_circuit_state("test-service", "CLOSED")

    def test_update_circuit_state_open(self):
        from app.monitoring.metrics import update_circuit_state
        update_circuit_state("test-service", "OPEN")

    def test_record_circuit_trip(self):
        from app.monitoring.metrics import record_circuit_trip
        record_circuit_trip("test-service")


# ─── Config Tests ─────────────────────────────────────────────────────────────

class TestConfig:
    def test_default_rate_limits(self):
        from app.config import get_settings
        s = get_settings()
        assert s.DEFAULT_RATE_LIMIT > 0
        assert s.PER_IP_RATE_LIMIT > 0
        assert s.PER_USER_RATE_LIMIT > 0

    def test_circuit_breaker_defaults(self):
        from app.config import get_settings
        s = get_settings()
        assert s.CB_FAILURE_THRESHOLD > 0
        assert s.CB_RECOVERY_TIMEOUT > 0
        assert s.CB_SUCCESS_THRESHOLD > 0

    def test_circuit_breakers_registered(self):
        from app.middleware.circuit_breaker import circuit_breakers
        assert "service-a" in circuit_breakers
        assert "service-b" in circuit_breakers
