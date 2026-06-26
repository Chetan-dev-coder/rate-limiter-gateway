"""
Circuit Breaker Pattern for Fault-Tolerant Downstream Service Communication.

States:
  CLOSED   → Normal operation. Requests pass through. Failures counted.
  OPEN     → Service is down. Requests rejected immediately (fail fast).
  HALF-OPEN → Recovery probe. Limited requests allowed to test if service recovered.

State transitions:
  CLOSED  → OPEN:      failure_count >= threshold
  OPEN    → HALF-OPEN: recovery_timeout elapsed
  HALF-OPEN → CLOSED:  success_count >= success_threshold
  HALF-OPEN → OPEN:    any failure

Why circuit breakers matter:
- Without CB: a failing downstream service causes all requests to hang until timeout.
  This exhausts thread pools and cascades failures to other services.
- With CB: failed service detected quickly. Requests fail fast, resources freed,
  other services unaffected. Automatic recovery probing.

Redis-backed state:
- Circuit state stored in Redis → shared across all gateway instances.
- Allows distributed circuit breaking in multi-instance deployments.
"""

import logging
import time
from dataclasses import dataclass
from enum import Enum
from typing import Optional

import redis

from app.config import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()


class CircuitState(str, Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


@dataclass
class CircuitStatus:
    service: str
    state: CircuitState
    failure_count: int
    success_count: int
    last_failure_time: Optional[float]
    next_attempt_time: Optional[float]


class CircuitBreaker:
    """
    Redis-backed distributed circuit breaker.
    State is shared across all gateway instances.
    """

    def __init__(self, service_name: str):
        self.service = service_name
        self.key = f"circuit_breaker:{service_name}"
        self._redis: Optional[redis.Redis] = None

    def _get_redis(self) -> redis.Redis:
        if self._redis is None:
            self._redis = redis.from_url(
                settings.REDIS_URL,
                decode_responses=True,
                socket_connect_timeout=1,
                socket_timeout=1
            )
        return self._redis

    def _get_state(self) -> dict:
        try:
            r = self._get_redis()
            data = r.hgetall(self.key)
            return data or {}
        except redis.RedisError:
            return {}

    def _set_state(self, state: CircuitState, failure_count: int = 0,
                   success_count: int = 0, last_failure_time: float = 0):
        try:
            r = self._get_redis()
            r.hset(self.key, mapping={
                "state": state.value,
                "failure_count": failure_count,
                "success_count": success_count,
                "last_failure_time": last_failure_time,
                "updated_at": time.time()
            })
            r.expire(self.key, 86400)
        except redis.RedisError as e:
            logger.error(f"Failed to update circuit breaker state: {e}")

    def get_status(self) -> CircuitStatus:
        data = self._get_state()
        state = CircuitState(data.get("state", CircuitState.CLOSED))
        last_failure = float(data.get("last_failure_time", 0))
        next_attempt = last_failure + settings.CB_RECOVERY_TIMEOUT if last_failure else None

        return CircuitStatus(
            service=self.service,
            state=state,
            failure_count=int(data.get("failure_count", 0)),
            success_count=int(data.get("success_count", 0)),
            last_failure_time=last_failure or None,
            next_attempt_time=next_attempt
        )

    def can_proceed(self) -> bool:
        """
        Check if request can proceed based on circuit state.
        Handles OPEN → HALF-OPEN transition automatically.
        """
        data = self._get_state()
        state = CircuitState(data.get("state", CircuitState.CLOSED))
        now = time.time()

        if state == CircuitState.CLOSED:
            return True

        if state == CircuitState.OPEN:
            last_failure = float(data.get("last_failure_time", 0))
            if now - last_failure >= settings.CB_RECOVERY_TIMEOUT:
                # Transition to HALF-OPEN — allow probe request
                logger.info(f"Circuit [{self.service}]: OPEN → HALF-OPEN (recovery probe)")
                self._set_state(CircuitState.HALF_OPEN,
                                failure_count=int(data.get("failure_count", 0)),
                                last_failure_time=last_failure)
                return True
            logger.warning(f"Circuit [{self.service}]: OPEN — request rejected (fail fast)")
            return False

        if state == CircuitState.HALF_OPEN:
            # Allow limited requests through for probing
            return True

        return True

    def record_success(self):
        """Record a successful request. May close the circuit."""
        data = self._get_state()
        state = CircuitState(data.get("state", CircuitState.CLOSED))
        success_count = int(data.get("success_count", 0)) + 1

        if state == CircuitState.HALF_OPEN:
            if success_count >= settings.CB_SUCCESS_THRESHOLD:
                logger.info(f"Circuit [{self.service}]: HALF-OPEN → CLOSED ✅")
                self._set_state(CircuitState.CLOSED)
            else:
                self._set_state(CircuitState.HALF_OPEN, success_count=success_count,
                                last_failure_time=float(data.get("last_failure_time", 0)))
        elif state == CircuitState.CLOSED:
            # Reset failure count on success
            self._set_state(CircuitState.CLOSED)

    def record_failure(self):
        """Record a failed request. May open the circuit."""
        data = self._get_state()
        state = CircuitState(data.get("state", CircuitState.CLOSED))
        failure_count = int(data.get("failure_count", 0)) + 1
        now = time.time()

        if state == CircuitState.HALF_OPEN:
            # Any failure in HALF-OPEN → back to OPEN
            logger.warning(f"Circuit [{self.service}]: HALF-OPEN → OPEN (probe failed)")
            self._set_state(CircuitState.OPEN, failure_count=failure_count, last_failure_time=now)

        elif state == CircuitState.CLOSED:
            if failure_count >= settings.CB_FAILURE_THRESHOLD:
                logger.error(f"Circuit [{self.service}]: CLOSED → OPEN 🔴 ({failure_count} failures)")
                self._set_state(CircuitState.OPEN, failure_count=failure_count, last_failure_time=now)
            else:
                self._set_state(CircuitState.CLOSED, failure_count=failure_count, last_failure_time=now)

    def reset(self):
        """Manually reset circuit to CLOSED (admin operation)."""
        self._set_state(CircuitState.CLOSED)
        logger.info(f"Circuit [{self.service}]: manually reset to CLOSED")


# Service circuit breakers
circuit_breakers: dict[str, CircuitBreaker] = {
    "service-a": CircuitBreaker("service-a"),
    "service-b": CircuitBreaker("service-b"),
}
