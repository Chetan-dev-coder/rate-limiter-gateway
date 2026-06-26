"""
Redis-backed Token Bucket Rate Limiter.

How Token Bucket works:
- Each user/IP gets a "bucket" with a max capacity of tokens.
- Tokens refill at a fixed rate (e.g. 100 tokens per 60 seconds).
- Each request consumes 1 token.
- If bucket is empty → request is REJECTED (429).
- Advantage over fixed window: allows short bursts while enforcing avg rate.

Why Redis for distributed rate limiting?
- Single source of truth across multiple API gateway instances.
- Atomic Lua scripts prevent race conditions.
- TTL-based auto-cleanup — no manual housekeeping.

Lua script ensures atomicity:
- Redis executes the entire script as a single atomic operation.
- No race condition between CHECK and DECREMENT.
"""

import logging
import time
from dataclasses import dataclass
from typing import Optional

import redis

from app.config import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()

# Lua script for atomic token bucket operation
# Returns: [allowed (0/1), remaining_tokens, retry_after_seconds]
TOKEN_BUCKET_SCRIPT = """
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])

local bucket = redis.call('HMGET', key, 'tokens', 'last_refill')
local tokens = tonumber(bucket[1])
local last_refill = tonumber(bucket[2])

if tokens == nil then
    tokens = capacity
    last_refill = now
end

-- Refill tokens based on elapsed time
local elapsed = now - last_refill
local refill = math.floor(elapsed * refill_rate)
tokens = math.min(capacity, tokens + refill)
last_refill = now

if tokens >= requested then
    tokens = tokens - requested
    redis.call('HMSET', key, 'tokens', tokens, 'last_refill', last_refill)
    redis.call('EXPIRE', key, 3600)
    return {1, tokens, 0}
else
    redis.call('HMSET', key, 'tokens', tokens, 'last_refill', last_refill)
    redis.call('EXPIRE', key, 3600)
    local retry_after = math.ceil((requested - tokens) / refill_rate)
    return {0, tokens, retry_after}
end
"""

# Sliding window rate limiter script (alternative algorithm)
SLIDING_WINDOW_SCRIPT = """
local key = KEYS[1]
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local now = tonumber(ARGV[3])

redis.call('ZREMRANGEBYSCORE', key, 0, now - window)
local count = redis.call('ZCARD', key)

if count < limit then
    redis.call('ZADD', key, now, now .. math.random())
    redis.call('EXPIRE', key, window)
    return {1, limit - count - 1}
else
    return {0, 0}
end
"""


@dataclass
class RateLimitResult:
    allowed: bool
    remaining: int
    retry_after: int = 0
    limit: int = 0
    identifier: str = ""


class TokenBucketLimiter:
    """
    Distributed token bucket rate limiter backed by Redis.
    Supports per-user and per-IP limiting simultaneously.
    """

    def __init__(self):
        self._redis: Optional[redis.Redis] = None
        self._script_sha: Optional[str] = None

    def _get_redis(self) -> redis.Redis:
        if self._redis is None:
            self._redis = redis.from_url(
                settings.REDIS_URL,
                decode_responses=True,
                socket_connect_timeout=1,
                socket_timeout=1
            )
        return self._redis

    def _load_script(self) -> str:
        if self._script_sha is None:
            r = self._get_redis()
            self._script_sha = r.script_load(TOKEN_BUCKET_SCRIPT)
        return self._script_sha

    def check_rate_limit(
        self,
        identifier: str,
        capacity: int,
        refill_rate: float,
        requested: int = 1
    ) -> RateLimitResult:
        """
        Check rate limit using token bucket algorithm.

        Args:
            identifier: Unique key (e.g. "ip:192.168.1.1" or "user:42")
            capacity: Max tokens in bucket
            refill_rate: Tokens per second
            requested: Tokens to consume (default 1)

        Returns:
            RateLimitResult with allowed status and remaining tokens
        """
        try:
            r = self._get_redis()
            sha = self._load_script()
            now = time.time()
            key = f"rate_limit:{identifier}"

            result = r.evalsha(sha, 1, key, capacity, refill_rate, now, requested)
            allowed, remaining, retry_after = int(result[0]), int(result[1]), int(result[2])

            if not allowed:
                logger.warning(f"Rate limit exceeded for {identifier}. Retry after {retry_after}s")

            return RateLimitResult(
                allowed=bool(allowed),
                remaining=remaining,
                retry_after=retry_after,
                limit=capacity,
                identifier=identifier
            )

        except redis.RedisError as e:
            logger.error(f"Redis error in rate limiter: {e}")
            # Fail open — allow request if Redis is down
            return RateLimitResult(allowed=True, remaining=-1, identifier=identifier)

    def check_ip_limit(self, ip: str) -> RateLimitResult:
        """Per-IP rate limiting: 200 req/min."""
        return self.check_rate_limit(
            f"ip:{ip}",
            capacity=settings.PER_IP_RATE_LIMIT,
            refill_rate=settings.PER_IP_RATE_LIMIT / 60.0
        )

    def check_user_limit(self, user_id: str) -> RateLimitResult:
        """Per-user rate limiting: 1000 req/min."""
        return self.check_rate_limit(
            f"user:{user_id}",
            capacity=settings.PER_USER_RATE_LIMIT,
            refill_rate=settings.PER_USER_RATE_LIMIT / 60.0
        )

    def check_endpoint_limit(self, endpoint: str, ip: str) -> RateLimitResult:
        """Per-endpoint rate limiting for sensitive routes."""
        return self.check_rate_limit(
            f"endpoint:{endpoint}:{ip}",
            capacity=settings.DEFAULT_RATE_LIMIT,
            refill_rate=settings.DEFAULT_RATE_LIMIT / 60.0
        )

    def get_bucket_status(self, identifier: str) -> dict:
        """Get current bucket status for monitoring."""
        try:
            r = self._get_redis()
            key = f"rate_limit:{identifier}"
            bucket = r.hgetall(key)
            return {
                "identifier": identifier,
                "tokens": float(bucket.get("tokens", 0)),
                "last_refill": float(bucket.get("last_refill", 0))
            }
        except redis.RedisError:
            return {"error": "Redis unavailable"}


# Singleton instance
limiter = TokenBucketLimiter()
