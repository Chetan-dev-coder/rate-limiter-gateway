from pydantic_settings import BaseSettings
from functools import lru_cache


class Settings(BaseSettings):
    REDIS_URL: str = "redis://localhost:6379"

    # Rate limiting defaults
    DEFAULT_RATE_LIMIT: int = 100        # requests
    DEFAULT_RATE_WINDOW: int = 60        # seconds
    PER_IP_RATE_LIMIT: int = 200
    PER_USER_RATE_LIMIT: int = 1000

    # Circuit breaker
    CB_FAILURE_THRESHOLD: int = 5        # failures before OPEN
    CB_RECOVERY_TIMEOUT: int = 30        # seconds before HALF-OPEN
    CB_SUCCESS_THRESHOLD: int = 3        # successes to close from HALF-OPEN

    # Downstream services
    SERVICE_A_URL: str = "http://service-a:8001"
    SERVICE_B_URL: str = "http://service-b:8002"

    # Prometheus
    METRICS_PORT: int = 9090

    ENVIRONMENT: str = "development"

    class Config:
        env_file = ".env"


@lru_cache()
def get_settings() -> Settings:
    return Settings()
