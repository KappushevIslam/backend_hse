import os


def _float_env(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


def model_delay_min_s() -> float:
    return _float_env("MODEL_DELAY_MIN_S", 0.1)


def model_delay_max_s() -> float:
    return _float_env("MODEL_DELAY_MAX_S", 6.0)


def model_failure_rate() -> float:
    return _float_env("MODEL_FAILURE_RATE", 0.0)


def model_timeout_s() -> float:
    return _float_env("MODEL_TIMEOUT_S", 3.0)


def redis_timeout_s() -> float:
    return _float_env("REDIS_TIMEOUT_S", 0.2)


def pool_acquire_timeout_s() -> float:
    return _float_env("POOL_ACQUIRE_TIMEOUT_S", 1.0)


def model_max_concurrency() -> int:
    return max(1, int(os.getenv("MODEL_MAX_CONCURRENCY", "10")))


def model_queue_timeout_s() -> float:
    return max(0.0, _float_env("MODEL_QUEUE_TIMEOUT_S", 0.5))
