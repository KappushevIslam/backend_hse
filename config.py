import os


def _float_env(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


def database_url() -> str:
    return os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw")


def redis_url() -> str:
    return os.getenv("REDIS_URL", "redis://localhost:6379/0")


def kafka_bootstrap_servers() -> str:
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def predictions_log_path() -> str:
    return os.getenv("PREDICTIONS_LOG", "logs/predictions.jsonl")


def monitor_log_path() -> str:
    return os.getenv("MONITOR_LOG", "logs/moderation_monitor.log")


def monitor_lock_path() -> str:
    return os.getenv("MONITOR_LOCK", "logs/moderation_monitor.lock")


def worker_metrics_port() -> int:
    return int(os.getenv("WORKER_METRICS_PORT", "8001"))


def relay_metrics_port() -> int:
    return int(os.getenv("RELAY_METRICS_PORT", "8002"))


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


def cleanup_outbox_retention_hours() -> float:
    return max(0.0, _float_env("CLEANUP_OUTBOX_RETENTION_HOURS", 24.0))


def cleanup_processed_events_retention_hours() -> float:
    return max(0.0, _float_env("CLEANUP_PROCESSED_EVENTS_RETENTION_HOURS", 24.0))
