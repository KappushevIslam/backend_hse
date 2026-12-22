from redis.asyncio import Redis

from config import redis_timeout_s, redis_url


def create_redis_client(url: str | None = None, timeout: float | None = None) -> Redis:
    """Создает асинхронный клиент Redis с декодированием ответов и таймаутами из настроек."""
    socket_timeout = redis_timeout_s() if timeout is None else timeout
    return Redis.from_url(
        url or redis_url(),
        decode_responses=True,
        socket_connect_timeout=socket_timeout,
        socket_timeout=socket_timeout,
    )
