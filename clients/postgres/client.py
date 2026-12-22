import asyncio

import asyncpg

from config import database_url, pool_acquire_timeout_s

_pool: asyncpg.Pool | None = None


def dsn() -> str:
    return database_url()


async def get_pool() -> asyncpg.Pool:
    global _pool
    if _pool is None:
        try:
            async with asyncio.timeout(max(0.05, pool_acquire_timeout_s() * 2)):
                _pool = await asyncpg.create_pool(
                    dsn(), timeout=pool_acquire_timeout_s(), command_timeout=pool_acquire_timeout_s()
                )
        except TimeoutError:
            _pool = None
            raise
        except Exception:
            _pool = None
            raise
    return _pool


async def close_pool() -> None:
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


def acquire_timeout() -> float:
    return pool_acquire_timeout_s()
