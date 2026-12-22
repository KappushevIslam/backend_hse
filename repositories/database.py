import asyncio
import os

import asyncpg

from config import pool_acquire_timeout_s

_pool: asyncpg.Pool | None = None


def dsn() -> str:
    return os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw")


def _dsn() -> str:
    return dsn()


async def get_pool() -> asyncpg.Pool:
    global _pool
    if _pool is None:
        try:
            async with asyncio.timeout(max(0.05, pool_acquire_timeout_s() * 2)):
                _pool = await asyncpg.create_pool(
                    _dsn(), timeout=pool_acquire_timeout_s(), command_timeout=pool_acquire_timeout_s()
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
