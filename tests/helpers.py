import asyncio
import os

import asyncpg
from prometheus_client import REGISTRY

from repositories.items import ItemRepository
from repositories.users import UserRepository

DSN = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw")


def run(coro):
    return asyncio.run(coro)


def sample(name: str, labels: dict[str, str] | None = None) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0.0


async def reseed() -> dict[str, int]:
    """Чистит все таблицы и создает двух продавцов и три объявления."""
    conn = await asyncpg.connect(DSN)
    try:
        await conn.execute(
            "TRUNCATE moderation_results, outbox, processed_events, items, users"
            " RESTART IDENTITY CASCADE"
        )
        users = UserRepository(conn)
        items = ItemRepository(conn)
        verified = await users.create("Иван", "Петров", True)
        unverified = await users.create("Петр", "Иванов", False)
        bad = await items.create(unverified, "Ноутбук", "Без фото", 3, 0)
        good_images = await items.create(unverified, "Стул", "С фото", 3, 2)
        good_verified = await items.create(verified, "Стол", "Без фото", 3, 0)
        return {
            "verified": verified,
            "unverified": unverified,
            "bad": bad,
            "good_images": good_images,
            "good_verified": good_verified,
        }
    finally:
        await conn.close()
