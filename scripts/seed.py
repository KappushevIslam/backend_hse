import sys
from pathlib import Path

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config import database_url

ITEMS_QTY = 1000


def main() -> None:
    with psycopg2.connect(database_url()) as conn, conn.cursor() as cur:
        cur.execute(
            "TRUNCATE moderation_results, outbox, processed_events, items, users"
            " RESTART IDENTITY CASCADE"
        )
        cur.execute(
            "INSERT INTO users (first_name, last_name, is_verified)"
            " VALUES ('Load', 'Seller', FALSE) RETURNING id"
        )
        seller_id = cur.fetchone()[0]
        cur.execute(
            "INSERT INTO items (seller_id, name, description, category, images_qty)"
            " SELECT %s, 'Load item ' || g, 'seed', g %% 5, g %% 3"
            " FROM generate_series(1, %s) g",
            (seller_id, ITEMS_QTY),
        )
    print(f"seeded {ITEMS_QTY} items: item_id 1..{ITEMS_QTY}")


if __name__ == "__main__":
    main()
