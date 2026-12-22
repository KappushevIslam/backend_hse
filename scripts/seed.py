import os

import psycopg2

DSN = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw")
ITEMS_QTY = 1000


def main() -> None:
    with psycopg2.connect(DSN) as conn, conn.cursor() as cur:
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
