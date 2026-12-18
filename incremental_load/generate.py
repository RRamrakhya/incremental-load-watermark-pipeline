"""Deterministic synthetic 'orders' data for the demo and the tests."""
from __future__ import annotations

import datetime as dt
import random
import sqlite3

from .pipeline import TS_FORMAT, TableConfig

STATUSES = ["created", "paid", "shipped", "delivered", "cancelled"]

SOURCE_DDL = """
CREATE TABLE IF NOT EXISTS orders (
    order_id    INTEGER PRIMARY KEY,
    customer_id INTEGER NOT NULL,
    status      TEXT NOT NULL,
    amount      REAL NOT NULL,
    updated_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_orders_updated_at ON orders(updated_at);
"""
TARGET_DDL = SOURCE_DDL.replace("orders", "dw_orders").replace("ix_dw_orders_updated_at", "ix_dw_orders_updated")

ORDERS_CONFIG = TableConfig(
    name="orders",
    source_table="orders",
    target_table="dw_orders",
    key="order_id",
    cursor="updated_at",
    columns=("order_id", "customer_id", "status", "amount", "updated_at"),
    checksum_column="amount",
)


def _ts(day: dt.date, rng: random.Random) -> str:
    base = dt.datetime.combine(day, dt.time.min) + dt.timedelta(seconds=rng.randrange(86_400))
    return base.strftime(TS_FORMAT)


def create_schemas(source: sqlite3.Connection, target: sqlite3.Connection) -> None:
    source.executescript(SOURCE_DDL)
    target.executescript(TARGET_DDL)


def seed_orders(source: sqlite3.Connection, n: int, day: dt.date, rng: random.Random) -> None:
    rows = [(i, rng.randrange(1, max(2, n // 5)), "created", round(rng.uniform(5, 500), 2), _ts(day, rng))
            for i in range(1, n + 1)]
    source.executemany("INSERT INTO orders VALUES (?,?,?,?,?)", rows)


def apply_changes(source: sqlite3.Connection, day: dt.date, n_updates: int, n_inserts: int, rng: random.Random) -> None:
    """Simulate a day of OLTP activity: status changes on existing orders plus brand-new orders."""
    max_id = source.execute("SELECT MAX(order_id) FROM orders").fetchone()[0]
    for oid in rng.sample(range(1, max_id + 1), n_updates):
        status = rng.choice(STATUSES[1:])
        source.execute("UPDATE orders SET status = ?, updated_at = ? WHERE order_id = ?", (status, _ts(day, rng), oid))
    rows = [(max_id + i, rng.randrange(1, max(2, max_id // 5)), "created", round(rng.uniform(5, 500), 2), _ts(day, rng))
            for i in range(1, n_inserts + 1)]
    source.executemany("INSERT INTO orders VALUES (?,?,?,?,?)", rows)


def insert_late_row(source: sqlite3.Connection, updated_at: str, amount: float = 99.0) -> int:
    """Insert a row whose updated_at is in the past (e.g. a replicated transaction that committed late)."""
    oid = source.execute("SELECT MAX(order_id) FROM orders").fetchone()[0] + 1
    source.execute("INSERT INTO orders VALUES (?,?,?,?,?)", (oid, 1, "paid", amount, updated_at))
    return oid
