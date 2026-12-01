"""Warehouse abstraction supporting local SQLite execution and optional BigQuery."""

import sqlite3
from typing import List, Optional, Tuple

from src.pipeline.ingest import OrderRecord


class LocalWarehouse:
    """SQLite-backed warehouse simulating BigQuery staging, mart, and watermark tables."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self.conn = sqlite3.connect(db_path)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        cur = self.conn.cursor()
        cur.executescript(
            """
            CREATE TABLE IF NOT EXISTS pipeline_watermarks (
                pipeline_name TEXT PRIMARY KEY,
                last_updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS stg_orders (
                order_id TEXT PRIMARY KEY,
                customer_id TEXT NOT NULL,
                order_date TEXT NOT NULL,
                region TEXT NOT NULL,
                status TEXT NOT NULL,
                amount_usd REAL NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS fact_orders (
                order_id TEXT PRIMARY KEY,
                customer_id TEXT NOT NULL,
                order_date TEXT NOT NULL,
                region TEXT NOT NULL,
                status TEXT NOT NULL,
                amount_usd REAL NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS daily_revenue_summary (
                order_date TEXT NOT NULL,
                region TEXT NOT NULL,
                order_count INTEGER NOT NULL,
                total_revenue_usd REAL NOT NULL,
                PRIMARY KEY (order_date, region)
            );
            """
        )
        self.conn.commit()

    def get_watermark(self, pipeline_name: str) -> Optional[str]:
        row = self.conn.execute(
            "SELECT last_updated_at FROM pipeline_watermarks WHERE pipeline_name = ?",
            (pipeline_name,),
        ).fetchone()
        return row["last_updated_at"] if row else None

    def set_watermark(self, pipeline_name: str, watermark: str) -> None:
        self.conn.execute(
            """
            INSERT INTO pipeline_watermarks (pipeline_name, last_updated_at)
            VALUES (?, ?)
            ON CONFLICT(pipeline_name) DO UPDATE SET last_updated_at = excluded.last_updated_at
            """,
            (pipeline_name, watermark),
        )
        self.conn.commit()

    def load_staging(self, records: List[OrderRecord], mode: str) -> int:
        cur = self.conn.cursor()
        if mode == "full_refresh":
            cur.execute("DELETE FROM stg_orders")
            cur.execute("DELETE FROM fact_orders")
            cur.execute("DELETE FROM pipeline_watermarks WHERE pipeline_name = 'orders_elt'")

        for rec in records:
            cur.execute(
                """
                INSERT INTO stg_orders (
                    order_id, customer_id, order_date, region, status, amount_usd, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(order_id) DO UPDATE SET
                    customer_id = excluded.customer_id,
                    order_date = excluded.order_date,
                    region = excluded.region,
                    status = excluded.status,
                    amount_usd = excluded.amount_usd,
                    updated_at = excluded.updated_at
                """,
                (
                    rec.order_id,
                    rec.customer_id,
                    rec.order_date,
                    rec.region,
                    rec.status,
                    rec.amount_usd,
                    rec.updated_at,
                ),
            )
        self.conn.commit()
        return len(records)

    def transform_marts(self) -> None:
        cur = self.conn.cursor()
        cur.executescript(
            """
            INSERT INTO fact_orders (
                order_id, customer_id, order_date, region, status, amount_usd, updated_at
            )
            SELECT order_id, customer_id, order_date, region, status, amount_usd, updated_at
            FROM stg_orders
            ON CONFLICT(order_id) DO UPDATE SET
                customer_id = excluded.customer_id,
                order_date = excluded.order_date,
                region = excluded.region,
                status = excluded.status,
                amount_usd = excluded.amount_usd,
                updated_at = excluded.updated_at;

            DELETE FROM daily_revenue_summary;

            INSERT INTO daily_revenue_summary (order_date, region, order_count, total_revenue_usd)
            SELECT
                order_date,
                region,
                COUNT(*) AS order_count,
                ROUND(SUM(amount_usd), 2) AS total_revenue_usd
            FROM fact_orders
            WHERE status != 'CANCELLED'
            GROUP BY order_date, region;
            """
        )
        self.conn.commit()

    def get_fact_totals(self) -> Tuple[int, float]:
        row = self.conn.execute(
            "SELECT COUNT(*) AS cnt, COALESCE(ROUND(SUM(amount_usd), 2), 0.0) AS rev FROM fact_orders"
        ).fetchone()
        return int(row["cnt"]), float(row["rev"])

    def close(self) -> None:
        self.conn.close()
