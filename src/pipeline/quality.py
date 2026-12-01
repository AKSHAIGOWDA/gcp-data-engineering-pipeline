"""Data quality validation checks for staged and mart tables."""

from dataclasses import dataclass
import sqlite3
from typing import List


@dataclass(frozen=True)
class QualityCheckResult:
    name: str
    passed: bool
    failed_rows: int


def run_quality_checks(conn: sqlite3.Connection) -> List[QualityCheckResult]:
    """Execute mandatory warehouse data quality assertions."""
    checks = [
        (
            "non_null_order_and_customer",
            "SELECT COUNT(*) FROM fact_orders WHERE order_id IS NULL OR customer_id IS NULL",
        ),
        (
            "positive_amount_usd",
            "SELECT COUNT(*) FROM fact_orders WHERE amount_usd <= 0",
        ),
        (
            "valid_order_status",
            "SELECT COUNT(*) FROM fact_orders WHERE status NOT IN ('COMPLETED', 'PENDING', 'CANCELLED')",
        ),
        (
            "unique_order_id",
            "SELECT COUNT(*) FROM (SELECT order_id FROM fact_orders GROUP BY order_id HAVING COUNT(*) > 1)",
        ),
    ]
    results: List[QualityCheckResult] = []
    for name, sql in checks:
        failed = int(conn.execute(sql).fetchone()[0])
        results.append(QualityCheckResult(name=name, passed=(failed == 0), failed_rows=failed))
    return results
