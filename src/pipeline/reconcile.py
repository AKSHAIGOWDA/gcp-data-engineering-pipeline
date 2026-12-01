"""Source-to-target reconciliation between raw CSV and warehouse mart."""

from dataclasses import dataclass
from typing import List

from src.pipeline.ingest import OrderRecord
from src.pipeline.warehouse import LocalWarehouse


@dataclass(frozen=True)
class ReconciliationResult:
    passed: bool
    source_count: int
    target_count: int
    source_revenue: float
    target_revenue: float


def reconcile(source_records: List[OrderRecord], warehouse: LocalWarehouse) -> ReconciliationResult:
    """Verify full source row count and revenue match the target fact table."""
    src_count = len(source_records)
    src_rev = round(sum(r.amount_usd for r in source_records), 2)
    tgt_count, tgt_rev = warehouse.get_fact_totals()
    passed = (src_count == tgt_count) and (abs(src_rev - tgt_rev) < 1e-6)
    return ReconciliationResult(
        passed=passed,
        source_count=src_count,
        target_count=tgt_count,
        source_revenue=src_rev,
        target_revenue=tgt_rev,
    )
