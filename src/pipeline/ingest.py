"""CSV ingestion and watermark filtering."""

import csv
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional


@dataclass(frozen=True)
class OrderRecord:
    order_id: str
    customer_id: str
    order_date: str
    region: str
    status: str
    amount_usd: float
    updated_at: str


def extract_orders(source_path: str, watermark: Optional[str] = None) -> List[OrderRecord]:
    """Read order records from CSV, optionally filtering by updated_at > watermark."""
    path = Path(source_path)
    if not path.exists():
        raise FileNotFoundError(f"Source file not found: {source_path}")

    records: List[OrderRecord] = []
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            updated_at = row["updated_at"].strip()
            if watermark and updated_at <= watermark:
                continue
            records.append(
                OrderRecord(
                    order_id=row["order_id"].strip(),
                    customer_id=row["customer_id"].strip(),
                    order_date=row["order_date"].strip(),
                    region=row["region"].strip(),
                    status=row["status"].strip().upper(),
                    amount_usd=float(row["amount_usd"]),
                    updated_at=updated_at,
                )
            )
    return records
