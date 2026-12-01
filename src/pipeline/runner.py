"""Pipeline orchestrator and CLI entrypoint."""

import argparse
from datetime import datetime, timezone
import json
import logging
from typing import Any, Dict

from src.pipeline.config import PipelineConfig
from src.pipeline.ingest import extract_orders
from src.pipeline.quality import run_quality_checks
from src.pipeline.reconcile import reconcile
from src.pipeline.warehouse import LocalWarehouse

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("gcp_elt_pipeline")


def run_pipeline(config: PipelineConfig) -> Dict[str, Any]:
    """Execute extract -> load -> transform -> quality -> reconcile."""
    if config.mode not in ("incremental", "full_refresh"):
        raise ValueError(f"Unsupported mode: {config.mode}")

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    warehouse = LocalWarehouse(config.db_path)

    try:
        watermark = None if config.mode == "full_refresh" else warehouse.get_watermark("orders_elt")
        logger.info("Starting run_id=%s mode=%s watermark=%s", run_id, config.mode, watermark)

        incremental_records = extract_orders(config.source_path, watermark=watermark)
        loaded_count = warehouse.load_staging(incremental_records, mode=config.mode)
        warehouse.transform_marts()

        if incremental_records:
            max_ts = max(r.updated_at for r in incremental_records)
            warehouse.set_watermark("orders_elt", max_ts)

        quality_results = run_quality_checks(warehouse.conn)
        quality_passed = all(q.passed for q in quality_results)
        if not quality_passed:
            failed = [q.name for q in quality_results if not q.passed]
            raise RuntimeError(f"Data quality gate failed: {failed}")

        full_source = extract_orders(config.source_path, watermark=None)
        rec = reconcile(full_source, warehouse)
        if not rec.passed:
            raise RuntimeError(
                f"Reconciliation failed: src=({rec.source_count}, {rec.source_revenue}) "
                f"tgt=({rec.target_count}, {rec.target_revenue})"
            )

        summary = {
            "run_id": run_id,
            "mode": config.mode,
            "records_extracted": len(incremental_records),
            "records_loaded": loaded_count,
            "quality_passed": quality_passed,
            "reconciliation_passed": rec.passed,
            "source_revenue": rec.source_revenue,
            "target_revenue": rec.target_revenue,
        }
        logger.info("Pipeline succeeded: %s", json.dumps(summary))
        return summary
    finally:
        warehouse.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run GCP ELT Data Pipeline locally.")
    parser.add_argument("--mode", choices=["incremental", "full_refresh"], default="incremental")
    parser.add_argument("--source", default="data/sample_orders.csv")
    parser.add_argument("--db", default="local_warehouse.db")
    args = parser.parse_args()

    result = run_pipeline(PipelineConfig(source_path=args.source, db_path=args.db, mode=args.mode))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
