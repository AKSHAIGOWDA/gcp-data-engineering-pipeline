import tempfile
from pathlib import Path
import unittest

from src.pipeline.config import PipelineConfig
from src.pipeline.runner import run_pipeline


class TestGcpEltPipeline(unittest.TestCase):
    def test_incremental_and_idempotent_rerun(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "wh.db")
            cfg = PipelineConfig(source_path="data/sample_orders.csv", db_path=db_path, mode="incremental")

            first = run_pipeline(cfg)
            self.assertEqual(first["records_loaded"], 10)
            self.assertTrue(first["quality_passed"])
            self.assertTrue(first["reconciliation_passed"])

            second = run_pipeline(cfg)
            self.assertEqual(second["records_loaded"], 0)
            self.assertTrue(second["reconciliation_passed"])

    def test_full_refresh_reloads_all_records(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "wh.db")
            run_pipeline(PipelineConfig(source_path="data/sample_orders.csv", db_path=db_path, mode="incremental"))
            refreshed = run_pipeline(
                PipelineConfig(source_path="data/sample_orders.csv", db_path=db_path, mode="full_refresh")
            )
            self.assertEqual(refreshed["records_loaded"], 10)
            self.assertTrue(refreshed["reconciliation_passed"])


if __name__ == "__main__":
    unittest.main()
