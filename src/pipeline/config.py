"""Configuration for the GCP ELT Pipeline."""

from dataclasses import dataclass
import os


@dataclass(frozen=True)
class PipelineConfig:
    source_path: str
    db_path: str = "warehouse.db"
    backend: str = os.getenv("WAREHOUSE_BACKEND", "sqlite")
    gcp_project: str = os.getenv("GCP_PROJECT_ID", "demo-gcp-project")
    bq_dataset: str = os.getenv("BQ_DATASET", "analytics")
    mode: str = "incremental"  # "incremental" or "full_refresh"
