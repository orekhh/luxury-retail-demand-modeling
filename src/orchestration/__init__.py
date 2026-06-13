"""Modular orchestration package for the luxury retail demand pipeline."""
from .tasks import (
    task_01_ingest_clickstream,
    task_02_ingest_pos,
    task_03_validate_data,
    task_04_aggregate_demand,
    task_05_train_forecast,
    task_06_generate_recommendations,
    task_07_apply_governance,
    task_08_export_output,
)

__all__ = [
    "task_01_ingest_clickstream",
    "task_02_ingest_pos",
    "task_03_validate_data",
    "task_04_aggregate_demand",
    "task_05_train_forecast",
    "task_06_generate_recommendations",
    "task_07_apply_governance",
    "task_08_export_output",
]