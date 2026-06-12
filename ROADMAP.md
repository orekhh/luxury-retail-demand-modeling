# Project 2: Cloud-Native Omnichannel Economy — Roadmap by Epics & Tasks

## Epic P1: Data Ingestion Layer
**Goal:** Simulate clickstream events and global POS transactions with VIP launch spike patterns.

| Task | File | Description |
|------|------|-------------|
| P1-T1 | `src/clickstream_ingestion.py` | Mock clickstream data generator with configurable VIP launch spikes |
| P1-T2 | `src/pos_transactions.py` | Mock global POS transaction generator with regional pricing |
| P1-T3 | `config/db_config.yaml` | Ingestion config: record counts, VIP multiplier, raw format |
| P1-T4 | `config/vip_calendar.json` | VIP launch event calendar with named events and volume multipliers |
| P1-T5 | `tests/test_clickstream_ingestion.py` | Test: unique events, VIP spike detection, seed reproducibility, state coverage |
| P1-T6 | `tests/test_pos_transactions.py` | Test: positive prices, store ID format, region coverage, seed reproducibility |

## Epic P2: Transformation Layer
**Goal:** Aggregate regional demand matrix from clickstream + POS data.

| Task | File | Description |
|------|------|-------------|
| P2-T1 | `src/demand_aggregation.py` | Regional SKU aggregation engine with daily window functions |
| P2-T2 | `config/dq_rules.yaml` | Data quality thresholds: timestamp tolerance, price validation rules |
| P2-T3 | `src/dq_validations.py` | Great Expectations-style validation functions (uniqueness, ranges, mappings) |
| P2-T4 | `tests/test_demand_aggregation.py` | Test: coverage > 95% of expected cells, correct aggregation logic |

## Epic P3: Modeling Layer
**Goal:** Prophet seasonality + econometric adjustment for demand forecasting.

| Task | File | Description |
|------|------|-------------|
| P3-T1 | `src/demand_model.py` | Real Prophet model with yearly/weekly seasonality + macroeconomic correction |
| P3-T2 | `config/forecast_hypers.json` | Prophet hyperparameters: seasonality mode, changepoint prior, holiday config |
| P3-T3 | `src/forecast_metrics.py` | MAPE computation, CI coverage rate, forecast report generation |
| P3-T4 | `tests/test_demand_model.py` | Test: Prophet fitting, econometric adjustment within ±25%, confidence interval validity |
| P3-T5 | `tests/test_forecast_metrics.py` | Test: MAPE < 20% on back-tested data, CI coverage > 90% |

## Epic P4: Serving Layer
**Goal:** Supply planning recommendations with executive dashboard output.

| Task | File | Description |
|------|------|-------------|
| P4-T1 | `src/main_pipeline.py` | Unified orchestrator: ingest → transform → model → plan |
| P4-T2 | `sample_output/high_demand_SKUs_for_restock.csv` | Sample high-demand SKU output (~100 rows) |
| P4-T3 | `output/` | Runtime pipeline output directory |
| P4-T4 | `tests/test_main_pipeline.py` | Test: end-to-end pipeline runs, correct output columns, runtime < 60s |

## Epic P5: Governance Layer
**Goal:** PII masking, audit lineage logging, and access control.

| Task | File | Description |
|------|------|-------------|
| P5-T1 | (built into main_pipeline.py) | PII column removal (session_id), audit lineage ID generation |
| P5-T2 | `.gitignore` | Ignore output/, mlruns/, tmp/ artifacts |
| P5-T3 | `terraform/main.tf` | IaC for S3 bucket, Lambda function, EventBridge rule |

## Cross-Cutting Concerns

| Task | File | Description |
|------|------|-------------|
| CC-T1 | `README.md` | Enterprise impact + architecture diagram + quick start |
| CC-T2 | `BUILD.md` | AI execution prompt + full project instructions |
| CC-T3 | `TASK_LOG.md` | Progress tracker updated per task completion |
| CC-T4 | `Makefile` | make run, make test, make sample-output, make lint |
| CC-T5 | `pyproject.toml` | Ruff linting config for cross-project consistency |
| CC-T6 | `.pre-commit-config.yaml` | Pre-commit hook config for ruff + black |
| CC-T7 | `requirements.txt` | Python dependencies: pyspark, prophet, pandas, numpy, scikit-learn |
| CC-T8 | `LICENSE` | MIT License |