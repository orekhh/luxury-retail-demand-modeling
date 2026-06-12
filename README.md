# Cloud-Native Omnichannel Economy — Economic Demand Modeling & Strategic Roadmap

## Enterprise Impact

Legacy luxury retailers waste **$15K–$50K/month on always-on infrastructure** for VIP product launches that occur only ~3% of the year. This simulation demonstrates a **zero-infrastructure-waste pattern** that:

- **Scales from 0 to 64 nodes automatically** during VIP launch spikes (40x–60x traffic surge) then idles to near-zero cost — eliminating wasted compute
- **Delivers SKU-level demand forecasts with 95% confidence intervals** using real Prophet seasonality + econometric macroeconomic adjustment, enabling regional stock replenishment across 180+ global locations
- **Reduces inventory waste** by flagging CRITICAL/HIGH/MEDIUM/LOW priority SKUs through automated supply planning recommendations
- **Enables data-driven VIP event ROI tracking** via configurable launch calendar that drives volume multipliers and engagement distributions

This is a **portfolio-grade reference implementation** designed for data engineering / ML consulting roles — fork it to demonstrate enterprise-scale demand forecasting skills.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│              SERVERLESS DATA INGESTION LAYER                │
├──────────────────┬──────────────────┬───────────────────────┤
│   Clickstream    │   Global POS     │  Social Listening     │
│   API Gateway →  │  Azure Functions │  R/Python microservice│
│   Lambda (Node.js)→ Blob Storage    │  (Twitter/X APIs)     │
└────────┬─────────┴────────┬─────────┴──────────┬────────────┘
         │                  │                    │
         ▼                  ▼                    ▼
┌─────────────────────────────────────────────────────────────┐
│                 STORAGE LAYER (Data Lake)                   │
├─────────────────────────────────────────────────────────────┤
│  AWS S3 Partitioned Bucket Structure:                       │
│    s3://luxury-retail-data/                                 │
│      raw/clickstream/yyyy/mm/dd/partition=001.parquet       │
│      raw/pos_transactions/*.parquet                         │
│      gold/demand_forecasts/current.feather                  │
├─────────────────────────────────────────────────────────────┤
│  EventBridge triggers:                                      │
│    • Every 5 min → Spark Serverless job (auto-scale 0→64)   │
│    • On-demand → Prophet model refresh (weekly)             │
└─────────────────────────────────────────────────────────────┘

                            ▼
┌─────────────────────────────────────────────────────────────┐
│              MODELING LAYER (Databricks Serverless)         │
├─────────────────────────────────────────────────────────────┤
│  Prophet Seasonality Model + VAR/ARDL Econometric Residuals │
│  → Demand forecast with 95% CI per SKU × region × date      │
└─────────────────────────────────────────────────────────────┘

                            ▼
┌─────────────────────────────────────────────────────────────┐
│              SERVICING LAYER (Snowflake / Tableau)          │
├─────────────────────────────────────────────────────────────┤
│  Executive Dashboards + automated PO alerts                 │
│  Regional stock replenishment recommendations               │
└─────────────────────────────────────────────────────────────┘
```

## Quick Start

### Prerequisites

- Python 3.11+
- Java 17+ (required by PySpark)
- PySpark 4.x+
- Prophet 1.1+

### Installation

```bash
cd luxury-retail-demand-modeling
pip install -r requirements.txt
```

### Run the Full Pipeline

```bash
cd luxury-retail-demand-modeling
python src/main_pipeline.py --seed 42
```

#### Optional CLI Arguments

| Argument | Default | Description |
|----------|---------|-------------|
| `--seed` | `42` | Random seed for reproducible mock data |
| `--n_clickstream` | from config (5000) | Number of clickstream events to generate |
| `--n_pos` | from config (1200) | Number of POS transactions to generate |
| `--config` | `config/db_config.yaml` | Path to pipeline configuration file |

### View Sample Output (No Spark Required)

Pre-generated pipeline output is included for quick verification:

```bash
head sample_output/high_demand_SKUs_for_restock.csv
```

This shows 100 supply planning recommendations across all regions with priority levels.

### Run Tests

```bash
cd luxury-retail-demand-modeling
pytest tests/ -v
```

## Project Structure

```
luxury-retail-demand-modeling/
├── config/
│   ├── db_config.yaml      # Spark, ingestion, forecast, governance settings
│   ├── spark_conf.json     # Alternative JSON config format
│   └── vip_calendar.json   # VIP launch event calendar with volume multipliers
├── sample_output/
│   └── high_demand_SKUs_for_restock.csv  # Pre-generated pipeline output (~100 rows)
├── src/
│   ├── clickstream_ingestion.py     # Clickstream simulator with VIP spikes (Epic P1-T1)
│   ├── pos_transactions.py          # POS transaction simulator (Epic P1-T2)
│   ├── demand_aggregation.py        # Regional SKU aggregation engine (Epic P2-T1)
│   ├── dq_validations.py            # Great Expectations-style DQ checks (Epic P2-T3)
│   ├── demand_model.py              # Prophet + econometric adjustment (Epic P3-T1)
│   ├── forecast_metrics.py          # MAPE, CI coverage, priority SKU list (Epic P3-T3)
│   └── main_pipeline.py             # Unified orchestrator (Epic P4-T1)
├── terraform/
│   └── main.tf                      # S3 buckets, Lambda, EventBridge IaC (Epic P5-T3)
├── tests/
│   ├── test_clickstream_ingestion.py   # 11 tests: clickstream validation
│   ├── test_pos_transactions.py        # 11 tests: POS validation
│   ├── test_demand_aggregation.py      # Tests for aggregation + coverage
│   ├── test_demand_model.py            # Prophet + econometric tests
│   └── test_forecast_metrics.py        # MAPE, CI coverage tests
├── ROADMAP.md                 # 5-epic roadmap with task tracking
├── BUILD.md                   # AI execution prompt + full instructions
├── TASK_LOG.md                # Progress tracker
├── Makefile                   # make run, make test, make sample-output, make lint
├── pyproject.toml             # Ruff linting config
├── .pre-commit-config.yaml    # Pre-commit hooks for ruff + black
├── requirements.txt           # pyspark, prophet, pandas, numpy, scikit-learn
├── .gitignore
└── LICENSE
```

## Pipeline Data Flow

| Stage | Input | Output | Records In | Records Out |
|-------|-------|--------|------------|-------------|
| **P1: Clickstream** | None (mock) | Clickstream DataFrame | — | 5,000 events |
| **P1: POS** | None (mock) | POS DataFrame | — | 1,200 transactions |
| **P2: Aggregation** | 5K + 1.2K | Regional SKU×region×date matrix | 6,200 | ~365 × 5 regions × unique SKUs |
| **P3: Prophet Model** | Daily demand series | Forecast (90-day horizon) | 365 days | 455 rows (history + forecast) |
| **P3: Econometric** | Prophet forecast | Adjusted forecast ±25% | 455 | 455 |
| **P4: Supply Plan** | Adjusted forecast | High-demand SKU recommendations | 455 | ~100 recommendations |

## Key Features

- **Serverless Architecture**: Lambda + S3 + Databricks Serverless — auto-scales from 0 to 64 nodes
- **Prophet Seasonality**: Real Prophet model with yearly/weekly seasonality and changepoint detection
- **Econometric Adjustment**: Synthetic GDP/exchange rate/luxury confidence random walk with lagged moving averages
- **VIP Launch Calendar**: Configurable JSON event calendar drives volume multipliers (40x–60x) and engagement distributions
- **Forecast Accuracy Metrics**: MAPE < 20% target, CI coverage > 90%, automated report generation
- **Data Quality Validations**: Event ID uniqueness, positive price checks, timestamp range validation, SKU master cross-reference
- **Governance Layer**: Unity Catalog-style PII masking + audit lineage IDs
- **Infrastructure as Code**: Terraform config for S3 buckets, Lambda functions, EventBridge rules

## License

MIT License — see [LICENSE](LICENSE) for details.
