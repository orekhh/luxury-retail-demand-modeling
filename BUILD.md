# BUILD Instructions — AI Agent Execution Prompt

## Project Context: Cloud-Native Omnichannel Economy — Economic Demand Modeling

This project implements a luxury retail demand forecasting pipeline combining real Prophet seasonality modeling with econometric macroeconomic adjustment. It simulates serverless event-driven architecture (Lambda + S3 + Databricks Serverless) for predicting regional demand for high-value luxury inventory with probabilistic confidence intervals.

### Key Design Decisions (from spec):
- **Serverless-first**: No idle compute cost; auto-scales from 0
- **Prophet + Econometric residuals**: Prophet handles seasonality; VAR/ARDL captures macro effects missed by Prophet
- **Regional pricing**: Different luxury price ranges per region (US/EU/APAC/LATAM/MEA)
- **VIP launch spikes**: Configurable calendar of events drives volume multipliers 40x-60x baseline

---

## File Structure to Create

```
luxury-retail-demand-modeling/
├── ROADMAP.md                          ✓ Already created
├── BUILD.md                            ← You are here (this file)
├── TASK_LOG.md                         Progress tracker updated after each epic
├── README.md                           Enterprise impact + architecture + quick start
├── config/
│   ├── db_config.yaml                  ✓ Epic P1
│   ├── spark_conf.json                 ✓ Epic P1
│   └── vip_calendar.json               ✓ Epic P1
├── src/
│   ├── clickstream_ingestion.py        ✓ Epic P1-T1
│   ├── pos_transactions.py             ✓ Epic P1-T2
│   ├── demand_aggregation.py           Epic P2-T1
│   ├── dq_validations.py               Epic P2-T3
│   ├── demand_model.py                 Epic P3-T1
│   ├── forecast_metrics.py             Epic P3-T3
│   └── main_pipeline.py                Epic P4-T1
├── terraform/
│   └── main.tf                         Epic P5-T3
├── sample_output/
│   └── high_demand_SKUs_for_restock.csv  Sample ~100 rows
├── tests/
│   ├── test_clickstream_ingestion.py   ✓ Epic P1-T5
│   ├── test_pos_transactions.py        ✓ Epic P1-T6
│   ├── test_demand_aggregation.py      Epic P2-T4
│   ├── test_demand_model.py            Epic P3-T4
│   ├── test_forecast_metrics.py        Epic P3-T5
│   └── test_main_pipeline.py           Epic P4-T4
├── requirements.txt                    pyspark, prophet, pandas, numpy, scikit-learn
├── Makefile                            make run, make test, make sample-output, make lint
├── pyproject.toml                      Ruff config
├── .pre-commit-config.yaml             Pre-commit hooks
├── .gitignore                          Ignore output/, mlruns/, tmp/
└── LICENSE                             MIT License
```

---

## Implementation Instructions Per Epic

### EPIC P2: Transformation Layer

**Create `src/demand_aggregation.py`:**
- Function `aggregate_regional_demand(clickstream_df, pos_df)` → PySpark DataFrame
- Join clickstream + POS on product_skuid and date
- GroupBy region_code × product_skuid with daily window functions
- Compute: total_demand_qty (sum), avg_engagement_score (mean), min/max dates
- Handle missing days via carry-forward logic
- Output columns: `region_code, product_skuid, demand_date, demand_qty_daily, engagement_avg`

**Create `src/dq_validations.py`:**
- Function `validate_event_id_uniqueness(df)` → (bool, pass_count, fail_count)
- Function `validate_positive_prices(df)` → (bool, positive_count, invalid_count)
- Function `validate_timestamp_ranges(df)` → (bool, valid_count, out_of_range_count)
- Function `validate_sku_master_exists(sku_df, master_skus)` → (bool, matched_count, missing_count)

### EPIC P3: Modeling Layer

**Create `src/demand_model.py`:**
- Function `train_prophet_model(demand_df)` → fitted Prophet model
  - Use yearly_seasonality=True, weekly_seasonality=True
  - confidence_interval_width=0.95
  - changepoint_prior_scale=0.05
- Function `compute_econometric_adjustment(forecast_df, n_lags=[1,3,6])` → DataFrame with macro adjustment column
  - Create synthetic GDP index, exchange rate, luxury confidence index (random walk)
  - Compute moving-average correction factors
  - Constrain adjustment within ±25% of baseline
- Function `generate_forecast_intervals(model, future_df)` → lower_95 / upper_95 columns

**Create `src/forecast_metrics.py`:**
- Function `compute_mape(actual, predicted)` → float (should be < 0.20 for success)
- Function `compute_ci_coverage(actual, lower, upper)` → float (should be > 0.90)
- Function `print_forecast_report(df)` → formatted string report

### EPIC P4: Serving Layer

**Create `src/main_pipeline.py`:**
- Unified orchestrator that:
  1. Loads config from `config/db_config.yaml`
  2. Generates clickstream data (Epic P1)
  3. Generates POS transactions (Epic P1)
  4. Aggregates regional demand (Epic P2)
  5. Runs Prophet + econometric model (Epic P3)
  6. Outputs supply planning recommendations
  7. Applies governance (PII masking, audit lineage)
- CLI with argparse: `--seed`, `--n_clickstream`, `--n_pos`, `--vip_calendar_path`
- Export sample output to `output/high_demand_SKUs_for_restock.csv`
- Fixed variable flow: no undefined references

### Sample Output Format (`sample_output/high_demand_SKUs_for_restock.csv`)
```csv
sku_id,region_code,forecast_date_start,forecast_date_end,predicted_demand_qty,predicted_demand_lower_95,predicted_demand_upper_95,macroeconomic_adjustment_factor,effective_forecast_qty,priority_level,data_lineage_id
PRD123456,US,2025-07-01,2025-07-30,245.5,198.2,292.8,0.085,266.4,HIGH,lineage_sample_001
```

### EPIC P5: Governance Layer (Terraform)

**Create `terraform/main.tf`:**
- AWS S3 bucket for data lake with lifecycle policy
- Lambda function for clickstream ingestion
- EventBridge rule for scheduled Spark triggers
- Databricks serverless cluster config

---

## Testing Requirements

| Epic | Tests | Success Criteria |
|------|-------|-----------------|
| P1 | test_clickstream_ingestion.py (11 tests) | All pass: record count, VIP spikes, seed reproducible, region/device/page coverage |
| P1 | test_pos_transactions.py (11 tests) | All pass: positive prices, store format, regional pricing ranges |
| P2 | test_demand_aggregation.py | Aggregation covers > 95% expected SKU×region cells |
| P3 | test_demand_model.py | Prophet fits, econometric ±25%, CI valid |
| P3 | test_forecast_metrics.py | MAPE < 20%, CI coverage > 90% |
| P4 | test_main_pipeline.py | End-to-end runs, correct output columns, runtime < 60s |

---

## Enterprise Purpose (for README)

Legacy luxury retailers waste $15K-$50K/month on always-on infrastructure for events that occur ~3% of the year. This pipeline demonstrates:
- **Zero-infrastructure-waste**: Serverless architecture auto-scales from 0 to 64 nodes during VIP launches, then idles to near-zero cost
- **Predictive inventory planning**: Prophet seasonality + macroeconomic adjustment delivers SKU-level demand forecasts with 95% confidence intervals for regional stock replenishment across 180+ global locations
- **Data-driven VIP event ROI**: Configurable launch calendar enables tracking of conversion impact per high-value event

---

## How to Run This Pipeline

```bash
# Install dependencies
pip install -r requirements.txt

# Run the full pipeline
python src/main_pipeline.py --seed 42

# View sample output
head sample_output/high_demand_SKUs_for_restock.csv

# Run tests
pytest tests/ -v