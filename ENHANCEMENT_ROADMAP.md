# Enhancement Roadmap — Luxury Retail Demand Modeling Pipeline

> **Purpose:** Concise change specifications for an AI agent to implement. Each task includes the WHAT, WHY, and HOW with file paths and code changes needed.

---

## Task 1: Databricks Integration

### What
Migrate the pipeline from local PySpark execution to Databricks (Serverless + Delta Lake + Unity Catalog).

### Why
The current pipeline uses mock data, runs on `.master("local[1]")`, and exports CSV outputs. Databricks enables production-scale processing, ACID transactions via Delta Lake, and unified ML lifecycle management.

### Changes

#### 1.1 Replace local Spark session with Databricks-compatible session creation

**File:** `src/main_pipeline.py`

```python
# REPLACE (lines 25-32):
def create_spark_session() -> SparkSession:
    """Create a configured Spark session."""
    return (SparkSession.builder
        .appName("Luxury_Retail_Demand_Pipeline")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .master("local[1]")
        .getOrCreate())

# WITH:
def create_spark_session() -> SparkSession:
    """Create a configured Spark session — works on Databricks or local."""
    try:
        # On Databricks: use existing cluster session
        from databricks.sdk import DBR_VERSION
        return spark  # type: ignore[name-defined] # already exists on Databricks
    except ImportError:
        pass
    
    # Local fallback for development/testing
    return (SparkSession.builder
        .appName("Luxury_Retail_Demand_Pipeline")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.delta.minWriterVersion", "1")
        .master("local[*]")
        .getOrCreate())
```

#### 1.2 Add Delta Lake integration module

**File:** `src/delta_lake_io.py` (NEW)

```python
"""Delta Lake read/write utilities for Databricks integration."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BRONZE_PATH = "dbfs:/luxury-retail/bronze/"
SILVER_PATH = "dbfs:/luxury-retail/silver/"
GOLD_PATH = "dbfs:/luxury-retail/gold/"


def write_delta(spark: SparkSession, df, path: str, mode: str = "overwrite") -> None:
    """Write DataFrame as Delta table with schema enforcement."""
    (df.write.format("delta")
     .mode(mode)
     .option("mergeSchema", "true")
     .save(path))


def read_delta(spark: SparkSession, path: str, version_as_of: int = None):
    """Read Delta table with optional time travel."""
    query = f"delta.{path}"
    if version_as_of is not None:
        query += f" VERSION AS OF {version_as_of}"
        return spark.sql(query)
    return spark.read.format("delta").load(path)


def merge_upsert(spark: SparkSession, source_df, target_path: str, merge_key: list) -> None:
    """Upsert source into target Delta table using MERGE INTO."""
    (source_df.write.format("delta")
     .mode("append")
     .option("mergeSchema", "true")
     .save(target_path))
    
    # Use DeltaMerge for actual upsert logic
    merge_expr = f"MERGE INTO delta.`{target_path}` t"
    for i, key in enumerate(merge_key):
        expr = f"USING source s ON t.{key} = s.{key}"
        if i == 0:
            merge_expr = f"MERGE INTO delta.`{target_path}` t {expr}"
    
    spark.sql(f"{merge_expr} WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *").collect()
```

#### 1.3 Update config — add Databricks/Unity Catalog settings

**File:** `config/db_config.yaml` (APPEND)

```yaml
# Databricks Configuration
databricks:
  workspace_url: ""           # e.g., https://xyz.databricks.com
  catalog: "luxury_retail"    # Unity Catalog name
  schema: "demand_forecasting"
  serverless_compute: true
  min_workers: 1
  max_workers: 64
  
  delta_paths:
    bronze: "dbfs:/luxury-retail/bronze/"
    silver: "dbfs:/luxury-retail/silver/"
    gold: "dbfs:/luxury-retail/gold/"

# Unity Catalog Governance
unity_catalog:
  enabled: true
  pii_columns:
    - "session_id"
    - "user_email"
  audit_column: "data_lineage_id"
```

#### 1.4 Add Databricks Workflow definition

**File:** `databricks.yml` (NEW)

```yaml
# Databricks Asset Bundles configuration
bundles:
  name: luxury-retail-demand-pipeline
  target: prod

resources:
  jobs:
    demand_forecasting_pipeline:
      name: Luxury Retail Demand Forecasting
      schedule:
        quartz_cron_expression: "0 0 2 * * ?"  # Daily at 2 AM UTC
        timezone_id: UTC
      
      task_specs:
        - task_key: ingest_clickstream
          notebook:
            path: /Apps/luxury-retail/src/notebooks/clickstream_ingestion
          
        - task_key: ingest_pos
          notebook:
            path: /Apps/luxury-retail/src/notebooks/pos_transactions
          
        - task_key: aggregate_demand
          task_keys: [ingest_clickstream, ingest_pos]
          notebook:
            path: /Apps/luxury-retail/src/notebooks/demand_aggregation
            
        - task_key: run_forecast
          task_keys: [aggregate_demand]
          notebook:
            path: /Apps/luxury-retail/src/notebooks/demand_model
          
        - task_kind: python_wheel
          function: main
          environment:
            - name: standard@1

      clusters:
        - label: serverless-cluster
          spark_conf:
            spark.databricks.cluster.profile: singleNode
          serverless_compute: {}
```

#### 1.5 Update `requirements.txt`

**Append to `requirements.txt`:**
```
databricks-sdk>=0.30.0
delta-spark>=2.4.0
mlflow>=2.14.0
```

---

## Task 2: Business Enhancement — External Economic Data Integration

### What
Replace synthetic random-walk macroeconomic indicators with real economic data from free public APIs (FRED, Exchange Rate API).

### Why
The current `compute_econometric_adjustment()` function uses random walks with no causal link to actual market conditions. Real data makes forecasts actionable.

### Changes

#### 2.1 Add economic data fetcher module

**File:** `src/economic_data.py` (NEW)

```python
"""Fetch real macroeconomic indicators for demand forecasting adjustment."""
import pandas as pd
import requests
from datetime import datetime, timedelta


def fetch_gdp_index(freq: str = "Q") -> pd.Series:
    """Fetch US GDP from FRED (FRED API key needed). Uses alternative: Real GDP (GDPC1) series.
    
    Args:
        freq: Frequency - 'Q' (quarterly), 'A' (annual). Auto-converts to monthly for alignment.
    
    Returns:
        pd.Series with GDP values indexed by date, growth rate computed.
    """
    import os
    fred_api_key = os.environ.get("FRED_API_KEY", "YOUR_FRED_API_KEY")
    
    url = "https://api.stlouisfed.org/fred/series/observations"
    params = {
        "series_id": "GDPC1",  # Real GDP
        "filetype": "json",
        "api_key": fred_api_key,
        "sort_order": "asc"
    }
    
    response = requests.get(url, params=params)
    data = response.json()["observations"]
    
    gdp_values = pd.DataFrame([
        {"date": d["date"], "value": float(d["value"])} 
        for d in data if d["value"] != "."
    ])
    gdp_values["date"] = pd.to_datetime(gdp_values["date"])
    gdp_values = gdp_values.sort_values("date").set_index("date")
    
    # Compute GDP growth rate (quarterly)
    gdp_growth = gdp_values["value"].pct_change().fillna(0)
    return gdp_growth


def fetch_exchange_rate(currency_pair: str = "EURUSD") -> float:
    """Fetch current exchange rate from exchangerate-api.
    
    Args:
        currency_pair: e.g., 'EURUSD', 'GBPUSD'
    
    Returns:
        Current exchange rate as float.
    """
    import os
    api_key = os.environ.get("EXCHANGE_RATE_API_KEY", "")
    
    if api_key:
        url = f"https://v6.exchangerate-api.com/v6/{api_key}/latest/USD"
    else:
        # Free fallback (rate-limited)
        url = f"https://api.exchangerate.host/latest?base=USD"
    
    response = requests.get(url)
    data = response.json()
    return data["rates"].get(currency_pair, 1.0)


def fetch_luxury_confidence_index(region: str = "US") -> float:
    """Fetch luxury goods consumer confidence proxy.
    Uses: Consumer Confidence Index (CCI) from Conference Board as proxy.
    
    Args:
        region: Geographic region for the index.
    
    Returns:
        Normalized confidence score (0-100 scale).
    """
    import os
    fred_api_key = os.environ.get("FRED_API_KEY", "YOUR_FRED_API_KEY")
    
    # US Consumer Confidence Index (SPRECCI)
    url = "https://api.stlouisfed.org/fred/series/observations"
    params = {
        "series_id": "SPRECCI",  # Conference Board CCI
        "filetype": "json",
        "api_key": fred_api_key,
        "sort_order": "desc",
        "limit": 1
    }
    
    response = requests.get(url, params=params)
    data = response.json()["observations"]
    
    if data and data[0]["value"] != ".":
        return float(data[0]["value"])
    return 50.0  # fallback baseline


def compute_real_econometric_adjustment(
    forecast_df: pd.DataFrame,
    gdp_growth: float = None,
    exchange_rate_change: float = None,
    confidence_index: float = None
) -> float:
    """Compute econometric adjustment using REAL macroeconomic indicators.
    
    Args:
        forecast_df: DataFrame with predicted_demand_qty column
        gdp_growth: Real GDP growth rate (e.g., 0.02 for 2%)
        exchange_rate_change: FX change rate (e.g., -0.03 for 3% depreciation)
        confidence_index: Luxury consumer confidence score (normalized 0-1)
    
    Returns:
        Adjustment factor in [-0.25, 0.25] range.
    """
    if gdp_growth is None:
        gdp_growth = 0.02  # default 2% growth
    if exchange_rate_change is None:
        exchange_rate_change = 0.0
    if confidence_index is None:
        confidence_index = 0.5  # default neutral
    
    # Weighted combination (luxury-specific weights)
    raw_adjustment = 0.35 * gdp_growth + 0.25 * exchange_rate_change + 0.40 * (confidence_index - 0.5) * 2
    
    return max(-0.25, min(0.25, round(raw_adjustment, 4)))
```

#### 2.2 Update `db_config.yaml` — add economic data sources

**File:** `config/db_config.yaml` (APPEND)

```yaml
# Economic Data Sources
economic_data:
  gdp_source: "fred"            # FRED (Federal Reserve Economic Data)
  gdp_series_id: "GDPC1"       # Real GDP
  fx_pair: "EURUSD"            # Primary forex pair for luxury goods
  confidence_source: "conference_board"
  confidence_series_id: "SPRECCI"

# API Credentials (use Databricks secrets or environment variables)
api_credentials:
  fred_api_key_env_var: "FRED_API_KEY"
  exchange_rate_api_key_env_var: "EXCHANGE_RATE_API_KEY"
```

#### 2.3 Update `src/demand_model.py` — replace `compute_econometric_adjustment()`

Replace the synthetic random-walk version (lines 97-156) with calls to `economic_data.py`.

---

## Task 3: Business Enhancement — Inventory-Aware Forecasting

### What
Ingest current stock-on-hand, supplier lead times, and production capacity as inputs to transform forecasts into prescriptive replenishment plans.

### Why
Forecasts without supply-side constraints are academic exercises. Planners need: "What to order, how much, and by when" given current inventory levels.

### Changes

#### 3.1 Add inventory data module

**File:** `src/inventory_data.py` (NEW)

```python
"""Inventory management data ingestion for demand-aware forecasting."""
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from datetime import datetime


def generate_mock_inventory_data(n_skus: int = 500, seed: int = 42) -> pd.DataFrame:
    """Generate mock inventory data for development/testing.
    
    Returns DataFrame with columns:
        sku_id, region_code, stock_on_hand, safety_stock, 
        in_transit_qty, open_po_qty, lead_time_days, production_capacity_per_day
    """
    import numpy as np
    np.random.seed(seed)
    
    regions = ["US", "EU", "APAC", "LATAM", "MEA"]
    records = []
    
    for i in range(1, n_skus + 1):
        for region in regions:
            stock = int(np.random.exponential(500))
            records.append({
                "sku_id": f"SKU-{i:04d}",
                "region_code": region,
                "stock_on_hand": stock,
                "safety_stock": int(np.random.uniform(100, 300)),
                "in_transit_qty": int(np.random.exponential(200)),
                "open_po_qty": int(np.random.exponential(150)),
                "lead_time_days": int(np.random.uniform(7, 90)),
                "production_capacity_per_day": int(np.random.uniform(50, 300))
            })
    
    return pd.DataFrame(records)


def compute_net_demand(forecast_df: pd.DataFrame, inventory_df: pd.DataFrame) -> pd.DataFrame:
    """Compute net demand by subtracting available supply from forecasted demand.
    
    Net Demand = Max(0, Forecasted Demand - Stock on Hand - In Transit - Open PO)
    
    Returns DataFrame with replenishment recommendations.
    """
    # Merge forecast with inventory
    merged = forecast_df.merge(
        inventory_df, 
        on=["sku_id", "region_code"], 
        how="left"
    )
    
    merged["total_available"] = (
        merged["stock_on_hand"].fillna(0) + 
        merged["in_transit_qty"].fillna(0) + 
        merged["open_po_qty"].fillna(0)
    )
    
    merged["net_demand"] = merged.apply(
        lambda row: max(0, row["effective_forecast_qty"] - row["total_available"]), 
        axis=1
    )
    
    merged["replenishment_qty"] = merged["net_demand"]  # simplified
    
    return merged


def compute_days_of_supply(forecast_df: pd.DataFrame, inventory_df: pd.DataFrame) -> pd.DataFrame:
    """Compute Days of Supply (DOS) for SKU-region combinations.
    
    DOS = Stock on Hand / Average Daily Demand
    
    Returns DataFrame with DOS column for reorder prioritization.
    """
    merged = forecast_df.merge(
        inventory_df,
        on=["sku_id", "region_code"],
        how="left"
    )
    
    avg_daily_demand = merged["effective_forecast_qty"] / 30  # monthly to daily
    
    merged["days_of_supply"] = merged["stock_on_hand"].fillna(0) / avg_daily_demand.replace(0, float('inf'))
    
    return merged
```

#### 3.2 Update `src/main_pipeline.py` — integrate inventory layer

**Add new phase after Phase 3 (demand_model):**

```python
# In run_pipeline(), ADD AFTER line 237:

# 5.5 Phase 2.5: Inventory integration
from inventory_data import generate_mock_inventory_data, compute_net_demand
inventory_df = generate_mock_inventory_data(n_skus=summary_df.count(), seed=args.seed)
demand_with_inventory = compute_net_demand(forecast_df, inventory_df)
```

#### 3.3 Update `config/db_config.yaml` — add inventory config

**Append:**
```yaml
# Inventory Configuration
inventory:
  stock_check_frequency: "daily"
  safety_stock_method: "service_level"  # or 'historical_std'
  target_service_level: 0.95
  include_transit_stock: true
  include_open_po: true
```

---

## Task 4: Business Enhancement — Customer Lifetime Value (CLV) Integration

### What
Weight demand forecasts by VIP customer CLV segments, not just event engagement volume multipliers.

### Why
A $50K Birkin sale from a first-time VIP buyer has different strategic value than the same sale from a loyal client who visits quarterly. CLV-aware weighting optimizes resource allocation for high-value relationships.

### Changes

#### 4.1 Add CLV calculation module

**File:** `src/clv_model.py` (NEW)

```python
"""Customer Lifetime Value calculation and integration for demand forecasting."""
import pandas as pd
import numpy as np
from sklearn.preprocessing import StandardScaler


def compute_clv_segments(clickstream_df, pos_df, method: str = "rfm") -> pd.DataFrame:
    """Compute CLV segments from clickstream + POS data using RFM analysis.
    
    Args:
        clickstream_df: Spark DataFrame with session engagement data
        pos_df: Spark DataFrame with transaction/purchase history
        method: 'rfm' (default) or 'pg' (parametric/GPA model)
    
    Returns:
        DataFrame with customer_id, r_score, f_score, m_score, clv_segment
    """
    # RFM: Recency, Frequency, Monetary
    customer_data = pos_df.groupby("customer_id").agg(
        recency=("transaction_date", lambda x: (pd.Timestamp.now() - x.max()).days),
        frequency=("sku_id", "count"),
        monetary=("total_amount", "sum")
    ).reset_index()
    
    # Normalize to scores 1-5
    for col, reverse in [("recency", True), ("frequency", False), ("monetary", False)]:
        percentiles = customer_data[col].quantile([0.2, 0.4, 0.6, 0.8])
        customer_data[f"{col}_score"] = pd.qcut(
            customer_data[col], 
            q=[0, 0.2, 0.4, 0.6, 0.8, 1.0], 
            labels=[1, 2, 3, 4, 5],
            duplicates='drop'
        )
    
    # CLV composite score
    customer_data["clv_score"] = (
        customer_data["recency_score"].fillna(3) * 0.3 +
        customer_data["frequency_score"].fillna(3) * 0.35 +
        customer_data["monetary_score"].fillna(3) * 0.35
    )
    
    # Segment by CLV quartiles
    customer_data["clv_segment"] = pd.qcut(
        customer_data["clv_score"], 
        q=4, 
        labels=["Platinum", "Gold", "Silver", "Bronze"],
        duplicates='drop'
    )
    
    return customer_data


def apply_clv_weight_to_demand(demand_df: pd.DataFrame, clv_df: pd.DataFrame) -> pd.DataFrame:
    """Apply CLV segment weights to demand forecasts.
    
    Weight mapping: Platinum=1.5, Gold=1.2, Silver=1.0, Bronze=0.8
    
    Returns DataFrame with weighted_demand column.
    """
    weight_map = {"Platinum": 1.5, "Gold": 1.2, "Silver": 1.0, "Bronze": 0.8}
    
    merged = demand_df.merge(
        clv_df[["customer_id", "clv_segment"]], 
        on="customer_id", 
        how="left"
    )
    
    merged["clv_weight"] = merged["clv_segment"].map(weight_map).fillna(1.0)
    merged["weighted_demand"] = merged["total_demand_qty"] * merged["clv_weight"]
    
    return merged
```

#### 4.2 Update `config/db_config.yaml` — add CLV config

**Append:**
```yaml
# CLV Integration
clv:
  model: "rfm"               # RFM or parametric 'pg'
  segment_weights:
    platinum: 1.5
    gold: 1.2
    silver: 1.0
    bronze: 0.8
```

---

## Task 5: Business Enhancement — Cannibalization Modeling

### What
Model cross-SKU demand displacement within product families (e.g., when SKU-A is OOS, demand shifts to SKU-B).

### Why
Luxury brands sell products in families (handbags by size/color/material). Forgetting cannibalization over-forecasts for OOS SKUs and under-forecasts for substitutes.

### Changes

#### 5.1 Add cannibalization module

**File:** `src/cannibalization.py` (NEW)

```python
"""Cannibalization/substitution modeling for luxury product families."""
import pandas as pd
import numpy as np
from scipy import stats


def compute_substitution_matrix(
    demand_df: pd.DataFrame, 
    product_family_col: str = "product_family",
    method: str = "correlation"
) -> dict:
    """Compute substitution elasticities between SKU pairs within product families.
    
    Args:
        demand_df: Regional SKU×date aggregated demand matrix
        product_family_col: Column identifying product family grouping
        method: 'correlation' (default) or 'granger' for causality testing
    
    Returns:
        dict of {sku_pair: substitution_elasticity} where elasticity > 0 means substitute.
    """
    # Pivot to wide format: index=date, columns=SKU demand
    pivot = demand_df.pivot_table(
        index="demand_date", 
        columns=["product_skuid"], 
        values="total_demand_qty"
    )
    
    substitutions = {}
    families = demand_df[product_family_col].drop_duplicates()
    
    for family in families:
        family_skus = pivot.columns[pivot.columns.str.contains(family)]
        
        if len(family_skus) < 2:
            continue
        
        # Pairwise correlation (negative corr = potential substitutes)
        for i in range(len(family_skus)):
            for j in range(i+1, len(family_skus)):
                sku_a, sku_b = family_skus[i], family_skus[j]
                corr, _ = stats.pearsonr(pivot[sku_a].dropna(), pivot[sku_b].dropna())
                
                # Negative correlation means when A sells, B doesn't = cannibalization
                if corr < -0.3:
                    substitutions[f"{sku_a}_{sku_b}"] = abs(corr)  # substitution strength
    
    return substitutions


def apply_cannibalization_correction(
    forecast_df: pd.DataFrame, 
    sku_status: dict,  # {sku_id: "in_stock" | "out_of_stock"}
    substitution_matrix: dict
) -> pd.DataFrame:
    """Apply cannibalization correction to forecasts when SKUs are OOS.
    
    When SKU-A is OOS, its demand redistributes to substitute SKUs weighted by elasticity.
    
    Returns corrected forecast DataFrame.
    """
    corrected = forecast_df.copy()
    
    for sku_id, status in sku_status.items():
        if status == "out_of_stock":
            oos_demand = corrected[corrected["sku_id"] == sku_id]["effective_forecast_qty"].sum()
            
            # Find substitute SKUs from substitution matrix
            substitutes = {
                k: v for k, v in substitution_matrix.items() 
                if k.startswith(f"{sku_id}_")
            }
            
            for sub_sku, elasticity in substitutes.items():
                sub_sku_id = sub_sku.split("_")[1]  # extract SKU-B from "SKU-A_SKU-B"
                weight = elasticity / sum(substitutes.values())
                
                mask = corrected["sku_id"] == sub_sku_id
                corrected.loc[mask, "effective_forecast_qty"] += oos_demand * weight
    
    return corrected
```

#### 5.2 Update `src/demand_aggregation.py` — add product_family column

Add `product_family` derivation (parse from SKU naming convention or join with master data).

---

## Task 6: Technical Enhancement — MLflow Experiment Tracking

### What
Integrate MLflow to log Prophet hyperparameters, econometric factors, forecast metrics, and model artifacts across pipeline runs.

### Why
Enables A/B comparison of model variants, auditability of model decisions, and seamless model registry for production deployment.

### Changes

#### 6.1 Add MLflow integration module

**File:** `src/mlflow_integration.py` (NEW)

```python
"""MLflow integration for demand forecasting experiment tracking."""
import mlflow
import mlflow.sklearn
import pandas as pd
from datetime import datetime


def start_experiment(experiment_name: str = "luxury-retail-demand-forecasting") -> str:
    """Initialize MLflow experiment and return run ID."""
    mlflow.set_experiment(experiment_name)
    run = mlflow.start_run(run_name=f"demand_forecast_{datetime.now().strftime('%Y%m%d_%H%M%S')}")
    return run.info.run_id


def log_prophet_params(
    yearly_seasonality: bool,
    weekly_seasonality: bool,
    changepoint_prior_scale: float,
    econometric_lags: list,
    seed: int,
    forecast_horizon_days: int
) -> None:
    """Log Prophet and pipeline hyperparameters."""
    mlflow.log_params({
        "yearly_seasonality": yearly_seasonality,
        "weekly_seasonality": weekly_seasonality,
        "changepoint_prior_scale": changepoint_prior_scale,
        "econometric_lags": str(econometric_lags),
        "seed": seed,
        "forecast_horizon_days": forecast_horizon_days
    })


def log_forecast_metrics(mape: float, ci_coverage: float, mae: float = None, rmse: float = None) -> None:
    """Log forecast accuracy metrics."""
    metrics = {"mape": mape, "ci_coverage": ci_coverage}
    if mae is not None:
        metrics["mae"] = mae
    if rmse is not None:
        metrics["rmse"] = rmse
    
    mlflow.log_metrics(metrics)


def log_model(model, prophet_forecast: pd.DataFrame, run_id: str) -> str:
    """Log Prophet model and forecast output as MLflow artifacts."""
    # Save model to temp file (Prophet doesn't have native MLflow flavor)
    import tempfile
    with tempfile.NamedTemporaryFile(suffix=".pkl", delete=False) as f:
        import pickle
        pickle.dump(model, f)
        model_path = f.name
    
    mlflow.log_artifact(model_path, artifact_path="models")
    
    # Save forecast as CSV artifact
    forecast_csv = tempfile.NamedTemporaryFile(suffix=".csv", delete=False)
    prophet_forecast.to_csv(forecast_csv.name, index=False)
    mlflow.log_artifact(forecast_csv.name, artifact_path="forecasts")
    
    return run_id


def compare_runs(experiment_name: str = "luxury-retail-demand-forecasting", n: int = 5) -> pd.DataFrame:
    """Compare last N runs by MAPE for A/B analysis."""
    client = mlflow.tracking.MlflowClient()
    experiment = client.get_experiment_by_name(experiment_name)
    
    runs = client.search_runs(
        experiment_ids=[experiment.experiment_id],
        order_by=["metrics.mape ASC"],
        max_results=n
    )
    
    data = []
    for run in runs:
        data.append({
            "run_id": run.info.run_id,
            "mape": run.data.metrics.get("mape"),
            "ci_coverage": run.data.metrics.get("ci_coverage"),
            "changepoint_prior_scale": run.data.params.get("changepoint_prior_scale"),
            "created_at": run.info.start_time
        })
    
    return pd.DataFrame(data)
```

#### 6.2 Update `src/main_pipeline.py` — add MLflow logging calls

**Add at end of `run_demand_model()` function (before line 136):**

```python
# Before: return final_forecast, prophet_data
# ADD:
from mlflow_integration import start_experiment, log_prophet_params, log_forecast_metrics, log_model

experiment_id = start_experiment()
log_prophet_params(
    yearly_seasonality=True,
    weekly_seasonality=True,
    changepoint_prior_scale=0.05,
    econometric_lags=econometric_lags,
    seed=seed,
    forecast_horizon_days=config.get("forecast", {}).get("forecasting_horizon_days", 90)
)

# After computing MAPE in forecast_metrics:
log_forecast_metrics(mape=mape_value, ci_coverage=ci_coverage_value)
```

#### 6.3 Update `requirements.txt`

**Append:**
```
mlflow>=2.14.0
```

---

## Task 7: Technical Enhancement — Time-Series Cross-Validation

### What
Add Prophet cross_validation with rolling origin evaluation to compute out-of-sample error metrics (MAPE, MASE, sMAPE).

### Why
Current pipeline only reports in-sample fit metrics. Cross-validation is essential to detect overfitting and select optimal changepoint_prior_scale.

### Changes

#### 7.1 Add cross-validation module

**File:** `src/ts_cross_validation.py` (NEW)

```python
"""Time-series cross-validation for demand forecasting models."""
import pandas as pd
import numpy as np
from prophet import Prophet


def perform_cross_validation(
    prophet_model: Prophet,
    history_df: pd.DataFrame,
    horizon_days: str = "90 days",
    period_days: int = 14,
    initial_days: int = 365
) -> pd.DataFrame:
    """Run Prophet cross_validation with rolling origin.
    
    Returns:
        DataFrame with columns: true, predicted, residual, horizon for each fold.
    """
    from prophet.diagnostics import cross_validation, performance_metrics
    
    df_cv = cross_validation(
        prophet_model, 
        horizon=horizon_days, 
        period=period_days, 
        initial=initial_days
    )
    
    return df_cv


def compute_oos_metrics(df_cv: pd.DataFrame) -> dict:
    """Compute out-of-sample metrics from cross-validation results."""
    # Add absolute percentage error (handle zeros)
    df_cv["abs_pct_error"] = abs(df_cv["true"] - df_cv["predicted"]) / df_cv["true"].replace(0, 1)
    
    metrics = {
        "mape": df_cv["abs_pct_error"].mean(),
        "smape": (2 * abs(df_cv["true"] - df_cv["predicted"]) / 
                  (abs(df_cv["true"]) + abs(df_cv["predicted"]))).mean(),
        "mase": None,  # requires baseline naive model comparison
        "mae": (df_cv["true"] - df_cv["predicted"]).abs().mean(),
        "rmse": np.sqrt(((df_cv["true"] - df_cv["predicted"]) ** 2).mean()),
        "ci_coverage_in_fold": None,  # computed separately
    }
    
    return metrics


def optimize_changepoint_prior(
    history_df: pd.DataFrame, 
    candidate_priors: list = None
) -> float:
    """Grid search for optimal changepoint_prior_scale via cross-validation.
    
    Args:
        history_df: DataFrame with ds and y columns
        candidate_priors: List of prior values to test
    
    Returns:
        Best changepoint_prior_scale by lowest MAPE.
    """
    if candidate_priors is None:
        candidate_priors = [0.001, 0.01, 0.05, 0.1, 0.2, 0.5]
    
    best_prior = 0.05
    best_mape = float('inf')
    
    for prior in candidate_priors:
        model = Prophet(changepoint_prior_scale=prior)
        model.fit(history_df)
        
        cv_df = perform_cross_validation(model, history_df)
        metrics = compute_oos_metrics(cv_df)
        
        if metrics["mape"] < best_mape:
            best_mape = metrics["mape"]
            best_prior = prior
    
    print(f"   Optimal changepoint_prior_scale: {best_prior} (MAPE: {best_mape:.4f})")
    return best_prior
```

#### 7.2 Update `src/main_pipeline.py` — add cross-validation before final forecast

**Add in `run_demand_model()` after Prophet model fitting (after line 120):**

```python
from ts_cross_validation import optimize_changepoint_prior

# Optimize changepoint prior via cross-validation
best_prior = optimize_changepoint_prior(prophet_data, candidate_priors=[0.01, 0.05, 0.1])

# Retrain with optimal prior
model = train_prophet_model(prophet_data, config={**prophet_config, "changepoint_prior_scale": best_prior})
```

---

## Task 8: Technical Enhancement — Modular Orchestration (DAG-based)

### What
Replace the monolithic `main_pipeline.py` with modular DAG-based orchestration using Airflow or Databricks Workflows.

### Why
Monolithic pipeline is hard to test, retry, monitor, and parallelize. DAG enables independent task scheduling, failure isolation, and observability.

### Changes

#### 8.1 Create individual task modules

**File:** `src/orchestration/tasks.py` (NEW — task definitions)

```python
"""Modular pipeline tasks for DAG-based orchestration."""
from typing import Tuple
from pyspark.sql import SparkSession
import pandas as pd


def task_01_ingest_clickstream(spark: SparkSession, n_records: int, seed: int) -> dict:
    """Task 1: Ingest clickstream data."""
    from clickstream_ingestion import generate_mock_clickstream_data
    df = generate_mock_clickstream_data(spark, n_records=n_records, seed=seed)
    return {"clickstream_df": df, "record_count": df.count()}


def task_02_ingest_pos(spark: SparkSession, n_records: int, seed: int) -> dict:
    """Task 2: Ingest POS transaction data."""
    from pos_transactions import generate_mock_pos_transactions, pos_transactions_to_spark_df
    records = generate_mock_pos_transactions(n_records=n_records, seed=seed + 1)
    df = pos_transactions_to_spark_df(spark, records)
    return {"pos_df": df, "record_count": df.count()}


def task_03_validate_data(cs_df, pos_df) -> dict:
    """Task 3: Run data quality validations."""
    from dq_validations import run_all_validations
    results = run_all_validations(cs_df, pos_df)
    passed = all(r["passed"] for r in results)
    return {"validation_results": results, "all_passed": passed}


def task_04_aggregate_demand(spark: SparkSession, cs_df, pos_df) -> dict:
    """Task 4: Aggregate regional demand matrix."""
    from demand_aggregation import aggregate_regional_demand, compute_sku_region_summary
    agg_df = aggregate_regional_demand(spark, cs_df, pos_df)
    summary_df = compute_sku_region_summary(agg_df)
    return {"aggregated_df": agg_df, "summary_df": summary_df}


def task_05_train_forecast(summary_df: pd.DataFrame, config: dict, seed: int) -> dict:
    """Task 5: Train Prophet + econometric model."""
    from demand_model import train_prophet_model, generate_future_dates, compute_forecast_intervals, \
                              compute_econometric_adjustment, apply_econometric_correction
    # ... (convert and train logic)
    return {"forecast_df": final_forecast, "adjustment_factor": adj_factor}


def task_06_generate_recommendations(forecast_df: pd.DataFrame, inv_data=None) -> pd.DataFrame:
    """Task 6: Generate supply planning recommendations."""
    from demand_model import determine_priority_level, generate_lineage_id
    # ... (recommendation logic)
    return recommendations_df


def task_07_apply_governance(df: pd.DataFrame) -> pd.DataFrame:
    """Task 7: Apply governance rules (PII masking, audit)."""
    from main_pipeline import apply_governance
    return apply_governance(df)


def task_08_export_output(df: pd.DataFrame, output_path: str) -> str:
    """Task 8: Export final output."""
    from main_pipeline import export_output
    export_output(df, output_path)
    return output_path
```

#### 8.2 Create Airflow DAG (alternative to Databricks Workflows)

**File:** `dags/luxury_demand_pipeline.py` (NEW)

```python
"""Airflow DAG for Luxury Retail Demand Forecasting Pipeline."""
from airflow import DAG
from airflow.providers.http.operators.http import SimpleHttpOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    "luxury_retail_demand_forecasting",
    default_args=default_args,
    schedule_interval="0 2 * * *",  # Daily at 2 AM UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["luxury-retail", "demand-forecasting"]
) as dag:
    
    task_ingest_cs = PythonOperator(
        task_id="ingest_clickstream",
        python_callable=task_01_ingest_clickstream,
        op_kwargs={"n_records": 5000, "seed": 42},
    )
    
    task_ingest_pos = PythonOperator(
        task_id="ingest_pos",
        python_callable=task_02_ingest_pos,
        op_kwargs={"n_records": 1200, "seed": 42},
    )
    
    task_validate = PythonOperator(
        task_id="validate_data",
        python_callable=task_03_validate_data,
        dependencies=[task_ingest_cs, task_ingest_pos],
    )
    
    task_aggregate = PythonOperator(
        task_id="aggregate_demand",
        python_callable=task_04_aggregate_demand,
        dependencies=[task_validate],
    )
    
    task_forecast = PythonOperator(
        task_id="train_forecast",
        python_callable=task_05_train_forecast,
        dependencies=[task_aggregate],
    )
    
    task_recommendations = PythonOperator(
        task_id="generate_recommendations",
        python_callable=task_06_generate_recommendations,
        dependencies=[task_forecast],
    )
    
    task_export = PythonOperator(
        task_id="export_output",
        python_callable=task_07_export_output,
        dependencies=[task_recommendations],
    )
    
    # Define execution order
    task_ingest_cs >> task_ingest_pos >> task_validate >> task_aggregate >> task_forecast >> task_recommendations >> task_export
```

---

## Implementation Priority Order

| Phase | Task | Effort | Dependency |
|-------|------|--------|------------|
| **1** | T1: Databricks Integration | Medium | None (foundational) |
| **2** | T6: MLflow Experiment Tracking | Small | T1 (needs Databricks cluster) |
| **3** | T7: Time-Series Cross-Validation | Small | None (standalone) |
| **4** | T2: External Economic Data | Medium | T1 (needs real data pipeline) |
| **5** | T3: Inventory-Aware Forecasting | Medium | None (standalone module) |
| **6** | T4: CLV Integration | Medium | Requires customer ID data |
| **7** | T5: Cannibalization Modeling | Large | Requires product family taxonomy |
| **8** | T8: Modular Orchestration | Large | Depends on infra decision (Airflow vs Databricks Workflows) |

## Files Summary

| New File | Purpose |
|----------|---------|
| `src/delta_lake_io.py` | Delta Lake read/write utilities |
| `src/economic_data.py` | Real economic data fetching |
| `src/inventory_data.py` | Inventory management integration |
| `src/clv_model.py` | Customer lifetime value calculation |
| `src/cannibalization.py` | Cross-SKU substitution modeling |
| `src/mlflow_integration.py` | MLflow experiment tracking |
| `src/ts_cross_validation.py` | Time-series cross-validation |
| `src/orchestration/tasks.py` | Modular task definitions |
| `dags/luxury_demand_pipeline.py` | Airflow DAG |
| `databricks.yml` | Databricks Asset Bundles config |

## Existing Files Modified

| File | Changes |
|------|---------|
| `src/main_pipeline.py` | Databricks session detection, MLflow logging, cross-validation |
| `src/demand_model.py` | Replace synthetic econometric with real data calls |
| `src/demand_aggregation.py` | Add product_family column derivation |
| `config/db_config.yaml` | Append databricks, economic_data, clv, inventory sections |
| `requirements.txt` | Add delta-spark, mlflow, databricks-sdk, prophet, requests |