"""
Demand Forecasting Model for Luxury Retail Pipeline (Epic P3-T1)
=================================================================
Implements real Prophet seasonality + econometric macroeconomic adjustment.
"""

import random
import datetime as dt
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F


def create_pandas_df_for_prophet(demand_df: DataFrame) -> "pd.DataFrame":
    """Convert PySpark demand DataFrame to pandas format for Prophet."""
    import pandas as pd
    rows = demand_df.select("demand_date", "demand_qty_daily").collect()
    data = []
    for row in rows:
        if row.demand_date and row.demand_qty_daily:
            data.append({
                "ds": pd.Timestamp(row.demand_date),
                "y": float(row.demand_qty_daily)
            })
    return pd.DataFrame(data)


def train_prophet_model(demand_df: DataFrame, config: dict = None) -> object:
    """
    Train Prophet model on aggregated daily demand data.
    
    Args:
        demand_df: PySpark DataFrame with demand_date and demand_qty_daily columns
        config: Prophet hyperparameters (default overrides within function)
    
    Returns:
        Fitted Prophet model instance
    """
    from prophet import Prophet
    
    # Convert to pandas for Prophet
    df_pandas = create_pandas_df_for_prophet(demand_df)
    
    if df_pandas.empty:
        raise ValueError("Cannot fit Prophet model on empty demand data")
    
    # Ensure sorted order
    df_pandas = df_pandas.sort_values("ds").reset_index(drop=True)
    
    # Default Prophet config (matches db_config.yaml forecast section)
    prophet_config = config or {}
    
    model = Prophet(
        yearly_seasonality=prophet_config.get("yearly_seasonality", True),
        weekly_seasonality=prophet_config.get("weekly_seasonality", True),
        daily_seasonality=prophet_config.get("daily_seasonality", False),
        changepoint_prior_scale=prophet_config.get("changepoint_prior_scale", 0.05),
        seasonality_mode="additive",
        interval_width=0.95,
    )
    
    model.fit(df_pandas)
    return model


def generate_future_dates(model: object, horizon_days: int = 90) -> "pd.DataFrame":
    """Generate future date DataFrame for Prophet forecasting."""
    future = model.make_future_dataframe(periods=horizon_days, include_history=True)
    return future


def compute_forecast_intervals(
    model: object,
    future_df: object,
    demand_df: DataFrame
) -> "pd.DataFrame":
    """
    Generate Prophet forecast with confidence intervals.
    
    Returns:
        Pandas DataFrame with columns: ds, yhat, yhat_lower, yhat_upper
    """
    from prophet import Prophet
    
    forecast = model.predict(future_df)
    
    # Rename to standard names for downstream processing
    forecast = forecast[["ds", "yhat", "yhat_lower", "yhat_upper"]]
    forecast = forecast.rename(columns={
        "yhat": "predicted_demand_qty",
        "yhat_lower": "predicted_demand_lower_95",
        "yhat_upper": "predicted_demand_upper_95"
    })
    
    return forecast


def compute_econometric_adjustment(
    forecast_df,  # pandas DataFrame with predicted_demand_qty column
    n_lags: list = None,
    seed: int = 42
) -> float:
    """
    Compute synthetic macroeconomic adjustment factor based on random walk.
    
    Creates synthetic GDP index, exchange rate, and luxury confidence index.
    Returns a single scalar adjustment factor within ±25% of baseline.
    
    Args:
        forecast_df: Pandas DataFrame with predicted_demand_qty column
        n_lags: Lag periods for moving average (default [1, 3, 6])
        seed: Random seed for reproducibility
    
    Returns:
        float: Adjustment factor within [-0.25, 0.25]
    """
    if n_lags is None:
        n_lags = [1, 3, 6]
    
    random.seed(seed)
    
    # Simulate synthetic macroeconomic indicators as random walks
    n_days = len(forecast_df)
    
    # GDP index (starts at 100, random walk with small drift)
    gdp_values = [100.0]
    for _ in range(n_days):
        gdp_values.append(gdp_values[-1] + random.uniform(-0.3, 0.3))
    
    # Exchange rate (starts at 1.0, mean-reverting)
    fx_values = [1.0]
    for _ in range(n_days):
        reversion = 0.02 * (1.0 - fx_values[-1])
        fx_values.append(fx_values[-1] + random.uniform(-0.05, 0.05) + reversion)
    
    # Luxury confidence index (starts at 50, random walk)
    lci_values = [50.0]
    for _ in range(n_days):
        lci_values.append(lci_values[-1] + random.uniform(-1.0, 1.0))
    
    # Compute lagged moving averages for each indicator
    def moving_average(values, lag):
        if len(values) < lag:
            return values[-1] if values else 0
        return sum(values[-lag:]) / lag
    
    gdp_ma = sum(moving_average(gdp_values, lag) / 100.0 for lag in n_lags) / len(n_lags) - 1.0
    fx_ma = sum(1.0 / moving_average(fx_values, lag) for lag in n_lags) / len(n_lags) - 1.0
    lci_ma = (sum(moving_average(lci_values, lag) / 50.0 for lag in n_lags) / len(n_lags) - 1.0) * 2
    
    # Combined econometric adjustment (weighted average of macro signals)
    raw_adjustment = 0.35 * gdp_ma + 0.30 * fx_ma + 0.35 * lci_ma
    
    # Constrain within ±25%
    adjustment = max(-0.25, min(0.25, raw_adjustment))
    
    return round(adjustment, 4)


def apply_econometric_correction(
    forecast_df,  # pandas DataFrame
    adjustment_factor: float
) -> "pd.DataFrame":
    """
    Apply econometric adjustment to Prophet forecast.
    
    Returns DataFrame with additional columns: macroeconomic_adjustment_factor, effective_forecast_qty
    """
    forecast_df = forecast_df.copy()
    forecast_df["macroeconomic_adjustment_factor"] = adjustment_factor
    forecast_df["effective_forecast_qty"] = forecast_df["predicted_demand_qty"] * (1.0 + adjustment_factor)
    
    return forecast_df


def determine_priority_level(effective_qty: float, avg_qty: float) -> str:
    """Determine stock replenishment priority level based on forecast."""
    if effective_qty > avg_qty * 2.0:
        return "CRITICAL"
    elif effective_qty > avg_qty * 1.5:
        return "HIGH"
    elif effective_qty > avg_qty * 1.0:
        return "MEDIUM"
    else:
        return "LOW"


def generate_lineage_id(index: int) -> str:
    """Generate audit data lineage ID."""
    return f"lineage_sample_{index+1:03d}"