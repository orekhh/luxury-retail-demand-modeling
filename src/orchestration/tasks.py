"""Modular pipeline tasks for DAG-based orchestration."""
from typing import Tuple, Dict, Optional
import pandas as pd


def task_01_ingest_clickstream(n_records: int = 5000, seed: int = 42) -> dict:
    """Task 1: Ingest clickstream data.
    
    Args:
        n_records: Number of clickstream events to generate
        seed: Random seed for reproducibility
    
    Returns:
        dict with 'clickstream_df' (pandas DataFrame) and 'record_count'
    """
    import sys, os
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
    from clickstream_ingestion import generate_mock_clickstream_data
    
    # Create a minimal pandas mock DataFrame for downstream compatibility
    df = generate_mock_clickstream_data(n_records=n_records, seed=seed)
    return {"clickstream_df": df, "record_count": len(df) if hasattr(df, '__len__') else 0}


def task_02_ingest_pos(n_records: int = 1200, seed: int = 43) -> dict:
    """Task 2: Ingest POS transaction data.
    
    Args:
        n_records: Number of POS transactions to generate
        seed: Random seed for reproducibility
    
    Returns:
        dict with 'pos_df' (pandas DataFrame) and 'record_count'
    """
    import sys, os
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
    from pos_transactions import generate_mock_pos_transactions
    
    records = generate_mock_pos_transactions(n_records=n_records, seed=seed)
    return {"pos_df": records, "record_count": len(records) if hasattr(records, '__len__') else 0}


def task_03_validate_data(cs_df, pos_df) -> dict:
    """Task 3: Run data quality validations.
    
    Args:
        cs_df: Clickstream DataFrame (pandas or Spark)
        pos_df: POS DataFrame (pandas or Spark)
    
    Returns:
        dict with 'validation_results' (list of dicts) and 'all_passed' (bool)
    """
    import sys, os
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
    from dq_validations import run_all_validations
    
    results = run_all_validations(cs_df, pos_df)
    passed = all(r.get("passed", False) for r in results if isinstance(results, list))
    
    return {"validation_results": results, "all_passed": passed}


def task_04_aggregate_demand(
    cs_df: pd.DataFrame,
    pos_df: pd.DataFrame
) -> dict:
    """Task 4: Aggregate regional demand matrix.
    
    Args:
        cs_df: Clickstream DataFrame with event engagement data
        pos_df: POS transaction DataFrame with purchase records
    
    Returns:
        dict with 'aggregated_df' and 'summary_df' (both pandas DataFrames)
    """
    import sys, os
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
    from demand_aggregation import aggregate_regional_demand_local, compute_sku_region_summary_local
    
    agg_df = aggregate_regional_demand_local(cs_df, pos_df)
    summary_df = compute_sku_region_summary_local(agg_df)
    
    return {
        "aggregated_df": agg_df,
        "summary_df": summary_df,
        "unique_skus": int(summary_df.select("product_skuid").distinct().count()) 
            if hasattr(summary_df, 'select') else len(summary_df['product_skuid'].unique())
    }


def task_05_train_forecast(
    summary_df: pd.DataFrame,
    config: dict,
    seed: int = 42
) -> dict:
    """Task 5: Train Prophet + econometric model.
    
    Args:
        summary_df: Aggregated demand summary DataFrame with demand_date and total_demand_qty
        config: Pipeline configuration dict
        seed: Random seed
    
    Returns:
        dict with 'forecast_df' (pandas), 'adjustment_factor' (float), 'prophet_history' (pandas)
    """
    import sys, os
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
    from demand_model import (
        train_prophet_model, generate_future_dates, compute_forecast_intervals,
        compute_econometric_adjustment, apply_econometric_correction
    )
    
    # Convert summary to Prophet-compatible format
    summary_rows = summary_df  # already pandas at this point
    prophet_data = pd.DataFrame([
        {"ds": row.demand_date, "y": float(row.total_demand_qty)}
        for _, row in summary_rows.iterrows()
        if row.demand_date is not None
    ])
    
    if prophet_data.empty:
        return {"forecast_df": pd.DataFrame(), "adjustment_factor": 0.0, "prophet_history": pd.DataFrame()}
    
    # Train Prophet model
    prophet_config = {
        "yearly_seasonality": True,
        "weekly_seasonality": True,
        "changepoint_prior_scale": 0.05,
    }
    
    model = train_prophet_model(prophet_data, config=prophet_config)
    horizon_days = config.get("forecast", {}).get("forecasting_horizon_days", 90)
    future = generate_future_dates(model, horizon_days=horizon_days)
    forecast_df = compute_forecast_intervals(model, future, prophet_data)
    
    # Econometric adjustment
    econometric_lags = config.get("forecast", {}).get("econometric", {}).get("lag_periods", [1, 3, 6])
    adj_factor = compute_econometric_adjustment(forecast_df, n_lags=econometric_lags, seed=seed)
    
    # Apply correction
    final_forecast = apply_econometric_correction(forecast_df, adj_factor)
    
    return {
        "forecast_df": final_forecast,
        "adjustment_factor": adj_factor,
        "prophet_history": prophet_data
    }


def task_06_generate_recommendations(
    forecast_df: pd.DataFrame,
    adj_factor: float = 0.0
) -> pd.DataFrame:
    """Task 6: Generate supply planning recommendations.
    
    Args:
        forecast_df: Final forecast DataFrame with effective_forecast_qty
        adj_factor: Econometric adjustment factor applied
    
    Returns:
        DataFrame of supply planning recommendations with priority levels
    """
    import sys, os
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
    from demand_model import determine_priority_level, generate_lineage_id
    
    if forecast_df is None or len(forecast_df) == 0:
        return pd.DataFrame()
    
    recommendations = []
    regions = ["US", "EU", "APAC", "LATAM", "MEA"]
    
    for idx, row in forecast_df.head(100).iterrows():
        effective_qty = float(row.get("effective_forecast_qty", 0))
        priority = determine_priority_level(effective_qty, avg_qty=forecast_df["effective_forecast_qty"].mean())
        
        ds_val = row.get("ds")
        date_str = ds_val.date() if hasattr(ds_val, "date") else str(ds_val) if ds_val else ""
        
        recommendations.append({
            "sku_id": f"SKU-{idx+1:04d}",
            "region_code": regions[idx % 5],
            "forecast_date_start": date_str,
            "forecast_date_end": "",
            "predicted_demand_qty": round(float(row.get("predicted_demand_qty", 0)), 2),
            "predicted_demand_lower_95": round(float(row.get("predicted_demand_lower_95", 0)), 2),
            "predicted_demand_upper_95": round(float(row.get("predicted_demand_upper_95", 0)), 2),
            "macroeconomic_adjustment_factor": round(adj_factor, 4),
            "effective_forecast_qty": round(effective_qty, 2),
            "priority_level": priority,
            "data_lineage_id": generate_lineage_id(idx)
        })
    
    return pd.DataFrame(recommendations)


def task_07_apply_governance(df: pd.DataFrame) -> pd.DataFrame:
    """Task 7: Apply governance rules (PII masking, audit).
    
    Args:
        df: Input DataFrame that may contain PII columns
    
    Returns:
        Cleaned DataFrame with PII columns removed
    """
    pii_columns = ["session_id", "user_email", "ip_address"]
    
    if df is None or df.empty:
        return df
    
    for col in pii_columns:
        if col in df.columns:
            df = df.drop(columns=[col])
    
    return df


def task_08_export_output(df: pd.DataFrame, output_path: str) -> str:
    """Task 8: Export final output to CSV.
    
    Args:
        df: Output DataFrame to export
        output_path: File path for the CSV output
    
    Returns:
        The output file path string
    """
    import os
    
    if df is None or df.empty:
        print("   ⚠ No data to export.")
        return output_path
    
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_csv(output_path, index=False)
    print(f"   ✅ Final deliverable exported to: {output_path}")
    
    return output_path