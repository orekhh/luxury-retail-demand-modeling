"""Customer Lifetime Value calculation and integration for demand forecasting."""
import os
import pandas as pd
import numpy as np
from typing import Optional

try:
    from pyspark.sql import functions as F
except ImportError:
    F = None  # Not available outside Spark context


def compute_clv_segments(
    clickstream_df, 
    pos_df, 
    method: str = "rfm"
) -> pd.DataFrame:
    """Compute CLV segments from clickstream + POS data using RFM analysis.
    
    Args:
        clickstream_df: Spark DataFrame with session engagement/customer data
        pos_df: Spark DataFrame with transaction/purchase history
        method: 'rfm' (default, Recency-Frequency-Monetary) or 'pg' (parametric GPA model)
    
    Returns:
        DataFrame with customer_id, r_score, f_score, m_score, clv_score, clv_segment
    """
    # Extract customer-level aggregates from POS
    pos_records = pos_df.collect() if hasattr(pos_df, "collect") else pos_df
    
    if isinstance(pos_records, pd.DataFrame):
        customer_data = pos_records.groupby("customer_id").agg(
            recency_days=("transaction_date", lambda x: (pd.Timestamp.now() - x.max()).days),
            frequency=("sku_id", "count"),
            monetary=("total_amount", "sum")
        ).reset_index()
    else:
        # Handle PySpark DataFrame input
        if F is None:
            raise ImportError("pyspark.sql.functions required for Spark DataFrame input")
        customer_df = pos_df.groupBy("customer_id").agg(
            F.min("transaction_date").alias("last_purchase"),
            F.count("sku_id").alias("frequency"),
            F.sum("total_amount").alias("monetary")
        )
        
        rows = customer_df.collect()
        data = []
        for row in rows:
            recency = (pd.Timestamp.now() - row.last_purchase).days if row.last_purchase else 999
            data.append({
                "customer_id": row.customer_id,
                "recency_days": recency,
                "frequency": row.frequency,
                "monetary": row.monetary
            })
        customer_data = pd.DataFrame(data)
    
    if customer_data.empty:
        return pd.DataFrame(columns=["customer_id", "r_score", "f_score", "m_score", "clv_score", "clv_segment"])
    
    # Normalize recency, frequency, monetary to scores 1-5 using quantile bins
    for col, reverse in [("recency_days", True), ("frequency", False), ("monetary", False)]:
        q_labels = [1, 2, 3, 4, 5]
        try:
            customer_data[f"{col[:-4] if col.endswith('_days') else col}_score"] = pd.qcut(
                customer_data[col],
                q=5,
                labels=q_labels,
                duplicates='drop'
            ).astype(int)
        except (ValueError, IndexError):
            customer_data[f"{col[:-4] if col.endswith('_days') else col}_score"] = 3  # neutral default
    
    # Compute CLV composite score with weighted RFM components
    recency_col = "recency_score"
    freq_col = "frequency_score"
    mon_col = "monetary_score"
    
    customer_data["clv_score"] = (
        (5 - customer_data[recency_col].fillna(3)) * 0.3 +  # Reverse: lower recency = better
        customer_data[freq_col].fillna(3) * 0.35 +
        customer_data[mon_col].fillna(3) * 0.35
    )
    
    # Segment by CLV quartiles
    try:
        customer_data["clv_segment"] = pd.qcut(
            customer_data["clv_score"],
            q=4,
            labels=["Platinum", "Gold", "Silver", "Bronze"],
            duplicates='drop'
        )
    except (ValueError, IndexError):
        customer_data["clv_segment"] = "Silver"  # neutral default
    
    return customer_data


def apply_clv_weight_to_demand(
    demand_df: pd.DataFrame, 
    clv_df: pd.DataFrame
) -> pd.DataFrame:
    """Apply CLV segment weights to demand forecasts.
    
    Weight mapping: Platinum=1.5, Gold=1.2, Silver=1.0, Bronze=0.8
    
    This means a forecasted demand from a Platinum customer is weighted 50% higher 
    than the base forecast, reflecting their historically higher value to the business.
    
    Args:
        demand_df: DataFrame with total_demand_qty and customer_id columns
        clv_df: DataFrame with customer_id and clv_segment columns
    
    Returns:
        DataFrame with clv_weight and weighted_demand columns added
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


def get_clv_weights() -> dict:
    """Return the default CLV segment weight mapping."""
    config_path = os.path.join(os.path.dirname(__file__), "..", "config", "db_config.yaml")
    
    # Default weights (can be overridden by config)
    weights = {
        "Platinum": 1.5,
        "Gold": 1.2,
        "Silver": 1.0,
        "Bronze": 0.8
    }
    
    try:
        import yaml
        if os.path.exists(config_path):
            with open(config_path, "r") as f:
                config = yaml.safe_load(f)
            if "clv" in config and "segment_weights" in config["clv"]:
                weights = {k.lower().capitalize(): v for k, v in config["clv"]["segment_weights"].items()}
    except (ImportError, KeyError):
        pass
    
    return weights