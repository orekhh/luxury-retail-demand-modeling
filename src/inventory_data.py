"""Inventory management data ingestion for demand-aware forecasting."""
import os
import pandas as pd
import numpy as np
from datetime import datetime


def generate_mock_inventory_data(n_skus: int = 500, seed: int = 42) -> pd.DataFrame:
    """Generate mock inventory data for development/testing.
    
    Args:
        n_skus: Number of unique SKUs to generate records for
        seed: Random seed for reproducibility
    
    Returns:
        DataFrame with columns: sku_id, region_code, stock_on_hand, safety_stock,
        in_transit_qty, open_po_qty, lead_time_days, production_capacity_per_day
    """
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


def load_inventory_from_delta(spark, path: str = None) -> "DataFrame":
    """Load inventory data from Delta Lake table.
    
    Args:
        spark: Active SparkSession
        path: Delta table path (default: dbfs:/luxury-retail/bronze/inventory/)
    
    Returns:
        PySpark DataFrame with inventory data
    """
    if path is None:
        path = "dbfs:/luxury-retail/bronze/inventory/"
    
    return spark.read.format("delta").load(path)


def compute_net_demand(
    forecast_df: pd.DataFrame, 
    inventory_df: pd.DataFrame
) -> pd.DataFrame:
    """Compute net demand by subtracting available supply from forecasted demand.
    
    Net Demand = Max(0, Forecasted Demand - Stock on Hand - In Transit - Open PO)
    
    Args:
        forecast_df: DataFrame with effective_forecast_qty, sku_id, region_code
        inventory_df: DataFrame with stock_on_hand, in_transit_qty, open_po_qty
    
    Returns:
        Merged DataFrame with total_available, net_demand, replenishment_qty columns
    """
    merged = forecast_df.merge(
        inventory_df, 
        on=["sku_id", "region_code"], 
        how="left"
    )
    
    # Calculate total available supply
    merged["total_available"] = (
        merged["stock_on_hand"].fillna(0).astype(float) + 
        merged["in_transit_qty"].fillna(0).astype(float) + 
        merged["open_po_qty"].fillna(0).astype(float)
    )
    
    # Net demand = forecasted demand minus available supply (zero floor)
    merged["net_demand"] = merged.apply(
        lambda row: max(0, float(row["effective_forecast_qty"]) - row["total_available"]), 
        axis=1
    )
    
    merged["replenishment_qty"] = merged["net_demand"]  # simplified; can add lead time adjustment
    
    return merged


def compute_days_of_supply(
    forecast_df: pd.DataFrame, 
    inventory_df: pd.DataFrame
) -> pd.DataFrame:
    """Compute Days of Supply (DOS) for SKU-region combinations.
    
    DOS = Stock on Hand / Average Daily Demand
    Lower DOS = more urgent replenishment needed
    
    Args:
        forecast_df: DataFrame with effective_forecast_qty, sku_id, region_code
        inventory_df: DataFrame with stock_on_hand
    
    Returns:
        Merged DataFrame with days_of_supply column
    """
    merged = forecast_df.merge(
        inventory_df,
        on=["sku_id", "region_code"],
        how="left"
    )
    
    # Convert monthly effective_forecast_qty to daily average
    avg_daily_demand = merged["effective_forecast_qty"] / 30.0
    
    # DOS with inf handling for zero demand
    merged["days_of_supply"] = merged["stock_on_hand"].fillna(0).astype(float) / \
                               avg_daily_demand.replace(0, float('inf'))
    
    return merged


def generate_replenishment_schedule(
    net_demand_df: pd.DataFrame,
    target_service_level: float = 0.95
) -> pd.DataFrame:
    """Generate prioritized replenishment schedule with order-by dates.
    
    Args:
        net_demand_df: DataFrame with net_demand, lead_time_days, sku_id columns
        target_service_level: Target fill rate (default 0.95)
    
    Returns:
        DataFrame sorted by urgency with order_by_date column
    """
    df = net_demand_df[net_demand_df["net_demand"] > 0].copy()
    
    # Add urgency score: higher = more urgent
    # Weighted by: demand magnitude, lead time risk, and inverse DOS
    if "days_of_supply" in df.columns:
        df["urgency_score"] = (
            df["net_demand"] * 
            df["lead_time_days"] / 
            df["days_of_supply"].replace(0, 9999)
        )
    else:
        df["urgency_score"] = df["net_demand"] * df["lead_time_days"]
    
    # Calculate order-by date (as soon as possible minus safety buffer)
    df["order_by_date"] = df.apply(
        lambda row: (datetime.now() - pd.Timedelta(days=row["lead_time_days"])).strftime("%Y-%m-%d"), 
        axis=1
    )
    
    # Sort by urgency descending
    df = df.sort_values("urgency_score", ascending=False).reset_index(drop=True)
    
    return df