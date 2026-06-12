"""
Forecast Accuracy Metrics (Epic P3-T3)
=======================================
Computes MAPE, CI coverage rate, and generates forecast reports.
"""


def compute_mape(actual: list, predicted: list) -> float:
    """
    Compute Mean Absolute Percentage Error.
    
    Args:
        actual: List of actual demand values
        predicted: List of predicted demand values
    
    Returns:
        float: MAPE value (e.g., 0.15 = 15% error). Returns 1.0 if any actual is zero.
    """
    if len(actual) != len(predicted):
        raise ValueError("actual and predicted must have the same length")
    
    if len(actual) == 0:
        return 0.0
    
    total_pct_error = 0.0
    valid_count = 0
    
    for a, p in zip(actual, predicted):
        if a == 0:
            # Skip zero actuals (division by zero)
            continue
        total_pct_error += abs((a - p) / a)
        valid_count += 1
    
    if valid_count == 0:
        return 1.0  # Maximum error when all actuals are zero
    
    return total_pct_error / valid_count


def compute_ci_coverage(actual: list, lower: list, upper: list) -> float:
    """
    Compute coverage rate of confidence intervals.
    
    Args:
        actual: List of actual demand values
        lower: List of lower bound predictions
        upper: List of upper bound predictions
    
    Returns:
        float: Fraction of actual values within [lower, upper] CI (0.0 to 1.0)
    """
    if len(actual) != len(lower) or len(actual) != len(upper):
        raise ValueError("actual, lower, and upper must have the same length")
    
    if len(actual) == 0:
        return 0.0
    
    within_ci = sum(1 for a, l, u in zip(actual, lower, upper) if l <= a <= u)
    return within_ci / len(actual)


def print_forecast_report(forecast_df, actual_df=None) -> str:
    """
    Generate formatted forecast accuracy report.
    
    Args:
        forecast_df: Pandas DataFrame with predicted_demand_qty, effective_forecast_qty columns
        actual_df: Optional pandas DataFrame with actual demand values
    
    Returns:
        Formatted string report
    """
    import pandas as pd
    
    lines = ["=" * 70, "DEMAND FORECASTING ACCURACY REPORT", "=" * 70]
    
    # Forecast statistics
    if forecast_df is not None and len(forecast_df) > 0:
        avg_forecast = forecast_df["effective_forecast_qty"].mean()
        max_forecast = forecast_df["effective_forecast_qty"].max()
        min_forecast = forecast_df["effective_forecast_qty"].min()
        
        lines.append("")
        lines.append("FORECAST STATISTICS:")
        lines.append(f"  Total forecasts:     {len(forecast_df)}")
        lines.append(f"  Average forecast:    {avg_forecast:,.2f}")
        lines.append(f"  Max forecast:        {max_forecast:,.2f}")
        lines.append(f"  Min forecast:        {min_forecast:,.2f}")
        
        # Econometric adjustment
        if "macroeconomic_adjustment_factor" in forecast_df.columns:
            avg_adjustment = forecast_df["macroeconomic_adjustment_factor"].mean()
            lines.append(f"  Avg econometric adj: {avg_adjustment:+.4f}")
    
    # Accuracy metrics (if actual data provided)
    if actual_df is not None and forecast_df is not None:
        actual_values = actual_df["actual_demand_qty"].values
        predicted_values = forecast_df["effective_forecast_qty"].values[:len(actual_values)]
        
        mape = compute_mape(actual_values, predicted_values)
        
        lines.append("")
        lines.append("ACCURACY METRICS:")
        lines.append(f"  MAPE:                {mape:.4f} ({mape*100:.2f}%)")
        
        if mape < 0.20:
            lines.append(f"  ✓ MAPE < 20% target")
        else:
            lines.append(f"  ⚠ MAPE exceeds 20% target")
    
    lines.append("")
    lines.append("=" * 70)
    
    return "\n".join(lines)


def generate_priority_sku_list(forecast_df, threshold_multiplier: float = 1.5) -> list:
    """
    Generate list of high-priority SKUs needing stock replenishment.
    
    Args:
        forecast_df: Pandas DataFrame with sku_id, effective_forecast_qty columns
        threshold_multiplier: Multiplier for avg demand to flag as HIGH priority
    
    Returns:
        List of dictionaries with SKU priority information
    """
    if len(forecast_df) == 0:
        return []
    
    avg_demand = forecast_df["effective_forecast_qty"].mean()
    
    priorities = []
    for _, row in forecast_df.iterrows():
        qty = row.get("effective_forecast_qty", 0)
        sku = row.get("sku_id", "UNKNOWN")
        
        if qty > avg_demand * threshold_multiplier:
            priority = "CRITICAL" if qty > avg_demand * 2.0 else "HIGH"
        elif qty > avg_demand:
            priority = "MEDIUM"
        else:
            priority = "LOW"
        
        priorities.append({
            "sku_id": sku,
            "effective_forecast_qty": round(qty, 2),
            "priority_level": priority
        })
    
    # Sort by priority (CRITICAL > HIGH > MEDIUM > LOW)
    priority_order = {"CRITICAL": 0, "HIGH": 1, "MEDIUM": 2, "LOW": 3}
    priorities.sort(key=lambda x: priority_order.get(x["priority_level"], 4))
    
    return priorities