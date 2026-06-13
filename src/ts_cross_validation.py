"""Time-series cross-validation for demand forecasting models."""
import pandas as pd
import numpy as np
from typing import Optional, List


try:
    from prophet import Prophet
    HAS_PROPHET = True
except ImportError:
    HAS_PROPHET = False


def perform_cross_validation(
    prophet_model: "Prophet",
    history_df: pd.DataFrame,
    horizon_days: str = "90 days",
    period_days: int = 14,
    initial_days: int = 365
) -> pd.DataFrame:
    """Run Prophet cross_validation with rolling origin.
    
    Evaluates model performance on out-of-sample folds by repeatedly
    training on expanding windows and predicting held-out periods.
    
    Args:
        prophet_model: Already-fitted Prophet model instance
        history_df: DataFrame with ds (dates) and y (demand) columns used for training
        horizon_days: String specifying prediction horizon (e.g., "90 days", "30 days")
        period_days: Days between successive validation folds
        initial_days: Number of initial data points for first training window
    
    Returns:
        DataFrame with columns: true, predicted, residual, horizon for each fold.
    
    Raises:
        ImportError: If prophet is not installed
    """
    if not HAS_PROPHET:
        raise ImportError("prophet is required for cross_validation")
    
    from prophet.diagnostics import cross_validation as _cv
    
    df_cv = _cv(
        prophet_model,
        horizon=horizon_days,
        period=period_days,
        initial=initial_days
    )
    
    return df_cv


def compute_oos_metrics(df_cv: pd.DataFrame) -> dict:
    """Compute out-of-sample metrics from cross-validation results.
    
    Args:
        df_cv: Output DataFrame from perform_cross_validation()
    
    Returns:
        dict with keys: mape, smape, mae, rmse, coverage (all float or None)
    """
    # Add absolute percentage error (handle zeros to avoid division by zero)
    df = df_cv.copy()
    df["abs_pct_error"] = abs(df["true"] - df["predicted"]) / np.maximum(abs(df["true"]), 1e-8)
    
    # Compute coverage (fraction of actuals within Prophet's original prediction intervals)
    if "yhat_lower" in df.columns and "yhat_upper" in df.columns:
        coverage = ((df["true"] >= df["yhat_lower"]) & (df["true"] <= df["yhat_upper"])).mean()
    else:
        coverage = None
    
    metrics = {
        "mape": float(df["abs_pct_error"].mean()),
        "smape": float((2 * abs(df["true"] - df["predicted"]) / 
                        (np.abs(df["true"]) + np.abs(df["predicted"]))).mean()),
        "mae": float((df["true"] - df["predicted"]).abs().mean()),
        "rmse": float(np.sqrt(((df["true"] - df["predicted"]) ** 2).mean())),
        "coverage": coverage,
    }
    
    return metrics


def optimize_changepoint_prior(
    history_df: pd.DataFrame,
    candidate_priors: Optional[List[float]] = None,
    seed: int = 42
) -> float:
    """Grid search for optimal changepoint_prior_scale via cross-validation.
    
    Trains multiple Prophet models with different prior scales and selects
    the one with the lowest out-of-sample MAPE.
    
    Args:
        history_df: DataFrame with ds (dates) and y (demand) columns
        candidate_priors: List of changepoint_prior_scale values to test
        seed: Random seed for reproducibility
    
    Returns:
        Best changepoint_prior_scale by lowest cross-validated MAPE.
    
    Raises:
        ValueError: If history_df is empty or invalid
    """
    if history_df.empty:
        raise ValueError("Cannot optimize changepoint_prior on empty history_df")
    
    if candidate_priors is None:
        candidate_priors = [0.001, 0.01, 0.05, 0.1, 0.2, 0.5]
    
    np.random.seed(seed)
    
    best_prior = 0.05
    best_mape = float('inf')
    
    for prior in candidate_priors:
        # Train model with this prior
        model = Prophet(changepoint_prior_scale=prior)
        model.fit(history_df)
        
        # Cross-validate
        try:
            cv_df = perform_cross_validation(model, history_df)
            metrics = compute_oos_metrics(cv_df)
            mape = metrics["mape"]
        except Exception:
            mape = float('inf')  # CV failed; skip this prior
        
        if mape < best_mape:
            best_mape = mape
            best_prior = prior
    
    print(f"   ✅ Optimal changepoint_prior_scale: {best_prior} (CV MAPE: {best_mape:.4f})")
    return best_prior


def compute_mase(
    df_cv: pd.DataFrame,
    naive_history: Optional[pd.Series] = None
) -> float:
    """Compute Mean Absolute Scaled Error (MASE) from cross-validation results.
    
    MASE compares forecast accuracy against a naive baseline (last value prediction).
    MASE < 1 means the model beats the naive baseline.
    
    Args:
        df_cv: Cross-validation output DataFrame
        naive_history: Original time series for computing naive scaling factor
    
    Returns:
        MASE float value, or None if scaling factor cannot be computed
    """
    if naive_history is None or len(naive_history) < 2:
        return None
    
    # Naive baseline error (in-sample)
    naive_errors = np.diff(naive_history).astype(float).abs()
    scaling_factor = naive_errors.mean()
    
    if scaling_factor == 0:
        return None
    
    # MASE = mean(|residuals| / scaling_factor)
    mase = (df_cv["residual"].abs() / scaling_factor).mean()
    return float(mase)