"""MLflow integration for demand forecasting experiment tracking."""
import tempfile
import os
import pickle
import pandas as pd
from datetime import datetime
from typing import Optional


def start_experiment(experiment_name: str = "luxury-retail-demand-forecasting") -> str:
    """Initialize MLflow experiment and return run ID.
    
    Args:
        experiment_name: Name of the MLflow experiment to create/use
    
    Returns:
        MLflow run ID string
    
    Raises:
        ImportError: If mlflow is not installed
    """
    try:
        import mlflow
    except ImportError:
        print("   ⚠ MLflow not installed. Skipping experiment tracking.")
        print("   Install with: pip install mlflow")
        return "no_mlflow_run"
    
    mlflow.set_experiment(experiment_name)
    run = mlflow.start_run(
        run_name=f"demand_forecast_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    )
    return run.info.run_id


def end_experiment(run_id: str, status: str = "finished") -> None:
    """End the current MLflow run with appropriate status.
    
    Args:
        run_id: The MLflow run ID to end
        status: Run status - 'finished', 'failed', or 'cancelled'
    """
    try:
        import mlflow
        if run_id != "no_mlflow_run":
            mlflow.end_run(status=status)
    except ImportError:
        pass


def log_prophet_params(
    yearly_seasonality: bool,
    weekly_seasonality: bool,
    changepoint_prior_scale: float,
    econometric_lags: list,
    seed: int,
    forecast_horizon_days: int
) -> None:
    """Log Prophet and pipeline hyperparameters to MLflow.
    
    Args:
        yearly_seasonality: Whether yearly seasonality is enabled
        weekly_seasonality: Whether weekly seasonality is enabled
        changepoint_prior_scale: Prophet changepoint prior scale parameter
        econometric_lags: List of lag periods for econometric adjustment
        seed: Random seed used
        forecast_horizon_days: Forecast horizon in days
    """
    try:
        import mlflow
        
        # Only log if an MLflow run is active
        client = mlflow.tracking.MlflowClient()
        active_run = mlflow.active_run()
        if active_run is None:
            return
        
        mlflow.log_params({
            "yearly_seasonality": yearly_seasonality,
            "weekly_seasonality": weekly_seasonality,
            "changepoint_prior_scale": changepoint_prior_scale,
            "econometric_lags": str(econometric_lags),
            "seed": seed,
            "forecast_horizon_days": forecast_horizon_days
        })
    except ImportError:
        pass


def log_forecast_metrics(
    mape: float,
    ci_coverage: float,
    mae: Optional[float] = None,
    rmse: Optional[float] = None,
    mase: Optional[float] = None
) -> None:
    """Log forecast accuracy metrics to MLflow.
    
    Args:
        mape: Mean Absolute Percentage Error (lower is better)
        ci_coverage: Fraction of actuals within prediction intervals (higher is better)
        mae: Mean Absolute Error (optional)
        rmse: Root Mean Squared Error (optional)
        mase: Mean Absolute Scaled Error (optional)
    """
    try:
        import mlflow
        
        active_run = mlflow.active_run()
        if active_run is None:
            return
        
        metrics = {
            "mape": mape,
            "ci_coverage": ci_coverage
        }
        if mae is not None:
            metrics["mae"] = mae
        if rmse is not None:
            metrics["rmse"] = rmse
        if mase is not None:
            metrics["mase"] = mase
        
        mlflow.log_metrics(metrics)
    except ImportError:
        pass


def log_model(
    model,
    prophet_forecast: pd.DataFrame,
    experiment_name: str = "luxury-retail-demand-forecasting"
) -> Optional[str]:
    """Log Prophet model and forecast output as MLflow artifacts.
    
    Args:
        model: Fitted Prophet model instance
        prophet_forecast: DataFrame with forecast predictions
        experiment_name: MLflow experiment name
    
    Returns:
        Run ID string or None if MLflow unavailable
    """
    try:
        import mlflow
        
        mlflow.set_experiment(experiment_name)
        
        # Save Prophet model to temp file (no native MLflow flavor for Prophet)
        with tempfile.NamedTemporaryFile(suffix=".pkl", delete=False, dir="/tmp") as f:
            pickle.dump(model, f)
            model_path = f.name
        
        mlflow.log_artifact(model_path, artifact_path="models")
        
        # Save forecast as CSV artifact
        forecast_csv = tempfile.NamedTemporaryFile(suffix=".csv", delete=False, dir="/tmp")
        prophet_forecast.to_csv(forecast_csv.name, index=False)
        mlflow.log_artifact(forecast_csv.name, artifact_path="forecasts")
        
        return mlflow.active_run().info.run_id if mlflow.active_run() else None
        
    except ImportError:
        print("   ⚠ MLflow not installed. Cannot log model artifacts.")
        return None
    except Exception as e:
        print(f"   ⚠ Error logging model: {e}")
        return None


def compare_runs(
    experiment_name: str = "luxury-retail-demand-forecasting",
    n: int = 5
) -> pd.DataFrame:
    """Compare last N runs by MAPE for A/B analysis.
    
    Args:
        experiment_name: MLflow experiment name
        n: Number of top runs to retrieve (ordered by lowest MAPE)
    
    Returns:
        DataFrame with run comparison metrics, or empty DataFrame if MLflow unavailable
    """
    try:
        import mlflow
    except ImportError:
        return pd.DataFrame(columns=["run_id", "mape", "ci_coverage", "changepoint_prior_scale", "created_at"])
    
    client = mlflow.tracking.MlflowClient()
    experiment = client.get_experiment_by_name(experiment_name)
    
    if experiment is None:
        return pd.DataFrame(columns=["run_id", "mape", "ci_coverage", "changepoint_prior_scale", "created_at"])
    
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
            "created_at": datetime.fromtimestamp(run.info.start_time / 1000.0) if run.info.start_time else None
        })
    
    return pd.DataFrame(data)