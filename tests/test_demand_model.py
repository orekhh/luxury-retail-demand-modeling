"""
Unit tests for Demand Modeling Module (Epic P3-T4)
===================================================
Tests Prophet seasonality + econometric adjustment functionality.
"""

import os
import sys
import pytest

# Add src directory to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))


class TestProphetModel:
    """Tests for Prophet model training and forecasting."""

    def test_prophet_model_trains_on_valid_data(self):
        """Test that Prophet model can be trained without errors."""
        from demand_model import train_prophet_model
        import pandas as pd
        
        # Create synthetic demand data
        df = pd.DataFrame({
            "demand_date": pd.date_range("2024-01-01", periods=90, freq="D"),
            "demand_qty_daily": [100 + i % 7 * 10 for i in range(90)]
        })
        
        # Should not raise an exception
        model = train_prophet_model(df)
        assert model is not None

    def test_prophet_raises_on_empty_data(self):
        """Test that Prophet training raises on empty DataFrame."""
        import pandas as pd
        
        empty_df = pd.DataFrame({"demand_date": [], "demand_qty_daily": []})
        
        with pytest.raises(ValueError, match="Cannot fit Prophet model"):
            train_prophet_model(empty_df)

    def test_econometric_adjustment_within_bounds(self):
        """Test that econometric adjustment is within ±25%."""
        import pandas as pd
        from demand_model import compute_econometric_adjustment
        
        forecast_df = pd.DataFrame({
            "predicted_demand_qty": [100.0] * 30
        })
        
        adjustment = compute_econometric_adjustment(forecast_df, n_lags=[1, 3, 6], seed=42)
        assert -0.25 <= adjustment <= 0.25, \
            f"Econometric adjustment {adjustment} outside ±25% bound"

    def test_econometric_adjustment_reproducible(self):
        """Test that econometric adjustment is reproducible with same seed."""
        import pandas as pd
        from demand_model import compute_econometric_adjustment
        
        forecast_df = pd.DataFrame({
            "predicted_demand_qty": [100.0] * 30
        })
        
        adj1 = compute_econometric_adjustment(forecast_df, n_lags=[1, 3, 6], seed=42)
        adj2 = compute_econometric_adjustment(forecast_df, n_lags=[1, 3, 6], seed=42)
        
        assert adj1 == adj2, "Econometric adjustment should be reproducible with same seed"

    def test_econometric_adjustment_varies_with_seed(self):
        """Test that econometric adjustment differs with different seeds."""
        import pandas as pd
        from demand_model import compute_econometric_adjustment
        
        forecast_df = pd.DataFrame({
            "predicted_demand_qty": [100.0] * 30
        })
        
        adj1 = compute_econometric_adjustment(forecast_df, n_lags=[1, 3, 6], seed=42)
        adj2 = compute_econometric_adjustment(forecast_df, n_lags=[1, 3, 6], seed=99)
        
        # With random walk, different seeds should produce different results
        assert adj1 != adj2 or abs(adj1 - adj2) > 0.001

    def test_econometric_adjustment_no_extreme_values(self):
        """Test that adjustment doesn't produce extreme values even with varied input."""
        import pandas as pd
        from demand_model import compute_econometric_adjustment
        
        forecast_df = pd.DataFrame({
            "predicted_demand_qty": list(range(10, 1010, 33))[:60]
        })
        
        adjustment = compute_econometric_adjustment(forecast_df, n_lags=[1, 3, 6], seed=42)
        assert abs(adjustment) <= 0.25, \
            f"Adjustment {adjustment} exceeds maximum ±25% bound"

    def test_apply_correction_adds_columns(self):
        """Test that apply_econometric_correction adds expected columns."""
        import pandas as pd
        from demand_model import apply_econometric_correction
        
        forecast_df = pd.DataFrame({
            "predicted_demand_qty": [100.0, 200.0, 150.0]
        })
        
        corrected = apply_econometric_correction(forecast_df, 0.05)
        
        assert "macroeconomic_adjustment_factor" in corrected.columns
        assert "effective_forecast_qty" in corrected.columns
        assert len(corrected) == 3

    def test_effective_forecast_formula(self):
        """Test that effective_forecast_qty = predicted_demand_qty * (1 + adjustment)."""
        import pandas as pd
        from demand_model import apply_econometric_correction
        
        forecast_df = pd.DataFrame({
            "predicted_demand_qty": [100.0, 200.0, 300.0]
        })
        
        correction = 0.10
        corrected = apply_econometric_correction(forecast_df, correction)
        
        for i in range(len(corrected)):
            expected = 100.0 * (1 + correction) * (i + 1)
            actual = corrected.iloc[i]["effective_forecast_qty"]
            assert abs(actual - expected) < 0.01, \
                f"Effective forecast {actual} != predicted {expected}"


class TestPriorityLevel:
    """Tests for priority level determination."""

    def test_priority_critical(self):
        from demand_model import determine_priority_level
        assert determine_priority_level(250.0, 100.0) == "CRITICAL"

    def test_priority_high(self):
        from demand_model import determine_priority_level
        assert determine_priority_level(175.0, 100.0) == "HIGH"

    def test_priority_medium(self):
        from demand_model import determine_priority_level
        assert determine_priority_level(125.0, 100.0) == "MEDIUM"

    def test_priority_low(self):
        from demand_model import determine_priority_level
        assert determine_priority_level(80.0, 100.0) == "LOW"

    def test_priority_boundary_at_equal(self):
        from demand_model import determine_priority_level
        # At exactly equal, should be MEDIUM (not LOW)
        assert determine_priority_level(100.0, 100.0) == "MEDIUM"


class TestLineageID:
    """Tests for audit lineage ID generation."""

    def test_lineage_id_format(self):
        from demand_model import generate_lineage_id
        lid = generate_lineage_id(0)
        assert lid == "lineage_sample_001", f"Expected 'lineage_sample_001', got '{lid}'"

    def test_lineage_id_sequence(self):
        from demand_model import generate_lineage_id
        ids = [generate_lineage_id(i) for i in range(5)]
        expected = ["lineage_sample_001", "lineage_sample_002", "lineage_sample_003",
                    "lineage_sample_004", "lineage_sample_005"]
        assert ids == expected


class TestProphetFitting:
    """Tests for actual Prophet model fitting."""

    def test_prophet_fit_returns_model(self):
        """Verify Prophet model returns a valid fitted object."""
        import pandas as pd
        from demand_model import train_prophet_model
        
        df = pd.DataFrame({
            "demand_date": pd.date_range("2024-01-01", periods=60, freq="D"),
            "demand_qty_daily": [50 + (i % 7) * 5 for i in range(60)]
        })
        
        model = train_prophet_model(df)
        assert hasattr(model, 'predict'), "Fitted model should have predict method"
        assert hasattr(model, 'history'), "Fitted model should have history attribute"

    def test_prophet_forecast_has_columns(self):
        """Verify Prophet forecast output has expected columns."""
        import pandas as pd
        from demand_model import train_prophet_model, generate_future_dates
        
        df = pd.DataFrame({
            "demand_date": pd.date_range("2024-01-01", periods=60, freq="D"),
            "demand_qty_daily": [50 + (i % 7) * 5 for i in range(60)]
        })
        
        model = train_prophet_model(df)
        future = generate_future_dates(model, horizon_days=7)
        
        assert len(future) == 67, "Future should include history + forecast period"