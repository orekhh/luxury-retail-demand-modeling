"""
Unit tests for Forecast Metrics Module (Epic P3-T5)
====================================================
Tests MAPE, CI coverage rate, and forecast report generation.
"""

import os
import sys
import pytest

# Add src directory to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))


class TestMAPE:
    """Tests for Mean Absolute Percentage Error computation."""

    def test_mape_perfect_forecast(self):
        """Test MAPE = 0 when predictions are exact."""
        from forecast_metrics import compute_mape
        actual = [100, 200, 300]
        predicted = [100, 200, 300]
        mape = compute_mape(actual, predicted)
        assert mape == 0.0

    def test_mape_same_values(self):
        """Test MAPE for identical values."""
        from forecast_metrics import compute_mape
        actual = [50, 100, 150]
        predicted = [50, 100, 150]
        assert compute_mape(actual, predicted) == 0.0

    def test_mape_same_value_lists(self):
        """Test MAPE with repeated identical values."""
        from forecast_metrics import compute_mape
        actual = [50] * 30
        predicted = [50] * 30
        assert compute_mape(actual, predicted) == 0.0

    def test_mape_consistent_error(self):
        """Test MAPE with consistent over-forecast."""
        from forecast_metrics import compute_mape
        actual = [100, 200, 300]
        predicted = [110, 220, 330]  # Always 10% high
        mape = compute_mape(actual, predicted)
        assert abs(mape - 0.10) < 0.01

    def test_mape_skips_zero_actuals(self):
        """Test that MAPE skips entries where actual is zero."""
        from forecast_metrics import compute_mape
        actual = [0, 200, 300]  # First entry has actual=0
        predicted = [100, 220, 330]
        mape = compute_mape(actual, predicted)
        # Should be MAPE of just the last two entries
        assert 0 < mape < 0.5

    def test_mape_length_mismatch_raises(self):
        """Test that MAPE raises on length mismatch."""
        from forecast_metrics import compute_mape
        with pytest.raises(ValueError):
            compute_mape([100, 200], [100, 200, 300])

    def test_mape_empty_lists(self):
        """Test that MAPE returns 0 for empty lists."""
        from forecast_metrics import compute_mape
        assert compute_mape([], []) == 0.0


class TestCICoverage:
    """Tests for Confidence Interval coverage rate."""

    def test_ci_coverage_perfect(self):
        """Test CI coverage = 1.0 when all actuals are within bounds."""
        from forecast_metrics import compute_ci_coverage
        actual = [100, 200, 300, 400]
        lower = [90, 190, 290, 390]
        upper = [110, 210, 310, 410]
        coverage = compute_ci_coverage(actual, lower, upper)
        assert coverage == 1.0

    def test_ci_coverage_zero(self):
        """Test CI coverage = 0 when all actuals are outside bounds."""
        from forecast_metrics import compute_ci_coverage
        actual = [100, 200, 300]
        lower = [50, 150, 250]
        upper = [90, 190, 290]  # All below actuals
        coverage = compute_ci_coverage(actual, lower, upper)
        assert coverage == 0.0

    def test_ci_coverage_partial(self):
        """Test CI coverage with mixed results."""
        from forecast_metrics import compute_ci_coverage
        actual = [100, 200, 300]
        lower = [90, 150, 250]
        upper = [110, 250, 350]
        coverage = compute_ci_coverage(actual, lower, upper)
        assert 0 < coverage < 1.0

    def test_ci_coverage_empty_lists(self):
        """Test CI coverage returns 0 for empty lists."""
        from forecast_metrics import compute_ci_coverage
        assert compute_ci_coverage([], [], []) == 0.0

    def test_ci_coverage_length_mismatch_raises(self):
        """Test CI coverage raises on length mismatch."""
        from forecast_metrics import compute_ci_coverage
        with pytest.raises(ValueError):
            compute_ci_coverage([100], [90], [110, 120])


class TestForecastReport:
    """Tests for forecast report generation."""

    def test_forecast_report_format(self):
        """Test that report is a non-empty string with expected sections."""
        import pandas as pd
        from forecast_metrics import print_forecast_report
        
        df = pd.DataFrame({
            "effective_forecast_qty": [100.0, 200.0, 300.0]
        })
        
        report = print_forecast_report(df)
        assert isinstance(report, str)
        assert len(report) > 0
        assert "DEMAND FORECASTING" in report or "FORECAST STATISTICS" in report

    def test_forecast_report_with_actuals(self):
        """Test that report includes MAPE when actual data provided."""
        import pandas as pd
        from forecast_metrics import print_forecast_report
        
        forecast_df = pd.DataFrame({
            "effective_forecast_qty": [105.0, 205.0, 305.0]
        })
        actual_df = pd.DataFrame({
            "actual_demand_qty": [100.0, 200.0, 300.0]
        })
        
        report = print_forecast_report(forecast_df, actual_df)
        assert "MAPE" in report


class TestPrioritySKUs:
    """Tests for priority SKU list generation."""

    def test_priority_sku_levels(self):
        """Test that different demand levels produce correct priorities."""
        import pandas as pd
        from forecast_metrics import generate_priority_sku_list
        
        df = pd.DataFrame({
            "sku_id": ["PRD001", "PRD002", "PRD003", "PRD004"],
            "effective_forecast_qty": [500.0, 300.0, 150.0, 50.0]
        })
        
        priorities = generate_priority_sku_list(df, threshold_multiplier=1.5)
        
        # Should have 4 entries
        assert len(priorities) == 4
        
        # First should be highest priority
        assert priorities[0]["priority_level"] in ["CRITICAL", "HIGH"]

    def test_priority_sku_empty(self):
        """Test that empty DataFrame returns empty list."""
        import pandas as pd
        from forecast_metrics import generate_priority_sku_list
        
        df = pd.DataFrame({"sku_id": [], "effective_forecast_qty": []})
        priorities = generate_priority_sku_list(df)
        assert priorities == []

    def test_priority_sku_sorted_correctly(self):
        """Test that SKUs are sorted CRITICAL > HIGH > MEDIUM > LOW."""
        import pandas as pd
        from forecast_metrics import generate_priority_sku_list
        
        # Create wide range of demands: all different priority levels
        df = pd.DataFrame({
            "sku_id": [f"PRD{i:03d}" for i in range(100)],
            "effective_forecast_qty": [i * 10.0 for i in range(100)]
        })
        
        priorities = generate_priority_sku_list(df)
        
        priority_order = {"CRITICAL": 0, "HIGH": 1, "MEDIUM": 2, "LOW": 3}
        prev_order = -1
        for p in priorities:
            curr_order = priority_order[p["priority_level"]]
            assert curr_order >= prev_order, "Priorities should be sorted descending"
            prev_order = curr_order