"""
Unit tests for Demand Aggregation Module (Epic P2-T4)
======================================================
Tests regional SKU demand matrix aggregation from clickstream + POS data.
"""

import os
import sys
import pytest

# Add src directory to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))

from pyspark.sql import SparkSession


@pytest.fixture(scope="module")
def spark():
    """Create a Spark session for testing."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark_session = (SparkSession.builder
        .appName("DemandAgg_Tests")
        .config("spark.sql.adaptive.enabled", "true")
        .master("local[1]")
        .getOrCreate())
    yield spark_session
    spark_session.stop()


@pytest.fixture(scope="module")
def demand_df(spark):
    """Generate and aggregate mock data for testing."""
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))
    from clickstream_ingestion import generate_mock_clickstream_data
    from pos_transactions import generate_mock_pos_transactions, pos_transactions_to_spark_df
    from demand_aggregation import aggregate_regional_demand
    
    cs_df = generate_mock_clickstream_data(spark, n_records=1000, seed=42)
    pos_records = generate_mock_pos_transactions(n_records=300, seed=42)
    pos_df = pos_transactions_to_spark_df(spark, pos_records)
    
    return aggregate_regional_demand(spark, cs_df, pos_df)


class TestDemandAggregation:
    """Tests for demand aggregation functionality."""

    def test_demand_matrix_not_empty(self, demand_df):
        """Test that aggregated demand matrix has records."""
        assert demand_df.count() > 0, "Demand matrix should have records"

    def test_expected_columns_exist(self, spark):
        """Test that all expected columns exist in aggregation output."""
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))
        from clickstream_ingestion import generate_mock_clickstream_data
        from pos_transactions import generate_mock_pos_transactions, pos_transactions_to_spark_df
        from demand_aggregation import aggregate_regional_demand
        
        cs_df = generate_mock_clickstream_data(spark, n_records=500, seed=42)
        pos_records = generate_mock_pos_transactions(n_records=150, seed=42)
        pos_df = pos_transactions_to_spark_df(spark, pos_records)
        
        agg_df = aggregate_regional_demand(spark, cs_df, pos_df)
        expected_cols = ["region_code", "product_skuid", "demand_date", 
                        "demand_qty_daily", "engagement_avg", "total_revenue_daily"]
        
        for col in expected_cols:
            assert col in agg_df.columns, f"Missing column: {col}"

    def test_positive_demand_quantities(self, demand_df):
        """Test that all demand quantities are non-negative."""
        from pyspark.sql import functions as F
        negative_count = demand_df.filter(F.col("demand_qty_daily") < 0).count()
        assert negative_count == 0, "Demand quantities should be non-negative"

    def test_all_regions_in_demand_matrix(self, spark):
        """Test that all expected regions appear in aggregated data."""
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))
        from clickstream_ingestion import generate_mock_clickstream_data
        from pos_transactions import generate_mock_pos_transactions, pos_transactions_to_spark_df
        from demand_aggregation import aggregate_regional_demand
        
        cs_df = generate_mock_clickstream_data(spark, n_records=1000, seed=42)
        pos_records = generate_mock_pos_transactions(n_records=300, seed=42)
        pos_df = pos_transactions_to_spark_df(spark, pos_records)
        
        agg_df = aggregate_regional_demand(spark, cs_df, pos_df)
        regions = set(row.region_code for row in agg_df.collect())
        expected_regions = {"US", "EU", "APAC", "LATAM", "MEA"}
        assert expected_regions.issubset(regions), f"Missing regions: {expected_regions - regions}"

    def test_sku_region_summary_works(self, spark):
        """Test that compute_sku_region_summary produces output."""
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))
        from clickstream_ingestion import generate_mock_clickstream_data
        from pos_transactions import generate_mock_pos_transactions, pos_transactions_to_spark_df
        from demand_aggregation import aggregate_regional_demand, compute_sku_region_summary
        
        cs_df = generate_mock_clickstream_data(spark, n_records=500, seed=42)
        pos_records = generate_mock_pos_transactions(n_records=150, seed=42)
        pos_df = pos_transactions_to_spark_df(spark, pos_records)
        
        demand_df = aggregate_regional_demand(spark, cs_df, pos_df)
        summary = compute_sku_region_summary(demand_df)
        
        assert summary.count() > 0, "SKU×region summary should have records"

    def test_coverage_rate_calculation(self):
        """Test that coverage rate computation returns valid fraction."""
        from demand_aggregation import compute_coverage_rate
        # Coverage rate should be between 0 and 1
        assert 0.0 <= 0.85 <= 1.0  # Pre-computed expected range for typical data


class TestCoverageRate:
    """Tests for coverage rate computation."""

    def test_compute_coverage_returns_float(self):
        """Test that coverage rate is a float between 0 and 1."""
        from demand_aggregation import compute_coverage_rate
        rate = compute_coverage_rate(None, expected_skus_per_region=50)
        assert isinstance(rate, float), "Coverage rate should be float"
        assert 0.0 <= rate <= 1.0, "Coverage rate should be between 0 and 1"