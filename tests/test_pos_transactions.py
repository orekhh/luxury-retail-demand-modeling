"""
Unit tests for POS Transaction Module (Epic P1-T6)
====================================================
Tests mock global POS transaction data generation with regional pricing.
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
        .appName("POS_Tests")
        .config("spark.sql.adaptive.enabled", "true")
        .master("local[1]")
        .getOrCreate())
    yield spark_session
    spark_session.stop()


@pytest.fixture(scope="module")
def pos_df(spark):
    """Generate mock POS transactions for testing."""
    from pos_transactions import generate_mock_pos_transactions, pos_transactions_to_spark_df
    records = generate_mock_pos_transactions(n_records=1200, seed=42)
    return pos_transactions_to_spark_df(spark, records)


class TestMockPosTransactions:
    """Tests for generate_mock_pos_transactions function."""

    def test_record_count(self):
        """Test that 1200 POS transactions are generated."""
        from pos_transactions import generate_mock_pos_transactions
        records = generate_mock_pos_transactions(n_records=1200, seed=42)
        assert len(records) == 1200

    def test_record_count_custom_n(self):
        """Test custom transaction count."""
        from pos_transactions import generate_mock_pos_transactions
        records = generate_mock_pos_transactions(n_records=500, seed=42)
        assert len(records) == 500

    def test_all_positive_prices(self, spark):
        """Test that all POS transactions have positive unit prices."""
        from pos_transactions import validate_positive_prices
        is_valid, pos_count, inv_count = validate_positive_prices(pos_df)
        assert is_valid, f"Expected all prices > 0, found {inv_count} invalid"
        assert pos_count == 1200

    def test_seed_reproducibility(self):
        """Test that seed produces reproducible results."""
        from pos_transactions import generate_mock_pos_transactions
        records1 = generate_mock_pos_transactions(n_records=500, seed=42)
        records2 = generate_mock_pos_transactions(n_records=500, seed=42)
        assert records1 == records2

    def test_all_regions_present(self, spark):
        """Test that all expected regions appear."""
        regions = set(row.region_code for row in pos_df.collect())
        expected_regions = {"US", "EU", "APAC", "LATAM", "MEA"}
        assert expected_regions.issubset(regions), f"Missing regions: {expected_regions - regions}"

    def test_store_id_format(self, spark):
        """Test that store IDs have correct format STORE-XXX."""
        stores = set(row.store_id for row in pos_df.collect())
        for sid in stores:
            assert sid.startswith("STORE-"), f"Store ID {sid} does not start with STORE-"
            parts = sid.split("-")
            assert len(parts) == 2, f"Store ID {sid} has wrong format"
            assert int(parts[1]) >= 1 and int(parts[1]) <= 180, \
                f"Store number {parts[1]} out of range 1-180"

    def test_transaction_id_format(self):
        """Test that transaction IDs have correct format TRAN-XXXXXXX."""
        from pos_transactions import generate_mock_pos_transactions
        records = generate_mock_pos_transactions(n_records=500, seed=42)
        for rec in records:
            assert rec["transaction_id"].startswith("TRAN-"), \
                f"Transaction ID {rec['transaction_id']} does not start with TRAN-"

    def test_quantity_range(self):
        """Test that all quantities are 1-3 (luxury typical range)."""
        from pos_transactions import generate_mock_pos_transactions
        records = generate_mock_pos_transactions(n_records=500, seed=42)
        for rec in records:
            assert 1 <= rec["quantity"] <= 3, \
                f"Quantity {rec['quantity']} out of luxury range 1-3"

    def test_regional_pricing_ranges(self):
        """Test that prices match expected regional luxury ranges."""
        from pos_transactions import generate_mock_pos_transactions
        records = generate_mock_pos_transactions(n_records=5000, seed=42)
        
        expected_ranges = {
            'US': (2000, 15000),
            'EU': (1800, 14000),
            'APAC': (1900, 15500),
            'LATAM': (1750, 12000),
            'MEA': (2100, 16000)
        }
        
        for rec in records:
            region = rec["region_code"]
            price = rec["unit_price"]
            min_p, max_p = expected_ranges[region]
            assert min_p <= price <= max_p, \
                f"Price {price} for region {region} out of expected range [{min_p}, {max_p}]"

    def test_unique_transaction_ids(self):
        """Test that all transaction IDs are unique."""
        from pos_transactions import generate_mock_pos_transactions
        records = generate_mock_pos_transactions(n_records=1200, seed=42)
        txn_ids = [r["transaction_id"] for r in records]
        assert len(txn_ids) == len(set(txn_ids)), "Transaction IDs should be unique"

    def test_all_stores_in_range(self, spark):
        """Test that all store IDs are within valid range 1-180."""
        stores = get_all_stores(pos_df)
        for sid in stores:
            store_num = int(sid.split("-")[1])
            assert 1 <= store_num <= 180, f"Store number {store_num} out of range 1-180"


def get_all_stores(df):
    """Get unique store IDs from POS DataFrame."""
    return set(row.store_id for row in df.collect())