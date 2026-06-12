"""
Unit tests for Clickstream Ingestion Module (Epic P1-T5)
=========================================================
Tests mock clickstream data generation with VIP launch spike patterns.
"""

import os
import sys
import pytest

# Add src directory to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))

from pyspark.sql import SparkSession
import datetime as dt


@pytest.fixture(scope="module")
def spark():
    """Create a Spark session for testing."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark_session = (SparkSession.builder
        .appName("Clickstream_Tests")
        .config("spark.sql.adaptive.enabled", "true")
        .master("local[1]")
        .getOrCreate())
    yield spark_session
    spark_session.stop()


@pytest.fixture(scope="module")
def clickstream_df(spark):
    """Generate mock clickstream data for testing."""
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))
    from clickstream_ingestion import generate_mock_clickstream_data
    return generate_mock_clickstream_data(spark, n_records=5000, seed=42)


class TestMockClickstreamData:
    """Tests for generate_mock_clickstream_data function."""

    def test_record_count(self, spark):
        """Test that 5000 clickstream events are generated."""
        from clickstream_ingestion import generate_mock_clickstream_data
        df = generate_mock_clickstream_data(spark, n_records=5000, seed=42)
        assert df.count() == 5000

    def test_record_count_custom_n(self, spark):
        """Test custom record count."""
        from clickstream_ingestion import generate_mock_clickstream_data
        df = generate_mock_clickstream_data(spark, n_records=1000, seed=42)
        assert df.count() == 1000

    def test_high_intent_events_present(self, spark):
        """Test that VIP launch high-intent events exist (engagement > 40)."""
        from clickstream_ingestion import generate_mock_clickstream_data, get_high_intent_events
        df = generate_mock_clickstream_data(spark, n_records=5000, seed=42)
        high_intent_count = get_high_intent_events(df, threshold=40.0)
        assert high_intent_count > 0, "Expected some VIP high-intent events (engagement_score > 40)"

    def test_seed_reproducibility(self, spark):
        """Test that seed produces reproducible results."""
        from clickstream_ingestion import generate_mock_clickstream_data
        df1 = generate_mock_clickstream_data(spark, n_records=5000, seed=42)
        df2 = generate_mock_clickstream_data(spark, n_records=5000, seed=42)
        data1 = sorted(df1.collect(), key=lambda x: x.event_id)
        data2 = sorted(df2.collect(), key=lambda x: x.event_id)
        assert data1 == data2

    def test_all_regions_present(self, spark):
        """Test that all expected regions appear."""
        from clickstream_ingestion import generate_mock_clickstream_data
        df = generate_mock_clickstream_data(spark, n_records=5000, seed=42)
        regions = set(row.region_code for row in df.collect())
        expected_regions = {"US", "EU", "APAC", "LATAM", "MEA"}
        assert expected_regions.issubset(regions), f"Missing regions: {expected_regions - regions}"

    def test_all_device_types_present(self, spark):
        """Test that all expected device types appear."""
        from clickstream_ingestion import generate_mock_clickstream_data
        df = generate_mock_clickstream_data(spark, n_records=5000, seed=42)
        devices = set(row.device_type for row in df.collect())
        expected_devices = {"mobile", "desktop", "tablet", "in_store_kiosk"}
        assert expected_devices.issubset(devices), f"Missing devices: {expected_devices - devices}"

    def test_all_page_types_present(self, spark):
        """Test that all expected page types appear."""
        from clickstream_ingestion import generate_mock_clickstream_data
        df = generate_mock_clickstream_data(spark, n_records=5000, seed=42)
        pages = set(row.page_type for row in df.collect())
        expected_pages = {"homepage", "product_detail", "cart", "checkout", "search_result"}
        assert expected_pages.issubset(pages), f"Missing pages: {expected_pages - pages}"

    def test_event_id_format(self, spark):
        """Test that event IDs have correct format EVT-XXXXXX."""
        from clickstream_ingestion import generate_mock_clickstream_data
        df = generate_mock_clickstream_data(spark, n_records=1000, seed=42)
        event_ids = [row.event_id for row in df.collect()]
        for eid in event_ids:
            assert eid.startswith("EVT"), f"Event ID {eid} does not start with EVT"

    def test_timestamp_utc_format(self, spark):
        """Test that timestamps are valid UTC strings."""
        from clickstream_ingestion import generate_mock_clickstream_data
        df = generate_mock_clickstream_data(spark, n_records=1000, seed=42)
        timestamps = [row.timestamp_utc for row in df.collect()]
        for ts in timestamps:
            # Should parse without error
            dt.datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S")

    def test_unique_event_ids(self, spark):
        """Test that all event IDs are unique."""
        from clickstream_ingestion import generate_mock_clickstream_data
        df = generate_mock_clickstream_data(spark, n_records=5000, seed=42)
        event_ids = [row.event_id for row in df.collect()]
        assert len(event_ids) == len(set(event_ids)), "Event IDs should be unique"

    def test_vip_page_bias(self, spark):
        """Test that VIP days prefer product_detail and checkout pages."""
        from clickstream_ingestion import generate_mock_clickstream_data
        df = generate_mock_clickstream_data(spark, n_records=5000, seed=42)
        vip_events = df.filter(df.engagement_score > 40).collect()
        if len(vip_events) > 0:
            vip_pages = set(row.page_type for row in vip_events)
            # VIP events should favor high-intent pages
            assert "product_detail" in vip_pages or "checkout" in vip_pages, \
                "VIP events should prefer product_detail or checkout pages"