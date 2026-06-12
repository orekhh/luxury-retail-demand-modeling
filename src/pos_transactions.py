"""
POS Transaction Data Generator for Luxury Retail Demand Pipeline
================================================================
Simulates global luxury retail POS transactions with regional pricing.
Epic P1-T2: Mock global POS transaction generator with regional pricing.
"""

import random
import datetime as dt
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType


def generate_mock_pos_transactions(
    n_records: int = 1200,
    seed: int = 42
) -> list:
    """
    Generate mock global luxury retail POS transaction records.
    
    Args:
        n_records: Number of POS transactions to generate
        seed: Random seed for reproducibility
    
    Returns:
        List of POS transaction dictionaries
    """
    random.seed(seed)
    
    regions = ['US', 'EU', 'APAC', 'LATAM', 'MEA']
    base_date = dt.datetime(2025, 1, 1)
    
    # Luxury price ranges by region (always positive, high-value)
    base_price_range = {
        'US': (2000, 15000),
        'EU': (1800, 14000),
        'APAC': (1900, 15500),
        'LATAM': (1750, 12000),
        'MEA': (2100, 16000)
    }
    
    records = []
    for i in range(n_records):
        region = random.choice(regions)
        store_num = random.randint(1, 180)
        store_id = f"STORE-{store_num:03d}"
        
        # Luxury prices always positive and high-value
        min_price, max_price = base_price_range[region]
        unit_price = round(random.uniform(min_price, max_price), 2)
        
        # Luxury purchases are typically 1-3 units per transaction
        quantity = random.randint(1, 3)
        
        event_ts = (base_date + dt.timedelta(days=random.randint(0, 364))).strftime("%Y-%m-%dT%H:%M:%S")
        
        records.append({
            "transaction_id": f"TRAN-{i+1:07d}",
            "store_id": store_id,
            "product_skuid": f"PRD{random.randint(100000, 999999):06d}",
            "quantity": quantity,
            "unit_price": unit_price,
            "transaction_dt_utc": event_ts,
            "region_code": region,
        })
    
    return records


def pos_transactions_to_spark_df(
    spark: SparkSession,
    pos_records: list
) -> DataFrame:
    """Convert POS transaction records to a PySpark DataFrame."""
    from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
    
    schema = StructType([
        StructField("transaction_id", StringType()),
        StructField("store_id", StringType()),
        StructField("product_skuid", StringType()),
        StructField("quantity", IntegerType()),
        StructField("unit_price", DoubleType()),
        StructField("transaction_dt_utc", StringType()),
        StructField("region_code", StringType()),
    ])
    
    return spark.createDataFrame(pos_records, schema=schema)


def validate_positive_prices(df) -> tuple:
    """
    Validate that all POS transactions have positive unit prices.
    
    Returns:
        Tuple of (is_valid, positive_count, invalid_count)
    """
    total = df.count()
    positive_count = df.filter(df.unit_price > 0).count()
    invalid_count = total - positive_count
    return (invalid_count == 0, positive_count, invalid_count)


def get_all_stores(df) -> set:
    """Get unique store IDs from POS DataFrame."""
    return set(row.store_id for row in df.collect())


def get_all_regions(df) -> set:
    """Get unique region codes from POS DataFrame."""
    return set(row.region_code for row in df.collect())