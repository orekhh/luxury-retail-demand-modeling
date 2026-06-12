"""
Clickstream Data Generator for Luxury Retail Demand Pipeline
=============================================================
Simulates luxury retail clickstream events with VIP launch spike patterns.
Epic P1-T1: Mock clickstream data generator with configurable VIP launch spikes.
"""

import random
import datetime as dt
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType


def create_spark_session(app_name: str = "Clickstream_Ingestion") -> SparkSession:
    """Create a Spark session for clickstream data generation."""
    return (SparkSession.builder
        .appName(app_name)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .master("local[1]")
        .getOrCreate())


def load_vip_calendar(vip_calendar_path: str = None) -> dict:
    """Load VIP event calendar from JSON config file."""
    import json
    if vip_calendar_path is None:
        # Default to config/vip_calendar.json relative to project root
        vip_calendar_path = "../../config/vip_calendar.json"
    
    with open(vip_calendar_path, "r") as f:
        return json.load(f)


def generate_vip_launch_days(vip_calendar: dict, total_days: int = 365) -> list:
    """Generate a set of VIP launch day indices from the calendar."""
    vip_days = set()
    base_date = dt.datetime(2025, 1, 1)
    
    for event in vip_calendar.get("vip_events", []):
        event_date = dt.datetime.strptime(event["date"], "%Y-%m-%d")
        duration = event.get("duration_days", 1)
        
        start_day = (event_date - base_date).days
        for d in range(start_day, min(start_day + duration, total_days)):
            vip_days.add(d)
    
    return vip_days


def generate_mock_clickstream_data(
    spark: SparkSession,
    n_records: int = 5000,
    seed: int = 42,
    vip_calendar_path: str = None
) -> DataFrame:
    """
    Generate mock luxury retail clickstream events with VIP launch spikes.
    
    Args:
        spark: SparkSession instance
        n_records: Number of clickstream events to generate
        seed: Random seed for reproducibility
        vip_calendar_path: Path to VIP event calendar JSON config
    
    Returns:
        PySpark DataFrame with clickstream event columns
    """
    random.seed(seed)
    
    regions = ['US', 'EU', 'APAC', 'LATAM', 'MEA']
    devices = ['mobile', 'desktop', 'tablet', 'in_store_kiosk']
    referrals = ['organic', 'paid_sponsored', 'social', 'email', 'direct']
    normal_pages = ['homepage', 'product_detail', 'cart', 'checkout', 'search_result']
    
    # Load VIP calendar for spike patterns
    vip_data = load_vip_calendar(vip_calendar_path) if vip_calendar_path else None
    vip_events = vip_data.get("vip_events", []) if vip_data else []
    vip_days = generate_vip_launch_days(vip_data, 365) if vip_data else set()
    default_settings = vip_data.get("default_settings", {}) if vip_data else {}
    
    normal_multiplier = default_settings.get("normal_volume_multiplier", 1.0)
    normal_engagement = default_settings.get("normal_engagement_base", 2.0)
    normal_pages_list = default_settings.get("normal_priority_pages", normal_pages)
    
    base_date = dt.datetime(2025, 1, 1)
    records = []
    
    for i in range(n_records):
        day_index = random.randint(0, 364)
        
        # Check if this day falls within a VIP launch window
        is_vip_day = day_index in vip_days
        
        if is_vip_day and vip_events:
            # Find the event with highest multiplier for this day
            best_event = None
            for event in vip_events:
                event_date = dt.datetime.strptime(event["date"], "%Y-%m-%d")
                start_day = (event_date - base_date).days
                duration = event.get("duration_days", 1)
                if start_day <= day_index < start_day + duration:
                    if best_event is None or event["volume_multiplier"] > best_event["volume_multiplier"]:
                        best_event = event
            
            if best_event:
                volume_boost = random.randint(1, int(best_event["volume_multiplier"]))
                engagement_level = random.uniform(
                    best_event.get("engagement_base", 7.0),
                    best_event.get("engagement_base", 7.0) + 3.0
                )
                target_pages = best_event.get("priority_pages", normal_pages_list)
            else:
                volume_boost = int(normal_multiplier)
                engagement_level = random.uniform(1.0, 3.0)
                target_pages = normal_pages_list
        else:
            # Normal browsing pattern
            volume_boost = int(normal_multiplier)
            engagement_level = random.uniform(1.0, 3.0)
            target_pages = normal_pages_list
        
        event_ts = base_date + dt.timedelta(days=day_index) + dt.timedelta(minutes=random.randint(0, 1439))
        
        records.append({
            "event_id": f"EVT{i+1:06d}",
            "session_id": f"SES-{random.randint(1000, 9999):04d}",
            "product_skuid": f"PRD{random.randint(100000, 999999):06d}",
            "page_type": random.choice(target_pages),
            "timestamp_utc": event_ts.strftime("%Y-%m-%dT%H:%M:%S"),
            "region_code": random.choice(regions),
            "device_type": random.choice(devices),
            "referral_source": random.choice(referrals),
            "engagement_score": round(engagement_level + volume_boost, 2),
        })
    
    schema = StructType([
        StructField("event_id", StringType()),
        StructField("session_id", StringType()),
        StructField("product_skuid", StringType()),
        StructField("page_type", StringType()),
        StructField("timestamp_utc", StringType()),
        StructField("region_code", StringType()),
        StructField("device_type", StringType()),
        StructField("referral_source", StringType()),
        StructField("engagement_score", DoubleType()),
    ])
    
    df = spark.createDataFrame(records, schema=schema)
    return df


def get_high_intent_events(df: DataFrame, threshold: float = 40.0) -> int:
    """Count high-intent VIP events above engagement threshold."""
    return df.filter(df.engagement_score > threshold).count()