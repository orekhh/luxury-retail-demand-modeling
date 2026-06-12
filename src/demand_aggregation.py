"""
Demand Aggregation Engine for Luxury Retail Pipeline (Epic P2-T1)
===================================================================
Aggregates clickstream + POS data into regional SKU demand matrix.
"""

import datetime as dt
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def aggregate_regional_demand(
    spark: SparkSession,
    clickstream_df: DataFrame,
    pos_df: DataFrame
) -> DataFrame:
    """
    Aggregate clickstream and POS data into regional SKU demand matrix.
    
    Args:
        spark: SparkSession instance
        clickstream_df: Clickstream events DataFrame with engagement_score
        pos_df: POS transactions DataFrame with quantity and unit_price
    
    Returns:
        DataFrame with columns: region_code, product_skuid, demand_date,
        demand_qty_daily, engagement_avg, total_revenue_daily
    """
    # Extract date from clickstream timestamps
    clickstream_dates = clickstream_df.withColumn(
        "demand_date",
        F.to_date(F.col("timestamp_utc"))
    ).withColumn(
        "engagement_score",
        F.when(F.col("engagement_score") > 40, F.lit(1))  # VIP high-intent flag
         .otherwise(F.lit(0))
    )
    
    # Aggregate clickstream engagement by region × sku × date
    clickstream_agg = clickstream_dates.groupBy(
        "region_code", "product_skuid", "demand_date"
    ).agg(
        F.sum("engagement_score").alias("vip_engagement_count"),
        F.avg(clickstream_dates["engagement_score"]).alias("clickstream_engagement_avg"),
        F.count("*").alias("page_views")
    )
    
    # Aggregate POS transactions by region × sku × date
    pos_dates = pos_df.withColumn(
        "demand_date",
        F.to_date(F.col("transaction_dt_utc"))
    )
    
    pos_agg = pos_dates.groupBy(
        "region_code", "product_skuid", "demand_date"
    ).agg(
        F.sum("quantity").alias("pos_quantity"),
        F.avg("unit_price").alias("avg_unit_price"),
        F.count("*").alias("pos_transactions")
    )
    
    # Join clickstream + POS aggregations
    demand_matrix = clickstream_agg.join(
        pos_agg,
        on=["region_code", "product_skuid", "demand_date"],
        how="full_outer"
    ).withColumn(
        "demand_qty_daily",
        F.coalesce(F.col("pos_quantity"), F.lit(0))
    ).withColumn(
        "engagement_avg",
        F.coalesce(F.col("clickstream_engagement_avg"), F.lit(0.0))
    ).withColumn(
        "total_revenue_daily",
        F.col("demand_qty_daily") * F.coalesce(F.col("avg_unit_price"), F.lit(0.0))
    ).fillna({
        "vip_engagement_count": 0,
        "page_views": 0,
        "pos_transactions": 0
    })
    
    return demand_matrix


def compute_sku_region_summary(demand_df: DataFrame) -> DataFrame:
    """
    Compute SKU×region summary across all dates.
    
    Returns DataFrame with columns: region_code, product_skuid,
    total_demand_qty, avg_daily_demand, avg_engagement, total_revenue, observation_days
    """
    summary = demand_df.groupBy("region_code", "product_skuid").agg(
        F.sum("demand_qty_daily").alias("total_demand_qty"),
        F.avg("demand_qty_daily").alias("avg_daily_demand"),
        F.avg("engagement_avg").alias("avg_engagement"),
        F.sum("total_revenue_daily").alias("total_revenue"),
        F.count("demand_date").alias("observation_days")
    ).orderBy(F.desc("total_demand_qty"))
    
    return summary


def compute_coverage_rate(demand_df: DataFrame, expected_skus_per_region: int = 50) -> float:
    """
    Compute demand matrix coverage rate.
    
    Returns: fraction of expected SKU×region cells that have data.
    """
    region_counts = demand_df.groupBy("region_code").agg(
        F.countDistinct("product_skuid").alias("sku_count")
    )
    
    regions_with_data = region_counts.collect()
    total_sku_coverage = sum(row.sku_count for row in regions_with_data)
    expected_total = len(regions_with_data) * expected_skus_per_region
    
    if expected_total == 0:
        return 0.0
    
    return total_sku_coverage / expected_total