"""
Data Quality Validation Functions (Epic P2-T3)
================================================
Great Expectations-style validation functions for clickstream and POS data.
"""

from pyspark.sql import DataFrame


def validate_event_id_uniqueness(df: DataFrame) -> tuple:
    """
    Validate that all event IDs are unique in clickstream data.
    
    Returns:
        Tuple of (is_valid, pass_count, fail_count)
    """
    total = df.count()
    unique_count = df.select("event_id").distinct().count()
    fail_count = total - unique_count
    return (fail_count == 0, unique_count, fail_count)


def validate_positive_prices(df: DataFrame) -> tuple:
    """
    Validate that all POS transactions have positive unit prices.
    
    Returns:
        Tuple of (is_valid, positive_count, invalid_count)
    """
    total = df.count()
    positive_count = df.filter(df.unit_price > 0).count()
    invalid_count = total - positive_count
    return (invalid_count == 0, positive_count, invalid_count)


def validate_timestamp_ranges(df: DataFrame, min_year: int = 2024, max_year: int = 2027) -> tuple:
    """
    Validate that all timestamps fall within expected range.
    
    Returns:
        Tuple of (is_valid, valid_count, out_of_range_count)
    """
    import datetime
    
    df_with_date = df.withColumn(
        "year",
        df.timestamp_utc.substr(1, 4).cast("integer")
    )
    
    total = df_with_date.count()
    valid_count = df_with_date.filter(
        (df_with_date.year >= min_year) & (df_with_date.year <= max_year)
    ).count()
    invalid_count = total - valid_count
    return (invalid_count == 0, valid_count, invalid_count)


def validate_sku_master_exists(clickstream_df: DataFrame, master_skus: list) -> tuple:
    """
    Validate that product SKUs in clickstream data exist in the SKU master catalog.
    
    Args:
        clickstream_df: Clickstream DataFrame with product_skuid column
        master_skus: List of valid SKU IDs from master catalog
    
    Returns:
        Tuple of (is_valid, matched_count, missing_count)
    """
    sku_set = set(master_skus)
    df_collected = clickstream_df.select("product_skuid").collect()
    
    matched = 0
    missing = 0
    for row in df_collected:
        if row.product_skuid in sku_set:
            matched += 1
        else:
            missing += 1
    
    is_valid = missing == 0
    return (is_valid, matched, missing)


def validate_region_mapping(df: DataFrame, valid_regions: list = None) -> tuple:
    """
    Validate that all region codes map to known regions.
    
    Args:
        df: DataFrame with region_code column
        valid_regions: List of valid ISO region codes (default: ['US', 'EU', 'APAC', 'LATAM', 'MEA'])
    
    Returns:
        Tuple of (is_valid, mapped_count, unmapped_count)
    """
    if valid_regions is None:
        valid_regions = ['US', 'EU', 'APAC', 'LATAM', 'MEA']
    
    valid_set = set(valid_regions)
    total = df.count()
    
    from pyspark.sql import functions as F
    mapped_count = df.filter(F.col("region_code").isin(valid_regions)).count()
    unmapped_count = total - mapped_count
    
    return (unmapped_count == 0, mapped_count, unmapped_count)


def run_all_validations(
    clickstream_df: DataFrame,
    pos_df: DataFrame,
    master_skus: list = None
) -> dict:
    """
    Run all data quality validations and return results as a metrics dict.
    
    Returns:
        Dict with validation_name -> (is_valid, pass_count, fail_count) tuples
    """
    results = {}
    
    # Clickstream validations
    is_valid, passed, failed = validate_event_id_uniqueness(clickstream_df)
    results["event_id_uniqueness"] = (is_valid, passed, failed)
    
    is_valid, passed, failed = validate_timestamp_ranges(clickstream_df)
    results["timestamp_range"] = (is_valid, passed, failed)
    
    # POS validations
    is_valid, passed, failed = validate_positive_prices(pos_df)
    results["positive_prices"] = (is_valid, passed, failed)
    
    is_valid, passed, failed = validate_timestamp_ranges(pos_df)
    results["pos_timestamp_range"] = (is_valid, passed, failed)
    
    # SKU master validation (if provided)
    if master_skus:
        is_valid, passed, failed = validate_sku_master_exists(clickstream_df, master_skus)
        results["sku_master_match"] = (is_valid, passed, failed)
    
    # Region mapping validation
    is_valid, passed, failed = validate_region_mapping(clickstream_df)
    results["region_mapping"] = (is_valid, passed, failed)
    
    return results


def print_validation_report(validations: dict) -> str:
    """Format validation results as a readable report string."""
    lines = ["=" * 60, "DATA QUALITY VALIDATION REPORT", "=" * 60]
    
    total_passed = 0
    total_failed = 0
    
    for name, (is_valid, passed, failed) in validations.items():
        status = "PASS" if is_valid else "FAIL"
        lines.append(f"  [{status}] {name}: {passed} passed, {failed} failed")
        total_passed += passed
        total_failed += failed
    
    lines.append("-" * 60)
    overall = "ALL PASSED" if total_failed == 0 else f"{total_failed} validations failed"
    lines.append(f"  TOTAL: {total_passed} passed, {total_failed} failed → {overall}")
    lines.append("=" * 60)
    
    return "\n".join(lines)