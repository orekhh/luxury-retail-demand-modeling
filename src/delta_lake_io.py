"""Delta Lake read/write utilities for Databricks integration."""
from pyspark.sql import SparkSession
from typing import Optional


# Default Delta Lake paths (DBFS)
BRONZE_PATH: str = "dbfs:/luxury-retail/bronze/"
SILVER_PATH: str = "dbfs:/luxury-retail/silver/"
GOLD_PATH: str = "dbfs:/luxury-retail/gold/"


def write_delta(spark: SparkSession, df, path: str, mode: str = "overwrite") -> None:
    """Write DataFrame as Delta table with schema enforcement.
    
    Args:
        spark: Active SparkSession
        df: DataFrame to write
        path: DBFS or file path for the Delta table
        mode: One of overwrite, append, ignore, error
    """
    (df.write
     .format("delta")
     .mode(mode)
     .option("mergeSchema", "true")
     .save(path))


def read_delta(
    spark: SparkSession, 
    path: str, 
    version_as_of: Optional[int] = None
) -> "DataFrame":
    """Read Delta table with optional time travel support.
    
    Args:
        spark: Active SparkSession
        path: DBFS or file path for the Delta table
        version_as_of: Specific version number for time travel (None = latest)
    
    Returns:
        DataFrame of the Delta table data
    """
    if version_as_of is not None:
        return spark.read.format("delta").option("versionAsOf", str(version_as_of)).load(path)
    return spark.read.format("delta").load(path)


def merge_upsert(
    spark: SparkSession, 
    source_df, 
    target_path: str, 
    merge_keys: list
) -> None:
    """Upsert source DataFrame into target Delta table using MERGE INTO.
    
    Args:
        spark: Active SparkSession
        source_df: Source DataFrame with new/updated rows
        target_path: DBFS path of the target Delta table
        merge_keys: Column names to match for UPDATE vs INSERT decision
    """
    # Build ON condition from merge keys
    on_conditions = " AND ".join([f"t.{k} = s.{k}" for k in merge_keys])
    
    spark.sql(f"""
        MERGE INTO delta.`{target_path}` t
        USING source s ON {on_conditions}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).collect()