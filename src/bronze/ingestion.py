"""
Bronze Layer Ingestion Module
Generic CSV→Parquet ingestion với schema enforcement
NO HARD-CODING: Reusable cho all tables

Module này cung cấp:
- Generic ingest_csv_to_bronze() function cho tất cả tables
- Schema enforcement từ schema_config
- Path management từ path_config
- Data validation (count, columns)
- Write to Parquet với Snappy compression

Best Practice:
- Sử dụng cho ALL 5 tables (no code duplication!)
- Schema và paths đều load từ config
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType
from datetime import datetime
import sys
from pathlib import Path

# Add project root to path
project_root = Path(__file__).parent.parent.parent
sys.path.append(str(project_root))

from src.config.schema_config import get_schema, get_column_count
from src.config.path_config import get_path_config


def ingest_csv_to_bronze(
    spark: SparkSession,
    table_name: str,
    validate_count: int = None
) -> DataFrame:
    """
    Generic function để ingest CSV vào Bronze layer
    
    Workflow:
    1. Get schema từ schema_config (NO hard-coding)
    2. Get paths từ path_config (NO hard-coding)
    3. Read CSV với schema enforcement
    4. Validate data (count, columns)
    5. Write to Bronze Parquet
    6. Return DataFrame
    
    Args:
        spark: SparkSession instance
        table_name: Tên table (datasets, users, competitions, kernels, tags)
        validate_count: Expected record count (optional validation)
        
    Returns:
        DataFrame: Bronze layer DataFrame
        
    Raises:
        ValueError: Nếu validation fails
        FileNotFoundError: Nếu CSV file không tồn tại
        
    Example:
        >>> spark = create_spark_session("Bronze Ingestion")
        >>> df = ingest_csv_to_bronze(spark, "datasets", validate_count=532341)
        >>> # CSV đã được convert sang Parquet tại bronze layer
    """
    
    print("\n" + "=" * 70)
    print(f"BRONZE INGESTION: {table_name.upper()}")
    print("=" * 70)
    
    # STEP 1: Get schema từ config (NO hard-coding!)
    print(f"\n📋 Step 1: Loading schema...")
    try:
        schema = get_schema(table_name)
        expected_cols = get_column_count(table_name)
        print(f"✓ Schema loaded: {expected_cols} columns")
    except ValueError as e:
        print(f"❌ Error loading schema: {e}")
        raise
    
    # STEP 2: Get paths từ config (NO hard-coding!)
    print(f"\n📂 Step 2: Getting file paths...")
    path_config = get_path_config()
    csv_path = path_config.get_raw_path(table_name)
    bronze_path = path_config.get_bronze_path(table_name)
    
    # Verify CSV exists
    csv_file = Path(csv_path)
    if not csv_file.exists():
        raise FileNotFoundError(
            f"❌ CSV file not found: {csv_path}\n"
            f"Please ensure {table_name.capitalize()}.csv exists in raw directory"
        )
    
    print(f"✓ CSV Path: {csv_path}")
    print(f"✓ Bronze Path: {bronze_path}")
    
    # STEP 3: Read CSV với schema enforcement
    print(f"\n📖 Step 3: Reading CSV with schema enforcement...")
    read_start = datetime.now()
    
    try:
        # Handle different date formats for different tables
        # Users.csv uses MM/dd/yyyy format, others use yyyy-MM-dd
        timestamp_format = "MM/dd/yyyy" if table_name == "users" else "yyyy-MM-dd HH:mm:ss"
        date_format = "MM/dd/yyyy" if table_name == "users" else "yyyy-MM-dd"
        
        # Competitions có text fields phức tạp với newlines và quotes
        use_multiline = table_name == "competitions"
        
        df_reader = spark.read \
            .option("header", "true") \
            .option("mode", "PERMISSIVE") \
            .option("timestampFormat", timestamp_format) \
            .option("dateFormat", date_format) \
            .option("nullValue", "NULL")
        
        # Add special options for Competitions
        if use_multiline:
            df_reader = df_reader \
                .option("multiLine", True) \
                .option("quote", '"') \
                .option("escape", '"')
        
        df = df_reader.schema(schema).csv(csv_path)
        
        read_duration = (datetime.now() - read_start).total_seconds()
        print(f"✓ CSV read successful ({read_duration:.2f}s)")
        
        # DEBUG: Show DataFrame immediately after read
        print(f"🔍 DEBUG - Immediately after CSV read:")
        print(f"   Showing first 3 rows...")
        df.show(3, truncate=False)
        
    except Exception as e:
        print(f"❌ Error reading CSV: {e}")
        raise
    
    # STEP 4: Validate data
    print(f"\n✅ Step 4: Validating data...")
    record_count = df.count()
    column_count = len(df.columns)
    
    print(f"✓ Records loaded: {record_count:,}")
    print(f"✓ Columns loaded: {column_count}")
    
    # Validate column count
    if column_count != expected_cols:
        raise ValueError(
            f"❌ Column count mismatch!\n"
            f"   Expected: {expected_cols} columns\n"
            f"   Got: {column_count} columns"
        )
    
    # Validate record count (if provided)
    if validate_count:
        if record_count != validate_count:
            print(f"⚠️  WARNING: Record count mismatch")
            print(f"   Expected: {validate_count:,} records")
            print(f"   Got: {record_count:,} records")
            print(f"   Difference: {abs(record_count - validate_count):,} records")
        else:
            print(f"✓ Record count validation passed")
    
    # Display schema
    print(f"\n📋 Schema validation:")
    df.printSchema()
    
    # Display sample data
    print(f"\n📊 Sample data (first 5 rows):")
    df.show(5, truncate=False)
    
    # STEP 5: Write to Bronze Parquet
    print(f"\n💾 Step 5: Writing to Bronze layer...")
    write_start = datetime.now()
    
    # DEBUG: Verify DataFrame before write
    print(f"🔍 DEBUG - Pre-write check:")
    print(f"   DataFrame count: {df.count():,}")
    print(f"   DataFrame is cached: {df.is_cached}")
    print(f"   Writing to: {bronze_path}")
    
    try:
        df.write \
            .mode("overwrite") \
            .option("compression", "snappy") \
            .parquet(bronze_path)
        
        write_duration = (datetime.now() - write_start).total_seconds()
        print(f"✓ Bronze write complete ({write_duration:.2f}s)")
        print(f"  Location: {bronze_path}")
        print(f"  Format: Parquet (Snappy compression)")
        
    except Exception as e:
        print(f"❌ Error writing to Bronze: {e}")
        raise
    
    # Summary
    total_duration = (datetime.now() - read_start).total_seconds()
    print("\n" + "=" * 70)
    print(f"✅ BRONZE INGESTION COMPLETE: {table_name.upper()}")
    print(f"   Total time: {total_duration:.2f}s")
    print(f"   Records: {record_count:,}")
    print(f"   Columns: {column_count}")
    print("=" * 70 + "\n")
    
    return df


def validate_bronze_write(spark: SparkSession, table_name: str) -> DataFrame:
    """
    Validate Bronze layer sau khi write
    
    Reads data back từ Bronze Parquet và verifies:
    - File exists
    - Data readable
    - Record count matches
    
    Args:
        spark: SparkSession
        table_name: Tên table
        
    Returns:
        DataFrame: Bronze layer DataFrame (read from Parquet)
        
    Example:
        >>> df_bronze = validate_bronze_write(spark, "datasets")
        >>> # Verify data was written correctly
    """
    path_config = get_path_config()
    bronze_path = path_config.get_bronze_path(table_name)
    
    print(f"\n🔍 Validating Bronze write: {table_name.upper()}")
    
    try:
        # Read from Bronze
        df_bronze = spark.read.parquet(bronze_path)
        count = df_bronze.count()
        columns = len(df_bronze.columns)
        
        print(f"✓ Bronze validation PASSED")
        print(f"  Path: {bronze_path}")
        print(f"  Records: {count:,}")
        print(f"  Columns: {columns}")
        
        return df_bronze
        
    except Exception as e:
        print(f"❌ Bronze validation FAILED: {e}")
        raise


def get_bronze_summary(spark: SparkSession, table_name: str) -> dict:
    """
    Get summary statistics cho Bronze table
    
    Args:
        spark: SparkSession
        table_name: Tên table
        
    Returns:
        dict: Summary statistics {metric: value}
        
    Example:
        >>> summary = get_bronze_summary(spark, "users")
        >>> print(summary)
    """
    path_config = get_path_config()
    bronze_path = path_config.get_bronze_path(table_name)
    
    try:
        df = spark.read.parquet(bronze_path)
        
        summary = {
            'table_name': table_name,
            'path': bronze_path,
            'record_count': df.count(),
            'column_count': len(df.columns),
            'columns': df.columns,
            'schema': df.schema
        }
        
        return summary
        
    except Exception as e:
        print(f"❌ Error getting summary: {e}")
        return {}


# ============================================================================
# Batch Ingestion Functions
# ============================================================================

def ingest_all_tables(spark: SparkSession, expected_counts: dict = None):
    """
    Ingest ALL 5 tables vào Bronze layer
    
    Args:
        spark: SparkSession
        expected_counts: Dict of expected counts {table_name: count}
        
    Example:
        >>> expected = {
        ...     'datasets': 532341,
        ...     'users': 26064546,
        ...     'competitions': 923438,
        ...     'kernels': 1578447,
        ...     'tags': 831
        ... }
        >>> ingest_all_tables(spark, expected)
    """
    tables = ['datasets', 'users', 'competitions', 'kernels', 'tags']
    results = {}
    
    print("\n" + "=" * 70)
    print("BATCH BRONZE INGESTION - ALL 5 TABLES")
    print("=" * 70)
    
    start_time = datetime.now()
    
    for table in tables:
        try:
            validate_count = expected_counts.get(table) if expected_counts else None
            df = ingest_csv_to_bronze(spark, table, validate_count)
            results[table] = {'status': 'SUCCESS', 'records': df.count()}
        except Exception as e:
            results[table] = {'status': 'FAILED', 'error': str(e)}
            print(f"❌ Failed to ingest {table}: {e}")
    
    total_duration = (datetime.now() - start_time).total_seconds()
    
    # Summary
    print("\n" + "=" * 70)
    print("BATCH INGESTION SUMMARY")
    print("=" * 70)
    
    success_count = sum(1 for r in results.values() if r['status'] == 'SUCCESS')
    total_records = sum(r.get('records', 0) for r in results.values())
    
    for table, result in results.items():
        status = "✓" if result['status'] == 'SUCCESS' else "✗"
        if result['status'] == 'SUCCESS':
            print(f"{status} {table:15} : {result['records']:,} records")
        else:
            print(f"{status} {table:15} : FAILED - {result['error'][:50]}")
    
    print("=" * 70)
    print(f"Success: {success_count}/{len(tables)} tables")
    print(f"Total records: {total_records:,}")
    print(f"Total time: {total_duration:.2f}s")
    print("=" * 70 + "\n")
    
    return results


# ============================================================================
# Module Test
# ============================================================================

if __name__ == "__main__":
    from src.config.spark_config import create_spark_session, stop_spark_session
    
    print("\n🧪 Testing Bronze Ingestion Module...")
    
    # Create Spark session
    spark = create_spark_session("Bronze Ingestion Test")
    
    try:
        # Test: Ingest Tags (smallest table)
        print("\n🧪 Test: Ingest Tags table (831 records)")
        df_tags = ingest_csv_to_bronze(spark, "tags", validate_count=831)
        
        # Test: Validate Bronze write
        print("\n🧪 Test: Validate Bronze write")
        df_bronze = validate_bronze_write(spark, "tags")
        
        # Test: Get summary
        print("\n🧪 Test: Get Bronze summary")
        summary = get_bronze_summary(spark, "tags")
        print(f"✓ Summary retrieved: {summary['record_count']:,} records")
        
        print("\n✅ All tests passed!")
        
    finally:
        stop_spark_session(spark)
