"""
Silver Layer Cleaning Framework
Data cleaning, transformation, và quality improvements

Author: Data Engineering Team
Created: 2025-10-21
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from typing import Dict, List, Optional
from pathlib import Path


def handle_null_values(df: DataFrame, null_strategy: Dict[str, str]) -> DataFrame:
    """
    Handle NULL values theo strategy đã định nghĩa
    
    Args:
        df: PySpark DataFrame
        null_strategy: Dict mapping column_name -> strategy
            Strategies: 'drop', 'impute_median', 'impute_mode', 'impute_value:X', 'flag'
    
    Returns:
        DataFrame đã xử lý nulls
    """
    print(f"\n🔧 Handling NULL values...")
    
    df_cleaned = df
    
    for col, strategy in null_strategy.items():
        if col not in df.columns:
            print(f"  ⚠️  Column '{col}' not found, skipping")
            continue
        
        if strategy == 'drop':
            # Drop rows with null in this column
            before_count = df_cleaned.count()
            df_cleaned = df_cleaned.filter(F.col(col).isNotNull())
            after_count = df_cleaned.count()
            print(f"  - {col}: Dropped {before_count - after_count:,} rows with NULLs")
        
        elif strategy == 'impute_median':
            # Impute với median (numeric columns only)
            median_val = df_cleaned.approxQuantile(col, [0.5], 0.01)[0]
            df_cleaned = df_cleaned.fillna({col: median_val})
            print(f"  - {col}: Imputed NULLs with median = {median_val}")
        
        elif strategy == 'impute_mode':
            # Impute với mode (most frequent value)
            mode_val = df_cleaned.groupBy(col).count() \
                .orderBy(F.desc('count')) \
                .first()[0]
            df_cleaned = df_cleaned.fillna({col: mode_val})
            print(f"  - {col}: Imputed NULLs with mode = {mode_val}")
        
        elif strategy.startswith('impute_value:'):
            # Impute với giá trị cụ thể
            fill_value = strategy.split(':')[1]
            # Try to convert to appropriate type
            try:
                if df.schema[col].dataType in [IntegerType(), LongType()]:
                    fill_value = int(fill_value)
                elif df.schema[col].dataType in [FloatType(), DoubleType()]:
                    fill_value = float(fill_value)
            except:
                pass
            df_cleaned = df_cleaned.fillna({col: fill_value})
            print(f"  - {col}: Imputed NULLs with value = {fill_value}")
        
        elif strategy == 'flag':
            # Add indicator flag column
            flag_col = f"{col}_is_null"
            df_cleaned = df_cleaned.withColumn(
                flag_col,
                F.when(F.col(col).isNull(), True).otherwise(False)
            )
            print(f"  - {col}: Added NULL indicator flag '{flag_col}'")
        
        else:
            print(f"  ⚠️  Unknown strategy '{strategy}' for column '{col}'")
    
    return df_cleaned


def remove_duplicates(df: DataFrame, primary_key: str = "Id", 
                     keep: str = "first") -> DataFrame:
    """
    Remove duplicate records based on primary key
    
    Args:
        df: PySpark DataFrame
        primary_key: Primary key column
        keep: "first" or "last"
    
    Returns:
        DataFrame without duplicates
    """
    print(f"\n🔧 Removing duplicates based on '{primary_key}'...")
    
    before_count = df.count()
    
    if keep == "first":
        df_dedup = df.dropDuplicates([primary_key])
    elif keep == "last":
        # Sort descending and keep first (which is last in original order)
        from pyspark.sql.window import Window
        window = Window.partitionBy(primary_key).orderBy(F.desc(F.monotonically_increasing_id()))
        df_dedup = df.withColumn("_row_num", F.row_number().over(window)) \
            .filter(F.col("_row_num") == 1) \
            .drop("_row_num")
    else:
        print(f"  ⚠️  Unknown keep strategy: {keep}")
        df_dedup = df
    
    after_count = df_dedup.count()
    removed = before_count - after_count
    
    print(f"  Records before: {before_count:,}")
    print(f"  Records after: {after_count:,}")
    print(f"  Duplicates removed: {removed:,}")
    
    return df_dedup


def normalize_dates(df: DataFrame, date_columns: List[str], 
                   target_timezone: str = "UTC") -> DataFrame:
    """
    Normalize date/timestamp columns to UTC and extract date components
    
    Args:
        df: PySpark DataFrame
        date_columns: List of date/timestamp column names
        target_timezone: Target timezone (default: UTC)
    
    Returns:
        DataFrame với normalized dates
    """
    print(f"\n🔧 Normalizing date columns to {target_timezone}...")
    
    df_normalized = df
    
    for col in date_columns:
        if col not in df.columns:
            continue
        
        # Convert to UTC timestamp
        df_normalized = df_normalized.withColumn(
            col,
            F.to_utc_timestamp(F.col(col), target_timezone)
        )
        
        # Extract date components
        df_normalized = df_normalized \
            .withColumn(f"{col}_year", F.year(col)) \
            .withColumn(f"{col}_month", F.month(col)) \
            .withColumn(f"{col}_day", F.dayofmonth(col)) \
            .withColumn(f"{col}_dayofweek", F.dayofweek(col)) \
            .withColumn(f"{col}_quarter", F.quarter(col))
        
        print(f"  - {col}: Normalized to UTC + extracted date components")
    
    return df_normalized


def add_data_quality_flags(df: DataFrame, quality_rules: Dict[str, str]) -> DataFrame:
    """
    Add data quality flag columns based on rules
    
    Args:
        df: PySpark DataFrame
        quality_rules: Dict mapping flag_name -> condition_expression
            Example: {'is_complete': 'col1 IS NOT NULL AND col2 IS NOT NULL'}
    
    Returns:
        DataFrame with quality flags
    """
    print(f"\n🔧 Adding data quality flags...")
    
    df_flagged = df
    
    for flag_name, condition in quality_rules.items():
        df_flagged = df_flagged.withColumn(
            flag_name,
            F.expr(condition)
        )
        print(f"  - Added flag: {flag_name}")
    
    return df_flagged


def add_processing_metadata(df: DataFrame, table_name: str) -> DataFrame:
    """
    Add processing metadata columns: processed_at, data_source, version
    
    Args:
        df: PySpark DataFrame
        table_name: Tên table
    
    Returns:
        DataFrame with metadata columns
    """
    print(f"\n🔧 Adding processing metadata...")
    
    df_with_meta = df \
        .withColumn("processed_at", F.current_timestamp()) \
        .withColumn("processing_date", F.current_date()) \
        .withColumn("data_source", F.lit("bronze")) \
        .withColumn("table_name", F.lit(table_name)) \
        .withColumn("layer", F.lit("silver"))
    
    print(f"  - Added: processed_at, processing_date, data_source, table_name, layer")
    
    return df_with_meta


def write_to_silver(df: DataFrame, table_name: str, 
                   output_path: Path,
                   partition_cols: Optional[List[str]] = None,
                   mode: str = "overwrite") -> None:
    """
    Write DataFrame to Silver layer in Parquet format
    
    Args:
        df: PySpark DataFrame
        table_name: Tên table
        output_path: Path to silver directory
        partition_cols: Columns để partition (optional)
        mode: Write mode (overwrite/append)
        
    Note:
        KHÔNG gọi df.count() để tránh full scan với large tables
    """
    print(f"\n💾 Writing to Silver layer...")
    
    silver_table_path = output_path / table_name
    
    print(f"  Table: {table_name}")
    print(f"  Path: {silver_table_path}")
    print(f"  Columns: {len(df.columns)}")
    print(f"  Mode: {mode}")
    
    writer = df.write.mode(mode)
    
    if partition_cols:
        print(f"  Partitioning by: {', '.join(partition_cols)}")
        writer = writer.partitionBy(*partition_cols)
    else:
        print(f"  No partitioning (optimized for large tables)")
    
    writer.parquet(str(silver_table_path))
    
    print(f"✅ Successfully wrote to Silver layer")


def clean_datasets_table(spark: SparkSession, bronze_path: Path, silver_path: Path) -> DataFrame:
    """
    Clean Datasets table: handle nulls, remove duplicates, normalize dates
    
    Args:
        spark: SparkSession
        bronze_path: Path to bronze directory
        silver_path: Path to silver directory
    
    Returns:
        Cleaned DataFrame
    """
    print(f"\n{'='*80}")
    print(f"🧹 CLEANING TABLE: DATASETS")
    print(f"{'='*80}")
    
    # 1. Load từ Bronze
    df = spark.read.parquet(str(bronze_path / "datasets"))
    print(f"✅ Loaded from Bronze: {df.count():,} records")
    
    # 2. Remove duplicates
    df = remove_duplicates(df, primary_key="Id", keep="first")
    
    # 3. Handle NULLs
    null_strategy = {
        'Id': 'drop',  # PK không được null
        'Medal': 'impute_value:None',
        'TotalViews': 'impute_value:0',
        'TotalDownloads': 'impute_value:0',
        'TotalVotes': 'impute_value:0',
        'TotalKernels': 'impute_value:0'
    }
    df = handle_null_values(df, null_strategy)
    
    # 4. Normalize dates
    date_cols = ['CreationDate', 'LastActivityDate']
    df = normalize_dates(df, date_cols)
    
    # 5. Add quality flags
    quality_rules = {
        'has_owner': 'OwnerUserId IS NOT NULL',
        'has_activity': 'TotalViews > 0 OR TotalDownloads > 0 OR TotalVotes > 0',
        'is_recent': 'DATEDIFF(CURRENT_DATE(), CreationDate) <= 365'
    }
    df = add_data_quality_flags(df, quality_rules)
    
    # 6. Add metadata
    df = add_processing_metadata(df, "datasets")
    
    # 7. Write to Silver
    write_to_silver(df, "datasets_cleaned", silver_path, 
                   partition_cols=['processing_date'])
    
    return df


def clean_users_table(spark: SparkSession, bronze_path: Path, silver_path: Path) -> DataFrame:
    """
    Clean Users table - OPTIMIZED cho 26M records
    
    Optimizations:
    - KHÔNG gọi count() để tránh full scan
    - Tăng số partitions lên 200 (cho 26M records)
    - Repartition theo Id MOD để phân tán đều
    - Write không partition theo date (tránh data skew)
    """
    print(f"\n{'='*80}")
    print(f"🧹 CLEANING TABLE: USERS (LARGE TABLE - 26M records)")
    print(f"{'='*80}")
    
    # Đọc và NGAY LẬP TỨC repartition để phân tán tải
    df = spark.read.parquet(str(bronze_path / "users")) \
        .repartition(200, "Id")  # 200 partitions cho 26M records
    print(f"✅ Loaded from Bronze (repartitioned to 200 partitions)")
    
    # Remove duplicates
    df = remove_duplicates(df, primary_key="Id", keep="first")
    
    # Handle NULLs
    null_strategy = {
        'Id': 'drop',
        'UserName': 'impute_value:Unknown',
        'DisplayName': 'impute_value:Anonymous'
    }
    df = handle_null_values(df, null_strategy)
    
    # Normalize dates
    date_cols = ['RegisterDate']
    df = normalize_dates(df, date_cols)
    
    # Quality flags
    quality_rules = {
        'has_username': 'UserName IS NOT NULL AND UserName != "Unknown"',
        'is_verified': 'PerformanceTier IS NOT NULL'
    }
    df = add_data_quality_flags(df, quality_rules)
    
    # Add metadata
    df = add_processing_metadata(df, "users")
    
    # CRITICAL: Repartition lại trước khi write để tránh memory spike
    # Coalesce xuống 50 partitions cho write hiệu quả
    df = df.coalesce(50)
    
    # Write to Silver - KHÔNG partition để tránh data skew
    write_to_silver(df, "users_cleaned", silver_path,
                   partition_cols=None)  # No partitioning for large table
    
    return df


def clean_competitions_table(spark: SparkSession, bronze_path: Path, silver_path: Path) -> DataFrame:
    """
    Clean Competitions table - 48 columns, complex text fields
    """
    print(f"\n{'='*80}")
    print(f"🧹 CLEANING TABLE: COMPETITIONS")
    print(f"{'='*80}")
    
    df = spark.read.parquet(str(bronze_path / "competitions"))
    print(f"✅ Loaded from Bronze: {df.count():,} records")
    
    # Remove duplicates
    df = remove_duplicates(df, primary_key="Id", keep="first")
    
    # CAST RewardQuantity TRƯỚC NULL handling để tránh cast string "0" sau impute
    # Data có format "10000.0000" (string with decimals), NULL → NULL (giữ nguyên)
    from pyspark.sql.functions import col, when
    df = df.withColumn(
        "RewardQuantity", 
        when(col("RewardQuantity").isNull(), None)
        .when(col("RewardQuantity") == "", None)
        .otherwise(col("RewardQuantity").cast("double"))
    )
    
    # Handle NULLs - RewardQuantity đã là double, impute với 0.0
    null_strategy = {
        'Id': 'drop',
        'Title': 'drop',  # Title là required field
        'RewardQuantity': 'impute_value:0.0',  # 0.0 vì column đã là double
        'TotalCompetitors': 'impute_value:0',
        'TotalTeams': 'impute_value:0',
        'TotalSubmissions': 'impute_value:0'
    }
    df = handle_null_values(df, null_strategy)
    
    # Normalize dates (tất cả date columns đều NULL, nhưng vẫn normalize structure)
    date_cols = ['EnabledDate', 'DeadlineDate', 'ProhibitNewEntrantsDeadlineDate']
    # Skip normalization vì tất cả đều NULL
    
    # Quality flags - bây giờ RewardQuantity đã là numeric
    quality_rules = {
        'has_reward': 'RewardQuantity > 0',
        'has_participants': 'TotalCompetitors > 0',
        'is_complete': 'Title IS NOT NULL AND Slug IS NOT NULL'
    }
    df = add_data_quality_flags(df, quality_rules)
    
    # Add metadata
    df = add_processing_metadata(df, "competitions")
    
    # Write to Silver
    write_to_silver(df, "competitions_cleaned", silver_path,
                   partition_cols=['processing_date'])
    
    return df


def clean_kernels_table(spark: SparkSession, bronze_path: Path, silver_path: Path) -> DataFrame:
    """
    Clean Kernels table
    """
    print(f"\n{'='*80}")
    print(f"🧹 CLEANING TABLE: KERNELS")
    print(f"{'='*80}")
    
    df = spark.read.parquet(str(bronze_path / "kernels"))
    print(f"✅ Loaded from Bronze: {df.count():,} records")
    
    # Remove duplicates
    df = remove_duplicates(df, primary_key="Id", keep="first")
    
    # Handle NULLs
    null_strategy = {
        'Id': 'drop',
        'TotalViews': 'impute_value:0',
        'TotalComments': 'impute_value:0',
        'TotalVotes': 'impute_value:0'
    }
    df = handle_null_values(df, null_strategy)
    
    # Normalize dates
    date_cols = ['CreationDate']
    df = normalize_dates(df, date_cols)
    
    # Quality flags
    quality_rules = {
        'has_author': 'AuthorUserId IS NOT NULL',
        'has_engagement': 'TotalViews > 0 OR TotalComments > 0 OR TotalVotes > 0',
        'is_fork': 'ForkParentKernelVersionId IS NOT NULL'
    }
    df = add_data_quality_flags(df, quality_rules)
    
    # Add metadata
    df = add_processing_metadata(df, "kernels")
    
    # Write to Silver
    write_to_silver(df, "kernels_cleaned", silver_path,
                   partition_cols=['processing_date'])
    
    return df


def clean_tags_table(spark: SparkSession, bronze_path: Path, silver_path: Path) -> DataFrame:
    """
    Clean Tags table - smallest table, simplest cleaning
    """
    print(f"\n{'='*80}")
    print(f"🧹 CLEANING TABLE: TAGS")
    print(f"{'='*80}")
    
    df = spark.read.parquet(str(bronze_path / "tags"))
    print(f"✅ Loaded from Bronze: {df.count():,} records")
    
    # Remove duplicates
    df = remove_duplicates(df, primary_key="Id", keep="first")
    
    # Handle NULLs
    null_strategy = {
        'Id': 'drop',
        'Name': 'drop',  # Name là required
        'Slug': 'drop'
    }
    df = handle_null_values(df, null_strategy)
    
    # Quality flags
    quality_rules = {
        'is_complete': 'Name IS NOT NULL AND Slug IS NOT NULL',
        'has_parent': 'ParentTagId IS NOT NULL'
    }
    df = add_data_quality_flags(df, quality_rules)
    
    # Add metadata
    df = add_processing_metadata(df, "tags")
    
    # Write to Silver
    write_to_silver(df, "tags_cleaned", silver_path)
    
    return df
