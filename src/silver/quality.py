"""
Data Quality Framework cho Silver Layer
Null analysis, duplicate detection, data validation

Author: Data Engineering Team
Created: 2025-10-21
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from typing import Dict, List, Tuple, Optional
import pandas as pd


def analyze_nulls_with_strategy(df: DataFrame, table_name: str, 
                                  business_critical_cols: Optional[List[str]] = None) -> pd.DataFrame:
    """
    Phân tích NULL values và đề xuất handling strategy chi tiết
    
    Args:
        df: PySpark DataFrame
        table_name: Tên table
        business_critical_cols: List các columns business-critical không được drop
    
    Returns:
        Pandas DataFrame với null analysis và recommended strategies
    """
    print(f"\n{'='*80}")
    print(f"🔍 ADVANCED NULL ANALYSIS - {table_name.upper()}")
    print(f"{'='*80}")
    
    if business_critical_cols is None:
        business_critical_cols = []
    
    total_records = df.count()
    null_analysis = []
    
    for col in df.columns:
        # Đếm null values
        null_count = df.filter(F.col(col).isNull()).count()
        null_pct = (null_count / total_records * 100) if total_records > 0 else 0
        non_null_count = total_records - null_count
        
        # Xác định data type
        col_type = str(df.schema[col].dataType)
        
        # Determine strategy based on null percentage và business context
        is_critical = col in business_critical_cols
        
        if null_pct == 0:
            strategy = "✅ OK - No nulls"
            action = "None required"
        elif is_critical:
            if null_pct < 5:
                strategy = "🔧 IMPUTE - Critical column with low nulls"
                action = f"Impute with median/mode"
            elif null_pct < 30:
                strategy = "🚩 FLAG - Critical column with medium nulls"
                action = f"Add null indicator flag + impute"
            else:
                strategy = "⚠️  REVIEW - Critical column with high nulls"
                action = f"Business decision needed - {null_pct:.1f}% nulls"
        else:
            if null_pct < 5:
                strategy = "🔧 IMPUTE - Low null rate"
                action = "Impute with appropriate method"
            elif null_pct < 30:
                strategy = "🚩 FLAG - Medium null rate"
                action = "Add null indicator flag"
            elif null_pct < 80:
                strategy = "📊 ANALYZE - High null rate"
                action = "Check if nulls have business meaning"
            else:
                strategy = "🗑️  DROP_COLUMN - Very high null rate"
                action = f"Consider dropping - {null_pct:.1f}% nulls"
        
        null_analysis.append({
            'column': col,
            'data_type': col_type,
            'null_count': null_count,
            'non_null_count': non_null_count,
            'null_pct': round(null_pct, 2),
            'is_critical': is_critical,
            'strategy': strategy,
            'recommended_action': action
        })
    
    # Convert to pandas
    df_null = pd.DataFrame(null_analysis)
    df_null = df_null.sort_values('null_pct', ascending=False)
    
    # Display results
    print(f"\nNull Analysis Results:")
    print(df_null[['column', 'null_count', 'null_pct', 'strategy']].to_string(index=False))
    
    # Summary statistics
    print(f"\n📊 NULL SUMMARY:")
    print(f"  Total columns: {len(df_null)}")
    print(f"  Columns with NO nulls: {len(df_null[df_null['null_pct'] == 0])}")
    print(f"  Columns with <5% nulls: {len(df_null[(df_null['null_pct'] > 0) & (df_null['null_pct'] < 5)])}")
    print(f"  Columns with 5-30% nulls: {len(df_null[(df_null['null_pct'] >= 5) & (df_null['null_pct'] < 30)])}")
    print(f"  Columns with 30-80% nulls: {len(df_null[(df_null['null_pct'] >= 30) & (df_null['null_pct'] < 80)])}")
    print(f"  Columns with >80% nulls: {len(df_null[df_null['null_pct'] >= 80])}")
    
    # Critical columns analysis
    if business_critical_cols:
        print(f"\n🎯 CRITICAL COLUMNS ANALYSIS:")
        critical_df = df_null[df_null['is_critical'] == True]
        if len(critical_df) > 0:
            print(critical_df[['column', 'null_pct', 'recommended_action']].to_string(index=False))
        else:
            print("  No critical columns specified in analysis")
    
    return df_null


def detect_duplicates(df: DataFrame, table_name: str, 
                     primary_key: str = "Id",
                     dedup_strategy: str = "keep_first") -> Tuple[DataFrame, Dict]:
    """
    Detect và remove duplicates based on primary key
    
    Args:
        df: PySpark DataFrame
        table_name: Tên table
        primary_key: Primary key column name
        dedup_strategy: Strategy cho deduplication
            - "keep_first": Giữ record đầu tiên
            - "keep_last": Giữ record cuối cùng
            - "keep_all": Không xóa, chỉ report
    
    Returns:
        Tuple of (deduplicated_df, duplicate_report)
    """
    print(f"\n{'='*80}")
    print(f"🔍 DUPLICATE DETECTION - {table_name.upper()}")
    print(f"{'='*80}")
    
    # Validate primary key exists
    if primary_key not in df.columns:
        print(f"❌ Error: Primary key '{primary_key}' not found in DataFrame")
        return df, {}
    
    total_records = df.count()
    
    # Check for null PKs first
    null_pk_count = df.filter(F.col(primary_key).isNull()).count()
    if null_pk_count > 0:
        print(f"⚠️  WARNING: Found {null_pk_count:,} records with NULL primary key")
        print(f"   These will be flagged as invalid and should be reviewed")
    
    # Count unique PKs
    unique_pks = df.select(primary_key).distinct().count()
    
    print(f"\n📊 DUPLICATE ANALYSIS:")
    print(f"  Total records: {total_records:,}")
    print(f"  Unique PKs: {unique_pks:,}")
    print(f"  NULL PKs: {null_pk_count:,}")
    
    # Calculate duplicates
    duplicate_count = total_records - unique_pks - null_pk_count
    
    if duplicate_count == 0:
        print(f"\n✅ No duplicates found - Primary key is unique!")
        return df, {
            'total_records': total_records,
            'unique_pks': unique_pks,
            'duplicate_count': 0,
            'null_pk_count': null_pk_count,
            'dedup_applied': False
        }
    
    print(f"  Duplicate records: {duplicate_count:,} ({duplicate_count/total_records*100:.2f}%)")
    
    # Find duplicate PKs and show examples
    duplicates_df = df.groupBy(primary_key) \
        .count() \
        .filter(F.col('count') > 1) \
        .orderBy(F.desc('count'))
    
    duplicate_pk_count = duplicates_df.count()
    print(f"\n🔍 Found {duplicate_pk_count:,} duplicate primary keys")
    
    # Show top 10 duplicate examples
    print(f"\nTop 10 most duplicated PKs:")
    duplicates_df.limit(10).show(truncate=False)
    
    # Apply deduplication strategy
    if dedup_strategy == "keep_all":
        print(f"\n📋 Strategy: KEEP_ALL - No deduplication applied (report only)")
        df_deduplicated = df
        dedup_applied = False
    
    elif dedup_strategy == "keep_first":
        print(f"\n🔧 Applying deduplication strategy: KEEP_FIRST")
        print(f"   Keeping first occurrence of each duplicate PK")
        
        # Add row number partitioned by PK
        window_spec = Window.partitionBy(primary_key).orderBy(F.lit(1))
        df_with_rownum = df.withColumn("_row_num", F.row_number().over(window_spec))
        
        # Keep only first occurrence
        df_deduplicated = df_with_rownum.filter(F.col("_row_num") == 1).drop("_row_num")
        dedup_applied = True
        
        records_after_dedup = df_deduplicated.count()
        records_removed = total_records - records_after_dedup
        print(f"   Records after deduplication: {records_after_dedup:,}")
        print(f"   Records removed: {records_removed:,}")
    
    elif dedup_strategy == "keep_last":
        print(f"\n🔧 Applying deduplication strategy: KEEP_LAST")
        print(f"   Keeping last occurrence of each duplicate PK")
        
        # Add row number partitioned by PK (descending)
        window_spec = Window.partitionBy(primary_key).orderBy(F.desc(F.lit(1)))
        df_with_rownum = df.withColumn("_row_num", F.row_number().over(window_spec))
        
        # Keep only last occurrence
        df_deduplicated = df_with_rownum.filter(F.col("_row_num") == 1).drop("_row_num")
        dedup_applied = True
        
        records_after_dedup = df_deduplicated.count()
        records_removed = total_records - records_after_dedup
        print(f"   Records after deduplication: {records_after_dedup:,}")
        print(f"   Records removed: {records_removed:,}")
    
    else:
        print(f"❌ Unknown dedup_strategy: {dedup_strategy}")
        df_deduplicated = df
        dedup_applied = False
    
    # Create duplicate report
    duplicate_report = {
        'table_name': table_name,
        'total_records': total_records,
        'unique_pks': unique_pks,
        'duplicate_count': duplicate_count,
        'duplicate_pk_count': duplicate_pk_count,
        'null_pk_count': null_pk_count,
        'dedup_strategy': dedup_strategy,
        'dedup_applied': dedup_applied,
        'records_removed': total_records - df_deduplicated.count() if dedup_applied else 0
    }
    
    return df_deduplicated, duplicate_report


def validate_data_types(df: DataFrame, table_name: str, 
                        expected_schema: Optional[Dict[str, str]] = None) -> pd.DataFrame:
    """
    Validate data types và identify potential type conversion issues
    
    Args:
        df: PySpark DataFrame
        table_name: Tên table
        expected_schema: Dict mapping column_name -> expected_type (optional)
    
    Returns:
        Pandas DataFrame với type validation results
    """
    print(f"\n{'='*80}")
    print(f"🔍 DATA TYPE VALIDATION - {table_name.upper()}")
    print(f"{'='*80}")
    
    type_validation = []
    
    for field in df.schema.fields:
        col_name = field.name
        actual_type = str(field.dataType)
        
        # Check if expected type is provided
        if expected_schema and col_name in expected_schema:
            expected_type = expected_schema[col_name]
            type_match = actual_type == expected_type
            status = "✅ MATCH" if type_match else "❌ MISMATCH"
        else:
            expected_type = "Not specified"
            type_match = None
            status = "⚪ NOT VALIDATED"
        
        # Check for potential issues
        issues = []
        
        # String columns that might be numeric
        if "string" in actual_type.lower():
            # Sample values to check if all are numeric
            sample = df.select(col_name).filter(F.col(col_name).isNotNull()).limit(100).collect()
            if sample:
                sample_values = [row[0] for row in sample if row[0] is not None]
                if all(str(v).replace('.', '').replace('-', '').isdigit() for v in sample_values[:10]):
                    issues.append("Possible numeric column stored as string")
        
        type_validation.append({
            'column': col_name,
            'actual_type': actual_type,
            'expected_type': expected_type,
            'status': status,
            'issues': ', '.join(issues) if issues else 'None'
        })
    
    df_types = pd.DataFrame(type_validation)
    
    print(f"\nData Type Validation Results:")
    print(df_types.to_string(index=False))
    
    # Summary
    if expected_schema:
        mismatches = len(df_types[df_types['status'] == "❌ MISMATCH"])
        print(f"\n📊 VALIDATION SUMMARY:")
        print(f"  Total columns: {len(df_types)}")
        print(f"  Type mismatches: {mismatches}")
        if mismatches > 0:
            print(f"\n⚠️  Columns with type mismatches:")
            print(df_types[df_types['status'] == "❌ MISMATCH"][['column', 'actual_type', 'expected_type']].to_string(index=False))
    
    return df_types


def validate_primary_key(df: DataFrame, table_name: str, pk_column: str = "Id") -> Dict:
    """
    Validate primary key integrity: uniqueness, no nulls
    
    Args:
        df: PySpark DataFrame
        table_name: Tên table
        pk_column: Primary key column name
    
    Returns:
        Dict với validation results
    """
    print(f"\n{'='*80}")
    print(f"🔑 PRIMARY KEY VALIDATION - {table_name.upper()}")
    print(f"{'='*80}")
    
    if pk_column not in df.columns:
        print(f"❌ Error: Primary key column '{pk_column}' not found!")
        return {'valid': False, 'error': 'Column not found'}
    
    total_records = df.count()
    
    # Check for nulls
    null_count = df.filter(F.col(pk_column).isNull()).count()
    null_pct = (null_count / total_records * 100) if total_records > 0 else 0
    
    # Check for uniqueness
    distinct_count = df.select(pk_column).distinct().count()
    duplicate_count = total_records - distinct_count - null_count
    
    # Determine validity
    has_nulls = null_count > 0
    has_duplicates = duplicate_count > 0
    is_valid = not has_nulls and not has_duplicates
    
    print(f"\n📊 PRIMARY KEY ANALYSIS:")
    print(f"  Column: {pk_column}")
    print(f"  Total records: {total_records:,}")
    print(f"  Distinct values: {distinct_count:,}")
    print(f"  NULL values: {null_count:,} ({null_pct:.2f}%)")
    print(f"  Duplicate values: {duplicate_count:,}")
    
    if is_valid:
        print(f"\n✅ PRIMARY KEY IS VALID")
        print(f"   - No NULL values")
        print(f"   - All values are unique")
    else:
        print(f"\n❌ PRIMARY KEY VALIDATION FAILED")
        if has_nulls:
            print(f"   ⚠️  Contains {null_count:,} NULL values")
        if has_duplicates:
            print(f"   ⚠️  Contains {duplicate_count:,} duplicate values")
    
    return {
        'table_name': table_name,
        'pk_column': pk_column,
        'total_records': total_records,
        'distinct_count': distinct_count,
        'null_count': null_count,
        'duplicate_count': duplicate_count,
        'is_valid': is_valid,
        'has_nulls': has_nulls,
        'has_duplicates': has_duplicates
    }


def check_foreign_key_integrity(df_parent: DataFrame, df_child: DataFrame,
                                 parent_key: str, child_key: str,
                                 parent_table: str, child_table: str) -> Dict:
    """
    Validate foreign key integrity between two tables
    
    Args:
        df_parent: Parent table DataFrame
        df_child: Child table DataFrame
        parent_key: Column name in parent table (usually PK)
        child_key: Column name in child table (FK)
        parent_table: Parent table name
        child_table: Child table name
    
    Returns:
        Dict với FK validation results
    """
    print(f"\n{'='*80}")
    print(f"🔗 FOREIGN KEY VALIDATION")
    print(f"   {child_table}.{child_key} -> {parent_table}.{parent_key}")
    print(f"{'='*80}")
    
    # Get distinct parent keys
    parent_keys = df_parent.select(parent_key).distinct()
    parent_count = parent_keys.count()
    
    # Get distinct child keys (excluding nulls)
    child_keys = df_child.select(child_key).filter(F.col(child_key).isNotNull()).distinct()
    child_count = child_keys.count()
    
    # Find orphan records (child keys not in parent)
    orphans = child_keys.join(parent_keys, child_keys[child_key] == parent_keys[parent_key], "left_anti")
    orphan_count = orphans.count()
    
    # Calculate null FK count
    null_fk_count = df_child.filter(F.col(child_key).isNull()).count()
    
    # Calculate integrity percentage
    total_child_records = df_child.count()
    valid_fk_count = total_child_records - orphan_count - null_fk_count
    integrity_pct = (valid_fk_count / total_child_records * 100) if total_child_records > 0 else 0
    
    print(f"\n📊 FK INTEGRITY ANALYSIS:")
    print(f"  Parent table ({parent_table}): {parent_count:,} distinct {parent_key}")
    print(f"  Child table ({child_table}): {total_child_records:,} total records")
    print(f"  Distinct FK values: {child_count:,}")
    print(f"  NULL FK values: {null_fk_count:,}")
    print(f"  Orphan records: {orphan_count:,}")
    print(f"  FK Integrity: {integrity_pct:.2f}%")
    
    is_valid = orphan_count == 0
    
    if is_valid:
        print(f"\n✅ FOREIGN KEY INTEGRITY IS VALID")
        print(f"   All child records have valid parent references")
    else:
        print(f"\n❌ FOREIGN KEY INTEGRITY ISSUES FOUND")
        print(f"   {orphan_count:,} orphan records detected")
        print(f"\n   Sample orphan FK values:")
        orphans.limit(10).show(truncate=False)
    
    return {
        'parent_table': parent_table,
        'child_table': child_table,
        'parent_key': parent_key,
        'child_key': child_key,
        'parent_count': parent_count,
        'child_count': child_count,
        'total_child_records': total_child_records,
        'orphan_count': orphan_count,
        'null_fk_count': null_fk_count,
        'integrity_pct': integrity_pct,
        'is_valid': is_valid
    }
