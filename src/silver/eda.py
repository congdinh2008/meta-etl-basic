"""
EDA Framework cho Silver Layer
Exploratory Data Analysis với reusable functions

Author: Data Engineering Team
Created: 2025-10-21
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType, StringType, TimestampType
from typing import Dict, List, Tuple
import pandas as pd


def get_basic_stats(df: DataFrame, table_name: str) -> Dict:
    """
    Lấy basic statistics của DataFrame
    
    Args:
        df: PySpark DataFrame
        table_name: Tên table để display
    
    Returns:
        Dict chứa basic stats
    """
    print(f"\n{'='*80}")
    print(f"📊 BASIC STATISTICS - {table_name.upper()}")
    print(f"{'='*80}")
    
    total_records = df.count()
    total_columns = len(df.columns)
    
    stats = {
        'table_name': table_name,
        'total_records': total_records,
        'total_columns': total_columns,
        'columns': df.columns
    }
    
    print(f"Total Records: {total_records:,}")
    print(f"Total Columns: {total_columns}")
    print(f"\nColumn Names:")
    for i, col in enumerate(df.columns, 1):
        print(f"  {i:2d}. {col}")
    
    return stats


def analyze_nulls(df: DataFrame, table_name: str) -> pd.DataFrame:
    """
    Phân tích NULL values cho tất cả columns
    
    Args:
        df: PySpark DataFrame
        table_name: Tên table
    
    Returns:
        Pandas DataFrame với null analysis
    """
    print(f"\n{'='*80}")
    print(f"🔍 NULL ANALYSIS - {table_name.upper()}")
    print(f"{'='*80}")
    
    total_records = df.count()
    null_analysis = []
    
    for col in df.columns:
        # Đếm null values
        null_count = df.filter(F.col(col).isNull()).count()
        null_pct = (null_count / total_records * 100) if total_records > 0 else 0
        non_null_count = total_records - null_count
        
        # Xác định strategy dựa trên null percentage
        if null_pct == 0:
            strategy = "OK - No nulls"
        elif null_pct < 5:
            strategy = "IMPUTE - Low nulls"
        elif null_pct < 30:
            strategy = "FLAG - Medium nulls"
        elif null_pct < 80:
            strategy = "REVIEW - High nulls"
        else:
            strategy = "DROP_COLUMN - Very high nulls"
        
        null_analysis.append({
            'column': col,
            'null_count': null_count,
            'non_null_count': non_null_count,
            'null_pct': round(null_pct, 2),
            'strategy': strategy
        })
    
    # Convert sang pandas để display dễ hơn
    df_null = pd.DataFrame(null_analysis)
    df_null = df_null.sort_values('null_pct', ascending=False)
    
    print(f"\nNull Summary:")
    print(df_null.to_string(index=False))
    
    # Summary statistics
    cols_no_null = len(df_null[df_null['null_pct'] == 0])
    cols_with_null = len(df_null[df_null['null_pct'] > 0])
    cols_high_null = len(df_null[df_null['null_pct'] > 50])
    
    print(f"\n📈 Null Summary:")
    print(f"  - Columns with NO nulls: {cols_no_null}")
    print(f"  - Columns with nulls: {cols_with_null}")
    print(f"  - Columns with >50% nulls: {cols_high_null}")
    
    return df_null


def analyze_cardinality(df: DataFrame, table_name: str, max_display: int = 20) -> pd.DataFrame:
    """
    Phân tích cardinality (số lượng distinct values) cho mỗi column
    
    Args:
        df: PySpark DataFrame
        table_name: Tên table
        max_display: Số lượng columns tối đa để display detail
    
    Returns:
        Pandas DataFrame với cardinality analysis
    """
    print(f"\n{'='*80}")
    print(f"🎯 CARDINALITY ANALYSIS - {table_name.upper()}")
    print(f"{'='*80}")
    
    total_records = df.count()
    cardinality_analysis = []
    
    for col in df.columns:
        # Đếm distinct values
        distinct_count = df.select(col).distinct().count()
        cardinality_pct = (distinct_count / total_records * 100) if total_records > 0 else 0
        
        # Phân loại column type dựa trên cardinality
        if distinct_count == 1:
            col_type = "CONSTANT"
        elif distinct_count == total_records:
            col_type = "UNIQUE (PK?)"
        elif cardinality_pct < 1:
            col_type = "LOW CARDINALITY"
        elif cardinality_pct < 10:
            col_type = "MEDIUM CARDINALITY"
        else:
            col_type = "HIGH CARDINALITY"
        
        cardinality_analysis.append({
            'column': col,
            'distinct_values': distinct_count,
            'cardinality_pct': round(cardinality_pct, 2),
            'column_type': col_type
        })
    
    # Convert sang pandas
    df_card = pd.DataFrame(cardinality_analysis)
    df_card = df_card.sort_values('cardinality_pct', ascending=False)
    
    print(f"\nCardinality Summary:")
    print(df_card.head(max_display).to_string(index=False))
    
    if len(df_card) > max_display:
        print(f"\n... and {len(df_card) - max_display} more columns")
    
    return df_card


def analyze_numeric_columns(df: DataFrame, table_name: str) -> pd.DataFrame:
    """
    Phân tích statistical distribution cho numeric columns
    
    Args:
        df: PySpark DataFrame
        table_name: Tên table
    
    Returns:
        Pandas DataFrame với numeric statistics
    """
    print(f"\n{'='*80}")
    print(f"📉 NUMERIC COLUMNS ANALYSIS - {table_name.upper()}")
    print(f"{'='*80}")
    
    # Lọc ra numeric columns
    numeric_cols = [f.name for f in df.schema.fields 
                    if isinstance(f.dataType, NumericType)]
    
    if not numeric_cols:
        print("⚠️  No numeric columns found")
        return pd.DataFrame()
    
    print(f"\nFound {len(numeric_cols)} numeric columns")
    
    # Thực hiện describe() cho numeric columns
    df_stats = df.select(numeric_cols).describe()
    
    print(f"\nNumeric Statistics:")
    df_stats.show(truncate=False)
    
    # Phân tích outliers cho mỗi numeric column
    print(f"\n🔍 Outlier Analysis (using IQR method):")
    outlier_analysis = []
    
    for col in numeric_cols[:10]:  # Giới hạn 10 columns đầu để tránh quá lâu
        # Tính Q1, Q3, IQR
        quantiles = df.select(col).filter(F.col(col).isNotNull()).approxQuantile(col, [0.25, 0.75], 0.01)
        
        if len(quantiles) == 2:
            q1, q3 = quantiles
            iqr = q3 - q1
            lower_bound = q1 - 1.5 * iqr
            upper_bound = q3 + 1.5 * iqr
            
            # Đếm outliers
            outlier_count = df.filter(
                (F.col(col) < lower_bound) | (F.col(col) > upper_bound)
            ).count()
            
            total_count = df.filter(F.col(col).isNotNull()).count()
            outlier_pct = (outlier_count / total_count * 100) if total_count > 0 else 0
            
            outlier_analysis.append({
                'column': col,
                'q1': round(q1, 2),
                'q3': round(q3, 2),
                'iqr': round(iqr, 2),
                'lower_bound': round(lower_bound, 2),
                'upper_bound': round(upper_bound, 2),
                'outliers': outlier_count,
                'outlier_pct': round(outlier_pct, 2)
            })
    
    if outlier_analysis:
        df_outliers = pd.DataFrame(outlier_analysis)
        print(df_outliers.to_string(index=False))
    
    return df_stats.toPandas()


def analyze_date_columns(df: DataFrame, table_name: str) -> pd.DataFrame:
    """
    Phân tích temporal patterns cho date/timestamp columns
    
    Args:
        df: PySpark DataFrame
        table_name: Tên table
    
    Returns:
        Pandas DataFrame với date analysis
    """
    print(f"\n{'='*80}")
    print(f"📅 DATE/TIMESTAMP ANALYSIS - {table_name.upper()}")
    print(f"{'='*80}")
    
    # Lọc ra date/timestamp columns
    date_cols = [f.name for f in df.schema.fields 
                 if isinstance(f.dataType, TimestampType)]
    
    if not date_cols:
        print("⚠️  No date/timestamp columns found")
        return pd.DataFrame()
    
    print(f"\nFound {len(date_cols)} date/timestamp columns: {date_cols}")
    
    date_analysis = []
    
    for col in date_cols:
        # Tính min, max, count
        stats = df.select(
            F.min(col).alias('earliest'),
            F.max(col).alias('latest'),
            F.count(col).alias('non_null_count')
        ).collect()[0]
        
        total_count = df.count()
        null_count = total_count - stats['non_null_count']
        null_pct = (null_count / total_count * 100) if total_count > 0 else 0
        
        # Tính date range nếu có dữ liệu
        if stats['earliest'] and stats['latest']:
            date_range_days = (stats['latest'] - stats['earliest']).days
        else:
            date_range_days = None
        
        date_analysis.append({
            'column': col,
            'earliest': str(stats['earliest']) if stats['earliest'] else 'NULL',
            'latest': str(stats['latest']) if stats['latest'] else 'NULL',
            'range_days': date_range_days,
            'non_null_count': stats['non_null_count'],
            'null_pct': round(null_pct, 2)
        })
    
    df_dates = pd.DataFrame(date_analysis)
    print(f"\nDate Statistics:")
    print(df_dates.to_string(index=False))
    
    return df_dates


def analyze_string_columns(df: DataFrame, table_name: str, sample_size: int = 5) -> None:
    """
    Phân tích string columns: length distribution, top values
    
    Args:
        df: PySpark DataFrame
        table_name: Tên table
        sample_size: Số lượng top values để display
    """
    print(f"\n{'='*80}")
    print(f"📝 STRING COLUMNS ANALYSIS - {table_name.upper()}")
    print(f"{'='*80}")
    
    # Lọc ra string columns
    string_cols = [f.name for f in df.schema.fields 
                   if isinstance(f.dataType, StringType)]
    
    if not string_cols:
        print("⚠️  No string columns found")
        return
    
    print(f"\nFound {len(string_cols)} string columns")
    
    # Phân tích length distribution cho string columns đầu tiên
    for col in string_cols[:5]:  # Giới hạn 5 columns
        print(f"\n--- {col} ---")
        
        # Tính length statistics
        df_with_length = df.withColumn(f'{col}_length', F.length(col))
        length_stats = df_with_length.select(
            F.min(f'{col}_length').alias('min_length'),
            F.max(f'{col}_length').alias('max_length'),
            F.avg(f'{col}_length').alias('avg_length')
        ).collect()[0]
        
        print(f"Length - Min: {length_stats['min_length']}, "
              f"Max: {length_stats['max_length']}, "
              f"Avg: {round(length_stats['avg_length'], 2) if length_stats['avg_length'] else 'N/A'}")
        
        # Top values
        print(f"\nTop {sample_size} values:")
        df.groupBy(col).count() \
            .orderBy(F.desc('count')) \
            .limit(sample_size) \
            .show(truncate=True)


def perform_comprehensive_eda(df: DataFrame, table_name: str) -> Dict:
    """
    Thực hiện comprehensive EDA cho một table
    Wrapper function gọi tất cả analysis functions
    
    Args:
        df: PySpark DataFrame
        table_name: Tên table
    
    Returns:
        Dict chứa tất cả EDA results
    """
    print(f"\n{'#'*80}")
    print(f"# COMPREHENSIVE EDA: {table_name.upper()}")
    print(f"{'#'*80}")
    
    eda_results = {}
    
    # 1. Basic Statistics
    eda_results['basic_stats'] = get_basic_stats(df, table_name)
    
    # 2. Null Analysis
    eda_results['null_analysis'] = analyze_nulls(df, table_name)
    
    # 3. Cardinality Analysis
    eda_results['cardinality'] = analyze_cardinality(df, table_name)
    
    # 4. Numeric Analysis
    eda_results['numeric_stats'] = analyze_numeric_columns(df, table_name)
    
    # 5. Date Analysis
    eda_results['date_analysis'] = analyze_date_columns(df, table_name)
    
    # 6. String Analysis
    analyze_string_columns(df, table_name)
    
    print(f"\n{'#'*80}")
    print(f"# EDA COMPLETE: {table_name.upper()}")
    print(f"{'#'*80}\n")
    
    return eda_results


def generate_eda_summary(all_eda_results: Dict[str, Dict]) -> pd.DataFrame:
    """
    Generate summary report từ EDA results của tất cả tables
    
    Args:
        all_eda_results: Dict mapping table_name -> eda_results
    
    Returns:
        Pandas DataFrame với summary report
    """
    print(f"\n{'='*80}")
    print(f"📊 EDA SUMMARY REPORT - ALL TABLES")
    print(f"{'='*80}")
    
    summary_data = []
    
    for table_name, results in all_eda_results.items():
        basic_stats = results['basic_stats']
        null_df = results['null_analysis']
        
        # Tính tổng số nulls
        total_nulls = null_df['null_count'].sum()
        cols_with_nulls = len(null_df[null_df['null_pct'] > 0])
        
        summary_data.append({
            'table': table_name,
            'records': basic_stats['total_records'],
            'columns': basic_stats['total_columns'],
            'total_nulls': total_nulls,
            'cols_with_nulls': cols_with_nulls,
            'null_pct': round(null_df['null_pct'].mean(), 2)
        })
    
    df_summary = pd.DataFrame(summary_data)
    df_summary = df_summary.sort_values('records', ascending=False)
    
    print("\nSummary:")
    print(df_summary.to_string(index=False))
    
    print(f"\n✅ EDA completed for {len(all_eda_results)} tables")
    
    return df_summary
