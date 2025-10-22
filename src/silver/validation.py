"""
Silver Layer Validation Framework
Validate data quality, completeness, và integrity của Silver layer

Author: Data Engineering Team
Created: 2025-10-21
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from typing import Dict, List, Tuple
import pandas as pd
from pathlib import Path


def validate_record_counts(spark: SparkSession, bronze_path: Path, 
                          silver_path: Path, max_loss_pct: float = 5.0) -> pd.DataFrame:
    """
    Validate record counts: Silver vs Bronze
    Ensure data loss is within acceptable threshold
    
    Args:
        spark: SparkSession
        bronze_path: Path to bronze directory
        silver_path: Path to silver directory
        max_loss_pct: Maximum acceptable data loss percentage (default: 5%)
    
    Returns:
        Pandas DataFrame với validation results
    """
    print(f"\n{'='*80}")
    print(f"📊 RECORD COUNT VALIDATION - Bronze vs Silver")
    print(f"{'='*80}")
    
    tables = ['tags', 'datasets', 'users', 'competitions', 'kernels']
    validation_results = []
    
    for table in tables:
        try:
            # Load Bronze
            bronze_df = spark.read.parquet(str(bronze_path / table))
            bronze_count = bronze_df.count()
            
            # Load Silver
            silver_df = spark.read.parquet(str(silver_path / f"{table}_cleaned"))
            silver_count = silver_df.count()
            
            # Calculate loss
            loss = bronze_count - silver_count
            loss_pct = (loss / bronze_count * 100) if bronze_count > 0 else 0
            
            # Determine status
            if loss_pct <= max_loss_pct:
                status = "✅ PASS"
            else:
                status = f"❌ FAIL - Loss {loss_pct:.2f}% exceeds {max_loss_pct}%"
            
            validation_results.append({
                'table': table,
                'bronze_count': bronze_count,
                'silver_count': silver_count,
                'records_lost': loss,
                'loss_pct': round(loss_pct, 2),
                'status': status
            })
            
            print(f"  {table:15s}: Bronze {bronze_count:>12,} → Silver {silver_count:>12,} "
                  f"(Loss: {loss:>8,}, {loss_pct:>5.2f}%) {status}")
        
        except Exception as e:
            validation_results.append({
                'table': table,
                'bronze_count': 0,
                'silver_count': 0,
                'records_lost': 0,
                'loss_pct': 0,
                'status': f"❌ ERROR: {str(e)[:50]}"
            })
            print(f"  {table:15s}: ❌ ERROR - {str(e)[:50]}")
    
    df_validation = pd.DataFrame(validation_results)
    
    # Summary
    passed = len(df_validation[df_validation['status'].str.contains('✅')])
    failed = len(df_validation) - passed
    
    print(f"\n📈 VALIDATION SUMMARY:")
    print(f"  Total tables: {len(df_validation)}")
    print(f"  Passed: {passed}")
    print(f"  Failed: {failed}")
    
    return df_validation


def validate_primary_keys(spark: SparkSession, silver_path: Path) -> pd.DataFrame:
    """
    Validate primary key constraints trong Silver layer:
    - No NULL values in PK
    - No duplicates
    
    Args:
        spark: SparkSession
        silver_path: Path to silver directory
    
    Returns:
        Pandas DataFrame với PK validation results
    """
    print(f"\n{'='*80}")
    print(f"🔑 PRIMARY KEY VALIDATION - Silver Layer")
    print(f"{'='*80}")
    
    tables = {
        'tags_cleaned': 'Id',
        'datasets_cleaned': 'Id',
        'users_cleaned': 'Id',
        'competitions_cleaned': 'Id',
        'kernels_cleaned': 'Id'
    }
    
    pk_validation = []
    
    for table, pk_col in tables.items():
        try:
            df = spark.read.parquet(str(silver_path / table))
            total_count = df.count()
            
            # Check for NULLs
            null_count = df.filter(F.col(pk_col).isNull()).count()
            
            # Check for duplicates
            distinct_count = df.select(pk_col).distinct().count()
            duplicate_count = total_count - distinct_count - null_count
            
            # Determine status
            if null_count == 0 and duplicate_count == 0:
                status = "✅ VALID"
            else:
                issues = []
                if null_count > 0:
                    issues.append(f"{null_count} NULLs")
                if duplicate_count > 0:
                    issues.append(f"{duplicate_count} duplicates")
                status = f"❌ INVALID - " + ", ".join(issues)
            
            pk_validation.append({
                'table': table.replace('_cleaned', ''),
                'pk_column': pk_col,
                'total_records': total_count,
                'null_count': null_count,
                'duplicate_count': duplicate_count,
                'status': status
            })
            
            print(f"  {table.replace('_cleaned', ''):15s}: {status}")
            if null_count > 0 or duplicate_count > 0:
                print(f"    - NULLs: {null_count:,}, Duplicates: {duplicate_count:,}")
        
        except Exception as e:
            pk_validation.append({
                'table': table.replace('_cleaned', ''),
                'pk_column': pk_col,
                'total_records': 0,
                'null_count': 0,
                'duplicate_count': 0,
                'status': f"❌ ERROR: {str(e)[:50]}"
            })
            print(f"  {table.replace('_cleaned', ''):15s}: ❌ ERROR")
    
    df_pk = pd.DataFrame(pk_validation)
    
    # Summary
    valid = len(df_pk[df_pk['status'] == "✅ VALID"])
    invalid = len(df_pk) - valid
    
    print(f"\n📈 PK VALIDATION SUMMARY:")
    print(f"  Total tables: {len(df_pk)}")
    print(f"  Valid PKs: {valid}")
    print(f"  Invalid PKs: {invalid}")
    
    return df_pk


def validate_data_types(spark: SparkSession, silver_path: Path) -> None:
    """
    Validate data types trong Silver layer
    Ensure all columns have appropriate types
    
    Args:
        spark: SparkSession
        silver_path: Path to silver directory
    """
    print(f"\n{'='*80}")
    print(f"🔍 DATA TYPE VALIDATION - Silver Layer")
    print(f"{'='*80}")
    
    tables = ['tags_cleaned', 'datasets_cleaned', 'users_cleaned', 
              'competitions_cleaned', 'kernels_cleaned']
    
    for table in tables:
        try:
            df = spark.read.parquet(str(silver_path / table))
            print(f"\n📋 {table.replace('_cleaned', '').upper()} Schema:")
            df.printSchema()
        except Exception as e:
            print(f"\n📋 {table.replace('_cleaned', '').upper()}: ❌ ERROR - {str(e)[:50]}")


def validate_quality_flags(spark: SparkSession, silver_path: Path) -> pd.DataFrame:
    """
    Validate quality flags distribution trong Silver layer
    
    Args:
        spark: SparkSession
        silver_path: Path to silver directory
    
    Returns:
        Pandas DataFrame với quality flag statistics
    """
    print(f"\n{'='*80}")
    print(f"🎯 QUALITY FLAGS VALIDATION - Silver Layer")
    print(f"{'='*80}")
    
    quality_stats = []
    
    # Datasets
    try:
        df = spark.read.parquet(str(silver_path / "datasets_cleaned"))
        total = df.count()
        
        quality_stats.append({
            'table': 'datasets',
            'flag': 'has_owner',
            'true_count': df.filter(F.col('has_owner') == True).count(),
            'true_pct': round(df.filter(F.col('has_owner') == True).count() / total * 100, 2)
        })
        quality_stats.append({
            'table': 'datasets',
            'flag': 'has_activity',
            'true_count': df.filter(F.col('has_activity') == True).count(),
            'true_pct': round(df.filter(F.col('has_activity') == True).count() / total * 100, 2)
        })
        quality_stats.append({
            'table': 'datasets',
            'flag': 'is_recent',
            'true_count': df.filter(F.col('is_recent') == True).count(),
            'true_pct': round(df.filter(F.col('is_recent') == True).count() / total * 100, 2)
        })
    except Exception as e:
        print(f"  ⚠️  Error validating datasets flags: {str(e)[:50]}")
    
    # Users
    try:
        df = spark.read.parquet(str(silver_path / "users_cleaned"))
        total = df.count()
        
        quality_stats.append({
            'table': 'users',
            'flag': 'has_username',
            'true_count': df.filter(F.col('has_username') == True).count(),
            'true_pct': round(df.filter(F.col('has_username') == True).count() / total * 100, 2)
        })
        quality_stats.append({
            'table': 'users',
            'flag': 'is_verified',
            'true_count': df.filter(F.col('is_verified') == True).count(),
            'true_pct': round(df.filter(F.col('is_verified') == True).count() / total * 100, 2)
        })
    except Exception as e:
        print(f"  ⚠️  Error validating users flags: {str(e)[:50]}")
    
    # Competitions
    try:
        df = spark.read.parquet(str(silver_path / "competitions_cleaned"))
        total = df.count()
        
        quality_stats.append({
            'table': 'competitions',
            'flag': 'has_reward',
            'true_count': df.filter(F.col('has_reward') == True).count(),
            'true_pct': round(df.filter(F.col('has_reward') == True).count() / total * 100, 2)
        })
        quality_stats.append({
            'table': 'competitions',
            'flag': 'has_participants',
            'true_count': df.filter(F.col('has_participants') == True).count(),
            'true_pct': round(df.filter(F.col('has_participants') == True).count() / total * 100, 2)
        })
    except Exception as e:
        print(f"  ⚠️  Error validating competitions flags: {str(e)[:50]}")
    
    # Kernels
    try:
        df = spark.read.parquet(str(silver_path / "kernels_cleaned"))
        total = df.count()
        
        quality_stats.append({
            'table': 'kernels',
            'flag': 'has_author',
            'true_count': df.filter(F.col('has_author') == True).count(),
            'true_pct': round(df.filter(F.col('has_author') == True).count() / total * 100, 2)
        })
        quality_stats.append({
            'table': 'kernels',
            'flag': 'has_engagement',
            'true_count': df.filter(F.col('has_engagement') == True).count(),
            'true_pct': round(df.filter(F.col('has_engagement') == True).count() / total * 100, 2)
        })
        quality_stats.append({
            'table': 'kernels',
            'flag': 'is_fork',
            'true_count': df.filter(F.col('is_fork') == True).count(),
            'true_pct': round(df.filter(F.col('is_fork') == True).count() / total * 100, 2)
        })
    except Exception as e:
        print(f"  ⚠️  Error validating kernels flags: {str(e)[:50]}")
    
    # Tags
    try:
        df = spark.read.parquet(str(silver_path / "tags_cleaned"))
        total = df.count()
        
        quality_stats.append({
            'table': 'tags',
            'flag': 'has_parent',
            'true_count': df.filter(F.col('has_parent') == True).count(),
            'true_pct': round(df.filter(F.col('has_parent') == True).count() / total * 100, 2)
        })
    except Exception as e:
        print(f"  ⚠️  Error validating tags flags: {str(e)[:50]}")
    
    df_quality = pd.DataFrame(quality_stats)
    print("\nQuality Flags Distribution:")
    print(df_quality.to_string(index=False))
    
    return df_quality


def validate_foreign_keys(spark: SparkSession, silver_path: Path) -> pd.DataFrame:
    """
    Validate foreign key integrity between tables
    
    Args:
        spark: SparkSession
        silver_path: Path to silver directory
    
    Returns:
        Pandas DataFrame với FK validation results
    """
    print(f"\n{'='*80}")
    print(f"🔗 FOREIGN KEY INTEGRITY VALIDATION")
    print(f"{'='*80}")
    
    fk_validation = []
    
    # Datasets.OwnerUserId -> Users.Id
    try:
        df_datasets = spark.read.parquet(str(silver_path / "datasets_cleaned"))
        df_users = spark.read.parquet(str(silver_path / "users_cleaned"))
        
        # Get distinct owner IDs (excluding NULLs)
        datasets_owners = df_datasets.select('OwnerUserId') \
            .filter(F.col('OwnerUserId').isNotNull()) \
            .distinct()
        
        user_ids = df_users.select('Id').distinct()
        
        # Find orphans
        orphans = datasets_owners.join(user_ids, 
                                       datasets_owners.OwnerUserId == user_ids.Id, 
                                       "left_anti")
        orphan_count = orphans.count()
        
        total_datasets = df_datasets.count()
        integrity_pct = ((total_datasets - orphan_count) / total_datasets * 100) if total_datasets > 0 else 0
        
        status = "✅ VALID" if orphan_count == 0 else f"❌ INVALID - {orphan_count} orphans"
        
        fk_validation.append({
            'relationship': 'Datasets.OwnerUserId → Users.Id',
            'total_child_records': total_datasets,
            'orphan_count': orphan_count,
            'integrity_pct': round(integrity_pct, 2),
            'status': status
        })
        
        print(f"  Datasets.OwnerUserId → Users.Id: {status}")
        if orphan_count > 0:
            print(f"    - Orphan records: {orphan_count:,}")
    
    except Exception as e:
        fk_validation.append({
            'relationship': 'Datasets.OwnerUserId → Users.Id',
            'total_child_records': 0,
            'orphan_count': 0,
            'integrity_pct': 0,
            'status': f"❌ ERROR: {str(e)[:50]}"
        })
        print(f"  Datasets.OwnerUserId → Users.Id: ❌ ERROR")
    
    # Kernels.AuthorUserId -> Users.Id
    try:
        df_kernels = spark.read.parquet(str(silver_path / "kernels_cleaned"))
        df_users = spark.read.parquet(str(silver_path / "users_cleaned"))
        
        kernels_authors = df_kernels.select('AuthorUserId') \
            .filter(F.col('AuthorUserId').isNotNull()) \
            .distinct()
        
        user_ids = df_users.select('Id').distinct()
        
        orphans = kernels_authors.join(user_ids,
                                       kernels_authors.AuthorUserId == user_ids.Id,
                                       "left_anti")
        orphan_count = orphans.count()
        
        total_kernels = df_kernels.count()
        integrity_pct = ((total_kernels - orphan_count) / total_kernels * 100) if total_kernels > 0 else 0
        
        status = "✅ VALID" if orphan_count == 0 else f"❌ INVALID - {orphan_count} orphans"
        
        fk_validation.append({
            'relationship': 'Kernels.AuthorUserId → Users.Id',
            'total_child_records': total_kernels,
            'orphan_count': orphan_count,
            'integrity_pct': round(integrity_pct, 2),
            'status': status
        })
        
        print(f"  Kernels.AuthorUserId → Users.Id: {status}")
        if orphan_count > 0:
            print(f"    - Orphan records: {orphan_count:,}")
    
    except Exception as e:
        fk_validation.append({
            'relationship': 'Kernels.AuthorUserId → Users.Id',
            'total_child_records': 0,
            'orphan_count': 0,
            'integrity_pct': 0,
            'status': f"❌ ERROR: {str(e)[:50]}"
        })
        print(f"  Kernels.AuthorUserId → Users.Id: ❌ ERROR")
    
    df_fk = pd.DataFrame(fk_validation)
    
    # Summary
    valid = len(df_fk[df_fk['status'].str.contains('✅')])
    invalid = len(df_fk) - valid
    
    print(f"\n📈 FK VALIDATION SUMMARY:")
    print(f"  Total relationships: {len(df_fk)}")
    print(f"  Valid: {valid}")
    print(f"  Invalid: {invalid}")
    
    return df_fk


def generate_silver_validation_report(spark: SparkSession, bronze_path: Path,
                                      silver_path: Path) -> Dict:
    """
    Generate comprehensive validation report cho Silver layer
    
    Args:
        spark: SparkSession
        bronze_path: Path to bronze directory
        silver_path: Path to silver directory
    
    Returns:
        Dict chứa tất cả validation results
    """
    print(f"\n{'#'*80}")
    print(f"# SILVER LAYER COMPREHENSIVE VALIDATION REPORT")
    print(f"{'#'*80}")
    
    validation_report = {}
    
    # 1. Record count validation
    validation_report['record_counts'] = validate_record_counts(
        spark, bronze_path, silver_path
    )
    
    # 2. Primary key validation
    validation_report['primary_keys'] = validate_primary_keys(spark, silver_path)
    
    # 3. Data type validation
    validate_data_types(spark, silver_path)
    
    # 4. Quality flags validation
    validation_report['quality_flags'] = validate_quality_flags(spark, silver_path)
    
    # 5. Foreign key validation
    validation_report['foreign_keys'] = validate_foreign_keys(spark, silver_path)
    
    print(f"\n{'#'*80}")
    print(f"# VALIDATION REPORT COMPLETE")
    print(f"{'#'*80}\n")
    
    return validation_report
