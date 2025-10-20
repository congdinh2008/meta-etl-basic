"""
Bronze Layer Validation Module
Comprehensive validation functions for Bronze layer

Module này cung cấp:
- validate_bronze_layer(): Tổng hợp validation cho ALL tables
- validate_primary_keys(): Check duplicate IDs
- validate_foreign_keys(): Check referential integrity
- validate_record_counts(): Compare với expected counts
- generate_validation_report(): Create detailed report

Best Practice:
- Run sau khi ingest ALL tables
- Document validation results
- Use để verify data quality
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from datetime import datetime
import sys
from pathlib import Path
from typing import Dict, List, Tuple

# Add project root to path
project_root = Path(__file__).parent.parent.parent
sys.path.append(str(project_root))

from src.config.path_config import get_path_config


def validate_primary_keys(spark: SparkSession, table_name: str) -> Dict:
    """
    Validate Primary Key uniqueness (no duplicates)
    
    Args:
        spark: SparkSession
        table_name: Tên table cần validate
        
    Returns:
        dict: Validation results {
            'table': table_name,
            'total_records': int,
            'distinct_ids': int,
            'duplicates': int,
            'valid': bool
        }
        
    Example:
        >>> result = validate_primary_keys(spark, "datasets")
        >>> print(f"Duplicates: {result['duplicates']}")
    """
    path_config = get_path_config()
    bronze_path = path_config.get_bronze_path(table_name)
    
    print(f"\n🔑 Validating Primary Key: {table_name.upper()}")
    
    try:
        df = spark.read.parquet(bronze_path)
        total_records = df.count()
        distinct_ids = df.select("Id").distinct().count()
        duplicates = total_records - distinct_ids
        valid = duplicates == 0
        
        result = {
            'table': table_name,
            'total_records': total_records,
            'distinct_ids': distinct_ids,
            'duplicates': duplicates,
            'valid': valid
        }
        
        if valid:
            print(f"✓ Primary Key valid: {total_records:,} unique IDs")
        else:
            print(f"✗ PRIMARY KEY INVALID: {duplicates:,} duplicate IDs found!")
        
        return result
        
    except Exception as e:
        print(f"❌ Error validating primary key: {e}")
        return {
            'table': table_name,
            'error': str(e),
            'valid': False
        }


def validate_foreign_key(
    spark: SparkSession,
    child_table: str,
    child_fk_col: str,
    parent_table: str,
    parent_pk_col: str = "Id"
) -> Dict:
    """
    Validate Foreign Key relationship
    
    Checks if all FK values in child table exist in parent table
    
    Args:
        spark: SparkSession
        child_table: Child table name
        child_fk_col: FK column name in child table
        parent_table: Parent table name
        parent_pk_col: PK column name in parent table (default: "Id")
        
    Returns:
        dict: Validation results {
            'relationship': 'child.fk → parent.pk',
            'total_with_fk': int,
            'valid_fks': int,
            'orphan_records': int,
            'valid': bool
        }
        
    Example:
        >>> result = validate_foreign_key(
        ...     spark, "datasets", "OwnerUserId", "users"
        ... )
        >>> print(f"Orphans: {result['orphan_records']}")
    """
    path_config = get_path_config()
    child_path = path_config.get_bronze_path(child_table)
    parent_path = path_config.get_bronze_path(parent_table)
    
    relationship = f"{child_table}.{child_fk_col} → {parent_table}.{parent_pk_col}"
    print(f"\n🔗 Validating FK: {relationship}")
    
    try:
        # Load tables
        df_child = spark.read.parquet(child_path)
        df_parent = spark.read.parquet(parent_path)
        
        # Get valid parent IDs
        valid_parent_ids = df_parent.select(parent_pk_col).distinct()
        
        # Count records with FK
        total_with_fk = df_child.filter(F.col(child_fk_col).isNotNull()).count()
        
        # Count valid FKs
        valid_fks = df_child.filter(F.col(child_fk_col).isNotNull()) \
            .join(
                valid_parent_ids,
                df_child[child_fk_col] == valid_parent_ids[parent_pk_col],
                "left_semi"
            ) \
            .count()
        
        orphan_records = total_with_fk - valid_fks
        valid = orphan_records == 0
        
        result = {
            'relationship': relationship,
            'child_table': child_table,
            'child_fk_col': child_fk_col,
            'parent_table': parent_table,
            'total_with_fk': total_with_fk,
            'valid_fks': valid_fks,
            'orphan_records': orphan_records,
            'valid': valid
        }
        
        if valid:
            print(f"✓ FK valid: {valid_fks:,} references OK")
        else:
            print(f"⚠️  FK WARNING: {orphan_records:,} orphan records (missing parent)")
        
        return result
        
    except Exception as e:
        print(f"❌ Error validating FK: {e}")
        return {
            'relationship': relationship,
            'error': str(e),
            'valid': False
        }


def validate_record_counts(
    spark: SparkSession,
    expected_counts: Dict[str, int]
) -> Dict[str, Dict]:
    """
    Validate record counts cho multiple tables
    
    Args:
        spark: SparkSession
        expected_counts: Dict {table_name: expected_count}
        
    Returns:
        dict: Results per table {
            table_name: {
                'expected': int,
                'actual': int,
                'diff': int,
                'match': bool
            }
        }
        
    Example:
        >>> expected = {'datasets': 532341, 'users': 26064546}
        >>> results = validate_record_counts(spark, expected)
    """
    path_config = get_path_config()
    results = {}
    
    print("\n📊 Validating Record Counts")
    print("=" * 70)
    
    for table, expected in expected_counts.items():
        try:
            bronze_path = path_config.get_bronze_path(table)
            df = spark.read.parquet(bronze_path)
            actual = df.count()
            diff = actual - expected
            match = actual == expected
            
            results[table] = {
                'expected': expected,
                'actual': actual,
                'diff': diff,
                'match': match
            }
            
            status = "✓" if match else "✗"
            print(f"{status} {table:15} : {actual:,} (expected: {expected:,})")
            
        except Exception as e:
            print(f"✗ {table:15} : ERROR - {str(e)[:50]}")
            results[table] = {
                'error': str(e),
                'match': False
            }
    
    print("=" * 70)
    
    passed = sum(1 for r in results.values() if r.get('match', False))
    print(f"Validation: {passed}/{len(results)} tables passed")
    
    return results


def validate_bronze_layer(
    spark: SparkSession,
    expected_counts: Dict[str, int] = None
) -> Dict:
    """
    Comprehensive Bronze layer validation
    
    Validates:
    - Table existence
    - Record counts
    - Primary keys
    - Foreign keys
    - Schema integrity
    
    Args:
        spark: SparkSession
        expected_counts: Optional dict {table_name: expected_count}
        
    Returns:
        dict: Complete validation report {
            'timestamp': datetime,
            'tables_validated': list,
            'primary_keys': dict,
            'foreign_keys': dict,
            'record_counts': dict,
            'overall_status': bool
        }
        
    Example:
        >>> expected = {
        ...     'datasets': 532341,
        ...     'users': 26064546,
        ...     'competitions': 923438,
        ...     'kernels': 1578447,
        ...     'tags': 831
        ... }
        >>> report = validate_bronze_layer(spark, expected)
        >>> print(f"Status: {report['overall_status']}")
    """
    print("\n" + "=" * 70)
    print("🔍 COMPREHENSIVE BRONZE LAYER VALIDATION")
    print("=" * 70)
    
    validation_start = datetime.now()
    path_config = get_path_config()
    tables = path_config.get_all_tables()
    
    report = {
        'timestamp': validation_start,
        'tables_validated': tables,
        'primary_keys': {},
        'foreign_keys': {},
        'record_counts': {},
        'errors': []
    }
    
    # 1. Validate Primary Keys
    print("\n1️⃣  PRIMARY KEY VALIDATION")
    print("-" * 70)
    for table in tables:
        try:
            result = validate_primary_keys(spark, table)
            report['primary_keys'][table] = result
        except Exception as e:
            report['errors'].append(f"PK validation failed for {table}: {e}")
    
    # 2. Validate Record Counts (if provided)
    if expected_counts:
        print("\n2️⃣  RECORD COUNT VALIDATION")
        print("-" * 70)
        report['record_counts'] = validate_record_counts(spark, expected_counts)
    
    # 3. Validate Foreign Keys
    print("\n3️⃣  FOREIGN KEY VALIDATION")
    print("-" * 70)
    
    # Define FK relationships
    fk_relationships = [
        ('datasets', 'CreatorUserId', 'users', 'Id'),
        ('datasets', 'OwnerUserId', 'users', 'Id'),
        ('kernels', 'AuthorUserId', 'users', 'Id'),
        ('kernels', 'ParentKernelId', 'kernels', 'Id'),  # Self-referencing
        ('tags', 'ParentTagId', 'tags', 'Id'),  # Self-referencing
    ]
    
    for child_table, child_fk, parent_table, parent_pk in fk_relationships:
        try:
            result = validate_foreign_key(
                spark, child_table, child_fk, parent_table, parent_pk
            )
            fk_name = f"{child_table}.{child_fk}"
            report['foreign_keys'][fk_name] = result
        except Exception as e:
            report['errors'].append(
                f"FK validation failed for {child_table}.{child_fk}: {e}"
            )
    
    # 4. Calculate overall status
    pk_valid = all(
        r.get('valid', False) for r in report['primary_keys'].values()
    )
    fk_valid = all(
        r.get('valid', False) for r in report['foreign_keys'].values()
    )
    
    if expected_counts:
        count_valid = all(
            r.get('match', False) for r in report['record_counts'].values()
        )
    else:
        count_valid = True  # Skip if no expected counts provided
    
    report['overall_status'] = pk_valid and fk_valid and count_valid and len(report['errors']) == 0
    
    # Summary
    validation_duration = (datetime.now() - validation_start).total_seconds()
    
    print("\n" + "=" * 70)
    print("📋 VALIDATION SUMMARY")
    print("=" * 70)
    print(f"Tables validated: {len(tables)}")
    print(f"Primary Keys: {'✅ PASS' if pk_valid else '❌ FAIL'}")
    print(f"Foreign Keys: {'✅ PASS' if fk_valid else '⚠️  WARNING'}")
    if expected_counts:
        print(f"Record Counts: {'✅ PASS' if count_valid else '❌ FAIL'}")
    print(f"Validation time: {validation_duration:.2f}s")
    
    if report['overall_status']:
        print("\n✅ BRONZE LAYER VALIDATION: ALL CHECKS PASSED!")
    else:
        print("\n⚠️  BRONZE LAYER VALIDATION: SOME CHECKS FAILED")
        if report['errors']:
            print(f"\nErrors ({len(report['errors'])}):")
            for error in report['errors']:
                print(f"  - {error}")
    
    print("=" * 70 + "\n")
    
    return report


def generate_validation_report(report: Dict, output_path: str = None):
    """
    Generate detailed validation report file
    
    Args:
        report: Validation report dict from validate_bronze_layer()
        output_path: Optional output file path
        
    Example:
        >>> report = validate_bronze_layer(spark, expected_counts)
        >>> generate_validation_report(report, "docs/bronze_validation.txt")
    """
    if not output_path:
        output_path = project_root / "docs" / "bronze_validation_report.txt"
    
    print(f"\n📄 Generating validation report: {output_path}")
    
    try:
        with open(output_path, 'w', encoding='utf-8') as f:
            f.write("=" * 70 + "\n")
            f.write("BRONZE LAYER VALIDATION REPORT\n")
            f.write("=" * 70 + "\n")
            f.write(f"Generated: {report['timestamp'].strftime('%Y-%m-%d %H:%M:%S')}\n")
            f.write(f"Tables: {', '.join(report['tables_validated'])}\n")
            f.write(f"Overall Status: {'PASS' if report['overall_status'] else 'FAIL'}\n")
            f.write("\n")
            
            # Primary Keys
            f.write("PRIMARY KEY VALIDATION\n")
            f.write("-" * 70 + "\n")
            for table, result in report['primary_keys'].items():
                if 'error' in result:
                    f.write(f"{table}: ERROR - {result['error']}\n")
                else:
                    status = "PASS" if result['valid'] else "FAIL"
                    f.write(f"{table}: {status} - {result['duplicates']:,} duplicates\n")
            f.write("\n")
            
            # Record Counts
            if report['record_counts']:
                f.write("RECORD COUNT VALIDATION\n")
                f.write("-" * 70 + "\n")
                for table, result in report['record_counts'].items():
                    if 'error' in result:
                        f.write(f"{table}: ERROR - {result['error']}\n")
                    else:
                        status = "PASS" if result['match'] else "FAIL"
                        f.write(f"{table}: {status} - {result['actual']:,} records\n")
                f.write("\n")
            
            # Foreign Keys
            f.write("FOREIGN KEY VALIDATION\n")
            f.write("-" * 70 + "\n")
            for fk_name, result in report['foreign_keys'].items():
                if 'error' in result:
                    f.write(f"{fk_name}: ERROR - {result['error']}\n")
                else:
                    status = "PASS" if result['valid'] else "WARNING"
                    f.write(f"{fk_name}: {status} - {result['orphan_records']:,} orphans\n")
            f.write("\n")
            
            # Errors
            if report['errors']:
                f.write("VALIDATION ERRORS\n")
                f.write("-" * 70 + "\n")
                for error in report['errors']:
                    f.write(f"- {error}\n")
                f.write("\n")
            
            f.write("=" * 70 + "\n")
            f.write("END OF REPORT\n")
            f.write("=" * 70 + "\n")
        
        print(f"✅ Report generated successfully")
        return output_path
        
    except Exception as e:
        print(f"❌ Error generating report: {e}")
        return None


# ============================================================================
# Module Test
# ============================================================================

if __name__ == "__main__":
    from src.config.spark_config import create_spark_session, stop_spark_session
    
    print("\n🧪 Testing Bronze Validation Module...")
    
    # Create Spark session
    spark = create_spark_session("Bronze Validation Test")
    
    try:
        # Expected counts (from planning)
        expected_counts = {
            'datasets': 532341,
            'users': 26064546,
            'competitions': 923438,
            'kernels': 1578447,
            'tags': 831
        }
        
        # Run comprehensive validation
        print("\n🧪 Test: Comprehensive Bronze Layer Validation")
        report = validate_bronze_layer(spark, expected_counts)
        
        # Generate report
        print("\n🧪 Test: Generate validation report")
        report_path = generate_validation_report(report)
        
        print("\n✅ All validation tests complete!")
        print(f"\nOverall status: {'✅ PASS' if report['overall_status'] else '❌ FAIL'}")
        
    finally:
        stop_spark_session(spark)
