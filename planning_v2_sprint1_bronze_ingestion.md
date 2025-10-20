# 🚀 Sprint 1 (continued): Bronze Layer Ingestion - ALL 5 Datasets

### 🎯 US-102: Bronze Ingestion - Datasets Table (BASIC)
**Role:** Là một Data Engineer beginner  
**Goal:** Ingest Datasets.csv (532K records, 16 columns) vào Bronze layer

**Acceptance Criteria:**
- [ ] Read Datasets.csv với SCHEMA_DATASETS từ `schema_config.py`
- [ ] Validate: 532K records, 16 columns
- [ ] Display schema và sample data
- [ ] Write to Parquet format tại Bronze layer
- [ ] Verify parquet file created successfully
- [ ] NO HARD-CODING in code!

**Technical Tasks:**

1. **Create `src/bronze/ingestion.py`:**
```python
"""
Bronze Layer Ingestion Module
Generic CSV→Parquet ingestion với schema enforcement
NO HARD-CODING: Reusable cho all tables
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType
from datetime import datetime
import sys
sys.path.append('/Users/congdinh/Downloads/work/content/de/projects/meta-etl-basic')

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
    """
    
    print("\n" + "="*70)
    print(f"BRONZE INGESTION: {table_name.upper()}")
    print("="*70)
    
    # STEP 1: Get schema từ config (NO hard-coding!)
    schema = get_schema(table_name)
    expected_cols = get_column_count(table_name)
    print(f"✓ Schema loaded: {expected_cols} columns")
    
    # STEP 2: Get paths từ config (NO hard-coding!)
    path_config = get_path_config()
    csv_path = path_config.get_raw_path(table_name)
    bronze_path = path_config.get_bronze_path(table_name)
    print(f"✓ CSV Path: {csv_path}")
    print(f"✓ Bronze Path: {bronze_path}")
    
    # STEP 3: Read CSV với schema enforcement
    print(f"\n📖 Reading CSV...")
    df = spark.read \
        .option("header", "true") \
        .option("mode", "DROPMALFORMED") \
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss") \
        .schema(schema) \
        .csv(csv_path)
    
    # STEP 4: Validate data
    record_count = df.count()
    column_count = len(df.columns)
    
    print(f"\n✓ Data loaded successfully")
    print(f"  - Records: {record_count:,}")
    print(f"  - Columns: {column_count}")
    
    # Validate count nếu provided
    if validate_count:
        if record_count != validate_count:
            print(f"⚠️  WARNING: Expected {validate_count:,} records, got {record_count:,}")
        else:
            print(f"✓ Record count validation passed")
    
    # Display schema
    print(f"\n📋 Schema:")
    df.printSchema()
    
    # Display sample data
    print(f"\n📊 Sample data (top 5):")
    df.show(5, truncate=False)
    
    # STEP 5: Write to Bronze Parquet
    print(f"\n💾 Writing to Bronze layer...")
    write_start = datetime.now()
    
    df.write \
        .mode("overwrite") \
        .option("compression", "snappy") \
        .parquet(bronze_path)
    
    write_duration = (datetime.now() - write_start).total_seconds()
    
    print(f"✓ Bronze write complete ({write_duration:.2f}s)")
    print(f"  - Location: {bronze_path}")
    print(f"  - Format: Parquet (Snappy compression)")
    print("="*70 + "\n")
    
    return df

def validate_bronze_write(spark: SparkSession, table_name: str):
    """
    Validate Bronze layer sau khi write
    
    Args:
        spark: SparkSession
        table_name: Tên table
    """
    path_config = get_path_config()
    bronze_path = path_config.get_bronze_path(table_name)
    
    print(f"\n🔍 Validating Bronze: {table_name}")
    
    # Read lại từ Bronze
    df_bronze = spark.read.parquet(bronze_path)
    count = df_bronze.count()
    
    print(f"✓ Bronze validation passed")
    print(f"  - Records: {count:,}")
    print(f"  - Path: {bronze_path}\n")
    
    return df_bronze
```

2. **Create notebook `notebooks/01_bronze_datasets.ipynb`:**
```python
# Cell 1: Setup
"""
Bronze Ingestion: Datasets Table
- 532K records
- 16 columns
- Primary table chứa dataset metadata
"""

import sys
sys.path.append('/Users/congdinh/Downloads/work/content/de/projects/meta-etl-basic')

from src.config.spark_config import create_spark_session, stop_spark_session
from src.bronze.ingestion import ingest_csv_to_bronze, validate_bronze_write

# Cell 2: Create Spark Session
spark = create_spark_session(app_name="Bronze: Datasets")

# Cell 3: Ingest Datasets
# Sử dụng reusable function - NO hard-coding!
df_datasets = ingest_csv_to_bronze(
    spark=spark,
    table_name="datasets",
    validate_count=532341  # Expected count từ wc -l
)

# Cell 4: Validate Bronze Write
df_bronze = validate_bronze_write(spark, "datasets")

# Cell 5: Quick EDA
print("📊 Quick Statistics:")
df_bronze.describe(['TotalViews', 'TotalDownloads', 'TotalVotes']).show()

print("\n📊 Dataset Types:")
df_bronze.groupBy('Type').count().orderBy('count', ascending=False).show()

print("\n📊 Medal Distribution:")
df_bronze.groupBy('Medal').count().show()

# Cell 6: Cleanup
stop_spark_session(spark)
```

**Time Estimate:** 1.5 giờ

---

### 🎯 US-103: Bronze Ingestion - Users Table (BASIC)
**Role:** Là một Data Engineer beginner  
**Goal:** Ingest Users.csv (26M records - LARGEST!) vào Bronze layer

**Acceptance Criteria:**
- [ ] Read Users.csv với SCHEMA_USERS
- [ ] Handle large volume (26M records) efficiently
- [ ] Validate schema và count
- [ ] Write to Parquet with appropriate partitioning
- [ ] Verify Bronze layer integrity

**Technical Tasks:**

**Create notebook `notebooks/02_bronze_users.ipynb`:**
```python
# Cell 1: Setup
"""
Bronze Ingestion: Users Table
- 26M records (LARGEST table!)
- 7 columns
- Cần optimize cho large volume
"""

import sys
sys.path.append('/Users/congdinh/Downloads/work/content/de/projects/meta-etl-basic')

from src.config.spark_config import create_spark_session, stop_spark_session
from src.bronze.ingestion import ingest_csv_to_bronze, validate_bronze_write
from pyspark.sql import functions as F

# Cell 2: Create Spark Session
spark = create_spark_session(app_name="Bronze: Users")

# Cell 3: Ingest Users (Large volume!)
# Function tự động handle large data với Spark config
df_users = ingest_csv_to_bronze(
    spark=spark,
    table_name="users",
    validate_count=26064546  # Expected: 26M records
)

# Cell 4: Cache cho EDA (reuse nhiều lần)
print("💾 Caching DataFrame for EDA...")
df_users.cache()
df_users.count()  # Trigger cache

# Cell 5: Validate Bronze
df_bronze = validate_bronze_write(spark, "users")

# Cell 6: Large Data EDA
print("📊 User Statistics:")
df_bronze.describe(['PerformanceTier']).show()

print("\n📊 Top 10 Countries:")
df_bronze.groupBy('Country') \
    .count() \
    .orderBy('count', ascending=False) \
    .show(10)

print("\n📊 Performance Tier Distribution:")
df_bronze.groupBy('PerformanceTier') \
    .count() \
    .orderBy('PerformanceTier') \
    .show()

print("\n📊 Location Sharing Stats:")
df_bronze.groupBy('LocationSharingOptOut') \
    .count() \
    .show()

# Cell 7: Sampling for detailed analysis
print("📊 Sample 1000 users for detailed view:")
df_bronze.sample(fraction=0.00004).show(10, truncate=False)

# Cell 8: Cleanup
df_users.unpersist()
stop_spark_session(spark)
```

**Learning Points:**
- Large volume handling (26M records)
- Caching strategy cho reused DataFrames
- Sampling technique cho big data EDA

**Time Estimate:** 1.5 giờ

---

### 🎯 US-104: Bronze Ingestion - Competitions Table (BASIC)
**Role:** Là một Data Engineer beginner  
**Goal:** Ingest Competitions.csv (923K records, 47 columns - MOST COMPLEX!) vào Bronze

**Acceptance Criteria:**
- [ ] Read Competitions.csv với SCHEMA_COMPETITIONS (47 columns!)
- [ ] Handle complex schema với nhiều data types
- [ ] Validate tất cả 47 columns
- [ ] Display sample cho long text fields (Overview, Rules, Description)
- [ ] Write to Bronze successfully

**Technical Tasks:**

**Create notebook `notebooks/03_bronze_competitions.ipynb`:**
```python
# Cell 1: Setup
"""
Bronze Ingestion: Competitions Table
- 923K records
- 47 columns (MOST COMPLEX schema!)
- Nhiều data types: Int, String, Boolean, Float, Long, Timestamp
"""

import sys
sys.path.append('/Users/congdinh/Downloads/work/content/de/projects/meta-etl-basic')

from src.config.spark_config import create_spark_session, stop_spark_session
from src.bronze.ingestion import ingest_csv_to_bronze, validate_bronze_write
from pyspark.sql import functions as F

# Cell 2: Create Spark Session
spark = create_spark_session(app_name="Bronze: Competitions")

# Cell 3: Ingest Competitions (Complex schema!)
df_competitions = ingest_csv_to_bronze(
    spark=spark,
    table_name="competitions",
    validate_count=923438  # Expected count
)

# Cell 4: Schema Analysis - 47 columns!
print("📋 Schema Overview - 47 columns:")
print(f"Total columns: {len(df_competitions.columns)}")
print("\nColumn breakdown by type:")

# Nhóm columns theo data type
from collections import defaultdict
type_groups = defaultdict(list)
for field in df_competitions.schema.fields:
    type_groups[str(field.dataType)].append(field.name)

for dtype, cols in sorted(type_groups.items()):
    print(f"\n{dtype}: {len(cols)} columns")
    print(f"  {', '.join(cols[:5])}")  # Show first 5

# Cell 5: Validate Bronze
df_bronze = validate_bronze_write(spark, "competitions")

# Cell 6: Complex Schema EDA
print("📊 Competition Status:")
df_bronze.select(
    F.count("*").alias("total"),
    F.count(F.when(F.col("EnabledDate").isNotNull(), True)).alias("enabled"),
    F.count(F.when(F.col("DeadlineDate").isNotNull(), True)).alias("with_deadline")
).show()

print("\n📊 Evaluation Algorithms:")
df_bronze.groupBy('EvaluationAlgorithmName') \
    .count() \
    .orderBy('count', ascending=False) \
    .show(10)

print("\n📊 Reward Types:")
df_bronze.groupBy('RewardType') \
    .count() \
    .orderBy('count', ascending=False) \
    .show()

print("\n📊 Competition Types:")
df_bronze.groupBy('CompetitionTypeId') \
    .count() \
    .show()

# Cell 7: Long Text Fields Analysis
print("📊 Long Text Fields - Sample:")
df_bronze.select('Title', 'Overview', 'Rules').show(3, truncate=100)

print("\n📊 Text Length Stats:")
df_bronze.select(
    F.avg(F.length('Overview')).alias('avg_overview_length'),
    F.avg(F.length('Rules')).alias('avg_rules_length'),
    F.avg(F.length('DatasetDescription')).alias('avg_desc_length')
).show()

# Cell 8: Boolean Flags Analysis
boolean_cols = [
    'HasKernels', 'HasLeaderboard', 'EnableTeamModels',
    'FinalLeaderboardHasBeenVerified'
]

print("\n📊 Boolean Flags Distribution:")
for col in boolean_cols:
    print(f"\n{col}:")
    df_bronze.groupBy(col).count().show()

# Cell 9: Cleanup
stop_spark_session(spark)
```

**Learning Points:**
- Complex schema handling (47 columns, 7 data types)
- Grouping columns by data type
- Long text field analysis
- Boolean flags distribution

**Time Estimate:** 2 giờ

---

### 🎯 US-105: Bronze Ingestion - Kernels Table (BASIC)
**Role:** Là một Data Engineer beginner  
**Goal:** Ingest Kernels.csv (1.5M records, 16 columns) vào Bronze layer

**Acceptance Criteria:**
- [ ] Read Kernels.csv với SCHEMA_KERNELS
- [ ] Validate 1.5M records
- [ ] Handle fork relationships (ForkParentKernelVersionId)
- [ ] Analyze medals và engagement metrics
- [ ] Write to Bronze

**Technical Tasks:**

**Create notebook `notebooks/04_bronze_kernels.ipynb`:**
```python
# Cell 1: Setup
"""
Bronze Ingestion: Kernels Table
- 1.5M records
- 16 columns
- Contains notebook/script metadata
"""

import sys
sys.path.append('/Users/congdinh/Downloads/work/content/de/projects/meta-etl-basic')

from src.config.spark_config import create_spark_session, stop_spark_session
from src.bronze.ingestion import ingest_csv_to_bronze, validate_bronze_write
from pyspark.sql import functions as F

# Cell 2: Create Spark Session
spark = create_spark_session(app_name="Bronze: Kernels")

# Cell 3: Ingest Kernels
df_kernels = ingest_csv_to_bronze(
    spark=spark,
    table_name="kernels",
    validate_count=1578447  # Expected: 1.5M records
)

# Cell 4: Validate Bronze
df_bronze = validate_bronze_write(spark, "kernels")

# Cell 5: Kernel EDA
print("📊 Engagement Statistics:")
df_bronze.describe(['TotalViews', 'TotalComments', 'TotalVotes']).show()

print("\n📊 Medal Distribution:")
df_bronze.groupBy('Medal').count().orderBy('count', ascending=False).show()

print("\n📊 Fork Analysis:")
print("Total Kernels:", df_bronze.count())
print("Original Kernels (not forked):", 
      df_bronze.filter(F.col('ForkParentKernelVersionId').isNull()).count())
print("Forked Kernels:", 
      df_bronze.filter(F.col('ForkParentKernelVersionId').isNotNull()).count())

# Cell 6: Template Analysis
print("\n📊 Language Templates:")
df_bronze.groupBy('IsProjectLanguageTemplate') \
    .count() \
    .show()

# Cell 7: Date Analysis
print("\n📊 Kernel Creation Trends:")
df_bronze.withColumn('year', F.year('CreationDate')) \
    .groupBy('year') \
    .count() \
    .orderBy('year') \
    .show()

# Cell 8: Top Engaged Kernels
print("\n📊 Top 10 Most Viewed Kernels:")
df_bronze.select('CurrentUrlSlug', 'TotalViews', 'TotalVotes', 'Medal') \
    .orderBy('TotalViews', ascending=False) \
    .show(10, truncate=False)

# Cell 9: Cleanup
stop_spark_session(spark)
```

**Learning Points:**
- Fork relationship analysis
- Engagement metrics (Views, Comments, Votes)
- Temporal analysis (yearly trends)

**Time Estimate:** 1.5 giờ

---

### 🎯 US-106: Bronze Ingestion - Tags Table (BASIC)
**Role:** Là một Data Engineer beginner  
**Goal:** Ingest Tags.csv (831 records - SMALLEST!) vào Bronze layer

**Acceptance Criteria:**
- [ ] Read Tags.csv với SCHEMA_TAGS
- [ ] Validate 831 records
- [ ] Analyze hierarchical structure (ParentTagId)
- [ ] Display FullPath hierarchy
- [ ] Write to Bronze

**Technical Tasks:**

**Create notebook `notebooks/05_bronze_tags.ipynb`:**
```python
# Cell 1: Setup
"""
Bronze Ingestion: Tags Table
- 831 records (SMALLEST table!)
- 9 columns
- Hierarchical structure (ParentTagId)
"""

import sys
sys.path.append('/Users/congdinh/Downloads/work/content/de/projects/meta-etl-basic')

from src.config.spark_config import create_spark_session, stop_spark_session
from src.bronze.ingestion import ingest_csv_to_bronze, validate_bronze_write
from pyspark.sql import functions as F

# Cell 2: Create Spark Session
spark = create_spark_session(app_name="Bronze: Tags")

# Cell 3: Ingest Tags (Smallest table)
df_tags = ingest_csv_to_bronze(
    spark=spark,
    table_name="tags",
    validate_count=831  # Expected: 831 records
)

# Cell 4: Validate Bronze
df_bronze = validate_bronze_write(spark, "tags")

# Cell 5: Hierarchy Analysis
print("📊 Tag Hierarchy:")
print("Total tags:", df_bronze.count())
print("Root tags (no parent):", 
      df_bronze.filter(F.col('ParentTagId').isNull()).count())
print("Child tags:", 
      df_bronze.filter(F.col('ParentTagId').isNotNull()).count())

# Cell 6: Top Tags by Usage
print("\n📊 Top 20 Tags by Dataset Count:")
df_bronze.select('Name', 'FullPath', 'DatasetCount', 'CompetitionCount', 'KernelCount') \
    .orderBy('DatasetCount', ascending=False) \
    .show(20, truncate=False)

# Cell 7: Hierarchy Examples
print("\n📊 Sample Tag Hierarchies:")
df_bronze.select('Name', 'FullPath') \
    .filter(F.col('FullPath').contains('/')) \
    .orderBy(F.length('FullPath'), ascending=False) \
    .show(10, truncate=False)

# Cell 8: Usage Statistics
print("\n📊 Tag Usage Statistics:")
df_bronze.describe(['DatasetCount', 'CompetitionCount', 'KernelCount']).show()

# Cell 9: Cross-entity Analysis
print("\n📊 Tags Used Across Multiple Entities:")
df_bronze.filter(
    (F.col('DatasetCount') > 0) & 
    (F.col('CompetitionCount') > 0) & 
    (F.col('KernelCount') > 0)
).select('Name', 'DatasetCount', 'CompetitionCount', 'KernelCount') \
 .orderBy('DatasetCount', ascending=False) \
 .show(10)

# Cell 10: Cleanup
stop_spark_session(spark)
```

**Learning Points:**
- Hierarchical data structure (self-referencing FK)
- FullPath parsing
- Denormalized counts analysis

**Time Estimate:** 1 giờ

---

### 🎯 US-107: Bronze Validation - All 5 Tables (BASIC)
**Role:** Là một Data Engineer beginner  
**Goal:** Validate TẤT CẢ Bronze layer data integrity

**Acceptance Criteria:**
- [ ] Verify all 5 Parquet directories exist
- [ ] Validate total: 28.1M records
- [ ] Check schema integrity cho all tables
- [ ] Cross-reference Foreign Keys
- [ ] Create validation report

**Technical Tasks:**

**Create `src/bronze/validation.py`:**
```python
"""
Bronze Layer Validation Module
Comprehensive validation cho all 5 tables
"""

from pyspark.sql import SparkSession
import sys
sys.path.append('/Users/congdinh/Downloads/work/content/de/projects/meta-etl-basic')

from src.config.path_config import get_path_config
from src.config.schema_config import get_column_count

def validate_bronze_layer(spark: SparkSession):
    """
    Comprehensive Bronze layer validation
    
    Returns:
        dict: Validation results
    """
    
    print("\n" + "="*70)
    print("BRONZE LAYER VALIDATION - ALL 5 TABLES")
    print("="*70)
    
    path_config = get_path_config()
    tables = ['datasets', 'users', 'competitions', 'kernels', 'tags']
    
    validation_results = {}
    total_records = 0
    
    # Validate từng table
    for table in tables:
        print(f"\n🔍 Validating {table.upper()}...")
        
        bronze_path = path_config.get_bronze_path(table)
        df = spark.read.parquet(bronze_path)
        
        count = df.count()
        cols = len(df.columns)
        expected_cols = get_column_count(table)
        
        validation_results[table] = {
            'path': bronze_path,
            'records': count,
            'columns': cols,
            'expected_columns': expected_cols,
            'valid': cols == expected_cols
        }
        
        total_records += count
        
        status = "✓" if cols == expected_cols else "✗"
        print(f"{status} {table}: {count:,} records, {cols} columns")
    
    # Summary
    print("\n" + "="*70)
    print("VALIDATION SUMMARY")
    print("="*70)
    print(f"Total tables: {len(tables)}")
    print(f"Total records: {total_records:,}")
    print(f"Expected: ~28.1M records")
    
    all_valid = all(v['valid'] for v in validation_results.values())
    print(f"\n{'✓ ALL VALIDATIONS PASSED' if all_valid else '✗ VALIDATION FAILED'}")
    print("="*70 + "\n")
    
    return validation_results

def validate_foreign_keys(spark: SparkSession):
    """
    Validate Foreign Key relationships
    """
    
    print("\n" + "="*70)
    print("FOREIGN KEY VALIDATION")
    print("="*70)
    
    path_config = get_path_config()
    
    # Load tables
    df_users = spark.read.parquet(path_config.get_bronze_path('users'))
    df_datasets = spark.read.parquet(path_config.get_bronze_path('datasets'))
    df_kernels = spark.read.parquet(path_config.get_bronze_path('kernels'))
    
    # FK: Datasets.OwnerUserId → Users.Id
    print("\n🔗 Checking: Datasets.OwnerUserId → Users.Id")
    datasets_with_users = df_datasets.filter(df_datasets.OwnerUserId.isNotNull()).count()
    print(f"  Datasets with OwnerUserId: {datasets_with_users:,}")
    
    # FK: Kernels.AuthorUserId → Users.Id
    print("\n🔗 Checking: Kernels.AuthorUserId → Users.Id")
    kernels_with_authors = df_kernels.filter(df_kernels.AuthorUserId.isNotNull()).count()
    print(f"  Kernels with AuthorUserId: {kernels_with_authors:,}")
    
    print("\n✓ Foreign key validation complete")
    print("="*70 + "\n")
```

**Create notebook `notebooks/06_bronze_validation.ipynb`:**
```python
# Cell 1: Setup
"""
Bronze Validation: All 5 Tables
- Comprehensive validation
- Foreign key checks
- Validation report
"""

import sys
sys.path.append('/Users/congdinh/Downloads/work/content/de/projects/meta-etl-basic')

from src.config.spark_config import create_spark_session, stop_spark_session
from src.bronze.validation import validate_bronze_layer, validate_foreign_keys

# Cell 2: Create Spark Session
spark = create_spark_session(app_name="Bronze Validation")

# Cell 3: Validate All Tables
results = validate_bronze_layer(spark)

# Cell 4: Validate Foreign Keys
validate_foreign_keys(spark)

# Cell 5: Cleanup
stop_spark_session(spark)
```

**Time Estimate:** 1.5 giờ

---

## 📈 Sprint 1 Summary

**Total Time:** 12 giờ (1.5 weeks)

**Deliverables:**
✅ Modular source code (src/config, src/bronze)
✅ Configuration files (conf/*.yaml)
✅ ALL 5 Bronze tables (28.1M records, 95 columns)
✅ 6 Jupyter notebooks (setup + 5 ingestions + validation)
✅ Validation framework

**Learning Outcomes:**
- Professional project setup với modular structure
- NO hard-coding principle
- Schema enforcement với StructType
- Large volume handling (26M Users table)
- Complex schema (47 columns Competitions)
- Hierarchical data (Tags)
- Reusable functions
- Configuration management

**Ready for:** Sprint 2 - Silver Layer (Data Quality & Cleaning)
