# 🚀 Sprint 1: BASIC Level - Foundation & Bronze Layer (All 5 Tables)

## Sprint Goal
Xây dựng foundation với optimized Spark config và ingest TẤT CẢ 5 datasets vào Bronze layer. Học cách setup environment professionally và hiểu schema của 95 columns across 5 tables.

**Difficulty:** ⭐ BASIC  
**Duration:** Week 1 (5-7 days)  
**Learning Focus:** Setup, Configuration, Bronze ingestion pattern  

---

## 📖 User Stories - Sprint 1

### 🎯 US-101: Professional Environment Setup (BASIC)
**Role:** Là một Data Engineer beginner  
**Goal:** Tôi cần setup môi trường professional với modular structure và config files

**Acceptance Criteria:**
- [ ] Python 3.11+ installed và verified
- [ ] PySpark 3.4+ với dependencies
- [ ] Folder structure theo Medallion Architecture
- [ ] `src/config/spark_config.py` created với optimized settings
- [ ] `src/config/schema_config.py` created với ALL 5 schemas
- [ ] `src/config/path_config.py` created (NO hard-coding)
- [ ] `conf/*.yaml` files created
- [ ] Test Spark session successful

**Technical Tasks:**

1. **Setup conda environment:**
```bash
conda create -n meta-etl python=3.11 -y
conda activate meta-etl
conda install pyspark=3.4 pandas jupyter pyyaml -y
pip install python-dotenv
```

2. **Create modular structure:**
```bash
# Tạo folder structure
mkdir -p src/{config,bronze,silver,gold,utils}
mkdir -p conf notebooks tests docs
mkdir -p data/meta/{raw,bronze,silver,gold}

# Tạo __init__.py files
touch src/__init__.py
touch src/{config,bronze,silver,gold,utils}/__init__.py
```

3. **Create `src/config/spark_config.py`:**
```python
"""
Spark Session Configuration Factory
Hardware: 8 CPU cores, 32GB RAM
NO HARD-CODING: All settings configurable
"""

from pyspark.sql import SparkSession
from datetime import datetime
import yaml

def load_spark_config(config_path="conf/spark_config.yaml"):
    """
    Load Spark configuration từ YAML file
    
    Args:
        config_path: Path to YAML config file
        
    Returns:
        dict: Spark configuration
    """
    with open(config_path, 'r') as f:
        config = yaml.safe_load(f)
    return config['spark']

def create_spark_session(app_name="Meta ETL", config_path=None):
    """
    Factory function để tạo optimized Spark session
    
    Hardware allocation (8 CPU, 32GB RAM):
    - Spark: 7 cores (local[7])
    - Driver: 8GB memory
    - Executor: 12GB memory
    - Shuffle partitions: 28 (4x cores)
    
    Args:
        app_name: Application name
        config_path: Path to config file (optional)
        
    Returns:
        SparkSession: Configured Spark session
    """
    
    # Load config nếu provided, else use defaults
    if config_path:
        config = load_spark_config(config_path)
        master = config.get('master', 'local[7]')
        driver_memory = config.get('driver_memory', '8g')
        executor_memory = config.get('executor_memory', '12g')
        shuffle_partitions = config.get('shuffle_partitions', 28)
    else:
        # Default optimized settings
        master = 'local[7]'
        driver_memory = '8g'
        executor_memory = '12g'
        shuffle_partitions = 28
    
    # Build Spark session với comprehensive config
    builder = SparkSession.builder \
        .appName(f"{app_name} - Medallion") \
        .master(master) \
        .config("spark.driver.memory", driver_memory) \
        .config("spark.executor.memory", executor_memory) \
        .config("spark.driver.maxResultSize", "4g") \
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions)) \
        .config("spark.default.parallelism", str(shuffle_partitions)) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128MB") \
        .config("spark.sql.autoBroadcastJoinThreshold", "10485760") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
        .config("spark.memory.fraction", "0.8") \
        .config("spark.memory.storageFraction", "0.3") \
        .config("spark.sql.session.timeZone", "UTC")
    
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    
    print("="*70)
    print("✓ Spark Session Created Successfully")
    print("="*70)
    print(f"App Name: {app_name}")
    print(f"Spark Version: {spark.version}")
    print(f"Master: {master}")
    print(f"Driver Memory: {driver_memory}")
    print(f"Executor Memory: {executor_memory}")
    print(f"Shuffle Partitions: {shuffle_partitions}")
    print(f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("="*70)
    
    return spark

def stop_spark_session(spark):
    """
    Stop Spark session và release resources
    
    Args:
        spark: SparkSession instance
    """
    if spark:
        spark.stop()
        print("✓ Spark session stopped - Resources released")
```

4. **Create `src/config/schema_config.py`:**
```python
"""
Schema Definitions cho TẤT CẢ 5 DATASETS
95 columns total across 5 tables
NO HARD-CODING: Centralized schema management
"""

from pyspark.sql.types import (
    StructType, StructField, 
    IntegerType, StringType, TimestampType, 
    BooleanType, FloatType, LongType
)

# ============================================================================
# DATASET 1: Datasets (16 columns - 532K records)
# ============================================================================
SCHEMA_DATASETS = StructType([
    StructField("Id", IntegerType(), False),                    # Primary Key
    StructField("CreatorUserId", IntegerType(), True),          # FK → Users
    StructField("OwnerUserId", IntegerType(), True),            # FK → Users
    StructField("OwnerOrganizationId", IntegerType(), True),
    StructField("CurrentDatasetVersionId", IntegerType(), True),
    StructField("CurrentDatasourceVersionId", IntegerType(), True),
    StructField("ForumId", IntegerType(), True),
    StructField("Type", StringType(), True),
    StructField("CreationDate", TimestampType(), True),
    StructField("LastActivityDate", TimestampType(), True),
    StructField("TotalViews", IntegerType(), True),
    StructField("TotalDownloads", IntegerType(), True),
    StructField("TotalVotes", IntegerType(), True),
    StructField("TotalKernels", IntegerType(), True),
    StructField("Medal", StringType(), True),
    StructField("MedalAwardDate", TimestampType(), True)
])

# ============================================================================
# DATASET 2: Users (7 columns - 26M records) - LARGEST!
# ============================================================================
SCHEMA_USERS = StructType([
    StructField("Id", IntegerType(), False),                    # Primary Key
    StructField("UserName", StringType(), True),
    StructField("DisplayName", StringType(), True),
    StructField("RegisterDate", TimestampType(), True),
    StructField("PerformanceTier", IntegerType(), True),
    StructField("Country", StringType(), True),
    StructField("LocationSharingOptOut", BooleanType(), True)
])

# ============================================================================
# DATASET 3: Competitions (47 columns - 923K records) - MOST COMPLEX!
# ============================================================================
SCHEMA_COMPETITIONS = StructType([
    # Core fields (5)
    StructField("Id", IntegerType(), False),
    StructField("Slug", StringType(), True),
    StructField("Title", StringType(), True),
    StructField("Subtitle", StringType(), True),
    StructField("HostSegmentTitle", StringType(), True),
    
    # Relationships (2)
    StructField("ForumId", IntegerType(), True),
    StructField("OrganizationId", IntegerType(), True),
    
    # Dates (6)
    StructField("EnabledDate", TimestampType(), True),
    StructField("DeadlineDate", TimestampType(), True),
    StructField("ProhibitNewEntrantsDeadlineDate", TimestampType(), True),
    StructField("TeamMergerDeadlineDate", TimestampType(), True),
    StructField("TeamModelDeadlineDate", TimestampType(), True),
    StructField("ModelSubmissionDeadlineDate", TimestampType(), True),
    
    # Boolean flags (9)
    StructField("FinalLeaderboardHasBeenVerified", BooleanType(), True),
    StructField("HasKernels", BooleanType(), True),
    StructField("OnlyAllowKernelSubmissions", BooleanType(), True),
    StructField("HasLeaderboard", BooleanType(), True),
    StructField("BanTeamMergers", BooleanType(), True),
    StructField("EnableTeamModels", BooleanType(), True),
    StructField("CanQualifyTiers", BooleanType(), True),
    StructField("EnableSubmissionModelHashes", BooleanType(), True),
    StructField("EnableSubmissionModelAttachments", BooleanType(), True),
    
    # Evaluation (7)
    StructField("LeaderboardPercentage", FloatType(), True),
    StructField("ScoreTruncationNumDecimals", IntegerType(), True),
    StructField("EvaluationAlgorithmAbbreviation", StringType(), True),
    StructField("EvaluationAlgorithmName", StringType(), True),
    StructField("EvaluationAlgorithmDescription", StringType(), True),
    StructField("EvaluationAlgorithmIsMax", BooleanType(), True),
    StructField("MaxDailySubmissions", IntegerType(), True),
    
    # Rules (3)
    StructField("NumScoredSubmissions", IntegerType(), True),
    StructField("MaxTeamSize", IntegerType(), True),
    
    # Rewards (4)
    StructField("RewardType", StringType(), True),
    StructField("RewardQuantity", FloatType(), True),
    StructField("NumPrizes", IntegerType(), True),
    StructField("UserRankMultiplier", FloatType(), True),
    
    # Statistics (3)
    StructField("TotalTeams", IntegerType(), True),
    StructField("TotalCompetitors", IntegerType(), True),
    StructField("TotalSubmissions", IntegerType(), True),
    
    # Data info (8)
    StructField("LicenseName", StringType(), True),
    StructField("Overview", StringType(), True),                # Long text!
    StructField("Rules", StringType(), True),                   # Long text!
    StructField("DatasetDescription", StringType(), True),      # Long text!
    StructField("TotalCompressedBytes", LongType(), True),
    StructField("TotalUncompressedBytes", LongType(), True),
    StructField("ValidationSetName", StringType(), True),
    StructField("ValidationSetValue", StringType(), True),
    
    # Host (2)
    StructField("HostName", StringType(), True),
    StructField("CompetitionTypeId", IntegerType(), True)
])

# ============================================================================
# DATASET 4: Kernels (16 columns - 1.5M records)
# ============================================================================
SCHEMA_KERNELS = StructType([
    StructField("Id", IntegerType(), False),                    # Primary Key
    StructField("AuthorUserId", IntegerType(), True),           # FK → Users
    StructField("CurrentKernelVersionId", IntegerType(), True),
    StructField("ForkParentKernelVersionId", IntegerType(), True),
    StructField("ForumTopicId", IntegerType(), True),
    StructField("FirstKernelVersionId", IntegerType(), True),
    StructField("CreationDate", TimestampType(), True),
    StructField("EvaluationDate", TimestampType(), True),
    StructField("MadePublicDate", TimestampType(), True),
    StructField("IsProjectLanguageTemplate", BooleanType(), True),
    StructField("CurrentUrlSlug", StringType(), True),
    StructField("Medal", StringType(), True),
    StructField("MedalAwardDate", TimestampType(), True),
    StructField("TotalViews", IntegerType(), True),
    StructField("TotalComments", IntegerType(), True),
    StructField("TotalVotes", IntegerType(), True)
])

# ============================================================================
# DATASET 5: Tags (9 columns - 831 records) - SMALLEST
# ============================================================================
SCHEMA_TAGS = StructType([
    StructField("Id", IntegerType(), False),                    # Primary Key
    StructField("ParentTagId", IntegerType(), True),            # Self FK
    StructField("Name", StringType(), True),
    StructField("Slug", StringType(), True),
    StructField("FullPath", StringType(), True),
    StructField("Description", StringType(), True),
    StructField("DatasetCount", IntegerType(), True),           # Denormalized
    StructField("CompetitionCount", IntegerType(), True),       # Denormalized
    StructField("KernelCount", IntegerType(), True)             # Denormalized
])

# ============================================================================
# SCHEMA REGISTRY - Central place để get schemas
# ============================================================================
SCHEMA_REGISTRY = {
    "datasets": SCHEMA_DATASETS,
    "users": SCHEMA_USERS,
    "competitions": SCHEMA_COMPETITIONS,
    "kernels": SCHEMA_KERNELS,
    "tags": SCHEMA_TAGS
}

def get_schema(table_name):
    """
    Get schema cho table name
    
    Args:
        table_name: Tên table (datasets, users, competitions, kernels, tags)
        
    Returns:
        StructType: Schema definition
        
    Raises:
        ValueError: Nếu table name không valid
    """
    table_name = table_name.lower()
    if table_name not in SCHEMA_REGISTRY:
        valid_tables = ', '.join(SCHEMA_REGISTRY.keys())
        raise ValueError(
            f"Invalid table name: {table_name}. "
            f"Valid options: {valid_tables}"
        )
    return SCHEMA_REGISTRY[table_name]

def get_primary_key(table_name):
    """
    Get primary key column name cho table
    
    Args:
        table_name: Tên table
        
    Returns:
        str: Primary key column name (always "Id" for these tables)
    """
    return "Id"  # All tables use Id as PK

def get_column_count(table_name):
    """
    Get số columns cho table
    
    Args:
        table_name: Tên table
        
    Returns:
        int: Number of columns
    """
    schema = get_schema(table_name)
    return len(schema.fields)

def print_schema_info():
    """
    Print schema information cho all tables
    """
    print("\n" + "="*70)
    print("SCHEMA REGISTRY - 5 DATASETS (95 columns total)")
    print("="*70)
    
    for table_name in SCHEMA_REGISTRY.keys():
        col_count = get_column_count(table_name)
        print(f"{table_name.upper():15} : {col_count:2} columns")
    
    print("="*70 + "\n")
```

5. **Create `src/config/path_config.py`:**
```python
"""
Path Configuration Management
NO HARD-CODING: All paths configurable
"""

import os
from pathlib import Path
import yaml

class PathConfig:
    """
    Central path management - NO HARD-CODING!
    """
    
    def __init__(self, config_path="conf/paths.yaml"):
        """
        Initialize path config từ YAML file
        
        Args:
            config_path: Path to YAML config file
        """
        self.project_root = Path(__file__).parent.parent.parent
        
        # Load config nếu exists
        config_file = self.project_root / config_path
        if config_file.exists():
            with open(config_file, 'r') as f:
                config = yaml.safe_load(f)
                self._paths = config.get('paths', {})
        else:
            # Default paths
            self._paths = self._get_default_paths()
    
    def _get_default_paths(self):
        """Get default path configuration"""
        return {
            'raw': 'data/meta/raw',
            'bronze': 'data/meta/bronze',
            'silver': 'data/meta/silver',
            'gold': 'data/meta/gold'
        }
    
    def get_raw_path(self, table_name=None):
        """Get path to raw CSV file"""
        base = self.project_root / self._paths['raw']
        if table_name:
            return str(base / f"{table_name.capitalize()}.csv")
        return str(base)
    
    def get_bronze_path(self, table_name):
        """Get path to bronze parquet"""
        base = self.project_root / self._paths['bronze']
        return str(base / table_name.lower())
    
    def get_silver_path(self, table_name):
        """Get path to silver parquet"""
        base = self.project_root / self._paths['silver']
        return str(base / f"{table_name.lower()}_cleaned")
    
    def get_gold_path(self, table_name):
        """Get path to gold parquet"""
        base = self.project_root / self._paths['gold']
        return str(base / table_name.lower())

# Singleton instance
_path_config = None

def get_path_config():
    """Get or create PathConfig singleton"""
    global _path_config
    if _path_config is None:
        _path_config = PathConfig()
    return _path_config
```

6. **Create `conf/spark_config.yaml`:**
```yaml
# Spark Configuration - Hardware: 8 CPU, 32GB RAM
spark:
  master: "local[7]"              # 7 cores cho Spark
  driver_memory: "8g"             # Driver memory
  executor_memory: "12g"          # Executor memory
  shuffle_partitions: 28          # 4x cores
  
  # Advanced settings
  adaptive_execution: true
  broadcast_threshold: 10485760   # 10MB
  compression: "snappy"
```

7. **Create `conf/paths.yaml`:**
```yaml
# Path Configuration - NO hard-coding
paths:
  raw: "data/meta/raw"
  bronze: "data/meta/bronze"
  silver: "data/meta/silver"
  gold: "data/meta/gold"

# Table names
tables:
  - datasets
  - users
  - competitions
  - kernels
  - tags
```

**Time Estimate:** 3 giờ

---

**Continue với US-102 trong file tiếp theo...**
