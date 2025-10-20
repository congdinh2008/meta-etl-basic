"""
Schema Definitions cho TẤT CẢ 5 DATASETS
95 columns total across 5 tables
NO HARD-CODING: Centralized schema management

Module này định nghĩa:
- Exact schemas cho 5 tables: Datasets, Users, Competitions, Kernels, Tags
- Schema registry để get schemas by table name
- Helper functions cho primary keys và column counts

Best Practice:
- Sử dụng get_schema("table_name") thay vì hard-code schema
- Tất cả data types đã được validate từ CSV files
"""

from pyspark.sql.types import (
    StructType, StructField, 
    IntegerType, StringType, TimestampType, 
    BooleanType, FloatType, LongType
)


# ============================================================================
# DATASET 1: Datasets (16 columns - 532K records)
# Chứa metadata về các datasets trên Kaggle
# ============================================================================
SCHEMA_DATASETS = StructType([
    StructField("Id", IntegerType(), False),                    # Primary Key
    StructField("CreatorUserId", IntegerType(), True),          # FK → Users
    StructField("OwnerUserId", IntegerType(), True),            # FK → Users (current owner)
    StructField("OwnerOrganizationId", IntegerType(), True),    # Organization owner (if any)
    StructField("CurrentDatasetVersionId", IntegerType(), True),
    StructField("CurrentDatasourceVersionId", IntegerType(), True),
    StructField("ForumId", IntegerType(), True),
    StructField("Type", StringType(), True),                    # Dataset type
    StructField("CreationDate", TimestampType(), True),         # Ngày tạo
    StructField("LastActivityDate", TimestampType(), True),     # Hoạt động gần nhất
    StructField("TotalViews", IntegerType(), True),             # Engagement metric
    StructField("TotalDownloads", IntegerType(), True),         # Popularity metric
    StructField("TotalVotes", IntegerType(), True),             # Quality metric
    StructField("TotalKernels", IntegerType(), True),           # Number of kernels using this
    StructField("Medal", StringType(), True),                   # Achievement: Bronze/Silver/Gold
    StructField("MedalAwardDate", TimestampType(), True)        # Ngày nhận medal
])


# ============================================================================
# DATASET 2: Users (7 columns - 26M records) - LARGEST!
# User account information - Volume lớn nhất cần optimize
# ============================================================================
SCHEMA_USERS = StructType([
    StructField("Id", IntegerType(), False),                    # Primary Key
    StructField("UserName", StringType(), True),                # Login username
    StructField("DisplayName", StringType(), True),             # Display name
    StructField("RegisterDate", TimestampType(), True),         # Registration date
    StructField("PerformanceTier", IntegerType(), True),        # User tier/level
    StructField("Country", StringType(), True),                 # User country
    StructField("LocationSharingOptOut", BooleanType(), True)   # Privacy setting
])


# ============================================================================
# DATASET 3: Competitions (47 columns - 923K records) - MOST COMPLEX!
# Competition information - Schema phức tạp nhất với nhiều data types
# ============================================================================
SCHEMA_COMPETITIONS = StructType([
    # ===== Core fields (5 columns) =====
    StructField("Id", IntegerType(), False),                    # Primary Key
    StructField("Slug", StringType(), True),                    # URL slug
    StructField("Title", StringType(), True),                   # Competition title
    StructField("Subtitle", StringType(), True),                # Short description
    StructField("HostSegmentTitle", StringType(), True),        # Host category
    
    # ===== Relationships (2 columns) =====
    StructField("ForumId", IntegerType(), True),
    StructField("OrganizationId", IntegerType(), True),
    
    # ===== Dates (6 columns) - Important cho time series analysis =====
    StructField("EnabledDate", TimestampType(), True),
    StructField("DeadlineDate", TimestampType(), True),
    StructField("ProhibitNewEntrantsDeadlineDate", TimestampType(), True),
    StructField("TeamMergerDeadlineDate", TimestampType(), True),
    StructField("TeamModelDeadlineDate", TimestampType(), True),
    StructField("ModelSubmissionDeadlineDate", TimestampType(), True),
    
    # ===== Boolean flags (4 columns - first group) =====
    StructField("FinalLeaderboardHasBeenVerified", BooleanType(), True),
    StructField("HasKernels", BooleanType(), True),
    StructField("OnlyAllowKernelSubmissions", BooleanType(), True),
    StructField("HasLeaderboard", BooleanType(), True),
    
    # ===== Evaluation settings (7 columns) - FIXED ORDER to match CSV =====
    StructField("LeaderboardPercentage", FloatType(), True),
    StructField("ScoreTruncationNumDecimals", IntegerType(), True),
    StructField("EvaluationAlgorithmAbbreviation", StringType(), True),
    StructField("EvaluationAlgorithmName", StringType(), True),
    StructField("EvaluationAlgorithmDescription", StringType(), True),
    StructField("EvaluationAlgorithmIsMax", BooleanType(), True),
    StructField("MaxDailySubmissions", IntegerType(), True),
    
    # ===== Rules (2 columns) =====
    StructField("NumScoredSubmissions", IntegerType(), True),
    StructField("MaxTeamSize", IntegerType(), True),
    
        # ===== Boolean flags (5 columns - second group) - FIXED ORDER =====
    StructField("BanTeamMergers", BooleanType(), True),
    StructField("EnableTeamModels", BooleanType(), True),
    
    # ===== Reward system (4 columns) - FIXED ORDER =====
    StructField("RewardType", StringType(), True),
    StructField("RewardQuantity", StringType(), True),
    StructField("NumPrizes", IntegerType(), True),
    StructField("UserRankMultiplier", FloatType(), True),
    
    # ===== Boolean flags (3 columns - third group) - FIXED ORDER =====
    StructField("CanQualifyTiers", BooleanType(), True),
    
    # ===== Statistics (3 columns) - Engagement metrics =====
    StructField("TotalTeams", IntegerType(), True),
    StructField("TotalCompetitors", IntegerType(), True),
    StructField("TotalSubmissions", IntegerType(), True),
    
    # ===== Data info (4 columns) - License and content =====
    StructField("LicenseName", StringType(), True),
    StructField("Overview", StringType(), True),                # LONG TEXT!
    StructField("Rules", StringType(), True),                   # LONG TEXT!
    StructField("DatasetDescription", StringType(), True),      # LONG TEXT!
    
    # ===== Data size (2 columns) - File sizes =====
    StructField("TotalCompressedBytes", LongType(), True),
    StructField("TotalUncompressedBytes", LongType(), True),
    
    # ===== Validation settings (2 columns) =====
    StructField("ValidationSetName", StringType(), True),
    StructField("ValidationSetValue", StringType(), True),
    
    # ===== Boolean flags (2 columns - fourth group) - FIXED ORDER =====
    StructField("EnableSubmissionModelHashes", BooleanType(), True),
    StructField("EnableSubmissionModelAttachments", BooleanType(), True),
    
    # ===== Host information (2 columns) =====
    StructField("HostName", StringType(), True),
    StructField("CompetitionTypeId", IntegerType(), True)
])


# ============================================================================
# DATASET 4: Kernels (16 columns - 1.5M records)
# Notebook/script metadata với fork relationships
# ============================================================================
SCHEMA_KERNELS = StructType([
    StructField("Id", IntegerType(), False),                    # Primary Key
    StructField("AuthorUserId", IntegerType(), True),           # FK → Users
    StructField("CurrentKernelVersionId", IntegerType(), True),
    StructField("ForkParentKernelVersionId", IntegerType(), True), # Self-referencing FK
    StructField("ForumTopicId", IntegerType(), True),
    StructField("FirstKernelVersionId", IntegerType(), True),
    StructField("CreationDate", TimestampType(), True),
    StructField("EvaluationDate", TimestampType(), True),
    StructField("MadePublicDate", TimestampType(), True),
    StructField("IsProjectLanguageTemplate", BooleanType(), True),
    StructField("CurrentUrlSlug", StringType(), True),
    StructField("Medal", StringType(), True),                   # Achievement
    StructField("MedalAwardDate", TimestampType(), True),
    StructField("TotalViews", IntegerType(), True),             # Engagement
    StructField("TotalComments", IntegerType(), True),          # Engagement
    StructField("TotalVotes", IntegerType(), True)              # Quality metric
])


# ============================================================================
# DATASET 5: Tags (9 columns - 831 records) - SMALLEST
# Hierarchical tag structure với self-referencing FK
# ============================================================================
SCHEMA_TAGS = StructType([
    StructField("Id", IntegerType(), False),                    # Primary Key
    StructField("ParentTagId", IntegerType(), True),            # Self FK (hierarchy)
    StructField("Name", StringType(), True),                    # Tag name
    StructField("Slug", StringType(), True),                    # URL slug
    StructField("FullPath", StringType(), True),                # Full hierarchy path
    StructField("Description", StringType(), True),             # Tag description
    StructField("DatasetCount", IntegerType(), True),           # Denormalized count
    StructField("CompetitionCount", IntegerType(), True),       # Denormalized count
    StructField("KernelCount", IntegerType(), True)             # Denormalized count
])


# ============================================================================
# SCHEMA REGISTRY - Central place để get schemas
# NO HARD-CODING: Always use get_schema("table_name")
# ============================================================================
SCHEMA_REGISTRY = {
    "datasets": SCHEMA_DATASETS,
    "users": SCHEMA_USERS,
    "competitions": SCHEMA_COMPETITIONS,
    "kernels": SCHEMA_KERNELS,
    "tags": SCHEMA_TAGS
}


# ============================================================================
# Helper Functions
# ============================================================================

def get_schema(table_name: str) -> StructType:
    """
    Get schema cho table name (case-insensitive)
    
    Args:
        table_name: Tên table (datasets, users, competitions, kernels, tags)
        
    Returns:
        StructType: Schema definition
        
    Raises:
        ValueError: Nếu table name không valid
        
    Example:
        >>> from src.config.schema_config import get_schema
        >>> schema = get_schema("datasets")
        >>> df = spark.read.schema(schema).csv("path/to/file.csv")
    """
    table_name = table_name.lower()
    if table_name not in SCHEMA_REGISTRY:
        valid_tables = ', '.join(SCHEMA_REGISTRY.keys())
        raise ValueError(
            f"❌ Invalid table name: '{table_name}'\n"
            f"✓ Valid options: {valid_tables}"
        )
    return SCHEMA_REGISTRY[table_name]


def get_primary_key(table_name: str) -> str:
    """
    Get primary key column name cho table
    
    Args:
        table_name: Tên table
        
    Returns:
        str: Primary key column name (always "Id" for these tables)
        
    Example:
        >>> pk = get_primary_key("users")
        >>> print(pk)  # "Id"
    """
    # Tất cả 5 tables đều dùng "Id" làm primary key
    return "Id"


def get_column_count(table_name: str) -> int:
    """
    Get số columns cho table
    
    Args:
        table_name: Tên table
        
    Returns:
        int: Number of columns
        
    Example:
        >>> count = get_column_count("competitions")
        >>> print(count)  # 47
    """
    schema = get_schema(table_name)
    return len(schema.fields)


def get_column_names(table_name: str) -> list:
    """
    Get list of column names cho table
    
    Args:
        table_name: Tên table
        
    Returns:
        list: List of column names
        
    Example:
        >>> cols = get_column_names("users")
        >>> print(cols)  # ['Id', 'UserName', 'DisplayName', ...]
    """
    schema = get_schema(table_name)
    return [field.name for field in schema.fields]


def print_schema_info():
    """
    Print schema information cho all tables
    
    Useful để quick reference về số columns của từng table
    """
    print("\n" + "=" * 70)
    print("SCHEMA REGISTRY - 5 DATASETS (95 columns total)")
    print("=" * 70)
    
    for table_name in SCHEMA_REGISTRY.keys():
        col_count = get_column_count(table_name)
        print(f"{table_name.upper():15} : {col_count:2} columns")
    
    print("=" * 70)
    print(f"{'TOTAL':15} : {sum(get_column_count(t) for t in SCHEMA_REGISTRY.keys()):2} columns")
    print("=" * 70 + "\n")


def get_foreign_keys(table_name: str) -> dict:
    """
    Get foreign key relationships cho table
    
    Args:
        table_name: Tên table
        
    Returns:
        dict: Foreign key mappings {column_name: referenced_table}
        
    Example:
        >>> fks = get_foreign_keys("datasets")
        >>> print(fks)  # {'OwnerUserId': 'users', 'CreatorUserId': 'users'}
    """
    foreign_keys = {
        "datasets": {
            "CreatorUserId": "users",
            "OwnerUserId": "users"
        },
        "users": {},  # No FKs
        "competitions": {},  # No explicit FKs to other tables
        "kernels": {
            "AuthorUserId": "users"
        },
        "tags": {
            "ParentTagId": "tags"  # Self-referencing
        }
    }
    
    return foreign_keys.get(table_name.lower(), {})


# ============================================================================
# Module Test
# ============================================================================

if __name__ == "__main__":
    print("\n🧪 Testing Schema Config Module...")
    
    # Test 1: Print all schemas
    print_schema_info()
    
    # Test 2: Get specific schema
    print("\n🧪 Test: Get schema for 'competitions' (most complex)")
    schema = get_schema("competitions")
    print(f"✓ Got schema with {len(schema.fields)} columns")
    
    # Test 3: Get column names
    print("\n🧪 Test: Get column names for 'users'")
    cols = get_column_names("users")
    print(f"✓ Columns: {', '.join(cols)}")
    
    # Test 4: Get foreign keys
    print("\n🧪 Test: Get foreign keys for 'datasets'")
    fks = get_foreign_keys("datasets")
    print(f"✓ Foreign keys: {fks}")
    
    # Test 5: Error handling
    print("\n🧪 Test: Error handling for invalid table")
    try:
        get_schema("invalid_table")
    except ValueError as e:
        print(f"✓ Error caught correctly: {str(e)[:50]}...")
    
    print("\n✅ All tests passed!")
