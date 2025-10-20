# 📋 UPDATED Planning: Meta ETL Basic Project - Complete 5 Datasets

## 📌 Tổng quan dự án

**Mục tiêu:** Xây dựng pipeline ETL chuyên nghiệp xử lý **TẤT CẢ 5 Meta Kaggle datasets** (Datasets, Users, Competitions, Kernels, Tags) sử dụng PySpark với **Medallion Architecture**. Project được thiết kế như một **training program** với progression từ **Basic → Intermediate → Advanced**.

**Thời gian ước tính:** 4 Sprints (khoảng 4-5 tuần) - Extended cho 5 datasets

**Công nghệ chính:** Python 3.11+, PySpark 3.4+, Pandas, Jupyter Notebook, Parquet

**Hardware:** Local machine với 8 CPU cores và 32GB RAM

**Architecture Pattern:** Medallion Architecture (Bronze → Silver → Gold)

**Training Approach:** Progressive learning path
- **Basic (Sprint 1):** Setup, Bronze layer, schema validation
- **Intermediate (Sprint 2-3):** Silver layer, data quality, transformations
- **Advanced (Sprint 4):** Gold layer, complex joins, advanced KPIs

**Code Organization Principles:**
- ✅ **NO HARD-CODING:** All configs externalized
- ✅ **Reusable Components:** Python modules for common operations
- ✅ **DRY Principle:** Don't Repeat Yourself - create functions
- ✅ **Modular Design:** Separate concerns (ingestion, validation, transformation)
- ✅ **Configuration-Driven:** YAML/JSON configs for flexibility

---

## 📊 Dataset Overview - Complete Meta Kaggle (5 Tables)

### 🎯 Datasets Sử Dụng (ALL 5 TABLES - 28.1M Records)

| # | Dataset | Records | Columns | Size | Primary Key | Description |
|---|---------|---------|---------|------|-------------|-------------|
| 1 | **Users** | 26,064,546 | 7 | Largest | Id | User accounts và profiles |
| 2 | **Kernels** | 1,578,447 | 16 | Large | Id | Notebooks/Scripts (code submissions) |
| 3 | **Competitions** | 923,438 | 47 | Complex | Id | Competition details (47 columns!) |
| 4 | **Datasets** | 532,341 | 16 | Medium | Id | Dataset information và metadata |
| 5 | **Tags** | 831 | 9 | Small | Id | Tag taxonomy và counts |

**Total Records:** ~28,099,603 records  
**Total Columns:** 95 columns across 5 tables  
**Complexity:** High (multi-table joins, large volumes, complex schema)

---

### 📋 Schema Definitions - EXACT COLUMNS (No Hard-Coding!)

#### 1️⃣ Datasets.csv (16 columns - 532K records)
```python
# Purpose: Kaggle datasets information và metadata
# Primary Key: Id
# Foreign Keys: OwnerUserId → Users.Id, CreatorUserId → Users.Id

SCHEMA_DATASETS = {
    "Id": "INT",                            # Primary Key - NOT NULL
    "CreatorUserId": "INT",                 # FK → Users.Id
    "OwnerUserId": "INT",                   # FK → Users.Id (current owner)
    "OwnerOrganizationId": "INT",           # Organization owner (nullable)
    "CurrentDatasetVersionId": "INT",       # Version tracking
    "CurrentDatasourceVersionId": "INT",    # Datasource version
    "ForumId": "INT",                       # Discussion forum ID
    "Type": "STRING",                       # Dataset type
    "CreationDate": "TIMESTAMP",            # When created
    "LastActivityDate": "TIMESTAMP",        # Last activity
    "TotalViews": "INT",                    # Engagement metrics
    "TotalDownloads": "INT",                # Download count
    "TotalVotes": "INT",                    # Community votes
    "TotalKernels": "INT",                  # Kernels using this dataset
    "Medal": "STRING",                      # Gold/Silver/Bronze/None
    "MedalAwardDate": "TIMESTAMP"           # Medal award date
}
# Total: 16 columns
```

#### 2️⃣ Users.csv (7 columns - 26M records) 
```python
# Purpose: User accounts, profiles, và basic info
# Primary Key: Id
# Note: LARGEST TABLE - 26 million users!

SCHEMA_USERS = {
    "Id": "INT",                        # Primary Key - NOT NULL
    "UserName": "STRING",               # Unique username
    "DisplayName": "STRING",            # Display name (can differ from username)
    "RegisterDate": "TIMESTAMP",        # Registration date
    "PerformanceTier": "INT",           # User tier/level
    "Country": "STRING",                # User country
    "LocationSharingOptOut": "BOOLEAN"  # Privacy setting
}
# Total: 7 columns
# Note: Simple schema but huge volume - optimize joins!
```

#### 3️⃣ Competitions.csv (47 columns - 923K records) ⚠️ COMPLEX!
```python
# Purpose: Competition details (MOST COMPLEX SCHEMA - 47 columns!)
# Primary Key: Id
# Note: Many boolean flags, datetime fields, text fields

SCHEMA_COMPETITIONS = {
    # Core identification
    "Id": "INT",                                        # Primary Key
    "Slug": "STRING",                                   # URL-friendly name
    "Title": "STRING",                                  # Competition title
    "Subtitle": "STRING",                               # Subtitle
    "HostSegmentTitle": "STRING",                       # Host category
    
    # Relationships
    "ForumId": "INT",                                   # Discussion forum
    "OrganizationId": "INT",                            # Hosting organization
    
    # Dates/Deadlines (10 date fields!)
    "EnabledDate": "TIMESTAMP",                         # Competition start
    "DeadlineDate": "TIMESTAMP",                        # Final deadline
    "ProhibitNewEntrantsDeadlineDate": "TIMESTAMP",     # Entry cutoff
    "TeamMergerDeadlineDate": "TIMESTAMP",              # Team merge deadline
    "TeamModelDeadlineDate": "TIMESTAMP",               # Team model deadline
    "ModelSubmissionDeadlineDate": "TIMESTAMP",         # Submission deadline
    
    # Configuration flags (15+ boolean fields)
    "FinalLeaderboardHasBeenVerified": "BOOLEAN",
    "HasKernels": "BOOLEAN",
    "OnlyAllowKernelSubmissions": "BOOLEAN",
    "HasLeaderboard": "BOOLEAN",
    "BanTeamMergers": "BOOLEAN",
    "EnableTeamModels": "BOOLEAN",
    "CanQualifyTiers": "BOOLEAN",
    "EnableSubmissionModelHashes": "BOOLEAN",
    "EnableSubmissionModelAttachments": "BOOLEAN",
    
    # Evaluation settings
    "LeaderboardPercentage": "FLOAT",
    "ScoreTruncationNumDecimals": "INT",
    "EvaluationAlgorithmAbbreviation": "STRING",
    "EvaluationAlgorithmName": "STRING",
    "EvaluationAlgorithmDescription": "STRING",
    "EvaluationAlgorithmIsMax": "BOOLEAN",
    
    # Submission rules
    "MaxDailySubmissions": "INT",
    "NumScoredSubmissions": "INT",
    "MaxTeamSize": "INT",
    
    # Rewards
    "RewardType": "STRING",
    "RewardQuantity": "FLOAT",
    "NumPrizes": "INT",
    "UserRankMultiplier": "FLOAT",
    
    # Statistics
    "TotalTeams": "INT",
    "TotalCompetitors": "INT",
    "TotalSubmissions": "INT",
    
    # Data information
    "LicenseName": "STRING",
    "TotalCompressedBytes": "LONG",
    "TotalUncompressedBytes": "LONG",
    "ValidationSetName": "STRING",
    "ValidationSetValue": "STRING",
    
    # Long text fields (may cause issues!)
    "Overview": "STRING",                               # Long HTML text
    "Rules": "STRING",                                  # Long HTML text
    "DatasetDescription": "STRING",                     # Long HTML text
    
    # Host info
    "HostName": "STRING",
    "CompetitionTypeId": "INT"
}
# Total: 47 columns
# Warning: Complex schema, nhiều nulls, text fields lớn
```

#### 4️⃣ Kernels.csv (16 columns - 1.5M records)
```python
# Purpose: Kaggle notebooks/scripts (code submissions)
# Primary Key: Id
# Foreign Keys: AuthorUserId → Users.Id

SCHEMA_KERNELS = {
    "Id": "INT",                            # Primary Key
    "AuthorUserId": "INT",                  # FK → Users.Id
    "CurrentKernelVersionId": "INT",        # Current version
    "ForkParentKernelVersionId": "INT",     # Parent if forked
    "ForumTopicId": "INT",                  # Discussion topic
    "FirstKernelVersionId": "INT",          # Original version
    
    # Dates
    "CreationDate": "TIMESTAMP",            # Created date
    "EvaluationDate": "TIMESTAMP",          # Evaluated date
    "MadePublicDate": "TIMESTAMP",          # Published date
    
    # Metadata
    "IsProjectLanguageTemplate": "BOOLEAN", # Is template?
    "CurrentUrlSlug": "STRING",             # URL slug
    "Medal": "STRING",                      # Achievement medal
    "MedalAwardDate": "TIMESTAMP",          # Medal date
    
    # Engagement metrics
    "TotalViews": "INT",
    "TotalComments": "INT",
    "TotalVotes": "INT"
}
# Total: 16 columns
```

#### 5️⃣ Tags.csv (9 columns - 831 records)
```python
# Purpose: Tag taxonomy và hierarchical structure
# Primary Key: Id
# Self-referencing: ParentTagId → Tags.Id

SCHEMA_TAGS = {
    "Id": "INT",                    # Primary Key
    "ParentTagId": "INT",           # Self FK → Tags.Id (hierarchical)
    "Name": "STRING",               # Tag name
    "Slug": "STRING",               # URL-friendly slug
    "FullPath": "STRING",           # Full hierarchical path
    "Description": "STRING",        # Tag description
    
    # Usage counts (denormalized for performance)
    "DatasetCount": "INT",          # Datasets with this tag
    "CompetitionCount": "INT",      # Competitions with this tag
    "KernelCount": "INT"            # Kernels with this tag
}
# Total: 9 columns
# Note: Smallest table, hierarchical structure
```

---

### 🔗 Entity Relationships

```
┌─────────────────────────────────────────────────────────────┐
│                  ENTITY RELATIONSHIP DIAGRAM                 │
└─────────────────────────────────────────────────────────────┘

                    Users (26M records) ⭐ CENTRAL
                          │
        ┌─────────────────┼─────────────────┐
        │                 │                 │
        ↓                 ↓                 ↓
   Datasets (532K)   Kernels (1.5M)   (Other entities)
   - OwnerUserId     - AuthorUserId
   - CreatorUserId
        │
        ↓
   Tags (831) ← Tag mappings (to analyze)

   Organizations
        ├→ Datasets.OwnerOrganizationId
        └→ Competitions.OrganizationId

   Hierarchical:
   Tags.ParentTagId → Tags.Id (self-referencing tree)

   Cross-references:
   - Datasets.ForumId ← Forums
   - Competitions.ForumId ← Forums
   - Kernels.ForumTopicId ← Forum Topics
```

**Key Join Paths:**
1. `Users` ↔ `Datasets`: Users.Id = Datasets.OwnerUserId
2. `Users` ↔ `Kernels`: Users.Id = Kernels.AuthorUserId
3. `Tags` ↔ `Datasets/Competitions/Kernels`: Via tag mappings (needs analysis)
4. `Tags` ↔ `Tags`: Tags.Id = Tags.ParentTagId (self-join for hierarchy)

---

## 🏗️ Updated Medallion Architecture (5 Datasets Complete)

```
┌─────────────────────────────────────────────────────────────┐
│         MEDALLION ARCHITECTURE - 5 DATASETS COMPLETE         │
│                   28.1 Million Records Total                 │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────┐ │
│  │   BRONZE     │ -> │   SILVER     │ -> │     GOLD     │ │
│  │  Raw Layer   │    │ Clean Layer  │    │  Curated     │ │
│  └──────────────┘    └──────────────┘    └──────────────┘ │
│                                                              │
│  CSV → Parquet       Data Quality        Business KPIs     │
│  Schema Valid        Dedup + Clean       Enriched Views    │
│  Partitioned         Validated           Analytics Ready   │
│                                                              │
│  5 Raw Tables:       5 Clean Tables:     15+ Curated:      │
│  ├─ datasets         ├─ datasets         ├─ datasets_360   │
│  ├─ users            ├─ users            ├─ users_360      │
│  ├─ competitions     ├─ competitions     ├─ kernels_360    │
│  ├─ kernels          ├─ kernels          ├─ tags_hierarchy │
│  └─ tags             └─ tags             ├─ kpi_*          │
│                                          └─ metrics_*       │
│                                                              │
└─────────────────────────────────────────────────────────────┘
```

---

## 📁 Updated Project Structure - Modular & Reusable

```
meta-etl-basic/
├── data/
│   └── meta/
│       ├── raw/                          # Source CSV files
│       │   ├── Datasets.csv              (532K records, 16 cols)
│       │   ├── Users.csv                 (26M records, 7 cols)
│       │   ├── Competitions.csv          (923K records, 47 cols)
│       │   ├── Kernels.csv               (1.5M records, 16 cols)
│       │   └── Tags.csv                  (831 records, 9 cols)
│       │
│       ├── bronze/                       # 🥉 Raw Parquet
│       │   ├── datasets/ingestion_date=YYYY-MM-DD/
│       │   ├── users/ingestion_date=YYYY-MM-DD/
│       │   ├── competitions/ingestion_date=YYYY-MM-DD/
│       │   ├── kernels/ingestion_date=YYYY-MM-DD/
│       │   └── tags/ingestion_date=YYYY-MM-DD/
│       │
│       ├── silver/                       # 🥈 Cleaned
│       │   ├── datasets_cleaned/
│       │   ├── users_cleaned/
│       │   ├── competitions_cleaned/
│       │   ├── kernels_cleaned/
│       │   └── tags_cleaned/
│       │
│       └── gold/                         # 🥇 Curated
│           ├── datasets_enriched/
│           ├── users_360_view/
│           ├── kernels_enriched/
│           ├── tags_hierarchy/
│           ├── kpi_datasets_per_user/
│           ├── kpi_kernels_per_user/
│           ├── kpi_competitions_stats/
│           ├── kpi_top_tags/
│           └── metrics_engagement/
│
├── src/                                  # 🔧 Reusable Python Modules
│   ├── __init__.py
│   │
│   ├── config/                           # Configuration management
│   │   ├── __init__.py
│   │   ├── spark_config.py              # Spark session factory
│   │   ├── schema_config.py             # Schema definitions (ALL 5 tables)
│   │   └── path_config.py               # Path management (NO hard-coding)
│   │
│   ├── bronze/                           # Bronze layer operations
│   │   ├── __init__.py
│   │   ├── ingestion.py                 # Generic CSV → Parquet ingestion
│   │   └── validation.py                # Schema validation utilities
│   │
│   ├── silver/                           # Silver layer operations
│   │   ├── __init__.py
│   │   ├── cleaning.py                  # Data cleaning functions
│   │   ├── deduplication.py             # Dedup logic
│   │   ├── validation.py                # Quality checks
│   │   └── transformation.py            # Common transformations
│   │
│   ├── gold/                             # Gold layer operations
│   │   ├── __init__.py
│   │   ├── enrichment.py                # Data enrichment (joins)
│   │   ├── kpi_builders.py              # KPI generation
│   │   └── aggregations.py              # Aggregation functions
│   │
│   └── utils/                            # Utilities
│       ├── __init__.py
│       ├── logger.py                    # Logging setup
│       ├── profiler.py                  # Performance profiling
│       └── helpers.py                   # Common helper functions
│
├── notebooks/                            # 📓 Training Notebooks
│   ├── 00_setup_validation.ipynb        # Environment setup check
│   │
│   ├── 01_bronze_basic.ipynb            # BASIC: Bronze ingestion (1 table)
│   ├── 02_bronze_all_tables.ipynb       # BASIC: All 5 tables
│   │
│   ├── 03_silver_eda.ipynb              # INTERMEDIATE: EDA
│   ├── 04_silver_quality.ipynb          # INTERMEDIATE: Quality checks
│   ├── 05_silver_cleaning.ipynb         # INTERMEDIATE: Cleaning
│   │
│   ├── 06_gold_joins_basic.ipynb        # ADVANCED: Simple joins
│   ├── 07_gold_joins_complex.ipynb      # ADVANCED: Complex joins
│   ├── 08_gold_kpis.ipynb               # ADVANCED: KPI generation
│   │
│   └── 09_final_pipeline.ipynb          # END-TO-END: Complete pipeline
│
├── conf/                                 # 📄 Configuration Files (NO hard-coding!)
│   ├── spark_config.yaml                # Spark settings
│   ├── pipeline_config.yaml             # Pipeline configuration
│   ├── schema_definitions.yaml          # All schemas (95 columns)
│   └── paths.yaml                       # Path configurations
│
├── tests/                                # 🧪 Unit Tests
│   ├── __init__.py
│   ├── test_bronze_ingestion.py
│   ├── test_silver_cleaning.py
│   ├── test_gold_kpis.py
│   └── test_schema_validation.py
│
├── docs/                                 # 📚 Documentation
│   ├── 01_bronze_layer_guide.md
│   ├── 02_silver_layer_guide.md
│   ├── 03_gold_layer_guide.md
│   └── schema_reference.md              # Complete schema docs
│
├── README.md
├── requirements.txt
├── planning.md                           # Original planning
└── planning_v2_complete.md              # This file
```

---

## 🎯 Updated Sprint Overview (4 Sprints - Extended)

| Sprint | Duration | Level | Focus | Datasets | Deliverables |
|--------|----------|-------|-------|----------|--------------|
| **Sprint 1** | Week 1 | **BASIC** | Setup + Bronze (All 5) | 5/5 | Bronze layer complete |
| **Sprint 2** | Week 2 | **INTERMEDIATE** | Silver (Quality) | 5/5 | Cleaned data |
| **Sprint 3** | Week 3 | **INTERMEDIATE** | Silver (Transform) | 5/5 | Validated data |
| **Sprint 4** | Week 4-5 | **ADVANCED** | Gold (KPIs) | 5/5 | Business metrics |

---

**Tiếp tục với Sprint 1 details trong phần tiếp theo...**

**Version:** 2.0 - Complete 5 Datasets  
**Date:** October 20, 2025  
**Status:** 🚀 Ready for Implementation
