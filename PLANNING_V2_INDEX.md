# 📚 Meta ETL Basic Project - Complete Planning Index

## 📖 Tài liệu Planning v2 - Complete for ALL 5 Datasets

> **Version:** 2.0 - Updated for ALL 5 datasets (28.1M records, 95 columns)  
> **Approach:** NO HARD-CODING + Modular Architecture + Progressive Training (Basic → Advanced)  
> **Hardware:** 8 CPU cores, 32GB RAM

---

## 🗂️ Reading Order (Recommended)

### 1️⃣ **Start Here: Overview & Architecture**
📄 [`planning_v2_complete_5datasets.md`](./planning_v2_complete_5datasets.md)
- **Purpose:** High-level overview và architecture design
- **Contents:**
  - Project objectives (ALL 5 datasets!)
  - Complete dataset overview (28.1M records, 95 columns)
  - Exact schema definitions for 5 tables
  - Entity relationship diagram
  - Medallion Architecture (Bronze/Silver/Gold)
  - Modular project structure
  - 4 Sprint overview
- **Read Time:** 15 minutes
- **Key Sections:**
  - ✅ Dataset Overview Table
  - ✅ Schema Definitions (95 columns documented)
  - ✅ ER Diagram showing joins
  - ✅ Project structure tree (src/ modules)

---

### 2️⃣ **Sprint 1 Details: BASIC Level - Foundation**
📄 [`planning_v2_sprint1_details.md`](./planning_v2_sprint1_details.md)
- **Purpose:** Professional setup với modular configuration
- **User Story:** US-101 - Professional Environment Setup
- **Contents:**
  - Complete `src/config/spark_config.py` code
  - Complete `src/config/schema_config.py` với ALL 5 schemas (95 columns!)
  - Complete `src/config/path_config.py` (NO hard-coding!)
  - YAML configuration files
  - Environment setup instructions
- **Read Time:** 20 minutes
- **Key Deliverables:**
  - ✅ Optimized Spark config (8 CPU, 32GB RAM)
  - ✅ Schema Registry với 5 tables
  - ✅ Path management module
  - ✅ Conf files (spark_config.yaml, paths.yaml)
- **Time Estimate:** 3 giờ

---

📄 [`planning_v2_sprint1_bronze_ingestion.md`](./planning_v2_sprint1_bronze_ingestion.md)
- **Purpose:** Bronze layer ingestion cho ALL 5 tables
- **User Stories:** US-102 to US-107
- **Contents:**
  - Complete `src/bronze/ingestion.py` (reusable function!)
  - Complete `src/bronze/validation.py`
  - 6 Jupyter notebooks:
    - `01_bronze_datasets.ipynb` (532K records, 16 cols)
    - `02_bronze_users.ipynb` (26M records - LARGEST!)
    - `03_bronze_competitions.ipynb` (923K records, 47 cols - MOST COMPLEX!)
    - `04_bronze_kernels.ipynb` (1.5M records, 16 cols)
    - `05_bronze_tags.ipynb` (831 records - SMALLEST!)
    - `06_bronze_validation.ipynb` (comprehensive validation)
- **Read Time:** 30 minutes
- **Key Learning:**
  - Large volume handling (26M Users)
  - Complex schema (47 columns Competitions)
  - Hierarchical data (Tags)
  - Foreign key relationships
  - Generic ingestion pattern (NO hard-coding!)
- **Time Estimate:** 9 giờ
- **Sprint 1 Total:** 12 giờ

---

### 3️⃣ **Sprint 2-4 Details: INTERMEDIATE to ADVANCED**
📄 [`planning_v2_sprint2_3_4_details.md`](./planning_v2_sprint2_3_4_details.md)
- **Purpose:** Complete Silver & Gold layer implementation
- **Contents:**

#### Sprint 2: INTERMEDIATE - Silver Layer (Data Quality)
- US-201 to US-209 (9 user stories)
- EDA framework
- Data quality checks (nulls, duplicates)
- Table cleaning (all 5 tables)
- Silver validation
- **Time:** 20 giờ

#### Sprint 3: INTERMEDIATE - Silver Transformations
- US-301 to US-306 (6 user stories)
- Date/time normalization
- Type conversions
- Tags hierarchy flattening
- Competitions text processing
- Cross-table validation
- Derived metrics
- **Time:** 16 giờ

#### Sprint 4: ADVANCED - Gold Layer (KPIs)
- US-401 to US-410 (10 user stories)
- User 360° view
- Dataset performance KPIs
- Competition analytics
- Kernel engagement metrics
- Tag popularity index
- Complex cross-entity joins
- Time series analysis
- Leaderboards & rankings
- Window functions
- Gold validation
- **Time:** 28 giờ

- **Read Time:** 40 minutes
- **Total Sprints 2-4:** 64 giờ

---

## 📊 Project Statistics

### Dataset Details
| Dataset | Records | Columns | Complexity | Size Priority |
|---------|---------|---------|------------|---------------|
| Users | 26,064,546 | 7 | Simple | ⭐⭐⭐⭐⭐ LARGEST |
| Kernels | 1,578,447 | 16 | Medium | ⭐⭐⭐ |
| Competitions | 923,438 | 47 | High | ⭐⭐⭐⭐ MOST COMPLEX |
| Datasets | 532,341 | 16 | Medium | ⭐⭐ |
| Tags | 831 | 9 | Medium (Hierarchical) | ⭐ SMALLEST |
| **TOTAL** | **28,099,603** | **95** | **Mixed** | **~28.1M records** |

### Time Allocation
```
Sprint 1 (BASIC):        12h ████████░░░░░░░░░░ 16%
Sprint 2 (INTERMEDIATE): 20h █████████████░░░░░ 26%
Sprint 3 (INTERMEDIATE): 16h ██████████░░░░░░░░ 21%
Sprint 4 (ADVANCED):     28h ██████████████████ 37%
────────────────────────────────────────────────
TOTAL:                   76h ████████████████████ 100%
```

### Technical Modules
```
src/
├── config/              (3 modules - NO HARD-CODING!)
│   ├── spark_config.py     ✅ Optimized for 8 CPU, 32GB RAM
│   ├── schema_config.py    ✅ All 5 schemas (95 columns)
│   └── path_config.py      ✅ Centralized path management
│
├── bronze/              (2 modules)
│   ├── ingestion.py        ✅ Generic CSV→Parquet
│   └── validation.py       ✅ Bronze layer validation
│
├── silver/              (4 modules)
│   ├── eda.py              ⏳ EDA framework
│   ├── quality.py          ⏳ Data quality checks
│   ├── cleaning.py         ⏳ Table cleaning functions
│   └── validation.py       ⏳ Silver validation
│
└── gold/                (2 modules)
    ├── kpi_builders.py     ⏳ KPI generation
    └── aggregations.py     ⏳ Complex aggregations

✅ = Documented in Sprint 1
⏳ = Documented in Sprint 2-4
```

---

## 🎯 Learning Progression

### Level 1: BASIC (Sprint 1)
**Skills:**
- ✅ Professional project setup
- ✅ Configuration management (YAML)
- ✅ Schema enforcement (StructType)
- ✅ CSV → Parquet ingestion
- ✅ Large volume handling (26M records)
- ✅ Modular code design

**Deliverables:**
- 3 config modules
- 2 bronze modules
- 6 Jupyter notebooks
- Bronze layer: 28.1M records in Parquet

---

### Level 2: INTERMEDIATE (Sprint 2-3)
**Skills:**
- ⏳ Data quality assessment
- ⏳ Null handling strategies
- ⏳ Deduplication patterns
- ⏳ Data type conversions
- ⏳ Date/time normalization
- ⏳ Hierarchical data flattening
- ⏳ Text processing

**Deliverables:**
- 4 silver modules
- 8 Jupyter notebooks
- Silver layer: Cleaned 28.1M records
- EDA reports for all 5 tables

---

### Level 3: ADVANCED (Sprint 4)
**Skills:**
- ⏳ Complex multi-table joins
- ⏳ Window functions
- ⏳ Time series analysis
- ⏳ KPI design
- ⏳ 360° view creation
- ⏳ Ranking & leaderboards
- ⏳ Performance optimization

**Deliverables:**
- 2 gold modules
- 10+ KPI tables
- User 360° view
- Time series dashboards
- Leaderboards

---

## 🏗️ Medallion Architecture

```
Bronze Layer (Raw Ingestion)
├── datasets/               532K records    16 columns
├── users/                  26M records     7 columns   ← LARGEST!
├── competitions/           923K records    47 columns  ← MOST COMPLEX!
├── kernels/                1.5M records    16 columns
└── tags/                   831 records     9 columns   ← SMALLEST!
                           ────────────────────────────
                           Total: 28.1M records, 95 columns

Silver Layer (Cleaned & Transformed)
├── datasets_cleaned/       ← Nulls handled, dates normalized
├── users_cleaned/          ← Country standardized
├── competitions_cleaned/   ← Text processed, dates fixed
├── kernels_cleaned/        ← Fork relationships validated
└── tags_cleaned/           ← Hierarchy flattened
                           Loss: < 5% (quality filtering)

Gold Layer (Curated KPIs)
├── user_360_view/          ← Comprehensive user profile
├── dataset_performance/    ← Popularity metrics
├── competition_analytics/  ← Competition insights
├── kernel_engagement/      ← Engagement metrics
├── tag_popularity/         ← Tag trends
├── time_series_monthly/    ← Monthly trends
├── time_series_yearly/     ← Yearly aggregations
├── leaderboard_global/     ← Global rankings
├── leaderboard_country/    ← Country rankings
└── leaderboard_tier/       ← Tier rankings
```

---

## 🔑 Key Design Principles

### 1️⃣ **NO HARD-CODING**
❌ **Don't:**
```python
df = spark.read.csv("data/meta/raw/Datasets.csv")  # Hard-coded path!
schema = StructType([...])  # Schema inline!
```

✅ **Do:**
```python
from src.config.schema_config import get_schema
from src.config.path_config import get_path_config

schema = get_schema("datasets")  # From centralized config
path_config = get_path_config()
df = spark.read.csv(path_config.get_raw_path("datasets"))
```

---

### 2️⃣ **Reusable Functions**
❌ **Don't:**
```python
# Separate code for each table
df_datasets = spark.read.csv("Datasets.csv").write.parquet("bronze/datasets")
df_users = spark.read.csv("Users.csv").write.parquet("bronze/users")
df_competitions = spark.read.csv("Competitions.csv").write.parquet("bronze/competitions")
```

✅ **Do:**
```python
from src.bronze.ingestion import ingest_csv_to_bronze

# Generic function for ALL tables
for table in ['datasets', 'users', 'competitions', 'kernels', 'tags']:
    ingest_csv_to_bronze(spark, table)
```

---

### 3️⃣ **Configuration-Driven**
✅ All configs in YAML files:
- `conf/spark_config.yaml` - Spark settings
- `conf/paths.yaml` - File paths
- `conf/schema_definitions.yaml` - Schema metadata (future)
- `conf/pipeline_config.yaml` - Pipeline execution (future)

---

## 📚 Supporting Documentation

### Legacy Documents (Original Planning)
📄 `planning.md` - Original planning (3 datasets only, partially updated)
📄 `planning_detailed_review.md` - Assessment of original (Score: 56/100)
📄 `UPDATES_SUMMARY.md` - High-level overview of changes
📄 `PLANNING_UPDATES_GUIDE.md` - Technical implementation guide
📄 `README_PLANNING_UPDATES.md` - Quick start guide
📄 `PLANNING_REVIEW_SUMMARY.md` - Executive summary

**Note:** These documents are now SUPERSEDED by planning_v2 series.

---

## 🚀 Quick Start

### For Beginners (Start Sprint 1):
1. Read: `planning_v2_complete_5datasets.md` (Overview)
2. Read: `planning_v2_sprint1_details.md` (Setup)
3. Follow: US-101 (Environment setup)
4. Execute: `notebooks/01_bronze_datasets.ipynb`

### For Intermediate (Jump to Sprint 2):
1. Review: Sprint 1 modules (src/config, src/bronze)
2. Read: `planning_v2_sprint2_3_4_details.md` (Sprint 2 section)
3. Implement: `src/silver/` modules
4. Execute: Silver layer notebooks

### For Advanced (Jump to Sprint 4):
1. Review: Bronze & Silver layers
2. Read: `planning_v2_sprint2_3_4_details.md` (Sprint 4 section)
3. Implement: `src/gold/` modules
4. Execute: KPI notebooks

---

## 📋 Checklist - Complete Project

### Sprint 1: BASIC ⭐
- [ ] Environment setup (US-101)
- [ ] Bronze: Datasets (US-102)
- [ ] Bronze: Users - 26M records (US-103)
- [ ] Bronze: Competitions - 47 cols (US-104)
- [ ] Bronze: Kernels (US-105)
- [ ] Bronze: Tags (US-106)
- [ ] Bronze validation (US-107)

### Sprint 2: INTERMEDIATE ⭐⭐
- [ ] EDA framework (US-201)
- [ ] Null analysis (US-202)
- [ ] Duplicate detection (US-203)
- [ ] Clean all 5 tables (US-204 to US-208)
- [ ] Silver validation (US-209)

### Sprint 3: INTERMEDIATE ⭐⭐
- [ ] Date normalization (US-301)
- [ ] Type conversions (US-302)
- [ ] Tags hierarchy (US-303)
- [ ] Competitions text (US-304)
- [ ] Cross-table validation (US-305)
- [ ] Derived metrics (US-306)

### Sprint 4: ADVANCED ⭐⭐⭐
- [ ] User 360° view (US-402)
- [ ] Dataset KPIs (US-403)
- [ ] Competition analytics (US-404)
- [ ] Kernel KPIs (US-405)
- [ ] Tag popularity (US-406)
- [ ] Cross-entity joins (US-407)
- [ ] Time series KPIs (US-408)
- [ ] Leaderboards (US-409)
- [ ] Gold validation (US-410)

---

## 🎓 Learning Outcomes

After completing this project, you will be able to:

✅ **Professional Setup:**
- Configure PySpark for production workloads
- Design modular project structures
- Implement configuration-driven architecture

✅ **Data Engineering Fundamentals:**
- Implement Medallion Architecture
- Handle large volumes (26M+ records)
- Manage complex schemas (47+ columns)
- Process hierarchical data

✅ **Advanced PySpark:**
- Schema enforcement và validation
- Complex multi-table joins
- Window functions
- Time series analysis
- Aggregations & KPIs

✅ **Best Practices:**
- NO hard-coding principle
- Reusable functions
- Data quality patterns
- Validation frameworks
- Documentation standards

---

## 📞 Questions?

If you have questions về:
- **Architecture:** Read `planning_v2_complete_5datasets.md`
- **Sprint 1 Setup:** Read `planning_v2_sprint1_details.md`
- **Bronze Ingestion:** Read `planning_v2_sprint1_bronze_ingestion.md`
- **Sprints 2-4:** Read `planning_v2_sprint2_3_4_details.md`

---

**Version:** 2.0  
**Last Updated:** 2024  
**Author:** Data Engineering Training Program  
**Hardware:** 8 CPU cores, 32GB RAM  
**Total Duration:** 76 giờ (9-10 weeks)
