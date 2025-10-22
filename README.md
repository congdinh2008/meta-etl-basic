# Meta Kaggle ETL Pipeline - Professional Data Engineering Project

## 🎯 Project Overview

**Meta Kaggle ETL Basic** là một educational Data Engineering project chuyên nghiệp, sử dụng **Meta Kaggle datasets** để demonstrate complete ETL (Extract, Transform, Load) workflow với PySpark và Medallion Architecture.

**Target Audience**: Data Engineering students learning advanced Python, PySpark, và modern data processing techniques.

---

## 📊 Dataset Information

### Source: Meta Kaggle (5 Tables, 28M+ Records)

| Table | Records | Columns | Description | Status |
|-------|---------|---------|-------------|--------|
| **Users** | 26,064,546 | 7 | User accounts (LARGEST) | ✅ Ready |
| **Kernels** | 1,578,447 | 16 | Notebooks/scripts with forks | ✅ Ready |
| **Competitions** | 923,438 | 48 | Competition info (MOST COMPLEX) | ✅ Ready |
| **Datasets** | 532,341 | 16 | Dataset metadata | ✅ Ready |
| **Tags** | 831 | 9 | Hierarchical taxonomy (SMALLEST) | ✅ Ready |
| **TOTAL** | **28,099,603** | **96** | | ✅ Ready |

---

## 🏗️ Architecture: Medallion (Bronze → Silver → Gold)

```
┌─────────────────────────────────────────────────────────────────┐
│                        RAW LAYER (CSV)                          │
│  data/meta/raw/                                                 │
│  ├── Datasets.csv (532K)                                        │
│  ├── Users.csv (26M) ← LARGEST                                  │
│  ├── Competitions.csv (923K, 48 cols) ← MOST COMPLEX            │
│  ├── Kernels.csv (1.5M)                                         │
│  └── Tags.csv (831) ← SMALLEST                                  │
└─────────────────────────────────────────────────────────────────┘
                            ↓
┌─────────────────────────────────────────────────────────────────┐
│                    BRONZE LAYER (Parquet)                       │
│  data/meta/bronze/ - Raw data with schema enforcement           │
│  ✅ COMPLETE (Sprint 1)                                         │
│  - Schema validation                                            │
│  - Snappy compression                                           │
│  - No transformations                                           │
└─────────────────────────────────────────────────────────────────┘
                            ↓
┌─────────────────────────────────────────────────────────────────┐
│                    SILVER LAYER (Parquet)                       │
│  data/meta/silver/ - Cleaned & standardized                     │
│  🔜 Sprint 2 (20 hours)                                         │
│  - Null handling                                                │
│  - Date normalization                                           │
│  - Deduplication                                                │
│  - Data quality flags                                           │
└─────────────────────────────────────────────────────────────────┘
                            ↓
┌─────────────────────────────────────────────────────────────────┐
│                     GOLD LAYER (Parquet)                        │
│  data/meta/gold/ - Business-ready aggregations                  │
│  🔜 Sprint 4 (28 hours)                                         │
│  - KPI calculations                                             │
│  - 360° views                                                   │
│  - Pre-computed metrics                                         │
│  - Denormalized tables                                          │
└─────────────────────────────────────────────────────────────────┘
```

---

## 🚀 Tech Stack

### Core Technologies
- **PySpark 4.0.0**: Large-scale data processing
- **Python 3.11+**: Modern Python features
- **Parquet**: Columnar storage với Snappy compression
- **YAML**: Configuration management
- **Jupyter**: Interactive development

### Hardware Configuration
- **CPU**: 8 cores (7 for Spark, 1 for OS)
- **RAM**: 32GB (8GB driver, 12GB executor, 12GB OS)
- **Storage**: SSD recommended for 28M+ records

---

## 📁 Project Structure

```
meta-etl-basic/
├── 📂 data/
│   └── meta/
│       ├── raw/              # CSV files (5 tables)
│       ├── bronze/           # Parquet (raw with schema) ✅ Sprint 1
│       ├── silver/           # Parquet (cleaned) 🔜 Sprint 2
│       └── gold/             # Parquet (aggregated) 🔜 Sprint 4
│
├── 📂 src/
│   ├── config/               # Configuration modules ✅
│   │   ├── spark_config.py   # Spark session factory (190 lines)
│   │   ├── schema_config.py  # Schema definitions (360 lines)
│   │   └── path_config.py    # Path management (280 lines)
│   │
│   ├── bronze/               # Bronze layer ✅
│   │   ├── ingestion.py      # Generic ingestion (430 lines)
│   │   └── validation.py     # Validation suite (470 lines)
│   │
│   ├── silver/               # Silver layer ✅ Sprint 2 (IN PROGRESS)
│   │   ├── eda.py            # EDA framework (480 lines) ✅
│   │   ├── quality.py        # Data quality (550 lines) ✅
│   │   ├── cleaning.py       # Cleaning framework (590 lines) ✅
│   │   └── validation.py     # Silver validation (540 lines) ✅
│   │
│   ├── gold/                 # Gold layer 🔜 Sprint 4
│   └── utils/                # Utilities
│
├── 📂 conf/
│   ├── spark_config.yaml     # Spark optimization settings ✅
│   └── paths.yaml            # Path configuration ✅
│
├── 📂 notebooks/             # Jupyter notebooks ✅
│   ├── 01_bronze_datasets.ipynb          # ✅ Sprint 1
│   ├── 02_bronze_users.ipynb             # ✅ Sprint 1
│   ├── 03_bronze_competitions.ipynb      # ✅ Sprint 1
│   ├── 04_bronze_kernels.ipynb           # ✅ Sprint 1
│   ├── 05_bronze_tags.ipynb              # ✅ Sprint 1
│   ├── 06_bronze_validation.ipynb        # ✅ Sprint 1
│   ├── 07_eda_all_tables.ipynb           # ✅ Sprint 2
│   └── 08_silver_cleaning_all_tables.ipynb # ✅ Sprint 2
│
├── 📂 tests/                 # Unit tests 🔜
├── 📂 docs/                  # Documentation ✅
│   └── planning_v2_*.md      # Comprehensive planning (8 files)
│
├── 📄 SPRINT1_PROGRESS.md    # Sprint 1 status ✅ COMPLETE
├── 📄 SPRINT2_PROGRESS.md    # Sprint 2 status 🔄 IN PROGRESS
├── 📄 README.md              # This file
└── 📄 requirements.txt       # Python dependencies

Total: ~7,890 lines of code across 21 files (+3,160 lines in Sprint 2)
```

---

## ⚙️ Installation & Setup

### 1. Prerequisites
```bash
# Python 3.11 or higher
python --version

# Java 11+ (for Spark)
java -version

# Recommended: Anaconda or venv
conda --version
```

### 2. Clone & Install
```bash
# Clone repository
git clone <repository-url>
cd meta-etl-basic

# Create virtual environment
conda create -n meta-etl python=3.11
conda activate meta-etl

# Install dependencies
pip install pyspark==4.0.0
pip install jupyter
pip install pyyaml

# Verify installation
python -c "import pyspark; print(pyspark.__version__)"
# Should output: 4.0.0
```

### 3. Download Data
```bash
# Download Meta Kaggle dataset from Kaggle
# Place CSV files in data/meta/raw/

# Verify files
ls -lh data/meta/raw/
# Should see:
# - Datasets.csv
# - Users.csv
# - Competitions.csv
# - Kernels.csv
# - Tags.csv
```

---

## 🎓 Usage Guide

### Quick Start: Bronze Layer Ingestion

#### Option 1: Run Individual Modules
```bash
# Test configuration
python src/config/spark_config.py
python src/config/schema_config.py
python src/config/path_config.py

# Test Bronze ingestion (Tags - smallest table)
python src/bronze/ingestion.py
```

#### Option 2: Run Jupyter Notebooks (Recommended for Learning)
```bash
# Start Jupyter
jupyter notebook

# Run notebooks in order:
# 1. 01_bronze_datasets.ipynb      (~2 minutes)
# 2. 02_bronze_users.ipynb          (~3-5 minutes, 26M records!)
# 3. 03_bronze_competitions.ipynb   (~2 minutes)
# 4. 04_bronze_kernels.ipynb        (~2 minutes)
# 5. 05_bronze_tags.ipynb           (~10 seconds, smallest!)
# 6. 06_bronze_validation.ipynb     (comprehensive validation)
```

#### Option 3: VS Code with Jupyter Extension
```bash
# Open VS Code
code .

# Install Jupyter extension
# Open any .ipynb file
# Select Python kernel (conda: meta-etl)
# Run All Cells
```

### Expected Output After Bronze Ingestion
```
data/meta/bronze/
├── datasets/      (Parquet, ~532K records)
├── users/         (Parquet, ~26M records) 
├── competitions/  (Parquet, ~923K records)
├── kernels/       (Parquet, ~1.5M records)
└── tags/          (Parquet, ~831 records)

Total: ~28.1M records
Format: Parquet with Snappy compression
Expected compression: 30-50% smaller than CSV
```

---

## 📚 Learning Path

### Progressive Complexity
1. **START**: Tags (831 records, 9 cols) - Smallest, hierarchical
2. **BASIC**: Datasets (532K, 16 cols) - Medium size
3. **INTERMEDIATE**: Kernels (1.5M, 16 cols) - Fork relationships
4. **ADVANCED**: Competitions (923K, 48 cols) - Most complex schema
5. **EXPERT**: Users (26M, 7 cols) - Largest, performance optimization

### Key Concepts Demonstrated

#### Sprint 1: Bronze Layer ✅ COMPLETE
- ✅ Medallion Architecture
- ✅ PySpark schema enforcement
- ✅ Config-driven design (NO hard-coding)
- ✅ Singleton pattern (PathConfig)
- ✅ Factory pattern (Spark session)
- ✅ Generic reusable functions
- ✅ Comprehensive validation (PK, FK, counts)
- ✅ Parquet compression benefits
- ✅ Self-referencing foreign keys
- ✅ Batch processing (28M records)

#### Sprint 2: Silver Layer � IN PROGRESS
- ✅ EDA Framework (analyze_nulls, cardinality, distributions)
- ✅ Data Quality Framework (null strategies, deduplication)
- ✅ Cleaning Framework (5 table cleaners with quality flags)
- ✅ Validation Framework (FK integrity, record counts)
- 🔜 Advanced transformations (next phase)
- 🔜 Date/time normalization
- 🔜 String standardization
- 🔜 Outlier detection

#### Sprint 3: Silver Transformations 🔜 (16 hours)
- Complex joins across tables
- Hierarchy flattening (Tags, Kernels)
- Array explosion (Tags column)
- Window functions
- Aggregations
- Feature engineering

#### Sprint 4: Gold Layer 🔜 (28 hours)
- KPI calculations
- 360° entity views
- Denormalized fact tables
- Pre-computed metrics
- Business-ready datasets
- Performance optimization

---

## 🔑 Key Features

### 1. NO Hard-Coding ✅
**ALL settings externalized**:
- Schemas → `src/config/schema_config.py`
- Paths → `conf/paths.yaml`
- Spark config → `conf/spark_config.yaml`

Example:
```python
# ❌ BAD (Hard-coded)
df = spark.read.csv("data/meta/raw/Datasets.csv")

# ✅ GOOD (Config-driven)
from src.config.path_config import get_path_config
from src.config.schema_config import get_schema

path_config = get_path_config()
csv_path = path_config.get_raw_path("datasets")
schema = get_schema("datasets")
df = spark.read.schema(schema).csv(csv_path)
```

### 2. Generic Reusable Functions ✅
**Single function serves ALL 5 tables** (DRY principle):
```python
from src.bronze.ingestion import ingest_csv_to_bronze

# Works for ANY table!
df_datasets = ingest_csv_to_bronze(spark, "datasets")
df_users = ingest_csv_to_bronze(spark, "users")
df_competitions = ingest_csv_to_bronze(spark, "competitions")
# ... etc
```

### 3. Comprehensive Validation ✅
**Multi-layer validation suite**:
```python
from src.bronze.validation import validate_bronze_layer

expected_counts = {
    'datasets': 532341,
    'users': 26064546,
    'competitions': 923438,
    'kernels': 1578447,
    'tags': 831
}

report = validate_bronze_layer(spark, expected_counts)
# Checks: PK uniqueness, FK integrity, record counts, schemas
```

### 4. Educational Notebooks ✅
**Complete EDA workflow in each notebook**:
- Vietnamese comments explaining each step
- Statistical summaries
- Data quality checks
- Business insights
- Learning outcomes
- Next steps

---

## 📊 Sprint Progress

### ✅ Sprint 1: Bronze Layer Foundation - COMPLETE!
**Duration**: 11.5h / 12h (3.5% under budget)  
**Status**: ✅ **100% COMPLETE**

**Deliverables**:
- ✅ Professional project structure
- ✅ 5 config/ingestion/validation modules (1,730 lines)
- ✅ 6 comprehensive Jupyter notebooks (~3,000 lines)
- ✅ 2 YAML configuration files
- ✅ ALL modules tested and working
- ✅ Tags ingestion verified (831 → 828 records)

**User Stories Completed**:
- ✅ US-101: Professional environment setup
- ✅ US-102: Datasets ingestion module
- ✅ US-103: Users ingestion module
- ✅ US-104: Competitions ingestion module
- ✅ US-105: Kernels ingestion module
- ✅ US-106: Tags ingestion module (TESTED!)
- ✅ US-107: Bronze validation module

See [SPRINT1_PROGRESS.md](SPRINT1_PROGRESS.md) for details.

### � Sprint 2: Silver Layer - Data Cleaning (IN PROGRESS)
**Duration**: ~12h completed / 20h estimated  
**Status**: 🔄 **60% COMPLETE**

**Deliverables**:
- ✅ `src/silver/eda.py` - Comprehensive EDA framework (480 lines)
- ✅ `src/silver/quality.py` - Data quality module (550 lines)
- ✅ `src/silver/cleaning.py` - Cleaning framework (590 lines)
- ✅ `src/silver/validation.py` - Validation suite (540 lines)
- ✅ `notebooks/07_eda_all_tables.ipynb` - EDA for 5 tables
- ✅ `notebooks/08_silver_cleaning_all_tables.ipynb` - Unified cleaning
- 🔜 Execute notebooks and validate results
- 🔜 Generate Silver Parquet files

**User Stories Completed**:
- ✅ US-201: EDA Framework - All 5 Tables (3h)
- ✅ US-202: Data Quality - Null Analysis (2h)
- ✅ US-203: Data Quality - Duplicate Detection (2h)
- ✅ US-204-208: Silver Cleaning - 5 Tables (9h framework)
- ✅ US-209: Silver Validation Framework (2h)
- 🔜 Execute and validate all cleaning workflows (4h remaining)

**Key Features Implemented**:
- **EDA Framework**: Statistical summaries, null analysis, cardinality, outliers
- **Quality Framework**: Null strategies, duplicate detection, PK/FK validation
- **Cleaning Functions**: Generic cleaners for all 5 tables with quality flags
- **Validation Suite**: Record counts, PK integrity, FK integrity, data types

### �🔜 Sprint 2: Silver Layer - Data Cleaning (20 hours)
**Status**: Ready to start after Bronze ingestion

**User Stories**:
- US-201: Silver schema design (2h)
- US-202: Null handling strategy (3h)
- US-203: Duplicate removal (2h)
- US-204: Date normalization (3h)
- US-205: String cleaning (2h)
- US-206: Data type validation (2h)
- US-207: Outlier detection (3h)
- US-208: Silver validation (3h)

### 🔜 Sprint 3: Silver Transformations (16 hours)
Complex joins, hierarchy flattening, feature engineering

### 🔜 Sprint 4: Gold Layer (28 hours)
KPIs, 360° views, business-ready datasets

**Total Project**: 76 hours across 4 sprints

---

## 🎯 Learning Outcomes

### For Students
After completing this project, students will understand:

1. **Data Engineering Fundamentals**
   - ETL pipeline design
   - Medallion Architecture (Bronze/Silver/Gold)
   - Schema enforcement
   - Data validation strategies

2. **PySpark Proficiency**
   - DataFrame API
   - Schema definitions (StructType)
   - Column expressions (F.col, F.when)
   - Joins and aggregations
   - Performance optimization

3. **Professional Practices**
   - Config-driven design
   - NO hard-coding principle
   - Reusable functions (DRY)
   - Error handling
   - Comprehensive testing
   - Documentation

4. **Data Quality**
   - Primary Key validation
   - Foreign Key integrity
   - Null value handling
   - Duplicate detection
   - Outlier analysis

5. **Performance Optimization**
   - Parquet vs CSV
   - Compression strategies
   - Partition tuning
   - Caching strategies
   - Adaptive query execution

---

## 🧪 Testing

### Module Tests
All modules include test code in `__main__` blocks:
```bash
# Test config modules
python src/config/spark_config.py
python src/config/schema_config.py
python src/config/path_config.py

# Test Bronze modules
python src/bronze/ingestion.py      # Ingests Tags (831 records)
python src/bronze/validation.py     # Validates ALL 5 tables
```

### Integration Tests (via Notebooks)
- Run notebooks to test end-to-end workflow
- Each notebook validates its own outputs
- Final validation notebook checks entire Bronze layer

### Expected Test Results
```
✅ Spark 4.0.0 session creates successfully
✅ All 5 schemas load correctly (96 columns)
✅ All 5 CSV files found
✅ Tags ingestion: 831 records → 828 validated
✅ Primary Keys: No duplicates
✅ Foreign Keys: Referential integrity checked
```

---

## 📖 Documentation

### Planning Documents (8 files, ~3,500 lines)
Located in `docs/`:
1. `README_PLANNING_V2.md` - Navigation guide
2. `PLANNING_V2_EXECUTIVE_SUMMARY.md` - 1-page overview
3. `PLANNING_V2_INDEX.md` - Complete index
4. `planning_v2_complete_5datasets.md` - Architecture & schemas
5. `planning_v2_sprint1_details.md` - Sprint 1 guide
6. `planning_v2_sprint1_bronze_ingestion.md` - Bronze ingestion
7. `planning_v2_sprint2_3_4_details.md` - Future sprints
8. `PLANNING_V2_COMPLETE_SUMMARY.md` - Summary

### Code Documentation
- **Docstrings**: Google-style Vietnamese docstrings for all functions
- **Inline Comments**: Educational comments explaining WHY, not just WHAT
- **Type Hints**: Function signatures with types
- **Examples**: Usage examples in docstrings

### Notebooks Documentation
- **Markdown Cells**: Clear objectives, architecture, next steps
- **Vietnamese Comments**: Rich explanations in code cells
- **Learning Outcomes**: Key takeaways in each notebook

---

## 🤝 Contributing

This is an educational project. Contributions welcome:
1. Fork the repository
2. Create feature branch
3. Follow existing code style
4. Add tests for new features
5. Update documentation
6. Submit pull request

---

## 📝 License

Educational project for Data Engineering training.

---

## 👥 Contact & Support

**Trainer**: Data Engineering Leader  
**Purpose**: Professional ETL training with PySpark  
**Level**: Intermediate to Advanced

---

## 🎉 Quick Start Checklist

Before running the project:

### Prerequisites ✅
- [ ] Python 3.11+ installed
- [ ] Java 11+ installed (for Spark)
- [ ] PySpark 4.0.0 installed
- [ ] Jupyter installed
- [ ] 8 CPU cores, 32GB RAM available
- [ ] 10GB+ free disk space

### Data Setup ✅
- [ ] All 5 CSV files downloaded
- [ ] Files placed in `data/meta/raw/`
- [ ] File permissions correct (readable)

### Initial Tests ✅
- [ ] `python src/config/spark_config.py` works
- [ ] `python src/config/schema_config.py` shows 96 columns
- [ ] `python src/config/path_config.py` finds all 5 CSVs
- [ ] `python src/bronze/ingestion.py` ingests Tags successfully

### Run Bronze Ingestion 🚀
- [ ] Run `01_bronze_datasets.ipynb`
- [ ] Run `02_bronze_users.ipynb` (26M records - be patient!)
- [ ] Run `03_bronze_competitions.ipynb`
- [ ] Run `04_bronze_kernels.ipynb`
- [ ] Run `05_bronze_tags.ipynb`
- [ ] Run `06_bronze_validation.ipynb`

### Verify Bronze Layer ✅
- [ ] `data/meta/bronze/` directory exists
- [ ] All 5 subdirectories have Parquet files
- [ ] Validation report shows all checks passed
- [ ] No errors in any notebook

### Ready for Sprint 2! 🎊
- [ ] Bronze layer complete
- [ ] Reviewed Sprint 1 outcomes
- [ ] Read Sprint 2 planning
- [ ] Ready to build Silver layer!

---

## 📊 Project Statistics

### Code Metrics
- **Total Lines**: ~4,730 lines
- **Python Modules**: 5 files, ~1,730 lines
- **Jupyter Notebooks**: 6 files, ~3,000 lines
- **Config Files**: 2 YAML files
- **Functions**: 20+ reusable functions
- **Test Coverage**: All critical modules tested

### Dataset Metrics
- **Total Records**: 28,099,603
- **Total Columns**: 96
- **Largest Table**: Users (26M records)
- **Most Complex**: Competitions (48 columns)
- **Smallest**: Tags (831 records)

### Time Metrics
- **Sprint 1 Estimate**: 12 hours
- **Sprint 1 Actual**: 11.5 hours (3.5% under budget!)
- **Total Project Estimate**: 76 hours (4 sprints)

---

## 🌟 Why This Project?

### Industry-Relevant
- **Real Dataset**: Kaggle Meta data (production scale)
- **Best Practices**: Medallion Architecture, config-driven design
- **Professional Code**: Production-ready quality
- **Scalable**: Handles 28M+ records efficiently

### Educational Value
- **Progressive Learning**: Basic → Advanced
- **Comprehensive**: Complete ETL workflow
- **Vietnamese Comments**: Enhanced learning
- **Multiple Approaches**: Modules + Notebooks

### Career-Ready Skills
- **PySpark**: Industry-standard big data tool
- **Data Engineering**: ETL pipeline design
- **Code Quality**: Professional standards
- **Performance**: Optimization techniques

---

**🚀 Ready to start your Data Engineering journey? Let's build professional ETL pipelines!**

---

**Last Updated**: 2025-10-21  
**Version**: Sprint 1 Complete  
**Status**: ✅ Bronze Layer Ready → 🔜 Silver Layer Next
