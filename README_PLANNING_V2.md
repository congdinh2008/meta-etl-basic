# 🚀 Meta ETL Basic Project - Planning v2 Documentation

> **Complete Educational Data Engineering Project**  
> **ALL 5 Kaggle Meta Datasets | 28.1M Records | 95 Columns | NO Hard-coding**

---

## ⚡ Quick Navigation

### 🎯 New Here? Start with:
📄 **[PLANNING_V2_EXECUTIVE_SUMMARY.md](./PLANNING_V2_EXECUTIVE_SUMMARY.md)** (1-page overview - 5 min read)

### 📚 Complete Documentation:
📄 **[PLANNING_V2_INDEX.md](./PLANNING_V2_INDEX.md)** (Navigation hub - 10 min read)

---

## 📖 Reading Path

### Path 1: Complete Beginner (Recommended)
1. ✅ **[PLANNING_V2_EXECUTIVE_SUMMARY.md](./PLANNING_V2_EXECUTIVE_SUMMARY.md)** - What & Why (5 min)
2. ✅ **[PLANNING_V2_INDEX.md](./PLANNING_V2_INDEX.md)** - How to navigate (10 min)
3. ✅ **[planning_v2_complete_5datasets.md](./planning_v2_complete_5datasets.md)** - Architecture (15 min)
4. ✅ **[planning_v2_sprint1_details.md](./planning_v2_sprint1_details.md)** - Setup guide (20 min)
5. ✅ **[planning_v2_sprint1_bronze_ingestion.md](./planning_v2_sprint1_bronze_ingestion.md)** - Bronze layer (30 min)
6. ⏳ Start coding: `notebooks/01_bronze_datasets.ipynb`

**Total reading:** 80 minutes → Ready to code!

---

### Path 2: Experienced Data Engineer (Fast Track)
1. ✅ **[PLANNING_V2_EXECUTIVE_SUMMARY.md](./PLANNING_V2_EXECUTIVE_SUMMARY.md)** - Quick overview (5 min)
2. ✅ **[planning_v2_complete_5datasets.md](./planning_v2_complete_5datasets.md)** - Architecture & schemas (15 min)
3. ✅ Skim: Sprint 1 planning (focus on `src/config/` modules) (10 min)
4. ✅ **[planning_v2_sprint2_3_4_details.md](./planning_v2_sprint2_3_4_details.md)** - Advanced patterns (40 min)
5. ⏳ Jump to: Sprint 2 or Sprint 4 (your choice)

**Total reading:** 70 minutes → Start advanced topics!

---

### Path 3: Just Need Code Examples
1. ✅ **[planning_v2_sprint1_details.md](./planning_v2_sprint1_details.md)** - Complete `src/config/` code
2. ✅ **[planning_v2_sprint1_bronze_ingestion.md](./planning_v2_sprint1_bronze_ingestion.md)** - Complete `src/bronze/` code
3. ✅ **[planning_v2_sprint2_3_4_details.md](./planning_v2_sprint2_3_4_details.md)** - Silver/Gold code patterns
4. ⏳ Copy-paste và customize!

**Total reading:** 50 minutes → Copy code snippets!

---

## 📁 All Planning Files

| File | Purpose | Lines | Read Time | Priority |
|------|---------|-------|-----------|----------|
| **[README_PLANNING_V2.md](./README_PLANNING_V2.md)** | **This file** - Navigation guide | 150 | 5 min | ⭐⭐⭐⭐⭐ |
| **[PLANNING_V2_EXECUTIVE_SUMMARY.md](./PLANNING_V2_EXECUTIVE_SUMMARY.md)** | 1-page overview | 400 | 10 min | ⭐⭐⭐⭐⭐ |
| **[PLANNING_V2_INDEX.md](./PLANNING_V2_INDEX.md)** | Navigation hub với statistics | 300 | 15 min | ⭐⭐⭐⭐⭐ |
| [planning_v2_complete_5datasets.md](./planning_v2_complete_5datasets.md) | Architecture, schemas, ER diagram | 600 | 20 min | ⭐⭐⭐⭐ |
| [planning_v2_sprint1_details.md](./planning_v2_sprint1_details.md) | Sprint 1: US-101 (Setup) | 400 | 15 min | ⭐⭐⭐⭐ |
| [planning_v2_sprint1_bronze_ingestion.md](./planning_v2_sprint1_bronze_ingestion.md) | Sprint 1: US-102 to US-107 (Bronze) | 500 | 25 min | ⭐⭐⭐⭐ |
| [planning_v2_sprint2_3_4_details.md](./planning_v2_sprint2_3_4_details.md) | Sprints 2-4: Silver + Gold | 600 | 30 min | ⭐⭐⭐ |

**Total:** 7 files, ~3,000 lines, ~120 minutes

---

## 🎯 What's in Each File?

### 📄 PLANNING_V2_EXECUTIVE_SUMMARY.md
**Best for:** Quick overview, manager presentations, project pitch  
**Contains:**
- 1-page summary table (Original vs V2)
- Dataset statistics (28.1M records, 95 columns)
- Time breakdown (76 giờ)
- Project structure overview
- Key design principles
- Quick start paths

**Read if:** You need to understand the project in 10 minutes

---

### 📄 PLANNING_V2_INDEX.md
**Best for:** Navigation, finding specific information  
**Contains:**
- Reading order recommendations
- Complete file descriptions
- Dataset statistics table
- Technical modules tree
- Learning progression chart
- Medallion Architecture diagram
- Checklist for all 32 user stories
- FAQ section

**Read if:** You want a structured guide through all documents

---

### 📄 planning_v2_complete_5datasets.md
**Best for:** Understanding architecture & schemas  
**Contains:**
- Project objectives (ALL 5 datasets!)
- Complete dataset overview table
- **EXACT schema definitions** (95 columns với data types!)
- Entity relationship diagram
- Medallion Architecture diagram
- Modular project structure tree
- Sprint overview table (4 sprints)
- Hardware specifications

**Read if:** You need schema details or architecture understanding

---

### 📄 planning_v2_sprint1_details.md
**Best for:** Setting up environment professionally  
**Contains:**
- **US-101:** Professional Environment Setup
- **Complete code** for `src/config/spark_config.py`
- **Complete code** for `src/config/schema_config.py` (ALL 5 schemas!)
- **Complete code** for `src/config/path_config.py`
- YAML config files (spark_config.yaml, paths.yaml)
- Setup instructions (conda environment, folder structure)
- Time estimate: 3 giờ

**Read if:** You're starting Sprint 1 - Setup phase

---

### 📄 planning_v2_sprint1_bronze_ingestion.md
**Best for:** Implementing Bronze layer for ALL 5 tables  
**Contains:**
- **US-102 to US-107:** Bronze ingestion for 5 tables
- **Complete code** for `src/bronze/ingestion.py` (generic function!)
- **Complete code** for `src/bronze/validation.py`
- **6 Jupyter notebook templates:**
  - `01_bronze_datasets.ipynb` (532K records)
  - `02_bronze_users.ipynb` (26M records - LARGEST!)
  - `03_bronze_competitions.ipynb` (47 columns - MOST COMPLEX!)
  - `04_bronze_kernels.ipynb` (1.5M records)
  - `05_bronze_tags.ipynb` (831 records - hierarchical)
  - `06_bronze_validation.ipynb` (comprehensive checks)
- Learning points for each table
- Time estimate: 9 giờ

**Read if:** You're implementing Bronze layer ingestion

---

### 📄 planning_v2_sprint2_3_4_details.md
**Best for:** Advanced transformations & KPIs  
**Contains:**

**Sprint 2 (INTERMEDIATE):** Silver Layer - Data Quality
- US-201 to US-209 (9 user stories)
- EDA framework code
- Null analysis patterns
- Duplicate detection code
- Table cleaning functions
- Validation framework
- Time: 20 giờ

**Sprint 3 (INTERMEDIATE):** Silver Transformations
- US-301 to US-306 (6 user stories)
- Date normalization code
- Type conversions
- Tags hierarchy flattening
- Text processing patterns
- Time: 16 giờ

**Sprint 4 (ADVANCED):** Gold Layer - KPIs
- US-401 to US-410 (10 user stories)
- User 360° view code
- Dataset performance KPIs
- Competition analytics
- Complex joins (3+ tables)
- Window functions examples
- Time series patterns
- Leaderboards & rankings
- Time: 28 giờ

**Read if:** You're ready for Silver/Gold layers or advanced PySpark

---

## 🔑 Key Features of Planning v2

### ✅ What's NEW in v2?
1. **ALL 5 datasets** (not just 3)
   - Added: Kernels (1.5M records), Tags (831 records)
   - Total: 28.1M records, 95 columns

2. **NO HARD-CODING**
   - All schemas in `src/config/schema_config.py`
   - All paths in `src/config/path_config.py`
   - External configs in `conf/*.yaml`

3. **MODULAR ARCHITECTURE**
   - 9 Python modules (not just notebooks)
   - Reusable functions
   - Production-ready structure

4. **PROGRESSIVE TRAINING**
   - Sprint 1: ⭐ BASIC
   - Sprint 2-3: ⭐⭐ INTERMEDIATE
   - Sprint 4: ⭐⭐⭐ ADVANCED

5. **EXACT SCHEMAS DOCUMENTED**
   - All 95 columns with data types
   - Primary keys identified
   - Foreign key relationships mapped

---

## 📊 Project At-A-Glance

```
5 Tables → 28.1M Records → 95 Columns
    ↓
Bronze Layer (Raw Parquet)
    ↓
Silver Layer (Cleaned & Transformed)
    ↓
Gold Layer (10+ KPI Tables)

Timeline: 76 giờ (9-10 weeks)
Sprints: 4 (7 + 9 + 6 + 10 user stories)
Code: 9 Python modules + 15+ Jupyter notebooks
Config: All settings in YAML (NO hard-coding!)
```

---

## 🚀 Getting Started Commands

### 1. Read Documentation (Choose your path above)
```bash
# Quick overview
open PLANNING_V2_EXECUTIVE_SUMMARY.md

# Complete guide
open PLANNING_V2_INDEX.md

# Architecture details
open planning_v2_complete_5datasets.md
```

### 2. Setup Environment (After reading Sprint 1 docs)
```bash
# Create conda environment
conda create -n meta-etl python=3.11 -y
conda activate meta-etl

# Install dependencies
conda install pyspark=3.4 pandas jupyter pyyaml -y
pip install python-dotenv

# Create folder structure
mkdir -p src/{config,bronze,silver,gold,utils}
mkdir -p conf notebooks tests docs
mkdir -p data/meta/{raw,bronze,silver,gold}
```

### 3. Start Coding (After setup)
```bash
# Open Jupyter
jupyter notebook

# Start with first Bronze notebook
open notebooks/01_bronze_datasets.ipynb
```

---

## 📋 Checklist - Before You Start

### Prerequisites
- [ ] Python 3.11+ installed
- [ ] 8 CPU cores + 32GB RAM available
- [ ] CSV files in `data/meta/raw/` folder
- [ ] Basic PySpark knowledge (or willing to learn!)

### Documentation
- [ ] Read: PLANNING_V2_EXECUTIVE_SUMMARY.md (overview)
- [ ] Read: PLANNING_V2_INDEX.md (navigation)
- [ ] Read: planning_v2_complete_5datasets.md (architecture)
- [ ] Read: Sprint 1 planning files (setup + bronze)

### Ready to Code?
- [ ] Conda environment created
- [ ] Folder structure created
- [ ] CSV files verified (5 files: Datasets, Users, Competitions, Kernels, Tags)
- [ ] Understand: NO hard-coding principle
- [ ] Understand: Modular architecture approach

---

## 💡 Pro Tips

### Tip 1: Read in Order
Don't jump around. Follow the recommended reading paths above.

### Tip 2: Code As You Read
When you see code in planning docs, try it in a notebook immediately.

### Tip 3: Understand Before Coding
Don't just copy-paste. Understand WHY we use modular config approach.

### Tip 4: Start Simple
Begin with Sprint 1 (BASIC) even if you're experienced. It sets up everything.

### Tip 5: Use the Index
`PLANNING_V2_INDEX.md` has navigation, statistics, and checklists. Bookmark it!

---

## 🎓 Learning Outcomes

After reading all planning docs + implementing the project:

### You will understand:
✅ Medallion Architecture (Bronze/Silver/Gold)  
✅ PySpark optimization (8 CPU, 32GB RAM tuning)  
✅ Schema enforcement with StructType  
✅ Configuration-driven design  
✅ Modular code architecture  
✅ Data quality patterns  
✅ Complex multi-table joins  
✅ Window functions  
✅ Time series analysis  

### You will be able to:
✅ Setup production-grade PySpark projects  
✅ Process 28M+ records efficiently  
✅ Handle complex schemas (47+ columns)  
✅ Build reusable ETL modules  
✅ Create 360° analytical views  
✅ Implement comprehensive validation  
✅ Design KPI tables  
✅ Write maintainable, scalable code  

---

## 📞 Questions?

### "Which file should I read first?"
→ **[PLANNING_V2_EXECUTIVE_SUMMARY.md](./PLANNING_V2_EXECUTIVE_SUMMARY.md)** (5 min quick overview)

### "Where are the schemas?"
→ **[planning_v2_complete_5datasets.md](./planning_v2_complete_5datasets.md)** Section: "Schema Definitions"

### "Where's the setup code?"
→ **[planning_v2_sprint1_details.md](./planning_v2_sprint1_details.md)** (US-101 has complete code)

### "Where are Bronze ingestion examples?"
→ **[planning_v2_sprint1_bronze_ingestion.md](./planning_v2_sprint1_bronze_ingestion.md)** (6 notebooks)

### "Where are advanced PySpark patterns?"
→ **[planning_v2_sprint2_3_4_details.md](./planning_v2_sprint2_3_4_details.md)** (Sprint 4 section)

### "How long will this take?"
→ 76 giờ total (12h Sprint 1 + 20h Sprint 2 + 16h Sprint 3 + 28h Sprint 4)

### "Can I skip Sprint 1?"
→ NO! Sprint 1 sets up all configs. Everything else depends on it.

### "Is this production-ready?"
→ YES! NO hard-coding, modular architecture, comprehensive validation.

---

## 📚 Legacy Documents (For Reference)

These are superseded by Planning v2 but kept for historical reference:

- `planning.md` - Original planning (3 datasets only)
- `planning_detailed_review.md` - Assessment (56/100 score)
- `UPDATES_SUMMARY.md` - Change summary
- `PLANNING_UPDATES_GUIDE.md` - Technical guide (old)
- `README_PLANNING_UPDATES.md` - Old quick start
- `PLANNING_REVIEW_SUMMARY.md` - Old executive summary

**Use Planning v2 files instead! They are complete and up-to-date.**

---

## ✨ Ready to Start?

### Path for Beginners:
1. ✅ Read [PLANNING_V2_EXECUTIVE_SUMMARY.md](./PLANNING_V2_EXECUTIVE_SUMMARY.md)
2. ✅ Read [PLANNING_V2_INDEX.md](./PLANNING_V2_INDEX.md)
3. ✅ Follow Sprint 1 setup (US-101)
4. 🚀 Start coding!

### Path for Experienced:
1. ✅ Skim [PLANNING_V2_EXECUTIVE_SUMMARY.md](./PLANNING_V2_EXECUTIVE_SUMMARY.md)
2. ✅ Review schemas in [planning_v2_complete_5datasets.md](./planning_v2_complete_5datasets.md)
3. ✅ Jump to Sprint 2-4 planning
4. 🚀 Implement advanced features!

---

**Project:** Meta ETL Basic v2.0  
**Scale:** 28.1M records, 95 columns, 5 tables  
**Approach:** NO hard-coding, Modular, Progressive training  
**Duration:** 76 giờ (9-10 weeks)  
**Outcome:** Production-ready Data Engineering skills  

**🎓 Let's build something amazing!**
