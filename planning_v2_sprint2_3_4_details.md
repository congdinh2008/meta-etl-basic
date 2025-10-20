# 🚀 Sprint 2-4: Complete Planning Details

## 🚀 Sprint 2: INTERMEDIATE - Silver Layer (Data Quality & Cleaning)

### Sprint Goal
Clean và transform Bronze data thành Silver layer với data quality assurance. Học advanced PySpark transformations và data quality patterns.

**Difficulty:** ⭐⭐ INTERMEDIATE  
**Duration:** Week 2-3 (10-12 days)  
**Learning Focus:** Data quality, null handling, deduplication, type conversions

---

### User Stories Overview - Sprint 2

| US ID | Title | Tables | Est. Time |
|-------|-------|---------|-----------|
| US-201 | EDA Framework - All 5 Tables | All | 3h |
| US-202 | Data Quality Checks - Null Analysis | All | 2h |
| US-203 | Data Quality Checks - Duplicates | All | 2h |
| US-204 | Silver Cleaning - Datasets | Datasets | 2h |
| US-205 | Silver Cleaning - Users | Users | 2h |
| US-206 | Silver Cleaning - Competitions | Competitions | 3h |
| US-207 | Silver Cleaning - Kernels | Kernels | 2h |
| US-208 | Silver Cleaning - Tags | Tags | 1.5h |
| US-209 | Silver Validation Framework | All | 2h |

**Total:** ~20 giờ (2.5 weeks)

---

### 🎯 US-201: EDA Framework - All 5 Tables (INTERMEDIATE)
**Goal:** Create reusable EDA framework cho all tables

**Key Tasks:**
```python
# src/silver/eda.py
def perform_eda(df, table_name):
    """
    Comprehensive EDA framework
    - Statistical summaries
    - Null analysis per column
    - Unique value counts
    - Distribution analysis
    - Outlier detection
    """
    
    # 1. Basic stats
    # 2. Null percentages per column
    # 3. Cardinality analysis
    # 4. Temporal patterns (date columns)
    # 5. Numeric distributions
    
    return eda_report
```

**Deliverables:**
- `src/silver/eda.py` với reusable functions
- Notebook `07_eda_all_tables.ipynb`
- EDA report cho 5 tables

---

### 🎯 US-202: Data Quality - Null Analysis (INTERMEDIATE)
**Goal:** Analyze null patterns và define handling strategies

**Key Tasks:**
```python
# src/silver/quality.py
def analyze_nulls(df, table_name):
    """
    Null analysis framework:
    - Count nulls per column
    - Calculate null percentages
    - Identify patterns (e.g., nulls in groups)
    - Recommend strategies: DROP/IMPUTE/FLAG
    """
    
    null_report = []
    for col in df.columns:
        null_count = df.filter(F.col(col).isNull()).count()
        null_pct = (null_count / df.count()) * 100
        
        # Recommend strategy
        if null_pct > 50:
            strategy = "DROP_COLUMN"
        elif null_pct > 10:
            strategy = "FLAG"
        elif null_pct > 0:
            strategy = "IMPUTE"
        else:
            strategy = "OK"
            
        null_report.append({
            'column': col,
            'null_count': null_count,
            'null_pct': null_pct,
            'strategy': strategy
        })
    
    return null_report
```

**Learning Points:**
- Null handling strategies
- Business context trong data quality decisions
- Threshold-based decision making

---

### 🎯 US-203: Data Quality - Duplicate Detection (INTERMEDIATE)
**Goal:** Detect và remove duplicates based on primary keys

**Key Tasks:**
```python
# src/silver/quality.py
def detect_duplicates(df, primary_key="Id"):
    """
    Duplicate detection:
    - Check PK uniqueness
    - Identify exact duplicates (all columns)
    - Identify partial duplicates (same PK, different data)
    - Recommend deduplication strategy
    """
    
    total_records = df.count()
    unique_pks = df.select(primary_key).distinct().count()
    
    if total_records == unique_pks:
        print(f"✓ No duplicates found - PK is unique")
        return df
    
    # Find duplicates
    duplicates = df.groupBy(primary_key).count() \
        .filter(F.col('count') > 1)
    
    print(f"⚠️  Found {duplicates.count()} duplicate PKs")
    
    # Deduplication strategy: Keep first occurrence
    df_deduplicated = df.dropDuplicates([primary_key])
    
    return df_deduplicated
```

---

### 🎯 US-204-208: Silver Cleaning - Individual Tables
**Goal:** Clean each table với specific transformations

**Common Cleaning Pattern:**
```python
# src/silver/cleaning.py
def clean_table(spark, table_name):
    """
    Generic cleaning workflow:
    1. Load từ Bronze
    2. Handle nulls (based on strategy)
    3. Remove duplicates
    4. Fix data types
    5. Normalize formats (dates, strings)
    6. Add quality flags
    7. Write to Silver
    """
    
    # Table-specific transformations:
    
    # Datasets: Normalize CreationDate, LastActivityDate
    # Users: Standardize Country names, handle opt-out
    # Competitions: Parse long text fields, normalize dates
    # Kernels: Handle fork relationships, normalize dates
    # Tags: Flatten hierarchy, normalize FullPath
    
    return df_cleaned
```

**Example: US-204 Datasets Cleaning**
```python
# notebooks/08_silver_datasets.ipynb
def clean_datasets(df_bronze):
    """
    Datasets-specific cleaning:
    - Drop rows with null Id (PK)
    - Impute Medal with "None" for nulls
    - Convert dates to UTC
    - Add quality flags
    """
    
    df = df_bronze
    
    # 1. Drop null PKs
    df = df.filter(F.col('Id').isNotNull())
    
    # 2. Handle nulls
    df = df.fillna({
        'Medal': 'None',
        'TotalViews': 0,
        'TotalDownloads': 0,
        'TotalVotes': 0,
        'TotalKernels': 0
    })
    
    # 3. Normalize dates to UTC
    df = df.withColumn(
        'CreationDate',
        F.to_utc_timestamp('CreationDate', 'UTC')
    )
    
    # 4. Add quality flags
    df = df.withColumn(
        'has_owner',
        F.when(F.col('OwnerUserId').isNotNull(), True).otherwise(False)
    )
    
    # 5. Add processing metadata
    df = df.withColumn('processed_at', F.current_timestamp())
    
    return df
```

---

### 🎯 US-209: Silver Validation Framework (INTERMEDIATE)
**Goal:** Validate Silver layer quality

**Key Tasks:**
```python
# src/silver/validation.py
def validate_silver_layer(spark):
    """
    Silver validation checks:
    - Record counts vs Bronze (acceptable loss < 5%)
    - No null PKs
    - No duplicates
    - Data type consistency
    - Date range validation
    - Cross-table FK integrity
    """
    
    validation_report = []
    
    for table in ['datasets', 'users', 'competitions', 'kernels', 'tags']:
        bronze_count = spark.read.parquet(f"bronze/{table}").count()
        silver_count = spark.read.parquet(f"silver/{table}_cleaned").count()
        
        loss_pct = ((bronze_count - silver_count) / bronze_count) * 100
        
        validation_report.append({
            'table': table,
            'bronze_count': bronze_count,
            'silver_count': silver_count,
            'loss_pct': loss_pct,
            'status': 'PASS' if loss_pct < 5 else 'FAIL'
        })
    
    return validation_report
```

---

## 🚀 Sprint 3: INTERMEDIATE - Silver Transformations

### Sprint Goal
Advanced transformations: date parsing, array handling, hierarchy flattening, và cross-table validations.

**Difficulty:** ⭐⭐ INTERMEDIATE  
**Duration:** Week 4-5 (10-12 days)

---

### User Stories Overview - Sprint 3

| US ID | Title | Focus | Est. Time |
|-------|-------|-------|-----------|
| US-301 | Date/Time Normalization | All tables | 3h |
| US-302 | Type Conversions & Casting | All tables | 2h |
| US-303 | Tags Hierarchy Flattening | Tags | 3h |
| US-304 | Competitions Text Processing | Competitions | 3h |
| US-305 | Cross-Table Validation | All | 2h |
| US-306 | Derived Metrics | All | 3h |

**Total:** ~16 giờ (2 weeks)

---

### 🎯 US-301: Date/Time Normalization (INTERMEDIATE)
**Goal:** Standardize all timestamp columns

**Key Transformations:**
```python
def normalize_dates(df, date_columns):
    """
    Date normalization:
    - Convert to UTC timezone
    - Extract year, month, day
    - Add day_of_week, quarter
    - Calculate age (current_date - date)
    """
    
    for col in date_columns:
        df = df.withColumn(
            f"{col}_utc",
            F.to_utc_timestamp(col, 'UTC')
        )
        
        df = df.withColumn(
            f"{col}_year",
            F.year(F.col(f"{col}_utc"))
        )
        
        df = df.withColumn(
            f"{col}_month",
            F.month(F.col(f"{col}_utc"))
        )
    
    return df
```

---

### 🎯 US-303: Tags Hierarchy Flattening (INTERMEDIATE)
**Goal:** Flatten FullPath hierarchy thành array

**Key Transformations:**
```python
def flatten_tag_hierarchy(df_tags):
    """
    Tags hierarchy flattening:
    FullPath: "subjects/mathematics/algebra"
    → hierarchy_array: ["subjects", "mathematics", "algebra"]
    → hierarchy_level: 3
    → root_tag: "subjects"
    """
    
    df = df_tags.withColumn(
        'hierarchy_array',
        F.split(F.col('FullPath'), '/')
    )
    
    df = df.withColumn(
        'hierarchy_level',
        F.size('hierarchy_array')
    )
    
    df = df.withColumn(
        'root_tag',
        F.element_at('hierarchy_array', 1)
    )
    
    return df
```

---

### 🎯 US-304: Competitions Text Processing (INTERMEDIATE)
**Goal:** Process long text fields (Overview, Rules, Description)

**Key Transformations:**
```python
def process_competition_text(df):
    """
    Text processing:
    - Calculate text lengths
    - Extract keywords (basic NLP)
    - Clean HTML tags nếu có
    - Add readability score
    """
    
    df = df.withColumn(
        'overview_length',
        F.length('Overview')
    )
    
    df = df.withColumn(
        'overview_word_count',
        F.size(F.split('Overview', ' '))
    )
    
    # Basic keyword extraction (top words)
    # Clean HTML nếu có
    
    return df
```

---

## 🚀 Sprint 4: ADVANCED - Gold Layer (KPIs & Analytics)

### Sprint Goal
Build production-ready Gold layer với 10+ KPI tables. Advanced joins, aggregations, window functions, và 360-degree views.

**Difficulty:** ⭐⭐⭐ ADVANCED  
**Duration:** Week 6-7 (10-14 days)

---

### User Stories Overview - Sprint 4

| US ID | Title | KPI Focus | Est. Time |
|-------|-------|-----------|-----------|
| US-401 | Gold Setup - KPI Framework | Framework | 2h |
| US-402 | User 360° View | Users | 3h |
| US-403 | Dataset Performance KPIs | Datasets | 3h |
| US-404 | Competition Analytics | Competitions | 3h |
| US-405 | Kernel Engagement KPIs | Kernels | 3h |
| US-406 | Tag Popularity Index | Tags | 2h |
| US-407 | Cross-Entity Join Tables | All | 4h |
| US-408 | Time Series KPIs | All | 3h |
| US-409 | Leaderboards & Rankings | All | 3h |
| US-410 | Gold Validation & Testing | All | 2h |

**Total:** ~28 giờ (3.5 weeks)

---

### 🎯 US-402: User 360° View (ADVANCED)
**Goal:** Create comprehensive user profile với aggregated metrics

**Key Features:**
```python
def build_user_360_view(spark):
    """
    User 360° View - Comprehensive user profile
    
    Metrics:
    - Total datasets owned
    - Total kernels authored
    - Total views across all content
    - Total votes received
    - Medals earned
    - Activity timeline
    - Engagement score
    """
    
    df_users = spark.read.parquet("silver/users_cleaned")
    df_datasets = spark.read.parquet("silver/datasets_cleaned")
    df_kernels = spark.read.parquet("silver/kernels_cleaned")
    
    # Aggregate datasets metrics
    user_datasets = df_datasets.groupBy('OwnerUserId').agg(
        F.count('Id').alias('total_datasets'),
        F.sum('TotalViews').alias('dataset_views'),
        F.sum('TotalDownloads').alias('dataset_downloads'),
        F.sum('TotalVotes').alias('dataset_votes')
    )
    
    # Aggregate kernels metrics
    user_kernels = df_kernels.groupBy('AuthorUserId').agg(
        F.count('Id').alias('total_kernels'),
        F.sum('TotalViews').alias('kernel_views'),
        F.sum('TotalVotes').alias('kernel_votes')
    )
    
    # Join all metrics
    user_360 = df_users.alias('u') \
        .join(user_datasets.alias('d'), 
              F.col('u.Id') == F.col('d.OwnerUserId'), 
              'left') \
        .join(user_kernels.alias('k'),
              F.col('u.Id') == F.col('k.AuthorUserId'),
              'left')
    
    # Calculate engagement score
    user_360 = user_360.withColumn(
        'engagement_score',
        (F.coalesce('dataset_views', F.lit(0)) + 
         F.coalesce('kernel_views', F.lit(0))) * 0.5 +
        (F.coalesce('dataset_votes', F.lit(0)) + 
         F.coalesce('kernel_votes', F.lit(0))) * 2
    )
    
    return user_360
```

---

### 🎯 US-403: Dataset Performance KPIs (ADVANCED)
**Goal:** Create dataset performance metrics

**Key KPIs:**
```python
def build_dataset_kpis(spark):
    """
    Dataset KPIs:
    - Popularity index (views + downloads + votes)
    - Growth rate (views per day since creation)
    - Engagement rate (votes / views)
    - Medal distribution
    - Top categories by performance
    """
    
    df = spark.read.parquet("silver/datasets_cleaned")
    
    # Calculate days since creation
    df = df.withColumn(
        'days_since_creation',
        F.datediff(F.current_date(), F.col('CreationDate'))
    )
    
    # Popularity index
    df = df.withColumn(
        'popularity_index',
        (F.col('TotalViews') * 1 + 
         F.col('TotalDownloads') * 2 + 
         F.col('TotalVotes') * 3)
    )
    
    # Growth rate
    df = df.withColumn(
        'views_per_day',
        F.col('TotalViews') / F.col('days_since_creation')
    )
    
    # Engagement rate
    df = df.withColumn(
        'engagement_rate',
        F.col('TotalVotes') / F.when(F.col('TotalViews') > 0, F.col('TotalViews')).otherwise(1)
    )
    
    return df
```

---

### 🎯 US-407: Cross-Entity Join Tables (ADVANCED)
**Goal:** Create wide joined tables cho complex analytics

**Key Joins:**
```python
def build_dataset_owner_kernel_view(spark):
    """
    Complex join: Datasets ← Users → Kernels
    
    Use case: Analyze users who both create datasets AND kernels
    """
    
    df_datasets = spark.read.parquet("silver/datasets_cleaned")
    df_users = spark.read.parquet("silver/users_cleaned")
    df_kernels = spark.read.parquet("silver/kernels_cleaned")
    
    # Join datasets với users
    dataset_user = df_datasets.alias('d').join(
        df_users.alias('u'),
        F.col('d.OwnerUserId') == F.col('u.Id'),
        'left'
    ).select(
        F.col('d.Id').alias('dataset_id'),
        F.col('d.TotalViews').alias('dataset_views'),
        F.col('u.Id').alias('user_id'),
        F.col('u.DisplayName'),
        F.col('u.PerformanceTier')
    )
    
    # Join với kernels
    full_view = dataset_user.alias('du').join(
        df_kernels.alias('k'),
        F.col('du.user_id') == F.col('k.AuthorUserId'),
        'left'
    )
    
    return full_view
```

---

### 🎯 US-408: Time Series KPIs (ADVANCED)
**Goal:** Create time-based trend analytics

**Key Metrics:**
```python
def build_time_series_kpis(spark):
    """
    Time series analysis:
    - Monthly dataset creation trends
    - Yearly competition trends
    - Seasonal patterns
    - Growth rates
    """
    
    df_datasets = spark.read.parquet("silver/datasets_cleaned")
    
    # Monthly creation trends
    monthly_trends = df_datasets.groupBy(
        F.year('CreationDate').alias('year'),
        F.month('CreationDate').alias('month')
    ).agg(
        F.count('Id').alias('datasets_created'),
        F.sum('TotalViews').alias('total_views'),
        F.avg('TotalVotes').alias('avg_votes')
    ).orderBy('year', 'month')
    
    # Window function: Calculate MoM growth
    from pyspark.sql.window import Window
    
    window_spec = Window.orderBy('year', 'month')
    
    monthly_trends = monthly_trends.withColumn(
        'prev_month_count',
        F.lag('datasets_created', 1).over(window_spec)
    )
    
    monthly_trends = monthly_trends.withColumn(
        'mom_growth_rate',
        ((F.col('datasets_created') - F.col('prev_month_count')) / 
         F.col('prev_month_count')) * 100
    )
    
    return monthly_trends
```

---

### 🎯 US-409: Leaderboards & Rankings (ADVANCED)
**Goal:** Create ranking tables với window functions

**Key Rankings:**
```python
def build_leaderboards(spark):
    """
    Leaderboards:
    - Top dataset owners (by popularity)
    - Top kernel authors (by engagement)
    - Top countries (by user count)
    - Performance tier rankings
    """
    
    from pyspark.sql.window import Window
    
    df_user_360 = spark.read.parquet("gold/user_360_view")
    
    # Global ranking by engagement score
    window_global = Window.orderBy(F.desc('engagement_score'))
    
    leaderboard = df_user_360.withColumn(
        'global_rank',
        F.row_number().over(window_global)
    )
    
    # Country-level ranking
    window_country = Window.partitionBy('Country').orderBy(F.desc('engagement_score'))
    
    leaderboard = leaderboard.withColumn(
        'country_rank',
        F.row_number().over(window_country)
    )
    
    # Tier-level ranking
    window_tier = Window.partitionBy('PerformanceTier').orderBy(F.desc('engagement_score'))
    
    leaderboard = leaderboard.withColumn(
        'tier_rank',
        F.row_number().over(window_tier)
    )
    
    return leaderboard
```

---

## 📊 Complete Project Summary

### Total Development Time: ~76 giờ (9-10 weeks)

**Sprint Breakdown:**
- Sprint 1 (BASIC): 12h → Bronze layer, setup
- Sprint 2 (INTERMEDIATE): 20h → Silver quality & cleaning
- Sprint 3 (INTERMEDIATE): 16h → Silver transformations
- Sprint 4 (ADVANCED): 28h → Gold KPIs & analytics

### Learning Progression:
1. **BASIC** (Sprint 1): Setup, ingestion, schema management
2. **INTERMEDIATE** (Sprint 2-3): Data quality, transformations, EDA
3. **ADVANCED** (Sprint 4): Complex joins, window functions, KPIs

### Deliverables:
- ✅ 28.1M records processed across 5 tables
- ✅ 3-layer Medallion Architecture (Bronze/Silver/Gold)
- ✅ 10+ Gold KPI tables
- ✅ Reusable Python modules (NO hard-coding)
- ✅ 15+ Jupyter notebooks
- ✅ Comprehensive validation framework

### Technical Skills Covered:
- PySpark DataFrame API
- Schema enforcement & management
- Data quality patterns
- Complex joins & aggregations
- Window functions
- Time series analysis
- Configuration management
- Modular code architecture

**🎓 Ready for production Data Engineering work!**
