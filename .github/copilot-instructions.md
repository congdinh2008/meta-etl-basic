# GitHub Copilot Instructions - Meta ETL Basic Project

## Ngôn ngữ & Phong cách Giao tiếp

- **Ngôn ngữ:** Luôn phản hồi bằng **tiếng Việt**
- **Comment code:** Luôn viết comment giải thích chi tiết bằng **tiếng Việt**
- **Tư duy:** Chia nhỏ vấn đề thành các bước logic, giải thích từng bước
- **Cập nhật code:** Khi được yêu cầu update/fix code:
  - Chỉ update trực tiếp vào code hiện tại
  - KHÔNG tạo hàm mới với tên `updated_`, `enhanced_`, `optimized_`
  - KHÔNG thêm comment dạng `# Updated logic`, `# Enhanced version`
  - Chỉ cần sửa code gốc để hoạt động đúng

---

## Project Context

This is a **Data Engineering educational project** using Meta Kaggle datasets to demonstrate professional ETL (Extract, Transform, Load) workflows with PySpark and Pandas.

**Primary Goal:** Build a complete, production-ready data processing pipeline following data engineering best practices.

**Target Audience:** Data Engineering students learning advanced Python, PySpark, and modern data processing techniques.

---

## Tech Stack & Framework Preferences

- **Primary Framework:** PySpark for large-scale data processing
- **Alternative:** Pandas for smaller datasets or quick analysis
- **Python Version:** 3.8+
- **Output Format:** Parquet (preferred) for optimized storage and querying
- **Development Environment:** Jupyter Notebook (.ipynb) for interactive development

---

## Code Style & Standards

### General Python

- Follow **PEP 8** style guidelines
- Use **type hints** for function parameters and return values
- Write **docstrings** for all functions (Google-style, **bằng tiếng Việt**)
- Prefer **explicit over implicit** variable naming
- Use **f-strings** for string formatting
- **Comment bằng tiếng Việt** để giải thích:
  - Logic phức tạp
  - Các quyết định thiết kế
  - Tại sao chọn approach này thay vì approach khác
  - Business context của transformation

### PySpark-Specific

- Always use **DataFrame API** (prefer over RDD)
- Use **column expressions** (`F.col()`, `F.when()`) instead of string column names
- Apply **lazy evaluation** principles - explain transformations vs actions
- Use `.cache()` or `.persist()` judiciously for reused DataFrames
- Always call `.explain()` for complex queries during development

### Data Engineering Best Practices

- **Schema validation:** Always define and enforce schemas explicitly
- **Null handling:** Document strategy (drop/impute/flag) with comments
- **Partitioning:** Suggest optimal partitioning strategies for large datasets
- **Performance:** Use broadcasting for small lookup tables in joins
- **Idempotency:** Design transformations to be repeatable and safe

---

## Project Structure Guidelines

When generating code, follow this pipeline structure:

```python
# 1. Data Reading & Schema Validation
# - Load CSV files with schema inference
# - Display schema, row counts, sample data
# - Validate data types and structure

# 2. Exploratory Data Analysis (EDA)
# - Statistical summaries
# - Distribution analysis
# - Pattern detection
# - Document insights as comments

# 3. Data Quality Checks
# - Null value analysis per column
# - Duplicate detection using primary keys
# - Data type validation
# - Outlier detection

# 4. Data Cleaning
# - Handle missing values (with strategy justification)
# - Remove duplicates
# - Standardize formats (dates, strings)

# 5. Data Transformation
# - Date/timestamp normalization
# - String parsing and cleaning
# - Array/list explosion for tags
# - Feature engineering

# 6. Data Enrichment
# - Joins between datasets
# - Aggregations for KPIs
# - Derived metrics calculation

# 7. Data Persistence
# - Save to Parquet with appropriate partitioning
# - Include data validation post-save
```

---

## Dataset-Specific Context

This project works with **Meta Kaggle datasets**:

1. **`Datasets.csv`** - Information about Kaggle datasets
   - Key columns: `Id`, `Slug`, `OwnerUserId`, `CreationDate`, `Tags`
   
2. **`Competitions.csv`** - Competition information
   - Key columns: `Id`, `Slug`, `EnabledDate`, `DeadlineDate`
   
3. **`Users.csv`** - User account information
   - Key columns: `Id`, `UserName`, `DisplayName`, `Tier`

4. **`Kernels.csv`** (optional) - Notebook/script information

5. **`Tags.csv`** (optional) - Tag metadata

**Common Join Keys:**
- `Datasets.OwnerUserId` → `Users.Id`
- `Competitions.Id` (for competition-related analysis)

---

## KPI Requirements

When building transformations, prioritize these business metrics:

1. **Dataset Metrics:**
   - Count of datasets per owner
   - Dataset creation trends over time
   - Most popular tags (top 20)

2. **Competition Metrics:**
   - Competitions per year
   - Active vs inactive status distribution

3. **User Metrics:**
   - User tier distribution
   - Top contributors by dataset count

---

## Code Generation Preferences

### When I ask for data reading:
```python
# Provide complete example with:
# - Explicit schema definition (StructType)
# - Error handling for missing files
# - Schema validation output
# - Sample data display
# - All comments in Vietnamese explaining each step
```

### When I ask for EDA:
```python
# Include:
# - Statistical summaries (.describe())
# - Null value counts
# - Unique value counts for categorical columns
# - Distribution visualizations (if Matplotlib/Seaborn available)
# - Insight comments after each analysis (in Vietnamese)
```

### When I ask for transformations:
```python
# Always include:
# - Input/output schema comments (in Vietnamese)
# - Transformation logic explanation (in Vietnamese)
# - Sample before/after data
# - Performance considerations (explained in Vietnamese)
```

### When I ask for joins:
```python
# Specify:
# - Join type (inner/left/right/outer) with justification (in Vietnamese)
# - Join keys explicitly
# - Column aliasing to avoid conflicts
# - Row count validation before/after join
```

### When I ask to UPDATE/FIX code:
```python
# CRITICAL RULES:
# ❌ DON'T create new functions with names like:
#    - calculate_kpi_updated()
#    - process_data_enhanced()
#    - transform_optimized()
# ❌ DON'T add comments like:
#    - # Updated logic
#    - # Enhanced version
#    - # Optimized code
# ✅ DO:
#    - Directly modify the existing function
#    - Keep the original function name
#    - Update the logic to work correctly
#    - Add comments only if explaining NEW logic (in Vietnamese)
```

---

## Documentation Standards

- **Comments:** Explain WHY, not WHAT. The code should be self-explanatory.
- **Language:** All comments and docstrings MUST be in **Vietnamese**
- **Markdown cells:** Use in Jupyter notebooks to separate pipeline stages (in Vietnamese)
- **Error messages:** Provide helpful, actionable error messages (in Vietnamese when possible)
- **Logging:** Suggest logging statements for production pipelines
- **Step-by-step thinking:** When solving complex problems, break down into logical steps and explain each step

---

## Anti-Patterns to Avoid

❌ **Don't:**
- Use `collect()` on large DataFrames without limiting rows
- Perform multiple passes over data when one pass is sufficient
- Hard-code file paths (use variables/config)
- Ignore null handling strategies
- Use `toPandas()` on large datasets without sampling first
- Write CSV when Parquet is more appropriate

✅ **Do:**
- Use `.show(n, truncate=False)` for debugging
- Apply filters early in the pipeline (predicate pushdown)
- Use `.printSchema()` after transformations
- Document assumptions and data quality decisions
- Suggest optimization opportunities in comments

---

## Learning Objectives Alignment

When generating code or suggestions, keep these educational goals in mind:

1. **Professional workflow:** Code should demonstrate industry-standard ETL practices
2. **Best practices:** Emphasize schema enforcement, null handling, deduplication
3. **Performance awareness:** Comment on optimization opportunities
4. **Explainability:** Code should be learning material - include educational comments
5. **Real-world applicability:** Solutions should be production-ready, not just academic

---

## Testing & Validation

Suggest validation checks after each major transformation:

```python
# Example validation pattern
print(f"Input rows: {df_input.count()}")
print(f"Output rows: {df_output.count()}")
print(f"Null values in key column: {df_output.filter(F.col('key').isNull()).count()}")
assert df_output.count() > 0, "Output DataFrame is empty!"
```

---

## Performance Optimization Hints

When working with large datasets, suggest:

- **Caching strategy:** Which DataFrames to cache and when to unpersist
- **Partition tuning:** Optimal number of partitions based on data size
- **Broadcast joins:** When to use `broadcast()` hint
- **Column pruning:** Select only necessary columns early
- **Filter pushdown:** Apply filters before expensive operations

---

## Output Format Preferences

### For Parquet:
```python
# Include:
# - Partitioning column(s) with justification
# - Compression codec (snappy/gzip)
# - Write mode (overwrite/append/error)
# - Post-write validation
```

### For Reports:
```python
# Generate summary statistics in this format:
# - Pipeline stage name
# - Input/output row counts
# - Key transformations applied
# - Data quality metrics
# - Processing time (if applicable)
```

---

## Additional Context

- **Instructor perspective:** As a Trainer Leader, I expect code that can be used as teaching material with clear explanations
- **Expert level:** Don't oversimplify - use advanced PySpark features when appropriate, but explain them
- **Production readiness:** Code should be modular, testable, and maintainable
- **Documentation:** Every major decision should be justified (e.g., "Using left join here because we want to preserve all datasets even if owner information is missing")

---

## Example Interaction Style

**When I write:** "Read the datasets"

**Copilot should suggest:**
```python
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

# Khởi tạo Spark session với cấu hình tối ưu
spark = SparkSession.builder \
    .appName("Meta Kaggle ETL") \
    .config("spark.sql.adaptive.enabled", "true") \
    .getOrCreate()

# Định nghĩa schema cho Datasets.csv
# - Sử dụng schema tường minh để đảm bảo data type chính xác
# - Id là primary key nên không cho phép null (False)
datasets_schema = StructType([
    StructField("Id", IntegerType(), False),
    StructField("Slug", StringType(), True),
    StructField("OwnerUserId", IntegerType(), True),
    # ... complete schema
])

# Đọc dữ liệu với schema enforcement
# - header=true: dòng đầu tiên là tên cột
# - schema được định nghĩa sẵn để tránh type inference sai
df_datasets = spark.read \
    .option("header", "true") \
    .schema(datasets_schema) \
    .csv("data/meta/raw/Datasets.csv")

# Validation: Kiểm tra dữ liệu đã load thành công
print(f"✓ Đã load {df_datasets.count()} datasets")
df_datasets.printSchema()
df_datasets.show(5, truncate=False)
```

**When I write:** "Update hàm calculate_kpi"

**Copilot should:**
```python
# ❌ WRONG - Don't do this:
def calculate_kpi_updated(df):
    # Updated logic
    ...

# ✅ CORRECT - Do this instead:
def calculate_kpi(df):
    # Tính toán KPI dựa trên aggregation
    # Sử dụng groupBy để nhóm theo owner
    result = df.groupBy("owner_id") \
        .agg(
            F.count("dataset_id").alias("total_datasets"),
            F.max("created_date").alias("last_created")
        )
    return result
```

---

## Summary

This repository is an **educational Data Engineering project** focused on teaching professional ETL workflows. Code should be:
- **Production-quality** but **pedagogically clear**
- **Optimized** with **explanations of optimization strategies**
- **Complete** from data ingestion to final output
- **Well-documented** with inline comments and markdown cells

Focus on demonstrating **expert-level Data Engineering practices** suitable for teaching advanced Python and PySpark to aspiring data engineers.
