# Real-World Large-Scale Data Processing and Analysis using PySpark

**Student Name:** Sagar Shekhar Pujari  
**USN:** `4SF25CI134`  
**Environment:** Google Colab | PySpark `3.5.3` | Java 17

---

## Problem Statement
This mini project demonstrates end-to-end large-scale data engineering using **Apache Spark (PySpark)** on a real-world dataset exceeding 1 GB. The pipeline covers dataset ingestion, safe CSV parsing, corrupted record detection, schema validation, exploratory data quality checks, 11 meaningful transformations, null and duplicate handling, and storing the processed output in the industry-standard **Parquet** format.

---

## Dataset Details
* **Dataset Name:** US Accidents (2016–2023) – `US_Accidents_March23.csv`
* **Source URL:** [Download CSV directly](https://huggingface.co/datasets/ch1khang/us-accidents-2016-2023/resolve/main/US_Accidents_March23.csv?download=true) *(Not uploaded to GitHub due to size)*
* **Original File Size:** `2.85 GB`
* **Total Records:** `7,728,394` rows
* **Columns:** `46` raw columns → `56` final columns after feature engineering and cleaning

---

## Steps Performed

### 1. Environment Setup & Safe CSV Reading
* Configured Google Colab with OpenJDK 17 and pinned **PySpark 3.5.3** (`spark.driver.memory=8g`, `spark.sql.shuffle.partitions=32`, UTC timezone).
* Read the CSV using **`PERMISSIVE` mode** with `columnNameOfCorruptRecord="_corrupt_record"` so malformed rows could be audited without crashing (`FAILFAST`) or silently dropping data (`DROPMALFORMED`).
* **Result:** `0` corrupted records found out of `7,728,394` rows.

### 2. Custom Schema Validation
Defined an explicit `StructType` schema to replace `inferSchema=True` and avoid an extra full-file scan:
* `Start_Time`, `End_Time`, `Weather_Timestamp` → `TimestampType`
* `Zipcode`, `ID` → `StringType` (preserves leading zeros like `02134` and ZIP+4 codes)
* `Severity` → `IntegerType`
* Weather metrics & GPS coordinates → `DoubleType`
* 13 road-feature flags (`Amenity`, `Crossing`, `Traffic_Signal`, etc.) → `BooleanType`

### 3. Data Quality Checks
* Audited nulls across all columns (`12,840,498` total raw null cells).
* Checked for duplicates (`0` full duplicate rows, `0` duplicate IDs).
* Ran range checks and caught invalid sensor outliers: `22` temperature, `450` pressure, `15` visibility, and `34` wind speed violations.

### 4. Meaningful Transformations (11 Applied)
1. **Column Renaming:** Replaced special characters/units (`Temperature(F)` → `Temperature_F`, etc.).
2. **String Normalization:** Uppercased/trimmed `State`, title-cased `City`, standardized `Wind_Direction` (`NORTH` → `N`, `VARIABLE` → `VAR`, etc.).
3. **Date/Time Extraction:** Derived `Start_Date`, `Accident_Year`, `Accident_Month`, `Accident_DayOfWeek`, and `Accident_Hour`.
4. **Duration Calculation:** Computed `Duration_Min` from `Start_Time` and `End_Time`.
5. **Conditional Business Logic:** Mapped `Severity_Label` (Low/Moderate/High/Severe impact), `Is_Weekend`, and `Is_Rush_Hour`.
6. **Lineage Literal:** Added `Source_Dataset = "US_Accidents_March23"`.
7. **Unit Conversion:** Added `Temperature_C`.
8. **Dropped Constant Columns:** Removed `Country` and `Turning_Loop` (only 1 distinct value each).
9. **Aggregations:** Computed accident counts, average severity, and average duration by `State` and `Accident_Hour`.
10. **Window Functions:** Ranked top 3 cities per state (`dense_rank()`) and calculated a 3-month rolling average of accidents.
11. **Filtered Report:** Built a compact report of high-impact accidents (`Severity >= 3`).

### 5. Null Handling & Duplicate Removal
* Converted out-of-range weather sensor readings to `null` before imputation.
* Filled missing numeric weather columns using medians (`Temperature_F: 64.0`, `Humidity_pct: 67.0`, `Pressure_in: 29.86`, `Visibility_mi: 10.0`, `Wind_Speed_mph: 7.0`) and added a **`Has_Weather_Gap`** boolean flag to preserve transparency.
* Filled `Precipitation_in` nulls with `0.0` and missing text columns with `"Unknown"`.
* **Intentional Nulls Kept:** Left `End_Lat`, `End_Lng` (`3,402,762` each), `Weather_Timestamp` (`120,228`), and `Wind_Chill_F` (`1,999,019`) as nulls to avoid unnecessarily deleting valid accident records.
* **Duplicates:** Verified `0` duplicates removed (`7,728,394` rows before and after `dropDuplicates()`).

### 6. Final Validation & Parquet Output
| Metric | Original | Final |
| :--- | :---: | :---: |
| **Rows** | 7,728,394 | 7,728,394 |
| **Columns** | 46 | 56 |
| **Total Null Cells** | 12,840,498 | 8,924,771 |
| **Duplicate Rows** | 0 | 0 |

* Saved as Snappy-compressed Parquet in `output/us_accidents_clean_parquet` (32 part files + `_SUCCESS`).
* **Storage Reduction:** `2.85 GB` (CSV) → **`0.83 GB` (Parquet)** — a **~71% reduction**.
* Verified row count, column names, and schema types match identically after reading back with `spark.read.parquet()`.
* Verified **predicate pushdown** in the physical execution plan (`explain()`) for `State = 'CA'` and `Accident_Year = 2021`.

### Parquet Output Screenshots
![Parquet Output 1](parquet_output%20(1).png)
![Parquet Output 2](parquet_output%20(2).png)
![Parquet Output 3](parquet_output%20(3).png)
![Parquet Output 4](parquet_output%20(4).png)
![Parquet Output 5](parquet_output%20(5).png)
![Parquet Output 6](parquet_output%20(6).png)

---

## Why Parquet Over CSV?
* **Columnar Storage:** Reads only queried columns instead of scanning every full row.
* **Compression:** Similar values are stored together, reducing disk size by ~71% with Snappy.
* **Predicate Pushdown:** Per-chunk min/max metadata lets Spark skip irrelevant data blocks.
* **Schema Preservation:** Stores exact data types (timestamps, integers, booleans) natively—no re-inference required.

---

## Challenges Faced & Resolutions
1. **Spark 4 Strict ANSI Casting:** Pinned PySpark to **`3.5.3`** to prevent breaking changes in timestamp/numeric cast behavior.
2. **Colab Memory Limits on 7.7M Rows:** Used `StorageLevel.MEMORY_AND_DISK` persistence and freed unused DataFrames with `.unpersist()`.

---

## Key Conclusions
* **Busiest States:** California (`1,741,433`), Florida (`880,192`), and Texas (`582,837`).
* **Peak Hours:** Weekday commute windows show sharp spikes at **7–8 AM** (`587,472` / `577,576` accidents) and **4–5 PM** (`581,969` / `576,015` accidents).
* The cleaned Parquet pipeline is significantly smaller, faster to query, and ready for downstream analytics.
