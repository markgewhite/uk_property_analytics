# Databricks notebook source
# MAGIC %md
# MAGIC # Notebook 01: Data Ingestion & Schema Design
# MAGIC
# MAGIC ## Data Sources
# MAGIC - **HM Land Registry Price Paid Data** (2018–2025): 7,758,784 transactions across England & Wales
# MAGIC - **ONS Postcode Directory (November 2025)**: 1,584,373 active postcodes for England & Wales, filtered from 2,720,555 total UK postcodes
# MAGIC
# MAGIC ## Key Decisions
# MAGIC - Schema defined explicitly (no inference) — production-grade practice
# MAGIC - ONSPD filtered to active postcodes only (`doterm IS NULL`) and England & Wales (`country_code IN ('E92000001', 'W92000004')`)
# MAGIC - Types cast: lat/long to double, imd_rank to integer
# MAGIC - Join compatibility validated: 99.88% postcode match rate between Land Registry and ONSPD
# MAGIC
# MAGIC ## Outputs
# MAGIC - `workspace.default.land_registry` — Delta table, 7,758,784 rows
# MAGIC - `workspace.default.onspd` — Delta table, 1,584,373 rows

# COMMAND ----------

# Verify uploaded files
# Land Registry
lr_files = dbutils.fs.ls("/Volumes/workspace/default/uk_property_analytics/land_registry/")
print("=== Land Registry Files ===")
for f in lr_files:
    print(f"  {f.name}  ({f.size / 1e6:.1f} MB)")

# ONSPD
onspd_files = dbutils.fs.ls("/Volumes/workspace/default/uk_property_analytics/onspd/")
print(f"\n=== ONSPD Files ({len(onspd_files)} files) ===")
for f in onspd_files[:5]:
    print(f"  {f.name}")
print(f"  ... and {len(onspd_files) - 5} more")

# Boundaries
boundary_files = dbutils.fs.ls("/Volumes/workspace/default/uk_property_analytics/boundaries/")
print("\n=== Boundary Files ===")
for f in boundary_files:
    print(f"  {f.name}  ({f.size / 1e6:.1f} MB)")

# COMMAND ----------

# Cell 2: Define Land Registry schema and read data
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType

# Land Registry Price Paid has no header row - define schema explicitly
lr_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("price", IntegerType(), False),
    StructField("date_of_transfer", DateType(), False),
    StructField("postcode", StringType(), True),
    StructField("property_type", StringType(), True),
    StructField("old_new", StringType(), True),
    StructField("duration", StringType(), True),
    StructField("paon", StringType(), True),
    StructField("saon", StringType(), True),
    StructField("street", StringType(), True),
    StructField("locality", StringType(), True),
    StructField("town_city", StringType(), True),
    StructField("district", StringType(), True),
    StructField("county", StringType(), True),
    StructField("ppd_category", StringType(), True),
    StructField("record_status", StringType(), True),
])

df_lr = (
    spark.read
    .schema(lr_schema)
    .option("header", "false")
    .csv("/Volumes/workspace/default/uk_property_analytics/land_registry/pp-*.csv")
)

print(f"Total Land Registry records: {df_lr.count():,}")
df_lr.printSchema()
df_lr.show(5, truncate=False)

# COMMAND ----------

# Cell 3: Read ONSPD - select only columns we need
df_onspd_raw = (
    spark.read
    .option("header", "true")
    .csv("/Volumes/workspace/default/uk_property_analytics/onspd/ONSPD_NOV_2025_UK_*.csv")
)

# Check what columns are available
print(f"Total ONSPD columns: {len(df_onspd_raw.columns)}")
print(f"Total ONSPD rows: {df_onspd_raw.count():,}")
print("\nAll columns:")
print(df_onspd_raw.columns)

# COMMAND ----------

# Cell 4: Select and rename key ONSPD columns
df_onspd = (
    df_onspd_raw
    .select(
        "pcds",        # Postcode (spaced format, e.g. "LE12 6XT")
        "dointr",      # Date of introduction
        "doterm",      # Date of termination (null = still active)
        "lad25cd",     # Local Authority District code
        "rgn25cd",     # Region code (E12000001 etc.)
        "ctry25cd",    # Country code (E/W/S/N)
        "lat",         # Latitude
        "long",        # Longitude
        "imd20ind",    # Index of Multiple Deprivation rank
        "ruc21ind",    # Rural/Urban classification
        "lsoa21cd",    # Lower Super Output Area
        "msoa21cd",    # Middle Super Output Area
    )
    .withColumnRenamed("pcds", "postcode")
    .withColumnRenamed("lad25cd", "local_authority_code")
    .withColumnRenamed("rgn25cd", "region_code")
    .withColumnRenamed("ctry25cd", "country_code")
    .withColumnRenamed("imd20ind", "imd_rank")
    .withColumnRenamed("ruc21ind", "rural_urban")
)

print(f"ONSPD selected rows: {df_onspd.count():,}")
df_onspd.printSchema()
df_onspd.show(5, truncate=False)

# COMMAND ----------

# Cell 5: Cast ONSPD types and filter to active England & Wales postcodes
from pyspark.sql.functions import col

df_onspd = (
    df_onspd
    .withColumn("lat", col("lat").cast("double"))
    .withColumn("long", col("long").cast("double"))
    .withColumn("imd_rank", col("imd_rank").cast("integer"))
    .filter(col("doterm").isNull())          # Active postcodes only
    .filter(col("country_code").isin(        # England and Wales only
        "E92000001", "W92000004"
    ))
    .drop("dointr", "doterm")                # No longer needed
)

print(f"Active England & Wales postcodes: {df_onspd.count():,}")
df_onspd.printSchema()

# COMMAND ----------

# Cell 6: Register as SQL views and run initial exploration
df_lr.createOrReplaceTempView("land_registry")
df_onspd.createOrReplaceTempView("onspd")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 7: Land Registry overview
# MAGIC SELECT 
# MAGIC     COUNT(*)                                    AS total_records,
# MAGIC     COUNT(DISTINCT transaction_id)              AS unique_transactions,
# MAGIC     MIN(date_of_transfer)                       AS earliest_date,
# MAGIC     MAX(date_of_transfer)                       AS latest_date,
# MAGIC     COUNT(DISTINCT postcode)                    AS unique_postcodes,
# MAGIC     FORMAT_NUMBER(AVG(price), 0)                AS avg_price,
# MAGIC     FORMAT_NUMBER(PERCENTILE_APPROX(price, 0.5), 0) AS median_price,
# MAGIC     SUM(CASE WHEN postcode IS NULL THEN 1 ELSE 0 END) AS null_postcodes,
# MAGIC     SUM(CASE WHEN price IS NULL THEN 1 ELSE 0 END)    AS null_prices
# MAGIC FROM land_registry

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 8: ONSPD overview
# MAGIC SELECT
# MAGIC     COUNT(*)                            AS total_postcodes,
# MAGIC     COUNT(DISTINCT local_authority_code) AS unique_local_authorities,
# MAGIC     COUNT(DISTINCT region_code)         AS unique_regions,
# MAGIC     SUM(CASE WHEN lat IS NULL THEN 1 ELSE 0 END) AS null_coordinates,
# MAGIC     SUM(CASE WHEN imd_rank IS NULL THEN 1 ELSE 0 END) AS null_imd
# MAGIC FROM onspd

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 9: Join compatibility check
# MAGIC SELECT
# MAGIC     COUNT(*)                                              AS total_lr_with_postcode,
# MAGIC     SUM(CASE WHEN o.postcode IS NOT NULL THEN 1 ELSE 0 END) AS matched_to_onspd,
# MAGIC     SUM(CASE WHEN o.postcode IS NULL THEN 1 ELSE 0 END)     AS unmatched
# MAGIC FROM land_registry lr
# MAGIC LEFT JOIN onspd o ON TRIM(lr.postcode) = TRIM(o.postcode)
# MAGIC WHERE lr.postcode IS NOT NULL

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 10: Save as Delta tables
# MAGIC CREATE OR REPLACE TABLE workspace.default.land_registry AS
# MAGIC SELECT * FROM land_registry;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.default.onspd AS
# MAGIC SELECT * FROM onspd;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 11: Confirm Delta tables
# MAGIC SELECT 'land_registry' AS table_name, COUNT(*) AS rows FROM workspace.default.land_registry
# MAGIC UNION ALL
# MAGIC SELECT 'onspd', COUNT(*) FROM workspace.default.onspd