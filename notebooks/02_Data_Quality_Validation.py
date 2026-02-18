# Databricks notebook source
# MAGIC %md
# MAGIC # Notebook 02: Data Quality & Validation Framework
# MAGIC
# MAGIC ## Quality Dimensions Assessed
# MAGIC - **Completeness**: Null/empty rates across all critical columns — all within threshold
# MAGIC - **Uniqueness**: Transaction ID verified 100% unique across 7.76M records
# MAGIC - **Referential integrity**: 99.88% postcode match rate between Land Registry and ONSPD
# MAGIC - **Statistical outliers**: IQR-based detection stratified by property type using Tukey fences (1.5x mild, 3x extreme)
# MAGIC - **Temporal consistency**: Monthly volume analysis with LAG window functions, anomalies classified as KNOWN_EVENT / INVESTIGATE / MONITOR / DATA_LAG
# MAGIC
# MAGIC ## Key Findings
# MAGIC - Core fields (transaction_id, price, date, property_type) are 100% complete
# MAGIC - Volume anomalies are fully attributable to COVID-19 lockdowns, stamp duty policy changes, and data publication lag
# MAGIC - Data from August 2025 onwards should be treated as provisional due to Land Registry reporting delays
# MAGIC - Type O (Other) property transactions show higher outlier rates (11.1%) reflecting genuine heterogeneity in that category
# MAGIC
# MAGIC ## Recommendation
# MAGIC Data is fit for analytical use. Apply date filter to exclude provisional months (post July 2025) for trend analysis. No systemic quality issues identified.

# COMMAND ----------

# Cell 1: Load Delta tables
df_lr = spark.table("workspace.default.land_registry")
df_onspd = spark.table("workspace.default.onspd")

df_lr.createOrReplaceTempView("land_registry")
df_onspd.createOrReplaceTempView("onspd")

print(f"Land Registry: {df_lr.count():,} rows")
print(f"ONSPD: {df_onspd.count():,} rows")

# COMMAND ----------

# DBTITLE 1,Cell 2: Completeness checks — null/empty rates per column
# MAGIC %sql
# MAGIC -- Cell 2: Completeness checks — null/empty rates per column
# MAGIC SELECT
# MAGIC     'land_registry' AS dataset,
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN transaction_id IS NULL THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_null_transaction_id,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN price IS NULL THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_null_price,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN date_of_transfer IS NULL THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_null_date,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN postcode IS NULL OR TRIM(postcode) = '' THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_null_postcode,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN property_type IS NULL THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_null_property_type,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN town_city IS NULL OR TRIM(town_city) = '' THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_null_town_city,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN district IS NULL OR TRIM(district) = '' THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_null_district,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN county IS NULL OR TRIM(county) = '' THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_null_county

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 3: Price outlier detection using statistical thresholds
# MAGIC WITH price_stats AS (
# MAGIC     SELECT
# MAGIC         property_type,
# MAGIC         PERCENTILE_APPROX(price, 0.25) AS q1,
# MAGIC         PERCENTILE_APPROX(price, 0.50) AS median,
# MAGIC         PERCENTILE_APPROX(price, 0.75) AS q3,
# MAGIC         PERCENTILE_APPROX(price, 0.75) - PERCENTILE_APPROX(price, 0.25) AS iqr
# MAGIC     FROM land_registry
# MAGIC     WHERE price > 0
# MAGIC     GROUP BY property_type
# MAGIC ),
# MAGIC flagged AS (
# MAGIC     SELECT
# MAGIC         lr.*,
# MAGIC         ps.q1,
# MAGIC         ps.q3,
# MAGIC         ps.iqr,
# MAGIC         CASE 
# MAGIC             WHEN lr.price < ps.q1 - 3.0 * ps.iqr THEN 'extreme_low'
# MAGIC             WHEN lr.price > ps.q3 + 3.0 * ps.iqr THEN 'extreme_high'
# MAGIC             WHEN lr.price < ps.q1 - 1.5 * ps.iqr THEN 'mild_low'
# MAGIC             WHEN lr.price > ps.q3 + 1.5 * ps.iqr THEN 'mild_high'
# MAGIC             ELSE 'normal'
# MAGIC         END AS outlier_flag
# MAGIC     FROM land_registry lr
# MAGIC     JOIN price_stats ps ON lr.property_type = ps.property_type
# MAGIC )
# MAGIC SELECT
# MAGIC     property_type,
# MAGIC     FORMAT_NUMBER(q1, 0) AS q1,
# MAGIC     FORMAT_NUMBER(q3, 0) AS q3,
# MAGIC     FORMAT_NUMBER(iqr, 0) AS iqr,
# MAGIC     COUNT(*) AS total,
# MAGIC     SUM(CASE WHEN outlier_flag = 'normal' THEN 1 ELSE 0 END) AS normal,
# MAGIC     SUM(CASE WHEN outlier_flag = 'mild_high' THEN 1 ELSE 0 END) AS mild_high,
# MAGIC     SUM(CASE WHEN outlier_flag = 'extreme_high' THEN 1 ELSE 0 END) AS extreme_high,
# MAGIC     SUM(CASE WHEN outlier_flag = 'mild_low' THEN 1 ELSE 0 END) AS mild_low,
# MAGIC     SUM(CASE WHEN outlier_flag = 'extreme_low' THEN 1 ELSE 0 END) AS extreme_low,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN outlier_flag != 'normal' THEN 1 ELSE 0 END) / COUNT(*), 2) AS pct_outlier
# MAGIC FROM flagged
# MAGIC GROUP BY property_type, q1, q3, iqr
# MAGIC ORDER BY property_type

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 4: Temporal consistency — monthly transaction volumes
# MAGIC WITH monthly_volumes AS (
# MAGIC     SELECT
# MAGIC         DATE_TRUNC('month', date_of_transfer) AS month,
# MAGIC         COUNT(*) AS transactions,
# MAGIC         FORMAT_NUMBER(ROUND(AVG(price), 0), 0) AS avg_price,
# MAGIC         FORMAT_NUMBER(PERCENTILE_APPROX(price, 0.5), 0) AS median_price
# MAGIC     FROM land_registry
# MAGIC     GROUP BY DATE_TRUNC('month', date_of_transfer)
# MAGIC ),
# MAGIC with_change AS (
# MAGIC     SELECT
# MAGIC         month,
# MAGIC         transactions,
# MAGIC         avg_price,
# MAGIC         median_price,
# MAGIC         LAG(transactions) OVER (ORDER BY month) AS prev_month_txns,
# MAGIC         ROUND(100.0 * (transactions - LAG(transactions) OVER (ORDER BY month)) 
# MAGIC             / LAG(transactions) OVER (ORDER BY month), 1) AS pct_change_mom
# MAGIC     FROM monthly_volumes
# MAGIC )
# MAGIC SELECT *
# MAGIC FROM with_change
# MAGIC ORDER BY month

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 5: Flag months with extreme volume changes and classify cause
# MAGIC WITH monthly_volumes AS (
# MAGIC     SELECT
# MAGIC         DATE_TRUNC('month', date_of_transfer) AS month,
# MAGIC         COUNT(*) AS transactions
# MAGIC     FROM land_registry
# MAGIC     GROUP BY DATE_TRUNC('month', date_of_transfer)
# MAGIC ),
# MAGIC with_change AS (
# MAGIC     SELECT
# MAGIC         month,
# MAGIC         transactions,
# MAGIC         LAG(transactions) OVER (ORDER BY month) AS prev_month_txns,
# MAGIC         ROUND(100.0 * (transactions - LAG(transactions) OVER (ORDER BY month)) 
# MAGIC             / LAG(transactions) OVER (ORDER BY month), 1) AS pct_change
# MAGIC     FROM monthly_volumes
# MAGIC )
# MAGIC SELECT 
# MAGIC     month,
# MAGIC     transactions,
# MAGIC     pct_change,
# MAGIC     CASE
# MAGIC         WHEN month >= '2025-08-01' THEN 'DATA_LAG — recent months likely incomplete'
# MAGIC         WHEN month = '2020-04-01' THEN 'KNOWN_EVENT — COVID-19 lockdown'
# MAGIC         WHEN month = '2021-06-01' THEN 'KNOWN_EVENT — stamp duty holiday deadline'
# MAGIC         WHEN month = '2021-07-01' THEN 'KNOWN_EVENT — post stamp duty holiday drop'
# MAGIC         WHEN month = '2021-09-01' THEN 'KNOWN_EVENT — tapered stamp duty relief deadline'
# MAGIC         WHEN month = '2021-10-01' THEN 'KNOWN_EVENT — post tapered relief drop'
# MAGIC         WHEN month = '2025-03-01' THEN 'KNOWN_EVENT — stamp duty threshold change deadline'
# MAGIC         WHEN month = '2025-04-01' THEN 'KNOWN_EVENT — post stamp duty change drop'
# MAGIC         WHEN ABS(pct_change) > 40 THEN 'INVESTIGATE — unexplained large volume shift'
# MAGIC         WHEN ABS(pct_change) > 25 THEN 'MONITOR — notable volume shift'
# MAGIC         ELSE 'NORMAL'
# MAGIC     END AS quality_flag
# MAGIC FROM with_change
# MAGIC WHERE ABS(pct_change) > 25 OR month >= '2025-08-01'
# MAGIC ORDER BY month

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 6: Referential integrity — Land Registry postcodes vs ONSPD
# MAGIC WITH integrity_check AS (
# MAGIC     SELECT
# MAGIC         lr.postcode AS lr_postcode,
# MAGIC         o.postcode AS onspd_postcode
# MAGIC     FROM land_registry lr
# MAGIC     LEFT JOIN onspd o ON TRIM(lr.postcode) = TRIM(o.postcode)
# MAGIC     WHERE lr.postcode IS NOT NULL
# MAGIC )
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_with_postcode,
# MAGIC     SUM(CASE WHEN onspd_postcode IS NOT NULL THEN 1 ELSE 0 END) AS matched,
# MAGIC     SUM(CASE WHEN onspd_postcode IS NULL THEN 1 ELSE 0 END) AS unmatched,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN onspd_postcode IS NOT NULL THEN 1 ELSE 0 END) 
# MAGIC         / COUNT(*), 2) AS match_rate_pct,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN onspd_postcode IS NULL THEN 1 ELSE 0 END) 
# MAGIC         / COUNT(*), 3) AS unmatch_rate_pct
# MAGIC FROM integrity_check

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 7: Dynamic Data Quality Scorecard
# MAGIC WITH completeness AS (
# MAGIC     SELECT
# MAGIC         COUNT(*) AS total_rows,
# MAGIC         ROUND(100.0 * SUM(CASE WHEN transaction_id IS NULL THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_null_txn_id,
# MAGIC         ROUND(100.0 * SUM(CASE WHEN price IS NULL THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_null_price,
# MAGIC         ROUND(100.0 * SUM(CASE WHEN date_of_transfer IS NULL THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_null_date,
# MAGIC         ROUND(100.0 * SUM(CASE WHEN postcode IS NULL OR TRIM(postcode) = '' THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_null_postcode,
# MAGIC         ROUND(100.0 * SUM(CASE WHEN property_type IS NULL THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_null_prop_type
# MAGIC     FROM land_registry
# MAGIC ),
# MAGIC uniqueness AS (
# MAGIC     SELECT
# MAGIC         COUNT(*) AS total_rows,
# MAGIC         COUNT(DISTINCT transaction_id) AS unique_txn_ids
# MAGIC     FROM land_registry
# MAGIC ),
# MAGIC referential AS (
# MAGIC     SELECT
# MAGIC         COUNT(*) AS total_with_postcode,
# MAGIC         SUM(CASE WHEN o.postcode IS NOT NULL THEN 1 ELSE 0 END) AS matched
# MAGIC     FROM land_registry lr
# MAGIC     LEFT JOIN onspd o ON TRIM(lr.postcode) = TRIM(o.postcode)
# MAGIC     WHERE lr.postcode IS NOT NULL
# MAGIC ),
# MAGIC outliers AS (
# MAGIC     SELECT
# MAGIC         ROUND(100.0 * SUM(CASE WHEN outlier_flag != 'normal' THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_outlier_overall
# MAGIC     FROM (
# MAGIC         SELECT
# MAGIC             lr.price,
# MAGIC             CASE 
# MAGIC                 WHEN lr.price < ps.q1 - 1.5 * ps.iqr THEN 'low'
# MAGIC                 WHEN lr.price > ps.q3 + 1.5 * ps.iqr THEN 'high'
# MAGIC                 ELSE 'normal'
# MAGIC             END AS outlier_flag
# MAGIC         FROM land_registry lr
# MAGIC         JOIN (
# MAGIC             SELECT
# MAGIC                 property_type,
# MAGIC                 PERCENTILE_APPROX(price, 0.25) AS q1,
# MAGIC                 PERCENTILE_APPROX(price, 0.75) AS q3,
# MAGIC                 PERCENTILE_APPROX(price, 0.75) - PERCENTILE_APPROX(price, 0.25) AS iqr
# MAGIC             FROM land_registry WHERE price > 0
# MAGIC             GROUP BY property_type
# MAGIC         ) ps ON lr.property_type = ps.property_type
# MAGIC     )
# MAGIC ),
# MAGIC temporal AS (
# MAGIC     SELECT
# MAGIC         SUM(CASE WHEN ABS(pct_change) > 40 THEN 1 ELSE 0 END) AS extreme_shifts,
# MAGIC         SUM(CASE WHEN ABS(pct_change) BETWEEN 25 AND 40 THEN 1 ELSE 0 END) AS notable_shifts
# MAGIC     FROM (
# MAGIC         SELECT
# MAGIC             ROUND(100.0 * (transactions - LAG(transactions) OVER (ORDER BY month)) 
# MAGIC                 / LAG(transactions) OVER (ORDER BY month), 1) AS pct_change
# MAGIC         FROM (
# MAGIC             SELECT DATE_TRUNC('month', date_of_transfer) AS month, COUNT(*) AS transactions
# MAGIC             FROM land_registry
# MAGIC             GROUP BY DATE_TRUNC('month', date_of_transfer)
# MAGIC         )
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC SELECT 'Completeness — transaction_id' AS check_name,
# MAGIC     CASE WHEN c.pct_null_txn_id = 0 THEN 'PASS' ELSE 'FAIL' END AS status,
# MAGIC     c.pct_null_txn_id || '% null' AS detail
# MAGIC FROM completeness c
# MAGIC UNION ALL
# MAGIC SELECT 'Completeness — price',
# MAGIC     CASE WHEN c.pct_null_price = 0 THEN 'PASS' ELSE 'FAIL' END,
# MAGIC     c.pct_null_price || '% null'
# MAGIC FROM completeness c
# MAGIC UNION ALL
# MAGIC SELECT 'Completeness — date_of_transfer',
# MAGIC     CASE WHEN c.pct_null_date = 0 THEN 'PASS' ELSE 'FAIL' END,
# MAGIC     c.pct_null_date || '% null'
# MAGIC FROM completeness c
# MAGIC UNION ALL
# MAGIC SELECT 'Completeness — postcode',
# MAGIC     CASE WHEN c.pct_null_postcode < 1.0 THEN 'PASS' ELSE 'WARNING' END,
# MAGIC     c.pct_null_postcode || '% null'
# MAGIC FROM completeness c
# MAGIC UNION ALL
# MAGIC SELECT 'Completeness — property_type',
# MAGIC     CASE WHEN c.pct_null_prop_type = 0 THEN 'PASS' ELSE 'FAIL' END,
# MAGIC     c.pct_null_prop_type || '% null'
# MAGIC FROM completeness c
# MAGIC UNION ALL
# MAGIC SELECT 'Uniqueness — transaction_id',
# MAGIC     CASE WHEN u.total_rows = u.unique_txn_ids THEN 'PASS' ELSE 'FAIL' END,
# MAGIC     u.unique_txn_ids || ' unique of ' || u.total_rows || ' rows'
# MAGIC FROM uniqueness u
# MAGIC UNION ALL
# MAGIC SELECT 'Referential integrity — postcode join',
# MAGIC     CASE WHEN ROUND(100.0 * r.matched / r.total_with_postcode, 2) >= 99.0 THEN 'PASS'
# MAGIC          WHEN ROUND(100.0 * r.matched / r.total_with_postcode, 2) >= 95.0 THEN 'WARNING'
# MAGIC          ELSE 'FAIL' END,
# MAGIC     ROUND(100.0 * r.matched / r.total_with_postcode, 2) || '% match rate'
# MAGIC FROM referential r
# MAGIC UNION ALL
# MAGIC SELECT 'Outlier detection — price (all types)',
# MAGIC     CASE WHEN ol.pct_outlier_overall < 10 THEN 'INFO'
# MAGIC          WHEN ol.pct_outlier_overall < 20 THEN 'WARNING'
# MAGIC          ELSE 'FAIL' END,
# MAGIC     ol.pct_outlier_overall || '% flagged as outliers'
# MAGIC FROM outliers ol
# MAGIC UNION ALL
# MAGIC SELECT 'Temporal consistency',
# MAGIC     CASE WHEN t.extreme_shifts <= 10 THEN 'INFO' ELSE 'WARNING' END,
# MAGIC     t.extreme_shifts || ' extreme shifts (>40%), ' || t.notable_shifts || ' notable shifts (25-40%)'
# MAGIC FROM temporal t