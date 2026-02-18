# Databricks notebook source
# MAGIC %md
# MAGIC # Notebook 03: Geospatial Fusion & Analytical Investigation
# MAGIC
# MAGIC ## Data Fusion
# MAGIC - Inner join of Land Registry to ONSPD on postcode: 7,723,351 records (99.88% of non-null postcodes matched)
# MAGIC - Enriched with: local authority code, region, lat/long, IMD deprivation rank, rural/urban classification
# MAGIC
# MAGIC ## Analytical Findings
# MAGIC
# MAGIC ### 1. Regional Price Trends (2018–2024)
# MAGIC - Clear north-south inversion in growth rates
# MAGIC - North West (+32.1%), Wales (+30.8%), East Midlands (+29.7%) led growth
# MAGIC - London (+13.1%) and South East (+17.0%) grew slowest
# MAGIC - All regions show COVID-era surge (2020–21) followed by 2023 plateau and tentative 2024 recovery
# MAGIC
# MAGIC ### 2. Property Type × Region Interaction
# MAGIC - Flats consistently weakest growth segment across all regions (4–23%)
# MAGIC - Semi-detached and terraced properties lead in northern regions — "race for space" effect
# MAGIC - London flats: 4.1% growth over 6 years — essentially flat in real terms
# MAGIC
# MAGIC ### 3. Local Authority Divergence Analysis
# MAGIC - Z-score method identifies LAs diverging significantly from their regional peers
# MAGIC - Top outperformers: Blaenau Gwent (+53.4%), Tameside (+48.4%), Merthyr Tydfil (+45.1%) — all low-base-price areas
# MAGIC - Underperformers: Kensington & Chelsea (-5.1%), Westminster (-2.0%), City of London (-0.9%) — prime London declining in nominal terms
# MAGIC
# MAGIC ### 4. Deprivation–Growth Relationship
# MAGIC - Most deprived quintile: +27.0% growth (median £137k → £174k)
# MAGIC - Least deprived quintile: +20.3% growth (median £320k → £385k)
# MAGIC - Clear inverse gradient confirms national price convergence pattern
# MAGIC
# MAGIC ## Key SQL Techniques Demonstrated
# MAGIC - Window functions: LAG, PARTITION BY, NTILE
# MAGIC - CTEs for multi-stage analytical pipelines
# MAGIC - Conditional aggregation for pivot-style analysis
# MAGIC - Z-score divergence detection
# MAGIC - CASE-based region and property type decoding
# MAGIC
# MAGIC ## Outputs
# MAGIC - `workspace.default.property_analytics` — Delta table, 7,723,351 rows with full geographic enrichment

# COMMAND ----------

# Cell 1: Load Delta tables and create views
df_lr = spark.table("workspace.default.land_registry")
df_onspd = spark.table("workspace.default.onspd")

df_lr.createOrReplaceTempView("land_registry")
df_onspd.createOrReplaceTempView("onspd")

print(f"Land Registry: {df_lr.count():,}")
print(f"ONSPD: {df_onspd.count():,}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 2: Create the joined analytical table
# MAGIC CREATE OR REPLACE TABLE workspace.default.property_analytics AS
# MAGIC SELECT
# MAGIC     lr.transaction_id,
# MAGIC     lr.price,
# MAGIC     lr.date_of_transfer,
# MAGIC     YEAR(lr.date_of_transfer) AS year,
# MAGIC     MONTH(lr.date_of_transfer) AS month,
# MAGIC     lr.postcode,
# MAGIC     lr.property_type,
# MAGIC     lr.old_new,
# MAGIC     lr.duration,
# MAGIC     lr.town_city,
# MAGIC     lr.district,
# MAGIC     lr.county,
# MAGIC     o.local_authority_code,
# MAGIC     o.region_code,
# MAGIC     o.country_code,
# MAGIC     o.lat,
# MAGIC     o.long,
# MAGIC     o.imd_rank,
# MAGIC     o.rural_urban,
# MAGIC     o.lsoa21cd,
# MAGIC     o.msoa21cd
# MAGIC FROM land_registry lr
# MAGIC INNER JOIN onspd o ON TRIM(lr.postcode) = TRIM(o.postcode)
# MAGIC WHERE lr.postcode IS NOT NULL

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 3: Verify the joined table
# MAGIC SELECT COUNT(*) AS total_rows FROM workspace.default.property_analytics

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 4: Register view and quick profile
# MAGIC CREATE OR REPLACE TEMP VIEW property AS
# MAGIC SELECT * FROM workspace.default.property_analytics;
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(DISTINCT local_authority_code) AS local_authorities,
# MAGIC     COUNT(DISTINCT region_code) AS regions,
# MAGIC     COUNT(DISTINCT year) AS years,
# MAGIC     MIN(date_of_transfer) AS earliest,
# MAGIC     MAX(date_of_transfer) AS latest
# MAGIC FROM property

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 5: Regional price trends with year-on-year change
# MAGIC WITH regional_annual AS (
# MAGIC     SELECT
# MAGIC         region_code,
# MAGIC         year,
# MAGIC         COUNT(*) AS transactions,
# MAGIC         ROUND(AVG(price), 0) AS avg_price,
# MAGIC         PERCENTILE_APPROX(price, 0.5) AS median_price
# MAGIC     FROM property
# MAGIC     WHERE year <= 2024  -- exclude incomplete 2025
# MAGIC     GROUP BY region_code, year
# MAGIC ),
# MAGIC with_yoy AS (
# MAGIC     SELECT
# MAGIC         region_code,
# MAGIC         year,
# MAGIC         transactions,
# MAGIC         median_price,
# MAGIC         LAG(median_price) OVER (PARTITION BY region_code ORDER BY year) AS prev_year_median,
# MAGIC         ROUND(100.0 * (median_price - LAG(median_price) OVER (PARTITION BY region_code ORDER BY year))
# MAGIC             / LAG(median_price) OVER (PARTITION BY region_code ORDER BY year), 1) AS yoy_change_pct
# MAGIC     FROM regional_annual
# MAGIC )
# MAGIC SELECT *
# MAGIC FROM with_yoy
# MAGIC ORDER BY region_code, year

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 6: Region lookup and price comparison
# MAGIC WITH region_names AS (
# MAGIC     SELECT *, 
# MAGIC         CASE region_code
# MAGIC             WHEN 'E12000001' THEN 'North East'
# MAGIC             WHEN 'E12000002' THEN 'North West'
# MAGIC             WHEN 'E12000003' THEN 'Yorkshire & Humber'
# MAGIC             WHEN 'E12000004' THEN 'East Midlands'
# MAGIC             WHEN 'E12000005' THEN 'West Midlands'
# MAGIC             WHEN 'E12000006' THEN 'East of England'
# MAGIC             WHEN 'E12000007' THEN 'London'
# MAGIC             WHEN 'E12000008' THEN 'South East'
# MAGIC             WHEN 'E12000009' THEN 'South West'
# MAGIC             WHEN 'W99999999' THEN 'Wales'
# MAGIC         END AS region_name
# MAGIC     FROM property
# MAGIC )
# MAGIC SELECT
# MAGIC     region_name,
# MAGIC     FORMAT_NUMBER(PERCENTILE_APPROX(CASE WHEN year = 2018 THEN price END, 0.5), 0) AS median_2018,
# MAGIC     FORMAT_NUMBER(PERCENTILE_APPROX(CASE WHEN year = 2024 THEN price END, 0.5), 0) AS median_2024,
# MAGIC     ROUND(100.0 * (
# MAGIC         PERCENTILE_APPROX(CASE WHEN year = 2024 THEN price END, 0.5) -
# MAGIC         PERCENTILE_APPROX(CASE WHEN year = 2018 THEN price END, 0.5)
# MAGIC     ) / PERCENTILE_APPROX(CASE WHEN year = 2018 THEN price END, 0.5), 1) AS pct_growth_2018_2024,
# MAGIC     FORMAT_NUMBER(COUNT(CASE WHEN year = 2024 THEN 1 END), 0) AS transactions_2024
# MAGIC FROM region_names
# MAGIC WHERE year IN (2018, 2024)
# MAGIC GROUP BY region_name
# MAGIC ORDER BY pct_growth_2018_2024 DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 7: Property type × region interaction — growth rates 2018 vs 2024
# MAGIC WITH region_names AS (
# MAGIC     SELECT *,
# MAGIC         CASE region_code
# MAGIC             WHEN 'E12000001' THEN 'North East'
# MAGIC             WHEN 'E12000002' THEN 'North West'
# MAGIC             WHEN 'E12000003' THEN 'Yorkshire & Humber'
# MAGIC             WHEN 'E12000004' THEN 'East Midlands'
# MAGIC             WHEN 'E12000005' THEN 'West Midlands'
# MAGIC             WHEN 'E12000006' THEN 'East of England'
# MAGIC             WHEN 'E12000007' THEN 'London'
# MAGIC             WHEN 'E12000008' THEN 'South East'
# MAGIC             WHEN 'E12000009' THEN 'South West'
# MAGIC             WHEN 'W99999999' THEN 'Wales'
# MAGIC         END AS region_name,
# MAGIC         CASE property_type
# MAGIC             WHEN 'D' THEN 'Detached'
# MAGIC             WHEN 'S' THEN 'Semi-detached'
# MAGIC             WHEN 'T' THEN 'Terraced'
# MAGIC             WHEN 'F' THEN 'Flat'
# MAGIC             WHEN 'O' THEN 'Other'
# MAGIC         END AS property_type_name
# MAGIC     FROM property
# MAGIC )
# MAGIC SELECT
# MAGIC     region_name,
# MAGIC     property_type_name,
# MAGIC     FORMAT_NUMBER(PERCENTILE_APPROX(CASE WHEN year = 2018 THEN price END, 0.5), 0) AS median_2018,
# MAGIC     FORMAT_NUMBER(PERCENTILE_APPROX(CASE WHEN year = 2024 THEN price END, 0.5), 0) AS median_2024,
# MAGIC     ROUND(100.0 * (
# MAGIC         PERCENTILE_APPROX(CASE WHEN year = 2024 THEN price END, 0.5) -
# MAGIC         PERCENTILE_APPROX(CASE WHEN year = 2018 THEN price END, 0.5)
# MAGIC     ) / PERCENTILE_APPROX(CASE WHEN year = 2018 THEN price END, 0.5), 1) AS pct_growth,
# MAGIC     COUNT(CASE WHEN year = 2024 THEN 1 END) AS transactions_2024
# MAGIC FROM region_names
# MAGIC WHERE year IN (2018, 2024)
# MAGIC     AND property_type != 'O'  -- exclude Other, too heterogeneous
# MAGIC GROUP BY region_name, property_type_name
# MAGIC ORDER BY region_name, pct_growth DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 8: Anomalous local authorities — divergence from regional trend
# MAGIC WITH la_annual AS (
# MAGIC     SELECT
# MAGIC         local_authority_code,
# MAGIC         region_code,
# MAGIC         year,
# MAGIC         PERCENTILE_APPROX(price, 0.5) AS la_median
# MAGIC     FROM property
# MAGIC     WHERE year <= 2024
# MAGIC     GROUP BY local_authority_code, region_code, year
# MAGIC     HAVING COUNT(*) >= 30  -- minimum sample size
# MAGIC ),
# MAGIC la_growth AS (
# MAGIC     SELECT
# MAGIC         local_authority_code,
# MAGIC         region_code,
# MAGIC         ROUND(100.0 * (
# MAGIC             MAX(CASE WHEN year = 2024 THEN la_median END) -
# MAGIC             MAX(CASE WHEN year = 2018 THEN la_median END)
# MAGIC         ) / MAX(CASE WHEN year = 2018 THEN la_median END), 1) AS la_growth_pct
# MAGIC     FROM la_annual
# MAGIC     WHERE year IN (2018, 2024)
# MAGIC     GROUP BY local_authority_code, region_code
# MAGIC     HAVING MAX(CASE WHEN year = 2018 THEN la_median END) IS NOT NULL
# MAGIC        AND MAX(CASE WHEN year = 2024 THEN la_median END) IS NOT NULL
# MAGIC ),
# MAGIC regional_growth AS (
# MAGIC     SELECT
# MAGIC         region_code,
# MAGIC         ROUND(AVG(la_growth_pct), 1) AS regional_avg_growth,
# MAGIC         ROUND(STDDEV(la_growth_pct), 1) AS regional_stddev
# MAGIC     FROM la_growth
# MAGIC     GROUP BY region_code
# MAGIC ),
# MAGIC divergence AS (
# MAGIC     SELECT
# MAGIC         lg.local_authority_code,
# MAGIC         lg.region_code,
# MAGIC         lg.la_growth_pct,
# MAGIC         rg.regional_avg_growth,
# MAGIC         rg.regional_stddev,
# MAGIC         ROUND((lg.la_growth_pct - rg.regional_avg_growth) / rg.regional_stddev, 2) AS z_score
# MAGIC     FROM la_growth lg
# MAGIC     JOIN regional_growth rg ON lg.region_code = rg.region_code
# MAGIC )
# MAGIC SELECT *
# MAGIC FROM divergence
# MAGIC WHERE ABS(z_score) > 1.5
# MAGIC ORDER BY z_score DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 9: Resolve LA codes to names using Land Registry district field
# MAGIC WITH la_names AS (
# MAGIC     SELECT DISTINCT local_authority_code, district
# MAGIC     FROM property
# MAGIC     WHERE district IS NOT NULL
# MAGIC ),
# MAGIC la_annual AS (
# MAGIC     SELECT
# MAGIC         local_authority_code,
# MAGIC         region_code,
# MAGIC         year,
# MAGIC         PERCENTILE_APPROX(price, 0.5) AS la_median
# MAGIC     FROM property
# MAGIC     WHERE year <= 2024
# MAGIC     GROUP BY local_authority_code, region_code, year
# MAGIC     HAVING COUNT(*) >= 30
# MAGIC ),
# MAGIC la_growth AS (
# MAGIC     SELECT
# MAGIC         local_authority_code,
# MAGIC         region_code,
# MAGIC         ROUND(100.0 * (
# MAGIC             MAX(CASE WHEN year = 2024 THEN la_median END) -
# MAGIC             MAX(CASE WHEN year = 2018 THEN la_median END)
# MAGIC         ) / MAX(CASE WHEN year = 2018 THEN la_median END), 1) AS la_growth_pct
# MAGIC     FROM la_annual
# MAGIC     WHERE year IN (2018, 2024)
# MAGIC     GROUP BY local_authority_code, region_code
# MAGIC     HAVING MAX(CASE WHEN year = 2018 THEN la_median END) IS NOT NULL
# MAGIC        AND MAX(CASE WHEN year = 2024 THEN la_median END) IS NOT NULL
# MAGIC ),
# MAGIC regional_growth AS (
# MAGIC     SELECT
# MAGIC         region_code,
# MAGIC         ROUND(AVG(la_growth_pct), 1) AS regional_avg_growth,
# MAGIC         ROUND(STDDEV(la_growth_pct), 1) AS regional_stddev
# MAGIC     FROM la_growth
# MAGIC     GROUP BY region_code
# MAGIC ),
# MAGIC divergence AS (
# MAGIC     SELECT
# MAGIC         lg.local_authority_code,
# MAGIC         lg.region_code,
# MAGIC         lg.la_growth_pct,
# MAGIC         rg.regional_avg_growth,
# MAGIC         ROUND((lg.la_growth_pct - rg.regional_avg_growth) / rg.regional_stddev, 2) AS z_score
# MAGIC     FROM la_growth lg
# MAGIC     JOIN regional_growth rg ON lg.region_code = rg.region_code
# MAGIC     WHERE ABS((lg.la_growth_pct - rg.regional_avg_growth) / rg.regional_stddev) > 1.5
# MAGIC )
# MAGIC SELECT
# MAGIC     n.district AS local_authority_name,
# MAGIC     CASE d.region_code
# MAGIC         WHEN 'E12000001' THEN 'North East'
# MAGIC         WHEN 'E12000002' THEN 'North West'
# MAGIC         WHEN 'E12000003' THEN 'Yorkshire & Humber'
# MAGIC         WHEN 'E12000004' THEN 'East Midlands'
# MAGIC         WHEN 'E12000005' THEN 'West Midlands'
# MAGIC         WHEN 'E12000006' THEN 'East of England'
# MAGIC         WHEN 'E12000007' THEN 'London'
# MAGIC         WHEN 'E12000008' THEN 'South East'
# MAGIC         WHEN 'E12000009' THEN 'South West'
# MAGIC         WHEN 'W99999999' THEN 'Wales'
# MAGIC     END AS region_name,
# MAGIC     d.la_growth_pct,
# MAGIC     d.regional_avg_growth,
# MAGIC     d.z_score
# MAGIC FROM divergence d
# MAGIC JOIN la_names n ON d.local_authority_code = n.local_authority_code
# MAGIC ORDER BY d.z_score DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 10: Clean LA divergence analysis using a proper one-to-one name resolution
# MAGIC WITH la_names AS (
# MAGIC     SELECT
# MAGIC         local_authority_code,
# MAGIC         FIRST(district) AS la_name
# MAGIC     FROM property
# MAGIC     WHERE district IS NOT NULL
# MAGIC     GROUP BY local_authority_code
# MAGIC     HAVING COUNT(DISTINCT district) >= 1
# MAGIC ),
# MAGIC la_annual AS (
# MAGIC     SELECT
# MAGIC         local_authority_code,
# MAGIC         region_code,
# MAGIC         year,
# MAGIC         COUNT(*) AS transactions,
# MAGIC         PERCENTILE_APPROX(price, 0.5) AS la_median
# MAGIC     FROM property
# MAGIC     WHERE year <= 2024
# MAGIC     GROUP BY local_authority_code, region_code, year
# MAGIC     HAVING COUNT(*) >= 30
# MAGIC ),
# MAGIC la_growth AS (
# MAGIC     SELECT
# MAGIC         local_authority_code,
# MAGIC         region_code,
# MAGIC         MAX(CASE WHEN year = 2018 THEN transactions END) AS txns_2018,
# MAGIC         MAX(CASE WHEN year = 2024 THEN transactions END) AS txns_2024,
# MAGIC         FORMAT_NUMBER(MAX(CASE WHEN year = 2018 THEN la_median END), 0) AS median_2018,
# MAGIC         FORMAT_NUMBER(MAX(CASE WHEN year = 2024 THEN la_median END), 0) AS median_2024,
# MAGIC         ROUND(100.0 * (
# MAGIC             MAX(CASE WHEN year = 2024 THEN la_median END) -
# MAGIC             MAX(CASE WHEN year = 2018 THEN la_median END)
# MAGIC         ) / MAX(CASE WHEN year = 2018 THEN la_median END), 1) AS la_growth_pct
# MAGIC     FROM la_annual
# MAGIC     WHERE year IN (2018, 2024)
# MAGIC     GROUP BY local_authority_code, region_code
# MAGIC     HAVING MAX(CASE WHEN year = 2018 THEN la_median END) IS NOT NULL
# MAGIC        AND MAX(CASE WHEN year = 2024 THEN la_median END) IS NOT NULL
# MAGIC ),
# MAGIC regional_growth AS (
# MAGIC     SELECT
# MAGIC         region_code,
# MAGIC         ROUND(AVG(la_growth_pct), 1) AS regional_avg_growth,
# MAGIC         ROUND(STDDEV(la_growth_pct), 1) AS regional_stddev
# MAGIC     FROM la_growth
# MAGIC     GROUP BY region_code
# MAGIC ),
# MAGIC divergence AS (
# MAGIC     SELECT
# MAGIC         lg.*,
# MAGIC         rg.regional_avg_growth,
# MAGIC         ROUND((lg.la_growth_pct - rg.regional_avg_growth) / rg.regional_stddev, 2) AS z_score
# MAGIC     FROM la_growth lg
# MAGIC     JOIN regional_growth rg ON lg.region_code = rg.region_code
# MAGIC     WHERE ABS((lg.la_growth_pct - rg.regional_avg_growth) / rg.regional_stddev) > 1.5
# MAGIC )
# MAGIC SELECT
# MAGIC     n.la_name,
# MAGIC     CASE d.region_code
# MAGIC         WHEN 'E12000001' THEN 'North East'
# MAGIC         WHEN 'E12000002' THEN 'North West'
# MAGIC         WHEN 'E12000003' THEN 'Yorkshire & Humber'
# MAGIC         WHEN 'E12000004' THEN 'East Midlands'
# MAGIC         WHEN 'E12000005' THEN 'West Midlands'
# MAGIC         WHEN 'E12000006' THEN 'East of England'
# MAGIC         WHEN 'E12000007' THEN 'London'
# MAGIC         WHEN 'E12000008' THEN 'South East'
# MAGIC         WHEN 'E12000009' THEN 'South West'
# MAGIC         WHEN 'W99999999' THEN 'Wales'
# MAGIC     END AS region_name,
# MAGIC     d.median_2018,
# MAGIC     d.median_2024,
# MAGIC     d.la_growth_pct,
# MAGIC     d.regional_avg_growth,
# MAGIC     d.z_score,
# MAGIC     d.txns_2024
# MAGIC FROM divergence d
# MAGIC JOIN la_names n ON d.local_authority_code = n.local_authority_code
# MAGIC ORDER BY d.z_score DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 11: Price growth by deprivation quintile
# MAGIC WITH deprivation_bands AS (
# MAGIC     SELECT *,
# MAGIC         NTILE(5) OVER (ORDER BY imd_rank) AS imd_quintile
# MAGIC     FROM property
# MAGIC     WHERE imd_rank IS NOT NULL AND year <= 2024
# MAGIC )
# MAGIC SELECT
# MAGIC     imd_quintile,
# MAGIC     CASE imd_quintile
# MAGIC         WHEN 1 THEN 'Most deprived 20%'
# MAGIC         WHEN 2 THEN 'Second quintile'
# MAGIC         WHEN 3 THEN 'Middle quintile'
# MAGIC         WHEN 4 THEN 'Fourth quintile'
# MAGIC         WHEN 5 THEN 'Least deprived 20%'
# MAGIC     END AS deprivation_label,
# MAGIC     FORMAT_NUMBER(PERCENTILE_APPROX(CASE WHEN year = 2018 THEN price END, 0.5), 0) AS median_2018,
# MAGIC     FORMAT_NUMBER(PERCENTILE_APPROX(CASE WHEN year = 2024 THEN price END, 0.5), 0) AS median_2024,
# MAGIC     ROUND(100.0 * (
# MAGIC         PERCENTILE_APPROX(CASE WHEN year = 2024 THEN price END, 0.5) -
# MAGIC         PERCENTILE_APPROX(CASE WHEN year = 2018 THEN price END, 0.5)
# MAGIC     ) / PERCENTILE_APPROX(CASE WHEN year = 2018 THEN price END, 0.5), 1) AS pct_growth,
# MAGIC     FORMAT_NUMBER(COUNT(CASE WHEN year = 2024 THEN 1 END), 0) AS transactions_2024
# MAGIC FROM deprivation_bands
# MAGIC WHERE year IN (2018, 2024)
# MAGIC GROUP BY imd_quintile
# MAGIC ORDER BY imd_quintile