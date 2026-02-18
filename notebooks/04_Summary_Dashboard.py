# Databricks notebook source
# MAGIC %md
# MAGIC # UK Property Market Analytical Investigation
# MAGIC ## Summary Dashboard — HM Land Registry Price Paid Analysis 2018–2024
# MAGIC
# MAGIC ### Investigation Overview
# MAGIC This project analyses 7.7 million property transactions across England and Wales from 2018 to 2024, combining HM Land Registry Price Paid data with the ONS Postcode Directory to enable geospatial analysis at local authority level. The aim was to investigate regional price dynamics, identify anomalous areas, and test whether property price convergence is occurring across the country.
# MAGIC
# MAGIC ### Data Pipeline
# MAGIC - **Source data**: HM Land Registry Price Paid (7.76M transactions), ONS Postcode Directory (1.58M active postcodes)
# MAGIC - **Quality framework**: Dynamic scorecard assessing completeness, uniqueness, referential integrity, statistical outliers, and temporal consistency
# MAGIC - **Geospatial fusion**: Inner join on postcode achieving 99.88% match rate, enriching transactions with local authority, region, coordinates, and deprivation indices
# MAGIC
# MAGIC ### Key Findings
# MAGIC
# MAGIC **1. National price convergence is underway.**
# MAGIC Between 2018 and 2024, the cheapest regions grew fastest (North West +32.1%, Wales +30.8%) while the most expensive regions grew slowest (London +13.1%, South East +17.0%). This is not simply a north-south divide — the deprivation analysis confirms that the most deprived quintile of postcodes grew 27.0% versus 20.3% for the least deprived, demonstrating convergence across the socioeconomic gradient.
# MAGIC
# MAGIC **2. The flat market has decoupled from the house market.**
# MAGIC Flats are the weakest growth segment in every region without exception. London flats grew just 4.1% over six years — a real-terms decline accounting for inflation. This is consistent with a structural post-COVID shift in buyer preferences toward houses with outdoor space.
# MAGIC
# MAGIC **3. Prime central London is in nominal decline.**
# MAGIC Kensington and Chelsea (-5.1%), Westminster (-2.0%), and the City of London (-0.9%) have all seen median prices fall in absolute terms. This is not a London-wide pattern — outer London boroughs like Greenwich (+21.0%) and Thurrock (+21.1%) are outperforming the regional average. The decline is concentrated in the ultra-prime segment.
# MAGIC
# MAGIC **4. Policy events dominate short-term volatility.**
# MAGIC The stamp duty holiday (June 2021: +117.6% month-on-month) and the April 2025 threshold change produced the largest volume swings in the dataset. The data quality framework correctly distinguished these from data ingestion issues by cross-referencing temporal anomalies against known policy dates.
# MAGIC
# MAGIC ### Methodology Notes
# MAGIC - 2025 data excluded from trend analysis due to Land Registry publication lag (August 2025 onwards incomplete)
# MAGIC - Outlier detection uses Tukey fences (1.5× IQR mild, 3× IQR extreme) stratified by property type
# MAGIC - Local authority divergence measured by z-score against regional peer group mean
# MAGIC - Deprivation analysis uses ONS Index of Multiple Deprivation 2019, mapped via NTILE(5) window function

# COMMAND ----------

# Cell 1: Load the analytical table
df = spark.table("workspace.default.property_analytics")
df.createOrReplaceTempView("property")
print(f"Rows: {df.count():,}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 2: Regional median price trends (line chart)
# MAGIC SELECT
# MAGIC     year,
# MAGIC     CASE region_code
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
# MAGIC     END AS region,
# MAGIC     PERCENTILE_APPROX(price, 0.5) AS median_price
# MAGIC FROM property
# MAGIC WHERE year <= 2024
# MAGIC GROUP BY year, region_code
# MAGIC ORDER BY year, region_code

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 3: Growth rates by region (bar chart)
# MAGIC SELECT
# MAGIC     CASE region_code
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
# MAGIC     END AS region,
# MAGIC     ROUND(100.0 * (
# MAGIC         PERCENTILE_APPROX(CASE WHEN year = 2024 THEN price END, 0.5) -
# MAGIC         PERCENTILE_APPROX(CASE WHEN year = 2018 THEN price END, 0.5)
# MAGIC     ) / PERCENTILE_APPROX(CASE WHEN year = 2018 THEN price END, 0.5), 1) AS pct_growth
# MAGIC FROM property
# MAGIC WHERE year IN (2018, 2024)
# MAGIC GROUP BY region_code
# MAGIC ORDER BY pct_growth DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 4: Growth by deprivation quintile (bar chart)
# MAGIC WITH deprivation_bands AS (
# MAGIC     SELECT *,
# MAGIC         NTILE(5) OVER (ORDER BY imd_rank) AS imd_quintile
# MAGIC     FROM property
# MAGIC     WHERE imd_rank IS NOT NULL AND year <= 2024
# MAGIC )
# MAGIC SELECT
# MAGIC     CASE imd_quintile
# MAGIC         WHEN 1 THEN '1 - Most deprived'
# MAGIC         WHEN 2 THEN '2'
# MAGIC         WHEN 3 THEN '3'
# MAGIC         WHEN 4 THEN '4'
# MAGIC         WHEN 5 THEN '5 - Least deprived'
# MAGIC     END AS deprivation_quintile,
# MAGIC     ROUND(100.0 * (
# MAGIC         PERCENTILE_APPROX(CASE WHEN year = 2024 THEN price END, 0.5) -
# MAGIC         PERCENTILE_APPROX(CASE WHEN year = 2018 THEN price END, 0.5)
# MAGIC     ) / PERCENTILE_APPROX(CASE WHEN year = 2018 THEN price END, 0.5), 1) AS pct_growth
# MAGIC FROM deprivation_bands
# MAGIC WHERE year IN (2018, 2024)
# MAGIC GROUP BY imd_quintile
# MAGIC ORDER BY imd_quintile

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Cell 5: Property type × region growth heatmap
# MAGIC SELECT
# MAGIC     CASE region_code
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
# MAGIC     END AS region,
# MAGIC     CASE property_type
# MAGIC         WHEN 'D' THEN 'Detached'
# MAGIC         WHEN 'S' THEN 'Semi-detached'
# MAGIC         WHEN 'T' THEN 'Terraced'
# MAGIC         WHEN 'F' THEN 'Flat'
# MAGIC     END AS property_type_name,
# MAGIC     ROUND(100.0 * (
# MAGIC         PERCENTILE_APPROX(CASE WHEN year = 2024 THEN price END, 0.5) -
# MAGIC         PERCENTILE_APPROX(CASE WHEN year = 2018 THEN price END, 0.5)
# MAGIC     ) / PERCENTILE_APPROX(CASE WHEN year = 2018 THEN price END, 0.5), 1) AS pct_growth
# MAGIC FROM property
# MAGIC WHERE year IN (2018, 2024)
# MAGIC     AND property_type != 'O'
# MAGIC GROUP BY region_code, property_type
# MAGIC ORDER BY region, property_type_name