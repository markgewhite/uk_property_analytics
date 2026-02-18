# UK Property Market Analytical Investigation

Geospatial analytics pipeline built on Databricks, processing 7.7 million HM Land Registry transactions (2018–2024) enriched with ONS Postcode Directory data to investigate regional price dynamics across England and Wales.

## Key Findings

- **National price convergence is underway.** The cheapest regions (North West +32.1%, Wales +30.8%) grew fastest while the most expensive (London +13.1%, South East +17.0%) grew slowest.
- **The flat market has decoupled from the house market.** Flats are the weakest growth segment in every region. London flats grew just 4.1% over six years — a real-terms decline.
- **Prime central London is in nominal decline.** Kensington & Chelsea (-5.1%), Westminster (-2.0%), and City of London (-0.9%) have all seen median prices fall.
- **Deprivation gradient confirms convergence.** The most deprived quintile of postcodes grew 27.0% versus 20.3% for the least deprived.

## Project Structure

```
notebooks/
    01_Ingestion_Schema_Design.ipynb     # Data loading, schema definition, join validation
    02_Data_Quality_Validation.ipynb     # Dynamic quality scorecard across 5 dimensions
    03_Geospatial_Analysis.ipynb         # Regional trends, LA divergence, deprivation analysis
    04_Summary_Dashboard.ipynb           # Visualisations and narrative summary
docs/
    findings_summary.md                  # Detailed analytical findings
README.md
.gitignore
```

## Data Sources

| Dataset | Source | Records | Licence |
|---------|--------|---------|---------|
| HM Land Registry Price Paid | [gov.uk](https://www.gov.uk/government/statistical-data-sets/price-paid-data-downloads) | 7,758,784 transactions (2018–2025) | Open Government Licence |
| ONS Postcode Directory (Nov 2025) | [geoportal.statistics.gov.uk](https://geoportal.statistics.gov.uk) | 1,584,373 active England & Wales postcodes | Open Government Licence |

## Technical Approach

### Data Engineering
- Explicit schema definition (no inference) for production-grade ingestion
- ONSPD filtered to active postcodes and England & Wales only
- Inner join on postcode achieving 99.88% match rate (7,723,351 of 7,732,856 records)
- Persisted as Delta tables for efficient downstream querying

### Data Quality Framework
Dynamic scorecard computing at runtime across five dimensions:
- **Completeness**: Null rates per column with configurable thresholds
- **Uniqueness**: Transaction ID duplication check
- **Referential integrity**: Cross-dataset postcode match rate
- **Statistical outliers**: Tukey fence detection (1.5× / 3× IQR) stratified by property type
- **Temporal consistency**: Month-on-month volume change with automated anomaly classification (KNOWN_EVENT / INVESTIGATE / MONITOR / DATA_LAG)

### Analytical Methods
- Window functions: `LAG`, `PARTITION BY`, `NTILE`, `ROW_NUMBER`
- Z-score divergence detection for local authority peer comparison
- Conditional aggregation for pivot-style cross-tabulations
- Multi-level CTEs for readable analytical pipelines

## Platform

Built on Databricks Free Edition using PySpark and Spark SQL with serverless compute.

## Author

Mark — PhD in Machine Learning, background in sensor fusion and signal processing. Building data science portfolio with focus on geospatial analytics and production-grade data engineering.
