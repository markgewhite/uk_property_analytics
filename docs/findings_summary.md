# Analytical Findings: UK Property Market 2018–2024

## Executive Summary

Analysis of 7.7 million property transactions across England and Wales reveals a structural convergence in house prices. Traditionally cheaper regions and more deprived areas have grown significantly faster than expensive areas, narrowing the national price gap. This pattern is reinforced by a post-COVID shift in demand away from flats toward houses, and a stagnation of prime central London values.

## 1. Regional Price Dynamics

Median property prices grew across all ten regions between 2018 and 2024, but growth rates varied substantially:

| Region | Median 2018 | Median 2024 | Growth |
|--------|------------|------------|--------|
| North West | £155,000 | £204,750 | +32.1% |
| Wales | £155,000 | £202,750 | +30.8% |
| East Midlands | £185,000 | £240,000 | +29.7% |
| West Midlands | £185,126 | £240,000 | +29.6% |
| Yorkshire & Humber | £156,000 | £198,000 | +26.9% |
| South West | £249,950 | £303,000 | +21.2% |
| East of England | £280,000 | £335,000 | +19.6% |
| South East | £318,000 | £372,000 | +17.0% |
| North East | £132,500 | £152,000 | +14.7% |
| London | £451,050 | £510,000 | +13.1% |

The inverse relationship between base price and growth rate is striking. The North East is the exception — despite low base prices, its growth of 14.7% lags behind regions with higher starting values. This warrants further investigation into local economic factors.

## 2. Property Type Interaction

Growth rates vary significantly by property type, with a consistent pattern across all regions:

- **Semi-detached and terraced houses** lead growth in most regions, particularly in the North West (semi-detached +34.1%) and Wales (semi-detached +37.3%)
- **Detached houses** show moderate growth, typically 2–5 percentage points below semis/terraces
- **Flats** consistently lag in every region, with London flats growing just 4.1% — effectively negative in real terms after inflation

This pattern is consistent with the widely reported "race for space" following COVID-19, where buyer preferences shifted toward properties with gardens and more living space. The effect appears structural rather than temporary, as the flat-to-house growth gap has not narrowed through 2024.

## 3. Local Authority Divergence

Using z-score analysis to compare each local authority against its regional peers, several notable outliers emerge:

**Outperformers (growing faster than regional average):**
- Blaenau Gwent (+53.4%, z = 2.83) — one of the cheapest areas in Wales showing rapid catch-up growth
- Tameside (+48.4%, z = 1.85) — Greater Manchester spillover effect
- Merthyr Tydfil (+45.1%, z = 1.66) — another low-base Welsh valley area
- Isle of Wight (+25.0%, z = 2.03) — COVID-era lifestyle migration to island/coastal locations

**Underperformers (growing slower than regional average):**
- Kensington & Chelsea (-5.1%, z = -2.19) — nominal price decline in London's most expensive borough
- Westminster (-2.0%, z = -1.74) — prime central London weakness
- City of London (-0.9%, z = -1.58) — commercial/residential mix affected by remote working trends
- Carlisle (+15.4%, z = -1.9) — geographically isolated from North West urban growth centres

## 4. Deprivation and Price Growth

The ONS Index of Multiple Deprivation (2019) reveals a clear gradient:

| Deprivation Quintile | Median 2018 | Median 2024 | Growth |
|---------------------|------------|------------|--------|
| Most deprived 20% | £137,000 | £174,046 | +27.0% |
| Second quintile | £196,000 | £246,995 | +26.0% |
| Middle quintile | £245,000 | £295,000 | +20.4% |
| Fourth quintile | £269,000 | £325,000 | +20.8% |
| Least deprived 20% | £320,000 | £385,000 | +20.3% |

The most deprived areas have grown a third faster than the least deprived. This confirms the convergence finding from a socioeconomic rather than purely geographic angle.

## 5. Temporal Patterns and Data Quality

Monthly transaction volumes reveal significant volatility driven by policy events:

- **April 2020**: -57.3% (COVID-19 lockdown)
- **June 2021**: +117.6% (stamp duty holiday deadline)
- **March 2025**: +72.6% (stamp duty threshold change deadline)

All extreme volume shifts were attributable to known policy events or data publication lag. No systemic data quality issues were identified. The data quality framework correctly distinguished genuine market shocks from potential ingestion failures.

## Methodological Notes

- **Date range**: Analysis restricted to 2018–2024 for trend comparisons. 2025 data included in the dataset but excluded from growth calculations due to Land Registry publication lag.
- **Outlier treatment**: Outliers identified but not removed. The Tukey fence approach (1.5× IQR) flags 5–6% of transactions across residential types, which is within expected bounds for property price distributions.
- **Geographic matching**: 99.88% of Land Registry records with postcodes matched to the ONS Postcode Directory. The 0.12% unmatched are likely very new or recently terminated postcodes.
- **Deprivation data**: IMD 2019 is the most recent available index. Some deprivation patterns may have shifted since publication, particularly in areas affected by levelling-up investment.
