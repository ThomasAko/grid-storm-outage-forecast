## Results (held-out test years: 2023, 2024)

### 1. Severity forecast quality (PR-AUC; higher is better)

| Method | Minor+ | Moderate+ | Major+ | Severe |
|---|---|---|---|---|
| Model (HRRR forecast + history) | 0.357 | 0.174 | 0.037 | 0.014 |
| Forecast peak gust | 0.081 | 0.034 | 0.019 | 0.013 |
| County history | 0.213 | 0.073 | 0.015 | 0.003 |

Base rates (PR-AUC of a random ranking): Minor+ 4.56%, Moderate+ 0.71%, Major+ 0.10%, Severe 0.02%.

### 2. Expected customer-hours

| Method | Share of all customer-hours in its top 1% of county-days | Predicted / actual total |
|---|---|---|
| Model | 34% | 0.31 |
| Forecast peak gust | 18% | - |
| County history | 14% | 0.39 |

### 3. Crew allocation under a fixed budget (default assumptions)

| Policy | Crew-days used | Customer-hours avoided | Net value | Share of perfect foresight |
|---|---|---|---|---|
| perfect | 20,092 | 61,493,775 | $313.6M | 100% |
| none | 0 | 0 | $0.0M | 0% |
| model | 12,052 | 17,216,557 | $-8.6M | -3% |
| wind_rule (gust >= 36 m/s) | 7,600 | 2,545,036 | $-88.5M | -28% |
| climatology | 15,176 | 10,209,623 | $-125.5M | -40% |

Assumptions (ILLUSTRATIVE, not utility data): 100 crews per Census division per day, $15,000 per crew-day, $10 per customer-hour avoided, a pre-staged crew avoids up to 5,000 customer-hours, at most 30% of a county's customer-hours avoidable.

Across 72 assumption scenarios the model's allocation beats the wind rule in 72.

### 4. Named storms (out of sample)

| Storm | Model used | Actual customer-hours | Top-20 counties found (model / wind rule) | Net value model / wind rule / perfect |
|---|---|---|---|---|
| Beryl | main model (event in test period) | 114,662,766 | 13 / 12 | $1.7M / $3.3M / $10.2M |
| Helene | main model (event in test period) | 144,892,667 | 2 / 0 | $5.4M / $1.4M / $19.2M |
| Milton | main model (event in test period) | 136,913,180 | 13 / 16 | $1.5M / $4.4M / $13.3M |
