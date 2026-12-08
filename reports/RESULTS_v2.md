## Results (held-out test period: 2024-01-01 to 2024-12-31)

### 1. Severity forecast quality (PR-AUC; higher is better)

| Method | Minor+ | Moderate+ | Major+ | Severe |
|---|---|---|---|---|
| Model (HRRR forecast + history) | 0.384 | 0.200 | 0.148 | 0.185 |
| Forecast peak gust | 0.079 | 0.022 | 0.009 | 0.005 |
| County history | 0.185 | 0.053 | 0.014 | 0.004 |

Base rates (PR-AUC of a random ranking): Minor+ 4.50%, Moderate+ 0.65%, Major+ 0.07%, Severe 0.01%.

### 2. Expected customer-hours

| Method | Share of all customer-hours in its top 1% of county-days | Predicted / actual total |
|---|---|---|
| Model | 46% | 0.51 |
| Forecast peak gust | 14% | - |
| County history | 21% | 0.72 |

### 3. Crew allocation under a fixed budget (default assumptions)

| Policy | Crew-days used | Customer-hours avoided | Net value | Share of perfect foresight |
|---|---|---|---|---|
| perfect | 41,066 | 122,009,689 | $604.1M | 100% |
| model | 25,602 | 39,839,994 | $14.4M | 2% |
| none | 0 | 0 | $0.0M | 0% |
| wind_rule (gust >= 36 m/s) | 20,400 | 3,986,903 | $-266.1M | -44% |
| climatology | 46,908 | 25,648,093 | $-447.1M | -74% |

Assumptions (ILLUSTRATIVE, not utility data): 100 crews per Census division per day, $15,000 per crew-day, $10 per customer-hour avoided, a pre-staged crew avoids up to 5,000 customer-hours, at most 30% of a county's customer-hours avoidable.

Across 72 assumption scenarios the model's allocation beats the wind rule in 72.

### 4. Named storms (out of sample)

| Storm | Model used | Actual customer-hours | Top-20 counties found (model / wind rule) | Net value model / wind rule / perfect |
|---|---|---|---|---|
| Ida | retrained without 2021 | 88,824,084 | 12 / 15 | $4.5M / $2.9M / $19.9M |
| Ian | retrained without 2022 | 145,250,271 | 11 / 16 | $6.8M / $6.1M / $13.5M |
| Beryl | main model (event in test period) | 114,662,766 | 13 / 12 | $3.2M / $3.3M / $10.2M |
| Helene | main model (event in test period) | 144,892,667 | 3 / 0 | $6.8M / $1.4M / $19.2M |
| Milton | main model (event in test period) | 136,913,180 | 13 / 16 | $10.8M / $4.4M / $13.3M |
