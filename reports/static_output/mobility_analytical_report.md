# Cali Mobility Analytical Report
_Point-in-time report generated 2026-11-22 20:31 from `cali_mobility_dw.db` (validated star schema)._

## Executive summary
- **370,998** incidents analysed; **50,860** severe (`es_grave = 1`, 13.71%).
- Data quality: Last Great Expectations run `manual_20261123T013100`: PASSED (370,998 rows, 0 critical / 1 warning failures). Row reconciliation: raw 371003 -> clean 370,998 -> loaded in fact 370,998.

## Questions addressed
1. Is road-crash severity improving or worsening over time?
2. When (hour / weekday) are crashes most likely to be severe?
3. Which vehicle types and crash classes carry the highest risk?
4. Do rainy hours change severity?
5. Which road users bear the historical fatality burden?
6. How good is the severity model that feeds the real-time stream?

## Findings
- **Trend.** The severe-crash rate ranged from 10.8% (2019) to 30.1% (2024); it moved from 13.3% in 2016 to 30.1% in 2024.
- **Time of day.** The source has no usable hour of day (all events fall in one hour bucket), so hour-based conclusions are not supported by this dataset.
- **Weekend effect.** Severe rate is 15.2% on weekends vs 13.2% on weekdays (+2.0 pp).
- **Vehicle profile.** `"BUS ARTICULADO"` has the highest severe rate (87.2%, n=608).
- **Crash class.** `Atropello` is the most severe class (93.1%, n=6,611).
- **Historical victims (Source 2).** 5,254 deaths in 2004-2021; `PEATON` is the largest group (41.3%). Vulnerable users (pedestrians, motorcyclists, cyclists) weigh most.
- **Model.** On the hold-out set the pipeline reaches ROC-AUC 0.87, recall 0.82 and precision 0.42: it is tuned to catch most severe crashes at the price of many false alarms (acceptable for triage, not for automatic decisions). Temporal hold-out (2024): ROC-AUC 0.92.

## Charts
![annual](annual_severity_rate.png)
![hour](severity_by_hour.png)
![weekday](severity_by_weekday.png)
![vehicle](severity_by_vehicle.png)
![risk](top_risk_combinations.png)
![victims](historical_victims.png)
![model](model_metrics.png)

## Recommendations
- Focus enforcement and awareness on the vehicle/crash-class profiles with the highest severe rate.
- Use the real-time HIGH alerts to prioritise dispatch; treat model output as triage support, not a decision.
- Capture exact crash time, comuna/barrio and event-date weather at source: today these limit every analysis above.
