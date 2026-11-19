# Smart Irrigation IoT Analytics Platform

This local pilot replays real hourly station records through Kafka and Spark Structured Streaming. PostgreSQL produces a station/day table with an auditable duplicate policy. Streamlit compares measurements, forecast errors and replay health.

![Observed soil moisture and air temperature in May 2024](reports/figures/station-series.png)

## Source and forecasting

The USDA NRCS [Soil Climate Analysis Network](https://www.nrcs.usda.gov/resources/data-and-reports/soil-climate-analysis-network) supplied 744 records each from Powder Mill, Maryland, and Rock Springs, Pennsylvania. The [manifest](data/source-manifest.json) identifies the requests and checksums. Volumetric moisture at four inches and relative humidity remain in percent. Air temperature and precipitation are converted to degrees Celsius and millimetres. Event time preserves the source station clock. Processing delay uses Kafka and Spark system timestamps.

The forecasting pilot compares persistence, ridge regression and histogram gradient boosting three hours ahead. Models use current and lagged station measurements. Training and calibration end before future targets could enter the next split. Across 330 held-out forecasts, validation-selected ridge improves MAE over persistence at Rock Springs (0.345 versus 0.456 percentage points). Its error is higher at Powder Mill (0.494 versus 0.436). Station-specific 95th-percentile calibration residuals flag departures from forecasts. A high residual has several possible causes.

- [Forecast errors](reports/figures/forecast-errors.png) compare held-out support by station.
- [Forecast traces](reports/figures/holdout-forecast.png) align predictions and observations.
- [Residual flags](reports/figures/residual-flags.png) use thresholds fixed before test.
- [Rainfall and storage change](reports/figures/storage-and-rain.png) show the scenario for a uniform 100 mm layer. The data provide no direct measure of irrigation, evapotranspiration or net consumption.
- [Diurnal temperatures](reports/figures/diurnal-temperature.png) illustrate the observed station cycles.

## Local pipeline

~~~mermaid
flowchart LR
  A[Hourly USDA SCAN export] --> B[Kafka keyed events]
  B --> C[Spark Structured Streaming and checkpoint]
  C --> D[Parquet delivery evidence]
  D --> E[PostgreSQL idempotent merge]
  E --> F[Daily rollups and health dashboard]
~~~

Spark reuses its checkpoint when the snapshot is sent twice. The application validates station identity, dates and numeric bounds, records delivery timestamps and stages distinct event IDs in PostgreSQL. The merge groups by station and calendar day and retains a single row for each source event. Conflicting payloads under the same ID fail before loading. Database and broker ports remain internal to Compose.

The local test processed 1,488 initial deliveries and 2,976 cumulatively after the second replay. PostgreSQL retained the same 1,488 observations in 62 station/day groups. Both CSV exports had the same SHA-256. [Measured replay results](reports/replay-verification.json) · [Replay counters and latency](reports/figures/replay-health.png) · [Dashboard capture](reports/figures/dashboard.png)

## Reproduce

Use Python 3.13, PowerShell 7 and Docker Desktop.

~~~powershell
python -m pip install -r requirements.txt
python study.py
python -m pytest -q
./replay.ps1
python -m streamlit run dashboard.py
docker compose stop kafka postgres
~~~

The first replay may fetch the pinned Kafka connector and Docker images. The script creates a local database credential in the ignored environment file. The workload uses two local Spark threads and explicit memory caps. The clock latency includes launch and batch overhead. The experiment uses historical records, with operational validation still needed for a live feed.

<!-- RELEASE-GALLERY -->

## Architecture and technologies

Numbered SCAN snapshots feed Kafka, Spark and a PostgreSQL uniqueness check. The Streamlit interface combines station observations and aggregate replay statistics.

## Visualizations

![Diurnal temperature](reports/figures/diurnal-temperature.png)

![Forecast errors](reports/figures/forecast-errors.png)

![Holdout forecast](reports/figures/holdout-forecast.png)

![Replay health](reports/figures/replay-health.png)

![Residual flags](reports/figures/residual-flags.png)

![Station series](reports/figures/station-series.png)

![Storage and rain](reports/figures/storage-and-rain.png)

[Executed notebook](notebooks/analysis.ipynb) · [Evaluation metrics](reports/metrics.json) · [Local QA](reports/QA.md)

## Application demo

```text
python -m streamlit run dashboard.py
```

![Dashboard in Microsoft Edge](reports/figures/dashboard.png)

## Future improvements

Run a prospective replay with late arrivals, missing sensor periods and time-zone transitions.
