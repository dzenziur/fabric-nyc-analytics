<h1 align="center">NYC Analytics</h1>

<p align="center">
  <strong>An end-to-end data platform on Microsoft Fabric, built to answer one question: does busier taxi traffic mean dirtier air in New York?</strong><br>
  Five public sources arrive in different formats, on different schedules and at different grains, land in a medallion lakehouse, and come out as a four-page Power BI report over a star schema.
</p>

---

## What it produces

A four-page Power BI report over the warehouse. The first page answers the question; the other three are supporting views, one per theme. The data covers 2021 to 2026, and each page below is shown for the year its text names. The [report as a PDF](docs/NYC%20Analytics.pdf) carries all four pages unfiltered, so its totals span every year rather than the one quoted here.

### ① Correlation

**No link found: busier taxi months are not dirtier months.** For 2023 the correlation is **0.228** with NO₂, **0.058** with PM2.5 and **&minus;0.020** with ozone, where 1.0 would mean they rise and fall together. Bars are trips, lines are pollutants.

![Correlation page: monthly taxi trips as bars against average PM2.5, NO2 and ozone as lines, with correlation coefficients above](docs/img/powerbi_correlation.png)

**Why that is a weaker test than it looks.** Three limits, and all three sit in the model rather than in the chart:

- **No shared geography.** OpenAQ stations and TLC taxi zones are different systems with no common key, and reverse-geocoding sensor coordinates onto zone polygons is not implemented. The comparison is therefore **city-wide**, not zone against zone.
- **Taxis are a slice of traffic,** not traffic itself, so a real effect could be diluted beyond detection.
- **Weather is not in the model.** Wind, rain and sunlight are major drivers of day-to-day pollutant levels, and Open-Meteo data is ingested and cleaned into Silver — but it was promoted to Grafana rather than to Gold, so it cannot be held constant here.

Holding weather constant would mean a weather dimension in the warehouse and a model that controls for it, not a different visual. That is the honest next step, and it is why the page is read as *no link found in this comparison* rather than as a finding about traffic and air quality.

### ② Mobility

**2022 was a recovery year: 39M trips and $575.86M of revenue, up 28% and 40.7% on 2021.** Where and when they happen — the ten busiest pickup zones, headline totals against the previous year, and every day of the year as a line. JFK Airport and the Upper East Side are the busiest pickups, and the daily line carries a clear weekly rhythm.

![Mobility page: top pickup zones, trip and revenue totals, and a daily trips line for 2022](docs/img/powerbi_mobility.png)

### ③ Air quality

**In 2025 only NO₂ breaches the WHO 24-hour guideline: 30.62 µg/m³ against a limit of 25.** How clean the air actually is — the dirtiest monitoring stations, every monitor in the region on an Azure Maps view, and daily pollutant lines against those guidelines. PM2.5 (8.50) and ozone (53.78) stay well inside, hence one red card and two green.

![Air quality page: worst stations by PM2.5, a map of monitoring stations around New York, and daily pollutant trends](docs/img/powerbi_air_quality.png)

### ④ Economic impact

**The same revenue in two currencies, so exchange-rate movement is visible rather than hidden.** What the trade is worth — revenue per year in dollars and euros, US GDP for scale, and the USD/EUR rate underneath. 2023 took $735.60M, up 27.7% on the year before.

![Economic impact page: taxi revenue in USD and EUR by year, US GDP, revenue as a share of GDP, and the USD to EUR rate](docs/img/powerbi_economic_impact.png)

---

## Architecture

```mermaid
flowchart LR
    subgraph SRC[Sources]
        direction TB
        S1[NYC TLC taxi]
        S2[OpenAQ air quality]
        S3[World Bank GDP]
        S4[ECB FX rates]
        S5[Open-Meteo weather]
    end
    subgraph FAB[Microsoft Fabric]
        direction LR
        BRZ[(Bronze<br/>Lakehouse)]
        SLV[(Silver<br/>Lakehouse)]
        GLD[(Gold Warehouse<br/>star schema)]
        SM[Semantic model<br/>Direct Lake]
        PBI[Power BI<br/>4-page report]
        BRZ --> SLV --> GLD --> SM --> PBI
    end
    subgraph EXT[External stack - Docker]
        direction TB
        GRAF[Grafana weather]
        TG[Telegram DQ bot]
        PA[Power Automate<br/>email + push]
    end
    SRC ==> BRZ
    SLV -. weather .-> GRAF
    SLV -. DQ .-> TG
    GLD -. DQ .-> TG
    GLD -. monthly .-> PA
```

| Layer | Rule it obeys |
|---|---|
| **Bronze** | Raw data lands and is never edited again, so cleaning can always be redone from the original. |
| **Silver** | Owns every correction: deduplication, type casting, unit conversion, standardisation. |
| **Gold** | A star schema in the warehouse, shaped for queries rather than for storage. |

## What goes through it

Five sources and six feeds, through four ingestion patterns, because no single one fits all of them.

| Source | Format | Ingested by | Cadence | Bronze rows |
|---|---|---|---|---|
| NYC Taxi (TLC) | Parquet, 63 files | Data Factory pipeline | Monthly | **209,840,160** |
| OpenAQ measurements | JSON API + S3 archive | PySpark notebook, `boto3` | Daily | 2,402,054 |
| OpenAQ locations | JSON API | PySpark notebook | Daily | 24,543 |
| Open-Meteo weather | JSON API | PySpark notebook | Hourly | 8,760 |
| ECB FX rates | CSV API | Dataflow Gen2 | Daily | 7,071 |
| World Bank GDP | JSON API | Dataflow Gen2 | Yearly | 6,916 |

**Cleaning is visible in the numbers.** 209.8M raw taxi rows become **201.4M** in Silver, and 2.40M air-quality readings become **1.66M** — rows that failed validation never reach Gold. Gold then aggregates to `FactTaxiDaily` (432,403 rows) and `FactAirQualityDaily` (76,792), with `DimDate`, `DimZone`, `DimFX` and `DimGDP` around them.

Full table-by-table counts: [`docs/architecture.md`](docs/architecture.md#key-numbers).

## Engineering decisions

The ones a reviewer tends to ask about. All thirteen, with the alternatives that were rejected, are in [`docs/architecture.md`](docs/architecture.md#architectural-decisions).

| Decision | What was chosen | Why |
|---|---|---|
| Reading a public S3 bucket from Fabric Spark | `boto3` with unsigned requests, parallelised with `ThreadPoolExecutor`, then handed to Spark | Fabric Spark hardcodes its AWS credential chain and will not accept an anonymous provider, so `spark.read.csv("s3a://...")` cannot read a public bucket at all. Going through the Python layer bypasses S3A entirely. |
| Writing Gold idempotently | Read, filter out the target range, union the fresh rows, overwrite | `synapsesql` offers only append or full overwrite. Append duplicates every row on a re-run; full overwrite erases every year outside the current range. This is the only option that can be run twice safely. |
| One pipeline or two | One orchestrator with a cascading `force_refresh` | Two orchestrators were rejected: the requirement was a frequency, not two separate schedules. Delta Change Data Feed was rejected as over-engineered at this scale. |
| API ingestion vs file ingestion | Dataflow Gen2 for APIs, Copy Activity for files | Power Query handles JSON pagination natively; Copy Activity is built for large binary transfers. Using one tool for both would cost more than it saves. |
| Gold shape | Star schema, not a flat table | Measures separate from attributes, additive across any dimension, and a new fact table can reuse `DimDate` and `DimZone`. |

The S3 row, as it actually looks in `bronze_ingest_openaq_measurements`:

```python
s3 = boto3.client(
    "s3",
    config=Config(
        signature_version=UNSIGNED,              # skip credential signing entirely
        max_pool_connections=STATION_WORKERS * MAX_WORKERS,   # 8 x 16 = 128 concurrent GETs
    ),
    region_name="us-east-1",
)
```

The default pool of 10 would queue those requests and warn; sizing it to the worker product is what makes the parallel fetch actually parallel.

## Data model and security

Two fact tables around shared dimensions, served to Power BI through a Direct Lake semantic model — Power BI reads the Delta files in OneLake directly, with no import and no scheduled refresh.

![The star schema semantic model, with fact tables surrounded by shared dimensions](docs/img/semantic_model.png)

Row-Level Security limits each dispatcher role to its own service zone, so two people opening the same report see different rows.

![Row-Level Security roles defined on the semantic model](docs/img/rls_security_roles.png)

## Orchestration

One pipeline, `pl_master_orchestrator`, runs Bronze ingestion in parallel, then Silver, then Gold.

![The master orchestrator pipeline as designed in Data Factory](docs/img/pl_master_orchestrator_design.png)

It serves two jobs from the same definition, switched by a single `force_refresh` flag that cascades to every notebook:

- **Backfill** — a one-off rebuild of 2021 to 2026, roughly 10 to 15 minutes.
- **Incremental** — twice daily, typically **1 to 2 minutes**, because each table knows its own way to catch up: a watermark and `MERGE INTO` for air quality, a partition diff for taxi trips, and a seven-day re-aggregation window for the fact tables so late-arriving data and a missed run both heal themselves.

Small dimensions are simply overwritten each run: the bookkeeping would cost more than it saves.

## Beyond Fabric

Three integrations read from the Fabric SQL endpoint and run locally under Docker Compose. Nothing writes back: Fabric stays the source of truth.

**Grafana** over InfluxDB for weather, because a time series at this granularity belongs in a time-series database rather than in the semantic model.

![A Grafana dashboard of New York weather measurements](docs/img/grafana_weather.png)

<table>
<tr>
<td width="40%">
<img src="docs/img/telegram_report.png" alt="A Telegram message containing a Great Expectations data quality report">
<br><sub><strong>A Telegram bot</strong> posts the Great Expectations run, so a failed expectation arrives as a notification instead of waiting in a log.</sub>
</td>
<td width="60%">
<img src="docs/img/power_automate_email.png" alt="The e-mail the Power Automate flow sends, carrying the monthly slice">
<br><sub><strong>Power Automate</strong> picks up a monthly Gold slice from Dropbox and fans it out to e-mail and a phone notification.</sub>
</td>
</tr>
</table>

<p align="center">
<img src="docs/img/power_automate_flow.png" alt="The Power Automate flow that picks up the exported file and fans it out" width="220">
<br><sub>The flow itself: pick up the file, parse the JSON, build the table, send both.</sub>
</p>

## Tech stack

| Layer | Tooling |
|---|---|
| Lakehouse and warehouse | Microsoft Fabric — OneLake, Delta Lake, T-SQL |
| Ingestion and ETL | PySpark notebooks, Data Factory pipelines, Dataflows Gen2, `boto3` |
| Modelling | Star schema in the Fabric Warehouse, Direct Lake semantic model |
| BI | Power BI — four pages, DAX measures, Row-Level Security, Azure Maps |
| Infrastructure as code | Terraform — workspace, lakehouses, warehouse |
| External stack | Docker Compose — InfluxDB, Grafana, a Python app; Dropbox and Power Automate |
| Data quality | Great Expectations, reported through a Telegram bot |
| Source control | Fabric Git integration for notebooks and the report |

<details>
<summary><strong>Running it</strong></summary>

**Fabric.** Clone the repository and push it to your own, then in the Fabric UI open **Workspace → Source control → Update all** and run `pl_master_orchestrator`. Service-principal setup is in [`docs/how_to_run.md`](docs/how_to_run.md).

**The Docker stack.** It needs a reachable Fabric SQL endpoint and a `.env`; see the same document.

```sh
make build               # build the app image
make up                  # influxdb + grafana + app + telegram bot
make weather-sync-once   # one Fabric to InfluxDB sync
make ge-report           # run the data-quality checks
make export-json         # export a monthly Gold slice to Dropbox
```

Grafana is then on `http://localhost:3000` and InfluxDB on `http://localhost:8086`. `make help` lists every command.

</details>

<details>
<summary><strong>Where to read more</strong></summary>

| Question | Document |
|---|---|
| What is the architecture, and why this one? | [`docs/architecture.md`](docs/architecture.md) |
| What is in each table? | [`docs/data_dictionary.md`](docs/data_dictionary.md) |
| How do I run it end to end? | [`docs/how_to_run.md`](docs/how_to_run.md) |
| Which Fabric items exist? | [`fabric/README.md`](fabric/README.md) |

</details>
