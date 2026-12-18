# NYC Analytics

> ## Does busier taxi traffic mean dirtier air in New York?
>
> We cleaned **210 million taxi trips** and **2.4 million air-quality readings** into one model and compared them month by month, city-wide. They barely move together: for 2023 the correlation is **0.228** with NO₂, **0.058** with PM2.5 and **−0.020** with ozone, where 1.0 would mean they rise and fall as one. So taxi volume is not what sets New York's air quality. Weather does far more to it day to day, and holding weather constant is the one thing this model cannot yet do.

An end-to-end data platform on Microsoft Fabric built to answer that: five public sources, a medallion lakehouse, a star schema, and a four-page Power BI report.

---

## What it produces

A four-page Power BI report over the warehouse. The first page answers the question; the other three are supporting views, one per theme. The data covers 2021 to 2026; each screenshot below is filtered to a single year. All four pages as a [PDF](docs/NYC%20Analytics.pdf), unfiltered across every year.

### ① Correlation — monthly taxi trips against PM2.5, NO₂ and ozone, with correlation coefficients

![Correlation page: monthly taxi trips as bars against average PM2.5, NO2 and ozone as lines, with correlation coefficients above](docs/img/powerbi_correlation.png)

**What the comparison cannot see.** OpenAQ stations and TLC zones share no key, so this is city-wide rather than zone by zone; taxis are a slice of traffic, not traffic itself; and weather, the strongest driver of daily pollutant levels, is cleaned into Silver but never promoted to Gold, so it cannot be held constant.

### ② Mobility — top pickup zones, headline totals, daily trips trend

![Mobility page: top pickup zones, trip and revenue totals, and a daily trips line for 2022](docs/img/powerbi_mobility.png)

### ③ Air quality — top stations by average, a monitor map, daily pollutant trends

![Air quality page: worst stations by PM2.5, a map of monitoring stations around New York, and daily pollutant trends](docs/img/powerbi_air_quality.png)

### ④ Economic impact — revenue in dollars and euros, US GDP, the USD/EUR rate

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

## Data model and security

Two fact tables around shared dimensions, served to Power BI through a Direct Lake semantic model — Power BI reads the Delta files in OneLake directly, with no import and no scheduled refresh.

![The star schema semantic model, with fact tables surrounded by shared dimensions](docs/img/semantic_model.png)

<details>
<summary><strong>Row-Level Security</strong></summary>

Each dispatcher role is limited to its own service zone, so two people opening the same report see different rows.

![Row-Level Security roles defined on the semantic model](docs/img/rls_security_roles.png)

</details>

## Orchestration

One pipeline, `pl_master_orchestrator`, runs Bronze ingestion in parallel, then Silver, then Gold.

![The master orchestrator pipeline as designed in Data Factory](docs/img/pl_master_orchestrator_design.png)

It serves two jobs from the same definition, switched by a single `force_refresh` flag that cascades to every notebook:

- **Backfill** — a one-off rebuild of 2021 to 2026, roughly 10 to 15 minutes.
- **Incremental** — twice daily, typically **1 to 2 minutes**. Each table catches up its own way: a watermark and `MERGE INTO` for air quality, a partition diff for taxi trips, a seven-day re-aggregation window for the fact tables so late data and missed runs heal themselves.

## Beyond Fabric

Three integrations read from the Fabric SQL endpoint under Docker Compose. Nothing writes back: Fabric stays the source of truth.

- **Telegram** delivers the data-quality report after every run.
- **Grafana** carries the weather series over InfluxDB, where a time series this granular belongs rather than in the semantic model.
- **Power Automate** sends the monthly slice to e-mail and to the phone.

![A Grafana dashboard of New York weather measurements](docs/img/grafana_weather.png)

<table>
<tr>
<td width="45%" valign="top">
<img src="docs/img/telegram_report.png" width="100%" alt="A Telegram message containing a Great Expectations data quality report">
<br><sub>The Great Expectations run, as it arrives in Telegram.</sub>
</td>
<td width="35%" valign="top">
<img src="docs/img/power_automate_email.png" width="100%" alt="The e-mail the Power Automate flow sends, carrying the monthly slice">
<br><sub>The monthly slice, as it arrives by e-mail.</sub>
</td>
<td width="20%" valign="top">
<img src="docs/img/power_automate_flow.png" width="100%" alt="The Power Automate flow that picks up the exported file and fans it out">
<br><sub>The flow: pick up, parse, build the table, send both.</sub>
</td>
</tr>
</table>

## Tech stack

| Layer | Tooling |
|---|---|
| Platform | <img src="https://api.iconify.design/selfhst/microsoft.svg" height="14" alt=""> **Microsoft Fabric** — OneLake, Delta Lake, a star schema in the T-SQL warehouse, Direct Lake semantic model |
| Ingestion and ETL | <img src="https://api.iconify.design/devicon/apachespark.svg" height="14" alt=""> **PySpark** notebooks, Data Factory pipelines, Dataflows Gen2, `boto3` |
| BI | <img src="https://api.iconify.design/logos/microsoft-power-bi.svg" height="14" alt=""> **Power BI** — four pages, DAX measures, Row-Level Security, Azure Maps |
| Infrastructure | <img src="https://api.iconify.design/logos/terraform-icon.svg" height="14" alt=""> **Terraform** for the workspace; <img src="https://api.iconify.design/logos/docker-icon.svg" height="14" alt=""> **Docker Compose** running <img src="https://api.iconify.design/logos/influxdb-icon.svg" height="14" alt=""> InfluxDB, <img src="https://api.iconify.design/logos/grafana.svg" height="14" alt=""> Grafana and <img src="https://api.iconify.design/logos/python.svg" height="14" alt=""> a Python app |
| Integrations | Great Expectations checks, <img src="https://api.iconify.design/logos/dropbox.svg" height="14" alt=""> **Dropbox** exports, <img src="https://api.iconify.design/selfhst/microsoft-power-automate.svg" height="14" alt=""> **Power Automate** fan-out |

Notebooks and the report are version-controlled through Fabric Git integration.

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
