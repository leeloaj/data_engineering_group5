# Creator Listening Analytics

Data Engineering Project 2, Group 5: a working data warehouse and ETL pipeline for the business brief and star schema designed in Project 1 ([Report1.pdf](docs/Report1.pdf)).

## Goal

Provide automated listening statistics and audio characteristic insights to creators (musicians/bands), enabling them to understand track performance over time and strategically curate music for target audiences.

**Business questions**

| | Question | Answered from |
|---|---|---|
| BQ1 | Which of an artist's tracks receive the highest total streams? | `fact_track_performance` |
| BQ2 | How does the popularity of an artist's tracks change month by month? | `fact_track_daily_popularity` |
| BQ3 | Which audio characteristics (danceability, energy, valence, ...) go with higher popularity? | `dim_track.audio_features` + `fact_track_daily_popularity` |
| BQ4 | Which countries stream an artist's catalogue the most? | `fact_track_performance` + `dim_country` |
| BQ5 | How do an artist's new releases perform in their first 30 days compared with previous releases? | `fact_track_performance` + `dim_track.release_date` |

**KPIs:** total streams, average track popularity (average daily chart points per track), and month-over-month stream growth. Queries: [`sql/business_questions.sql`](sql/business_questions.sql). Results: [Results](#results-of-the-business-questions).

## Data sources

| Source | Type | Loaded by | Frequency | Volume |
|---|---|---|---|---|
| [Spotify Charts dataset (Kaggle)](https://www.kaggle.com/datasets/dhruvildave/spotify-charts) | CSV, 2017-2021, 70 regions | `spotify_backfill_kaggle` | one-off backfill | 26.2M rows (top 200 + viral 50) |
| [Spotify Charts](https://charts.spotify.com) | JSON API, latest daily chart | `spotify_charts_daily` | daily, 10:00 UTC | ~400 rows/day (Global + Estonia) |
| [Spotify Web API](https://developer.spotify.com/documentation/web-api/reference/get-track) | JSON API, track and artist metadata | both DAGs | daily, capped | one record per track |
| [ReccoBeats API](https://reccobeats.com/docs/apis/get-audio-features) | JSON API, audio features | both DAGs | daily, capped | one record per track |

Datasets are linked by Spotify track ID. Stream counts exist only for tracks that appear on a chart, so streams mean "streams while on the Top 200".

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        K[Kaggle charts CSV<br/>2017-2021]
        C[Spotify Charts API<br/>daily]
        S[Spotify Web API<br/>track metadata JSON]
        R[ReccoBeats API<br/>audio features JSON]
    end
    subgraph Airflow["Airflow (LocalExecutor, Docker)"]
        D1[spotify_charts_daily]
        D2[spotify_backfill_kaggle]
    end
    subgraph PG["PostgreSQL 16 warehouse (warehouse-db)"]
        B[(bronze<br/>chart_entries<br/>track_enrichment JSONB)]
        SV[(silver<br/>stg_* views)]
        G[(gold<br/>star schema)]
    end
    K --> D2
    C --> D1
    S --> D1 & D2
    R --> D1 & D2
    D1 & D2 -- Python loaders --> B
    B -- dbt --> SV -- dbt --> G
    G --> Q[sql/business_questions.sql]
```

| Layer | Schema | Built by | Contents |
|---|---|---|---|
| Bronze | `bronze` | Python loaders in [`ingestion/`](ingestion), run by Airflow | `chart_entries` (one row per source x date x region x chart type x track, original row kept as JSONB) and `track_enrichment` (raw API responses as JSONB). DDL: [`sql/bronze.sql`](sql/bronze.sql) |
| Silver | `silver` | dbt views | cleaned and deduplicated charts (live data wins over Kaggle for the same chart), parsed API JSON, artist lists |
| Gold | `gold` | dbt tables | the star schema below. Table definitions: the dbt models in [`dbt/models/gold`](dbt/models/gold) and [`gold.yml`](dbt/models/gold/gold.yml) |

Airflow keeps its own metadata in a separate PostgreSQL container (`airflow-db`), so the warehouse only holds project data.

### Star schema (gold)

| Table | Type | Grain / contents |
|---|---|---|
| `fact_track_performance` | fact, incremental | **one row per track, per country chart, per calendar date** from Spotify's daily Top 200. The worldwide chart is its own chart with `country_code = 'GLOBAL'`. Key `(track_key, country_key, date_key)`. Measures: `streams`, `chart_position` |
| `fact_track_daily_popularity` | fact, incremental | **one row per track per calendar date** on which the track is on at least one daily Top 200 chart. Measures: global position and streams, countries charted, best country position, `chart_points` (200 for #1 ... 1 for #200, summed over country charts) |
| `dim_track` | dimension, SCD 1 | one row per charted track: title, album, release date and precision, duration, explicit, latest Spotify popularity, `audio_features` (JSONB) |
| `dim_artist` | dimension, SCD 1 | one row per credited artist |
| `bridge_track_artist` | bridge | every artist of every track, so featured artists get credit |
| `dim_country` | dimension, SCD 0 | Spotify chart regions (ISO code, name, continent), from a dbt seed |
| `dim_date` | dimension, SCD 0 | calendar 2017-2030 |

### Why PostgreSQL

- **Volume fits one node.** About 26M bronze rows and 20M fact rows; a full dbt build takes about 5-6 minutes and a rerun with no new data about 3 minutes.
- **Update pattern.** One large backfill, then a few hundred rows a day plus enrichment records. The facts are incremental with `delete+insert` on the grain key, and bronze uses primary keys with `ON CONFLICT DO NOTHING`. Row-level upserts like these are what PostgreSQL does well; columnar engines prefer large batch appends.
- **Semi-structured API data.** The Spotify and ReccoBeats responses are stored as `JSONB` and parsed in dbt with `->>`, so no API field is lost and the bronze tables never need a schema change.
- **Tooling.** `dbt-postgres` is mature, Airflow's `PostgresHook` is built in, and the official Docker image keeps setup to one command.
- **Trade-off.** DuckDB or ClickHouse would scan the 20M-row fact faster for whole-table aggregations, because they read only the needed columns and compress them. Our questions filter on one artist first and join small dimensions, so a row store with indexes answers them in seconds, and we avoid running a second engine for the single-row upserts.

### Extra credit: semi-structured data (option B)

Both enrichment APIs return nested JSON. The loaders store each response unchanged in `bronze.track_enrichment.raw_json` (`JSONB`), with `status = found/missing`, so a failed or empty lookup is recorded too. dbt then:

1. extracts typed columns in silver ([`stg_spotify_track_snapshots`](dbt/models/silver/stg_spotify_track_snapshots.sql), [`stg_audio_features`](dbt/models/silver/stg_audio_features.sql)),
2. unnests the `artists` array into one row per artist ([`stg_spotify_track_artists`](dbt/models/silver/stg_spotify_track_artists.sql)), which becomes `dim_artist` and `bridge_track_artist`,
3. rebuilds the audio features as a `JSONB` object in `dim_track.audio_features`, read in BQ3 with `audio_features->>'energy'`.

Compared with conventional tables, the raw JSON keeps every field the APIs return (we can add columns later by changing a dbt model, without reloading), and API changes do not break the load. The cost is that types and required fields are checked in dbt rather than by the table definition, and JSON fields cannot be indexed as cheaply as columns, so gold uses typed columns for anything that is filtered or joined.

## Running the pipeline (Docker + Airflow)

Requirements: Docker Desktop (Windows/macOS, WSL 2 backend on Windows) or Docker Engine with Compose v2, about 10 GB free disk.

1. **Configure.** Copy `.env.example` to `.env`. On Linux/WSL set `AIRFLOW_UID` to the output of `id -u`; on Windows leave it blank. Fill in the credentials:

   | Variable | Needed for |
   |---|---|
   | `SPOTIFY_CLIENT_ID`, `SPOTIFY_CLIENT_SECRET` | Spotify Web API enrichment (release dates, artists) |
   | `SPOTIFY_CHARTS_TOKEN` | fallback for the daily chart download; normally set in Airflow, see step 4 |
   | `KAGGLE_USERNAME`, `KAGGLE_KEY` | only if `data/kaggle/charts.csv` is absent and Kaggle asks for a sign-in |
   | `WAREHOUSE_DB_*`, `AIRFLOW_*` | defaults work for local use |

2. **Kaggle history (optional, faster).** Download the archive from Kaggle and extract `charts.csv` to `data/kaggle/charts.csv`. Without it, the backfill downloads the archive itself.
3. **Start.** `docker compose up -d --build`, then open http://localhost:8080 (user `admin`, password `admin`). Check `docker compose exec airflow-scheduler airflow dags list-import-errors` prints nothing.
4. **Charts token.** Spotify Charts has no public API key: copy a token from your browser (steps in [airflow/README.md](airflow/README.md#renewing-the-spotify-charts-token)) into **Admin -> Variables -> `spotify_charts_token`**.
5. **Backfill once.** Trigger `spotify_backfill_kaggle`. Parameters: `regions` (`all`, or `global,ee` for a quick test), `enrich_artist` (default `Arctic Monkeys`), `enrich_top_tracks` (default 500).
6. **Daily.** Unpause `spotify_charts_daily`; it runs at 10:00 UTC.
7. **Answer the questions.**
   ```sh
   docker compose exec -T warehouse-db psql -U warehouse -d warehouse -v artist="Arctic Monkeys" -f /sql/business_questions.sql
   ```

Details for each task, parameters and troubleshooting: [airflow/README.md](airflow/README.md).

## Airflow DAGs

```mermaid
flowchart LR
    subgraph daily["spotify_charts_daily (10:00 UTC)"]
        T[check_charts_token] --> IG[ingest_global] & IE[ingest_ee]
        IG & IE -- all done --> ER[enrich_reccobeats] & ES[enrich_spotify]
        ER & ES -- all done --> QC[quality_checks] --> DB[dbt_build]
        ER & ES -- all done --> CF[check_freshness]
        DB & CF --> RF[report_failures]
    end
    subgraph backfill["spotify_backfill_kaggle (manual)"]
        LK[load_kaggle] --> EB[enrich_backfill] --> DB2[dbt_build] --> RF2[report_failures]
    end
```

Screenshots from the Airflow UI (daily run of 2026-11-27, all tasks green; backfill graph):

![spotify_charts_daily run](docs/images/airflow_daily_dag.png)
![spotify_backfill_kaggle graph](docs/images/airflow_backfill_dag.png)

- **Parameterisation:** the daily DAG passes the run date (`{{ data_interval_end | ds }}`) as the enrichment snapshot date; the backfill takes `regions`, `enrich_artist` and `enrich_top_tracks` as trigger parameters; regions, enrichment cap, market and staleness limit are settings at the top of the DAG file.
- **Data quality:** `quality_checks` runs [`sql/quality_checks.sql`](sql/quality_checks.sql) on bronze (duplicate grain, missing keys, negative streams or ranks outside 1-200, invalid enrichment records) and blocks dbt if any check returns rows; `check_freshness` fails if a region's newest live chart is more than 2 days old; dbt runs its own tests in `dbt build`.
- **Idempotency:** bronze tables have natural primary keys and the loaders insert with `ON CONFLICT DO NOTHING`; enrichment skips tracks already looked up; the gold facts are incremental with `delete+insert` on the grain key. Running a DAG again for the same date loads nothing new and succeeds.
- **Failure reporting:** a failed download does not stop dbt from building on the data already loaded, but `report_failures` turns the run red and logs one line per failed task with the likely cause and the fix.

## dbt models

```mermaid
flowchart LR
    BC[(bronze.chart_entries)] --> SCE[stg_chart_entries] --> SCT[stg_chart_tracks] --> SCTA[stg_chart_track_artists]
    BT[(bronze.track_enrichment)] --> SSS[stg_spotify_track_snapshots] --> SSA[stg_spotify_track_artists]
    BT --> SAF[stg_audio_features]
    SCTA & SSA --> STA[stg_track_artists]
    STA --> BTA[bridge_track_artist] & DA[dim_artist]
    SCT & SSS & SAF --> DT[dim_track]
    SEED[seed: spotify_regions] --> DC[dim_country]
    DD[dim_date]
    SCE & BTA & DC & DD --> FTP[fact_track_performance] --> FDP[fact_track_daily_popularity]
    DC --> FDP
```

Silver models are views (except `stg_chart_tracks`, a table); gold models are tables, the two facts incremental. Documentation and tests: [`silver.yml`](dbt/models/silver/silver.yml), [`gold.yml`](dbt/models/gold/gold.yml), [`sources.yml`](dbt/models/bronze/sources.yml) and singular tests in [`dbt/tests`](dbt/tests): uniqueness and not-null on keys, relationships from facts to every dimension, a composite-key uniqueness test on each fact grain, value ranges for Spotify popularity, chart positions and streams, and a check that no fake development data is present. To browse the generated docs and lineage graph: `docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt && dbt docs generate"`.

## Results of the business questions

Output of [`sql/business_questions.sql`](sql/business_questions.sql) for **Arctic Monkeys**, saved in full in [`docs/query_results.txt`](docs/query_results.txt). Regenerate it with step 7 of [Running the pipeline](#running-the-pipeline-docker--airflow).

**Data behind these results:** the Kaggle history loaded for the Global and Estonia charts only (`regions = global,ee`) plus the live daily charts: 470,573 fact rows from 2017-01-01 to 2026-11-25, 16,178 tracks, 400 of them with Spotify metadata and 229 with audio features. Country-level answers therefore cover Estonia only; loading `regions = all` extends them to all 69 countries without any query changes.

**BQ1. Most-streamed tracks** (Estonia, all dates)

| Track | Streams |
|---|---:|
| Why'd You Only Call Me When You're High? | 102,102 |
| Do I Wanna Know? | 27,095 |
| Four Out Of Five | 2,248 |
| Star Treatment | 1,587 |
| One Point Perspective | 1,454 |

Two tracks carry most of the artist's Estonian streams, both from the 2013 album *AM*, while the 2018 album *Tranquility Base Hotel & Casino* charted only briefly. "Do I Wanna Know?" appears under two Spotify track IDs (two releases of the same recording); the query keeps them apart.

**BQ2. Popularity over time.** Both *AM* tracks returned to the charts in late 2020 and peaked in February 2021: "Why'd You Only Call Me When You're High?" averaged 143 daily chart points in February 2021 (best global position #100) and "Do I Wanna Know?" 68, before falling off the Estonian chart in April-May 2021. The 2018 album tracks scored 24-34 points for about a week after release. Months with 0 points are months when a track was on the Global chart but not the Estonian one.

**BQ3. Audio characteristics and popularity** (181 tracks with audio features and chart data)

| danceability | energy | valence | tempo | loudness | acousticness | speechiness | instrumentalness |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 0.045 | 0.073 | 0.024 | -0.029 | 0.007 | -0.052 | -0.101 | -0.106 |

No feature has a meaningful linear relationship with chart popularity (all |r| <= 0.11). Among tracks that already chart, sound characteristics do not predict how well they do; the sample is small and will grow with daily enrichment.

**BQ4. Countries.** With only the Estonian country chart loaded, Estonia accounts for 100% of the artist's 144,920 country-chart streams. This question needs `regions = all` to be meaningful.

**BQ5. New vs previous releases.** No result yet: release dates come from the Spotify Web API, and the artist's tracks had not been enriched when the query ran. The backfill's `enrich_backfill` task now enriches them.

**KPIs**

| KPI | Value |
|---|---|
| Total streams 2017-2021 (country charts) | 141,350 |
| Average track popularity | 38.2 average daily chart points over 16 charted tracks |
| Stream growth, month over month | Jan 2021 +434%, Feb +47%, Mar -63%, Apr -84% (the late-2020 revival and its decline) |

## Changes since Project 1

- **Popularity over time (BQ2).** `dim_track.popularity` is Spotify's current score (SCD Type 1), so it cannot show change over time. Popularity history now comes from a second fact, `fact_track_daily_popularity`, measured in daily chart points.
- **Release dates (BQ5).** `dim_track` now has `release_date` and `release_date_precision`; BQ5 only compares tracks with exact release dates from 2017 on that have a full 30-day window, and leaves the GLOBAL chart out to avoid double counting.
- **Grain wording.** "Region" is now "country chart", because `dim_country.region` holds the continent.
- **Artists.** Tracks can have several artists; `bridge_track_artist` credits all of them, and the fact's `artist_key` is the first-listed artist.
- **Keys.** `dim_track` and `dim_artist` use md5 hash keys of the Spotify ID instead of sequences, so keys stay stable when dimensions are rebuilt.
- **Tools.** SQL transformations run in dbt instead of plain SQL scripts; Superset is not used, results are SQL query outputs.

---

The sections below describe running the loaders by hand, without Airflow.

## Bronze ingestion without Airflow

### Essential setup and first run

Use Python 3.10+ and a running PostgreSQL database. Copy [`.env.example`](.env.example) to `.env` and set `DATABASE_URL` to your database. The database role needs permission to create the `bronze` schema and its tables.

From the repository root, with your virtual environment active, install dependencies and load the bundled sample:

```sh
python -m pip install -r requirements.txt
python -m ingestion.ingest_charts data/examples/charts_data_example.csv
```

The loader initializes `bronze` automatically and prints the inserted row count. The sample load needs no Spotify token.

### Optional commands by use case

#### Load live charts into PostgreSQL

Set `SPOTIFY_CHARTS_TOKEN` in `.env` before running either command.

```sh
# Global daily chart
python -m ingestion.ingest_charts --latest

# Global weekly chart
python -m ingestion.ingest_charts --latest --weekly
```

Use `--region EE` for Estonia.

#### Backfill history or load your own CSV

```sh
python -m ingestion.ingest_charts --kaggle
python -m ingestion.ingest_charts path/to/single-day.csv --date 2026-10-20 --region EE
```

#### Add track metadata or audio features

```sh
# Enrich tracks already loaded into PostgreSQL
python -m ingestion.ingest_track_enrichment --source spotify_web_api --market EE
python -m ingestion.ingest_track_enrichment --source reccobeats --new-only --limit 20
```

To load the latest chart and run both enrichment sources in PostgreSQL, use `python -m ingestion.ingest_charts --latest --enrich` with Spotify Web API credentials configured.

#### Export files without PostgreSQL

Set `SPOTIFY_CHARTS_TOKEN` for `--latest`. The chart export option also accepts `--kaggle` or a local chart CSV in place of `--latest`.

```sh
# Save the latest chart as a CSV
python -m ingestion.ingest_charts --latest --output-dir data/exports

# Save the latest chart and a small ReccoBeats sample
python -m ingestion.ingest_charts --latest --output-dir data/exports --enrich --enrichment-source reccobeats --enrichment-limit 5

# Enrich tracks from a CSV without PostgreSQL
python -m ingestion.ingest_track_enrichment --csv data/examples/charts_data_example.csv --output-dir data/exports --source reccobeats --limit 5
```

### Credentials

Set variables in your environment or a local `.env` based on [`.env.example`](.env.example).

| Where | What to set |
| --- | --- |
| Database loads and database-backed enrichment | `DATABASE_URL` for PostgreSQL. |
| Spotify Charts (`--latest`) | `SPOTIFY_CHARTS_TOKEN` or `BEARER_TOKEN`. Replace the token manually when it expires. |
| Spotify track metadata | `SPOTIFY_CLIENT_ID` and `SPOTIFY_CLIENT_SECRET`, or `SPOTIFY_ACCESS_TOKEN`. These are Spotify Web API credentials. |
| Kaggle backfill (`--kaggle`) | Configure [KaggleHub credentials](https://github.com/Kaggle/kagglehub#authenticate) if Kaggle requires sign-in. |
| ReccoBeats (`--source reccobeats`) | No API key required. |
| Local CSV | No API key required unless you request Spotify Web API enrichment. |

[Detailed ingestion guide](ingestion/README.md)

## Transformation (dbt)

dbt builds the silver and gold layers (the star schema) from the bronze tables, so load bronze first. Tested with dbt 1.10.

In Docker, dbt is installed in the Airflow image and `compose.yml` sets the connection:

```sh
docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt && dbt build"
```

On your own machine (Python 3.13 or older), dbt connects to `warehouse-db` on port 5433 with the `.env.example` defaults:

```sh
python -m pip install "dbt-core==1.10.23" "dbt-postgres==1.10.2"
cd dbt
dbt build --profiles-dir .   # build all models and run all tests
```

[Detailed dbt guide](dbt/README.md)

## Files

- [`airflow/`](airflow): the two DAGs and the [Airflow guide](airflow/README.md).
- [`ingestion/`](ingestion): Python loaders for bronze ([guide](ingestion/README.md)).
- [`dbt/`](dbt): silver and gold models, tests and docs ([guide](dbt/README.md)).
- [`sql/`](sql): bronze DDL, data-quality checks, business-question queries.
- [`compose.yml`](compose.yml), [`Dockerfile`](Dockerfile), [`.env.example`](.env.example): the Docker setup.
- [Report1.pdf](docs/Report1.pdf): Project 1 report (business brief, model, data dictionary).
