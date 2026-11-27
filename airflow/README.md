# Airflow DAGs: how to set up and run them

This guide is for someone who has just cloned the repo and wants to run the Airflow DAGs. It covers what the DAGs do, how to start the environment, how to run them (from the web UI and from the command line), and what to do when something goes wrong. For what the data and the dbt models mean, see [`../ingestion/README.md`](../ingestion/README.md) and [`../dbt/README.md`](../dbt/README.md).

---

## 1. What is here

All DAGs live in one file: [`dags/spotify_charts_pipeline.py`](dags/spotify_charts_pipeline.py). It defines two DAGs:

| DAG | When it runs | What it does |
|---|---|---|
| `spotify_charts_daily` | every day at 10:00 UTC (12:00 in Tallinn in winter) | loads the latest Spotify charts and track enrichment into the `bronze` schema, checks the data, then builds the dbt silver and gold layers |
| `spotify_backfill_kaggle` | only when you start it by hand | one-off load of the Kaggle chart history (2017-2021, all regions), then a dbt build |

Airflow runs inside Docker. The repo folders are mounted into the containers, so the DAG code can use the same ingestion scripts, SQL files and dbt project that you have on disk:

| On your machine | Inside the containers |
|---|---|
| `airflow/dags/` | `/opt/airflow/dags` |
| `ingestion/` | `/opt/airflow/ingestion` |
| `sql/` | `/opt/airflow/sql` |
| `dbt/` | `/opt/airflow/dbt` |

---

## 2. Setup

### Requirements

- Docker with Docker Compose v2 (`docker compose version` should work)
- Free ports `8080` (Airflow UI) and `5433` (warehouse database), or change them in `.env`

### Steps

1. **Create your `.env`** from the template:

   ```sh
   cp .env.example .env
   ```

2. **Edit `.env`.** The values that matter for the DAGs:

   | Variable | Needed by | Notes |
   |---|---|---|
   | `AIRFLOW_UID` | all | run `id -u` and put the number here, so files written into mounted folders belong to you |
   | `SPOTIFY_CHARTS_TOKEN` | `check_charts_token`, `ingest_global`, `ingest_ee` | fallback token for the Spotify Charts feed. The Airflow Variable `spotify_charts_token` takes priority (see *Renewing the Spotify Charts token*). Use the raw value without the `Bearer ` prefix. Keep either this line or the older `BEARER_TOKEN` line, not both |
   | `SPOTIFY_CLIENT_ID`, `SPOTIFY_CLIENT_SECRET` | `enrich_spotify` | Spotify Web API credentials for track metadata |
   | `KAGGLE_USERNAME`, `KAGGLE_KEY` | `load_kaggle` | only if Kaggle asks for a sign-in when downloading the history |

   The ReccoBeats enrichment (`enrich_reccobeats`) needs no credentials.

3. **Start everything:**

   ```sh
   docker compose up -d --build
   ```

   The first build takes a few minutes. The `airflow-init` container sets up the Airflow database and the admin user, then exits. That is normal.

4. **Check that the containers are healthy:**

   ```sh
   docker compose ps
   ```

   `airflow-webserver`, `airflow-scheduler`, `airflow-db` and `warehouse-db` should be running.

5. **Check that Airflow sees the DAGs:**

   ```sh
   docker compose exec airflow-scheduler airflow dags list-import-errors
   docker compose exec airflow-scheduler airflow dags list | grep spotify
   ```

   The first command should say `No data found`, which means there are no import errors. The second should list both DAGs. They can take up to a minute to appear after you add or change the file.

6. **Open the UI** at http://localhost:8080 and log in with `AIRFLOW_ADMIN_USER` and `AIRFLOW_ADMIN_PASSWORD` from `.env` (`admin` / `admin` in the template).

> **If you change `.env` later**, run `docker compose up -d` so the containers are recreated. A plain restart does not reload it.

---

## 3. How `spotify_charts_daily` works

```
                      ┌ ingest_global ┐                     ┌ enrich_reccobeats ┐                     ┌ check_freshness ──────────┐
check_charts_token ──>│               ├─ (all finished) ──> │                   ├─ (all finished) ──> │                           ├─> report_failures
                      └ ingest_ee     ┘                     └ enrich_spotify    ┘                     └ quality_checks -> dbt_build ┘
```

| Task | What it runs | If it fails |
|---|---|---|
| `check_charts_token` | makes one request to Spotify Charts with the token from the Airflow Variable `spotify_charts_token` (or, if that is empty, `SPOTIFY_CHARTS_TOKEN` / `BEARER_TOKEN` from `.env`) | fails at once, without retries, with the steps to renew the token. The two ingest tasks are then shown as `upstream_failed` (not run) instead of retrying an expired token |
| `ingest_global`, `ingest_ee` | `python -m ingestion.ingest_charts --latest --region <region>`: downloads the newest published daily chart for that region and loads it into `bronze.chart_entries` | retried twice, 10 minutes apart. Reruns are safe: rows that already exist are skipped |
| `enrich_reccobeats` | `python -m ingestion.ingest_track_enrichment --source reccobeats --new-only --limit 200 ...`: fetches audio features for up to 200 tracks that have never been looked up | the next run continues with the tracks still missing |
| `enrich_spotify` | the same command with `--source spotify_web_api`: fetches track metadata (title, popularity, release date, artists) | same as above |
| `quality_checks` | runs every query in [`sql/quality_checks.sql`](../sql/quality_checks.sql). Each query must return **0 rows** | the task fails and **dbt does not run** |
| `check_freshness` | checks that the newest live chart in `bronze` for each region is at most 2 days old | the task fails with a message naming the stale region. It does not block dbt |
| `dbt_build` | `cd /opt/airflow/dbt && dbt build`: loads the seed, builds silver and gold, and runs all dbt tests | the task fails |
| `report_failures` | looks at all the other tasks and fails if any of them failed or did not run. Its log has a summary with one line per problem task: what happened and what to do | this is what turns the whole run red |

### Failure behaviour

- Failed ingestion or enrichment tasks do **not** stop the run. `quality_checks` and `dbt_build` still run on the data already in the database. This is deliberate: a missing day should not block the rest.
- The run is **never green if something failed.** `report_failures` runs last and fails the run with a list of the failed tasks. A red `report_failures` together with a green `dbt_build` means "data was missing, but the models were built from what we had".
- `quality_checks` is the one hard gate. If bronze data is invalid, dbt does not build.

### Renewing the Spotify Charts token

Spotify has no official API for the Charts feed. The token comes from a signed-in browser session and only lasts a short time, so a scheduled run usually needs a fresh one.

1. Sign in at https://charts.spotify.com and open a chart.
2. Open DevTools (F12) -> **Network**, reload, and click a request to `charts-spotify-com-service`.
3. Under **Request Headers**, copy the `Authorization` value after `Bearer `.
4. In the Airflow UI go to **Admin -> Variables**. Create or edit the variable `spotify_charts_token` and paste the value. No `.env` edit or restart is needed.
5. In the failed run, click `check_charts_token` -> **Clear**, with **Downstream** ticked. The token check, ingest tasks and everything after them run again.

Airflow hides values of variables whose name contains `token`, so the token is masked in the UI and logs. When the variable is empty, the DAG falls back to `SPOTIFY_CHARTS_TOKEN` in `.env`.

### Settings you can change

They are at the top of `dags/spotify_charts_pipeline.py`:

| Setting | Default | Meaning |
|---|---|---|
| `REGIONS` | `["global", "ee"]` | charts to load every day. Use Spotify region codes |
| `ENRICH_LIMIT` | `200` | max tracks per enrichment source per run |
| `SPOTIFY_MARKET` | `"EE"` | catalog market for Spotify track metadata |
| `MAX_STALE_DAYS` | `2` | how old the newest chart may be before `check_freshness` fails |
| `SCHEDULE` | `"0 10 * * *"` | cron schedule, in UTC |

To add a data-quality check, append another query to `sql/quality_checks.sql` that returns the bad rows. The DAG removes lines starting with `--` and splits the file on `;`, so avoid semicolons inside comments or strings.

## 4. How `spotify_backfill_kaggle` works

Two tasks in a row:

1. `load_kaggle` loads the 2017-2021 history with `python -m ingestion.ingest_charts <csv>`. It reads `data/kaggle/charts.csv` when that file exists (extract `charts.csv` from the Kaggle `archive.zip` into `data/kaggle/`), and otherwise downloads the archive through KaggleHub. It has a 4-hour limit.
2. `enrich_backfill` fetches Spotify Web API metadata and ReccoBeats audio features for every charted track of `enrich_artist`, then for the `enrich_top_tracks` most-charted tracks overall. BQ3 needs audio features and BQ5 needs release dates, and the daily DAG only enriches 200 tracks a day, so this gives the business questions their data straight away. Tracks already looked up are skipped.
3. `dbt_build` builds silver and gold. It runs even if enrichment failed, so the chart data is still modelled. On the full history the first build takes roughly 5-6 minutes.
4. `report_failures` turns the run red with an explanation if any task failed.

Trigger parameters (use **Trigger DAG w/ config** in the UI):

| Parameter | Default | Meaning |
|---|---|---|
| `regions` | `all` | `all` loads about 26.2 million rows from 70 regions, needed for the real answers (BQ1, BQ4 and BQ5 sum over every country chart). `global,ee` loads about 650,000 rows, for a quick end-to-end test |
| `enrich_artist` | `Arctic Monkeys` | artist whose tracks are enriched; empty to skip |
| `enrich_top_tracks` | `500` | number of most-charted tracks to enrich as the BQ3 sample; `0` to skip |

Rerunning is safe: rows already in bronze and tracks already enriched are skipped, so you can test with `global,ee` and load `all` later.

Run it once, before relying on the daily DAG. Afterwards the daily enrichment works through the new track IDs, 200 per source per day, in ID order.

---

## 5. Running the DAGs from the web UI

1. On the **DAGs** page, switch the toggle next to the DAG on. New DAGs start paused. After you unpause `spotify_charts_daily`, Airflow often starts one run for the most recent missed day right away.
2. Press the **play button** on the right and choose "Trigger DAG" to start a run now. For `spotify_backfill_kaggle` this is the only way to run it.
3. Click the DAG name to open the **Grid** view. Each column is a run and each row is a task:

   | Colour | Meaning |
   |---|---|
   | dark green | success |
   | light green | running |
   | red | failed |
   | yellow | failed, waiting to retry |
   | orange | skipped because an upstream task failed |
   | grey / white | queued or not started |

4. Click a task square, then the **Logs** tab. What to look for:
   - `ingest_*`: `N inserted, M duplicates skipped`
   - `enrich_*`: `N found, M missing`
   - `quality_checks`: one "passed" line per check
   - `check_freshness`: the message names each region and its newest date
   - `dbt_build`: the last line, `PASS=... WARN=... ERROR=...`
   - `report_failures`: the list of failed tasks
5. To rerun a task, click it and choose **Clear**. Tick "downstream" to rerun everything after it too.

The times in the UI are in UTC by default. The clock dropdown in the top-right corner switches to your local time.

---

## 6. Running the DAGs from the command line

All commands run in the scheduler container, from the repo root. Replace the date with any date.

```sh
# start / stop scheduling
docker compose exec airflow-scheduler airflow dags unpause spotify_charts_daily
docker compose exec airflow-scheduler airflow dags pause spotify_charts_daily

# trigger a real run (shows up in the UI)
docker compose exec airflow-scheduler airflow dags trigger spotify_charts_daily
docker compose exec airflow-scheduler airflow dags trigger spotify_backfill_kaggle

# list the tasks
docker compose exec airflow-scheduler airflow tasks list spotify_charts_daily --tree

# run ONE task in the terminal (nothing is recorded in the UI)
docker compose exec airflow-scheduler airflow tasks test spotify_charts_daily quality_checks 2026-11-27

# run the WHOLE DAG in the terminal, in order, without the scheduler
docker compose exec -e DAG_NO_RETRIES=1 airflow-scheduler airflow dags test spotify_charts_daily 2026-11-27
```

`DAG_NO_RETRIES=1` turns retries off for that command. Without it, a failing task goes into its 10-minute retry wait, and `dags test` looks stuck.

---

## 7. Trying it without Spotify credentials

You can check most of the pipeline with the sample data in `data/examples/`. Only the chart download and the Spotify metadata need credentials.

1. **Load the sample chart file and some ReccoBeats audio features** (no token needed):

   ```sh
   docker compose exec airflow-scheduler bash -c "cd /opt/airflow && python -m ingestion.ingest_charts data/examples/charts_data_example.csv"
   docker compose exec airflow-scheduler bash -c "cd /opt/airflow && python -m ingestion.ingest_track_enrichment --source reccobeats --limit 20"
   ```

2. **Load fake Spotify metadata** so the track and artist models have something to build from. These rows are marked as fake and are for testing only:

   ```sh
   docker exec -i warehouse-db psql -U warehouse -d warehouse < dbt/dev/fake_spotify_enrichment.sql
   ```

3. **Run the tasks that only need the database:**

   ```sh
   docker compose exec airflow-scheduler airflow tasks test spotify_charts_daily enrich_reccobeats 2026-11-27
   docker compose exec airflow-scheduler airflow tasks test spotify_charts_daily quality_checks 2026-11-27
   docker compose exec airflow-scheduler airflow tasks test spotify_charts_daily dbt_build 2026-11-27
   ```

   `dbt_build` should end with `ERROR=0` and one warning from `no_fake_spotify_rows`. That warning is expected while the fake rows are loaded.

4. **See the failure handling.** Run the whole DAG without credentials:

   ```sh
   docker compose exec -e DAG_NO_RETRIES=1 airflow-scheduler airflow dags test spotify_charts_daily 2026-11-27
   ```

   Expect `ingest_global`, `ingest_ee`, `enrich_spotify` and `check_freshness` to fail, `quality_checks` and `dbt_build` to still run, and `report_failures` to fail last with the list of failed tasks.

5. **Clean up the fake rows** and rebuild gold without them:

   ```sh
   docker exec -i warehouse-db psql -U warehouse -d warehouse -c "delete from bronze.track_enrichment where raw_json ? '_fake';"
   docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt && dbt build"
   ```

---

## 8. Troubleshooting

| What you see | Likely cause | What to do |
|---|---|---|
| `Dag 'spotify_charts_daily' could not be found` | the DAG file is missing, empty, unsaved or in the wrong folder | check `ls -la airflow/dags` and `docker compose exec airflow-scheduler ls -la /opt/airflow/dags`. The file must exist in both and not be 0 bytes |
| DAG not listed, but `list-import-errors` shows an error | a Python error in the DAG file | read the error message it prints and fix the file |
| `check_charts_token` fails with `Spotify Charts rejected the token` | the token is missing, wrong or expired (Charts tokens last a short time) | paste a fresh token into the Airflow Variable `spotify_charts_token`, then Clear `check_charts_token` with Downstream ticked; see *Renewing the Spotify Charts token* |
| `enrich_spotify` fails | Spotify client ID or secret missing or wrong | check `SPOTIFY_CLIENT_ID` and `SPOTIFY_CLIENT_SECRET` in `.env`, then `docker compose up -d`. The task log shows the exact error |
| `check_freshness` fails with an old date | no recent chart was loaded, usually because ingestion failed | fix the ingestion error, then clear `ingest_*` and `check_freshness` |
| `quality_checks` fails with `relation ... does not exist` | the bronze tables have not been created yet | run any ingestion once, for example the sample load in section 7 |
| `dags test` seems stuck, repeating `No tasks to run` | it is waiting for a retry delay | stop it and rerun with `-e DAG_NO_RETRIES=1` |
| `dbt_build` fails with permission errors on `target/` or `logs/` | the container user cannot write to the mounted `dbt/` folder | set `AIRFLOW_UID` in `.env` to the output of `id -u`, then `docker compose up -d` |
| changes in `.env` have no effect | containers keep the environment they were created with | `docker compose up -d` |

---

## 9. Stopping and resetting

```sh
docker compose down        # stop everything, keep the data
docker compose down -v     # stop and DELETE all data (Airflow history and the warehouse)
```

After `down -v`, start again with `docker compose up -d --build`. The bronze tables are recreated by the first ingestion run.
