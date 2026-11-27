"""
Creator Listening Analytics: daily Spotify charts pipeline + manual Kaggle backfill.

Put this file at:  airflow/dags/spotify_charts_pipeline.py   (mounted to /opt/airflow/dags)

spotify_charts_daily   (10:00 UTC every day)
                         ingest_global ┐                    ┌ enrich_reccobeats ┐                    ┌ check_freshness ┐
    check_charts_token ->                -> (all done) ->                         -> (all done) ->                      -> report_failures
                         ingest_ee     ┘                    └ enrich_spotify    ┘                    └ quality_checks -> dbt_build ┘

    * check_charts_token tests the Spotify Charts token once, before any download. The token
      comes from the Airflow Variable `spotify_charts_token` (Admin -> Variables) and falls back
      to SPOTIFY_CHARTS_TOKEN / BEARER_TOKEN from .env. An expired token fails this task with
      instructions, and the ingest tasks are marked upstream_failed instead of retrying.
    * A failed ingestion/enrichment task is flagged red but does NOT stop the run:
      dbt still builds from the data already in bronze.
    * quality_checks (sql/quality_checks.sql) DOES gate dbt_build.
    * report_failures runs last and fails the whole run if anything above failed,
      so a run with missing data never looks green. Its log explains each failure
      and what to do about it.

spotify_backfill_kaggle   (manual trigger only)
    load_kaggle (all 70 regions, or the `regions` parameter)
      -> enrich_backfill (the `enrich_artist` tracks + the `enrich_top_tracks` most-charted tracks)
      -> dbt_build -> report_failures

Everything relies on what compose.yml already sets inside the containers:
PYTHONPATH=/opt/airflow, DATABASE_URL, WAREHOUSE_DB_*, the Airflow connection
`warehouse_db`, and the variables from .env (SPOTIFY_CHARTS_TOKEN, SPOTIFY_CLIENT_ID,
SPOTIFY_CLIENT_SECRET, ...). Written for Airflow 2.8.1.
"""
from __future__ import annotations

import logging
import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.decorators import task
from airflow.models import Variable
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.utils.state import TaskInstanceState
from airflow.models.baseoperator import cross_downstream

log = logging.getLogger(__name__)

# ---- Settings you may want to change ---------------------------------------
REGIONS = ["global", "ee"]          # Spotify Charts regions to load every day
ENRICH_LIMIT = 200                  # max pending track IDs per source per daily run
SPOTIFY_MARKET = "EE"               # Spotify catalog market for track metadata
MAX_STALE_DAYS = 2                  # freshness check: newest chart may be at most this old
SCHEDULE = "0 10 * * *"             # 10:00 UTC (12:00 in Tallinn in winter)

APP_DIR = "/opt/airflow"            # holds ingestion/, sql/, dbt/ (see compose.yml volumes)
SQL_DIR = Path(APP_DIR) / "sql"
DBT_DIR = f"{APP_DIR}/dbt"
WAREHOUSE_CONN_ID = "warehouse_db"  # created by AIRFLOW_CONN_WAREHOUSE_DB in compose.yml
# Airflow Variable holding the Spotify Charts token. Paste a fresh token here (Admin -> Variables)
# when it expires; no .env edit or container restart needed. The name contains "token", so
# Airflow masks the value in the UI and in task logs.
CHARTS_TOKEN_VARIABLE = "spotify_charts_token"

# Testing switch: `docker compose exec -e DAG_NO_RETRIES=1 airflow-scheduler airflow dags test ...`
# turns retries off so a failing task does not make `dags test` wait for the retry delay.
NO_RETRIES = os.getenv("DAG_NO_RETRIES") == "1"
# -----------------------------------------------------------------------------


def _log_failure(context):
    ti = context["task_instance"]
    log.error("TASK FAILED: dag=%s task=%s run=%s", ti.dag_id, ti.task_id, context["run_id"])


default_args = {
    "owner": "group5",
    "retries": 0 if NO_RETRIES else 1,
    "retry_delay": timedelta(minutes=10),
    "on_failure_callback": _log_failure,
}


# Local copy of the Kaggle history; ./data is mounted read-only at /opt/airflow/data
KAGGLE_CSV = "/opt/airflow/data/kaggle/charts.csv"


TOKEN_FIX_STEPS = (
    "How to fix: 1) sign in at https://charts.spotify.com and open a chart; "
    "2) DevTools (F12) -> Network -> request to charts-spotify-com-service -> "
    "copy the Authorization header value after 'Bearer '; "
    f"3) Airflow UI -> Admin -> Variables -> set '{CHARTS_TOKEN_VARIABLE}' to that value; "
    "4) in this run, Clear check_charts_token with 'Downstream' ticked."
)

# Why a task usually fails, and what to do. Used by report_failures.
FAILURE_HINTS = {
    "check_charts_token": "Spotify Charts token is missing or expired. " + TOKEN_FIX_STEPS,
    "ingest": "Chart download or bronze load failed for this region; open the task log for the cause.",
    "enrich_spotify": (
        "Spotify Web API enrichment failed. 'rate limit ... wait N s': Spotify throttled the app; "
        "results so far are saved, Clear the task after the wait. Otherwise check "
        "SPOTIFY_CLIENT_ID / SPOTIFY_CLIENT_SECRET in .env (then `docker compose up -d`)."
    ),
    "enrich_reccobeats": "ReccoBeats API call failed; usually temporary, Clear the task to retry.",
    "quality_checks": (
        "Bronze data broke a rule in sql/quality_checks.sql, so dbt_build did not run. "
        "The log lists the failing check numbers and sample rows."
    ),
    "check_freshness": (
        f"No live chart newer than {MAX_STALE_DAYS} days for a region. "
        "Usually a result of the chart ingest failing (for example an expired token)."
    ),
    "dbt_build": "A dbt model or test failed; the log names the failing node.",
    "load_kaggle": (
        "Loading the Kaggle history failed. Check that data/kaggle/charts.csv exists "
        "(or Kaggle credentials, if it is downloaded) and read the task log."
    ),
    "enrich_backfill": (
        "Enrichment after the backfill failed (the log ends with one line per failed source). "
        "'rate limit ... wait N s': Spotify throttled the app; every result so far is saved, so "
        "Clear this task after the wait and it continues. dbt still ran on what was saved."
    ),
}
UPSTREAM_HINTS = {
    "ingest": "Not run because check_charts_token failed (Spotify Charts token missing or expired).",
    "dbt_build": "Not run because quality_checks failed.",
    "enrich_backfill": "Not run because load_kaggle failed.",
}


def summarize_run(dag_run, ti):
    """Log one line per failed or skipped-by-failure task with a likely cause and a fix,
    then fail with a short headline. Used as the last task of both DAGs."""
    others = [t for t in dag_run.get_task_instances() if t.task_id != ti.task_id]
    failed = sorted(t.task_id for t in others if t.state == TaskInstanceState.FAILED)
    not_run = sorted(t.task_id for t in others if t.state == TaskInstanceState.UPSTREAM_FAILED)
    if not failed and not not_run:
        log.info("All %d tasks succeeded.", len(others))
        return

    lines = ["Run summary:"]
    for task_id in failed:
        lines.append(f"  FAILED   {task_id}: {_hint(task_id, FAILURE_HINTS)}")
    for task_id in not_run:
        lines.append(f"  NOT RUN  {task_id}: {_hint(task_id, UPSTREAM_HINTS)}")
    succeeded = sorted(t.task_id for t in others if t.state == TaskInstanceState.SUCCESS)
    if succeeded:
        lines.append("  OK       " + ", ".join(succeeded))
    for line in lines:
        log.error(line)

    if "check_charts_token" in failed:
        headline = "Spotify Charts token missing or expired, so no new chart data was loaded"
        other = set(failed) - {"check_charts_token", "check_freshness"}
        if other:
            headline += f" (also failed: {', '.join(sorted(other))})"
    else:
        headline = f"{len(failed)} task(s) failed"
        if not_run:
            headline += f", {len(not_run)} not run"
    raise AirflowFailException(f"{headline}: " + "; ".join(failed + not_run) + ". Details above.")


def _hint(task_id: str, hints: dict) -> str:
    return hints.get(task_id) or hints.get(task_id.split("_")[0], "See the task log.")


def resolve_charts_token():
    """Return (token, where it came from). Airflow Variable first, then .env values."""
    candidates = (
        (Variable.get(CHARTS_TOKEN_VARIABLE, default_var=None), f"Airflow Variable '{CHARTS_TOKEN_VARIABLE}'"),
        (os.getenv("SPOTIFY_CHARTS_TOKEN"), "SPOTIFY_CHARTS_TOKEN in .env"),
        (os.getenv("BEARER_TOKEN"), "BEARER_TOKEN in .env"),
    )
    for value, source in candidates:
        value = (value or "").strip().strip('"').strip("'")
        if value.lower().startswith("bearer "):
            value = value[7:].strip()
        if value:
            return value, source
    return None, None


# Shell prefix for the ingest tasks: use the Airflow Variable when it is set, otherwise keep the
# SPOTIFY_CHARTS_TOKEN from .env. The value arrives via `env=` so it is never written into the
# command line, and Airflow masks it in the rendered template view.
CHARTS_TOKEN_SHELL = (
    'if [ -n "$CHARTS_TOKEN_FROM_VARIABLE" ]; then '
    'export SPOTIFY_CHARTS_TOKEN="${CHARTS_TOKEN_FROM_VARIABLE#Bearer }"; fi; '
)


def python_module(module_and_args: str) -> str:
    """Shell command that runs an ingestion module from the folder that holds ingestion/."""
    return f"cd {APP_DIR} && python -m {module_and_args}"


def dbt_build(trigger_rule: str = "all_success") -> BashOperator:
    return BashOperator(
        task_id="dbt_build",
        trigger_rule=trigger_rule,
        # seeds + silver + gold + all dbt tests, in dependency order
        bash_command=f"cd {DBT_DIR} && dbt build",
        execution_timeout=timedelta(hours=2),
        retries=0,
    )


# =============================================================================
# Daily DAG
# =============================================================================
with DAG(
    dag_id="spotify_charts_daily",
    description="Load latest Spotify charts + track enrichment into bronze, then dbt silver/gold",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    schedule=SCHEDULE,
    catchup=False,
    max_active_runs=1,
    tags=["spotify", "bronze", "dbt"],
) as daily:

    # --- 0. Charts token: one cheap request before any download. No retries: an expired
    #     token does not fix itself, so fail at once with the steps to renew it.
    @task(task_id="check_charts_token", retries=0)
    def check_charts_token():
        import requests
        from ingestion.sources.get_charts_data import get_charts_data

        token, source = resolve_charts_token()
        if not token:
            raise AirflowFailException(
                f"No Spotify Charts token found (checked Airflow Variable '{CHARTS_TOKEN_VARIABLE}', "
                "SPOTIFY_CHARTS_TOKEN and BEARER_TOKEN). " + TOKEN_FIX_STEPS
            )
        log.info("Testing the Spotify Charts token from %s", source)
        try:
            chart = get_charts_data(token, date="latest", region="global", period="daily")
        except requests.HTTPError as error:
            status = error.response.status_code if error.response is not None else None
            if status in (401, 403):
                raise AirflowFailException(
                    f"Spotify Charts rejected the token from {source} (HTTP {status}): it has expired "
                    "or was copied incompletely. Charts tokens only last a short time. " + TOKEN_FIX_STEPS
                ) from error
            raise AirflowFailException(
                f"Spotify Charts returned HTTP {status} while testing the token from {source}. "
                "The token may be fine; the service may be down. Clear this task to try again later."
            ) from error
        except requests.RequestException as error:
            raise AirflowFailException(
                f"Could not reach Spotify Charts ({error.__class__.__name__}: {error}). "
                "Check the internet connection of the Docker host, then Clear this task."
            ) from error
        published = chart.get("displayChart", {}).get("date", "unknown")
        log.info("Spotify Charts token from %s is valid; latest global daily chart: %s", source, published)

    token_check = check_charts_token()

    # --- 1. Charts: one task per region. Idempotent (ON CONFLICT DO NOTHING), safe to retry.
    #     Only run when the token check passed (default all_success trigger rule).
    ingest_tasks = [
        BashOperator(
            task_id=f"ingest_{region}",
            bash_command=CHARTS_TOKEN_SHELL
            + python_module(f"ingestion.ingest_charts --latest --region {region}"),
            env={"CHARTS_TOKEN_FROM_VARIABLE": f"{{{{ var.value.get('{CHARTS_TOKEN_VARIABLE}', '') }}}}"},
            append_env=True,
            execution_timeout=timedelta(minutes=30),
            retries=0 if NO_RETRIES else 2,
        )
        for region in REGIONS
    ]
    token_check >> ingest_tasks

    # --- 2. Enrichment: one task per source so one failing does not block the other.
    #     Runs even if ingestion failed (works on tracks already in bronze).
    #     --new-only: only tracks never checked before. --limit caps each run; results are
    #     committed one by one, so the next run continues where this one stopped.
    enrich_tasks = [
        BashOperator(
            task_id=f"enrich_{name}",
            bash_command=python_module(
                "ingestion.ingest_track_enrichment "
                f"--source {source} --new-only --limit {ENRICH_LIMIT} "
                f"--market {SPOTIFY_MARKET} --input-date {{{{ data_interval_end | ds }}}}"
            ),
            trigger_rule="all_done",
            execution_timeout=timedelta(hours=1),
        )
        for name, source in (("reccobeats", "reccobeats"), ("spotify", "spotify_web_api"))
    ]
    cross_downstream(ingest_tasks, enrich_tasks)

    # --- 3. Bronze quality gate: every query in sql/quality_checks.sql must return 0 rows.
    @task(task_id="quality_checks", trigger_rule="all_done", retries=0)
    def quality_checks():
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        text = (SQL_DIR / "quality_checks.sql").read_text(encoding="utf-8")
        statements = []
        for chunk in text.split(";"):
            lines = [ln for ln in chunk.splitlines() if not ln.strip().startswith("--")]
            statement = "\n".join(lines).strip()
            if statement:
                statements.append(statement)

        hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
        failed = []
        for number, statement in enumerate(statements, start=1):
            rows = hook.get_records(statement)
            if rows:
                failed.append(number)
                log.error("Quality check %d returned %d row(s), first rows: %s", number, len(rows), rows[:5])
            else:
                log.info("Quality check %d passed", number)
        if failed:
            raise AirflowFailException(f"Quality checks failed: {failed}")

    # --- 4. Freshness: did we actually get recent chart data for every region?
    #     (An ingestion can "succeed" while loading only duplicates, so look at the data.)
    @task(task_id="check_freshness", trigger_rule="all_done", retries=0)
    def check_freshness(data_interval_end=None):
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        regions = [r.upper() for r in REGIONS]
        rows = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID).get_records(
            """
            SELECT region, MAX(chart_date)
            FROM bronze.chart_entries
            WHERE source = 'spotify_charts' AND chart_type = 'top200' AND region = ANY(%s)
            GROUP BY region
            """,
            parameters=(regions,),
        )
        latest = {region: chart_date for region, chart_date in rows}
        oldest_allowed = data_interval_end.date() - timedelta(days=MAX_STALE_DAYS)
        stale = [
            f"{region}: {latest.get(region) or 'no live data'}"
            for region in regions
            if latest.get(region) is None or latest[region] < oldest_allowed
        ]
        if stale:
            raise AirflowFailException(f"Chart data older than {oldest_allowed} -> " + "; ".join(stale))
        log.info("Charts are fresh: %s", latest)

    quality = quality_checks()
    freshness = check_freshness()
    build = dbt_build()

    enrich_tasks >> quality >> build      # quality gate blocks dbt
    enrich_tasks >> freshness             # freshness only flags, does not block dbt

    # --- 5. Make the run red if ANYTHING above failed, even though dbt kept going.
    @task(task_id="report_failures", trigger_rule="all_done")
    def report_failures(dag_run=None, ti=None):
        summarize_run(dag_run, ti)

    [freshness, build] >> report_failures()


# =============================================================================
# Manual backfill DAG: Kaggle history 2017-2021.
# Default: all 70 regions (~26M rows). BQ1, BQ4 and BQ5 sum over every country chart, so the
# full history is needed for real answers. For a quick test, trigger with the parameter
# regions = "global,ee" (~650k rows, a few minutes). Rerunning is safe: rows already in
# bronze are skipped. Daily enrichment then works through the new track IDs.
# =============================================================================
with DAG(
    dag_id="spotify_backfill_kaggle",
    description="One-off: load the Kaggle Spotify charts archive into bronze, then dbt build",
    default_args={**default_args, "retries": 0},
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spotify", "bronze", "dbt", "manual"],
    params={
        "regions": Param(
            "all",
            type="string",
            # letters, commas and spaces only: the value is passed to a shell command
            pattern=r"^(all|[A-Za-z ]+(,[A-Za-z ]+)*)$",
            description='"all" for every region, or a comma-separated list such as "global,ee"',
        ),
        "enrich_artist": Param(
            "Arctic Monkeys",
            type="string",
            description="Enrich every charted track of this artist (needed for BQ3 and BQ5). Empty to skip",
        ),
        "enrich_top_tracks": Param(
            500,
            type="integer",
            minimum=0,
            maximum=20000,
            description="Also enrich this many of the most-charted tracks (sample for BQ3). 0 to skip",
        ),
    },
) as backfill:

    # Uses data/kaggle/charts.csv (extracted from the Kaggle archive.zip) when present,
    # otherwise downloads the archive through kagglehub.
    only_regions = (
        "{% if params.regions | trim | lower != 'all' %}"
        "--only-regions '{{ params.regions | replace(' ', '') }}'"
        "{% endif %}"
    )
    load_kaggle = BashOperator(
        task_id="load_kaggle",
        bash_command=(
            f"if [ -f {KAGGLE_CSV} ]; then "
            + python_module(f"ingestion.ingest_charts {KAGGLE_CSV} {only_regions}")
            + "; else "
            + python_module(f"ingestion.ingest_charts --kaggle {only_regions}")
            + "; fi"
        ),
        execution_timeout=timedelta(hours=4),
    )
    # Enrichment for the business questions: the demo artist's tracks, then the most-charted
    # tracks overall. Values arrive through env= so they are never pasted into the command.
    enrich_backfill = BashOperator(
        task_id="enrich_backfill",
        bash_command=(
            # Both steps always run; the task fails at the end if either failed.
            f"cd {APP_DIR} && rc=0; "
            'if [ -n "$ENRICH_ARTIST" ]; then '
            "python -m ingestion.ingest_track_enrichment --new-only "
            f'--market {SPOTIFY_MARKET} --artist "$ENRICH_ARTIST" || rc=1; fi; '
            'if [ "$ENRICH_TOP" -gt 0 ]; then '
            "python -m ingestion.ingest_track_enrichment --new-only "
            f'--market {SPOTIFY_MARKET} --limit "$ENRICH_TOP" || rc=1; fi; '
            "exit $rc"
        ),
        env={
            "ENRICH_ARTIST": "{{ params.enrich_artist | trim }}",
            "ENRICH_TOP": "{{ params.enrich_top_tracks }}",
        },
        append_env=True,
        execution_timeout=timedelta(hours=3),
    )

    # all_done: dbt still builds from whatever was loaded if enrichment fails;
    # report_failures then turns the run red and says why.
    backfill_dbt = dbt_build(trigger_rule="all_done")

    @task(task_id="report_failures", trigger_rule="all_done")
    def backfill_report(dag_run=None, ti=None):
        summarize_run(dag_run, ti)

    load_kaggle >> enrich_backfill >> backfill_dbt >> backfill_report()