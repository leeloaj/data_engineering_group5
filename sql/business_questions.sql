-- ============================================================================
-- BUSINESS QUESTIONS AND KPIs (Project 1 brief, adapted to the implemented gold schema)
--
-- Run all of them and save the output (from the repository root, after the backfill,
-- enrichment and dbt have run):
--   docker compose exec -T warehouse-db psql -U warehouse -d warehouse -v artist="Arctic Monkeys" -f /sql/business_questions.sql
-- The artist defaults to 'Arctic Monkeys'; change it with -v artist="...".
--
-- Conventions used by every query:
--   * Artists are matched through bridge_track_artist, so featured artists get credit too.
--   * GLOBAL is a chart of its own; it is left out when summing over country charts,
--     otherwise worldwide streams would be counted twice.
--   * Popularity over time = chart_points from fact_track_daily_popularity:
--     200 points for #1 down to 1 point for #200, summed over all country charts.
-- ============================================================================

\if :{?artist}
\else
  \set artist 'Arctic Monkeys'
\endif
\pset footer off
SET search_path = gold;

\echo
\echo '=== Data coverage ==='
SELECT
    (SELECT COUNT(*) FROM fact_track_performance)                     AS fact_rows,
    (SELECT COUNT(*) FROM fact_track_daily_popularity)                AS popularity_rows,
    (SELECT COUNT(*) FROM dim_track)                                  AS tracks,
    (SELECT COUNT(*) FROM dim_track WHERE has_spotify_metadata)       AS tracks_with_spotify_metadata,
    (SELECT COUNT(*) FROM dim_track WHERE audio_features IS NOT NULL) AS tracks_with_audio_features,
    (SELECT COUNT(DISTINCT country_key) FROM fact_track_performance)  AS charts,
    (SELECT MIN(date_key) FROM fact_track_performance)                AS first_date,
    (SELECT MAX(date_key) FROM fact_track_performance)                AS last_date;

\echo
\echo '=== BQ1: Which of the artist''s tracks receive the most streams? (top 10, country charts) ==='
SELECT
    t.track_title,
    t.track_id,
    SUM(f.streams)                AS total_streams,
    COUNT(DISTINCT f.country_key) AS countries_charted
FROM fact_track_performance f
JOIN bridge_track_artist b ON b.track_key = f.track_key
JOIN dim_artist a          ON a.artist_key = b.artist_key
JOIN dim_track t           ON t.track_key = f.track_key
JOIN dim_country c         ON c.country_key = f.country_key
WHERE a.artist_name = :'artist'
  AND c.country_code <> 'GLOBAL'
GROUP BY t.track_title, t.track_id
ORDER BY total_streams DESC NULLS LAST
LIMIT 10;

\echo
\echo '=== BQ2: How does the popularity of the artist''s tracks change month by month? ==='
\echo '    (top 5 tracks by total chart points; avg daily chart points per month)'
\echo '    chart_points count country charts only, so a month on the GLOBAL chart alone scores 0.'
WITH artist_tracks AS (
    SELECT DISTINCT b.track_key
    FROM bridge_track_artist b
    JOIN dim_artist a ON a.artist_key = b.artist_key
    WHERE a.artist_name = :'artist'
),
top_tracks AS (
    SELECT p.track_key
    FROM fact_track_daily_popularity p
    JOIN artist_tracks USING (track_key)
    GROUP BY p.track_key
    ORDER BY SUM(p.chart_points) DESC
    LIMIT 5
)
SELECT
    t.track_title,
    LEFT(t.track_id, 8)              AS track_id_start,   -- tells apart versions with the same title
    d.year,
    d.month,
    COUNT(*)                         AS days_charted,
    ROUND(AVG(p.chart_points), 1)    AS avg_daily_chart_points,
    MAX(p.countries_charted)         AS max_countries_charted,
    MIN(p.global_chart_position)     AS best_global_position,
    SUM(p.country_streams)           AS monthly_streams
FROM fact_track_daily_popularity p
JOIN top_tracks USING (track_key)
JOIN dim_track t ON t.track_key = p.track_key
JOIN dim_date d  ON d.date_key = p.date_key
GROUP BY t.track_title, t.track_id, d.year, d.month
ORDER BY t.track_title, t.track_id, d.year, d.month;

\echo
\echo '=== BQ3: Which audio characteristics go with higher popularity? (all tracks with audio features) ==='
\echo '    Pearson correlation with each track''s average daily chart points.'
WITH track_popularity AS (
    SELECT track_key, AVG(chart_points) AS popularity
    FROM fact_track_daily_popularity
    GROUP BY track_key
),
track_features AS (
    SELECT
        tp.popularity,
        (t.audio_features->>'danceability')::float      AS danceability,
        (t.audio_features->>'energy')::float            AS energy,
        (t.audio_features->>'valence')::float           AS valence,
        (t.audio_features->>'tempo')::float             AS tempo,
        (t.audio_features->>'loudness')::float          AS loudness,
        (t.audio_features->>'acousticness')::float      AS acousticness,
        (t.audio_features->>'speechiness')::float       AS speechiness,
        (t.audio_features->>'instrumentalness')::float  AS instrumentalness
    FROM dim_track t
    JOIN track_popularity tp ON tp.track_key = t.track_key
    WHERE t.audio_features IS NOT NULL
)
SELECT
    COUNT(*)                                                 AS tracks_used,
    ROUND(CORR(popularity, danceability)::numeric, 3)        AS corr_danceability,
    ROUND(CORR(popularity, energy)::numeric, 3)              AS corr_energy,
    ROUND(CORR(popularity, valence)::numeric, 3)             AS corr_valence,
    ROUND(CORR(popularity, tempo)::numeric, 3)               AS corr_tempo,
    ROUND(CORR(popularity, loudness)::numeric, 3)            AS corr_loudness,
    ROUND(CORR(popularity, acousticness)::numeric, 3)        AS corr_acousticness,
    ROUND(CORR(popularity, speechiness)::numeric, 3)         AS corr_speechiness,
    ROUND(CORR(popularity, instrumentalness)::numeric, 3)    AS corr_instrumentalness
FROM track_features;

\echo
\echo '=== BQ4: Which countries stream the artist most? (top 15) ==='
SELECT
    c.country_name,
    c.region,
    SUM(f.streams)                                                    AS total_streams,
    ROUND(100.0 * SUM(f.streams) / SUM(SUM(f.streams)) OVER (), 1)    AS pct_of_artist_streams
FROM fact_track_performance f
JOIN bridge_track_artist b ON b.track_key = f.track_key
JOIN dim_artist a          ON a.artist_key = b.artist_key
JOIN dim_country c         ON c.country_key = f.country_key
WHERE a.artist_name = :'artist'
  AND c.country_code <> 'GLOBAL'
GROUP BY c.country_name, c.region
ORDER BY total_streams DESC NULLS LAST
LIMIT 15;

\echo
\echo '=== BQ5: New releases (last 12 months of data) vs previous releases, first 30 days ==='
\echo '    Exact (day) release dates from 2017 on, with a full 30-day window, country charts only.'
WITH data_end AS (
    SELECT MAX(d.full_date) AS last_date
    FROM fact_track_performance f
    JOIN dim_date d ON d.date_key = f.date_key
),
artist_tracks AS (
    SELECT DISTINCT t.track_key, t.release_date
    FROM dim_track t
    JOIN bridge_track_artist b ON b.track_key = t.track_key
    JOIN dim_artist a          ON a.artist_key = b.artist_key
    CROSS JOIN data_end e
    WHERE a.artist_name = :'artist'
      AND t.release_date_precision = 'day'
      AND t.release_date >= DATE '2017-01-01'
      AND t.release_date <= e.last_date - 29
),
first_30_days AS (
    SELECT
        tr.track_key,
        tr.release_date,
        SUM(f.streams)                   AS streams_first_30d,
        ROUND(AVG(f.chart_position), 1)  AS avg_position_first_30d
    FROM artist_tracks tr
    JOIN fact_track_performance f ON f.track_key = tr.track_key
    JOIN dim_date d               ON d.date_key = f.date_key
    JOIN dim_country c            ON c.country_key = f.country_key
    WHERE c.country_code <> 'GLOBAL'
      AND d.full_date BETWEEN tr.release_date AND tr.release_date + 29
    GROUP BY tr.track_key, tr.release_date
)
SELECT
    CASE WHEN s.release_date > e.last_date - INTERVAL '12 months'
         THEN 'new release' ELSE 'previous release' END   AS release_group,
    COUNT(*)                                              AS tracks,
    ROUND(AVG(s.streams_first_30d))                       AS avg_streams_first_30d,
    ROUND(AVG(s.avg_position_first_30d), 1)               AS avg_chart_position
FROM first_30_days s
CROSS JOIN data_end e
GROUP BY release_group
ORDER BY release_group;

\echo
\echo '=== KPI 1: Total streams, 2017-2021 (country charts) ==='
SELECT SUM(f.streams) AS total_streams
FROM fact_track_performance f
JOIN dim_country c ON c.country_key = f.country_key
WHERE c.country_code <> 'GLOBAL'
  AND f.date_key BETWEEN 20170101 AND 20211231
  AND f.track_key IN (
      SELECT b.track_key FROM bridge_track_artist b
      JOIN dim_artist a ON a.artist_key = b.artist_key
      WHERE a.artist_name = :'artist');

\echo
\echo '=== KPI 2: Average track popularity across the catalog (avg daily chart points per track) ==='
WITH track_popularity AS (
    SELECT p.track_key, AVG(p.chart_points) AS popularity
    FROM fact_track_daily_popularity p
    JOIN bridge_track_artist b ON b.track_key = p.track_key
    JOIN dim_artist a          ON a.artist_key = b.artist_key
    WHERE a.artist_name = :'artist'
    GROUP BY p.track_key
)
SELECT COUNT(*) AS tracks, ROUND(AVG(popularity), 1) AS avg_track_popularity
FROM track_popularity;

\echo
\echo '=== KPI 3: Stream growth rate, month over month (country charts) ==='
WITH monthly AS (
    SELECT d.year, d.month, SUM(f.streams) AS streams
    FROM fact_track_performance f
    JOIN dim_country c ON c.country_key = f.country_key
    JOIN dim_date d    ON d.date_key = f.date_key
    WHERE c.country_code <> 'GLOBAL'
      AND f.track_key IN (
          SELECT b.track_key FROM bridge_track_artist b
          JOIN dim_artist a ON a.artist_key = b.artist_key
          WHERE a.artist_name = :'artist')
    GROUP BY d.year, d.month
)
-- Growth only against the previous calendar month; NULL when the artist had no chart
-- streams that month (otherwise e.g. Dec 2020 would be compared with May 2018).
SELECT
    year,
    month,
    streams,
    CASE WHEN LAG(year * 12 + month) OVER w = year * 12 + month - 1
         THEN ROUND(100.0 * (streams - LAG(streams) OVER w) / NULLIF(LAG(streams) OVER w, 0), 1)
    END AS growth_pct_vs_previous_month
FROM monthly
WINDOW w AS (ORDER BY year, month)
ORDER BY year, month;
