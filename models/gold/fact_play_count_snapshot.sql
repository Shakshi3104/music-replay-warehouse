{{ config(materialized='table') }}

WITH
-- Import CTE
silver_tracks AS (
    SELECT
        track_persistent_id,
        snapshot_date,
        play_count,
        skip_count,
        last_played_at_utc,
        duration_min
    FROM {{ ref('silver_tracks') }}
),

-- Functional CTEs
first_snapshot AS (
    SELECT MIN(snapshot_date) AS first_snapshot_date
    FROM silver_tracks
),

play_count_with_lag AS (
    SELECT
        track_persistent_id,
        snapshot_date,
        play_count,
        skip_count,
        last_played_at_utc,
        duration_min,
        LAG(play_count) OVER (
            PARTITION BY track_persistent_id
            ORDER BY snapshot_date
        ) AS prev_play_count,
        LAG(skip_count) OVER (
            PARTITION BY track_persistent_id
            ORDER BY snapshot_date
        ) AS prev_skip_count,
        LAG(snapshot_date) OVER (
            PARTITION BY track_persistent_id
            ORDER BY snapshot_date
        ) AS prev_snapshot_date
    FROM silver_tracks
),

play_count_with_delta AS (
    SELECT
        l.track_persistent_id,
        l.snapshot_date,
        -- 差分は「前回スナップショット〜当該スナップショット」の再生なので、当該スナップショットの年に計上する
        EXTRACT(YEAR FROM l.snapshot_date) AS replay_year,
        l.play_count,
        l.skip_count,
        l.last_played_at_utc,
        l.duration_min,

        -- 最初のスナップショット以降に追加された曲（前回スナップショットに存在しない）
        (l.prev_snapshot_date IS NULL AND l.snapshot_date > fs.first_snapshot_date) AS is_newly_added,

        -- 前回スナップショットからの差分（新規追加曲は累積値をそのまま差分とする）
        CASE
            WHEN l.prev_snapshot_date IS NOT NULL THEN l.play_count - l.prev_play_count
            WHEN l.snapshot_date > fs.first_snapshot_date THEN l.play_count
            ELSE NULL
        END AS play_count_delta,

        CASE
            WHEN l.prev_snapshot_date IS NOT NULL THEN l.skip_count - l.prev_skip_count
            WHEN l.snapshot_date > fs.first_snapshot_date THEN l.skip_count
            ELSE NULL
        END AS skip_count_delta,

        l.prev_snapshot_date
    FROM play_count_with_lag AS l
    CROSS JOIN first_snapshot AS fs
),

final AS (
    SELECT * FROM play_count_with_delta
)

SELECT * FROM final
