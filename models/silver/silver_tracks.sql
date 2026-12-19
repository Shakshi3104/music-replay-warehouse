{{ config(materialized='table') }}

WITH
-- Import CTE
bronze_library AS (
    SELECT
        persistent_id,
        snapshot_date,
        snapshot_path,
        track_id,
        name,
        artist,
        album_artist,
        album,
        genre,
        year,
        kind,
        total_time,
        disc_number,
        disc_count,
        track_number,
        track_count,
        play_count,
        play_date,
        play_date_utc,
        skip_count,
        skip_date,
        rating,
        loved,
        date_added,
        location
    FROM {{ ref('bronze_itunes_library') }}
    WHERE persistent_id IS NOT NULL
),

artist_aliases AS (
    SELECT
        alias_name,
        canonical_name
    FROM {{ ref('artist_aliases') }}
),

-- Functional CTE
transformed_tracks AS (
    SELECT
        -- Keys
        persistent_id AS track_persistent_id,
        snapshot_date,

        -- Track Info
        track_id AS itunes_track_id,
        name AS title,
        COALESCE(artist_alias.canonical_name, b.artist) AS artist_name,
        COALESCE(album_artist_alias.canonical_name, b.album_artist) AS album_artist_name,
        b.artist AS artist_name_raw,
        b.album_artist AS album_artist_name_raw,
        album AS album_name,
        genre,
        year AS release_year,
        kind AS file_type,

        -- Duration
        total_time AS duration_ms,
        ROUND(total_time / 1000.0 / 60.0, 2) AS duration_min,

        -- Album Info
        disc_number,
        disc_count,
        track_number,
        track_count,

        -- Play Stats
        COALESCE(play_count, 0) AS play_count,
        play_date AS last_played_at,
        play_date_utc AS last_played_at_utc,

        -- Skip Stats
        COALESCE(skip_count, 0) AS skip_count,
        skip_date AS last_skipped_at,

        -- Rating
        rating AS rating_raw,
        CASE
            WHEN rating IS NULL THEN NULL
            ELSE rating / 20
        END AS rating_stars,
        COALESCE(loved, FALSE) AS is_loved,

        -- Metadata
        date_added AS added_at,
        location AS file_path,
        snapshot_path
    FROM bronze_library AS b
    LEFT JOIN artist_aliases AS artist_alias
        ON b.artist = artist_alias.alias_name
    LEFT JOIN artist_aliases AS album_artist_alias
        ON b.album_artist = album_artist_alias.alias_name
),

final AS (
    SELECT * FROM transformed_tracks
)

SELECT * FROM final
