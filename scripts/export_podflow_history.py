#!/usr/bin/env python3
"""
export_podflow_history.py
DuckDB のスナップショット（曲ごとの累計再生回数）を PodFlow の「My Sound of」用の履歴ファイル（JSON）に書き出す。
PodFlow はこのファイルを読み込んで、端末に記録がない期間の起点にする。

usage: python scripts/export_podflow_history.py [--out output/podflow_history.json]
"""
import argparse
import csv
import json
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=str(ROOT / "music_replay.duckdb"))
    ap.add_argument("--out", default=str(ROOT / "output" / "podflow_history.json"))
    a = ap.parse_args()

    con = duckdb.connect(a.db, read_only=True)
    rows = con.execute("""
        SELECT snapshot_date, name, artist, album, album_artist, total_time, COALESCE(play_count, 0)
        FROM raw_itunes_library
        WHERE name IS NOT NULL
        ORDER BY snapshot_date, track_id
    """).fetchall()

    snapshots = {}
    for date, title, artist, album, album_artist, total_time, plays in rows:
        snapshots.setdefault(date.isoformat(), []).append({
            "title": title,
            "artist": artist,
            "album": album,
            "albumArtist": album_artist,
            "duration": round((total_time or 0) / 1000.0, 3),
            "playCount": int(plays),
        })

    aliases = {}
    alias_csv = ROOT / "seeds" / "artist_aliases.csv"
    if alias_csv.exists():
        with alias_csv.open(encoding="utf-8") as f:
            for r in csv.DictReader(f):
                aliases[r["alias_name"]] = r["canonical_name"]

    doc = {
        "version": 1,
        "artistAliases": aliases,
        "snapshots": [{"date": k, "entries": v} for k, v in sorted(snapshots.items())],
    }
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")
    print(f"{out}  ({len(doc['snapshots'])} snapshots, {out.stat().st_size // 1024} KB)")


if __name__ == "__main__":
    main()
