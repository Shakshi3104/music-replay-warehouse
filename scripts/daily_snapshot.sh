#!/bin/bash
# daily_snapshot.sh
# Music.app のライブラリを CSV に書き出し、DuckDB に読み込んで dbt を回す。
# launchd（launchd/music-replay-warehouse.daily.plist）から 1 日 1 回呼ぶ想定。
#
# 環境変数（.env に書いてもよい）:
#   EXPORTER_BIN     music-library-exporter のパス
#                    （既定: ../music-library-exporter-swift/.build/release/music-library-exporter）
#   SYNC_MUSIC_APP   1 にすると、書き出し前に Music.app を裏で起動して同期を待つ。
#                    iPhone での再生回数を Mac に取り込むため。

set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "$PROJECT_DIR"

if [ -f .env ]; then
    set -a
    # shellcheck disable=SC1091
    source .env
    set +a
fi

EXPORTER_BIN="${EXPORTER_BIN:-$PROJECT_DIR/../music-library-exporter-swift/.build/release/music-library-exporter}"
SYNC_MUSIC_APP="${SYNC_MUSIC_APP:-0}"
SYNC_WAIT_SECONDS="${SYNC_WAIT_SECONDS:-120}"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }

if [ ! -x "$EXPORTER_BIN" ]; then
    log "エラー: music-library-exporter が見つかりません: $EXPORTER_BIN"
    exit 1
fi

if [ "$SYNC_MUSIC_APP" = "1" ] && ! pgrep -xq Music; then
    log "Music.app を裏で起動して ${SYNC_WAIT_SECONDS} 秒待ちます"
    open -gj -a Music
    sleep "$SYNC_WAIT_SECONDS"
fi

TODAY="$(date '+%Y-%m-%d')"
OUT_DIR="$PROJECT_DIR/data/snapshots/$TODAY"
OUT_CSV="$OUT_DIR/music-library.csv"
mkdir -p "$OUT_DIR"

log "書き出し: $OUT_CSV"
"$EXPORTER_BIN" --csv "$OUT_CSV.tmp"
mv "$OUT_CSV.tmp" "$OUT_CSV"

log "DuckDB に読み込み"
.venv/bin/python3 scripts/load_csv_snapshot.py "$OUT_CSV"

log "dbt run"
.venv/bin/dbt run --profiles-dir . --quiet

log "完了"
