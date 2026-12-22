#!/bin/bash
# install.sh
# 毎日のスナップショット取得を LaunchAgent として登録する（登録し直しにも使える）。
# 解除: launchctl bootout "gui/$(id -u)/local.music-replay-warehouse.daily"

set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
LABEL="local.music-replay-warehouse.daily"
DEST="$HOME/Library/LaunchAgents/$LABEL.plist"

mkdir -p "$HOME/Library/LaunchAgents" "$PROJECT_DIR/logs"
sed "s#__PROJECT_DIR__#$PROJECT_DIR#g" "$PROJECT_DIR/launchd/music-replay-warehouse.daily.plist" > "$DEST"

launchctl bootout "gui/$(id -u)/$LABEL" 2>/dev/null || true
launchctl bootstrap "gui/$(id -u)" "$DEST"

echo "登録しました: $DEST"
echo "今すぐ試す: launchctl kickstart gui/$(id -u)/$LABEL"
echo "ログ: $PROJECT_DIR/logs/daily_snapshot.log"
