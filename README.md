# Music Replay Warehouse

macOSのMusic.appライブラリから再生回数のスナップショットを取得し、**Apple Music Replay風の振り返り分析**を自作するためのDWHプロジェクト。

## 技術スタック

| 項目 | 選定 |
|------|------|
| データベース | DuckDB |
| データソース | Music Library XML |
| 変換ツール | dbt-duckdb |
| アーキテクチャ | メダリオンアーキテクチャ |


## アーキテクチャ

```
┌─────────────────────────────────────────────────────────────────┐
│  Bronze    │ raw_itunes_library → bronze_itunes_library        │
├─────────────────────────────────────────────────────────────────┤
│  Silver    │ silver_tracks（クリーニング・型変換）              │
├─────────────────────────────────────────────────────────────────┤
│  Gold      │ dim_track, dim_artist, dim_album                  │
│            │ fact_play_count_snapshot                          │
├─────────────────────────────────────────────────────────────────┤
│  Platinum  │ platinum_summary, platinum_top_songs              │
│            │ platinum_top_artists, platinum_top_albums         │
└─────────────────────────────────────────────────────────────────┘
```

## セットアップ

### 1. 依存関係のインストール

```bash
pip install -r requirements.txt
```

### 2. データの準備

#### XMLファイルがある場合

```bash
python3 scripts/load_xml_snapshot.py data/snapshots/YYYY-MM-DD/music-library.xml
```

#### CSVファイルがある場合（music-library-exporter-swift出力）

```bash
python3 scripts/load_csv_snapshot.py data/snapshots/YYYY-MM-DD/music-library.csv
```

### 3. dbtモデルを実行

```bash
dbt run --profiles-dir .
```

### 4. 結果を確認

```bash
duckdb music_replay.duckdb

# サマリー
SELECT * FROM platinum_summary;

# トップソング
SELECT * FROM platinum_top_songs LIMIT 20;

# トップアーティスト
SELECT * FROM platinum_top_artists LIMIT 20;

# トップアルバム
SELECT * FROM platinum_top_albums LIMIT 20;
```

## 毎日のスナップショット取得（launchd）

[music-library-exporter-swift](https://github.com/Shakshi3104/music-library-exporter-swift) で Music.app のライブラリを CSV に書き出し、DuckDB への読み込みと `dbt run` までを毎日 23:00 に実行する。Music.app を開いて手でエクスポートする必要はない。

```bash
# 1. エクスポーターをこのリポジトリの隣に置いてビルドする
git clone https://github.com/Shakshi3104/music-library-exporter-swift.git ../music-library-exporter-swift
(cd ../music-library-exporter-swift && swift build -c release)

# 2. 手で 1 回動かして確かめる
scripts/daily_snapshot.sh

# 3. LaunchAgent として登録する
launchd/install.sh
```

- 書き出した CSV は `data/snapshots/YYYY-MM-DD/music-library.csv` に置く。スナップショットはコミットしない（`.gitignore` 済み）
- CSV のうち曲（kind が `Song`）だけを読み込む。Music Library XML と同じ範囲にそろえるため
- ログは `logs/daily_snapshot.log`
- `.env` で設定を変えられる: `EXPORTER_BIN`（エクスポーターのパス）、`SYNC_MUSIC_APP=1`（書き出し前に Music.app を裏で起動し、iPhone での再生回数の同期を待つ）
- 解除: `launchctl bootout "gui/$(id -u)/local.music-replay-warehouse.daily"`

## データカタログ（OKF）

dbt の yml に書いた description と、実際のテーブルの型から、[OKF（Open Knowledge Format）](https://github.com/GoogleCloudPlatform/knowledge-catalog/blob/main/okf/SPEC.md) v0.2 のデータカタログを生成できる。1モデルが1つの Markdown ファイルになる。

```bash
dbt docs generate --profiles-dir .
python3 scripts/generate_okf.py --manifest target/manifest.json --catalog target/catalog.json --out target/okf
```

GitHub Actions（`.github/workflows/okf_catalog.yml`）でも、`models/` などが変わるたびに同梱のスナップショットで生成し、成果物 `okf-catalog` として出力している。

モデルをカタログから外したいときは、yml で `meta.okf: false` を付ける。

```yaml
models:
  - name: some_model
    config:
      meta:
        okf: false
```

## ディレクトリ構成

```
music-replay-warehouse/
├── data/
│   └── snapshots/           # スナップショットデータ
│       └── YYYY-MM-DD/
├── docs/
│   └── design.md            # 設計書
├── scripts/
│   └── generate_okf.py      # OKF カタログの生成
├── models/
│   ├── bronze/              # 生データ
│   ├── silver/              # クリーニング済み
│   ├── gold/                # ディメンション・ファクト
│   └── platinum/            # Replay風レポート
├── dbt_project.yml
├── profiles.yml
├── requirements.txt
└── README.md
```

## 関連リポジトリ

- [music-library-exporter-swift](https://github.com/Shakshi3104/music-library-exporter-swift) - Music.appライブラリをCSV/JSONにエクスポートするSwiftツール
