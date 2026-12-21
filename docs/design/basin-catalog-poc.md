# Basin Catalog 1テーブル検証(手順2:検証用コード)

Status: approved(2026-12-21。計画「Basin Catalog 1テーブル検証計画」の手順2として承認)

関連: `docs/architecture/infrastructures.md`(「SQLite から共有カタログへ」、#159)、`.github/workflows/CLAUDE.md`(カタログの restore / backup)。

## 背景

カタログは PyIceberg の SQL カタログ(SQLite ファイル)で、書く場所ごとに別のコピーがある(手元 WSL、各 Actions 実行、R2 の `latest.db`)。
2026-12-19〜12-21 のずれ 3 回は、どれも北海道 power_usage の手元バックフィルと Actions の定期実行が同じテーブルを書いたことから起きた。
カタログを Cloudflare の Basin Catalog(Iceberg REST)に一本化すれば、コピーそのものがなくなる。
それを、本番から切り離した専用バケット `voltlake-basin-poc` の 1 テーブル(`bronze.power_usage_hokkaido_daily_summary`)で確かめる。

このドキュメントは、検証に使うコードとその実行手順、結果の記入欄を持つ。本番カタログ `dlh_dev`(`jp-power-grid-dev`)の動きは変えない。

## 決定

### カタログ設定

- `.pyiceberg.yaml` に `dlh_basin_poc` を足す。`type: rest`、`bucket: voltlake-basin-poc`。
  `uri` / `warehouse` / `token` は機械ごとに違い、token は秘密なので、YAML には値ではなく環境変数の名前を書く(`uri_env` / `warehouse_env` / `token_env`)。
- `build_catalog_properties()` は REST カタログに SQLite の uri を付けない。上の 3 つを環境変数から入れ、空なら変数名を挙げて止まる。
- バケットは、`bucket` キーがあればそれ、なければ今までどおり warehouse の `s3://<bucket>` から出す。Basin の warehouse は s3:// ではなく名前なので。
- `configured_warehouse_buckets()`(`bootstrap-storage` の既定対象)は SQL カタログだけを返す。検証バケットは Keita が wrangler で作る。
- `dispatch()` の後のカタログ自動バックアップは、REST カタログでは何もしない。SQLite ファイルがないので、`sqlite3.connect` が空の DB を作って `latest.db` として上げてしまうため。

### 資格情報

boto3・PyIceberg の `s3.*`・DuckDB は、どれも `AWS_*` を読む。手元 `.env` の `AWS_*` は `jp-power-grid-dev` に限ったトークンなので、検証バケットには使えない。

- 検証バケット専用の S3 API トークン(Object Read & Write、`voltlake-basin-poc` に限定)を `BASIN_POC_S3_ACCESS_KEY_ID` / `BASIN_POC_S3_SECRET_ACCESS_KEY` に置く。
- `tools/basin_poc.py` は起動時に、この 2 つで `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` を上書きする。上書き前の値は `copy-raw` の読み取り側だけが使う。
- `src/main.py` から検証カタログに書くときは、同じ上書きをコマンドの前に付ける(下の「実行手順」)。
- ワークフロー `basin-poc.yml` には `DEV_R2_*` を渡さない。本番バケットへの資格情報を持たないので、本番に書けない。
  GitHub に登録するシークレットは `BASIN_POC_URI` / `BASIN_POC_WAREHOUSE` / `BASIN_POC_TOKEN` / `BASIN_POC_S3_ACCESS_KEY_ID` / `BASIN_POC_S3_SECRET_ACCESS_KEY` と、S3 エンドポイントの `BASIN_POC_S3_ENDPOINT_URL`(`DEV_R2_ENDPOINT_URL` と同じ値)の 6 つ。

### 検証スクリプト `tools/basin_poc.py`

書き込むサブコマンドは、対象が REST カタログで、そのバケットが `voltlake-basin-poc` のときだけ動く。

| サブコマンド | すること | 計画の手順 |
| --- | --- | --- |
| `copy-raw --from-date --to-date` | `dlh_dev` のバケットの `raw/power_usage/hokkaido/target_date=…` を dev の資格情報で読み、検証バケットへ同じキーで書く | 3 |
| `ingest --from-date --to-date` | 検証バケットの raw を日ごとに列挙し、`run_source_to_bronze_power_usage()` で取り込む。ingestion log は読まず書かない。1 ファイルごとの秒数を出す | 4, 5 |
| `append-concurrent --writer --count --retries` | `bronze.basin_poc_concurrency` に 1 行ずつ append。競合(`CommitFailedException`)では読み直して最大 `--retries` 回やり直す。件数・例外の型・最終行数を出す | 7 |
| `register-test` | 一時 SQLite カタログで検証バケットに小テーブルを作り、その metadata.json を Basin に `register_table` して行数を比べる | 8 |
| `compare-reads --table` | PyIceberg の scan、DuckDB の ATTACH(REST)、`iceberg_scan` のパス直読みで行数を比べ、metadata の場所を出す | 9 |
| `snapshots --table` | スナップショット数と最新時刻を出す | 6, 10 |

同時コミットは、計画では daily_summary に書くことになっていたが、専用の小テーブル `bronze.basin_poc_concurrency` に書く。
daily_summary にダミー行が 40 行入ると、確認項目 1 の「30 日分の行がそろう」が行数で判断できなくなるため。コミットの競合の仕方はテーブルによらない。

### ワークフロー `basin-poc.yml`

`workflow_dispatch` のみ。失敗通知(`notify-failure.yml`)の対象にも加える。`concurrency: basin-poc` で、`dlh-dev-catalog` には入れない(本番の定期実行と並べて動かしても干渉しないことも見るため)。restore-catalog / backup-catalog はしない。

## 実行手順

前提: 計画の「Keitaが手でやること」と、上の検証バケット用 S3 トークン。手元 `.env` に次の 5 つ。

```
BASIN_POC_URI=...
BASIN_POC_WAREHOUSE=...
BASIN_POC_TOKEN=...
BASIN_POC_S3_ACCESS_KEY_ID=...
BASIN_POC_S3_SECRET_ACCESS_KEY=...
```

```bash
# 手順3: 元データのコピー(本番側は読むだけ)
PYTHONPATH=src uv run --env-file .env python tools/basin_poc.py copy-raw --from-date 2026-11-01 --to-date 2026-11-30
# 手順4: 手元から 11/1〜11/15
PYTHONPATH=src uv run --env-file .env python tools/basin_poc.py ingest --from-date 2026-11-01 --to-date 2026-11-15
# 手順5: Actions で basin-poc.yml を action=ingest、11/16〜11/30 で実行
# 手順6: 突き合わせ
PYTHONPATH=src uv run --env-file .env python tools/basin_poc.py compare-reads --table bronze.power_usage_hokkaido_daily_summary
PYTHONPATH=src uv run --env-file .env python tools/basin_poc.py snapshots --table bronze.power_usage_hokkaido_daily_summary
# 手順7: 手元と Actions(action=append-concurrent)を同時に
PYTHONPATH=src uv run --env-file .env python tools/basin_poc.py append-concurrent --writer local --count 20 --retries 0
# 手順8
PYTHONPATH=src uv run --env-file .env python tools/basin_poc.py register-test
```

同じ CLI(`src/main.py`)で書くことも確かめるなら、資格情報を上書きしてから実行する。

```bash
set -a && . ./.env && set +a && AWS_ACCESS_KEY_ID=$BASIN_POC_S3_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY=$BASIN_POC_S3_SECRET_ACCESS_KEY VOLTLAKE_CATALOG=dlh_basin_poc uv run python src/main.py ingest-power-usage-hokkaido-raw-to-bronze --object-key <key> --target-date 2026-11-01
```

## 結果(検証後に記入)

| # | 確認項目 | 結果 | メモ |
| --- | --- | --- | --- |
| 1 | 手元と Actions の両方から書ける | | |
| 2 | 同時コミット(再試行なし / あり) | | |
| 3 | DuckDB ATTACH の行数一致 | | |
| 4 | 費用(1 週間のカタログ操作) | | |
| 5 | register_table | | |
| 6 | パス直読み | | |
| 7 | サービス側の保守 | | |

1 コミットの秒数: 手元 __ 秒 / Actions __ 秒(SQLite のとき: __ 秒)

## レビュー指摘

### 第1回 (2026-12-21) — Codex: approved / Status: approved
ゲート: uv run nox 全成功(lint / format_check / typecheck / test 1635 passed / worker / audit)

指摘なし(blocking・advisory とも 0 件)。専用テーブルへの変更は妥当と判断された。

未検証: 実際の Basin に対する動作すべて(認証と書き込み、同時コミットの再試行あり / なし、取り込み結果と行数、DuckDB の読み取り経路、register_table、スナップショットとサービス側の保守、本番ワークフローとの並走)。手順1の手作業の後、手順3以降で確かめて「結果」の表に書く。
