# でんき予報の silver を速くする(bronze を PyIceberg で期間を絞って読む)

Status: approved

関連: `docs/design/power-usage-scheduled-pipeline.md`、`docs/design/power-usage-areas.md`、#141。

## 背景

2026-12-05 の初回実行は 1 社約 12 分で、大半が silver だった(中部の実ログ: `hourly` の変換 約 74 秒、
`interval5` の変換 約 396 秒、書き込みは各 7〜9 秒)。

原因は、**期間の条件を付けた** `iceberg_scan` が、R2 の bronze(横持ち。`interval5` は 583 列)の該当ファイルを
列ごとに 1 リクエストで読むこと。読み取りだけの計測(自宅 PC、2026-11-28〜12-04、`interval5`、Parquet への GET):

| 読み方 | 中部(9 ファイル中 7 が期間内) | 北陸(11 ファイル中 7 が期間内) |
|---|---|---|
| 現状、期間あり | 46 秒、期間内は各 581 回・期間外は各 3 回(計 4,073) | 43 秒、同じ(計 4,079) |
| 現状、期間なし(全件) | 4.6 秒、各 3 回(計 27) | 6.0 秒、各 3 回(計 33) |
| PyIceberg で期間を絞る(読み込み+変換) | 1.5 秒 | 1.6 秒 |

- 1 日だけの期間でも、そのファイルに 581 回かかり約 40 秒だった。
- 時間は**期間内のファイル数**(日数 × 取り直したリビジョン)で決まり、履歴全体には比例しない(期間外のファイルは
  各 3 回)。計画の段階では「毎日ファイルが増えて伸び続け、2〜3 週間で 60 分を超える」と見積もったが、
  この計測で**誤り**と分かった。中部のように取り直しが多いと、期間内のファイルは増えうる。
- Actions のランナーでの内訳は、実ログの時刻(`hourly` 約 74 秒、`interval5` 約 396 秒)しか無く、
  リクエスト単位では測っていない。
- `SET prefetch_all_parquet_files=true` は効かなかった(GET 回数は同じ)。

## 設計

1. `run_bronze_to_silver_power_usage` は、bronze の 3 テーブルを
   `catalog.load_table(...).scan(row_filter=...).to_arrow()` で読み、DuckDB の接続に `register` して変換の
   入力にする。
2. `row_filter` は SQL の `_build_target_date_filter` と同じ意味にする。bronze の `target_date` は ISO 形式の
   文字列なので、`from_date` は `>=`、`to_date` は `<=`、両方なしは全件。期間外のファイルはカタログの
   ファイル統計で除かれ、開かれない。SQL 側の条件は残す。
3. DuckDB は `create_duckdb_connection(configure_s3=False)`。このモジュールは `iceberg_scan_relation` と
   `table_location` を使わなくなる。
4. 変換の SQL、書き込みの期間、キー、スキーマは変えない。
5. 読むのはカタログの現在のスナップショットになる(これまではストレージ上の最新 metadata を推測)。CI は
   カタログを復元してから走る。手元で古いカタログのまま流すと古い bronze を読むので、手動実行の前の
   `restore-catalog --force` がこれまで以上に必要。

範囲外: raw / bronze の 1 日あたりの時間、bronze のコンパクション、同じ読み方の他のデータセット(未計測)。
`timeout-minutes: 60` は実測するまで変えない。

## タスク

- [x] テスト(先に失敗を確認する)
- [x] 実装
- [x] `src/pipeline/silver/CLAUDE.md`

## 受け入れ条件

1. 期間を指定すると、期間内の各日の最新リビジョンが silver に入り、期間外の日は書かれない。
2. bronze の読み込みは期間の `row_filter` を受け取り、期間外のファイルは計画されない。
3. 期間を指定しなければ全日を作り直す。
4. 同じ bronze から作る 3 つのフレームは、旧(`iceberg_scan`)と値も型も一致する(読み取りだけで確認)。
5. `uv run nox` が全成功。

## 確認(マージ後)

次の定期実行(10:10 JST)の所要時間を確認する。目安は 2 社で 10 分以内(推定)。

## 実装メモ

- 受け入れ条件 4 は 2026-12-05 に確認した: ストレージの最新 metadata を両方の読み方で読み、中部と北陸の
  2026-11-28〜12-04 と、北陸の期間指定なし(`interval5` 602,208 行)の 3 テーブル、計 9 通りで、値と型が一致した。
- `column_bound`(`common/iceberg_window_write.py`)の境界の型を `date | str` に広げた。
- 全件を読む確認: `row_filter` を `AlwaysTrue()` に一時的に差し替えると、新しいテストが失敗することを確かめた。

## レビュー指摘

### 第1回 (2026-12-05) — Codex: approved / Status: approved
ゲート: `uv run nox` 全成功 (1174 passed)

指摘なし(blocking・advisory とも 0 件)。

未検証: マージ後の定期実行の所要時間。全件の作り直しでのピークメモリ(bronze 全体を Arrow に読み込む。計測していない)。
