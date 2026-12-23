# JEPX スポット市場価格パイプライン

## 1. 概要

- **パイプライン名**: JEPX スポット市場価格 / `pl_jepx_spot_price`
- **目的**: 日本卸電力取引所（JEPX）のスポット市場について、エリア別の約定価格とシステムプライス、約定量を長期の時系列で蓄え、価格の分断やエリア間の差、日内カーブを分析できるようにする。取引のためではなく、電力市場の理解と学習、ポートフォリオが目的
- **データソース**: `https://www.jepx.jp/_download.php` に POST して取る年度ファイル `spot_summary_<年度>.csv`（CP932 の CSV、年度は 4 月始まり）
- **更新頻度**: JEPX は年度ファイルを毎回まるごと再公開する。公開時刻はリポジトリ内に記載が無く、本パイプラインは 1 日 2 回（13:20 / 21:20 JST）取りに行く
- **重要度**: 低〜中。年度ファイルが毎回まるごと再公開されるので、取り逃しても失われない。失うのは Silver / Gold の鮮度だけ
- **稼働状況**: 稼働中（dev）。Worker から起動し、GitHub の `schedule` を予備にしている
- **環境**: dev のみ（Cloudflare R2 の `jp-power-grid-dev`、カタログ `dlh_dev`）。prd は未構築
- **設計書**: `docs/architecture/pl_jepx_spot_price_design.md`、`docs/design/jepx-scheduled-pipeline.md`、`docs/design/jepx-dispatch-worker.md`、`docs/design/jepx-gold-quality-checks.md`

## 2. 処理フロー図

```mermaid
flowchart LR
  SRC["JEPX<br/>_download.php<br/>spot_summary_FY.csv"] -->|"scrape-jepx<br/>sha256 が同じならスキップ"| RAW["Raw<br/>raw/jepx/spot_price/"]
  RAW -->|"ingest-jepx-raw-to-bronze<br/>cp932 → Polars → append"| BRZ["Bronze<br/>bronze.jepx_spot_price"]
  BRZ -->|"ingest-jepx-bronze-to-silver<br/>DuckDB → 区間置換"| SLV["Silver<br/>silver.jepx_spot_price_base / block / area"]
  SLV -->|"ingest-jepx-silver-to-gold<br/>DuckDB 集計 → 区間置換"| GLD["Gold<br/>gold.jepx_spot_price_daily / period_profile / area_spread / monthly / events"]
  GLD --> CHK["check-jepx-gold<br/>品質チェック"]
  WRK["Cloudflare Worker<br/>cron 13:20 / 21:20 JST"] -.->|workflow_dispatch| GHA["GitHub Actions<br/>jepx-pipeline.yml"]
  SCH["GitHub schedule<br/>（予備）"] -.-> GHA
  GHA -.-> SRC
```

`run-jepx-orchestrator` が Raw から Silver までを 1 コマンドで流す。Gold と品質チェックは、ワークフローが別のステップとして呼ぶ（オーケストレーターの `--run-gold-step` を付けると、Silver と同じ会計年度の範囲で Gold も作り直すが、定期実行では別ステップのまま使っている。→ #148）。

## 3. 各層の仕様

| 層 | 入力 | 出力 | 主キー / 粒度 | 冪等性の方針 | 実装(コマンド) |
| --- | --- | --- | --- | --- | --- |
| Raw | JEPX の年度ファイル（CSV） | `raw/jepx/spot_price/year=<年度>/ingested_at=<時刻>/spot.csv.gz` | 取得ごとに 1 スナップショット | 内容の sha256 が保存済みと同じならスキップ | `scrape-jepx` |
| Bronze | Raw の CSV（CP932） | `bronze.jepx_spot_price`（Iceberg に append） | ソースの 1 行（受渡日 × コマ） | 年度の累積ファイルなので、Bronze に無い行（新しい `delivery_date × time_code`）と、最新行から値が変わった行だけを append する（`common/revision_diff.py`）。訂正の履歴は Bronze に残り、Silver が最新行を採る。`source_data` が既にあるスナップショットは読まずに飛ばす（`--allow-duplicate-source` でこの近道だけ外せるが、行の比較は常に行うので重複は入らない） | `ingest-jepx-raw-to-bronze` |
| Silver | Bronze | `silver.jepx_spot_price_base` / `_block` / `_area` | base と block は（受渡日, コマ）、area はそれにエリアを加えた粒度。受渡日の年でパーティション | 会計年度の窓を物理的に置き換える。キー重複は書き込み前に検査し、違反があればどのテーブルも書かない | `ingest-jepx-bronze-to-silver` |
| Gold | Silver の base と area | `gold.jepx_spot_price_daily`（受渡日 × エリア）、`_period_profile`（対象月 × エリア × 曜日区分 × コマ）、`_area_spread`（受渡日 × コマ × エリア）、`_monthly`（対象月 × エリア。Silver のコマから直接集計）、`_events`（受渡日の中の、連続したスパイク / 下限張り付きのコマの塊） | 左のとおり。`_area_spread` だけ集約せず、年でパーティション。イベントは受渡日をまたがない | 区間置換。`_events` は窓にイベントが無くても、窓の古い行を消す。daily・profile・monthly・events はパーティション無しで全件を書き直す | `ingest-jepx-silver-to-gold` |

行数の実測（2026-11、FY2005〜FY2026）: Silver の base / block は各 374,400 行、area は 3,364,896 行。Gold の daily は 70,102 行、period_profile は 221,856 行、area_spread は 3,364,896 行。

- **スキーマの正本**: `configuration/iceberg/schema/{bronze,silver,gold}/jepx_spot_price/`
- **取り込みログ**: `metadata/raw_ingestion_log.parquet` に、どのスナップショットを取得し、Bronze に入れたかを記録する。書き込みは条件付き書き込みの再試行ループを通る
- **実行の記録**: `metadata.pipeline_run_log` に各ステップの結果が残り、`execution_id` で 1 回の実行をたどれる
- **カタログ**: SQLite のカタログ DB は git 管理外のローカル状態。Actions は実行の最初に `restore-catalog` で復元し、最後に `backup-catalog` で `metadata/catalog_backup/dlh_dev/` へ書き戻す

## 4. 起動と運用

- **起動方式**: Cloudflare Worker `voltlake-jma-dispatch`（`infra/cloudflare/jma-dispatch/`）の cron が `workflow_dispatch` で `jepx-pipeline.yml` を起動する。GitHub の `schedule` は、Worker やトークンが止まったときの予備
- **スケジュール**: 04:20 / 12:20 UTC（13:20 / 21:20 JST）。1 回約 6 分。GitHub の `schedule` は 2026-11 に 1 日 1 回、22〜160 分遅れて動いていたため、Worker から起動している。`schedule` は 21:20 JST の 1 本だけを予備に残している(#204)
- **排他 / 同時実行**: `concurrency` の group `dlh-dev-catalog` を、カタログを復元して書き戻す全ワークフローで共有している。GitHub は group ごとに待機中の run を 1 つしか持たないので、新しいワークフローはスケジュールをずらす
- **手動実行の前に**: 13:20 / 21:20 JST の前後 30 分は JEPX のコマンドを手で実行しない。`gh run list --status in_progress` と `--status queued` で動いている run が無いことを確かめる。カタログを書くなら、先に `restore-catalog --force` を実行する
- **シークレット / 期限**: `DEV_R2_*`（`.env` の `AWS_*` と同じトークン、期限 2027-10-29）。ワークフロー末尾のステップが、期限の 2 週間前から run を失敗させて知らせる。Worker が GitHub を呼ぶトークンの期限は `infra/cloudflare/jma-dispatch/README.md` で管理する
- **Worker の変更**: `infra/cloudflare/jma-dispatch/` の変更(`.md` を除く)が main に入ると、`deploy-worker.yml` がテストしてからデプロイする。Worker の secret の登録(`wrangler secret put`)だけは手作業
- **確認方法**: `gh run list --workflow jepx-pipeline.yml` で直近の run を見る。Gold の鮮度と整合性は `uv run python src/main.py check-jepx-gold`（読み取りのみ）

ワークフローのステップ: R2 secrets の確認 → `restore-catalog` → `run-jepx-orchestrator` → `ingest-jepx-silver-to-gold` → `check-jepx-gold` → `backup-catalog`（途中で失敗しても実行する）→ トークン期限の確認。

## 5. 品質チェック

Silver にはデータを隔離する仕組みが無いため、Gold のチェックが不正な行を見つける唯一の経路になっている。

| チェック | 内容 | 失敗したとき |
| --- | --- | --- |
| Silver の行数検証（`verify_silver_row_counts`） | ステージングした行が 0、全行が検証で落ちた、書き込んだ行数が期待と違う、のどれかなら失敗にする | ステップが `failed` になり、終了コード 1 |
| `not_empty` | Gold の daily・profile・area_spread・monthly が各 1 行以上(events は静かな市場では空でありうるので対象外) | fail |
| `time_code_completeness` | daily の `time_code_count` が全行 48 | fail |
| 3 テーブルの整合 | area_spread の行数と daily / profile の集計が一致する。分断（`is_split`）の件数も一致する | fail |
| monthly / events の整合 | monthly のコマ数の合計が daily と一致する。events の継続コマ数の合計(`SPIKE` と `FLOOR` ごと)が、daily の `spike_time_code_count` / `floor_time_code_count` の合計と一致する | fail |
| `area_day_gaps` | 日付 × エリアの欠損が、既知の停止（東京 2011-03-15〜05-31、北海道 2018-09-07〜09-26）だけ | fail |
| `freshness` | 最新の受渡日が今日（JST）から 3 日以内（`--max-age-days`） | fail |
| `price_jumps` | エリア別の日次平均価格の前日比が 50 円を超える | warn（終了コード 0） |

fail があると run が赤くなり、GitHub の失敗メールが停止の通知になる。

## 6. 障害時の扱い

- **取り逃しの影響**: 失われない。次回の run が年度ファイルをまるごと取り直す。止まっている間は、Silver / Gold が古くなるだけ
- **リトライ方針**: HTTP の 1 リクエスト単位で再試行する(`BaseHttpScraper`。タイムアウト、接続断、429 / 5xx を最大 3 回試行、待ちは 2 秒 → 4 秒)。その他の 4xx は再試行しない。ステップ単位の再試行は無く、再試行を使い切った失敗は、次の run を待つか手で再実行する(`docs/design/http-retry.md`、#154)
- **復旧手順**:
  1. 範囲を作り直すとき: `backfill-jepx --from-fiscal-year <年度> --to-fiscal-year <年度>` で再実行する。Raw の保存済みスナップショットから作り直すなら `--from-raw` を付ける。年度が 1 つ失敗しても範囲は続き、最後に失敗した年度を一覧で出して終了コード 1 になる
  2. `restore-catalog` が「ストレージより古い」で止まったとき（途中で強制終了された run の後など）: `verify-catalog --repair` を手で実行する。自動修復は、未コミットのメタデータを採用するおそれがあるため入れていない
  3. 手動で書き込む前: `restore-catalog --force`

## 7. 既知のリスクと未決事項

- WSL と CI の両方がカタログ DB を書く。同じ時間帯に手動実行すると衝突する。実行前の復元と、実行後の書き戻しで防いでいるが、手動実行を避ける時間帯の運用に頼っている
- Iceberg がメタデータを書いた後、ポインタを更新する前に run が落ちると、ストレージだけが先に進む。自動では直らず、手動の `verify-catalog --repair` が要る
- Worker と GitHub の `schedule`(1 日 1 回の予備)が両方動くと、同じ日に最大 3 回走る。`concurrency` で直列になるだけで結果は同じ
- オーケストレーターの `--run-gold-step` は Python の Gold 実装を呼ぶようにした(#148)。定期実行は、層ごとに失敗を見分けられるよう、Gold を別ステップのまま使う
- `gold.jepx_spot_price_monthly` と `_events` は実装済み(#150、設計は `docs/design/jepx-gold-monthly-events.md`)。ダッシュボードで使うかは未決
- `raw_ingestion_log` と Gold の突き合わせは未実装。ログは全データセットで共有され、粒度が Gold と合わないため
- JEPX の実際の公開時刻は不明。取得時刻を絞るには、数日分のログでの確認が要る
- prd は未構築。prd に上げるときは、Raw のスナップショットを R2 の Bucket Lock で守る予定で、固定キーを書き換えない設計にしている → #161

## 8. 関連

- **設計書**: `docs/design/jepx-scheduled-pipeline.md`、`docs/design/jepx-dispatch-worker.md`、`docs/design/jepx-gold.md`、`docs/design/jepx-gold-quality-checks.md`、`docs/design/jepx-gold-monthly-events.md`、`docs/design/jepx-analysis.md`
- **アーキテクチャ文書**: `docs/architecture/pl_jepx_spot_price_design.md`、`docs/architecture/replay_strategy.md`
- **Issue**: #139（JEPX Gold の残タスク）、#148、#150、#151、#161
