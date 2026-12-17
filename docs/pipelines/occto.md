# OCCTO ユニット別発電実績パイプライン

## 1. 概要

- **パイプライン名**: OCCTO ユニット別発電実績 / `pl_occto_unit_generation_actuals`
- **目的**: 電力広域的運営推進機関(OCCTO)が公開する、発電所のユニットごと・30 分ごとの発電実績(kWh)を長期の時系列で蓄え、電源種別や地域ごとの発電の動きを分析できるようにする
- **データソース**: OCCTO「発電情報公開システム」(`https://hatsuden-kokai.occto.or.jp/hks-web-public/`)。免責事項への同意、検索、CSV ダウンロードの順に取得し、1 日 1 ファイル(1 ファイル 471 行程度)を得る
- **更新頻度**: 前日分が、翌日の 15:30 JST ごろに公開される。公開済みの日のファイルは消えない。未公開の日は、200 で HTML を返す
- **重要度**: 低。公開済みの日のファイルは残るので、取り逃しても後から取り直せる。失うのは Silver の鮮度だけ
- **稼働状況**: 稼働中(dev)。毎日、GitHub Actions の `schedule` で動く
- **環境**: dev のみ(Cloudflare R2 の `jp-power-grid-dev`、カタログ `dlh_dev`)。prd は未構築
- **設計書**: `docs/design/occto-scheduled-pipeline.md`、`docs/tasks/plan_occto_pipeline.md`、`docs/architecture/pl_jepx_spot_price_design.md`(オーケストレーターの作りは JEPX と同じ)

## 2. 処理フロー図

```mermaid
flowchart LR
  SRC["OCCTO<br/>発電情報公開システム<br/>1 日 1 ファイルの CSV"] -->|"scrape-occto<br/>HTML なら保存しない<br/>sha256 が同じならスキップ"| RAW["Raw<br/>raw/occto/unit_generation/"]
  RAW -->|"ingest-occto-raw-to-bronze<br/>utf-8-sig → 全列 string → append"| BRZ["Bronze<br/>bronze.occto_unit_generation_actuals"]
  BRZ -->|"ingest-occto-bronze-to-silver<br/>48 コマを UNPIVOT → 区間置換"| SLV["Silver<br/>silver.occto_unit_generation_actuals"]
  GHA["GitHub Actions<br/>occto-pipeline.yml<br/>schedule 16:40 JST"] -.-> SRC
```

`run-occto-orchestrator` が Raw から Silver までを 1 コマンドで流す。日ごとに Raw → Bronze を進め、Silver は最後に 1 回だけ作る。Gold はない。

## 3. 各層の仕様

| 層 | 入力 | 出力 | 主キー / 粒度 | 冪等性の方針 | 実装(コマンド) |
| --- | --- | --- | --- | --- | --- |
| Raw | OCCTO の日別 CSV | `raw/occto/unit_generation/target_date=<日付>/ingested_at=<時刻>/<ファイル名>` と、同じ場所の `metadata.json` | 対象日ごとに 1 ファイル | 対象日ごとの manifest(`manifests/target_date=<日付>/latest.json`)の sha256 が同じならスキップ。スナップショットの prefix の下の固定キーは書き換えない | `scrape-occto` |
| Bronze | Raw の CSV(UTF-8 BOM 付き) | `bronze.occto_unit_generation_actuals`(Iceberg に append、全列 string) | ユニット × 対象日。1 行に 48 コマが横に並ぶ(`timeslot_00_30` …) | `source_data` 列で取り込み済みを判定し、同じスナップショットは取り込まない。取り込みログに未処理が無ければ `SKIPPED` | `ingest-occto-raw-to-bronze` |
| Silver | Bronze | `silver.occto_unit_generation_actuals`(型付き、long) | 発電所コード × ユニット名 × 対象日 × コマ(1 ユニット・1 日で 48 行)。対象日の日単位でパーティション | 対象日の範囲を物理的に置き換える(`upsert` は使わない)。検証で落ちた行は書かず、件数をログに出す | `ingest-occto-bronze-to-silver` |

- **スキーマの正本**: `configuration/iceberg/schema/{bronze,silver}/occto_unit_generation_actuals/`
- **日量(`daily_amount`)**: Silver には入れない。計画では、48 コマの合計との突き合わせに使う品質チェック専用の値としていた(実装の有無は未確認)
- **取り込みログ**: `metadata/raw_ingestion_log.parquet` に、どのファイルを取得し Bronze に入れたかを記録する。書き込みは条件付き書き込みの再試行ループを通る
- **実行の記録**: `metadata.pipeline_run_log` に各ステップの結果が残り、`execution_id` で 1 回の実行をたどれる
- **カタログ**: SQLite のカタログ DB は git 管理外のローカル状態。Actions は実行の最初に `restore-catalog` で復元し、最後に `backup-catalog` で `metadata/catalog_backup/dlh_dev/` へ書き戻す

## 4. 起動と運用

- **起動方式**: GitHub Actions の `schedule` だけ(Worker は使わない)。手動で取り直すときは `workflow_dispatch` を使う
- **スケジュール**: 07:40 UTC(16:40 JST)。公開の 15:30 JST の後に置いている。`schedule` は数時間ずれることがあり、2026-11-29〜12-05 には、予定より約 3 時間早く、または 13 時間遅く始まった。7 日分を重ねて取るので、ずれても取りこぼさない
- **対象日**: 既定は直近 7 日分。最後の日は「公開済みの最新の日」で、15:30 JST より前に手動で起動した場合は、前日ではなく前々日になる。取得済みの日は Raw でスキップされるので、追加の負荷は 1 回あたり CSV 数件のダウンロードだけ
- **排他 / 同時実行**: `concurrency` の group `dlh-dev-catalog` を、カタログを復元して書き戻す全ワークフローで共有している。JEPX(13:20 / 21:20 JST)と時刻をずらしてある
- **手動実行の前に**: 16:40 JST の前後 30 分は OCCTO のコマンドを手で実行しない。`gh run list --status in_progress` と `--status queued` で動いている run が無いことを確かめる。カタログを書くなら、先に `restore-catalog --force` を実行する
- **シークレット / 期限**: `DEV_R2_*`(`.env` の `AWS_*` と同じトークン、期限 2027-10-29)。ワークフロー末尾のステップが、期限の 2 週間前から run を失敗させて知らせる
- **確認方法**: `gh run list --workflow occto-pipeline.yml` で直近の run を見る。取り込めた日付は、実行ログの `Target dates: <from> .. <to>` と、各ステップの結果で分かる

ワークフローのステップ: R2 secrets の確認 → 対象日の決定 → `restore-catalog` → `run-occto-orchestrator --target-date <from> --to-date <to>` → `backup-catalog`(途中で失敗しても実行する)→ トークン期限の確認。

## 5. 品質チェック

JEPX と違い、OCCTO には Gold のチェックがない。Silver の行数検証が、取り込みの失敗を見つける経路になっている。

| チェック | 内容 | 失敗したとき |
| --- | --- | --- |
| 未公開日の検知(`reject_html_body`) | 取得した本文が HTML なら、何も保存せずに止める | そのステップが失敗し、終了コード 1 |
| Silver の行数検証(`verify_silver_row_counts`) | ステージングした行が 0、全行が検証で落ちた、のどちらかなら失敗にする | ステップが `failed` になり、終了コード 1 |
| 期待行数との一致 | 書き込んだ行数が、検証を通った行数 × 48 と一致する。UNPIVOT は空きのコマも 1 行にするので、倍率が厳密に決まる | ステップが `failed` になり、終了コード 1 |

失敗があると run が赤くなり、GitHub の失敗メールが停止の通知になる。

## 6. 障害時の扱い

- **取り逃しの影響**: 失われない。公開済みの日のファイルは残り、次の run が直近 7 日分を取り直す。止まっている間は、Silver が古くなるだけ
- **公開が遅れた日**: 最後の日(前日分)が 16:40 にまだ未公開だと、その run は失敗する。それより前の日は Bronze まで進むが、Silver は最後に 1 回だけ作るので、その回は更新されない。翌日の run がその日を取り、7 日分の Silver を作り直す。未公開の日を黙って飛ばす処理は入れていない(公開の遅れに気づけなくなるため)
- **リトライ方針**: HTTP の 1 リクエスト単位で再試行する(`BaseHttpScraper`。タイムアウト、接続断、429 / 5xx を最大 3 回試行、待ちは 2 秒 → 4 秒)。その他の 4xx は再試行しない。ステップ単位の再試行は無く、再試行を使い切った失敗は、次の run を待つか手で再実行する(`docs/design/http-retry.md`、#154)
- **復旧手順**:
  1. 範囲を取り直すとき: Actions の `occto-pipeline.yml` を `workflow_dispatch` で起動し、`from_date` と `to_date`(YYYY-MM-DD)を指定する。手元から流すなら `run-occto-orchestrator --target-date <from> --to-date <to>`
  2. Bronze から Silver だけを作り直すとき: `ingest-occto-bronze-to-silver --from-date <from> --to-date <to>`。`--to-date` だけの指定は使用エラーになる(黙って別の範囲を処理しないため)
  3. `restore-catalog` が「ストレージより古い」で止まったとき: `verify-catalog --repair` を手で実行する
  4. 手動で書き込む前: `restore-catalog --force`

## 7. 既知のリスクと未決事項

- WSL と CI の両方がカタログ DB を書く。同じ時間帯に手動実行すると衝突する。実行前の復元と、実行後の書き戻しで防いでいるが、手動実行を避ける時間帯の運用に頼っている
- Silver に検証で落ちた行を隔離する仕組みは無く、落ちた行の件数がログに出るだけ。内容を後から調べることはできない
- Silver を日単位のパーティションで区間置換するため、古い snapshot のデータファイルがストレージに残る。orphan ファイルの削除と、Bronze の snapshot の保持方針は未決 → #156
- 過去分の一括取得は、定期実行の設計では範囲外としている。必要なときは `workflow_dispatch` の日付入力か、手元から実行する
- prd は未構築。prd に上げるときは、Raw のスナップショットを R2 の Bucket Lock で守る予定で、固定キーを書き換えない設計にしている → #161

## 8. 関連

- **設計書**: `docs/design/occto-scheduled-pipeline.md`、`docs/tasks/plan_occto_pipeline.md`
- **アーキテクチャ文書**: `docs/architecture/pl_jepx_spot_price_design.md`、`docs/architecture/replay_strategy.md`
- **Issue**: #156、#161
