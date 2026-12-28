# でんき予報(電力使用状況)パイプライン

## 1. 概要

- **パイプライン名**: でんき予報(電力使用状況) / `pl_power_usage`(オーケストレーターは `src/orchestration/pl_power_usage.py`)
- **目的**: 各エリアの送配電会社が毎日公開する「電力使用状況」のスナップショットを蓄える。需要の実績と予想、供給力、5 分ごとの需要と太陽光の実績まで持つ。`area_supply_demand`(30 分、電源別)には無い粒度と予想値を分析に使う
- **データソース**: 各社が日別に公開する CSV `juyo_NN_YYYYMMDD.csv`(NN はエリア番号)。同じ形式のレポートを、会社の表(`src/pipeline/power_usage/power_usage_common.py`)の URL で取得する

  | area | NN | 日別の URL | 備考 |
  |---|---|---|---|
  | hokuriku | 05 | `https://www.rikuden.co.jp/nw/denki-yoho/csv/juyo_05_{YYYYMMDD}.csv` | 最古 2020-04-01 |
  | chubu | 04 | `https://powergrid.chuden.co.jp/denki_yoho_content_data/juyo_04_{YYYYMMDD}.csv` | 最古 2019-04-01。日別は 2024-09-23 から。それ以前は月別 ZIP |
  | chugoku | 07 | `https://www.energia.co.jp/nw/jukyuu/sys/juyo_07_{YYYYMMDD}.csv` | 2023-04-01 は読めた(下限は未確認) |
  | kansai | 06 | `https://www.kansai-td.co.jp/yamasou/juyo_06_{YYYYMMDD}.csv` | 2025-04-01 は 404。古い日は日別ファイルから消える |
  | hokkaido | 01 | `https://denkiyoho.hepco.co.jp/area/data/juyo_01_{YYYYMMDD}.csv` | 最古 2021-04-01(四半期 ZIP の掲載範囲)。日別は直近 1 日ほどで、他は四半期 ZIP |
  | tokyo | 03 | `https://www.tepco.co.jp/forecast/html/images/juyo_03_{YYYYMMDD}.csv` | 最古 2022-04-01(月別 ZIP の掲載範囲)。日別 URL はページに載っておらず、2024-04 以降が 200。他は月別 ZIP |
  | okinawa | 10 | `https://www.okiden.co.jp/denki2/juyo_10_{YYYYMMDD}.csv` | 最古 2016-04-01(200 を確認。下限は未確認) |
- **更新頻度**: 日別ファイルは、前日分が翌日までに出そろう。中部だけは前日分を昼ごろにも更新する(2026-12-05 の観測では、前日分の更新時刻が北陸 08:00、中部 11:35、沖縄 00:13)
- **重要度**: 低〜中。公開済みの日別ファイルは各社のサイトに残るので、取り逃しても取り直せる。ただし関西のように古い日から消える会社があり、止めたまま長く放置すると取り直せない日が出る
- **稼働状況**: 稼働中(dev)。北海道・東京・北陸・中部・中国・関西の 6 社は、毎日 GitHub Actions の `schedule` で動く。沖縄は定期実行に入れておらず、必要なときに手元から流す
- **環境**: dev のみ(Cloudflare R2 の `jp-power-grid-dev`、カタログ `dlh_dev`)。prd は未構築
- **設計書**: `docs/design/power-usage-areas.md`、`docs/design/power-usage-chugoku-kansai.md`、`docs/design/power-usage-scheduled-pipeline.md`、`docs/design/power-usage-silver-read.md`、`docs/design/power-demand-orchestrators.md`

## 2. 処理フロー図

```mermaid
flowchart LR
  SRC["各社のサイト<br/>juyo_NN_YYYYMMDD.csv<br/>1 日 1 ファイル"] -->|"scrape-power-usage-&lt;area&gt;<br/>HTML なら保存しない<br/>sha256 が同じならスキップ"| RAW["Raw<br/>raw/power_usage/&lt;area&gt;/"]
  RAW -->|"ingest-power-usage-&lt;area&gt;-raw-to-bronze<br/>1 ファイルを 3 行に展開"| BRZ["Bronze<br/>bronze.power_usage_&lt;area&gt;_{daily_summary,hourly,interval5}"]
  BRZ -->|"ingest-power-usage-&lt;area&gt;-bronze-to-silver<br/>UNPIVOT → 区間置換"| SLV["Silver<br/>silver.power_usage_&lt;area&gt;_{daily_summary,hourly,interval5}"]
  GHA["GitHub Actions<br/>power-usage-pipeline.yml<br/>schedule 10:10 JST"] -.-> SRC
```

`run-power-usage-orchestrator --area <area>` が Raw から Silver までを 1 コマンドで流す。日ごとに Raw → Bronze を進め、Silver は範囲全体で 1 回だけ作る。Gold はない。

## 3. 各層の仕様

| 層 | 入力 | 出力 | 主キー / 粒度 | 冪等性の方針 | 実装(コマンド) |
| --- | --- | --- | --- | --- | --- |
| Raw | 各社の日別 CSV | `raw/power_usage/<area>/…` のスナップショット(`ingested_at=<時刻>`)と `metadata.json`。manifest は対象日ごと | 対象日ごとに 1 ファイル | manifest の sha256 が同じならスキップ。スナップショットの prefix の下の固定キーは書き換えない | `scrape-power-usage-<area>` |
| Bronze | Raw の CSV | `bronze.power_usage_<area>_daily_summary`(44 列)、`_hourly`(98 列)、`_interval5`(578 列)。全列 string | 1 ファイルを 3 行に展開する。ブロックの順序と位置で読み、見出しの文字には依存しない | 取り込みログの未処理のスナップショットだけを取り込む。無ければ `SKIPPED` | `ingest-power-usage-<area>-raw-to-bronze` |
| Silver | Bronze の 3 テーブル | `silver.power_usage_<area>_{daily_summary,hourly,interval5}`(型付き) | `hourly` は 1 日 24 行、`interval5` は 1 日 288 行、`daily_summary` は 1 日 1 行。日ごとに `file_updated_at` が最新の 1 版を採る | 対象日の範囲を物理的に置き換える | `ingest-power-usage-<area>-bronze-to-silver` |

- **会社ごとの違い**: コードは 1 実装(`power_usage_common.py` の会社の表を回す)。スキーマ CSV は会社ごとのフォルダ(`power_usage_<area>/`)に置くが、**会社間で同一であること**をテストで守っている。北陸のテーブル名・raw のキー・コマンド名は、会社の表を導入する前から変えていない
- **中部の月別 ZIP**: 2024-09-23 より前の日だけ、日別 URL が 404 のときに月別 ZIP から取り出す。それ以降の日は、404 でも ZIP を見ずに失敗する(古い版を黙って取り込まないため)。取り出した CSV は日別と同じキーで保存する
- **北海道の四半期 ZIP**: 日別 URL が 404 のとき、その日を含む四半期の ZIP(`.../area/data/zip/YYYYMM-MM_hokkaido_denkiyohou.zip`)から取り出す。日別は直近 1 日ほどしか残らないので、毎日の D-7..D-1 のうち 6 日は ZIP から取る。今期の ZIP にも前日分まで入る。ZIP に無い日は失敗。定期実行の既定の会社に加えた(2026-12-18、テーブル作成と過去分の取り込みの後)
- **東京の月別 ZIP と 5 分表の 3 つ目の値**: 日別が 404 のとき月別 ZIP(`.../images/YYYYMM_power_usage.zip`)から取り出す(北海道と同じ。ZIP に無い日は失敗)。5 分表の各行にある 3 つ目の値(太陽光の対需要比 %、導出できる)は読んで捨てる。前日分は 6 時頃と 18:30 頃に更新されるので、10:10 の run が取る版は速報のことがある(翌日以降の D-7 で確定版を取る)。定期実行の既定の会社に加えた(2026-12-18、北海道と同じ)
- **関西の月別 ZIP**: 足していない。日別ファイルが古い日から消えるため、今の ZIP の条件に合わない。過去分が必要になったときに設計する
- **スキーマの正本**: `configuration/iceberg/schema/{bronze,silver}/power_usage_<area>/`
- **取り込みログ**: `metadata/raw_ingestion_log.parquet` に、取得したファイルと Bronze への取り込み状況を記録する。書き込みは条件付き書き込みの再試行ループを通る
- **実行の記録**: `metadata.pipeline_run_log` に `power_usage_<area>` のステップが残り、`execution_id` で 1 回の実行をたどれる
- **カタログ**: SQLite のカタログ DB は git 管理外のローカル状態。Actions は実行の最初に `restore-catalog` で復元し、最後に `backup-catalog` で書き戻す

## 4. 起動と運用

- **起動方式**: GitHub Actions の `schedule` だけ(Worker は使わない)。範囲を取り直すときは `workflow_dispatch`(`from_date` / `to_date` / `areas`)を使う
- **スケジュール**: 01:10 UTC(10:10 JST)。`schedule` は大きくずれることがあり、最初の定期実行(2026-12-06)は 17:46 JST に始まった。7 日分を重ねて取るので、ずれても取りこぼさない
- **対象日**: 既定は D-7〜D-1(JST)。取得済みで内容が変わらない日は、Raw でスキップされる
- **所要時間**: 4 社でジョブの制限は 60 分。silver の読み取りを PyIceberg に替えた後(#231)の実測は、2 社で 5 分と 11 分(2026-12-06)。それ以前は 1 社で約 12 分だった(2026-12-05。大半が `interval5` の silver)
- **排他 / 同時実行**: `concurrency` の group `dlh-dev-catalog` を、カタログを復元して書き戻す全ワークフローで共有している。JEPX(13:20 / 21:20 JST)と OCCTO(16:40 JST)から時刻を離してある
- **手動実行の前に**: 09:40 JST からこの実行が終わるまでは、カタログを書くコマンドを手で実行しない。10:10 は cron の時刻にすぎないので、`gh run list --status in_progress` と `--status queued` で動いている run が無いことを確かめる。カタログを書くなら、先に `restore-catalog --force` を実行する
- **シークレット / 期限**: `DEV_R2_*`(`.env` の `AWS_*` と同じトークン、期限 2027-10-29)。ワークフロー末尾のステップが、期限の 2 週間前から run を失敗させて知らせる
- **確認方法**: `gh run list --workflow power-usage-pipeline.yml` で直近の run を見る。会社ごとの結果は、実行ログの `::group::<area>` ごとに分かれる

ワークフローのステップ: R2 secrets の確認 → 対象日と会社の決定(入力は検証してからコマンドに渡す)→ `restore-catalog` → 会社ごとに `run-power-usage-orchestrator` → `backup-catalog`(失敗しても実行する)→ トークン期限の確認。

## 5. 品質チェック

| チェック | 内容 | 失敗したとき |
| --- | --- | --- |
| 日ごとの到達(`verify_dates_reached_silver`) | この run で取得した日が、`daily_summary`・`hourly`・`interval5` の 3 テーブルすべてに 1 行以上届いている。ほかの日は書き込む | `failed` ステップになり、終了コード 1 |
| 未公開・HTML の検知(`reject_html_body`) | 取得した本文が HTML なら、何も保存せずに止める | そのステップが失敗し、終了コード 1 |
| Bronze のパース | ファイルの形式が変わってパーサーが `ValueError` を出したら、`SKIPPED` にせず失敗にする。「未処理のスナップショットが無い」(`NoUnprocessedSnapshotError`)だけが `SKIPPED` | `failed` ステップとして run log に記録して再送出。ジョブは失敗 |
| 会社ごとの独立 | 1 社が失敗しても残りの会社は流れ、最後に 1 社でも失敗があればジョブを失敗にする | run が赤くなる |

失敗すると `notify-failure.yml` が Slack に通知する。

## 6. 障害時の扱い

- **取り逃しの影響**: 多くは失われない。日別ファイルは各社のサイトに残り、次の run が直近 7 日分を取り直す。例外は、古い日から消える会社(関西)で、長く止めたまま 7 日を超えると、消えた日は取れない
- **形式が変わった日**: その会社はその日で止まり、Silver も更新されない。失敗は、その日が 7 日の窓から出るまで毎日続く。窓から出た日は未処理のまま残るので、直してから `from_date` / `to_date` で取り戻す
- **中部の前日分**: 昼ごろにも更新されるので、10:10 の run が取った版が最終ではないことがある。次の run が新しいハッシュを新しいスナップショットとして取り込み、Silver は最新の `file_updated_at` を採る。前日分は約 1 日遅れて確定する(1 回の観測に基づく)
- **リトライ方針**: HTTP の 1 リクエスト単位で再試行する(`BaseHttpScraper`。タイムアウト、接続断、429 / 5xx を最大 3 回試行、待ちは 2 秒 → 4 秒)。その他の 4xx は再試行しない。ステップ単位の再試行は無く、再試行を使い切った失敗は、次の run を待つか手で再実行する(`docs/design/http-retry.md`、#154)
- **復旧手順**:
  1. 範囲を取り直すとき: `power-usage-pipeline.yml` を `workflow_dispatch` で起動し、`from_date`、`to_date`、`areas` を指定する。手元から流すなら `run-power-usage-orchestrator --area <area> --target-date <from> --to-date <to>`
  2. Bronze から Silver だけを作り直すとき: `ingest-power-usage-<area>-bronze-to-silver --from-date <from> --to-date <to>`(`--to-date` だけの指定は使用エラー)。オーケストレーターで Silver の範囲を変えるときは `--silver-from-date` / `--silver-to-date`、全期間は `--silver-all-dates`
  3. 手動で書き込む前: `restore-catalog --force`。Silver は、カタログの現在のスナップショットから Bronze を読むので、古いカタログのまま流すと古い Bronze を読む

## 7. 既知のリスクと未決事項

- **沖縄**: `www.okiden.co.jp` は、2026-12-05 に GitHub Actions のランナーに 403 を返した。同じスクレイパーは自宅の PC から取得できた。原因は未確認で、拒否を回避する方法は取らない。そのため定期実行の既定に入れていない
- **利用条件**: 北海道・東京・北陸・中部・沖縄・中国・関西とも、私的使用を超える複製・二次利用を認めていない(関西は許諾制、2026-12-17 確認)。個人の分析に留め、実ファイルはリポジトリにコミットせず、再配布しない。テストのファイルは、形式だけを写して数値を作り替えた合成データ(`tests/fixtures/power_usage_hokuriku/`)
- **九州は対象外**: 利用規約がプログラムによる取得を禁止している(2026-12-05 の調査)
- **東北・東京・北海道・四国**: 今のパーサーでは読めない、または取れる範囲が狭い(東北と東京は解析の変更が要る、北海道は 3 か月 ZIP への対応が要る、四国は当日分しか見つかっていない)。取り込むかの判断は未決 → #141
- **取り込みログは会社をまたいで共有**: 条件付き書き込みで競合は防いでいるが、カタログ DB は WSL と CI の両方が書くため、手動実行を避ける時間帯の運用に頼っている
- **Iceberg の保守**: 区間置換で古い snapshot のデータファイルが残る → #156
- **prd は未構築**: prd に上げるときは Raw のスナップショットを R2 の Bucket Lock で守る予定 → #161

## 8. 関連

- **設計書**: `docs/design/power-usage-areas.md`、`docs/design/power-usage-chugoku-kansai.md`、`docs/design/power-usage-scheduled-pipeline.md`、`docs/design/power-usage-silver-read.md`、`docs/design/power-demand-orchestrators.md`、`docs/design/orchestrator-skip-narrowing.md`
- **アーキテクチャ文書**: `docs/architecture/data_model.md` §3.1
- **Issue**: #137、#141、#156、#161
