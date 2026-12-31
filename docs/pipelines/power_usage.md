# でんき予報(電力使用状況)パイプライン

## 1. 概要

- **パイプライン名**: でんき予報(電力使用状況) / `pl_power_usage`
- **目的**: 各エリアの送配電会社が毎日公開する「電力使用状況」のスナップショットを蓄える。需要の実績と予想、供給力、5 分ごとの需要と太陽光の実績まで持つ。`area_supply_demand`(30 分、電源別)には無い粒度と予想値を分析に使う
- **source**: 各社が日別に公開する CSV `juyo_NN_YYYYMMDD.csv`(NN はエリア番号)。同じ形式のレポートを、会社の表(`src/pipeline/power_usage/power_usage_common.py`)の URL で取得する

  | area | NN | 日別の URL | 備考 |
  |---|---|---|---|
  | hokuriku | 05 | `https://www.rikuden.co.jp/nw/denki-yoho/csv/juyo_05_{YYYYMMDD}.csv` | 最古 2020-12-31(2026-12-30 に確認。それより前は 404) |
  | chubu | 04 | `https://powergrid.chuden.co.jp/denki_yoho_content_data/juyo_04_{YYYYMMDD}.csv` | 最古 2019-04-01。日別は 2024-09-23 から。それ以前は月別 ZIP |
  | chugoku | 07 | `https://www.energia.co.jp/nw/jukyuu/sys/juyo_07_{YYYYMMDD}.csv` | 2023-04-01 は読めた(下限は未確認) |
  | kansai | 06 | `https://www.kansai-td.co.jp/yamasou/juyo_06_{YYYYMMDD}.csv` | 2025-04-01 は 404。古い日は日別ファイルから消える |
  | hokkaido | 01 | `https://denkiyoho.hepco.co.jp/area/data/juyo_01_{YYYYMMDD}.csv` | 最古 2021-04-01(四半期 ZIP の掲載範囲)。日別は直近 1 日ほどで、他は四半期 ZIP |
  | tokyo | 03 | `https://www.tepco.co.jp/forecast/html/images/juyo_03_{YYYYMMDD}.csv` | 最古 2022-04-01(月別 ZIP の掲載範囲)。日別 URL はページに載っておらず、2024-04 以降が 200。他は月別 ZIP |
  | okinawa | 10 | `https://www.okiden.co.jp/denki2/juyo_10_{YYYYMMDD}.csv` | 最古 2016-04-01(200 を確認。下限は未確認) |
- **持っている範囲**(gold、2026-12-31 時点。毎日の実行は D-7..D-1 だけを見るので、過去分は手動で入れる):

  | area | 範囲 | 入れていない過去分 |
  |---|---|---|
  | hokkaido | 2021-04-01〜 | 無し(公開されている最初の日から) |
  | hokuriku | 2020-12-31〜 | 無し(それより前は、サイトに日別ファイルが無い) |
  | tokyo | 2024-04-01〜 | 2022-04-01〜2024-03-31(731 日)。月別 ZIP にしか無く、Actions からは取れない(§7) |
  | chubu | 2026-11-27〜(ほかに 2019-04-01 の 1 日) | 2019-04-02〜2026-11-26 |
  | chugoku | 2026-11-29〜 | 2023-04-01 は公開されている。下限は未確認 |
  | kansai | 2026-11-29〜 | 日別ファイルは消えている。月別 ZIP(一覧は 2016-04 から)はつないでいない |
  | okinawa | 2026-11-27 の 1 日 | 2016-04-01 は公開されている。Actions からは取れない |
- **到達 layer**: gold まで
- **更新頻度**: 日別ファイルは、前日分が翌日までに出そろう。中部だけは前日分を昼ごろにも更新する(2026-12-05 の観測では、前日分の更新時刻が北陸 08:00、中部 11:35、沖縄 00:13)
- **重要度**: 低〜中。公開済みの日別ファイルは各社のサイトに残るので、取り逃しても取り直せる。ただし関西のように古い日から消える会社があり、止めたまま長く放置すると取り直せない日が出る
- **稼働状況**: 稼働中(dev)。北海道・東京・北陸・中部・中国・関西の 6 社は、毎日 GitHub Actions の `schedule` で動く。沖縄は定期実行に入れておらず、必要なときに手元から流す
- **環境**: dev のみ(Cloudflare R2 の `jp-power-grid-dev`、カタログ `dlh_dev`)。prd は未構築
- **設計書**: `docs/design/power-usage-areas.md`、`docs/design/power-usage-chugoku-kansai.md`、`docs/design/power-usage-scheduled-pipeline.md`、`docs/design/power-usage-silver-read.md`、`docs/design/power-usage-bronze-range-commit.md`、`docs/design/power-demand-orchestrators.md`

## 2. 処理フロー図

```mermaid
flowchart TB
  SRC["source<br/>各社のサイト<br/>juyo_NN_YYYYMMDD.csv<br/>1 日 1 ファイル"] -->|"source to raw<br/>HTML なら保存しない<br/>sha256 が同じならスキップ"| RAW["raw<br/>raw/power_usage/(area)/"]
  RAW -->|"raw to bronze<br/>1 ファイルを 3 テーブルに分ける<br/>全列 string → append"| BRZ["bronze<br/>power_usage_(area)_*<br/>3 テーブル"]
  BRZ -->|"bronze to silver<br/>UNPIVOT → 区間置換"| SLV["silver<br/>power_usage_(area)_*<br/>3 テーブル"]
  SLV -->|"silver to gold<br/>dbt で集計とテスト → 表全体を置換"| GLD["gold<br/>power_usage_daily<br/>全社で 1 テーブル"]
  SCH["trigger<br/>GitHub schedule 10:10 JST"] -.-> GHA["power-usage-pipeline.yml<br/>会社ごとに繰り返す"]
  GHA -.-> ORC["orchestrator<br/>run-power-usage-orchestrator"]
  ORC -.->|"流す hop: source to raw 〜 bronze to silver"| SRC
  GHA -.->|"別ステップで silver to gold<br/>run-gold-orchestrator"| GLD
```

`run-power-usage-orchestrator --area <area>` が、1 社ぶんの 3 つの hop すべてを 1 コマンドで流す。source to raw は日ごとに進め、raw to bronze と bronze to silver は、範囲全体で 1 回ずつ動かす。silver to gold は、全社の後に 1 回、ワークフローが別のステップとして `run-gold-orchestrator --dataset power_usage` を呼ぶ。

## 3. layer と hop の仕様

コードは 1 実装で、会社の表(`power_usage_common.py`)を回す。コマンド名とテーブル名の `<area>` に、会社の名前(`hokuriku` など)が入る。

### 3.1 hop と layer の対応

| hop | 入力 | 出力 | 単独コマンド | orchestrator に含むか |
| --- | --- | --- | --- | --- |
| source to raw | source | raw | `scrape-power-usage-<area>` | はい |
| raw to bronze | raw | bronze | `ingest-power-usage-<area>-raw-to-bronze` | はい |
| bronze to silver | bronze | silver | `ingest-power-usage-<area>-bronze-to-silver` | はい |
| silver to gold | silver | gold | `run-gold-orchestrator --dataset power_usage` | いいえ(ワークフローの別ステップ) |

### 3.2 layer ごとにできるもの

**raw**(ファイル。共通の prefix: `raw/power_usage/<area>/`)

| 置き場所 | 中身 | 単位 |
| --- | --- | --- |
| `target_date=<日付>/ingested_at=<時刻>/<ファイル>.csv` | 取得した日別 CSV。ZIP から取り出した CSV も同じ場所に置く | 対象日 × 取得ごと(内容が変わったときだけ) |
| `target_date=<日付>/ingested_at=<時刻>/metadata.json` | 取得の記録 | 同上 |
| `manifests/target_date=<日付>/latest.json` | 最新のスナップショットの記録。変更の判定に使う | 対象日ごとに 1 つ(書き換える) |

**bronze**(全列 string、パーティションなし)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `bronze.power_usage_<area>_daily_summary` | 当日と翌日のピークの供給力・予想需要など | 対象日(改訂があれば複数行) |
| `bronze.power_usage_<area>_hourly` | 1 時間ごとの値。24 時間分が横に並ぶ | 同上 |
| `bronze.power_usage_<area>_interval5` | 5 分ごとの値。288 コマ分が横に並ぶ | 同上 |

**silver**(型付き、対象日の年単位でパーティション)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `silver.power_usage_<area>_daily_summary` | 当日と翌日のピークの供給力・予想需要・予備率・使用率 | 対象日(1 日 1 行) |
| `silver.power_usage_<area>_hourly` | 1 時間ごとの需要の実績と予想、使用率、供給力(電力の単位は万 kW) | 対象日 × 時(1 日 24 行) |
| `silver.power_usage_<area>_interval5` | 5 分ごとの需要と太陽光の実績(万 kW) | 対象日 × 5 分のコマ(1 日 288 行) |

**gold**(dbt で作る。`docs/design/gold-dbt.md`)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `gold.power_usage_daily` | 需要、最大需要と当日・前日の予想との差、最大使用率(MW、MWh)。7 社で 1 つの表 | 対象日 × エリア |

### 3.3 hop の処理と冪等性

| hop | 処理 | 冪等性の方針 |
| --- | --- | --- |
| source to raw | 日別 URL から取得する。会社によっては、404 のときに ZIP から取り出す(下の「会社ごとの違い」) | 対象日ごとの manifest の sha256 が同じならスキップ。スナップショットの prefix の下の固定キーは書き換えない |
| raw to bronze | 1 ファイルを 3 つのブロックに分けて読む。ブロックの順序と位置で読み、見出しの文字には依存しない。範囲の全日を読めてから、テーブルごとに 1 回で append する | 取り込みログの未処理のスナップショットだけを取り込む。`source_data` が同じ行は追記しない。未処理が無ければ `SKIPPED` |
| bronze to silver | 横に並んだ時刻を UNPIVOT して縦持ちにし、型を付ける。日ごとに `file_updated_at` が最新の 1 版を採る | 対象日の範囲を物理的に置き換える |
| silver to gold | 使い捨ての DuckDB ファイルに dbt で作り(7 社の 3 テーブルを、日ごと・エリアごとの 1 行にまとめる)、データのテストに通ってから Iceberg に書く | 毎回、全期間を作り直し、表全体を 1 回のコミットで置き換える。テストに落ちたとき、0 行のとき、公開中の行数の 9 割を下回るときは書かず、前の表を残す |

**会社ごとの違い**(すべて source to raw と raw to bronze の話で、silver の形は全社で同じ)

| area | 違い |
| --- | --- |
| chubu | 2024-09-23 より前の日だけ、日別 URL が 404 のときに月別 ZIP から取り出す。それ以降の日は、404 でも ZIP を見ずに失敗する(古い版を黙って取り込まないため) |
| hokkaido | 日別 URL には直近 1 日ほどしか残らない。404 なら、その日を含む四半期の ZIP から取り出す。今期の ZIP にも前日分まで入る。毎日の 7 日分のうち、6 日ほどは ZIP から取る |
| tokyo | 日別 URL は 2024-04-01 から残っていて、毎日の 7 日分も日別から取る。404 なら月別 ZIP から取り出すが、Actions からの ZIP の取得は 403 になる(§7)。同じ日でも日別と ZIP の中身は違う(1 時間値と、翌日の予想の欄)。5 分表の 3 つ目の値(太陽光の対需要比 %。導出できる)は、読んで捨てる |
| kansai | 日別ファイルは古い日から消える。月別 ZIP はあるが、つないでいない。過去分が必要になったときに設計する |

ZIP に目的の日が無ければ失敗する。

### 3.4 共通の記録

- **スキーマの正本**: `configuration/iceberg/schema/{bronze,silver}/power_usage_<area>/`。会社ごとのフォルダに置くが、中身が全社で同じことをテストで守っている。gold は `configuration/iceberg/schema/gold/power_usage/`
- **取り込みログ**: `metadata/raw_ingestion_log.parquet` に、取得したファイルと bronze への取り込み状況を記録する。書き込みは条件付き書き込みの再試行ループを通る
- **実行の記録**: `metadata.pipeline_run_log` に、`power_usage_<area>` という名前で orchestrator の各ステップ(= hop)の結果が残り、`execution_id` で 1 回の実行をたどれる
- **カタログ**: SQLite のカタログ DB は git 管理外のローカル状態。Actions は実行の最初に `restore-catalog` で復元し、最後に `backup-catalog` で書き戻す

## 4. 起動と運用

- **trigger**: GitHub Actions の `schedule` だけ(Worker は使わない)。範囲を取り直すときは `workflow_dispatch`(`from_date` / `to_date` / `areas`)を使う
- **orchestrator**: `run-power-usage-orchestrator --area <area>`(source to raw から bronze to silver まで)。ワークフローが会社の数だけ呼ぶ
- **スケジュール**: 01:10 UTC(10:10 JST)。`schedule` は大きくずれ、2026-12-18〜12-27 の定期実行は 15:04〜16:35 JST に始まった。7 日分を重ねて取るので、ずれても取りこぼさない
- **対象日**: 既定は D-7〜D-1(JST)。取得済みで内容が変わらない日は、source to raw でスキップされる
- **所要時間**: 6 社で 9〜30 分(2026-12-19〜12-27 の定期実行)。ジョブの制限は 60 分
- **排他 / 同時実行**: `concurrency` の group `dlh-dev-catalog` を、カタログを復元して書き戻す全ワークフローで共有している。JEPX(13:20 / 21:20 JST)と OCCTO(16:40 JST)から時刻を離してある
- **手動実行の前に**: 09:40 JST からこの実行が終わるまでは、カタログを書くコマンドを手で実行しない。10:10 は cron の時刻にすぎないので、`gh run list --status in_progress` と `--status queued` で動いている run が無いことを確かめる。カタログを書くなら、先に `restore-catalog --force` を実行する
- **シークレット / 期限**: `R2_PRD_*`(GitHub の `production` environment。期限はリポジトリ変数 `R2_PRD_TOKEN_EXPIRES_ON`、`docs/secrets.md`)。ワークフロー末尾のステップが、期限の 2 週間前から run を失敗させて知らせる
- **確認方法**: `gh run list --workflow power-usage-pipeline.yml` で直近の run を見る。会社ごとの結果は、実行ログの `::group::<area>` ごとに分かれる

ワークフローのステップ: R2 secrets の確認 → 対象日と会社の決定(入力は検証してからコマンドに渡す)→ `restore-catalog` → 会社ごとに `run-power-usage-orchestrator` → `backup-catalog`(失敗しても実行する)→ トークン期限の確認。

## 5. テストと品質チェック

### 5.1 コードのテスト(変更したときに動かす)

| 項目 | 対象の hop | 確かめること | テストの場所 |
| --- | --- | --- | --- |
| 変換ロジック | raw to bronze | 1 ファイルを 3 テーブルに分ける。見出しの文字が違っても、翌日の欄が空でも読める | `tests/pipeline/power_usage/test_raw_to_bronze_power_usage.py` |
| 変換ロジック | bronze to silver | 24 時間と 288 コマの展開、時刻(JST)の対応、空文字と NULL、改訂の最新版の採用 | `tests/pipeline/power_usage/test_bronze_to_silver_power_usage.py` |
| 冪等性 | source to raw | 内容が同じなら保存しない | `tests/pipeline/power_usage/test_source_to_raw_power_usage.py` |
| 冪等性 | raw to bronze | 同じ範囲を 2 回流しても、行が増えない。途中で止まった後の再実行は、足りないテーブルだけを埋める | `tests/pipeline/power_usage/test_raw_to_bronze_power_usage_range.py` |
| 冪等性 | bronze to silver | 改訂されたファイルを取り込み直すと、その日が置き換わり、行は増えない | `tests/e2e/test_power_usage_e2e.py` |
| 異常な入力 | source to raw | HTML が返ったら保存しない。ZIP に目的の日が無ければ失敗する。サーバーのエラーでは ZIP に切り替えない | `tests/pipeline/power_usage/test_source_to_raw_power_usage.py` |
| 異常な入力 | raw to bronze | 空のファイル、ブロックの数の違い、列の過不足があれば失敗する。読めない日が 1 日でもあれば、範囲のどの日も書かない | `tests/pipeline/power_usage/test_raw_to_bronze_power_usage.py`、`test_raw_to_bronze_power_usage_range.py` |
| 通し(e2e) | bronze to silver | 対象の範囲の bronze だけを読み、最新の版を silver に書く | `tests/e2e/test_power_usage_silver_e2e.py` |
| 通し(e2e) | source to raw 〜 bronze to silver | 年をまたぐ 4 日分が、日別ファイルと 2 つの四半期 ZIP から silver まで届く(北海道の形)。ZIP が 1 つ無ければ止まり、次の run が全部の日を取り込む | `tests/e2e/test_power_usage_e2e.py` |
| 変換ロジック | silver to gold | 万 kW から MW と MWh への換算、最大需要と当日・前日の予想との差、値の無い時刻がある日の扱い | `tests/gold/test_power_usage.py` |
| 通し(e2e) | silver to gold | silver の表を読み、gold に公開する。テストに落ちたときに前の表が残ることは、エリア別の需要(`occto_area_demand`)で確かめる | `tests/e2e/test_gold_e2e.py` |

### 5.2 データのチェック(実行のたびに動かす)

| 項目 | 対象の hop | 内容(実装) | 失敗したとき |
| --- | --- | --- | --- |
| 件数(日ごと) | bronze to silver | この run で対象にした日が、3 テーブルすべてに 1 行以上届いている(`verify_dates_reached_silver`)。ほかの日は書き込む。1 日の行数は UNPIVOT で決まる(24 行と 288 行)ので、数えていない | run が失敗する |
| 主キーの一意性 | bronze to silver | 書き込む前にキー重複を調べ、あれば書かない(`ensure_unique_keys`) | run が失敗する |
| 必須列の NULL | bronze to silver | この run で対象にした日のうち、`hourly` か `interval5` で需要の実績が 1 日まるごと空(NULL か 0)の日があれば失敗。空の日も書き込む | run が失敗する |
| 必須列の NULL(一部) | bronze to silver | 需要の実績が一部のコマだけ空の日は、埋まっているコマの数を実行の記録に残す。普段から空が無いことを確かめたのは東京・中国・関西の 1 日分(2026-12-27)だけなので、失敗にはしない | warn のみ |
| 鮮度 | source to raw | Worker の鮮度チェック(毎日 18:20 JST)。定期実行の 6 社それぞれで、D-1 と D-2 の manifest がどちらも無い。silver の鮮度は調べていない | Slack に通知 |
| HTML の検知 | source to raw | 取得した本文が HTML なら、保存せずに止める(`reject_html_body`) | run が失敗する |
| 形式の変化 | raw to bronze | 読めないファイルは `SKIPPED` にせず失敗にする。`SKIPPED` になるのは「未処理のスナップショットが無い」ときだけ | run が失敗する |
| 主キーの一意性 | silver to gold | 対象日 × エリア の重複が無い(`unique_key`) | gold は前の表のまま残り、run が失敗する |
| 鮮度 | silver to gold | 最新の対象日が 5 日以内。1 社だけの遅れは、ほかの社を止めないように warn にする(沖縄は対象外) | gold は前の表のまま残り、run が失敗する(1 社だけの遅れは warn のみ) |
| 値の範囲 | silver to gold | 1 日の需要が 1〜2,000,000 MWh、最大使用率が 1〜110%、予想との差が ±100% 以内 | gold は前の表のまま残り、run が失敗する |
| OCCTO との照合 | silver to gold | 需要の 1 時間値を OCCTO のエリア別需要と比べ、ほかのエリアのほうが 2 倍以上近い日も、自分のエリアとの差が 10% を超える日も無い。24 時間そろった日だけを比べる(`stg_power_usage_demand_check`) | gold は前の表のまま残り、run が失敗する |
| 件数 | silver to gold | 0 行、または公開中の行数の 9 割未満なら書かない | gold は前の表のまま残り、run が失敗する |

1 社が失敗しても残りの会社は流れ、1 社でも失敗があれば、最後に run を失敗にする。

- **失敗の通知**: run が失敗すると、`notify-failure.yml` が Slack に知らせる。run が起動しなかった場合は、Worker の鮮度チェックが知らせる

## 6. 障害時の扱い

- **取り逃しの影響**: 多くは失われない。日別ファイルは各社のサイトに残り、次の run が直近 7 日分を取り直す。例外は、古い日から消える会社(関西)で、長く止めたまま 7 日を超えると、消えた日は取れない
- **形式が変わった日**: その会社は raw to bronze で止まり、範囲のどの日も bronze と silver に入らない。失敗は、その日が 7 日の窓から出るまで毎日続く。窓から出た日は未処理のまま残るので、直してから `from_date` / `to_date` で取り戻す
- **中部の前日分**: 昼ごろにも更新されるので、10:10 の run が取った版が最終ではないことがある。次の run が新しいハッシュを新しいスナップショットとして取り込み、silver は最新の `file_updated_at` を採る。前日分は約 1 日遅れて確定する(1 回の観測に基づく)
- **リトライ方針**: source to raw だけが、HTTP の 1 リクエスト単位で再試行する(`BaseHttpScraper`。タイムアウト、接続断、429 / 5xx を最大 3 回試行、待ちは 2 秒 → 4 秒)。その他の 4xx は再試行しない。hop 単位の再試行は無く、再試行を使い切った失敗は、次の run を待つか手で再実行する(`docs/design/http-retry.md`、#154)
- **復旧手順**:
  1. 範囲を取り直すとき: `power-usage-pipeline.yml` を `workflow_dispatch` で起動し、`from_date`、`to_date`、`areas` を指定する。silver だけをもっと古い日から作り直すときは `silver_from_date` も指定する(1 社だけを指定した run で使える)。手元のトークンは読み取り専用なので、本番は Actions から流す
  2. bronze to silver だけをやり直すとき: `ingest-power-usage-<area>-bronze-to-silver --from-date <from> --to-date <to>`(`--to-date` だけの指定は使用エラー)。orchestrator で silver の範囲を変えるときは `--silver-from-date` / `--silver-to-date`、全期間は `--silver-all-dates`
  3. 手動で書き込む前: `restore-catalog --force`。bronze to silver は、カタログの現在のスナップショットから bronze を読むので、古いカタログのまま流すと古い bronze を読む

## 7. 既知のリスクと未決事項

- **沖縄**: `www.okiden.co.jp` は、2026-12-05 に GitHub Actions のランナーに 403 を返した。同じスクレイパーは自宅の PC から取得できた。原因は未確認で、拒否を回避する方法は取らない。そのため定期実行の既定に入れていない
- **東京の月別 ZIP**: `www.tepco.co.jp` は、2026-12-31 に GitHub Actions のランナーへ、月別 ZIP に 2 回とも 403 を返した(未明に `202304_power_usage.zip`、夕方に 2024-03-31 の 1 日分だけを頼んで `202403_power_usage.zip`)。日別ファイルは同じ未明に 986 日分を取れていて、ZIP も自宅の PC からは同じスクレイパーで取得できた。原因は未確認。Actions からの取得は、これ以上試さない。沖縄と同じく、拒否を回避する方法は取らない。毎日の実行は日別ファイルだけで足りる
- **前日の予想が分からない日がある**: 会社によっては、ZIP や後から取ったファイルの「翌日の予想」の欄が、翌日になってから当日の予想で上書きされている。前日の時点の予想は残っていないので、`gold.power_usage_daily` の `day_ahead_*` の 3 列は、欄の更新日が報告の対象日と同じ日のときだけ載せ、ほかは null にする(2026-12-31 に直した。それまでは上書き後の値を前日の予想として載せていた)。null になるのは、北海道の全部、北陸の 2,189 日のうち 1,115 日、東京の 2 日(2024-05-28、2025-03-15)。silver には、上書き後の値と更新日がそのまま入っている
- **利用条件**: 北海道・東京・北陸・中部・沖縄・中国・関西とも、私的使用を超える複製・二次利用を認めていない(関西は許諾制、2026-12-17 確認)。個人の分析に留め、実ファイルはリポジトリにコミットせず、再配布しない。テストのファイルは、形式だけを写して数値を作り替えた合成データ(`tests/fixtures/power_usage_hokuriku/`)
- **九州は対象外**: 利用規約がプログラムによる取得を禁止している(2026-12-05 の調査)
- **東北・四国は対象外**: 東北は 1 時間の需要実績だけのファイルで、日別のスナップショットではない。四国は当日分の 1 ファイルしかなく、直近 7 日を取り直す今の方式に合わない(`docs/design/power-usage-areas.md`)
- **取り込みログは会社をまたいで共有**: 条件付き書き込みで競合は防いでいるが、カタログ DB は WSL と CI の両方が書くため、手動実行を避ける時間帯の運用に頼っている
- **Iceberg の保守**: 区間置換で古い snapshot のデータファイルが残るので、毎週日曜の `iceberg-maintenance.yml` が、期限を過ぎた snapshot(bronze は 30 日、silver は 7 日)と、使われなくなったデータファイルを消す(`docs/design/iceberg-maintenance.md`)
- **prd は未構築**: prd に上げるときは raw のスナップショットを R2 の Bucket Lock で守る予定 → #161

## 8. 関連

- **設計書**: `docs/design/power-usage-areas.md`、`docs/design/power-usage-chugoku-kansai.md`、`docs/design/power-usage-scheduled-pipeline.md`、`docs/design/power-usage-silver-read.md`、`docs/design/power-usage-bronze-range-commit.md`、`docs/design/power-demand-orchestrators.md`、`docs/design/orchestrator-skip-narrowing.md`、`docs/design/iceberg-maintenance.md`
- **アーキテクチャ文書**: `docs/architecture/data_model.md` §3.1
- **Issue**: #161
