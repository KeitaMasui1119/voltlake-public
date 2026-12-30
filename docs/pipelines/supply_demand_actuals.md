# 需給実績(supply_demand_actuals)パイプライン

## 1. 概要

- **パイプライン名**: 需給実績 / `pl_supply_demand_actuals`(オーケストレーターは `src/orchestration/pl_supply_demand_actuals.py`)
- **目的**: 東北・中国・四国の各社が公開する、1 時間ごとの電力需要の実績(万kW)を長期の時系列で蓄える。需要の実績だけの単純な系列で、電源別の内訳は持たない(電源別は `area_supply_demand` の役割)
- **データソース**: 各社が暦年ごとに 1 ファイル公開する CSV。1 ファイルが、その年の初めから直近までの全時刻を含み、毎日伸びる。形式は `DATE,TIME,実績(万kW)` のフラットな表で、先頭に `UPDATE` の行が 1 行付く

  | company | URL |
  |---|---|
  | tohoku | `https://setsuden.nw.tohoku-epco.co.jp/common/demand/juyo_{year}_tohoku.csv` |
  | chugoku | `https://www.energia.co.jp/nw/jukyuu/sys/juyo-{year}.csv` |
  | shikoku | `https://www.yonden.co.jp/nw/denkiyoho/csv/juyo_shikoku_{year}.csv` |
- **更新頻度**: 毎日、年次ファイルに前日分が加わる
- **重要度**: 低。年次ファイルには過去の時刻がすべて残るので、取り逃しても取り直せる
- **稼働状況**: 中国・四国は `supply-demand-pipeline.yml` で毎日(05:40 JST 目安)。東北はサイトが停止中のため、2026-12-22 から定期実行を外している
- **環境**: dev のみ(Cloudflare R2 の `jp-power-grid-dev`、カタログ `dlh_dev`)。prd は未構築
- **設計書**: `docs/design/power-demand-orchestrators.md`、`docs/design/dataset-scaffold.md`(暦年 CSV 型の雛形)、`docs/architecture/data_model.md` §3

## 2. 処理フロー図

```mermaid
flowchart TB
  SRC["各社のサイト<br/>年次 CSV<br/>(その年の全時刻)"] -->|"scrape-supply-demand-actuals-&lt;company&gt;<br/>HTML なら保存しない<br/>sha256 が同じならスキップ"| RAW["Raw<br/>raw/supply_demand_actuals/&lt;company&gt;/year=YYYY/"]
  RAW -->|"ingest-supply-demand-actuals-raw-to-bronze-&lt;company&gt;<br/>対象日の行だけ抜き出して append"| BRZ["Bronze<br/>bronze.supply_demand_actuals_&lt;company&gt;"]
  BRZ -->|"ingest-supply-demand-actuals-bronze-to-silver-&lt;company&gt;<br/>型付け → 区間置換"| SLV["Silver<br/>silver.supply_demand_actuals_&lt;company&gt;"]
  SLV -->|"run-gold-orchestrator<br/>dbt で集計とテスト → 表全体を置換"| GLD["Gold<br/>gold.supply_demand_actuals_daily<br/>全社で 1 テーブル"]
  MAN["定期実行と手動起動"] -.-> SRC
```

`run-supply-demand-actuals-orchestrator --company <company>` が Raw から Silver までを 1 コマンドで流す。Raw は年ごとに 1 回、Bronze は日ごと、Silver は範囲全体で 1 回。Gold の `gold.supply_demand_actuals_daily`(日 × エリア)は、ワークフローの別の段が dbt で作る(`docs/design/gold-dbt.md`)。

## 3. 各層の仕様

| 層 | 入力 | 出力 | 主キー / 粒度 | 冪等性の方針 | 実装(コマンド) |
| --- | --- | --- | --- | --- | --- |
| Raw | 各社の年次 CSV | `raw/supply_demand_actuals/<company>/year=<年>/ingested_at=<時刻>/<ファイル名>` と `metadata.json`。manifest は `raw/supply_demand_actuals/<company>/manifests/year=<年>/latest.json` | 年ごとに 1 ファイル | manifest の sha256 が同じならスキップ。スナップショットの prefix の下の固定キーは書き換えない | `scrape-supply-demand-actuals-<company>` |
| Bronze | Raw の年次 CSV | `bronze.supply_demand_actuals_<company>`(全列 string:`target_date`、`target_time`、`actual_demand_10k_kw`) | 1 日 24 行(1 時間ごと)。年次 CSV から `target_date`(既定は前日)の行だけを抜き出して append する。日付は ISO、時刻は 0 埋めの `HH:MM` に正規化 | 実行のたびに Raw のキーが新しくなるので、`source_data` では重複を判定できない。代わりに、Bronze にその `target_date` の行がすでにあるかを見る | `ingest-supply-demand-actuals-raw-to-bronze-<company>` |
| Silver | Bronze | `silver.supply_demand_actuals_<company>`(`target_date`、`hour_of_day`、`delivery_datetime`(JST の開始時刻、timestamptz)、`actual_demand_10k_kw`(long)) | `target_date` × `hour_of_day`。`target_date` の年でパーティション | 対象日の範囲を物理的に置き換える。同じキーの版が複数あれば `ingestion_time` が最新の 1 行を採る | `ingest-supply-demand-actuals-bronze-to-silver-<company>` |
| Gold | Silver(全社) | `gold.supply_demand_actuals_daily`(需要、最大・最小需要。MWh と MW) | `target_date` × `area_name` | 毎回、全期間を作り直し、表全体を 1 回のコミットで置き換える。テストに落ちたとき、0 行のとき、公開中の行数の 9 割を下回るときは書かず、前の表を残す | `run-gold-orchestrator --dataset supply_demand_actuals` |

- **会社ごとの違い**: Raw・Bronze・Silver は各 1 実装で(`source_to_raw_supply_demand_actuals.py` など)、会社は引数で指定する。URL・ファイル名・ヘッダー行数・追加の列といった違いは、`src/pipeline/supply_demand_actuals/supply_demand_actuals_common.py` の会社の表(`SDA_COMPANIES`)に持つ。コマンドは会社ごとに分かれている。スキーマ CSV は会社ごとに 1 本
- **単位**: 万kW のまま持つ(列名は `actual_demand_10k_kw`)。`area_supply_demand` の MW とは 10 倍違う。比べるときは換算が要る
- **スキーマの正本**: `configuration/iceberg/schema/{bronze,silver}/supply_demand_actuals/supply_demand_actuals_<company>.csv` と `configuration/iceberg/schema/gold/supply_demand_actuals/supply_demand_actuals_daily.csv`
- **取り込みログ**: `metadata/raw_ingestion_log.parquet` に、`supply_demand_actuals_<company>` として取得したファイルを記録する。Bronze は、その年の最新のスナップショットを取り込みログから解決する。書き込みは条件付き書き込みの再試行ループを通る
- **実行の記録**: `metadata.pipeline_run_log` に `supply_demand_actuals_<company>` のステップが残り、`execution_id` で 1 回の実行をたどれる
- **カタログ**: SQLite のカタログ DB は git 管理外のローカル状態。手元から流すときは、先に `restore-catalog --force` で storage に合わせ、流した後に `backup-catalog` が走る(カタログを使うコマンドの成功後に自動)

## 4. 起動と運用

- **起動方式**: `supply-demand-pipeline.yml` の `schedule` と手動起動(`companies` で会社を選べる)
- **実行例**: `uv run python src/main.py run-supply-demand-actuals-orchestrator --company tohoku --target-date <from> --to-date <to>`。範囲は既定で前日。`--company` は `tohoku`、`chugoku`、`shikoku`
- **Silver の範囲**: オーケストレーターでは、取り込んだ範囲が既定。`--silver-from-date` / `--silver-to-date` で上書き、`--silver-all-dates` で全期間。全期間と範囲指定の併用、`--silver-to-date` だけの指定は使用エラー
- **排他 / 同時実行**: ワークフローが無いので `concurrency` は無い。ただし、他のワークフローが `dlh-dev-catalog` のカタログを書くので、その時間帯は避ける
- **手動実行の前に**: JEPX(13:20 / 21:20 JST)・OCCTO(16:40 JST)の前後 30 分と、power_usage(10:10 JST)の実行中を避ける。cron の時刻どおりには始まらないので、`gh run list --status in_progress` と `--status queued` で動いている run が無いことを確かめる。カタログを書くので、先に `restore-catalog --force` を実行する
- **シークレット / 期限**: 定期実行は `R2_PRD_*`(GitHub の `production` environment)。手元の `AWS_*` は読み取り専用で、本番には書けない(`docs/secrets.md`)
- **確認方法**: `metadata.pipeline_run_log` に `supply_demand_actuals_<company>` のステップが残る。Silver の行数は、対象日 1 日あたり 24 行

## 5. 品質チェック

| チェック | 内容 | 失敗したとき |
| --- | --- | --- |
| 日ごとの到達(`verify_dates_reached_silver`) | この run の対象日が、Silver に 1 行以上届いている。前日分は年次ファイルにまだ無いことがあるので、前々日(JST)までを必須にする。前日の欠けは、翌日の run で失敗になる | `failed` ステップになり、終了コード 1 |
| HTML の検知(`reject_html_body`) | 取得した本文が HTML なら、何も保存せずに止める | そのステップが失敗し、終了コード 1 |
| 重複の防止 | Bronze にその `target_date` の行がすでにあれば、追記しない | `SKIPPED`(正常系) |
| Silver の重複排除 | 同じ `target_date` × `hour_of_day` の版が複数あれば、`ingestion_time` が最新の 1 行を採る | 行は失われない(古い版は Bronze に残る) |
| Gold のテスト(dbt、書く前に毎回) | `target_date` × `area_name` の重複が無い。最新の対象日が 5 日以内。需要が 1〜2,000,000 MWh、時刻数が 1〜24。0 行でなく、公開中の行数の 9 割を下回らない | gold は前の表のまま残り、run が失敗する。1 社だけの遅れは警告だけで、ほかの社は公開する |
| Gold の OCCTO との照合(dbt、書く前に毎回) | 需要の 1 時間値を OCCTO のエリア別需要と比べ、ほかのエリアのほうが 2 倍以上近い日も、自分のエリアとの差が 10% を超える日も無い。24 時間そろった日だけを比べる(`stg_supply_demand_actuals_check`) | gold は前の表のまま残り、run が失敗する |

Raw や Bronze で例外が出ても、`failed` ステップとして `metadata.pipeline_run_log` に記録してから再送出する。失敗した実行が記録に残らないことは無い。

## 6. 障害時の扱い

- **年またぎ**: 1 月の初めは対象日が 2 年にまたがる。新しい年のファイルがまだ無い(404)ときは、その年を `skipped` にして、前の年の分は取り込む。新しい年の日は、前々日までに届いていなければ Silver のステップが失敗で知らせる。対象日が新しい年だけになっても 404 なら、URL が変わった可能性があるので run を失敗させる
- **取り逃しの影響**: 失われない。年次ファイルに過去の時刻がすべて残るので、取り直せる。止まっている間は、Silver が古くなるだけ
- **リトライ方針**: HTTP の 1 リクエスト単位で再試行する(`BaseHttpScraper`。タイムアウト、接続断、429 / 5xx を最大 3 回試行、待ちは 2 秒 → 4 秒)。その他の 4xx は再試行しない。ステップ単位の再試行は無く、再試行を使い切った失敗は、次の run を待つか手で再実行する(`docs/design/http-retry.md`、#154)
- **復旧手順**:
  1. 範囲を取り直すとき: `supply-demand-pipeline.yml` を `workflow_dispatch` で起動し、`from_date`、`to_date`、`companies` を指定する(同じ範囲の OCCTO のエリア需要も取り直すので、31 日以内)。手元のトークンは読み取り専用なので、本番は Actions から流す
  2. Bronze から Silver だけを作り直すとき: `ingest-supply-demand-actuals-bronze-to-silver-<company> --from-date <from> --to-date <to>`
  3. 手動で書き込む前: `restore-catalog --force`

## 7. 既知のリスクと未決事項

- **東京電力は未着手**: 今年分の年次アーカイブが未公開で、別方式を検討していた。この系統には入っていない(#142 は `area_supply_demand` の東京で完了として閉じた)
- **関西・北海道・沖縄・中部・系統の需給**: 未調査(→ #141、#137)
- **この系統は需要の実績だけ**: 電源別の内訳が要る分析には、`area_supply_demand`(30 分、MW)を使う
- **公表値の訂正**: 年次ファイルの過去の値が後から直された場合、Bronze に既にある日は取り込み直さない(行がある日をスキップする作りのため)。訂正を拾いたいときは、Bronze のその日の扱いを決めてから取り直す必要がある
- **Iceberg の保守**: 置き換えで残る古い snapshot とデータファイルは、毎週日曜の `iceberg-maintenance.yml` が消す(bronze は 30 日、silver と gold は 7 日。`docs/design/iceberg-maintenance.md`)
- **prd は未構築** → #161

## 8. 関連

- **設計書**: `docs/design/power-demand-orchestrators.md`、`docs/design/dataset-scaffold.md`
- **アーキテクチャ文書**: `docs/architecture/data_model.md` §3
- **Issue**: #137、#140、#141、#156、#161
