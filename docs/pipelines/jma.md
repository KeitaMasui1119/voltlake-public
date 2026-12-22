# 気象庁 天気予報パイプライン

## 1. 概要

- **パイプライン名**: 気象庁 天気予報 / `pl_jma_weather_forecast`
- **目的**: 電力会社の 10 エリアそれぞれを代表する気象台の天気予報(天気、降水確率、最低・最高気温)を、発表のたびに蓄え、予報がどう変わったかも含めて分析できるようにする。最終的な用途は、JEPX のスポット価格とでんき予報の需給データを、同じエリアの軸で結合すること
- **データソース**: 気象庁。取得経路は 2 つある
  - 予報 JSON: `https://www.jma.go.jp/bosai/forecast/data/forecast/{官署コード}.json`(1 官署 1 ファイルで、最新の発表だけを返す)
  - 防災情報 XML のフィード(PULL 型の長期フィード `regular_l.xml`): 府県天気予報(`VPFD51`)と府県週間天気予報(`VPFW50`)の報を、約 7 日分保持している
- **対象**: 電力会社のエリアごとに 1 官署、計 10 官署(北海道: 札幌、東北: 仙台、東京、北陸: 金沢、中部: 名古屋、関西: 大阪、中国: 広島、四国: 高松、九州: 福岡、沖縄: 那覇)。官署の一覧の正本は `JMA_OFFICES`
- **更新頻度**: 05:00 / 11:00 / 17:00 JST の 1 日 3 回発表される。随時の訂正の報もある
- **重要度**: 高。予報 JSON は最新の発表しか返さず、アーカイブが無い。取り逃した発表は、XML フィードが約 7 日分を保持している間だけ取り戻せる(気象庁はこの保存を約束していない)。他の取得元(JEPX、OCCTO、でんき予報)は、公開済みのファイルが残るので取り直せる
- **稼働状況**: Raw は稼働中(dev)。Bronze と Silver は、毎日 19:20 JST 目安に `schedule` で動く(手動起動も可)
- **環境**: dev のみ(Cloudflare R2 の `jp-power-grid-dev`、カタログ `dlh_dev`)。prd は未構築
- **設計書**: `docs/architecture/pl_jma_weather_forecast_design.md`、`docs/design/jma-worker-raw-scrape.md`、`docs/design/jma-xml-feed.md`、`docs/plan_jma_weather_forecast.md`

## 2. 処理フロー図

```mermaid
flowchart LR
  JSON["気象庁 予報 JSON<br/>10 官署"] -->|"Worker が直接保存<br/>scrape-jma-forecast"| RAWJ["Raw<br/>raw/jma/forecast/"]
  XML["気象庁 防災情報 XML<br/>長期フィード 約 7 日分"] -->|"scrape-jma-xml"| RAWX["Raw<br/>raw/jma/forecast_xml/"]
  RAWJ -->|"ingest-jma-forecast-raw-to-bronze<br/>縦持ちの文字列行に変換"| BRZ["Bronze<br/>bronze.jma_forecast"]
  RAWX --> BRZ
  BRZ -->|"ingest-jma-forecast-bronze-to-silver<br/>DuckDB で横に開く → 区間置換"| SLV["Silver<br/>jma_forecast_daily / _pop / _temp<br/>jma_area_mapping"]
  WRK["Cloudflare Worker<br/>発表後 10 分おき"] -.-> JSON
  WRK -.->|workflow_dispatch| FC["jma-forecast.yml"]
  XMLWF["jma-xml.yml<br/>schedule"] -.-> XML
  PIPE["jma-pipeline.yml<br/>schedule 1 日 1 回"] -.-> BRZ
```

`run-jma-orchestrator` は、Raw(JSON)から Silver までを 1 コマンドで流す。定期実行はこれを使わず、Raw と、Bronze / Silver を別のワークフローに分けている(カタログ DB を触るのは後者だけ)。Gold はない。

## 3. 各層の仕様

| 層 | 入力 | 出力 | 主キー / 粒度 | 冪等性の方針 | 実装(コマンド) |
| --- | --- | --- | --- | --- | --- |
| Raw(JSON) | 予報 JSON(10 官署) | `raw/jma/forecast/office=<コード>/ingested_at=<UTC 時刻>/forecast.json`、同じ場所の `metadata.json`、`raw/jma/forecast/manifests/office=<コード>/latest.json` | 官署 × 取得時刻 | manifest の sha256 が同じならスキップ。manifest は最後に書く。スナップショットの prefix の下の固定キーは書き換えない | `scrape-jma-forecast`、または Worker |
| Raw(XML) | フィードの `VPFD51` / `VPFW50` の報 | `raw/jma/forecast_xml/office=<コード>/<元のファイル名>.xml`(無加工) | 報ごとに 1 ファイル | ファイル名が発表ごとに一意で、同じキーは書き直さない。取得済みかは取り込みログで判定する | `scrape-jma-xml` |
| Bronze | Raw の JSON と XML | `bronze.jma_forecast`(Iceberg に append、全列 string の縦持ち) | 官署 × 発表時刻 × ブロック × 系列 × 地域 × 要素 × 時刻の位置。1 行が 1 つの値 | 取り込みログの未処理分をまとめて 1 回の append で取り込む。JSON と XML は同じ形の行に変換する | `ingest-jma-forecast-raw-to-bronze` |
| Silver | Bronze | `jma_forecast_daily`(日別の天気)、`jma_forecast_pop`(6 時間ごとの降水確率)、`jma_forecast_temp`(最低・最高気温)、`jma_area_mapping`(10 官署の対応表) | daily / temp は地域 × 予報日 × 種別(`short` は 3 日、`weekly` は 7 日)× 発表時刻。pop は地域 × 開始時刻 × 発表時刻。予報日の年でパーティション | 予報日の範囲を物理的に置き換える。同じキーが複数あれば、取り込みの新しい版を採る。同点なら訂正の報が発表の報に勝つ | `ingest-jma-forecast-bronze-to-silver` |

- **スキーマの正本**: `configuration/iceberg/schema/{bronze,silver}/jma_forecast/`。官署の対応表は、CSV ではなく Python の定数 `JMA_OFFICES` から作る
- **取り込みログ**: `metadata/raw_ingestion_log.parquet` に、取得した JSON と XML を記録する。Worker はこのログに書かない(ロックがなく、並行する書き込みを失うため)。代わりに `reconcile-jma-raw-log` が、Worker が保存したスナップショットをログに足す。`ingest-jma-forecast-raw-to-bronze` の先頭でも自動で呼ばれる
- **実行の記録**: `run-jma-orchestrator` の各ステップが `metadata.pipeline_run_log` に `jma_forecast` として残り、`execution_id` で 1 回の実行をたどれる
- **カタログ**: SQLite のカタログ DB は git 管理外のローカル状態。Bronze / Silver のワークフローは、最初に `restore-catalog` で復元し、最後に `backup-catalog` で書き戻す。Raw のワークフローはカタログに触れない

## 4. 起動と運用

- **JSON の取得(Raw)**: Cloudflare Worker `voltlake-jma-dispatch`(`infra/cloudflare/jma-dispatch/`)の cron が、各発表の後の 1 時間、10 分おきに起動する。Worker は 10 官署の JSON を取得して R2 に直接書き(R2 バインディング)、その後 `workflow_dispatch` で `jma-forecast.yml` を起動する。起動された側は、保存済みなのでスキップする。GitHub の `schedule` は、Worker やトークンが止まったときの予備で、発表の後の 1 時間に 2 回だけ動く
- **XML の取得(Raw)**: `jma-xml.yml` が、05:20 / 11:20 / 17:20 JST と、取りこぼしを拾う 18:30 JST に `schedule` で動く。7 日分の窓から、未保存の報だけを保存する
- **Bronze と Silver**: `jma-pipeline.yml` が、毎日 19:20 JST(cron `20 10 * * *`)に `schedule` で動く。17:00 の発表の JSON と XML が Raw に揃った後で、収集の時間帯と、カタログを書く他のワークフローの時刻を避けている。GitHub の `schedule` は数時間遅れたり飛んだりするが、Raw は取り込みログで未処理のまま残るので、次の回がまとめて取り込み、失うものはない(#179)。`workflow_dispatch` で手動起動もでき、入力 `from_date` と `to_date` で、Silver を作り直す予報日の範囲を指定できる。省略すると、Bronze が取り込んだ範囲を作り直す
- **スケジュール**: 発表は 05:00 / 11:00 / 17:00 JST。cron は UTC で、20 時(前日)、02 時、08 時の枠
- **排他 / 同時実行**: Raw のワークフローは、それぞれ専用の `concurrency` group(`jma-forecast`、`jma-xml`)を使い、カタログに触れない。`jma-pipeline.yml` は、カタログを書く他のワークフローと同じ group `dlh-dev-catalog` を共有する。`jma-forecast.yml` の group は共有しない(Worker が 10 分おきに起動し、待機中の run が置き換えられてしまうため)
- **手動実行の前に**: `gh run list --status in_progress` と `--status queued` で、カタログを書く run が動いていないことを確かめる。19:20 JST の 30 分前から、その日の `jma-pipeline.yml` が終わるまでは、手でカタログを書かない。カタログを書くなら、先に `restore-catalog --force` を実行する
- **シークレット / 期限**: `DEV_R2_*`(`.env` の `AWS_*` と同じトークン、期限 2027-10-29)。Worker が GitHub を呼ぶトークン(1 年期限の fine-grained token)は Worker の secret にだけある。**この期限の日付は `infra/cloudflare/jma-dispatch/README.md` に未記入**。切れると Worker の呼び出しが 401 で失敗するが、`schedule` の予備が収集を続ける
- **Worker の変更**: `infra/cloudflare/jma-dispatch/` の変更(`.md` を除く)が main に入ると、`deploy-worker.yml` がテストしてからデプロイする。Worker の secret の登録(`wrangler secret put`)だけは手作業
- **確認方法**: `gh run list --workflow jma-forecast.yml`、`--workflow jma-xml.yml`、`--workflow jma-pipeline.yml` で直近の run を見る。Worker の失敗は、Cloudflare のログに出る。Silver に入った発表は、`silver.jma_forecast_daily` を `report_datetime` で集計すると分かる

## 5. 品質チェック

| チェック | 内容 | 失敗したとき |
| --- | --- | --- |
| 取得の検証(JSON) | HTTP が 200 以外、本文が HTML、JSON として読めない、のどれかなら保存しない。1 官署の失敗で他の官署は止めない | Raw のステップが `failed` になり、終了コード 1。取れなかった発表は、JSON では後から取り戻せない |
| 取得の検証(XML) | 本文が HTML、整形式の XML でない、ルートが `<Report>` でない、のどれかなら保存しない。フィード自体が取れない場合は例外にする(空の結果を「新着なし」と読まないため) | 1 件でも失敗があれば終了コード 1 |
| Silver の書き込み検証(`verify_jma_silver_writes`) | `daily`、`pop`、`temp` がそれぞれ行を書いたこと。対応表がちょうど 10 行であること | ステップが `failed` になり、終了コード 1 |

Bronze の取り込みが 1 つでも失敗すると、Silver は作らずスキップする(欠けた Bronze から作ると、欠落が隠れるため)。失敗したオブジェクトは、`detail` のエラーに名前が出る。

## 6. 障害時の扱い

- **取り逃しの影響**: JSON の発表は、Worker が取り逃し、予備の `schedule` も間に合わなければ失われる。XML フィードが約 7 日分を保持しているので、その窓の中なら `scrape-jma-xml` で取り戻せる。窓を過ぎると取り戻せない
- **リトライ方針**: JSON の取得は、発表の後の 1 時間に 10 分おきで起動することで、実質的に再試行になっている。変更が無ければスキップされる。スクレイパー自身も、HTTP の 1 リクエスト単位で最大 3 回試行する(`docs/design/http-retry.md`)
- **訂正の報**: 同じ発表の訂正は、同じ `ReportDateTime` の別ファイルとして流れる。Silver は、取り込みの新しい版、XML、取得時刻の新しい方、の順に選び、訂正が発表に勝つようにしている
- **復旧手順**:
  1. 取り逃しを取り戻すとき: `scrape-jma-xml` を実行する(未保存の報だけを保存し、同じキーは書き直さない)。続けて `jma-pipeline.yml` で Bronze と Silver を作る
  2. Silver だけを作り直すとき: `jma-pipeline.yml` の `from_date` と `to_date`、または手元で `ingest-jma-forecast-bronze-to-silver --from-date <日付> --to-date <日付>`。`--to-date` だけの指定は使用エラーになる
  3. Worker が保存したスナップショットがログに無いとき: `reconcile-jma-raw-log`
  4. `restore-catalog` が「ストレージより古い」で止まったとき: `verify-catalog --repair` を手で実行する
  5. 手動で書き込む前: `restore-catalog --force`

## 7. 既知のリスクと未決事項

- **JSON の取り逃しは取り戻せない**。重要度が高いので、Worker から R2 へ直接書く構成にして、GitHub とトークンへの依存を外してある。さらに XML フィードで、約 7 日分を取り戻せるようにしてある
- JSON の取得は、XML の取得と並行して動かしている。Worker の cron と dispatch を外して JSON を止める作業は、XML が安定してから → #203
- 定時外の随時修正の報は、収集しないと判断した → #207。XML フィードへの移行の検討は → #225(実装は済んでいるが、Issue は open のまま)
- Worker の GitHub トークンの期限が README に未記入。切れても `schedule` の予備が収集を続けるが、気づくのが遅れる
- XML フィードの保持期間(約 7 日)は、気象庁が約束したものではない
- WSL と CI の両方がカタログ DB を書く(Bronze / Silver のワークフロー)。同じ時間帯に手動実行すると衝突する
- **利用条件**: 気象庁のデータは二次利用が原則自由だが、出典として気象庁を明記し、編集・加工したらその旨を明記する。予報の値を書き換えて第三者に提供することは、予報業務として許可が要る。このパイプラインは Raw を無加工で保存し、Bronze で値を変えずに並べ替えるだけで、第三者への提供はしない。分析結果やダッシュボードを公開するときは、出典の表記が要る。2026-12-17 に確認: 気象庁ホームページは「公共データ利用規約(第1.0版)」準拠で、出典は「出典：気象庁ホームページ（当該ページの URL）」と書く
- prd は未構築。prd に上げるときは、Raw のスナップショットを R2 の Bucket Lock で守る予定で、固定キーを書き換えない設計にしている → #161

## 8. 関連

- **設計書**: `docs/design/jma-worker-raw-scrape.md`、`docs/design/jma-xml-feed.md`、`docs/plan_jma_weather_forecast.md`
- **アーキテクチャ文書**: `docs/architecture/pl_jma_weather_forecast_design.md`、`docs/architecture/replay_strategy.md`
- **Worker**: `infra/cloudflare/jma-dispatch/README.md`
- **Issue**: #161、#179、#203、#207、#225
