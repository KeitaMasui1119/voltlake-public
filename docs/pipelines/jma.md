# 気象庁 天気予報パイプライン

## 1. 概要

- **パイプライン名**: 気象庁 天気予報 / `pl_jma_weather_forecast`
- **目的**: 電力会社の 10 エリアそれぞれを代表する気象台の天気予報(天気、降水確率、最低・最高気温)を、発表のたびに蓄え、予報がどう変わったかも含めて分析できるようにする。最終的な用途は、JEPX のスポット価格とでんき予報の需給データを、同じエリアの軸で結合すること
- **source**: 気象庁。source は 2 つあり、どちらも `bronze.jma_forecast` に合流する(pipeline としては 1 本)
  - 予報 JSON: `https://www.jma.go.jp/bosai/forecast/data/forecast/{官署コード}.json`(1 官署 1 ファイルで、最新の発表だけを返す)
  - 防災情報 XML のフィード(PULL 型の長期フィード `regular_l.xml`): 府県天気予報(`VPFD51`)と府県週間天気予報(`VPFW50`)の報を、約 7 日分保持している
- **対象**: 電力会社のエリアごとに 1 官署、計 10 官署(北海道: 札幌、東北: 仙台、東京、北陸: 金沢、中部: 名古屋、関西: 大阪、中国: 広島、四国: 高松、九州: 福岡、沖縄: 那覇)。官署の一覧の正本は `JMA_OFFICES`
- **到達 layer**: gold まで
- **更新頻度**: 05:00 / 11:00 / 17:00 JST の 1 日 3 回発表される。随時の訂正の報もある
- **重要度**: 高。予報 JSON は最新の発表しか返さず、アーカイブが無い。取り逃した発表は、XML フィードが約 7 日分を保持している間だけ取り戻せる(気象庁はこの保存を約束していない)。他の取得元(JEPX、OCCTO、でんき予報)は、公開済みのファイルが残るので取り直せる
- **稼働状況**: 稼働中(dev)。source to raw は発表のたびに、raw to bronze と bronze to silver は、毎日 19:20 JST 目安に `schedule` で動く(手動起動も可)
- **環境**: dev のみ(Cloudflare R2 の `jp-power-grid-dev`、カタログ `dlh_dev`)。prd は未構築
- **設計書**: `docs/architecture/pl_jma_weather_forecast_design.md`、`docs/design/jma-worker-raw-scrape.md`、`docs/design/jma-xml-feed.md`、`docs/design/jma-forecast.md`

## 2. 処理フロー図

```mermaid
flowchart TB
  JSON["source<br/>予報 JSON<br/>10 官署"] -->|"source to raw(JSON)<br/>Worker が直接保存"| RAWJ["raw<br/>raw/jma/forecast/"]
  XML["source<br/>防災情報 XML<br/>長期フィード 約 7 日分"] -->|"source to raw(XML)<br/>未保存の報だけ保存"| RAWX["raw<br/>raw/jma/forecast_xml/"]
  RAWJ -->|"raw to bronze<br/>縦持ちの文字列行に変換"| BRZ["bronze<br/>jma_forecast"]
  RAWX -->|"raw to bronze"| BRZ
  BRZ -->|"bronze to silver<br/>DuckDB で横に開く → 区間置換"| SLV["silver<br/>jma_forecast_daily / _pop / _temp<br/>jma_area_mapping"]
  SLV -->|"silver to gold<br/>dbt で選択とテスト → 表全体を置換"| GLD["gold<br/>jma_forecast_latest_daily"]
  WRK["trigger<br/>Cloudflare Worker cron<br/>発表後 10 分おき"] -.-> JSON
  WRK -.->|"失敗時のみ workflow_dispatch"| FC["jma-forecast.yml<br/>(予備の schedule もある)"]
  FC -.-> JSON
  XMLWF["trigger<br/>jma-xml.yml の schedule"] -.-> XML
  PIPE["trigger<br/>jma-pipeline.yml の schedule<br/>19:20 JST"] -.-> ORC["orchestrator<br/>run-jma-orchestrator --from-raw"]
  ORC -.->|"流す hop: raw to bronze 〜 bronze to silver"| BRZ
  PIPE -.->|"別ステップで silver to gold<br/>run-gold-orchestrator"| GLD
```

orchestrator の `run-jma-orchestrator` は、source to raw(JSON)から bronze to silver までを 1 コマンドで流す。定期実行は `--from-raw` を付けて、raw to bronze から始める。source to raw は別のワークフローと Worker が受け持つ(カタログ DB を触るのは `jma-pipeline.yml` だけ)。silver to gold は、`jma-pipeline.yml` が別のステップとして `run-gold-orchestrator --dataset jma_forecast` を呼ぶ。

## 3. layer と hop の仕様

### 3.1 hop と layer の対応

| hop | 入力 | 出力 | 単独コマンド | orchestrator に含むか |
| --- | --- | --- | --- | --- |
| source to raw(JSON) | 予報 JSON | raw | Worker(予備: `scrape-jma-forecast`) | はい(定期実行では `--from-raw` で飛ばす) |
| source to raw(XML) | 防災情報 XML | raw | `scrape-jma-xml` | いいえ |
| raw to bronze | raw(JSON と XML) | bronze | `ingest-jma-forecast-raw-to-bronze` | はい |
| bronze to silver | bronze | silver | `ingest-jma-forecast-bronze-to-silver` | はい |
| silver to gold | silver | gold | `run-gold-orchestrator --dataset jma_forecast` | いいえ(ワークフローの別ステップ) |

### 3.2 layer ごとにできるもの

**raw**(ファイル。共通の prefix: `raw/jma/`)

| 置き場所 | 中身 | 単位 |
| --- | --- | --- |
| `forecast/office=<コード>/ingested_at=<UTC 時刻>/forecast.json` | 予報 JSON の原本 | 官署 × 取得時刻(内容が変わったときだけ) |
| `forecast/office=<コード>/ingested_at=<UTC 時刻>/metadata.json` | 取得の記録 | 同上 |
| `forecast/manifests/office=<コード>/latest.json` | 最新のスナップショットの記録。変更の判定に使う | 官署ごとに 1 つ(書き換える) |
| `forecast_xml/office=<コード>/<元のファイル名>.xml` | `VPFD51` / `VPFW50` の報の原本(無加工) | 報ごとに 1 ファイル |

**bronze**(全列 string、パーティションなし)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `bronze.jma_forecast` | JSON と XML を同じ形にそろえた縦持ち。1 行が 1 つの値 | 官署 × 発表時刻 × ブロック × 系列 × 地域 × 要素 × 時刻の位置 |

**silver**(型付き、予報日の年でパーティション。`jma_area_mapping` はパーティションなし)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `silver.jma_forecast_daily` | 日別の天気、風、波、降水確率、信頼度 | エリア × 予報日 × 種別(`short` は 3 日、`weekly` は 7 日)× 発表時刻 |
| `silver.jma_forecast_pop` | 6 時間ごとの降水確率 | エリア × 開始時刻 × 発表時刻 |
| `silver.jma_forecast_temp` | 最低・最高気温(週間予報は幅も持つ) | エリア × 予報日 × 種別 × 発表時刻 |
| `silver.jma_area_mapping` | 10 官署とエリアの対応表。source ではなく `JMA_OFFICES` から作る | エリア |

**gold**(dbt で作る。`docs/design/gold-dbt.md`)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `gold.jma_forecast_latest_daily` | エリアの代表都市の、いちばん新しい予報(天気、最低・最高気温、降水確率) | 対象日 × エリア |

### 3.3 hop の処理と冪等性

| hop | 処理 | 冪等性の方針 |
| --- | --- | --- |
| source to raw(JSON) | 10 官署の JSON を取得して保存する | manifest の sha256 が同じならスキップ。manifest は最後に書く。スナップショットの prefix の下の固定キーは書き換えない |
| source to raw(XML) | フィードから `VPFD51` / `VPFW50` の報を選び、無加工で保存する | ファイル名が発表ごとに一意で、同じキーは書き直さない。取得済みかは取り込みログで判定する |
| raw to bronze | 先に Worker の保存分を取り込みログに足し、JSON と XML を同じ形の行に変換する | 取り込みログの未処理分をまとめて 1 回の append で取り込む |
| bronze to silver | 各エリアの代表地域だけを取り出し、DuckDB で横に開く | 予報日の範囲を物理的に置き換える。同じキーが複数あれば、取り込みの新しい版を採る。同点なら訂正の報が発表の報に勝つ |
| silver to gold | 使い捨ての DuckDB ファイルに dbt で作り(予報日とエリアごとに、いちばん新しい予報を選ぶ)、データのテストに通ってから Iceberg に書く | 毎回、全期間を作り直し、表全体を 1 回のコミットで置き換える。テストに落ちたとき、0 行のとき、公開中の行数の 9 割を下回るときは書かず、前の表を残す |

### 3.4 共通の記録

- **スキーマの正本**: `configuration/iceberg/schema/{bronze,silver,gold}/jma_forecast/`。官署の対応表は、CSV ではなく Python の定数 `JMA_OFFICES` から作る
- **取り込みログ**: `metadata/raw_ingestion_log.parquet` に、取得した JSON と XML を記録する。Worker はこのログに書かない(ロックがなく、並行する書き込みを失うため)。代わりに `reconcile-jma-raw-log` が、Worker が保存したスナップショットをログに足す。`ingest-jma-forecast-raw-to-bronze` の先頭でも自動で呼ばれる
- **実行の記録**: `metadata.pipeline_run_log` に orchestrator の各ステップ(= hop)が `jma_forecast` として残り、`execution_id` で 1 回の実行をたどれる。定期実行では source to raw は `skipped` になる。Worker と `jma-xml.yml` の取得は残らない
- **カタログ**: SQLite のカタログ DB は git 管理外のローカル状態。`jma-pipeline.yml` は、最初に `restore-catalog` で復元し、最後に `backup-catalog` で書き戻す。source to raw のワークフローはカタログに触れない

## 4. 起動と運用

- **trigger(source to raw、JSON)**: Cloudflare Worker `voltlake-jma-dispatch`(`infra/cloudflare/jma-dispatch/`)の cron が、各発表の後の 1 時間、10 分おきに起動する。Worker は 10 官署の JSON を取得して R2 に直接書く(R2 バインディング)。取得がどれかの官署で失敗したときだけ、`workflow_dispatch` で `jma-forecast.yml` を起動して取り直させる。GitHub の `schedule` は、Worker やトークンが止まったときの予備で、発表の後の 1 時間に 2 回だけ動く
- **trigger(source to raw、XML)**: `jma-xml.yml` が、05:20 / 11:20 / 17:20 JST と、取りこぼしを拾う 18:30 JST に `schedule` で動く。7 日分の窓から、未保存の報だけを保存する
- **trigger(raw to bronze、bronze to silver)**: `jma-pipeline.yml` が、毎日 19:20 JST(cron `20 10 * * *`)に `schedule` で動く。17:00 の発表の JSON と XML が raw に揃った後で、収集の時間帯と、カタログを書く他のワークフローの時刻を避けている。GitHub の `schedule` は数時間遅れたり飛んだりするが、raw は取り込みログで未処理のまま残るので、次の回がまとめて取り込み、失うものはない(#179)。`workflow_dispatch` で手動起動もでき、入力 `from_date` と `to_date` で、silver を作り直す予報日の範囲を指定できる。省略すると、bronze が持つ予報日をすべて作り直す
- **orchestrator**: `run-jma-orchestrator`(source to raw(JSON)から bronze to silver まで)。定期実行は `--from-raw` で raw to bronze から流す
- **スケジュール**: 発表は 05:00 / 11:00 / 17:00 JST。cron は UTC で、20 時(前日)、02 時、08 時の枠
- **排他 / 同時実行**: source to raw のワークフローは、それぞれ専用の `concurrency` group(`jma-forecast`、`jma-xml`)を使い、カタログに触れない。`jma-pipeline.yml` は、カタログを書く他のワークフローと同じ group `dlh-dev-catalog` を共有する。`jma-forecast.yml` の group は共有しない(Worker の dispatch が続くと、待機中の run が置き換えられてしまうため)
- **手動実行の前に**: `gh run list --status in_progress` と `--status queued` で、カタログを書く run が動いていないことを確かめる。19:20 JST の 30 分前から、その日の `jma-pipeline.yml` が終わるまでは、手でカタログを書かない。カタログを書くなら、先に `restore-catalog --force` を実行する
- **シークレット / 期限**: `R2_PRD_*`(GitHub の `production` environment。期限はリポジトリ変数 `R2_PRD_TOKEN_EXPIRES_ON`、`docs/secrets.md`)。Worker が GitHub を呼ぶトークン(1 年期限の fine-grained token)は Worker の secret にだけある。**この期限の日付は `infra/cloudflare/jma-dispatch/README.md` に未記入**。切れると Worker の呼び出しが 401 で失敗するが、`schedule` の予備が収集を続ける
- **Worker の変更**: `infra/cloudflare/jma-dispatch/` の変更(`.md` を除く)が main に入ると、`deploy-worker.yml` がテストしてからデプロイする。Worker の secret の登録(`wrangler secret put`)だけは手作業
- **確認方法**: `gh run list --workflow jma-forecast.yml`、`--workflow jma-xml.yml`、`--workflow jma-pipeline.yml` で直近の run を見る。Worker の失敗は、Cloudflare のログに出る。silver に入った発表は、`silver.jma_forecast_daily` を `report_datetime` で集計すると分かる

## 5. テストと品質チェック

### 5.1 コードのテスト(変更したときに動かす)

| 項目 | 対象の hop | 確かめること | テストの場所 |
| --- | --- | --- | --- |
| 変換ロジック | raw to bronze | JSON と XML を同じ形の行にそろえる。発表時刻、時刻の位置、空の値 | `tests/pipeline/jma/test_raw_to_bronze_jma_forecast.py`、`test_jma_xml_flatten.py` |
| 変換ロジック | bronze to silver | 最低・最高気温の割り当て、6 時間ごとの降水確率、週間予報、代表地域の選択、訂正の報の優先 | `tests/pipeline/jma/test_bronze_to_silver_jma_forecast.py`、`test_jma_forecast_correction.py` |
| 冪等性 | source to raw 〜 bronze to silver | 変わっていない予報で 2 回流すと、何も増えない | `tests/e2e/test_jma_orchestrator_e2e.py`、`test_jma_silver_e2e.py`、`test_jma_xml_e2e.py` |
| 異常な入力 | source to raw | HTML、JSON でない本文、気象庁の報でない XML を保存しない | `tests/pipeline/jma/test_source_to_raw_jma_forecast.py`、`test_source_to_raw_jma_xml.py` |
| 異常な入力 | raw to bronze | 想定と違う構造の JSON と XML は例外で止める | `tests/pipeline/jma/test_raw_to_bronze_jma_forecast.py`、`test_jma_xml_flatten.py` |
| 通し(e2e) | source to raw(JSON) 〜 bronze to silver | 固定した予報が silver の 4 テーブルまで届く | `tests/e2e/test_jma_orchestrator_e2e.py` |
| 通し(e2e) | raw to bronze 〜 bronze to silver(XML) | 固定した報が silver まで届く。XML の取得は単体テストだけ | `tests/e2e/test_jma_xml_e2e.py` |
| 変換ロジック | silver to gold | 列ごとに、その値を持つ最新の発表を採る。同じ時刻の発表では、短期予報を週間予報より優先する | `tests/gold/test_jma_forecast.py` |
| 通し(e2e) | silver to gold | silver の表を読み、gold に公開する。テストに落ちたときに前の表が残ることは、エリア別の需要(`occto_area_demand`)で確かめる | `tests/e2e/test_gold_e2e.py` |
| 定期実行の経路 | raw to bronze 〜 bronze to silver | `jma-pipeline.yml` が orchestrator を `--from-raw` で呼び、単独コマンドを呼ばない(5.2 の検証を必ず通るため) | `tests/test_jma_pipeline_workflow.py` |

### 5.2 データのチェック(実行のたびに動かす)

| 項目 | 対象の hop | 内容(実装) | 失敗したとき |
| --- | --- | --- | --- |
| 件数 | bronze to silver | `daily`、`pop`、`temp` がそれぞれ 1 行以上、対応表がちょうど 10 行(`verify_jma_silver_writes`) | run が失敗する |
| 主キーの一意性 | bronze to silver | 書き込む前にキー重複を調べ、あれば書かない(`ensure_unique_keys`) | run が失敗する |
| 必須列の NULL | bronze to silver | **なし**(未整備) | なし |
| 鮮度 | source to raw(JSON) | Worker の鮮度チェック(毎日 18:20 JST)。JSON の manifest が 8 時間より古い官署がある。XML と silver の鮮度は調べていない | Slack に通知 |
| 取得の検証(JSON) | source to raw(JSON) | HTTP が 200 以外、本文が HTML、JSON として読めない、のどれかなら保存しない。1 官署の失敗で他の官署は止めない。取れなかった発表は、JSON では後から取り戻せない | run が失敗する(Worker の取得では、`jma-forecast.yml` を起動して取り直す) |
| 取得の検証(XML) | source to raw(XML) | 本文が HTML、整形式の XML でない、ルートが `<Report>` でない、のどれかなら保存しない。フィード自体が取れない場合は例外にする(空の結果を「新着なし」と読まないため) | run が失敗する |
| 主キーの一意性 | silver to gold | 対象日 × エリア の重複が無い(`unique_key`) | gold は前の表のまま残り、run が失敗する |
| 鮮度 | silver to gold | 最新の発表が 3 日以内。1 エリアだけの遅れは warn | gold は前の表のまま残り、run が失敗する(1 エリアだけの遅れは warn のみ) |
| 必須列の NULL | silver to gold | 発表時刻、都市名、天気コードが空でない | gold は前の表のまま残り、run が失敗する |
| 値の範囲 | silver to gold | 気温が -45〜45℃、降水確率が 0〜100% | gold は前の表のまま残り、run が失敗する |
| 件数 | silver to gold | 0 行、または公開中の行数の 9 割未満なら書かない | gold は前の表のまま残り、run が失敗する |

raw to bronze が 1 つでも失敗すると、bronze to silver は動かさない(欠けた bronze から作ると、欠落が隠れるため)。失敗したオブジェクトは、エラーに名前が出る。

単独コマンドの `ingest-jma-forecast-bronze-to-silver` は、件数の検証を通らない。手で流すときも orchestrator を使う。

- **失敗の通知**: run が失敗すると、`notify-failure.yml` が Slack に知らせる。source to raw(JSON)が起動しなかった場合は、Worker の鮮度チェックが知らせる

## 6. 障害時の扱い

- **取り逃しの影響**: JSON の発表は、Worker が取り逃し、予備の `schedule` も間に合わなければ失われる。XML フィードが約 7 日分を保持しているので、その窓の中なら `scrape-jma-xml` で取り戻せる。窓を過ぎると取り戻せない
- **リトライ方針**: source to raw(JSON)は、発表の後の 1 時間に 10 分おきで起動することで、実質的に再試行になっている。変更が無ければスキップされる。スクレイパー自身も、HTTP の 1 リクエスト単位で最大 3 回試行する(`docs/design/http-retry.md`)
- **訂正の報**: 同じ発表の訂正は、同じ `ReportDateTime` の別ファイルとして流れる。silver は、取り込みの新しい版、XML、取得時刻の新しい方、の順に選び、訂正が発表に勝つようにしている
- **復旧手順**:
  1. 取り逃しを取り戻すとき: `scrape-jma-xml` を実行する(未保存の報だけを保存し、同じキーは書き直さない)。続けて `jma-pipeline.yml` で raw to bronze と bronze to silver を流す
  2. bronze to silver だけをやり直すとき: `jma-pipeline.yml` を `workflow_dispatch` で起動し、`from_date` と `to_date` を指定する。`to_date` だけの指定は使用エラーになる。手元のトークンは読み取り専用なので、本番は Actions から流す
  3. Worker が保存したスナップショットがログに無いとき: `reconcile-jma-raw-log`
  4. `restore-catalog` が「ストレージより古い」で止まったとき: `verify-catalog --repair` を手で実行する
  5. 手動で書き込む前: `restore-catalog --force`

## 7. 既知のリスクと未決事項

- **JSON の取り逃しは取り戻せない**。重要度が高いので、Worker から R2 へ直接書く構成にして、GitHub とトークンへの依存を外してある。さらに XML フィードで、約 7 日分を取り戻せるようにしてある
- JSON の取得は、XML の取得と並行して動かしている。Worker の cron と dispatch を外して JSON を止める作業は、XML が安定してから → #203
- 定時外の随時修正の報は、収集しないと判断した → #207。XML フィードへの移行の検討は → #225(実装は済んでいるが、Issue は open のまま)
- Worker の GitHub トークンの期限が README に未記入。切れても `schedule` の予備が収集を続けるが、気づくのが遅れる
- XML フィードの保持期間(約 7 日)は、気象庁が約束したものではない
- WSL と CI の両方がカタログ DB を書く(raw to bronze と bronze to silver)。同じ時間帯に手動実行すると衝突する
- **利用条件**: 気象庁のデータは二次利用が原則自由だが、出典として気象庁を明記し、編集・加工したらその旨を明記する。予報の値を書き換えて第三者に提供することは、予報業務として許可が要る。このパイプラインは raw を無加工で保存し、bronze で値を変えずに並べ替えるだけで、第三者への提供はしない。分析結果やダッシュボードを公開するときは、出典の表記が要る。2026-12-17 に確認: 気象庁ホームページは「公共データ利用規約(第1.0版)」準拠で、出典は「出典：気象庁ホームページ（当該ページの URL）」と書く
- prd は未構築。prd に上げるときは、raw のスナップショットを R2 の Bucket Lock で守る予定で、固定キーを書き換えない設計にしている → #161

## 8. 関連

- **設計書**: `docs/design/jma-worker-raw-scrape.md`、`docs/design/jma-xml-feed.md`、`docs/design/jma-forecast.md`
- **アーキテクチャ文書**: `docs/architecture/pl_jma_weather_forecast_design.md`、`docs/architecture/replay_strategy.md`
- **Worker**: `infra/cloudflare/jma-dispatch/README.md`
- **Issue**: #161、#179、#203、#207、#225
