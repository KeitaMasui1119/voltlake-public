# OCCTO エリア別需要実績パイプライン

## 1. 概要

- **パイプライン名**: OCCTO エリア別需要実績 / `occto_area_demand_actuals`(orchestrator は `src/orchestration/pl_occto_area_demand_actuals.py`)
- **目的**: 全国 10 エリアの 1 時間ごとの電力需要を、同じ定義でそろえて蓄える。エリアどうしの比較、JEPX の価格との突き合わせ、各社のファイルから作った需要の検算に使う。**九州の需要は、これが唯一の取得元**(九州電力送配電のサイトは、規約でプログラムによる取得を禁じているので、アクセスしない)
- **source**: 電力広域的運営推進機関(OCCTO)「系統情報サービス」の需要実績・日別(`https://occtonet3.occto.or.jp/public/dfw/RP11/OCCTO/SD/LOGIN_login`)。1 つの CSV に、指定した期間の 10 エリアと 10 エリア計が入る。CP932、1 時間ごとの電力量(MWh)
- **到達 layer**: gold まで
- **更新頻度**: 毎日、前日分が加わる。過去の値が後から直されることがあり、直す前の値は提供されない
- **重要度**: 低。2024-04-01 から前日までを、いつでも取り直せる
- **稼働状況**: 稼働中(dev)。毎日、GitHub Actions の `schedule` で動く(需給パイプラインの 1 ステップ)
- **環境**: dev のみ(Cloudflare R2 の `jp-power-grid-dev`、カタログ `dlh_basin`)。prd は未構築
- **設計書**: `docs/design/occto-area-demand-actuals.md`、`docs/design/supply-demand-scheduled-pipeline.md`、`docs/design/gold-dbt.md`(gold)

## 2. 処理フロー図

```mermaid
flowchart TB
  SRC["source<br/>OCCTO 系統情報サービス<br/>需要実績・日別の CSV"] -->|"source to raw<br/>1 セッションで 5 リクエスト<br/>毎回保存"| RAW["raw<br/>raw/occto/area_demand_actuals/"]
  RAW -->|"raw to bronze<br/>新しい行と、値が変わった行だけ append"| BRZ["bronze<br/>occto_area_demand_actuals<br/>10 エリアが横に並ぶ"]
  BRZ -->|"bronze to silver<br/>最新の版 → 縦持ち → 区間置換"| SLV["silver<br/>occto_area_demand_actuals"]
  SLV -->|"silver to gold<br/>dbt で集計とテスト → 表全体を置換"| GLD["gold<br/>occto_area_demand_daily"]
  SCH["trigger<br/>GitHub schedule 05:40 JST"] -.-> GHA["supply-demand-pipeline.yml<br/>各社の需給のステップの後"]
  GHA -.-> ORC["orchestrator<br/>run-occto-area-demand-actuals-orchestrator"]
  ORC -.->|"流す hop: source to raw 〜 bronze to silver"| SRC
  GHA -.->|"別ステップで silver to gold<br/>run-gold-orchestrator"| GLD
```

`run-occto-area-demand-actuals-orchestrator` が、指定した期間について 3 つの hop を 1 コマンドで流す。silver to gold は、ワークフローが別のステップとして `run-gold-orchestrator --dataset occto_area_demand` を呼ぶ。

## 3. layer と hop の仕様

### 3.1 hop と layer の対応

| hop | 入力 | 出力 | 単独コマンド | orchestrator に含むか |
| --- | --- | --- | --- | --- |
| source to raw | source | raw | `scrape-occto-area-demand-actuals` | はい |
| raw to bronze | raw | bronze | `ingest-occto-area-demand-actuals-raw-to-bronze` | はい |
| bronze to silver | bronze | silver | `ingest-occto-area-demand-actuals-bronze-to-silver` | はい |
| silver to gold | silver | gold | `run-gold-orchestrator --dataset occto_area_demand` | いいえ(ワークフローの別ステップ) |

### 3.2 layer ごとにできるもの

**raw**(ファイル。共通の prefix: `raw/occto/area_demand_actuals/`)

| 置き場所 | 中身 | 単位 |
| --- | --- | --- |
| `target_range=<開始日>_<終了日>/ingested_at=<時刻>/demand_actuals_daily_<開始日>_<終了日>.csv` | 取得した CSV | 取得ごと |
| `target_range=<開始日>_<終了日>/ingested_at=<時刻>/metadata.json` | 取得の記録 | 同上 |

期間が毎日ずれて中身が必ず変わるので、変更の判定に使う manifest は持たない。

**bronze**(全列 string、パーティションなし)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `bronze.occto_area_demand_actuals` | CSV の行をそのまま。10 エリアと 10 エリア計が横に並ぶ。1 日は、毎時の 24 行と日計の 2 行 | 対象日 × 時間帯(値が直されれば複数行) |

**silver**(型付き、対象日の年単位でパーティション)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `silver.occto_area_demand_actuals` | 1 時間の需要(MWh。1 時間値なので、平均 MW と同じ数値)。10 エリア計と日計は持たない | 対象日 × 時 × エリア(1 日 240 行) |

**gold**(dbt で作る。パーティションなし)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `gold.occto_area_demand_daily` | 1 日の需要(MWh)、最大・最小需要(MW)とその時刻、値のある時間数 | 対象日 × エリア |

`gold.area_market_daily`(価格、需要、再エネ、停止出力を日 × エリアで並べた表)の需要は、この表から取る。

### 3.3 hop の処理と冪等性

| hop | 処理 | 冪等性の方針 |
| --- | --- | --- |
| source to raw | セッションを作り、画面を開き、確認と検査を経て CSV を取る。リクエストの間は 2 秒あける。1 回に取れるのは 31 日まで(こちらで決めた上限) | キーは毎回新しく、上書きしない |
| raw to bronze | 列を見出しの名前で対応づける。全角と半角の違いを吸収する | bronze の最新の行と比べ、新しい行か、値が変わった行だけを追記する(`common/revision_diff.py`) |
| bronze to silver | 毎時の 24 行だけを使い、最新の版を採ってから縦持ちにする | 対象日の範囲を物理的に置き換える |
| silver to gold | 日ごと、エリアごとに集計する。使い捨ての DuckDB ファイルに dbt で作り、データのテストに通ってから Iceberg に書く | 毎回、全期間を作り直し、表全体を 1 回のコミットで置き換える。テストに落ちたとき、0 行のとき、公開中の行数の 9 割を下回るときは書かず、前の表を残す |

### 3.4 共通の記録

- **スキーマの正本**: `configuration/iceberg/schema/{bronze,silver}/occto_area_demand_actuals/`、gold は `configuration/iceberg/schema/gold/occto_area_demand/`
- **取り込みログ**: `metadata/raw_ingestion_log.parquet` に `occto_area_demand_actuals` として記録する
- **実行の記録**: `metadata.pipeline_run_log` に各ステップの結果が残り、`execution_id` で 1 回の実行をたどれる

## 4. 起動と運用

- **trigger**: `supply-demand-pipeline.yml` の `schedule` だけ(Worker は使わない)。手動で取り直すときは `workflow_dispatch` を使う
- **orchestrator**: `run-occto-area-demand-actuals-orchestrator`(source to raw から bronze to silver まで)
- **スケジュール**: 20:40 UTC(05:40 JST)。`schedule` は数時間遅れることがある。7 日分を重ねて取るので、遅れても取りこぼさない
- **対象日**: 既定は D-7〜D-1(JST)。まだ公表されていない日は CSV に行が無いだけで、エラーにはならない
- **排他 / 同時実行**: カタログを書く全ワークフローと、`concurrency` の group `dlh-dev-catalog`(名前は切り替え前のカタログのまま)を共有する。同じワークフローの前のステップ(各社の需給)が失敗しても、このステップは動く
- **手動実行の前に**: `gh run list --status in_progress` と `--status queued` で、動いている run が無いことを確かめる。手元のトークンは読み取り専用なので、本番は Actions から流す
- **シークレット / 期限**: `R2_PRD_*`(GitHub の `production` environment。期限はリポジトリ変数 `R2_PRD_TOKEN_EXPIRES_ON`、`docs/secrets.md`)。取得には認証が要らない
- **確認方法**: `gh run list --workflow supply-demand-pipeline.yml` で直近の run を見る。silver は 1 日 240 行(24 時間 × 10 エリア)になる

## 5. テストと品質チェック

### 5.1 コードのテスト(変更したときに動かす)

| 項目 | 対象の hop | 確かめること | テストの場所 |
| --- | --- | --- | --- |
| 変換ロジック | raw to bronze | 1 日 26 行、値を文字列のまま持つこと、波ダッシュの表記の統一 | `tests/pipeline/occto/test_raw_to_bronze_occto_area_demand_actuals.py` |
| 変換ロジック | bronze to silver | 1 日が 24 時間 × 10 エリアになる。毎時の和が、公表の日計と合う。JST の時刻、最新の版の採用、NULL | `tests/pipeline/occto/test_bronze_to_silver_occto_area_demand_actuals.py` |
| 変換ロジック | silver to gold | 電力量、最大と最小、同じ値のときの時刻、値の無い時間の扱い | `tests/gold/test_occto_area_demand.py` |
| 冪等性 | raw to bronze | もう一度流しても増えない。直された行だけが増える | `tests/pipeline/occto/test_raw_to_bronze_occto_area_demand_actuals.py` |
| 異常な入力 | source to raw | HTML、JSON でない応答、画面のエラー、トークンの欠けで、保存せずに止まる | `tests/pipeline/occto/test_source_to_raw_occto_area_demand_actuals.py` |
| 異常な入力 | raw to bronze | エリアの列が無い、知らない形の時間帯がある、のどちらかで止まる | `tests/pipeline/occto/test_raw_to_bronze_occto_area_demand_actuals.py` |
| 通し(e2e) | source to raw 〜 bronze to silver | 7 日分の CSV が silver まで届く。同じ値をもう一度取っても増えない | `tests/e2e/test_occto_area_demand_e2e.py` |
| 通し(e2e) | silver to gold | gold に公開する。訂正は置き換わり、テストに落ちたら前の表が残る | `tests/e2e/test_gold_e2e.py` |

### 5.2 データのチェック(実行のたびに動かす)

| 項目 | 対象の hop | 内容(実装) | 失敗したとき |
| --- | --- | --- | --- |
| HTML と画面のエラーの検知 | source to raw | HTTP 200 のまま返るエラー(`returnCode`、`errMessage`)も見て止める | run が失敗する |
| 形式の変化 | raw to bronze | 必要な列が無い、知らない時間帯がある。増えた列は警告だけ | run が失敗する |
| 件数(日ごと) | bronze to silver | 対象日が silver に届いている(`verify_dates_reached_silver`)。前日分は未公表のことがあるので、前々日までを必須にする | run が失敗する |
| 主キーの一意性 | silver to gold | 対象日 × エリアの重複が無い(`unique_key`) | gold は前の表のまま残り、run が失敗する |
| 必須列の NULL | silver to gold | 需要が空の日が無い | gold は前の表のまま残り、run が失敗する |
| 鮮度 | silver to gold | 最新の対象日が 5 日以内 | gold は前の表のまま残り、run が失敗する |
| 値の範囲 | silver to gold | 最大需要が 0〜100,000 MW、時間数が 1〜24、エリア名が 10 エリアのどれか | gold は前の表のまま残り、run が失敗する |
| 件数 | silver to gold | 0 行、または公開中の行数の 9 割未満なら書かない | gold は前の表のまま残り、run が失敗する |
| 鮮度 | source to raw | Worker の鮮度チェック(毎日 18:20 JST)。D-7〜D-1 と、その 1 日前の期間のどちらも raw に無い | Slack に通知 |

- **失敗の通知**: run が失敗すると、`notify-failure.yml` が Slack に知らせる。run が起動しなかった場合は、Worker の鮮度チェックが知らせる

## 6. 障害時の扱い

- **取り逃しの影響**: 失われない。次の run が直近 7 日分を取り直し、それより前も画面から取れる
- **リトライ方針**: source to raw だけが、HTTP の 1 リクエスト単位で再試行する(`docs/design/http-retry.md`)
- **復旧手順**:
  1. 範囲を取り直すとき: `supply-demand-pipeline.yml` を `workflow_dispatch` で起動し、`from_date` と `to_date` を指定する(1 回 31 日まで)。同じ範囲の `supply_demand_actuals` も取り直す

## 7. 既知のリスクと未決事項

- **7 日より前の訂正は拾えない**: 公表値は後から直されることがあるが、毎日取り直すのは直近 7 日だけ
- **2024-04 より前は取れない**: 画面が提供するのは 2024-04-01 から
- **画面の作りに頼っている**: 5 リクエストの手順と項目名は、予告なく変わりうる。変わると source to raw が止まる
- **利用条件**: 出典を書けば自由に利用できる。編集・加工したら、その旨も書く(2026-12-15 確認)。出典は「電力広域的運営推進機関 系統情報サービス」。silver は、縦持ちへの変換、型付け、10 エリア計の除外という加工をしている

## 8. 関連

- **設計書**: `docs/design/occto-area-demand-actuals.md`、`docs/design/supply-demand-scheduled-pipeline.md`、`docs/design/gold-dbt.md`
- **アーキテクチャ文書**: `docs/architecture/data_model.md` §3.3
