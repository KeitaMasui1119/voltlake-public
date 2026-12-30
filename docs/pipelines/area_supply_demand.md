# エリア需給実績(area_supply_demand)パイプライン

## 1. 概要

- **パイプライン名**: エリア需給実績(`eria_jukyu`) / `area_supply_demand`(オーケストレーターは `src/orchestration/pl_area_supply_demand.py`)
- **目的**: 各エリアの 30 分ごとのエリア需要と、電源別の供給力(原子力、火力、水力、太陽光、風力、揚水、蓄電池、連系線など)を、長期の時系列で蓄える。`supply_demand_actuals`(需要の実績だけ、1 時間)より情報が多い
- **データソース**: 各社が月別に公開する CSV `eria_jukyu_YYYYMM_NN.csv`(NN はエリア番号)。30 分値で、単位は MW 平均。月 約 1,440 行。会社の表は `src/pipeline/area_supply_demand/area_supply_demand_common.py`

  | area | NN | 取得元 | 開始月 |
  |---|---|---|---|
  | hokkaido | 01 | `https://www.hepco.co.jp/network/con_service/public_document/supply_demand_results/csv/eria_jukyu_{ym}_01.csv` | 2024-04 |
  | tohoku | 02 | `https://setsuden.nw.tohoku-epco.co.jp/common/demand/eria_jukyu_{ym}_02.csv`(公表が遅い。下の「取得する月」) | 2024-02 |
  | tokyo | 03 | `https://www.tepco.co.jp/forecast/html/images/eria_jukyu_{ym}_03.csv` | 2024-01 |
  | chubu | 04 | 当月 `https://powergrid.chuden.co.jp/denki_yoho_content_data/eria_jukyu_{ym}_04.csv`、過去月は年度別 ZIP `eria_jukyu_{年度}.zip` の中の同名ファイル | 2024-03 |
  | hokuriku | 05 | `https://www.rikuden.co.jp/nw/denki-yoho/csv/eria_jukyu_{ym}_05.csv` | 2024-03 |
  | kansai | 06 | `https://www.kansai-td.co.jp/interchange/denkiyoho/area-performance/eria_jukyu_{ym}_06.csv` | 2024-03 |
  | chugoku | 07 | `https://www.energia.co.jp/nw/jukyuu/sys/eria_jukyu_{ym}_07.csv` | 2024-02 |
  | shikoku | 08 | `https://www.yonden.co.jp/nw/supply_demand/csv/eria_jukyu_{ym}_08.csv` | 2024-03 |

  置き場は、OCCTO の「供給区域別の需給実績の公表」のリンク集と、各社のページで確かめた(2026-12-18)。九州は利用規約が
  プログラムによる取得を禁止しているので対象外。沖縄は国外からのアクセスを遮断しているので、Actions からは取れない
- **更新頻度**: 当月のファイルが日々伸びる。公表値は後から修正され、修正前の値は提供されない。修正データは翌月中に月次ファイルへ公表される
- **重要度**: 低。全社で過去分を取り直せる(JMA のような「最新のみ」ではない)ので、急がず確実さを優先する
- **稼働状況**: 8 社すべて `supply-demand-pipeline.yml` で毎日(05:40 JST 目安)。東北・北陸・中国・四国は 2026-12-18 に過去分を dev へ取り込み、同日に定期実行へ加えた
- **環境**: dev のみ(Cloudflare R2 の `jp-power-grid-dev`、カタログ `dlh_dev`)。prd は未構築
- **設計書**: `docs/design/area-supply-demand.md`

## 2. 処理フロー図

```mermaid
flowchart TB
  SRC["各社のサイト<br/>eria_jukyu_YYYYMM_NN.csv<br/>月別・30 分値"] -->|"scrape-area-supply-demand<br/>当月と前月を取得<br/>sha256 が同じならスキップ"| RAW["Raw<br/>raw/area_supply_demand/&lt;area&gt;/month=YYYYMM/"]
  RAW -->|"ingest-area-supply-demand-raw-to-bronze<br/>変わった行だけ append"| BRZ["Bronze<br/>bronze.area_supply_demand_&lt;area&gt;"]
  BRZ -->|"ingest-area-supply-demand-bronze-to-silver<br/>型付け → 最新の版 → 区間置換"| SLV["Silver<br/>silver.area_supply_demand_&lt;area&gt;"]
  SLV -->|"run-gold-orchestrator<br/>dbt で集計とテスト → 表全体を置換"| GLD["Gold<br/>gold.area_supply_demand_daily<br/>全社で 1 テーブル"]
  MAN["定期実行と手動起動"] -.-> SRC
```

`run-area-supply-demand-orchestrator --area <area>` が Raw から Silver までを 1 コマンドで流す。Gold の `gold.area_supply_demand_daily`(日 × エリア)は、ワークフローの別の段が dbt で作る(`docs/design/gold-dbt.md`)。

## 3. 各層の仕様

| 層 | 入力 | 出力 | 主キー / 粒度 | 冪等性の方針 | 実装(コマンド) |
| --- | --- | --- | --- | --- | --- |
| Raw | 各社の月別 CSV | `raw/area_supply_demand/<area>/month=<YYYYMM>/ingested_at=<UTC>/eria_jukyu_<YYYYMM>_<NN>.csv` と `metadata.json`。manifest は `raw/area_supply_demand/manifests/<area>/month=<YYYYMM>/latest.json` | area × 月ごとに 1 ファイル | manifest の sha256 が同じならスキップ。スナップショットの prefix の下の固定キーは書き換えない | `scrape-area-supply-demand --area <area>` |
| Bronze | Raw の CSV | `bronze.area_supply_demand_<area>`(全列 string。電源別の列は MW) | `target_date`(ISO)× `target_time`(`HH:MM`)。列名で読むので 20 列と 22 列の版を同じ列に揃え、無い列は null | 取り込む月の範囲で、既存の「キーごとの最新行」と突き合わせ、新規の行か値が違う行だけを `ingestion_time` 付きで追記する。同じ月を取り込み直しても 0 行 | `ingest-area-supply-demand-raw-to-bronze --area <area>` |
| Silver | Bronze | `silver.area_supply_demand_<area>`(型付き。`demand_mw`、`nuclear_mw`、… `total_mw`) | `target_date` × `slot_of_day`(0〜47 の 30 分スロット)。`delivery_datetime` はスロットの開始時刻(JST) | `ingestion_time` が最新の 1 行を採り、`target_date` の範囲を物理的に置き換える | `ingest-area-supply-demand-bronze-to-silver --area <area>` |
| Gold | Silver(全社) | `gold.area_supply_demand_daily`(需要、電源別の電力量、最大・最小需要、再エネ比率。MWh と MW) | `target_date` × `area_name` | 毎回、全期間を作り直し、表全体を 1 回のコミットで置き換える。テストに落ちたとき、0 行のとき、公開中の行数の 9 割を下回るときは書かず、前の表を残す | `run-gold-orchestrator --dataset area_supply_demand` |

- **コードは 1 実装、会社は設定**: 会社ごとの違い(URL、開始月、ZIP、さかのぼる月数)は `AREAS` の表にある。テーブルは会社ごと。スキーマ CSV も会社ごとに置くが、**全社のファイルが同一内容であること**をテストで守る
- **ファイルの違いを Bronze が吸収する**: 文字コード(UTF-8 BOM 付き → CP932 の順に試す)、全角括弧(関西は `火力（LNG）`)、日付と時刻の 0 埋め、2026 年に追加された 2 列(`火力出力制御量`、`バイオマス出力制御量`。会社ごとに追加の時期が違う)。位置ではなく列名で読む
- **中部の過去月**: 年度別 ZIP(4 月始まり)から該当ファイルを取り出し、**取り出した CSV を**他社と同じキーで保存する。ZIP は Raw に残さない。`metadata.json` の `source_url` に ZIP の URL と中のファイル名を書く
- **単位**: MW のまま持ち、列名に単位を入れる(`demand_mw`)。`supply_demand_actuals`(万kW)とは 10 倍違う
- **スキーマの正本**: `configuration/iceberg/schema/{bronze,silver,gold}/area_supply_demand/`
- **取り込みログ**: `metadata/raw_ingestion_log.parquet` に `area_supply_demand_<area>` として記録する。area × 月ごとに `is_latest` を 1 つにする。取り込み済みの印は、取り込みログの `bronze_status`。書き込みは条件付き書き込みの再試行ループを通る
- **実行の記録**: `metadata.pipeline_run_log` に `area_supply_demand_<area>` のステップが残り、`execution_id` で 1 回の実行をたどれる
- **カタログ**: SQLite のカタログ DB は git 管理外のローカル状態。手元から流す前に `restore-catalog --force`、流した後は `backup-catalog` が自動で走る(カタログを使うコマンドの成功後)

## 4. 起動と運用

- **起動方式**: `supply-demand-pipeline.yml` の定期実行と手動起動(手動起動では `areas` で会社を選べる)。ワークフローが取るのは「取得する月」だけで、それより前の月を取り直す入力は無い
- **実行例**(手元のトークンは読み取り専用なので、本番に対しては書けない):
  ```bash
  uv run python src/main.py scrape-area-supply-demand --area kansai
  uv run python src/main.py ingest-area-supply-demand-raw-to-bronze --area kansai
  uv run python src/main.py ingest-area-supply-demand-bronze-to-silver --area kansai
  ```
- **取得する月**: 毎回「当月」と「前月」を取る(前月は、翌月中の修正を拾うため)。東北だけは月の終わりから数週間たって公表する(2026-12-18 の最新は 2026-10)ので、3 か月前から当月までを取る(`lookback_months`)。過去分は `--from-month YYYYMM --to-month YYYYMM` で取り戻す。Silver の範囲は `--from-date` / `--to-date`
- **まだ公表されていない月**: サイトに無い月(404、中部は ZIP にも無い月)は、その run で見つかったどの月よりも新しければ「未公表」(`not_published`)とし、失敗にしない。見つかった月より古い月が無いとき(途中の抜け)と、どの月も見つからないとき(URL が変わった疑い)は、失敗にする
- **排他 / 同時実行**: ワークフローは `dlh-dev-catalog` の `concurrency` グループに入る。手元から流すときは、それが効かない。取り込みログは条件付き書き込みになったので、JMA の窓を避ける必要は無くなった。カタログに書くので、JEPX(13:20 / 21:20 JST)・OCCTO(16:40 JST)の前後 30 分と、power_usage(10:10 JST)の実行中は避ける
- **手動実行の前に**: cron の時刻どおりには始まらないので、`gh run list --status in_progress` と `--status queued` で動いている run が無いことを確かめる。カタログを書くので、先に `restore-catalog --force` を実行する
- **シークレット / 期限**: 定期実行は `R2_PRD_*`(GitHub の `production` environment)。手元の `AWS_*` は読み取り専用で、本番には書けない(`docs/secrets.md`)
- **確認方法**: Silver の行数が、月の日数 × 48 になる。同じ月をもう一度取り込むと、Raw はスキップされ、Bronze への追記は 0 行になる

## 5. 品質チェック

会社によっては、月末までの空の行が先にファイルに入っている(北海道で確認、2026-12-28)。件数だけではデータが届いたことが分からないので、値の入った最新日も見る。

| チェック | 内容 | 失敗したとき |
| --- | --- | --- |
| Silver の件数(`verify_silver_wrote_rows`) | 全日付の作り直しで 1 行以上書いている | `failed` ステップになり、終了コード 1 |
| 値の鮮度(`verify_silver_is_fresh`) | エリア需要の値が入った最新日が、今日(JST)から 3 日以内。北海道は 15 日(週 1 回ほど、月曜の朝の実行より後にまとめて更新されるため)、東北は 90 日(公表が 1 か月以上遅れるため)。当月を含まない過去分だけの取り込みでは見ない | `failed` ステップになり、終了コード 1 |
| HTML の検知(`reject_html_body`) | 取得した本文が HTML なら、何も保存せずに止める | そのステップが失敗し、終了コード 1 |
| 月ごとの失敗の隔離 | 取得に失敗した月は失敗として報告するが、他の月を止めない | コマンドは失敗で終わる |
| 未公表と抜けの区別 | 最新側の無い月は未公表として通し、途中の抜けと全滅は失敗にする | 抜けと全滅は、コマンドが失敗で終わる |
| 冪等性(テスト) | 同じ月を 2 回取り込むと、Raw はスキップされ、Bronze への追記は 0 行 | テストが落ちる |
| スキーマの同一性(テスト) | 全社のスキーマ CSV が同一 | テストが落ちる |
| 行数の確認(手動) | Silver が月の日数 × 48 行になる(2026-12-06 の初回取り込みで、4 社とも日ごとの欠けと重複が無いことを確認した) | 手で調べる |
| Gold のテスト(dbt、書く前に毎回) | `target_date` × `area_name` の重複が無い。最新の対象日が 5 日以内。需要が 1〜2,000,000 MWh、再エネ比率が 0〜5、スロット数が 1〜48。0 行でなく、公開中の行数の 9 割を下回らない | gold は前の表のまま残り、run が失敗する。1 社だけの遅れは警告だけで、ほかの社は公開する |
| Gold の OCCTO との照合(dbt、書く前に毎回) | 需要の 1 時間値を OCCTO のエリア別需要と比べ、ほかのエリアのほうが 2 倍以上近い日も、自分のエリアとの差が 10% を超える日も無い。24 時間そろった日だけを比べる(`stg_area_supply_demand_check`) | gold は前の表のまま残り、run が失敗する |
| Gold の計算(テスト) | 30 分の平均 MW から MWh への換算、電源の足し上げ、揚水と連系線の正負の分け方、空欄と 0 の区別(`tests/gold/test_area_supply_demand.py`) | テストが落ちる |

## 6. 障害時の扱い

- **取り逃しの影響**: 失われない。月別ファイルは過去分も取り直せる。ただし、公表値が後から修正されると、修正前の値はもう取れない。Bronze に追記された履歴が、修正前の値の唯一の記録になる
- **リトライ方針**: HTTP の 1 リクエスト単位で再試行する(`BaseHttpScraper`。タイムアウト、接続断、429 / 5xx を最大 3 回試行、待ちは 2 秒 → 4 秒)。その他の 4xx は再試行しない。ステップ単位の再試行は無く、再試行を使い切った失敗は、次の run を待つか手で再実行する(`docs/design/http-retry.md`、#154)
- **復旧手順**(手元のトークンは読み取り専用なので、本番で行うには、書き込めるトークンか、月を指定できるワークフローが別に要る):
  1. 月を取り直すとき: `scrape-area-supply-demand --area <area> --from-month <YYYYMM> --to-month <YYYYMM>`、続けて Bronze と Silver
  2. Silver だけを作り直すとき: `ingest-area-supply-demand-bronze-to-silver --area <area> --from-date <from> --to-date <to>`
  3. 手動で書き込む前: `restore-catalog --force`

## 7. 既知のリスクと未決事項

- **東北の公表が遅い**: 東北は 2026-12-18 時点で 202610 までしか無い。毎回 3 か月前から取り、まだ無い月は「未公表」として通す(失敗にしない)。途中の月が抜けたときと、どの月も見つからないときは失敗にする
- **範囲の限り**: 8 社(北海道・東北・東京・中部・北陸・関西・中国・四国)。東北・北陸・中国・四国は 2026-12-18 に追加し、実ファイルを今の解析で読めることを確かめた(行数は日数 × 48、値はすべて整数か空欄)。沖縄は国外からのアクセスを遮断しているので未対応。九州は利用規約がプログラムによる取得を禁止しているので対象外。2024 年より前は各社とも別の形式(年度別 CSV、Excel など)で、取り込まない
- **「系統の需給」(`grid_supply_demand`)は未調査** → #137
- **公表値の修正**: 直近 2 か月を毎回取り直し、変わった行だけを追記する。Silver は最新の値を採る。それより前の月の修正は拾えない
- **データの欠け**: 北海道の 2026-11-30 は、元ファイルの値がすべて null。2026-12 分は未公開で、最終日は途中まで(2026-12-06 時点)
- **列の追加**: 新しい列はスキーマ CSV に足し、`provision_table` が nullable の列として追加する。削除はしない(警告だけ)
- **利用条件**: 北海道・中部・関西・北陸・中国・四国とも、私的使用を超える複製・二次利用を認めていない(中部は派生物の作成も。東京は読めず、東北は利用条件のページが見つからず未確認、2026-12-17)。個人の分析に留め、データも、データから作った分析結果(JEPX 分析の段階3)も公開しない。テストの行は形式だけを写し、数値は作り替えてある。サイト側の URL や仕様は予告なく変わりうる
- **Iceberg の保守**: 置き換えで残る古い snapshot とデータファイルは、毎週日曜の `iceberg-maintenance.yml` が消す(bronze は 30 日、silver と gold は 7 日。`docs/design/iceberg-maintenance.md`)
- **prd は未構築** → #161

## 8. 関連

- **設計書**: `docs/design/area-supply-demand.md`
- **アーキテクチャ文書**: `docs/architecture/data_model.md` §3
- **Issue**: #137、#141、#156、#161
