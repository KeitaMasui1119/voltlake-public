# OCCTO ユニット別発電実績パイプライン

## 1. 概要

- **パイプライン名**: OCCTO ユニット別発電実績 / `pl_occto_unit_generation_actuals`
- **目的**: 電力広域的運営推進機関(OCCTO)が公開する、発電所のユニットごと・30 分ごとの発電実績(kWh)を長期の時系列で蓄え、電源種別や地域ごとの発電の動きを分析できるようにする
- **source**: OCCTO「発電情報公開システム」(`https://hatsuden-kokai.occto.or.jp/hks-web-public/`)。免責事項への同意、検索、CSV ダウンロードの順に取得し、1 日 1 ファイル(1 ファイル 471 行程度)を得る
- **到達 layer**: gold まで
- **更新頻度**: 前日分が、翌日の 15:30 JST ごろに公開される。公開済みの日のファイルは消えない。未公開の日は、200 で HTML を返す
- **重要度**: 低。公開済みの日のファイルは残るので、取り逃しても後から取り直せる。失うのは silver の鮮度だけ
- **稼働状況**: 稼働中(dev)。毎日、GitHub Actions の `schedule` で動く
- **環境**: dev のみ(Cloudflare R2 の `jp-power-grid-dev`、カタログ `dlh_dev`)。prd は未構築
- **設計書**: `docs/design/occto-scheduled-pipeline.md`、`docs/design/occto-unit-generation.md`、`docs/architecture/pl_jepx_spot_price_design.md`(orchestrator の作りは JEPX と同じ)

## 2. 処理フロー図

```mermaid
flowchart TB
  SRC["source<br/>OCCTO 発電情報公開システム<br/>1 日 1 ファイルの CSV"] -->|"source to raw<br/>HTML なら保存しない<br/>sha256 が同じならスキップ"| RAW["raw<br/>raw/occto/unit_generation/"]
  RAW -->|"raw to bronze<br/>utf-8-sig → 全列 string → append"| BRZ["bronze<br/>occto_unit_generation_actuals"]
  BRZ -->|"bronze to silver<br/>48 コマを UNPIVOT → 区間置換"| SLV["silver<br/>occto_unit_generation_actuals"]
  SLV -->|"silver to gold<br/>dbt で集計とテスト → 表全体を置換"| GLD["gold<br/>occto_unit_generation_daily<br/>occto_generation_by_fuel_daily"]
  SCH["trigger<br/>GitHub schedule 16:40 JST"] -.-> GHA["occto-pipeline.yml"]
  GHA -.-> ORC["orchestrator<br/>run-occto-orchestrator"]
  ORC -.->|"流す hop: source to raw 〜 bronze to silver"| SRC
  GHA -.->|"別ステップで silver to gold<br/>run-gold-orchestrator"| GLD
```

`run-occto-orchestrator` が source to raw から bronze to silver までの 3 つの hop を 1 コマンドで流す。日ごとに source to raw と raw to bronze を進め、bronze to silver は最後に 1 回だけ動かす。silver to gold は、ワークフローが別のステップとして `run-gold-orchestrator --dataset occto_unit_generation` を呼ぶ。

## 3. layer と hop の仕様

### 3.1 hop と layer の対応

| hop | 入力 | 出力 | 単独コマンド | orchestrator に含むか |
| --- | --- | --- | --- | --- |
| source to raw | source | raw | `scrape-occto` | はい |
| raw to bronze | raw | bronze | `ingest-occto-raw-to-bronze` | はい |
| bronze to silver | bronze | silver | `ingest-occto-bronze-to-silver` | はい |
| silver to gold | silver | gold | `run-gold-orchestrator --dataset occto_unit_generation` | いいえ(ワークフローの別ステップ) |

### 3.2 layer ごとにできるもの

**raw**(ファイル。共通の prefix: `raw/occto/unit_generation/`)

| 置き場所 | 中身 | 単位 |
| --- | --- | --- |
| `target_date=<日付>/ingested_at=<時刻>/ユニット別発電実績_<日付>.csv` | 取得した日別 CSV(UTF-8 BOM 付き) | 対象日 × 取得ごと(内容が変わったときだけ) |
| `target_date=<日付>/ingested_at=<時刻>/metadata.json` | 取得の記録 | 同上 |
| `manifests/target_date=<日付>/latest.json` | 最新のスナップショットの記録。変更の判定に使う | 対象日ごとに 1 つ(書き換える) |

**bronze**(全列 string、パーティションなし)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `bronze.occto_unit_generation_actuals` | ソースの行をそのまま。48 コマが横に並ぶ(`timeslot_00_30` …) | 発電所コード × ユニット名 × 対象日(改訂があれば複数行) |

**silver**(型付き、対象日の日単位でパーティション)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `silver.occto_unit_generation_actuals` | コマごとの発電量(kWh)。エリア、発電所名、発電方式・燃種も持つ | 発電所コード × ユニット名 × 対象日 × コマ(1 ユニット・1 日で 48 行) |

**gold**(dbt で作る。`docs/design/gold-dbt.md`)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `gold.occto_unit_generation_daily` | 発電電力量(MWh)、最大出力(MW)、発電したコマ数 | 発電所コード × ユニット名 × 対象日 |
| `gold.occto_generation_by_fuel_daily` | 上の表を足し上げた発電電力量とユニット数 | 対象日 × エリア × 発電方式・燃種 |

### 3.3 hop の処理と冪等性

| hop | 処理 | 冪等性の方針 |
| --- | --- | --- |
| source to raw | 免責事項への同意、検索、CSV ダウンロードの順に取得する。未公開の日(HTML が返る)は保存しない | 対象日ごとの manifest の sha256 が同じならスキップ。スナップショットの prefix の下の固定キーは書き換えない |
| raw to bronze | 全列 string で読み、Iceberg に append する | `source_data` 列で取り込み済みを判定し、同じスナップショットは取り込まない。取り込みログに未処理が無ければ `SKIPPED` |
| bronze to silver | 48 コマを UNPIVOT して縦持ちにし、型を付ける | 対象日の範囲を物理的に置き換える(`upsert` は使わない)。検証で落ちた行は書かず、件数をログに出す |
| silver to gold | 使い捨ての DuckDB ファイルに dbt で作り(kWh を日ごとの MWh と最大出力に集計し、燃種の名前をそろえる)、データのテストに通ってから Iceberg に書く | 毎回、全期間を作り直し、表全体を 1 回のコミットで置き換える。テストに落ちたとき、0 行のとき、公開中の行数の 9 割を下回るときは書かず、前の表を残す |

### 3.4 共通の記録

- **スキーマの正本**: `configuration/iceberg/schema/{bronze,silver}/occto_unit_generation_actuals/` と `configuration/iceberg/schema/gold/occto_unit_generation/`
- **日量(`daily_amount`)**: silver には入れない。48 コマの合計との突き合わせに使い、合わない行は警告を出すだけで落とさない
- **取り込みログ**: `metadata/raw_ingestion_log.parquet` に、どのファイルを取得し bronze に入れたかを記録する。書き込みは条件付き書き込みの再試行ループを通る
- **実行の記録**: `metadata.pipeline_run_log` に orchestrator の各ステップ(= hop)の結果が残り、`execution_id` で 1 回の実行をたどれる
- **カタログ**: SQLite のカタログ DB は git 管理外のローカル状態。Actions は実行の最初に `restore-catalog` で復元し、最後に `backup-catalog` で `metadata/catalog_backup/dlh_dev/` へ書き戻す

## 4. 起動と運用

- **trigger**: GitHub Actions の `schedule` だけ(Worker は使わない)。手動で取り直すときは `workflow_dispatch` を使う
- **orchestrator**: `run-occto-orchestrator`(source to raw から bronze to silver まで)
- **スケジュール**: 07:40 UTC(16:40 JST)。公開の 15:30 JST の後に置いている。`schedule` は数時間ずれることがあり、2026-11-29〜12-05 には、予定より約 3 時間早く、または 13 時間遅く始まった。7 日分を重ねて取るので、ずれても取りこぼさない
- **対象日**: 既定は直近 7 日分。最後の日は「公開済みの最新の日」で、15:30 JST より前に手動で起動した場合は、前日ではなく前々日になる。取得済みの日は source to raw でスキップされるので、追加の負荷は 1 回あたり CSV 数件のダウンロードだけ
- **排他 / 同時実行**: `concurrency` の group `dlh-dev-catalog` を、カタログを復元して書き戻す全ワークフローで共有している。JEPX(13:20 / 21:20 JST)と時刻をずらしてある
- **手動実行の前に**: 16:40 JST の前後 30 分は OCCTO のコマンドを手で実行しない。`gh run list --status in_progress` と `--status queued` で動いている run が無いことを確かめる。カタログを書くなら、先に `restore-catalog --force` を実行する
- **シークレット / 期限**: `R2_PRD_*`(GitHub の `production` environment。期限はリポジトリ変数 `R2_PRD_TOKEN_EXPIRES_ON`、`docs/secrets.md`)。ワークフロー末尾のステップが、期限の 2 週間前から run を失敗させて知らせる
- **確認方法**: `gh run list --workflow occto-pipeline.yml` で直近の run を見る。取り込めた日付は、実行ログの `Target dates: <from> .. <to>` と、各ステップの結果で分かる

ワークフローのステップ: R2 secrets の確認 → 対象日の決定 → `restore-catalog` → `run-occto-orchestrator --target-date <from> --to-date <to>` → `run-gold-orchestrator --dataset occto_unit_generation` → `backup-catalog`(gold と backup は、途中で失敗しても実行する)→ トークン期限の確認。

## 5. テストと品質チェック

### 5.1 コードのテスト(変更したときに動かす)

| 項目 | 対象の hop | 確かめること | テストの場所 |
| --- | --- | --- | --- |
| 変換ロジック | bronze to silver | 48 コマの展開と時刻(JST)の対応、日付の書式、桁区切り、NULL、改訂の最新行の採用 | `tests/pipeline/occto/test_bronze_to_silver_occto_unit_generation.py` |
| 冪等性 | source to raw 〜 bronze to silver | 同じファイルで 2 回流しても、bronze と silver の行数と中身が変わらない | `tests/e2e/test_occto_unit_generation_e2e.py` |
| 異常な入力 | source to raw | HTML(未公開の日)が返ったら保存しない | `tests/pipeline/occto/test_source_to_raw_occto.py` |
| 異常な入力 | raw to bronze | 読めないファイルなら run が失敗し、記録が残る | `tests/orchestration/test_occto_pipeline_orchestrator.py` |
| 異常な入力 | source to raw 〜 bronze to silver | 見出し行だけのファイルが混ざると、その日を名指しして run が失敗する。ほかの日は silver に書かれる | `tests/e2e/test_occto_unit_generation_e2e.py` |
| 異常な入力(列の不足) | raw to bronze | **テストなし**(未整備)。列が足りなければ例外で止まる実装になっている | なし |
| 通し(e2e) | source to raw 〜 bronze to silver | bronze のスキーマの列名で作った 2 日分の小さな CSV が、silver まで届く | `tests/e2e/test_occto_unit_generation_e2e.py` |
| 変換ロジック | silver to gold | 30 分ごとの kWh から日の MWh と最大 MW を出す。値の無いコマを 0 と数えない。燃種の空欄と未知の名前を分ける | `tests/gold/test_occto_unit_generation.py` |
| 通し(e2e) | silver to gold | silver の表を読み、gold に公開する。テストに落ちたときに前の表が残ることは、エリア別の需要(`occto_area_demand`)で確かめる | `tests/e2e/test_gold_e2e.py` |

### 5.2 データのチェック(実行のたびに動かす)

gold は、dbt のデータテスト(キーの重複、鮮度、値の範囲、エリアと燃種の対応)に通ったときだけ置き換える(`src/dbt/voltlake/models/marts/occto_unit_generation/_occto_unit_generation.yml`)。

| 項目 | 対象の hop | 内容(実装) | 失敗したとき |
| --- | --- | --- | --- |
| 件数 | bronze to silver | 対象の行が 0、全行が検証で落ちた、のどちらかなら失敗(`verify_silver_row_counts`)。対象日の範囲(既定は 7 日分)の合計で見る | run が失敗する |
| 件数(日ごと) | bronze to silver | この run で取得した日のうち、silver に 1 行も届かなかった日があれば失敗。ほかの日は書き込む(`run_bronze_to_silver_step` の `required_dates`)。1 日の中の一部のユニットだけの欠けは見つからない | run が失敗する |
| 件数 | bronze to silver | 書き込んだ行数が、検証を通った行数 × 48 と一致する。UNPIVOT は空きのコマも 1 行にするので、倍率が厳密に決まる | run が失敗する |
| 主キーの一意性 | bronze to silver | 書き込む前にキー重複を調べ、あれば書かない(`ensure_unique_keys`) | run が失敗する |
| 必須列の NULL | bronze to silver | 対象日か発電所コードが NULL、または 48 コマがすべて NULL なら、その行を落とす | warn のみ(全行が落ちたときだけ失敗) |
| 鮮度 | source to raw | Worker の鮮度チェック(毎日 18:20 JST)。D-1 と D-2 の manifest が無い。silver の鮮度は調べていない | Slack に通知 |
| 未公開日の検知 | source to raw | 取得した本文が HTML なら、保存せずに止める(`reject_html_body`) | run が失敗する |
| 負の発電量 | bronze to silver | 負の値があれば、その行を落とす | warn のみ(全行が落ちたときだけ失敗) |
| 日量との一致 | bronze to silver | 48 コマの合計が `daily_amount` と一致する。合わない行も書き込む | warn のみ |
| 主キーの一意性 | silver to gold | 対象日 × 発電所コード × ユニット名(燃種別の表は、対象日 × エリア × 燃種) の重複が無い(`unique_key`) | gold は前の表のまま残り、run が失敗する |
| 鮮度 | silver to gold | 最新の対象日が 5 日以内 | gold は前の表のまま残り、run が失敗する |
| 名前の対応 | silver to gold | エリア名が対応表(dbt の seed)にある。燃種の新しい名前は warn のみ | gold は前の表のまま残り、run が失敗する |
| 値の範囲 | silver to gold | 1 ユニットの最大出力が 0〜3,000 MW、コマ数が 0〜48 | gold は前の表のまま残り、run が失敗する |
| 件数 | silver to gold | 0 行、または公開中の行数の 9 割未満なら書かない | gold は前の表のまま残り、run が失敗する |

- **失敗の通知**: run が失敗すると、`notify-failure.yml` が Slack に知らせる。run が起動しなかった場合は、Worker の鮮度チェックが知らせる

## 6. 障害時の扱い

- **取り逃しの影響**: 失われない。公開済みの日のファイルは残り、次の run が直近 7 日分を取り直す。止まっている間は、silver が古くなるだけ
- **公開が遅れた日**: 最後の日(前日分)が 16:40 にまだ未公開だと、その run は失敗する。それより前の日は bronze まで進むが、silver は最後に 1 回だけ作るので、その回は更新されない。翌日の run がその日を取り、7 日分の silver を作り直す。未公開の日を黙って飛ばす処理は入れていない(公開の遅れに気づけなくなるため)
- **リトライ方針**: source to raw だけが、HTTP の 1 リクエスト単位で再試行する(`BaseHttpScraper`。タイムアウト、接続断、429 / 5xx を最大 3 回試行、待ちは 2 秒 → 4 秒)。その他の 4xx は再試行しない。hop 単位の再試行は無く、再試行を使い切った失敗は、次の run を待つか手で再実行する(`docs/design/http-retry.md`、#154)
- **復旧手順**:
  1. 範囲を source to raw から取り直すとき: Actions の `occto-pipeline.yml` を `workflow_dispatch` で起動し、`from_date` と `to_date`(YYYY-MM-DD)を指定する。手元のトークンは読み取り専用なので、本番は Actions から流す
  2. bronze to silver だけをやり直すとき: `ingest-occto-bronze-to-silver --from-date <from> --to-date <to>`。`--to-date` だけの指定は使用エラーになる(黙って別の範囲を処理しないため)
  3. `restore-catalog` が「ストレージより古い」で止まったとき: `verify-catalog --repair` を手で実行する
  4. 手動で書き込む前: `restore-catalog --force`

## 7. 既知のリスクと未決事項

- WSL と CI の両方がカタログ DB を書く。同じ時間帯に手動実行すると衝突する。実行前の復元と、実行後の書き戻しで防いでいるが、手動実行を避ける時間帯の運用に頼っている
- silver に検証で落ちた行を隔離する仕組みは無く、落ちた行の件数がログに出るだけ。内容を後から調べることはできない
- silver を日単位のパーティションで区間置換するため、古い snapshot のデータファイルが残る。毎週日曜の `iceberg-maintenance.yml` が、期限を過ぎた snapshot(bronze は 30 日、silver は 7 日)と、使われなくなったデータファイルを消す(`docs/design/iceberg-maintenance.md`)
- 過去分の一括取得は、定期実行の設計では範囲外としている。必要なときは `workflow_dispatch` の日付入力か、手元から実行する
- prd は未構築。prd に上げるときは、raw のスナップショットを R2 の Bucket Lock で守る予定で、固定キーを書き換えない設計にしている → #161

## 8. 関連

- **設計書**: `docs/design/occto-scheduled-pipeline.md`、`docs/design/occto-unit-generation.md`
- **アーキテクチャ文書**: `docs/architecture/pl_jepx_spot_price_design.md`、`docs/architecture/replay_strategy.md`
- **Issue**: #161
