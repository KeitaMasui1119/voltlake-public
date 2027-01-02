# HJKS 停止情報パイプライン

## 1. 概要

- **パイプライン名**: 発電情報公開システム(HJKS)の停止情報とユニット一覧 / `hjks_outages`・`hjks_units`(orchestrator は `src/orchestration/pl_hjks.py`)
- **目的**: 発電所のユニットごとの停止と出力低下を、公表が書き換わった履歴も含めて蓄える。どの電源がいつ、どれだけ止まっていたかを、JEPX の価格や需給と同じ日・エリアの軸で見るために使う
- **source**: HJKS(`https://hjks.jepx.or.jp/hjks/`)。ログインは要らない。一覧は 2 つある
  - 停止情報(`/hjks/outages`): **全期間が 1 本の CSV**。約 6 万行、CP932。検索条件は CSV に効かないので、毎回全体を取る
  - ユニット一覧(`/hjks/unit`): 稼働中のユニットだけの CSV(523 行、2026-12-12)。認可出力と、稼働の開始日・終了日を持つ
- **到達 layer**: gold まで
- **更新頻度**: 日中に随時。15〜16 時台が最も多い。1 日に 5〜178 行が更新される(2026-12-12 の調査)
- **重要度**: 中。CSV は全期間を含むので、取り逃しても次の取得で今の内容には追い付く。ただし公表元は行をその場で書き換えるため、**取得と取得の間に書き換えられた版は戻らない**
- **稼働状況**: 稼働中(dev)。毎日、GitHub Actions の `schedule` で動く
- **環境**: dev のみ(Cloudflare R2 の `jp-power-grid-dev`、カタログ `dlh_basin`)。prd は未構築
- **設計書**: `docs/design/hjks-outages.md`、`docs/design/gold-dbt.md`(gold)

## 2. 処理フロー図

```mermaid
flowchart TB
  SRC["source<br/>HJKS 停止情報 / ユニット一覧<br/>それぞれ 1 本の CSV"] -->|"source to raw<br/>gzip で保存<br/>sha256 が同じならスキップ"| RAW["raw<br/>raw/hjks/outages/<br/>raw/hjks/units/"]
  RAW -->|"raw to bronze<br/>まだ無い内容の行だけ append"| BRZ["bronze<br/>hjks_outages<br/>hjks_units"]
  BRZ -->|"bronze to silver<br/>型付けと版の番号 → 全体を置換"| SLV["silver<br/>hjks_outages<br/>hjks_units"]
  SLV -->|"silver to gold<br/>dbt で日に開いて集計、テスト → 表全体を置換"| GLD["gold<br/>hjks_outage_daily"]
  SCH["trigger<br/>GitHub schedule 23:40 JST"] -.-> GHA["hjks-pipeline.yml"]
  GHA -.-> ORC["orchestrator<br/>run-hjks-orchestrator<br/>停止情報、1 分後にユニット一覧"]
  ORC -.->|"流す hop: source to raw 〜 bronze to silver"| SRC
  GHA -.->|"別ステップで silver to gold<br/>run-gold-orchestrator"| GLD
```

`run-hjks-orchestrator --list <outages|units>` が、1 つの一覧について 3 つの hop を 1 コマンドで流す。2 つの一覧は別の実行として記録する。silver to gold は、ワークフローが別のステップとして `run-gold-orchestrator --dataset hjks_outages` を呼ぶ。

## 3. layer と hop の仕様

### 3.1 hop と layer の対応

| hop | 入力 | 出力 | 単独コマンド | orchestrator に含むか |
| --- | --- | --- | --- | --- |
| source to raw | source | raw | `scrape-hjks-outages`、`scrape-hjks-units` | はい |
| raw to bronze | raw | bronze | `ingest-hjks-outages-raw-to-bronze`、`ingest-hjks-units-raw-to-bronze` | はい |
| bronze to silver | bronze(停止情報は、最新の raw も読む) | silver | `ingest-hjks-outages-bronze-to-silver`、`ingest-hjks-units-bronze-to-silver` | はい |
| silver to gold | silver(停止情報、ユニット一覧、OCCTO ユニット別発電実績) | gold | `run-gold-orchestrator --dataset hjks_outages` | いいえ(ワークフローの別ステップ) |

### 3.2 layer ごとにできるもの

**raw**(ファイル。共通の prefix: `raw/hjks/`)

| 置き場所 | 中身 | 単位 |
| --- | --- | --- |
| `outages/ingested_at=<時刻>/hjks_outages_<JST日付>.csv.gz` | 停止情報の CSV 全体(gzip) | 取得ごと(内容が変わったときだけ) |
| `units/ingested_at=<時刻>/…csv.gz` | ユニット一覧の CSV 全体(gzip) | 同上 |
| `<一覧>/ingested_at=<時刻>/metadata.json` | 取得の記録 | 同上 |
| `manifests/<一覧>/latest.json` | 最新のスナップショットの記録。変更の判定に使う | 一覧ごとに 1 つ(書き換える) |

**bronze**(全列 string、パーティションなし)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `bronze.hjks_outages` | 停止情報の行をそのまま。行の内容のハッシュ(`row_hash`)を足す | 内容の違う行ごと |
| `bronze.hjks_units` | ユニット一覧の行をそのまま | 同上 |

**silver**(型付き、パーティションなし)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `silver.hjks_outages` | 取得できたすべての版。版の番号(`version_no`)、最新の版か(`is_latest_version`)、最新の CSV に今も載っているか(`is_in_latest_snapshot`)を持つ | 発電所コード × 発電所名 × ユニット名 × 停止日時 × 最終更新日時 × 行のハッシュ |
| `silver.hjks_units` | 取得できたユニット一覧のすべての版 | 発電所コード × 発電所名 × ユニット名 × 最終更新日時 × 行のハッシュ |

**gold**(dbt で作る。パーティションなし)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `gold.hjks_outage_daily` | 止まっている出力(MW)。計画停止、計画外停止、出力低下の内訳と、止まっているユニット数。2016-04-01 から、実行日の 1 年先まで | 対象日 × エリア × 燃種 |

`outage_mw` はその日に一部でも止まっていた分(上限)、`full_day_outage_mw` は終日止まっていたと読める分(下限)。停止の無い組み合わせには行が無い。

### 3.3 hop の処理と冪等性

| hop | 処理 | 冪等性の方針 |
| --- | --- | --- |
| source to raw | ページを開いて CSRF トークンを読み、CSV を POST で取る。見出しと各行が読めることを確かめてから保存する | manifest の sha256 が同じならスキップ。スナップショットの prefix の下の固定キーは書き換えない |
| raw to bronze | 未処理のスナップショットを古い順に読む | `row_hash` が bronze に無い行だけを追記する。過去の行は変えない、消さない |
| bronze to silver | 型を付け、停止ごとに版の番号を振る。日時は JST から UTC の timestamptz にする | **毎回、表全体を置き換える**(新しい版が来ると、古い行の印が変わるため) |
| silver to gold | 停止を日に開き、1 ユニットを 1 日 1 回だけ数えて足す。使い捨ての DuckDB ファイルに dbt で作り、データのテストに通ってから Iceberg に書く | 毎回、全期間を作り直し、表全体を 1 回のコミットで置き換える。テストに落ちたとき、0 行のとき、公開中の行数の 9 割を下回るときは書かず、前の表を残す |

gold の数え方で、決めごとになっている点(理由は `docs/design/gold-dbt.md`):

- 最新の一覧に今も載っている行だけを使う。取り下げられた行は使わない
- 復旧予定日の無い停止は、期間の最後か、ユニットの運転終了日まで続くとみなす
- ユニット一覧に一度も載っていないユニットの、復旧予定日の無い停止は、OCCTO の発電実績に最後に載った日まで続くとみなす。発電実績にも載っていないユニットは除く。そのぶん、2024-03-25 より前の停止は少なめに出る

### 3.4 共通の記録

- **スキーマの正本**: `configuration/iceberg/schema/{bronze,silver}/hjks_outages/`、`…/hjks_units/`、gold は `configuration/iceberg/schema/gold/hjks_outages/`
- **取り込みログ**: `metadata/raw_ingestion_log.parquet` に `hjks_outages` と `hjks_units` として記録する。silver は、取り込み済みで最も新しいスナップショットをこのログから選ぶ
- **実行の記録**: `metadata.pipeline_run_log` に、一覧ごとの各ステップと gold のステップが残る。`execution_id` で 1 回の実行をたどれる

## 4. 起動と運用

- **trigger**: `hjks-pipeline.yml` の `schedule` だけ(Worker は使わない)。`workflow_dispatch` でも同じ処理を流せる(入力は無い)
- **orchestrator**: `run-hjks-orchestrator --list outages` と `--list units`(source to raw から bronze to silver まで)
- **スケジュール**: 14:40 UTC(23:40 JST)。更新が日中に集中するので、夜に 1 回取る。`schedule` は数時間遅れることがある
- **排他 / 同時実行**: カタログを書く全ワークフローと、`concurrency` の group `dlh-dev-catalog`(名前は切り替え前のカタログのまま)を共有する
- **連続で取らない**: 約 25 秒後の 2 回目の取得が 403 になった。2 つの一覧の間は 1 分あけ、1 回の run では各 1 回だけ取る
- **手動実行の前に**: `gh run list --status in_progress` と `--status queued` で、動いている run が無いことを確かめる。手元のトークンは読み取り専用なので、本番は Actions から流す
- **シークレット / 期限**: `R2_PRD_*`(GitHub の `production` environment。期限はリポジトリ変数 `R2_PRD_TOKEN_EXPIRES_ON`、`docs/secrets.md`)。取得には認証が要らない
- **確認方法**: `gh run list --workflow hjks-pipeline.yml` で直近の run を見る。ファイルが変わらなかった日は、source to raw と raw to bronze が `skipped` になる

## 5. テストと品質チェック

### 5.1 コードのテスト(変更したときに動かす)

| 項目 | 対象の hop | 確かめること | テストの場所 |
| --- | --- | --- | --- |
| 変換ロジック | raw to bronze | 全列を文字列で読む。引用符の中の改行、同じ内容の行のまとめ、ハッシュの決め方 | `tests/pipeline/hjks/test_hjks_common.py` |
| 変換ロジック | bronze to silver | 型と日時、版の番号、同じ発電所コードの別の発電所、最新の CSV から消えた行の印 | `tests/pipeline/hjks/test_bronze_to_silver_hjks_outages.py`、`test_bronze_to_silver_hjks_units.py` |
| 変換ロジック | silver to gold | 日の境目(JST)、1 日 1 ユニット 1 回の数え方、復旧予定日の無い停止の終わり、廃止されたユニット | `tests/gold/test_hjks_outages.py` |
| 冪等性 | source to raw、raw to bronze | 同じファイルなら保存しない。bronze にある行は追記しない | `tests/pipeline/hjks/test_source_to_raw_hjks_outages.py`、`test_raw_to_bronze_hjks_outages.py` |
| 異常な入力 | source to raw | HTML の応答、見出しの変化、ページの作りの変化で止まる。403 は再試行しない | `tests/pipeline/hjks/test_source_to_raw_hjks_outages.py` |
| 異常な入力 | bronze to silver | 未知のエリア名、読めない値、キーの欠けで止まる | `tests/pipeline/hjks/test_bronze_to_silver_hjks_outages.py` |
| 通し(e2e) | source to raw 〜 bronze to silver | 2 つの一覧が、ダウンロードから silver まで届く。同じファイルなら保存も追記もしない。値の変わったユニットは新しい版になる | `tests/e2e/test_hjks_pipeline_e2e.py` |
| 通し(e2e) | raw to bronze 〜 bronze to silver | CSV から消えた行が silver に残り、印が付く | `tests/e2e/test_hjks_outages_e2e.py` |
| 通し(e2e) | silver to gold | silver の表を読み、gold に公開する。テストに落ちたときに前の表が残ることは、エリア別の需要(`occto_area_demand`)で確かめる | `tests/e2e/test_gold_e2e.py` |

### 5.2 データのチェック(実行のたびに動かす)

| 項目 | 対象の hop | 内容(実装) | 失敗したとき |
| --- | --- | --- | --- |
| HTML と形式の検知 | source to raw | 本文が HTML、見出しが違う、列の数が違う行がある、のどれかなら保存しない | run が失敗する |
| 件数 | bronze to silver | 1 行以上書いている(`verify_silver_wrote_rows`) | run が失敗する |
| 必須列の NULL | bronze to silver | キーの列(発電所コードなど)が空の行がある | run が失敗する |
| 名前の対応 | bronze to silver | 対応表に無いエリア名、「復旧見通し」の想定外の値がある | run が失敗する |
| 最新の CSV との整合 | bronze to silver | 最新の CSV に、bronze に無い行がある。取り込み済みのスナップショットが無い | run が失敗する(silver は前のまま) |
| 主キーの一意性 | silver to gold | 対象日 × エリア × 燃種の重複が無い(`unique_key`) | gold は前の表のまま残り、run が失敗する |
| 鮮度 | silver to gold | 停止情報の最終更新日時が 5 日以内。gold の対象日は 1 年先まであるので、元の更新日時で見る | gold は前の表のまま残り、run が失敗する |
| 値の範囲 | silver to gold | 停止出力が 0〜60,000 MW。燃種の新しい名前は warn のみ | gold は前の表のまま残り、run が失敗する |
| 件数 | silver to gold | 0 行、または公開中の行数の 9 割未満なら書かない | gold は前の表のまま残り、run が失敗する |
| 鮮度 | source to raw | Worker の鮮度チェック(毎日 18:20 JST)。停止情報の manifest が 72 時間より古い。ユニット一覧は調べていない | Slack に通知 |

- **失敗の通知**: run が失敗すると、`notify-failure.yml` が Slack に知らせる。run が起動しなかった場合は、Worker の鮮度チェックが知らせる

## 6. 障害時の扱い

- **取り逃しの影響**: 今の内容は次の取得で追い付く。その間に書き換えられた版は失われる
- **リトライ方針**: 60 秒以上待ち、Cookie を消してページから取り直す。タイムアウト、接続断、5xx、429 は 2 回まで。403 は断られているので再試行しない
- **復旧手順**:
  1. run が失敗したとき: 原因を見てから、`hjks-pipeline.yml` を `workflow_dispatch` で 1 回だけ起動する。未処理のスナップショットは、次の run が古い順に取り込む
  2. silver と gold は毎回全体を作り直すので、上流が直れば、次の run で直る

## 7. 既知のリスクと未決事項

- **版の履歴には始まりがある**: 残せるのは 2026-12-12 以降に取得した CSV に載っていた版だけ。「その日に何が公表されていたか」を再現できるのも、それ以降の取得時点だけ
- **開始日時が書き換えられると別の停止になる**: 古い行は最新の版のまま残るので、今も公表されているかは `is_in_latest_snapshot` で見分ける
- **年が 9999 の日付**: 公表のまま持つ。意味(未定など)の解釈は gold か分析で行う
- **TLS**: サーバーが古い方式だけを受け付けるため、このホストだけに緩めた設定を使う。ほかのサイトには及ばない
- **利用条件**: 出所を明示すれば利用できる(`https://www.jepx.jp/disclaimer/`、2026-12-12 確認)。内容は予告なく変更・削除されることがある

## 8. 関連

- **設計書**: `docs/design/hjks-outages.md`、`docs/design/gold-dbt.md`
- **アーキテクチャ文書**: `docs/architecture/layers.md`
- **分析**: `docs/analysis/jepx/`(停止が価格を動かすか)
