# JEPX スポット市場価格パイプライン

## 1. 概要

- **パイプライン名**: JEPX スポット市場価格 / `pl_jepx_spot_price`
- **目的**: 日本卸電力取引所（JEPX）のスポット市場について、エリア別の約定価格とシステムプライス、約定量を長期の時系列で蓄え、価格の分断やエリア間の差、日内カーブを分析できるようにする。取引のためではなく、電力市場の理解と学習、ポートフォリオが目的
- **source**: `https://www.jepx.jp/_download.php` に POST して取る年度ファイル `spot_summary_<年度>.csv`（CP932 の CSV、年度は 4 月始まり）
- **到達 layer**: gold まで
- **更新頻度**: JEPX は年度ファイルを毎回まるごと再公開する。公開時刻はリポジトリ内に記載が無く、本パイプラインは 1 日 2 回（13:20 / 21:20 JST）取りに行く
- **重要度**: 低〜中。年度ファイルが毎回まるごと再公開されるので、取り逃しても失われない。失うのは silver / gold の鮮度だけ
- **稼働状況**: 稼働中（dev）。Worker から起動し、GitHub の `schedule` を予備にしている
- **環境**: dev のみ（Cloudflare R2 の `jp-power-grid-dev`、カタログ `dlh_dev`）。prd は未構築
- **設計書**: `docs/architecture/pl_jepx_spot_price_design.md`、`docs/design/jepx-scheduled-pipeline.md`、`docs/design/jepx-dispatch-worker.md`、`docs/design/jepx-gold-quality-checks.md`

## 2. 処理フロー図

```mermaid
flowchart TB
  SRC["source<br/>JEPX _download.php<br/>spot_summary_FY.csv"] -->|"source to raw<br/>sha256 が同じならスキップ"| RAW["raw<br/>raw/jepx/spot_price/"]
  RAW -->|"raw to bronze<br/>cp932 → Polars → append"| BRZ["bronze<br/>jepx_spot_price"]
  BRZ -->|"bronze to silver<br/>DuckDB → 区間置換"| SLV["silver<br/>jepx_spot_price_base / _block / _area"]
  SLV -->|"silver to gold<br/>DuckDB 集計 → 区間置換"| GLD["gold<br/>jepx_spot_price_daily / _period_profile /<br/>_area_spread / _monthly / _events"]
  WRK["trigger<br/>Cloudflare Worker cron<br/>13:20 / 21:20 JST"] -.->|workflow_dispatch| GHA["jepx-pipeline.yml"]
  SCH["trigger(予備)<br/>GitHub schedule 21:20 JST"] -.-> GHA
  GHA -.-> ORC["orchestrator<br/>run-jepx-orchestrator"]
  ORC -.->|"流す hop: source to raw 〜 bronze to silver"| SRC
  GHA -.->|"別ステップで silver to gold と品質チェック"| GLD
```

`run-jepx-orchestrator` が source to raw から bronze to silver までの 3 つの hop を 1 コマンドで流す。silver to gold と品質チェックは、ワークフローが別のステップとして呼ぶ（`--run-gold-step` を付けると、silver と同じ会計年度の範囲で gold も作り直すが、定期実行では使っていない。→ #148）。

## 3. layer と hop の仕様

### 3.1 hop と layer の対応

| hop | 入力 | 出力 | 単独コマンド | orchestrator に含むか |
| --- | --- | --- | --- | --- |
| source to raw | source | raw | `scrape-jepx` | はい |
| raw to bronze | raw | bronze | `ingest-jepx-raw-to-bronze` | はい |
| bronze to silver | bronze | silver | `ingest-jepx-bronze-to-silver` | はい |
| silver to gold | silver（base と area） | gold | `ingest-jepx-silver-to-gold` | いいえ（ワークフローの別ステップ） |

### 3.2 layer ごとにできるもの

**raw**（ファイル。共通の prefix: `raw/jepx/spot_price/`）

| 置き場所 | 中身 | 単位 |
| --- | --- | --- |
| `year=<年度>/ingested_at=<時刻>/spot.csv.gz` | 取得した年度ファイル（CP932 の CSV を gzip） | 取得ごと（内容が変わったときだけ） |
| `year=<年度>/ingested_at=<時刻>/metadata.json` | 取得元の URL、取得時刻、sha256、サイズなど | 同上 |
| `manifests/year=<年度>/latest.json` | 最新のスナップショットの記録。変更の判定に使う | 年度ごとに 1 つ（書き換える） |

**bronze**（全列 string、パーティションなし）

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `bronze.jepx_spot_price` | ソースの行をそのまま。訂正された行は新しい行として残る | 受渡日 × コマ（訂正があれば複数行） |

**silver**（型付き、受渡日の年でパーティション）

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `silver.jepx_spot_price_base` | 売り・買い入札量、約定総量、システムプライス | 受渡日 × コマ |
| `silver.jepx_spot_price_block` | ブロックの入札量と約定量 | 受渡日 × コマ |
| `silver.jepx_spot_price_area` | エリアプライス | 受渡日 × コマ × エリア |

**gold**（集計済み。`_area_spread` だけ受渡日の年でパーティション、ほかはパーティションなし）

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| `gold.jepx_spot_price_daily` | 日別の価格統計、分断・スパイク・下限張り付きのコマ数 | 受渡日 × エリア |
| `gold.jepx_spot_price_monthly` | 月別の価格統計（silver のコマから直接集計） | 対象月 × エリア |
| `gold.jepx_spot_price_period_profile` | コマごとの平均的な価格（日内カーブ） | 対象月 × エリア × 曜日区分 × コマ |
| `gold.jepx_spot_price_area_spread` | エリアプライスとシステムプライスの差、分断フラグ（集約なし） | 受渡日 × コマ × エリア |
| `gold.jepx_spot_price_events` | 連続したスパイク / 下限張り付きのコマの塊（受渡日をまたがない） | 受渡日 × エリア × 種別 × 開始コマ |

行数の実測（2026-11、FY2005〜FY2026）: silver の base / block は各 374,400 行、area は 3,364,896 行。gold の daily は 70,102 行、period_profile は 221,856 行、area_spread は 3,364,896 行。

### 3.3 hop の処理と冪等性

| hop | 処理 | 冪等性の方針 |
| --- | --- | --- |
| source to raw | 年度ファイルを POST で取得し、gzip で保存する | 内容の sha256 が保存済みと同じならスキップ |
| raw to bronze | CP932 をデコードし、Polars で読んで Iceberg に append する | 年度の累積ファイルなので、bronze に無い行（新しい `delivery_date × time_code`）と、最新行から値が変わった行だけを append する（`common/revision_diff.py`）。`source_data` が既にあるスナップショットは読まずに飛ばす（`--allow-duplicate-source` でこの近道だけ外せるが、行の比較は常に行うので重複は入らない） |
| bronze to silver | DuckDB で最新行を採り、型を付けて 3 テーブルに分ける | 会計年度の窓を物理的に置き換える。キー重複は書き込み前に検査し、違反があればどのテーブルも書かない |
| silver to gold | DuckDB で集計する | 区間置換。`_events` は窓にイベントが無くても、窓の古い行を消す。daily・profile・monthly・events はパーティション無しで全件を書き直す |

### 3.4 共通の記録

- **スキーマの正本**: `configuration/iceberg/schema/{bronze,silver,gold}/jepx_spot_price/`
- **取り込みログ**: `metadata/raw_ingestion_log.parquet` に、どのスナップショットを取得し、bronze に入れたかを記録する。書き込みは条件付き書き込みの再試行ループを通る
- **実行の記録**: `metadata.pipeline_run_log` に orchestrator の各ステップ(= hop)の結果が残り、`execution_id` で 1 回の実行をたどれる
- **カタログ**: SQLite のカタログ DB は git 管理外のローカル状態。Actions は実行の最初に `restore-catalog` で復元し、最後に `backup-catalog` で `metadata/catalog_backup/dlh_dev/` へ書き戻す

## 4. 起動と運用

- **trigger**: Cloudflare Worker `voltlake-jma-dispatch`（`infra/cloudflare/jma-dispatch/`）の cron が `workflow_dispatch` で `jepx-pipeline.yml` を起動する。GitHub の `schedule` は、Worker やトークンが止まったときの予備で、直近 12 時間に `workflow_dispatch` の成功が無いときだけ本体を流す
- **orchestrator**: `run-jepx-orchestrator`（source to raw から bronze to silver まで）
- **スケジュール**: 04:20 / 12:20 UTC（13:20 / 21:20 JST）。1 回約 6 分。GitHub の `schedule` は 2026-11 に 1 日 1 回、22〜160 分遅れて動いていたため、Worker から起動している。`schedule` は 21:20 JST の 1 本だけを予備に残している(#204)
- **排他 / 同時実行**: `concurrency` の group `dlh-dev-catalog` を、カタログを復元して書き戻す全ワークフローで共有している。GitHub は group ごとに待機中の run を 1 つしか持たないので、新しいワークフローはスケジュールをずらす
- **手動実行の前に**: 13:20 / 21:20 JST の前後 30 分は JEPX のコマンドを手で実行しない。`gh run list --status in_progress` と `--status queued` で動いている run が無いことを確かめる。カタログを書くなら、先に `restore-catalog --force` を実行する
- **シークレット / 期限**: `R2_PRD_*`（GitHub の `production` environment。期限はリポジトリ変数 `R2_PRD_TOKEN_EXPIRES_ON`、`docs/secrets.md`）。ワークフロー末尾のステップが、期限の 2 週間前から run を失敗させて知らせる。Worker が GitHub を呼ぶトークンの期限は `infra/cloudflare/jma-dispatch/README.md` で管理する
- **Worker の変更**: `infra/cloudflare/jma-dispatch/` の変更(`.md` を除く)が main に入ると、`deploy-worker.yml` がテストしてからデプロイする。Worker の secret の登録(`wrangler secret put`)だけは手作業
- **確認方法**: `gh run list --workflow jepx-pipeline.yml` で直近の run を見る。gold の鮮度と整合性は `uv run python src/main.py check-jepx-gold`（読み取りのみ）

ワークフローのステップ: R2 secrets の確認 → `restore-catalog` → `run-jepx-orchestrator` → `ingest-jepx-silver-to-gold` → `check-jepx-gold` → `backup-catalog`（途中で失敗しても実行する）→ トークン期限の確認。

## 5. テストと品質チェック

### 5.1 コードのテスト(変更したときに動かす)

| 項目 | 対象の hop | 確かめること | テストの場所 |
| --- | --- | --- | --- |
| 変換ロジック | bronze to silver | コマと時刻(JST)の対応、桁区切り、小数の精度、9 エリアへの展開、最新行の採用、年度の境目 | `tests/pipeline/jepx/test_bronze_to_silver_jepx_spot_price.py` |
| 変換ロジック | silver to gold | 日別・月別の統計、分断とスパイクの件数、曜日区分、イベントの切り方 | `tests/pipeline/jepx/test_silver_to_gold_jepx_spot_price.py`、`test_jepx_gold_monthly_events.py` |
| 冪等性 | source to raw 〜 silver to gold | 同じファイルで 2 回流しても変わらない。再公開されたファイルからは、新しい行と訂正された行だけが増える | `tests/e2e/test_jepx_pipeline_e2e.py` |
| 異常な入力 | source to raw | HTML が返ったら保存しない | `tests/pipeline/jepx/test_source_to_raw_jepx_spot_price.py` |
| 異常な入力 | raw to bronze | 読めないファイルなら run が失敗し、silver に進まない | `tests/orchestration/test_jepx_pipeline_orchestrator.py` |
| 異常な入力(列の不足、空のファイル) | raw to bronze | **テストなし**(未整備)。列が足りなければ例外で止まる実装になっている | なし |
| 通し(e2e) | source to raw 〜 silver to gold | 固定した CSV が gold まで届き、実行の記録が残る | `tests/e2e/test_jepx_pipeline_e2e.py` |

### 5.2 データのチェック(実行のたびに動かす)

silver にはデータを隔離する仕組みが無い。検証で落ちた行は silver に書かれず、件数と理由が警告としてログに出るだけになる。

| 項目 | 対象の hop | 内容(実装) | 失敗したとき |
| --- | --- | --- | --- |
| 件数 | bronze to silver | 対象の行が 0、全行が検証で落ちた、書き込んだ行数が期待と違う、のどれかなら失敗(`verify_silver_row_counts`) | run が失敗する |
| 件数 | silver to gold | gold の daily・profile・area_spread・monthly が各 1 行以上(`not_empty`。events は静かな市場では空でありうるので対象外) | run が失敗する |
| 件数 | silver to gold | daily の `time_code_count` が全行 48(`time_code_completeness`) | run が失敗する |
| 主キーの一意性 | bronze to silver、silver to gold | 書き込む前に全テーブルのキー重複を調べ、あればどのテーブルも書かない(`ensure_unique_keys`) | run が失敗する |
| 必須列の NULL | bronze to silver | 受渡日とコマが NULL、またはコマが 1〜48 の外なら、その行を落とす。価格と数量の NULL は調べていない | warn のみ(全行が落ちたときだけ失敗) |
| 鮮度 | silver to gold | 最新の受渡日が今日(JST)から 3 日以内(`freshness`、`--max-age-days`) | run が失敗する |
| 鮮度 | source to raw | Worker の鮮度チェック(毎日 18:20 JST)。manifest の更新が 30 時間より古い | Slack に通知 |
| テーブル間の整合 | silver to gold | area_spread の行数と daily / profile の集計、分断(`is_split`)の件数が一致する | run が失敗する |
| テーブル間の整合 | silver to gold | monthly のコマ数の合計が daily と一致する。events の継続コマ数の合計(`SPIKE` と `FLOOR` ごと)が、daily の `spike_time_code_count` / `floor_time_code_count` の合計と一致する | run が失敗する |
| 日付の欠け | silver to gold | 日付 × エリアの欠損が、既知の停止(東京 2011-03-15〜05-31、北海道 2018-09-07〜09-26)だけ(`area_day_gaps`) | run が失敗する |
| 価格の急変 | silver to gold | エリア別の日次平均価格の前日比が 50 円を超える(`price_jumps`) | warn のみ |

- **失敗の通知**: run が失敗すると、`notify-failure.yml` が Slack に知らせる。run が起動しなかった場合は、Worker の鮮度チェックが知らせる

## 6. 障害時の扱い

- **取り逃しの影響**: 失われない。次回の run が年度ファイルをまるごと取り直す。止まっている間は、silver / gold が古くなるだけ
- **リトライ方針**: source to raw だけが、HTTP の 1 リクエスト単位で再試行する(`BaseHttpScraper`。タイムアウト、接続断、429 / 5xx を最大 3 回試行、待ちは 2 秒 → 4 秒)。その他の 4xx は再試行しない。hop 単位の再試行は無く、再試行を使い切った失敗は、次の run を待つか手で再実行する(`docs/design/http-retry.md`、#154)
- **復旧手順**:
  1. 範囲を source to raw から作り直すとき: `backfill-jepx --from-fiscal-year <年度> --to-fiscal-year <年度>` で再実行する。raw の保存済みスナップショットから（raw to bronze から）作り直すなら `--from-raw` を付ける。年度が 1 つ失敗しても範囲は続き、最後に失敗した年度を一覧で出して終了コード 1 になる
  2. `restore-catalog` が「ストレージより古い」で止まったとき（途中で強制終了された run の後など）: `verify-catalog --repair` を手で実行する。自動修復は、未コミットのメタデータを採用するおそれがあるため入れていない
  3. 手動で書き込む前: `restore-catalog --force`

## 7. 既知のリスクと未決事項

- WSL と CI の両方がカタログ DB を書く。同じ時間帯に手動実行すると衝突する。実行前の復元と、実行後の書き戻しで防いでいるが、手動実行を避ける時間帯の運用に頼っている
- Iceberg がメタデータを書いた後、ポインタを更新する前に run が落ちると、ストレージだけが先に進む。自動では直らず、手動の `verify-catalog --repair` が要る
- `schedule` の予備は、直近 12 時間に `workflow_dispatch` の成功が無いときだけ動く。重ねて走っても、`concurrency` で直列になるだけで結果は同じ
- orchestrator の `--run-gold-step` は Python の gold 実装を呼ぶ(#148)。定期実行は、hop ごとに失敗を見分けられるよう、silver to gold を別ステップのまま使う
- `gold.jepx_spot_price_monthly` と `_events` は実装済み(#150、設計は `docs/design/jepx-gold-monthly-events.md`)。ダッシュボードで使うかは未決
- `raw_ingestion_log` と gold の突き合わせは未実装。ログは全データセットで共有され、粒度が gold と合わないため
- JEPX の実際の公開時刻は不明。取得時刻を絞るには、数日分のログでの確認が要る
- prd は未構築。prd に上げるときは、raw のスナップショットを R2 の Bucket Lock で守る予定で、固定キーを書き換えない設計にしている → #161

## 8. 関連

- **設計書**: `docs/design/jepx-scheduled-pipeline.md`、`docs/design/jepx-dispatch-worker.md`、`docs/design/jepx-gold.md`、`docs/design/jepx-gold-quality-checks.md`、`docs/design/jepx-gold-monthly-events.md`、`docs/design/jepx-analysis.md`
- **アーキテクチャ文書**: `docs/architecture/pl_jepx_spot_price_design.md`、`docs/architecture/replay_strategy.md`
- **Issue**: #139（JEPX Gold の残タスク）、#148、#150、#151、#161
