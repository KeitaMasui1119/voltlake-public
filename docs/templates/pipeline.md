<!--
個別パイプライン説明のひな形。複製して `docs/pipelines/<dataset>.md` に置き、`(...)` を埋める。
不要な注記（このコメントを含む）は消す。

- 正本はこのリポジトリ。Notion は読みやすく見せるためのコピーで、食い違ったらリポジトリが正しい。
- 未完了の作業は書かずに Issue（`→ #N`）を指す。進捗はここで管理しない。
- 状態、最終確認日、変更履歴は書かない。`git log` と Issue / PR が持っている。
- 数値（行数など）を書くときは、測った日を添える。

用語（本文でもこの呼び方にそろえる）:

- source: データの取得元（例: JEPX、気象庁の予報 JSON）
- layer: データの置き場所の段。raw / bronze / silver / gold
- hop: 隣の layer へデータを移す 1 回の処理。source to raw / raw to bronze / bronze to silver / silver to gold
- orchestrator: 複数の hop を順に流すコマンド（`run-<dataset>-orchestrator`）
- trigger: orchestrator や hop を起動するもの（Worker の cron、Actions のワークフローと schedule、手動実行）
- pipeline: source から最後の layer までの一続き。複数の source が途中で合流するなら、まとめて 1 本と数える
-->

# (パイプライン名)

## 1. 概要

- **パイプライン名**: (例: JMA 天気予報 / `pl_jma_weather_forecast`)
- **目的**: (何のデータを、何のために集めるか)
- **source**: (URL、形式、提供元。複数あれば、どの layer で合流するかも書く)
- **到達 layer**: (raw / bronze / silver / gold のどこまであるか)
- **更新頻度**: (発表・公開の頻度と時刻)
- **重要度**: (取り直せるか / 取り逃したときの影響)
- **稼働状況**: (稼働中 / 手動のみ / 停止)
- **環境**: (dev のみ / dev と prd。バケットとカタログの名前を書く。コードには直書きしないが、ここには書いてよい)
- **設計書**: (`docs/design/...`、`docs/architecture/...`)

## 2. 処理フロー図

(source から最後の layer までの流れ。実態に合わせて直す。実線の矢印は hop、点線の矢印は起動(trigger と orchestrator)。gold が無ければ silver までにする)

```mermaid
flowchart TB
  SRC["source<br/>(URL)"] -->|"source to raw<br/>(方式)"| RAW["raw<br/>(prefix / 形式)"]
  RAW -->|"raw to bronze<br/>(方式)"| BRZ["bronze<br/>(テーブル)"]
  BRZ -->|"bronze to silver<br/>(方式)"| SLV["silver<br/>(テーブル)"]
  SLV -->|"silver to gold<br/>(方式)"| GLD["gold<br/>(テーブル)"]
  TRG["trigger<br/>(Worker / Actions / 手動)"] -.-> ORC["orchestrator<br/>(run-…-orchestrator)"]
  ORC -.->|"流す hop: (source to raw 〜 bronze to silver)"| SRC
```

(orchestrator が流す hop の範囲と、範囲の外で別に動かす hop があれば書く。orchestrator が無ければ「なし」と書き、trigger から hop へ直接つなぐ)

## 3. layer と hop の仕様

### 3.1 hop と layer の対応

(全体の見取り図。無い hop の行は消す)

| hop | 入力 | 出力 | 単独コマンド | orchestrator に含むか |
| --- | --- | --- | --- | --- |
| source to raw | source | raw | (`scrape-…`) | (はい / いいえ) |
| raw to bronze | raw | bronze | (`ingest-…-raw-to-bronze`) | (…) |
| bronze to silver | bronze | silver | (`ingest-…-bronze-to-silver`) | (…) |
| silver to gold | silver | gold | (`ingest-…-silver-to-gold`) | (…) |

### 3.2 layer ごとにできるもの

(1 テーブル、または 1 種類のファイルにつき 1 行。列の一覧は書かず、スキーマの正本を指す。無い layer は「なし」と書く)

**raw**(ファイル。共通の prefix: `raw/…/`)

| 置き場所 | 中身 | 単位 |
| --- | --- | --- |
| (`…/ingested_at=<時刻>/<ファイル>`) | (取得した原本) | (取得ごと など) |
| (`…/metadata.json`、`manifests/…/latest.json`) | (取得の記録、最新の sha256) | (…) |

**bronze**(型とパーティション: …)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| (`bronze.…`) | (…) | (…) |

**silver**(型とパーティション: …)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| (`silver.…`) | (…) | (…) |

**gold**(型とパーティション: …)

| テーブル | 中身 | 1 行の単位(主キー) |
| --- | --- | --- |
| (`gold.…`) | (…) | (…) |

### 3.3 hop の処理と冪等性

| hop | 処理 | 冪等性の方針 |
| --- | --- | --- |
| source to raw | (取得方法) | (同じ内容ならスキップ。固定キーは書き換えない) |
| raw to bronze | (…) | (重複の扱い) |
| bronze to silver | (…) | (窓の入れ替え) |
| silver to gold | (…) | (…) |

### 3.4 共通の記録

- **スキーマの正本**: (`configuration/iceberg/schema/...`)
- **取り込みログ**: (`metadata/raw_ingestion_log.parquet` に何を記録するか)
- **実行の記録**: (`metadata.pipeline_run_log` に残るステップ = どの hop か。`execution_id` で 1 回の実行をたどれる)
- **カタログ**: (カタログ DB を Actions で復元・バックアップするか。`restore-catalog` / `backup-catalog`)

## 4. 起動と運用

- **trigger**: (Worker の cron → dispatch、Actions の schedule、手元の手動実行。予備があれば分けて書く)
- **orchestrator**: (`run-…-orchestrator`。流す hop の範囲。無ければ「なし」)
- **スケジュール**: (時刻。JST と UTC を併記)
- **排他 / 同時実行**: (`concurrency` の group 名。他のパイプラインと衝突する時間帯)
- **手動実行の前に**: (`gh run list --status in_progress` / `--status queued` で動いている run が無いことを確かめる。カタログを書くなら `restore-catalog --force` を先に実行する)
- **シークレット / 期限**: (使うトークンと期限)
- **確認方法**: (正常に動いているかを見るコマンド・画面)

## 5. テストと品質チェック

(エラーにならずに間違ったデータができるのを防ぐことが目的。基本の項目は消さず、無いものは「なし」と書いて理由か `→ #N` を添える)

### 5.1 コードのテスト(変更したときに動かす)

| 項目 | 対象の hop | 確かめること | テストの場所 |
| --- | --- | --- | --- |
| 変換ロジック | (bronze to silver など) | (固定した小さな入力と期待する出力が一致する。日付の境目、タイムゾーン、NULL、重複を含める) | (`tests/…`) |
| 冪等性 | (…) | (同じ入力で 2 回流しても、行数と中身が変わらない) | (`tests/…`) |
| 異常な入力 | (source to raw など) | (空、列の不足、型違い、HTML の応答のとき、書かずに失敗する) | (`tests/…`) |
| 通し(e2e) | (source to raw 〜 最後の hop) | (少量のデータが最後の layer まで届く) | (`tests/e2e/…`) |

### 5.2 データのチェック(実行のたびに動かす)

(定期実行の経路で実際に動くものだけを書く。単独コマンドや手動実行でしか動かないものは、そう書く。下の 5 項目を手元で 1 回で確かめるなら `check-silver`。データセットを足すひな形は `docs/templates/silver_checks.md`)

| 項目 | 対象の hop | 内容(実装) | 失敗したとき |
| --- | --- | --- | --- |
| 件数 | (…) | (0 行でない、期待する行数と一致する) | (run が失敗する / warn のみ) |
| 主キーの一意性 | (…) | (…) | (…) |
| 必須列の NULL | (…) | (…) | (…) |
| 鮮度 | (…) | (最新の日付が N 日以内) | (…) |
| (データ固有のチェック) | (…) | (…) | (…) |

- **失敗の通知**: (どこに、何が知らせるか。run が起動しなかった場合も書く)

## 6. 障害時の扱い

- **取り逃しの影響**: (後から取り直せるか、失われるか)
- **リトライ方針**: (hop ごとに。再試行の仕組みが無ければ、そう書き #N を指す)
- **復旧手順**: (どの hop からやり直すかを書く。1. … 2. …)

## 7. 既知のリスクと未決事項

- (リスク: 内容と、いまの許容)
- (未決事項: `→ #N`)

## 8. 関連

- **設計書**: (`docs/design/...`)
- **アーキテクチャ文書**: (`docs/architecture/...`)
- **Issue**: (#…)
