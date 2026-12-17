# HJKS(発電情報公開システム)の停止情報を取り込む

Status: approved

関連: issue #205、`docs/design/area-supply-demand.md`(同じ「新規行だけ追記する」bronze の流儀)、
`docs/design/ingestion-log-conditional-write.md`。

## 背景

HJKS(`https://hjks.jepx.or.jp/hjks/`)は、発電所・ユニットごとの停止と出力低下を公表している。
JEPX の価格を説明するのに欠かせない情報(どの電源が止まっていたか)である。2026-12-12 の調査(#205 のコメント)で、
次のことが分かった。

- 停止情報ページ(`/hjks/outages`)の「CSV ダウンロード」で、**全期間の CSV が 1 本**取れる。ログイン不要。
  2001 年から現在まで、約 6 万行、12MB(gzip で 1.3MB)、CP932。
- **検索条件は CSV では効かない**(エリア、停止区分、日付のどれを指定しても全行が返る)。毎回、全履歴のダウンロードになる。
- 更新は追記のみ。同じ停止の改訂は、**最終更新日時が新しい別の行**として足される(古い行は消えも変わりもしない)。
  1 時間 20 分の観測で 4 行増え、削除は 0 行。1 日あたり 5〜178 行が更新される。
- 利用条件(`https://www.jepx.jp/disclaimer/`): 出所を明示すれば利用できる。自動取得を禁じる記述はない。
  `robots.txt` はない。内容は予告なく変更・削除されることがある。

## 決めたこと

**Silver で版(更新履歴)を持つ**(2026-12-12、ユーザー判断)。理由は、価格の説明に使うとき「その日に何が公表されていたか」と
「最終的にどうなったか」の両方が要るため。

| 層 | 内容 |
|---|---|
| Raw | CSV 全体を gzip して保存する。sha256 が前回と違うときだけ新しい物を足す。 |
| Bronze | 行の内容のハッシュ(`row_hash`)がまだないものだけ追記する。全行をそのまま(文字列で)持つ。 |
| Silver | 型を付け、全ての版を持つ。`version_no` と `is_latest_version` を付ける。毎回、全体を作り直す。 |

### 停止と版の同一性

- **停止**: (`plant_code`, `unit_name`, `outage_start`)。`outage_start` は停止日時。
- **版**: 停止 + `source_updated_at`(最終更新日時)。ただし 2026-12-12 の調査では、この 4 つの組でも 296 組が重なった
  (同じ更新時刻で、停止原因や復旧予定日などが違う行)。そのため、Silver の一意キーには **行の内容のハッシュ `row_hash`** も入れる。
- 15 列が全て同じ行は 1 行にまとめる(`row_hash` が同じ)。2026-12-12 のダウンロードでは、60,762 行が 60,672 行になった(90 行)。

### Raw

`src/pipeline/raw/source_to_raw_hjks_outages.py`。

1. `GET /hjks/outages` でセッションと CSRF トークン(`_csrf`)、フォームの action(`;jsessionid=` を含む)を読む。
2. その action へ `csv=csv&_csrf=…` を `POST` する。応答は `text/csv;charset=MS932`、`attachment`。
3. `reject_html_body()` を通し、**ヘッダと各行が読めることを確かめてから**保存する(読めない物を最新にしない)。

- キー: `raw/hjks/outages/ingested_at=<UTC>/hjks_outages_<JST日付>.csv.gz`、同じ階層に `metadata.json`。
  manifest は `raw/hjks/manifests/outages/latest.json`(スナップショットの外。Bucket Lock のあとも上書きできる)。
- gzip は `mtime=0` で決定的にする。ハッシュは CSV 本体(圧縮前)の sha256。
- 取り込みログ: `dataset="hjks_outages"`、`snapshot_date` は JST の日付。
- **TLS**: サーバは TLS 1.2 の `ECDHE-RSA-AES128-SHA` だけを受け付け、OpenSSL 3 の既定のセキュリティレベルでは
  ハンドシェイクが失敗する(`SSLV3_ALERT_HANDSHAKE_FAILURE`)。このホスト**だけ**に、`DEFAULT:@SECLEVEL=1` の
  アダプタを `session.mount("https://hjks.jepx.or.jp/", …)` で付ける。ほかのサイトには及ばない。
- **連続取得は間を空ける**: 初回の取得の約 25 秒後に再取得したところ、フォームの POST が 403 で拒否された。約 7 分後の再取得は成功し、
  「変更なし、保存しない」の経路も実機で確かめられた。1 回の実行では 1 度だけ取得し、定期実行は 1 日 1 回にする。
- User-Agent は変えない(`requests` の既定のまま。ほかのスクレイパーも同じ)。リクエストは 1 回の取得で 2 回(ページと CSV)。

### Bronze

`bronze.hjks_outages`。全て文字列の 15 列 + `row_hash` + 監査用の 5 列。

- 取り込みログで未処理のスナップショットを古い順に読み、Bronze にある `row_hash` の集合にない行だけを追記する。
- 過去の行は変えない・消さない。
- 列名は英語(`area`, `plant_code`, `outage_start`, …)。対応は `configuration/iceberg/schema/bronze/hjks_outages/hjks_outages.csv` の `source_name`。

### Silver

`silver.hjks_outages`(スキーマ: `configuration/iceberg/schema/silver/hjks_outages/hjks_outages.csv`)。

- 文字は前後の空白を落とし、空は null にする。`area_name` は JEPX と同じ小文字の英語(`tokyo` など)に直す。
  対応表にない名前、`復旧見通し` が あり / なし 以外、キーの欠けは**実行を失敗させる**(黙って通さない)。
- 日時は JST で公表されている。UTC の timestamptz にして持つ。**年が 9999 の日付**(停止日時 418 行、復旧予定日 392 行)は
  公表のままにする。意味の解釈(未定など)は、分析する側で行う。
- `authorized_output_kw` と `reduced_output_kw` は kW(整数)。
- `version_no`: 停止ごとに、`source_updated_at`、Bronze での初出(`ingestion_time`)、`row_hash` の順で 1 から数える。
  `is_latest_version`: その停止で最大の `version_no` の行。
- **毎回、テーブル全体を置き換える**(窓は全体)。新しい版が来ると、古い行の `is_latest_version` が変わるため、
  一部の窓だけでは不整合になる。約 6 万行なので、実行は数秒。何度流しても同じ結果になる。

## 定期実行

`.github/workflows/hjks-pipeline.yml`。毎日 **23:40 JST**(cron `40 14 * * *`)に、`scrape-hjks-outages` → Bronze → Silver を 1 回ずつ実行する。

- 更新は日中に集中する(15〜16 時台が最多)ので、1 日 1 回、夜で足りる。CSV は全履歴で、追記のみなので、実行が落ちても次回に追い付く。
- 時刻は、ほかのカタログ書き込み(JEPX 13:20 / 21:20、OCCTO 16:40、JMA 19:20、日曜 02:50 の保守)から離している。
  `dlh-dev-catalog` の concurrency group に入れ、restore / backup と、トークン期限の確認は OCCTO と同じ。
- 1 回の実行で取得は 1 度だけ(連続取得の 403 を避けるため)。Silver は毎回作り直す(数秒)。
- 手動実行(`workflow_dispatch`)は、同じ処理をそのまま走らせる。引数はない。

## ユニット一覧(`/hjks/unit`)

停止情報と同じ流れで、Raw → Bronze → Silver に入れる(`scrape-hjks-units` /
`ingest-hjks-units-raw-to-bronze` / `ingest-hjks-units-bronze-to-silver`、テーブルは `bronze.hjks_units` /
`silver.hjks_units`)。取得は共通の `pipeline/raw/hjks_raw_common.py`、CSV の読み方は `hjks_common.CsvLayout` で、
停止情報とは列定義と POST するフィールドだけが違う。実行は同じワークフローの停止情報のあとで、1 分あけて 1 度だけ取得する。

2026-12-12 に取得して確かめたこと:

- 523 行、12 列(末尾に空の 13 番目のフィールドが付く)。認可出力・変更後の認可出力・適用開始日・稼働開始日・稼働終了日を持つ。
- 「稼働終了ユニットは表示しない」のチェックは CSV に効かない(有り・無しで 73,915 バイトの同一ファイル)。
  全 523 行の稼働終了日が 2027-03-31 以降(多くは 9999/12/31)なので、**一覧にあるのは稼働中のユニットだけ**。
  `enddtFlg` を空で POST すると HTTP 500 になるので、隠しフィールドの `_enddtFlg=on` だけを送る。
- ユニットの識別は(発電所コード、発電所名、ユニット名)。発電所コード 45002 は奥矢作第一と奥矢作第二の両方で、
  どちらにも 1 号機〜3 号機がある。(コード、ユニット名)だけだと別のユニットが混ざる。
  **停止情報の Silver も同じ理由で、停止の識別に発電所名を加えた**(以前は 286 件の停止が別ユニットと混ざっていた)。
- 同じ(コード、ユニット名)に発電所名が 2 つある組は 4 つ。45002(奥矢作第一・第二)の 3 組は、2018 年から今まで
  両方の名前が並行して現れる別の発電所で、衝突する 286 件はすべてここ。残る 68D62(高砂の実証設備、「第１号」と「第２号」)は
  名前が時期で入れ替わるが(5 件は 2018〜2019 年、37 件は 2020 年以降)、同じ開始時刻の停止が両方の名前で現れることはなく、
  名前を足してもどの停止の版も分かれない。
- 停止情報の(コード、発電所名、ユニット名)663 組のうち 522 組が一覧にある。欠ける 141 組の 91% は 1 年以上更新がなく
  (一覧にある組は 6%)、終了したユニットが一覧から消えた、という説明と合う。ただし、直近 1 年に更新のある欠け(約 13 組)は
  確かめていない。
- 一覧は版を持つ(最終更新日時が新しい行が改訂)。Silver は停止情報と同じく全版を残し、`version_no` / `is_latest_version` を付ける。
  一覧から消えたユニットの最新行は `is_latest_version` のまま残り、終了したとは推定しない。

## 今回やらないこと

- **Gold**: 価格との突き合わせは、使う分析が決まってから。
- **オーケストレーター**: 6 コマンドを別々に動かす。
- **停止情報とユニット一覧の結合(Gold / ビュー)**: 使う分析が決まってから。

## 検証

- 単体テスト: `tests/pipeline/test_hjks_common.py`、`raw/test_source_to_raw_hjks_outages.py`、
  `bronze/test_source_to_bronze_hjks_outages.py`、`silver/test_bronze_to_silver_hjks_outages.py`。
  ユニット一覧は `raw/test_source_to_raw_hjks_units.py`、`bronze/test_source_to_bronze_hjks_units.py`、`silver/test_bronze_to_silver_hjks_units.py`。
- 実データ(2026-12-12 のダウンロード)で、解析・変換が全行通ること、10 エリアが全て対応すること、
  キーが一意であることを確かめた。
- 開発環境(2026-12-12)で、`scrape-hjks-outages` → `ingest-hjks-outages-raw-to-bronze` → `ingest-hjks-outages-bronze-to-silver` を実行した。
  Bronze 60,672 行、Silver 60,672 行(停止 59,192 件、最大 9 版。発電所名をキーに足す前は 58,906 件で、286 件が別ユニットと混ざっていた)。`source_data`(Bronze で初めて見た Raw のキー)は Silver の全行に入る。
- ユニット一覧も同じ環境で実行した(2026-12-12)。Raw は 73,915 バイト(gzip 8,969)、Bronze 523 行、Silver 523 行
  (全行が最新版、10 エリア、`source_data` の欠けなし)。停止情報の 663 ユニットのうち 522 が一覧に結合する。
- 開発環境の `silver.hjks_outages` は発電所名をキーに足す前に作られたので、表の identifier フィールドは
  旧キーのまま(スキーマ CSV は新キー)。`provision_table()` は列を足すだけで、識別子は直さない。動作には影響しないが、
  別の環境で表を新規に作ると CSV どおりの識別子になる。
