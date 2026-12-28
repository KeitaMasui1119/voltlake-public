# エリア需給実績(eria_jukyu)の月別 CSV を取り込む

Status: approved

関連: issue #141(未調査の電力会社)、#142(東京電力)、#137(でんき予報の拡張)、
`docs/architecture/data_model.md` §3、`docs/design/dataset-scaffold.md`(暦年 CSV 型の雛形。今回は対象外の形)。

## 背景

2026-11-28 の調査(#141 のコメント)で、10 社中 7 社が同じ形式の月別ファイル
`eria_jukyu_YYYYMM_NN.csv`(NN はエリア番号)を出していることが分かった。30 分値、単位は MW 平均で、
エリア需要と電源別の供給力が入っている。既存の `supply_demand_actuals_*`(東北・中国・四国)は
実績需要だけの 1 時間値(万kW)なので、情報がずっと多い。全社で過去分を取り直せる(JMA のような
「最新のみ」ではない)ので、取り込みは急がず、確実さを優先する。

今回は、列と文字コードを実データで確認した **4 社**から作る。

| area | NN | 取得元 | 開始月 |
|---|---|---|---|
| hokkaido | 01 | `https://www.hepco.co.jp/network/con_service/public_document/supply_demand_results/csv/eria_jukyu_{ym}_01.csv` | 2024-04 |
| tokyo | 03 | `https://www.tepco.co.jp/forecast/html/images/eria_jukyu_{ym}_03.csv` | 2024-01 |
| chubu | 04 | 当月 `https://powergrid.chuden.co.jp/denki_yoho_content_data/eria_jukyu_{ym}_04.csv`、過去月は年別 ZIP `eria_jukyu_{year}.zip` の中の同名ファイル | 2024-03 |
| kansai | 06 | `https://www.kansai-td.co.jp/interchange/denkiyoho/area-performance/eria_jukyu_{ym}_06.csv` | 2024-03 |

東北(02)・北陸(05)・中国(07)は、同じ形式のファイルがあることを確認しただけで、中身は未読。設定を足すだけで
増やせる作りにして、中身を確認してから足す。四国・九州・沖縄は置き場の特定が先(別 issue)。
→ 2026-12-18 に東北・北陸・中国・四国を足した(末尾の「追加: 東北・北陸・中国・四国」)。

## 形式(実データで確認)

- 1 行目が単位行(`単位[MW平均],...`)、2 行目が列名、3 行目からデータ。月 約 1,440 行(30 分)。
- 列(2024 年の版、20 列): `DATE, TIME, エリア需要, 原子力, 火力(LNG), 火力(石炭), 火力(石油), 火力(その他), 水力,
  地熱, バイオマス, 太陽光発電実績, 太陽光出力制御量, 風力発電実績, 風力出力制御量, 揚水, 蓄電池, 連系線, その他, 合計`。
- 北海道・中部の 2026 年の版は 22 列。`火力出力制御量`、`バイオマス出力制御量` が追加されている。会社ごとに、
  追加の時期が違う(東京・関西の 2026-11 は、まだ 20 列)。
- 違い: 文字コード(東京は 2024-02 が UTF-8 BOM 付き、2026-11 が CP932。他の 3 社は CP932)、括弧の全角/半角
  (関西は `火力（LNG）`)、日付と時刻の 0 埋め(`2024/10/1` と `0:00`、`2024/10/01` と `00:00`)。
- 公表値は後から修正され、修正前の値は提供されない。修正データは翌月中に月次ファイルへ公表される。

## 設計

**テーブルは会社ごと**(既存の `supply_demand_actuals_<company>` と同じ流儀)。

- `bronze.area_supply_demand_<area>`、`silver.area_supply_demand_<area>`。`<area>` は JEPX・JMA と同じ小文字の
  英語(`hokkaido`、`tokyo`、`chubu`、`kansai`)。
- コードは**共通の 1 実装**を、会社ごとの設定(エリア、NN、URL の作り方、開始月)で回す。7 社分のコピーを作らない。
- スキーマ CSV は会社ごとに置く(`provision` がファイルを歩く仕組みのため)。**4 ファイルが同一内容であること**を
  テストで守り、コピーのずれを防ぐ。

### raw

`src/pipeline/area_supply_demand/source_to_raw_area_supply_demand.py`。`BaseHttpScraper` を継承し、`scrape(area, ym)` で 1 か月分を取得する。

- 毎回「当月」と「前月」を取得する(前月は、翌月中の修正を拾うため)。`--from-month` / `--to-month` でバックフィル。
- キー: `raw/area_supply_demand/<area>/month=YYYYMM/ingested_at=<UTC>/eria_jukyu_YYYYMM_NN.csv`、
  `metadata.json`、manifest は `raw/area_supply_demand/manifests/<area>/month=YYYYMM/latest.json`。
  書き込み順は JMA・東北と同じ(スナップショット、metadata、manifest は最後)。sha256 が manifest と同じならスキップ。
- 取り込みログ: `append_ingestion_log_entry(dataset="area_supply_demand_<area>", snapshot_date=取得日(JST),
  scope_prefix=".../<area>/month=YYYYMM/")`。area × month ごとに `is_latest` を 1 つにする。
- `scrape()` の中で `reject_html_body()` を呼ぶ(CLAUDE.md の規則。HTML のエラーページを保存しない)。
- 中部の過去月は、年別 ZIP から該当ファイルを取り出し、**取り出した CSV を**他社と同じキーで保存する
  (ZIP は raw に残さない。metadata の `source_url` に ZIP の URL と、中のファイル名を書く)。

### bronze

`src/pipeline/area_supply_demand/raw_to_bronze_area_supply_demand.py`。

- 文字コードは UTF-8(BOM 付きを含む)→ CP932 の順に試す。
- 単位行を飛ばし、列名を正規化(全角括弧を半角に)して、**列名で**読む。位置では読まない(20 列と 22 列の両方を読むため)。
  ファイルに無い列は null。値は全列文字列(既存の bronze と同じ。型付けは silver)。
- `target_date` を ISO(`2024-10-01`)、`target_time` を `HH:MM` に正規化する(0 埋めの違いを吸収)。
- **変わった行だけ追記する**: 取り込む月の `target_date` の範囲で、既存の bronze の「キーごとの最新行」と突き合わせ、
  新規の行、または値が違う行だけを追記する(`ingestion_time` 付き)。これで修正の履歴が残り、当月ファイルを毎日取り込んでも
  同じ行が積み上がらない。
- `source_data` は raw のキー。取り込み済みの印は、取り込みログの `bronze_status`(JMA と同じ `mark_raw_objects_processed`)。

### silver

`src/pipeline/area_supply_demand/bronze_to_silver_area_supply_demand.py`。

- DuckDB で型付け(`TRY_CAST(... AS BIGINT)`、MW)、`(target_date, slot_of_day)` ごとに `ingestion_time` 最新の 1 行を採用。
  `slot_of_day` は 0〜47(30 分スロット)、`delivery_datetime` はスロットの開始時刻(JST)。
- `write_window_replace` の区間置換(`target_date` の範囲)。`iceberg_scan_relation()` を通し、バケット名・カタログ名を
  直書きしない(`cli.defaults`、`table_location()`)。
- 単位は MW のまま。既存の `supply_demand_actuals_*`(万kW)とは 10 倍違うので、列名に単位を入れる
  (`demand_mw`、`nuclear_mw`、...、`total_mw`)。

### CLI

`src/cli/commands/area_supply_demand.py`(`CommandSpec` 3 本)。`--area` の `choices` は設定の表から作る。

- `scrape-area-supply-demand --area <area> [--from-month YYYYMM --to-month YYYYMM]`
- `ingest-area-supply-demand-raw-to-bronze --area <area>`
- `ingest-area-supply-demand-bronze-to-silver --area <area> [--from-date ... --to-date ...]`
- `run-area-supply-demand-orchestrator --area <area> [--from-month YYYYMM --to-month YYYYMM]`(2026-12-28 から。上の 3 つを 1 つの run id で動かし、`metadata.pipeline_run_log` に記録する。定期実行はこれを使う)

**定期実行は、初版ではやらなかった**。取り直せるデータなので手動でよいとしていたが、2026-12-12 に `supply-demand-pipeline.yml` で毎日実行にした(`docs/design/supply-demand-scheduled-pipeline.md`)。

## 既知のリスク

- **取り込みログの同時書き込み**: #210 で条件付き書き込み(競合したら読み直してやり直す)にしたので、JMA の窓を避ける必要は無くなった。
  カタログに書くため、JEPX の 13:20 / 21:20 JST の前後30分は、引き続き避ける。
- **公表値の修正**: 直近 2 か月を毎回取り直し、変わった行だけを追記する。silver は最新を採用する。
- **列の追加**: 新しい列はスキーマ CSV に足し、`provision_table` で nullable の列として追加する(削除はしない)。
- **中部の ZIP の「年」**: **年度**(4 月始まり)。実物で確認済み: `eria_jukyu_2023.zip` は 2024-03 の 1 ファイル、
  `eria_jukyu_2024.zip` は 2024-04〜2025-03 の 12 ファイル、`eria_jukyu_2026.zip` は 2026-04〜2026-10 の 7 ファイル。
  `AreaConfig.zip_url()` は `fiscal_year_of_month()` で年度を求める。
- **利用条件**: 中部のページに「私的使用以外の複製・二次利用はできない」とある。北海道・関西も私的使用を超える利用を
  認めていない(東京は未確認、2026-12-17)。個人の分析に留め、データもそこから作った結果も再配布しない。
- **サイト側の変更**: URL や仕様は予告なく変わりうる(中部の注記)。取得に失敗した月は、失敗として報告し、他の月を止めない。

## タスク

- [x] 設計メモ(このファイル)
- [x] スキーマ CSV(bronze / silver × 4 社)と、同一性のテスト
- [x] raw(設定の表、`scrape()`、manifest、取り込みログ、中部の ZIP)とテスト
- [x] bronze(文字コード、列名の正規化、0 埋め、変わった行だけの追記)とテスト
- [x] silver とテスト
- [x] CLI、`tests/test_main_cli.py`、README、`CLAUDE.md`、`data_model.md` §3(`tasks.md` は更新しない: 古い章立てのまま)
- [x] 実機で 1 社 1 か月を dev に取り込み、冪等性を確認する(2026-12-06: 4 社の過去分まで取り込み、欠け・重複なし)
- [x] #141 / #142 / #137 を更新する(2026-12-10: 状況をコメントし、#142 は完了として閉じた)

## 受け入れ条件

1. `uv run nox` が成功する。
2. 実データの先頭を固定したフィクスチャで、4 社の形(UTF-8 BOM、CP932、全角括弧、0 埋めの違い、20 列と 22 列)を
   bronze が同じ列に正規化する。
3. 同じ月を 2 回取り込むと、raw はスキップされ、bronze への追記は 0 行(冪等)。
4. 値が変わった行だけが、bronze に追記される(修正の履歴が残る)。silver は最新の値を持つ。
5. 4 社のスキーマ CSV が同一である(テストで固定する)。
6. (実機)1 社 1 か月分を dev に取り込み、silver が 1 か月分の行数(月の日数 × 48)になる。

## レビュー指摘

### 第1回 (2026-11-28) — VERDICT: approved

- スコープ: `git diff main...HEAD` の全体(共通設定、raw / bronze / silver、CLI、スキーマ CSV 8 本、テスト、README、
  `CLAUDE.md`、`data_model.md`、本設計書)。範囲外: なし。
- 品質ゲート: `uv run nox` 全成功(lint、format_check、typecheck、test 957 件、worker、audit)。`AGENTS.md` は無い。

**指摘**: なし(blocking も advisory も無し)。

**受け入れ条件**: 1〜5 は、テストで確認済み。6(dev での 1 社 1 か月の取り込みと行数)は、手動の確認で、未実施。

**Codex が検証できなかったこと**: 受け入れ条件 6、#141 / #142 / #137 の更新(タスクの最後の項目)。

**前回の修正への判断**: 初回のため無し。

**Claude Code の追記**

- Codex の VERDICT と一致(blocking が無いため `approved`)。
- 受け入れ条件 6 は、マージ前後のどちらでもよいが、**マージ前に済ませる**のが望ましい。実機でしか分からない点
  (Iceberg の `scan` の `row_filter` と `selected_fields`、`table.append` の型の cast、`provision` の列追加)が
  あるため。ただし、手元のカタログへの書き込みは、JEPX の 13:20 / 21:20 JST の実行の前後 30 分を避け、
  先に `restore-catalog --force` が要る(CLAUDE.md)。2026-11-28 21:38 JST 時点では、その日の JEPX の実行が
  まだ起動しておらず(Worker 未デプロイで遅れている)、衝突の恐れがあったため、実機の確認は見送った。

### 第2回 (2026-12-18) — Codex: changes-requested / Status: changes-requested

対象は末尾の「追加: 東北・北陸・中国・四国」(`git diff main...HEAD`、e56b103)。
ゲート: `uv run nox` 全成功(lint、format_check、typecheck、test 1520 件・カバレッジ 87.30%、worker、audit)

| # | 重要度 | 箇所 | 指摘(要約) | 対応 |
|---|---|---|---|---|
| 1 | blocking | tests/pipeline/test_area_supply_demand_common.py:121 | 4 社の URL を完全一致で固定していない。`https://` で始まりファイル名で終われば、ホストやパスが違っても通る(受け入れ条件 2 が未検証) | 修正: 4 社の URL を完全一致で比べる(e56b103 の次のコミット)。済(第3回で確認) |
| 2 | advisory | tests/pipeline/raw/test_source_to_raw_area_supply_demand.py:279 | 未公表の振り分けのテストが、古い順の月だけで、別の理由で失敗した月と未公表の月が同じ run にある場合を扱っていない(実装は一貫しているが、退行を拾えない) | 修正: 新しい順に渡すテストと、HTML で失敗した月と未公表の月が同じ run にあるテストを追加。済(第3回で確認) |
| 3 | advisory | src/cli/commands/area_supply_demand.py:102 | 未公表の月だけのとき、CLI の終了コードが 0 になることをテストしていない | 修正: `tests/cli/commands/test_area_supply_demand.py`(未公表だけなら終了コード 0、失敗があれば 1)。済(第3回で確認) |

> The test does not pin the four new URLs as acceptance criterion 2 requires. A wrong host or path would still pass if the URL starts with `https://` and ends with the expected filename.

未検証: 受け入れ条件 5(dev への過去分の取り込み。マージ後に行う)

### 第3回 (2026-12-18) — Codex: approved / Status: approved

第2回の修正(0a0da6c)だけを再レビュー。この変更に対する Codex の 2 回目(第1回は 2026-11-28 の別の差分)。
ゲート: `uv run nox` 全成功(test 1524 件・カバレッジ 87.69%)

指摘なし。第2回の 3 件はどれも解消と判断された。

## 追加: 東北・北陸・中国・四国(2026-12-18)

### 調べたこと

置き場は、OCCTO の「供給区域別の需給実績の公表」(各社のページへのリンク集。業務規程 第 168 条による公表)と、
各社のページで確かめた。四国の旧リンク(`/nw/renewable_energy/data/supply_demand.html`)は 404 で、今は
`/nw/supply_demand/` にある。

| area | NN | 取得元 | 開始月 | 2026-12-18 時点の最新 |
|---|---|---|---|---|
| tohoku | 02 | `https://setsuden.nw.tohoku-epco.co.jp/common/demand/eria_jukyu_{ym}_02.csv` | 2024-02 | 2026-10(11 月・12 月は 404) |
| hokuriku | 05 | `https://www.rikuden.co.jp/nw/denki-yoho/csv/eria_jukyu_{ym}_05.csv` | 2024-03 | 2026-12(当月) |
| chugoku | 07 | `https://www.energia.co.jp/nw/jukyuu/sys/eria_jukyu_{ym}_07.csv` | 2024-02 | 2026-12(当月) |
| shikoku | 08 | `https://www.yonden.co.jp/nw/supply_demand/csv/eria_jukyu_{ym}_08.csv` | 2024-03 | 2026-12(当月) |

開始月は、その前の月が 404 になることで確かめた。2024 年より前は各社とも別の形式(東北は四半期別の需要 CSV、
北陸は `area_jisseki_rikuden*.csv`、中国は年度別の `kako-YYYY.csv`、四国は Excel)で、今回は取り込まない。

実ファイル 7 つ(東北 2026-10、北陸 2024-03 と 2026-11、中国 2026-11、四国 2024-03 と 2026-11)を、今の
`parse_month_csv()` で読んだ。

- 行数は、どれも月の日数 × 48。日付と時刻は正しく読め、値はすべて整数か空欄(silver の `TRY_CAST(... AS BIGINT)` で
  値を落とさない)。
- 列名は、どれも `VALUE_COLUMNS` にある。東北・北陸(2026)・中国は 22 列、北陸(2024)・四国は 20 列。
- 文字コードはどれも CP932。中国は時刻が 0 埋め(`00:00`)。1 行目(単位の行)の中身は会社ごとに違うが、bronze は
  `DATE` で始まる行まで読み飛ばすので関係しない。
- 四国は、実績の無い列(地熱、その他など)が月の全行で空欄。null になる。

### 東北の公表の遅れ

東北は、月の終わりから数週間たってファイルを出す(2026-12-18 に、10 月分まであり 11 月分は無い)。毎回「当月と
前月」を取る今の作りでは、東北はどちらも 404 になり、毎日失敗する。

- **さかのぼる月数を、会社の設定にする**(`AreaConfig.lookback_months`、既定 1)。東北は 3(3 か月前から当月までの
  4 か月)。公表済みの新しい 2 か月が、いつも範囲に入る。
- **サイトに無い月は「未公表」(`not_published`)として、失敗にしない。ただし、その run で見つかったどの月よりも
  新しい月に限る。** 404(中部は ZIP の 404 か、ZIP に無い月も)を `MonthNotPublishedError` として受け、run の
  最後に次のとおり振り分ける。
  - 見つかった月(保存またはスキップ)より新しい: 未公表。終了コードは 0
  - 見つかった月より古い: **失敗**(途中の抜け。会社が月を飛ばしたか、置き場を変えた)
  - どの月も見つからない: **失敗**(URL が変わった疑い)
- 500 やタイムアウトは、これまでどおり失敗(HTTP の再試行は `BaseHttpScraper`)。
- この扱いは、既存の 4 社にも効く。月初めに当月のファイルがまだ無くても、前月が見つかれば失敗にしない。

### 利用条件

北陸・中国・四国とも、私的使用を超える利用を認めていない(2026-12-17 確認)。東北は利用条件のページが見つからず、
未確認。既存の 4 社と同じく、個人の分析に留め、データもそこから作った結果も公開しない。テストのデータは形式だけを
まね、数値は作ったもの。

### 進め方

1. PR 1: 会社の設定 4 行、スキーマ CSV 8 本(既存と同一)、未公表の扱い、テスト、ドキュメント。ワークフローは、
   手動起動で選べる会社に 4 社を足すだけで、既定の会社は変えない(テーブルが無いうちに定期実行に入ると失敗する)。
2. PR 1 のマージ後、手元で `restore-catalog --force`、テーブルを作り(bronze は `manage_iceberg`、silver は
   `provision-silver-tables`)、過去分を `--from-month` で取り込む。定期実行と重ならない時間に行う。
3. PR 2: `supply-demand-pipeline.yml` の既定の会社に 4 社を足す。

実施記録(2026-12-18): 手順 2 は 07:50〜08:28 JST に実施。取得は東北 33 か月(202611・202612 は未公表)、北陸 34、中国 35、四国 34。silver の行数は 4 社とも日数 × 48(中国・四国は最終日が途中まで)で、重複と日付の欠けは無し。東北の raw → bronze が 1 回途中で止まったが、再実行で残りが入った。手順 3 は本 PR。

### 受け入れ条件

1. `uv run nox` が成功する。
2. 4 社の設定(エリア番号、URL、開始月)と、東北だけ 3 か月さかのぼることを、テストで固定する。
3. 未公表の扱い: 最新側の無い月は `not_published`、途中の抜けとすべて無い場合は `failed`(テスト)。
4. 全 8 社のスキーマ CSV が同一(既存のテストが全社を回る)。
5. (実機)4 社の過去分を dev に取り込み、silver の行数が日数 × 48 で、日ごとの欠けと重複が無い。
