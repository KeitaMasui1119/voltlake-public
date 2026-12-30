# でんき予報(power_usage)を北陸から中部・沖縄へ広げる

Status: approved

関連: issue #141(未調査の電力会社)、#137(でんき予報の拡張)、`docs/architecture/data_model.md` §3.1、
`docs/design/area-supply-demand.md`(別形式の月別ファイル `eria_jukyu`)。

## 背景

北陸の `power_usage_hokuriku`(日別スナップショット `juyo_05_YYYYMMDD.csv`)は、需要の実績と予想、供給力、
**5 分値の需要と太陽光の実績**を持つ。`eria_jukyu`(30 分、電源別)には無い粒度と予想値で、他エリアにも欲しい。

2026-11-28 の調査で、中部(`juyo_04_YYYYMMDD.csv`)と沖縄(`juyo_10_YYYYMMDD.csv`)が同じレポートを出していると分かった。
3 社の 2026-11-27 のファイルは、どれも 343 行で、ブロックの順序と行数が同じ。既存の北陸のパーサー(`parse_snapshot`)が、
**両社のファイルを変更なしで読めた**(日次まとめ 44 項目、1 時間 98、5 分 578。0 時の需要: 北陸 281、中部 1,364、
沖縄 72 万kW)。中部の 2019-04 の月別 ZIP の中身も、同じブロック構造で読めた。東京・関西・九州は別形式なので対象外。

## 設計

**既存を会社の設定で回す**(ユーザー確認済み)。重複コードを作らない。**北陸のテーブル名・raw のキー・データセット名・
コマンド名は変えない**(保存済みのデータと手順がそのまま使える)。

### 会社の設定(`src/pipeline/power_usage/power_usage_common.py`)

| area | NN | 日別の URL | 最古の日 | 過去分 |
|---|---|---|---|---|
| hokuriku | 05 | `https://www.rikuden.co.jp/nw/denki-yoho/csv/juyo_05_{YYYYMMDD}.csv` | 2020-12-31(2026-12-30 に確認。それ以前は 404) | 日別のみ |
| chubu | 04 | `https://powergrid.chuden.co.jp/denki_yoho_content_data/juyo_04_{YYYYMMDD}.csv` | 2019-04-01 | 日別は 2024-09-23〜。それ以前は月別 ZIP `.../download_csv/{YYYYMM}_power_usage.zip` の `{YYYYMM}_power_usage/{YYYYMMDD}_power_usage.csv` |
| okinawa | 10 | `https://www.okiden.co.jp/denki2/juyo_10_{YYYYMMDD}.csv` | 2016-04-01(200 を確認。下限は未確認) | 日別のみ |

行は `area` と `area_no`、URL、最古の日、任意の ZIP を持ち、`dataset_name`(`power_usage_<area>`)、`object_prefix`
(`raw/power_usage/<area>`)、ファイル名(`juyo_NN_YYYYMMDD.csv`)、テーブル名、スキーマのパスを導く。
北陸の値は、以前のモジュールの定数と同じ(テストで固定)。

### 層ごと

- **raw**(`source_to_raw_power_usage.py`、旧 `..._hokuriku.py` を改名): `PowerUsageScraper(area)`。中部の 2024-09-23 より
  前の日は、日別 URL が **404 のときだけ**月別 ZIP から取り出す(500 などは失敗のまま)。ZIP はスクレイパーの中で月ごとに
  1 回だけ取る。取り出した CSV は、日別と同じキー名で保存する(bronze から見て区別が無い)。metadata の `source_url` は
  `ZIP の URL!メンバー名`。
- **bronze**(`raw_to_bronze_power_usage.py`): `parse_snapshot` は変えない(ブロックの順序と位置で読み、見出しの文字には
  依存しない)。テーブル名を `area` から作る。`catalog_name` は必須にした(直書きの `dlh_dev` を削除)。
- **silver**(`bronze_to_silver_power_usage.py`): bronze の場所を `table_location()` で導く(直書きの
  `s3://jp-power-grid-dev/...` 3 つと `dlh_dev` を削除。`tests/test_no_hardcoded_environment_names.py` の表からも外した)。
- **CLI**(`cli/commands/power_usage.py`): 会社の表から 3 コマンドずつ生成。北陸の 3 コマンドは名前・引数・既定値とも不変。
- **スキーマ CSV**: 中部・沖縄の 3+3 本を、北陸と同一内容で足す。**会社間で同一であること**をテストで守る。

定期実行は、当初は行わなかった。2026-12-05 から `docs/design/power-usage-scheduled-pipeline.md` のとおり毎日実行する。

## 北海道・東京の追加(2026-12-18)

TDGC のリンク集(各社のでんき予報へのリンクのみ)から、未対応の会社を 1 社ずつ確かめた。**日別スナップショット
`juyo_NN_YYYYMMDD.csv` を過去日まで取れるのは北海道だけ**。

| 会社 | 結果 | 理由 |
|---|---|---|
| 北海道 | 追加 | `juyo_01` が既存と同じ形式(343 行、ブロック構成・見出しとも同じ)。日別 URL に残るのは直近 1 日ほど(2026-12-18 朝に 12-17 は 200、12-16 以前は 404)。過去分は四半期 ZIP。今期の ZIP にも前日分まで入り、日別と同じ日の中身はバイト単位で同一だった |
| 東京 | 追加 | 月別 ZIP `https://www.tepco.co.jp/forecast/html/images/YYYYMM_power_usage.zip`(2022-04〜、メンバー `YYYYMMDD_power_usage.csv`)。ページに載っていない日別 URL `.../images/juyo_03_YYYYMMDD.csv` も 2024-04 以降は 200(2023-04 以前は 404)。同じスナップショット(343 行)だが、5 分表だけ 3 つ目の値(太陽光の対需要比 %)が付く |
| 東北 | 対象外 | 年別 `juyo_YYYY_tohoku.csv`(2016〜)と四半期別(〜2023 年度)の `DATE,TIME,実績(万kW)` のみ。1 時間の需要実績だけで、予測・供給力・5 分値・太陽光が無く、日別のスナップショットでもない。需要の実績は `occto_area_demand_actuals` と `area_supply_demand` にある。取り込むなら別データセット |
| 四国 | 対象外 | `juyo_08` は「本日分」の 1 ファイルのみ(前日は 404)。履歴は年別 `juyo_shikoku_YYYY.csv` の `DATE,TIME,実績,供給力想定値`(1 時間値)で、毎回年ごと取り直しになる。D-7..D-1 の方式に合わない。夜に当日分を撮る別設計なら取れる(別タスク) |
| 九州 | アクセスしない | 利用規約がプログラム取得を禁止している(別ソースは OCCTO) |

利用条件: 北海道(`/network/using/legal.html`)・東京(`/legal/`)・四国も「個人の私的利用を超える複製等は禁止」で、プログラム取得の禁止は
無い。robots.txt は無い(404)。北陸・中部・沖縄と同じ扱いで、個人の分析に留め、実ファイルは公開リポジトリに入れない。

設計:

| area | NN | 日別の URL | 最古の日 | 過去分 |
|---|---|---|---|---|
| hokkaido | 01 | `https://denkiyoho.hepco.co.jp/area/data/juyo_01_{YYYYMMDD}.csv` | 2021-04-01 | 四半期 ZIP `.../area/data/zip/{YYYYMM}-{MM}_hokkaido_denkiyohou.zip`(例 `202504-06`)の `juyo_01_{YYYYMMDD}.csv` |
| tokyo | 03 | `https://www.tepco.co.jp/forecast/html/images/juyo_03_{YYYYMMDD}.csv` | 2022-04-01 | 月別 ZIP `.../images/{YYYYMM}_power_usage.zip`(202203 は 404)の `{YYYYMMDD}_power_usage.csv` |

- ZIP の単位を月から期間へ一般化した(`zip_months`: 中部は 1、北海道は 3。URL の `{period}` は 1 なら `YYYYMM`、3 なら
  `YYYYMM-MM`)。中部の挙動は変えない。
- **ZIP に切り替える条件**: 中部は「`daily_files_from` より前の日、かつ日別が 404」。北海道は日別の残る期間が動く
  ので `daily_files_from` を持たず、「日別が 404」だけで ZIP に切り替える。中部の第 1 回レビュー(ZIP の古い版を黙って取り込む
  懸念)は北海道には当たらない: 日別が消えた日の唯一の情報源が ZIP で、日別と同じ日の内容は一致していた。ZIP に
  その日が無ければ失敗にする。404 以外(500 など)は ZIP に行かず失敗のまま。
- **東京**: 日別・ZIP の切り替えは北海道と同じ(`daily_files_from` を持たず、日別が 404 なら月別 ZIP)。日別 URL はページに載っておらず、パターンから見つけたもの(2026-12-18 に 2024-04-01 まで 200 を確認)。公開に載っている ZIP(月 1 本、今月分は前日分まで)が、日別の消えた日の確かな情報源。ZIP の古い版を取り込む懸念は、北海道と同じ理由で当たらない。
- **東京の 5 分表の 3 つ目の値**(太陽光の対需要比 %): 太陽光実績を需要で割って小数点以下を切り捨てた値(2026-12-01 と 12-17 の 576 行で、割り算の結果との差は 1 未満)。2 つの値から計算し直せるので**保存しない**。bronze は、5 分表の各行の後ろにある値を読んで捨てる(`PowerUsageArea.interval5_ignored_columns`、東京は 1)。それ以外の余分な値は、これまでどおり失敗にする。当初は 5 分表に列を足す案(既存の全社に 288 列ずつ)を考えたが、導出できる値のために全表を変えるのは割に合わない。
- **東京の公開タイミング**: 前日分を 6 時頃に載せ、18:30 頃に精査して差し替える(ページの注記)。10:10 JST の実行が取るのは速報版のことがあり、確定版は翌日以降の D-7 の重なりで取り直す(ハッシュが変われば新しいスナップショットになり、Silver は新しい `file_updated_at` を採る)。
- 最古の日 2021-04-01 は ZIP の掲載範囲(ページには 2016-04 以降とあるが、ZIP は 2021-04 から)。
- 日別が 1 日分しか残らないので、毎日の D-7..D-1 のうち 6 日は ZIP から取る(今期の ZIP は約 150KB で、期間ごとに 1 回だけ取得する)。
- 定期実行(`power-usage-pipeline.yml`)の既定の会社には、テーブル作成と過去分の取り込みのあとに加えた(2026-12-18、別 PR)。それまでは `areas` 入力で指定できるだけにしていた。(以下は加える前の方針)テーブル作成と過去分の取り込み(マージ後、了解を得て手で行う)のあとに、別の小さな PR で既定に加える。

## 実装メモ(計画からの逸脱)

- **スキーマ CSV の置き場**: 計画では `configuration/iceberg/schema/{bronze,silver}/power_usage/` に集める予定だったが、
  `CLAUDE.md` の「データセットごとに 1 フォルダ」の規則に合わせ、`power_usage_<area>/` の会社ごとのフォルダにした。
  北陸の既存ファイルは動かしていないので、北陸の `--schema-dir` の既定値も変わらない。
- **実ファイルはコミットしない**: 中部の利用条件に「私的使用以外の複製は不可」とあるため。北陸と沖縄も私的使用を
  超える複製を認めていない(2026-12-17 確認)ので、北陸のフィクスチャも、実ファイルの形式のまま数値を作り替えた合成データ
  (`tests/fixtures/power_usage_hokuriku/`)に替えた。中部・沖縄は、その北陸のフィクスチャの見出し行だけを、両社(と 2026 年の北陸)の書き方に差し替えたテストで、見出しに依存しないことを固定した。
  実ファイルで読めることは、2026-11-28 に手で確認した(背景を参照)。

## 北陸の一括投入の取り直し(2026-12-30)

北陸の 2020-04-01〜2025-12-12(2,082 日)は、2026-08-15 に手元の CSV を一括投入したもので、**中身はすべて沖縄のでんき予報だった**
(`docs/design/gold-dbt.md`)。ユーザーの判断で取り直す。

- **取り直せるのは 2020-12-31〜2025-12-12 の 1,808 日。** サイトの日別ファイルは、それより前が 404。日付の選択欄は 2021-04-01 からで、
  それより前のファイルはいつ消えてもおかしくない。34 日分の見本は、すべて今のパーサーで読めた。
- **Silver は、誤った一括投入分を読まない。** 会社の表に `rejected_loads`(raw のキーの `ingested_at` の先頭)を足し、北陸に `20260815T` を
  書く。取り直すだけでは直らない日がある: Silver は同じ日のファイルのうち更新時刻の新しい方を採るが、沖縄のファイルのほうが新しい日が
  15 日ある(2022-05-05 など。北陸は翌日 08:00、沖縄はふつう 00:13 だが、後から直した日がある)。順位の付け方は全社の規則なので変えない。
- **Raw と Bronze は消さない**(追記だけの層で、何が入ったかの記録になる)。
- 取り直しは `power-usage-pipeline.yml` の手動実行で、期間を分けて行う(1 日あたり約 4〜5 秒、1 回の制限は 60 分)。
- **2020-04-01〜2020-12-30 の 274 日は取り直せない。** 期間を指定しない Silver の
  作り直しでも、この 274 日の沖縄の値は残る(置き換える範囲は、読めた行の最初の日から最後の日まで)。消すには、期間を指定して作り直す。
- **274 日分の Silver は消す**(2026-12-30、ユーザーの判断)。`power-usage-pipeline.yml` の手動実行に `silver_from_date` を足し、
  `from_date = to_date = 2020-12-31`、`silver_from_date = 2020-04-01` で流す。Silver は 2020-04-01〜2020-12-31 を置き換え、正しいファイルの
  ある 2020-12-31 だけが残る。前の日を消す入力なので、会社を 1 つだけ指定したときしか使えず、`from_date` より後の日付は受け付けない。

受け入れ条件:

1. 同じ日に一括投入分と正しいファイルがあるとき、一括投入分の更新時刻が新しくても、Silver は正しいファイルを採る(テスト)。
2. `rejected_loads` のない会社の Silver は変わらない(テスト)。`silver_from_date` を指定しない実行の Silver の範囲は、今までと同じ(テスト)。
3. (本番)取り直した 1,808 日が、1 時間 24 行、5 分 288 行、日次 1 行になり、OCCTO のエリア別需要(2024-04-01 以降)の北陸と一致する。
4. 早い日から Silver を作り直すと、正しいファイルのない日だけが消え、ほかの日は変わらない(テスト)。(本番)2020-04-01〜2020-12-30 が 0 行になり、
   Raw と Bronze の行数は変わらない。

本番の結果(2026-12-30。3 と 4 を満たした):

- 1,808 日の 1 時間値と 5 分値(564,096 行)は、取り直した raw のファイルと全行一致した。日次も 1 日 1 行。OCCTO の値がある 14,904 時間の
  99% は北陸の値と 10 MW 以内で、沖縄の値に近い時間は無い。
- 続けて、一度も取り込んでいなかった 2025-12-13〜2026-11-26 の 349 日も取り込んだ(ユーザーの判断)。108,888 行が raw と全行一致した。
  Silver は 2020-12-31〜2026-12-28 の 2,189 日が、抜けなくそろった。
- 274 日分は Silver の 3 つの表とも 0 行になった(run 52671051717)。この期間の Bronze(表ごとに 275 行)と raw の記録(274 件)は変わらない。

## 既知のリスク

- **改名の波及**: モジュール名が変わった。import していたのは CLI とテストだけ。北陸のデータ・キー・テーブル名は不変。
- **中部の ZIP のメンバー名**: `YYYYMM_power_usage/YYYYMMDD_power_usage.csv`。2019-04、2024-08、2024-09、2026-11 の ZIP で
  同じだった。
- **各社の利用条件**: 中部は私的使用以外の複製・二次利用は不可。北陸・沖縄も私的使用を超える複製を認めていない
  (2026-12-17 確認)。個人の分析に留め、再配布しない。
- **取り込みログは排他なし**(既存の制約)。手動実行は JMA の窓と JEPX の 13:20 / 21:20 JST を避ける。

## タスク

- [x] 設計メモ(このファイル)
- [x] 会社の設定(`power_usage_common.py`)と、北陸の値が不変であることのテスト
- [x] raw / bronze / silver / CLI の改名と、会社の設定での駆動
- [x] 中部の月別 ZIP のフォールバックとテスト
- [x] スキーマ CSV(中部・沖縄)と同一性のテスト、直書きのラチェットの更新
- [x] README §8、`CLAUDE.md`
- [ ] 実機で、中部(日別の日と ZIP の日を 1 日ずつ)と沖縄 1 日を dev に取り込む。北陸を 1 日取り直して、何も増えないことを確認する

## 受け入れ条件(2026-11-28 の変更)

1. `uv run nox` が成功する。改名前からある北陸のテストが、内容を変えずに通る(import と、会社を渡す部分だけを変えた)。
2. 北陸の設定値(URL、キー、データセット名、テーブル名、スキーマのパス)が、以前の定数と同じ(テストで固定)。
3. 中部の 2024-09-23 より前の日は月別 ZIP から取り、ZIP は月ごとに 1 回だけ取得する。404 以外では ZIP に切り替えない。
4. 3 社のスキーマ CSV が同一(テストで固定)。
5. (実機)中部・沖縄の 1 日分が、silver で 1 時間 24 行、5 分 288 行、日次 1 行になる。北陸の取り直しで、北陸の表に何も増えない。

## レビュー指摘

### 第1回 (2026-11-28) — VERDICT: changes-requested

- スコープ: `git diff -M main...HEAD` の全体(会社の設定、改名した raw / bronze / silver、CLI、中部・沖縄のスキーマ CSV、
  改名したテストと新しいテスト、`tests/test_main_cli.py`、直書きのラチェット、README、`CLAUDE.md`、本設計書)。範囲外: なし。
- 品質ゲート: `uv run nox` 全成功(lint、format_check、typecheck、test 921 件、worker、audit)。`AGENTS.md` は無い。

**指摘**

1. **blocking** — `src/pipeline/raw/source_to_raw_power_usage.py:101`
   > Chubu falls back to a monthly ZIP on any 404, including dates on or after 2024-09-23. The design limits ZIP fallback to earlier dates. If a recent daily file is temporarily unavailable but the monthly ZIP contains an older copy of that member, the scraper can ingest stale data for the requested date instead of failing. Gate ZIP fallback on the target date being before 2024-09-23.

   対応状況: 対応済み(第2回で再確認)。`PowerUsageArea` に `daily_files_from`(日別ファイルがある最初の日。中部は
   2024-09-23)を足し、`monthly_zip()` はその日以降に `None` を返す。最近の日が日別 URL で 404 なら、ZIP を見ずに失敗する。
   テスト: 境界の日(2024-09-22 は ZIP あり、2024-09-23 は無し)と、2026-11-27 が 404 のとき ZIP を要求しないこと。

**受け入れ条件**: 1〜4 はテストで確認済み(2 は設定とテストで裏付け、保存済みのデータでの確認は実機待ち)。5(実機)は未実施。

**Codex が検証できなかったこと**: 受け入れ条件 5。北陸の挙動が保存済みのデータでも変わらないことの、実機での確認。

**前回の修正への判断**: 初回のため無し。

**Claude Code の追記**

- 指摘 1 は妥当。設計書の「2024-09-23 より前の日は、404 のときだけ ZIP」という文面と、実装(日付を見ずに 404 なら ZIP)が
  食い違っている。月別 ZIP は日別ファイルより更新が遅い可能性があり、最近の日に ZIP の古い版を取り込むと、同じ日の
  raw に古い版と新しい版が混ざる(bronze は `file_updated_at` の新しい方を採るので、最終的な値は直るが、黙って古い版を
  取り込むのは望ましくない)。会社の設定に「日別ファイルがある最初の日」を持たせ、それより前の日だけ ZIP に切り替える。
- Status は blocking が 1 件あるため `changes-requested`。Codex の VERDICT と一致。

### 第2回 (2026-11-28) — VERDICT: approved

- スコープ: 第1回の修正(HEAD の 1 コミット)と、それを含む `git diff -M main...HEAD`。範囲外: なし。
- 品質ゲート: `uv run nox` 全成功(test 923 件)。

**指摘**: なし。

**前回の修正への判断(Codex)**: 指摘 1 は解決。中部の月別 ZIP は 2024-09-23 以降の日には使われず、最近の日の 404 は
ZIP を要求せずに失敗する。境界と最近の 404 のテストが、その挙動を覆っている。修正による新しい問題は無い。

**Codex が検証できなかったこと**: 受け入れ条件 5(実機)。

**Claude Code の追記**: Status は blocking が無いため `approved`。Codex の VERDICT と一致。

### 第3回 (2026-12-18) — Codex: changes-requested / Status: changes-requested(第4回で解消)

対象: 北海道・東京の追加(「北海道・東京の追加」の節)。`git diff main...HEAD`。
ゲート: `uv run nox` 全成功(test 1578 passed。format_check は `nox -s fmt` の後に成功)

| # | 重要度 | 箇所 | 指摘(要約) | 対応 |
|---|---|---|---|---|
| 1 | blocking | `.github/workflows/power-usage-pipeline.yml:112` | 定期実行の既定の会社(北海道・東京を入れない)と、手動の `areas` 入力に全社が通ることを確かめるテストが無い | 済(第4回で確認)。`tests/test_power_usage_workflow_areas.py` を追加 |

> No test exercises the scheduled workflow's default areas or confirms that Hokkaido and Tokyo are accepted as manual inputs.

未検証: 実ファイルでの読み取り(北海道 1 日、東京 1 日と 2022-04 の ZIP 30 日分で 44 / 98 / 578 件)は 2026-12-18 に手で確認した。テストには残していない(実ファイルはコミットしない)。受け入れ後の実機確認(取り込み)はマージ後。

### 第4回 (2026-12-18) — Codex: approved / Status: approved

対象: 第3回の指摘 1 の修正(テストの追加のみ)。ゲート: lint・format_check 成功、追加の 2 件 passed。
指摘: なし。指摘 1 は解決。正規表現が空振りで通ることはない(一致を必須にしている)。

### 第5回 (2026-12-30) — Codex: approved / Status: approved

対象: 「北陸の一括投入の取り直し」の節(`rejected_loads`)。`git diff ce26f19 9ae9c31`。
ゲート: 全成功(2025 passed、coverage 92%)

| # | 重要度 | 箇所 | 指摘(要約) | 対応 |
|---|---|---|---|---|
| 1 | advisory | 本設計書の 274 日の項 | 「全期間の Silver を作り直すと 274 日が消える」は誤り。期間を指定しないときの置き換え範囲は、読めた行の日付から決まるので、2020-12-31 より前の行は残る | 済(記述を直した) |

未検証: 受け入れ条件 3(本番)。取り直しの後に確かめる。→ 確かめた(「本番の結果」)。

### 第6回 (2026-12-30) — Codex: approved / Status: approved

対象: 手動実行の `silver_from_date`(274 日分の Silver を消すため)。`git diff 8530edd 516627c`。
ゲート: 全成功(2075 passed、coverage 91%)

指摘なし。未検証: 受け入れ条件 3 と 4 の本番の部分。実行の後に確かめる。→ 確かめた(「本番の結果」)。
