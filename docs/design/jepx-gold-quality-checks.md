# JEPX Gold データ品質モニタリング

Status: approved

関連: `docs/tasks/tasks.md` §9、`docs/tasks/plan_jepx_gold.md` §5。

## 背景

Silver に quarantine が無いため、Bronze/Silver を通った不正な行は Gold でしか見つからない。
従来の Gold は `count_incomplete_days` が warning を出すだけで、構造化された結果も失敗経路も無かった。
「0行で成功」が最も危険な失敗なので、§9 の実装時に実測した不変条件を、再実行できるチェックにする。

## 設計

- 新モジュール `src/pipeline/gold/quality_jepx_spot_price.py`。Gold の3テーブルを読むだけで書き込まない。
- 各チェックは `QualityCheckResult(name, status, detail, expected, actual)` を返し、例外にしない
  （1回の実行で全問題を報告するため）。status は `pass` / `warn` / `fail`。
- DuckDB は `create_duckdb_connection` と `iceberg_scan_relation` 経由で読む（手書きの `iceberg_scan` 禁止）。
- 新 CLI `check-jepx-gold`（`backs_up_catalog=False`）。fail があれば終了コード1、warn のみなら0。

### チェック項目

| チェック | 内容 | 重大度 |
|---|---|---|
| not_empty | daily / profile / area_spread が各1行以上。空なら他のチェックは行わない | fail |
| time_code_completeness | daily の `time_code_count <> 48` が0行 | fail |
| 3テーブル整合 | area_spread 行数 = daily `sum(time_code_count)`、profile `sum(observation_count)` = area_spread 行数、`is_split` 行数 = daily / profile の分断数 | fail |
| area_day_gaps | 日付×エリアの欠損が、既知停止（東京 2011-03-15〜05-31、北海道 2018-09-07〜09-26）だけ | fail |
| freshness | 最新受渡日が今日（JST）から `--max-age-days`（既定3）以内 | fail |
| price_jumps | エリア別の日次平均価格の前日比が閾値（既定50円）超 | warn |

## タスク

- [x] チェック関数と `run_gold_quality_checks`、`run_jepx_gold_quality_check`
- [x] `check-jepx-gold` の CLI 登録とハンドラ
- [x] 単体テスト（`tests/pipeline/gold/test_quality_jepx_spot_price.py`）と CLI テスト（`tests/test_main_cli.py`）
- [x] `tasks.md` と `CLAUDE.md`（コマンド数 35→36）の更新

## 受け入れ条件

1. 空テーブル、47コマの日、行数不一致、分断数の不一致、未説明の欠損、古いデータが fail になり、
   既知停止と最新日が将来日（日前市場）の場合は pass になる。
2. 日次平均価格の急変は warn で、終了コードは0。fail があると終了コード1。
3. `uv run nox` が全セッション成功する。
4. dev の R2 に対する実行（読み取りのみ）で、整合性チェックが全て pass する。
   最新化前は鮮度が fail、最新化後は全て pass（実施済み、2026-11-19）。

## 実装メモ（設計からの逸脱）

- 設計時の計画にあった「`raw_ingestion_log` と Gold の突合」は実装していない。
  ingestion log は全データセットで共有され、年度×スナップショットの粒度が Gold と一致しないため、
  別途設計が要ると判断した。`tasks.md` に未実装として記録済み。
- orchestrator への配線もしていない。`--run-gold-step` は #148 で Python の Gold 実装を呼ぶものに
  なったが、品質チェックはまだ配線していない。
- 計画段階では設計書を書かずに実装を始めたため、この設計書は実装後に書いている。

## レビュー指摘

### 第1回 (2026-11-19) — VERDICT: changes-requested

- スコープ: `quality_jepx_spot_price.py`、その単体テスト、`cli/commands/jepx.py`、`tests/test_main_cli.py`、
  `tasks.md`、`CLAUDE.md`、本設計書。範囲外: なし。
- 品質ゲート: `uv run nox`（lint / format_check / typecheck / test / worker / audit）全て成功、806 passed。
  dev R2 への読み取り実行も済み（整合性は全 pass、鮮度は最新化前 fail → 最新化後 pass）。

**指摘**

1. **blocking** — `src/pipeline/gold/quality_jepx_spot_price.py:218`
   > `area_day_gaps` builds its expected dates from dates already present in `daily`. If every area is
   > missing for one delivery date, that date is omitted from the grid and the gap passes undetected.
   > For example, deleting all rows for a date while leaving surrounding dates intact can pass this
   > check; if the remaining tables agree and the newest date is recent, the overall check can pass too.

   対応状況: 対応済み（第2回で再確認）。期待する日付を `generate_series(min, max, 1日)` で作る
   ようにし、全エリアが欠ける日も検出する。回帰テスト
   `test_a_date_missing_for_every_area_fails_the_gap_check` を追加（修正前は FAIL を確認）。
   将来日の鮮度ケースのテスト `test_a_future_newest_date_passes_freshness` も追加。
   `uv run nox` 全成功（808 passed）、dev R2 の実データでも `area_day_gaps` は 0 件のまま。

**受け入れ条件（Codex の判断）**

- 1: 一部のみ検証。全エリアが欠ける日付は検出できない（上記指摘）。将来日の最新日が pass になる点は
  実装上は成り立つが、テストでは覆っていない。
- 2, 3, 4: 検証済み。

**Codex が検証できなかったこと**: 追加の手動確認は無し。将来日の鮮度ケースがテスト未カバー。

**前回の修正への判断**: 初回のため無し。

**Claude Code の追記**

- 指摘は妥当。期待する日付の集合を「`daily` にある日付」ではなく `min(delivery_date)` から
  `max(delivery_date)` までの連続した日付から作れば直る。既知停止は日付×エリアで除外済みなので、
  全エリアが停止する日が無い限り影響しない。
- 将来日の鮮度ケース（最新日が今日より後でも pass）はテストが無いため、修正と一緒にテストを足す。
- Status は blocking が1件あるため `changes-requested`。Codex の VERDICT と一致。

### 第2回 (2026-11-19) — VERDICT: approved

- スコープ: 第1回と同じ。範囲外: なし。
- 品質ゲート: `uv run nox` 全成功（808 passed）。dev R2 の読み取り実行は `area_day_gaps` 0 件、
  `freshness` pass、`price_jumps` warn 13 件（変化なし）。

**指摘**: なし（blocking / advisory とも無し）。

**前回の修正への判断（Codex）**: 第1回の指摘は解決。期待する日付が連続した範囲から作られるため、
全エリアが欠ける日も検出できる。約7,900日×9エリア（約71,000組）は DuckDB には小さい。既知停止の除外は
日付×エリア単位のままなので、停止期間中に他のエリアまで欠ける日は検出される。修正による新しい問題は無し。

**Codex が検証できなかったこと**: ゲートと dev R2 の実行は再実行せず、渡した結果に依拠した。

**Claude Code の追記**: Status は blocking が無いため `approved`。Codex の VERDICT と一致。
