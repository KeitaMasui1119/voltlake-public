# 電力需給オーケストレーター(power_usage / supply_demand_actuals)

Status: approved

関連: issue #140、`docs/tasks/tasks.md` §1・§5、`docs/design/power-usage-areas.md`、
`src/orchestration/pl_occto_unit_generation_actuals.py`(雛形)。

## 背景

power_usage(北陸・中部・沖縄)と supply_demand_actuals(東北・中国・四国)は、Raw → Bronze → Silver が
個別コマンドとしてしか動かなかった。1 回の実行で通せず、定期実行に載せられない。JEPX・OCCTO・JMA と
同じ形のオーケストレーターを、2 つのデータセット系統に 1 本ずつ作る。area_supply_demand(月次ファイル)は対象外。

## 設計

- **会社ごとではなく系統ごとに 1 本**。会社は引数(`--area` / `--company`)で選ぶ。会社テーブル
  (`pipeline.power_usage.power_usage_common.AREAS`、`pipeline.supply_demand_actuals.supply_demand_actuals_common.SDA_COMPANIES`)を既存 CLI と共有する。
- `SdaCompany` / `SDA_COMPANIES` は `cli/commands/supply_demand.py` から `pipeline/supply_demand_actuals/supply_demand_actuals_common.py` に移した。
  orchestration 層が CLI 層を import しないため。
- `resolve_silver_target_date_window` / `describe_silver_scope` は OCCTO から `orchestration/pipeline_result.py` に移し、共用する。
- 戻り値は `list[PipelineStepResult]`。run 全体を 1 つの `execution_id` で貫き、`record_pipeline_run()` で
  `metadata.pipeline_run_log` に記録する。失敗ステップがあれば CLI は終了コード 1。

### 流れ

| | power_usage | supply_demand_actuals |
|---|---|---|
| Raw | 日ごと(1 日 1 ファイル) | **年ごとに 1 回**(年次 CSV が日々伸びる) |
| Bronze | 日ごと、ingestion log から未処理の最新を解決 | 日ごと、ingestion log から**その年の最新**を解決(`require_unprocessed=False`) |
| Silver | 範囲全体で 1 回(`writes` の 3 テーブル分の行数を detail に記録) | 範囲全体で 1 回 |
| run log の名前 | `power_usage_<area>` | `supply_demand_actuals_<company>` |

- Silver の対象は、取り込んだ範囲が既定。`--silver-from-date/--silver-to-date` で上書き、`--silver-all-dates` で全期間。
  `--silver-all-dates` と範囲指定の併用は使用エラー。
- Bronze が「該当なし」のとき:power_usage は `ValueError`、SDA は 0 行または snapshot なし。いずれも SKIPPED として続行する。

## タスク

- [x] 会社テーブルを pipeline 層に移す(`supply_demand_actuals_common.py`)
- [x] silver 窓の解決関数を `pipeline_result.py` に移す
- [x] `pl_power_usage.py` / `pl_supply_demand_actuals.py`
- [x] CLI(`run-power-usage-orchestrator` / `run-supply-demand-actuals-orchestrator`)
- [x] 単体テスト
- [ ] 実データでの 1 回実行(下の「確認」)
- [ ] `docs/tasks/tasks.md` の更新

## 受け入れ条件

1. 1 回の実行で、対象日の Raw → Bronze → Silver が流れ、各ステップが `metadata.pipeline_run_log` に残る。
2. 範囲指定時、power_usage は Raw/Bronze が日ごと、SDA は Raw が年ごと・Bronze が日ごと、Silver はどちらも 1 回。
3. 全層とrun logが同じ `execution_id` を使う。
4. 失敗ステップがあれば CLI は終了コード 1。
5. 既存の OCCTO / JEPX / JMA の挙動とテストは変わらない。
6. `uv run nox` が全成功。

## 範囲外(別 issue)

- Silver の行数検証(`verify_silver_row_counts`)。両系統の silver 関数は staged / expected 件数を返さないため、
  今回は written 件数を detail に残すだけにした。
- 定期実行(GitHub Actions / Worker)への組み込み。power_usage は後から対応した
  (`docs/design/power-usage-scheduled-pipeline.md`)。
- `docs/tasks/tasks.md` §1 の「会社ごとのオーケストレーター」の残り(東京電力、未調査の会社)。

## 確認

- 単体:`tests/orchestration/test_power_usage_pipeline_orchestrator.py`、
  `tests/orchestration/test_supply_demand_actuals_pipeline_orchestrator.py`、`tests/test_power_demand_orchestrator_cli.py`。
- 実データ(未実施):`restore-catalog --force` の後、前日分で
  `run-power-usage-orchestrator --area hokuriku`、`run-supply-demand-actuals-orchestrator --company tohoku`。
  run log にステップが残ることを見る。JEPX(13:20 / 21:20 JST)・OCCTO(16:40 JST)の前後 30 分は避ける。

## 実装メモ

- 設計からのずれはない。`_raw_step_result` は SDA / power_usage で別々に持つ(結果型が別のため)。
- `tests/test_main_cli.py` の `EXPECTED_COMMANDS` に 2 コマンドを追加した。

## レビュー指摘

### 第1回 (2026-12-04) — Codex: changes-requested / Status: changes-requested
ゲート: `uv run nox` 全成功 (1091 passed)

| # | 重要度 | 箇所 | 指摘（要約） | 対応 |
|---|---|---|---|---|
| 1 | blocking | src/cli/dates.py:59 | `--silver-to-date` だけを渡すと値は解釈されるが無視され、既定の取り込み範囲で silver が走る | 済（第2回で確認）: `parse_silver_window` が `--silver-to-date` 単独を使用エラーにした。OCCTO は未変更 |
| 2 | blocking | src/orchestration/pl_power_usage.py:103, pl_supply_demand_actuals.py:145 | Raw / Bronze で例外が出ると `record_pipeline_run()` に届かず、失敗した実行が run log に残らない（受け入れ条件 1 を失敗時に満たさない） | 済（第2回で確認）: 例外を `failed` ステップとして記録し `record_pipeline_run()` を呼んでから再送出する。OCCTO は未変更 |

> #1: "A `--silver-to-date` value is parsed but has no effect unless `--silver-from-date` is also supplied."
> #2: "Exceptions from raw or bronze work escape before `record_pipeline_run()` is called."

未検証: 受け入れ条件 1 の実ストレージ / Iceberg での確認、条件 3 の実書き込みと永続化された run log での確認（テストは境界をスタブしている）。実データでの実行は未実施。
Codex の補足: `docs/tasks/tasks.md` の更新が未チェックのため、実装メモの「設計からのずれはない」はそのタスクを含んでいない。
Claude の見解: 2 件とも再現する指摘で、同意する。#1 は `resolve_silver_target_date_window`（OCCTO と共用）の既存の意味に由来し、OCCTO の CLI にも同じ挙動がある。#2 も OCCTO の `run_occto_orchestrated_pipeline` と同じ形で、既存パターンの踏襲だった。新規 2 本では直す。OCCTO 側を同時に直すかは別途判断が要る。
Codex の全出力: `/tmp/tmp.CIrXdZk1UR.codex-review.md`

### 第2回 (2026-12-04) — Codex: approved / Status: approved
ゲート: `uv run nox` 全成功 (1097 passed)

第 1 回の blocking 2 件の修正を再レビュー。2 件とも解消済みで、新しい指摘はない（上の表の 対応 欄に反映）。

未検証: 実ストレージ / Iceberg での実行（受け入れ条件 1・3）。`/ship` の前に「確認」の手順で 1 回実行する。
Codex の補足: `KeyboardInterrupt` / `SystemExit` は `except Exception` の対象外で run log に残らない。受け入れ条件の範囲外のため指摘にはしていない。
Codex の全出力: `/tmp/tmp.nyvSJCgzUu.codex-review.md`（第 1 回は `/tmp/tmp.CIrXdZk1UR.codex-review.md`）
