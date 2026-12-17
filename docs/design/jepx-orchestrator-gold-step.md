# JEPX オーケストレーターの gold ステップを Python 実装にする

Status: approved(2026-12-12。Issue #148 が選択肢を残していたので、差し替えを選んだ)

関連: issue #148、`docs/design/jepx-scheduled-pipeline.md`、`docs/design/jepx-gold-quality-checks.md`、
`docs/design/jepx-gold-monthly-events.md`。

## 背景

`run-jepx-orchestrator --run-gold-step` は `dbt run --select tag:gold` を呼ぶ(`run_dbt_step()`)。
しかし `src/dbt/jepx_power/` にモデルは無く、Gold の実体は Python の
`run_silver_to_gold_jepx_spot_price()`(CLI は `ingest-jepx-silver-to-gold`)にある。
オーケストレーター経由では Gold が更新されず、フラグを立てると、モデルが無い dbt が空振りして成功する。
既定は無効なので、今は表に出ていない。

定期実行(`jepx-pipeline.yml`)は、オーケストレーターの後に `ingest-jepx-silver-to-gold` と
`check-jepx-gold` を別ステップで呼ぶ。この構成は変えない(ステップごとにログが分かれるほうが、
失敗した層を見つけやすい)。

## 決定

dbt を呼ぶ gold ステップを、Python 実装を呼ぶステップに**差し替える**。廃止はしない。

- 廃止すると、オーケストレーター単体では Silver までしか進まず、`silver_to_gold` のステップ名と
  run log の形(4 ステップ)が崩れる。
- 差し替えれば、同じ範囲・同じ `execution_id` で Gold まで 1 回の run として記録でき、
  Gold の書き込みにも Silver と同じ件数検証をかけられる。

### 動き

- `--run-gold-step`(既定は無効のまま)を付けると、Silver の直後に
  `run_silver_to_gold_jepx_spot_price()` を呼ぶ。
- **範囲は Silver と同じ**: Silver が再構築した会計年度(`--silver-all-fiscal-years` なら全期間)で Gold を
  作り直す。`execution_id` はオーケストレーターの run id を渡し、Gold の行と run log が結べるようにする。
- **件数の検証**: 次のどれかなら、ステップを `failed` にする(「0 行で成功」を成功にしない)。
  - Silver から JOIN した行が 0 で、Gold が何も書かれていない。
  - どれかのテーブルで、ステージングした行数と書いた行数が違う。
- **ステップが失敗したら**: 例外は既存の仕組みどおり、`failed` のステップとして run log に記録して再送出する。
- 無効のときは今までどおり `skipped`(詳細の文言だけ、dbt を指さないものに直す)。

### 削除するもの

dbt を呼ぶ経路は、ここ以外に無い(`grep` で確認した)。

- `run_dbt_step()` と、それだけが使う `subprocess` の import。
- オーケストレーターの引数 `dbt_project_dir`、`dbt_profiles_dir`、`dbt_full_refresh`、`gold_select`。
- CLI の `--dbt-project-dir`、`--dbt-profiles-dir`、`--dbt-full-refresh`、`--gold-select`、そのディレクトリの存在確認、
  `cli.defaults.DEFAULT_DBT_PROJECT_DIR`。

dbt のプロジェクト(`src/dbt/jepx_power/`)と `dbt-core` / `dbt-duckdb` の依存は残す(将来の gold 用。
`tests/test_jepx_dbt_boundary.py` と `tests/test_dbt_cli_imports.py` はそのまま)。

### 追加するもの

- オーケストレーターの引数 `gold_schema_dir`(既定は `DEFAULT_GOLD_SCHEMA_DIR`)、`silver_area_location`、
  `silver_base_location`(既定は `None` = カタログから導く。`bronze_location` と同じ考え方で、テストが
  moto のバケットを指せるようにする)。
- CLI は `--gold-schema-dir` だけ足す。場所の引数は CLI に出さない(必要になってから)。

### 破壊的変更

`--dbt-project-dir` などを渡していた呼び出しは、引数が無くなってエラーになる。リポジトリ内の呼び出しは
(ワークフローを含めて)どれも渡していない(`grep` で確認した)。

## タスク

- [x] 設計メモ(このファイル)
- [x] テスト(先に失敗を確認する)
- [x] `run_silver_to_gold_step()` と、オーケストレーター・CLI の変更、dbt 経路の削除
- [x] e2e で、オーケストレーターから Gold まで通す
- [x] ドキュメント(`docs/pipelines/jepx.md`、`tasks.md`、関連する設計書、ワークフローのコメント)

## 受け入れ条件

1. `--run-gold-step` で、Silver の直後に Gold の 5 テーブルが同じ範囲・同じ `execution_id` で書かれ、
   `silver_to_gold` が `success` になる。
2. 無効のときは `skipped` で、Gold に触れない。
3. Gold が 0 行、または件数が合わないときは `failed` になり、run log に残る。
4. dbt を呼ぶコードと引数が、リポジトリから無くなる(dbt のプロジェクトと依存は残る)。
5. `uv run nox` が全成功する。
