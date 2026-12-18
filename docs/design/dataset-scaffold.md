# 新規データセットの雛形（スケルトン）生成

Status: approved

関連: `docs/design/dev-prd-environment-separation.md`（バケット名・カタログ名の直書きの解消）、
`docs/tasks/tasks.md`（未実装の電力会社）。

## 背景

新しいデータセットを足すたびに、raw / bronze / silver / CLI / スキーマ CSV / テスト / ドキュメントの
新規約 8 ファイルと追記を手で作っている。需給実績の東北・中国・四国は 3 社分がほぼコピー&ペーストで、
すでに食い違いが出ている。

- ヘッダーのスキップ行数が違う（東北は 1、中国と四国は 2）。DATE のゼロ埋めも会社ごとに違う。
- `--object-key` のヘルプ文が、全社で東北の例のままになっている。
- 東京は、スキーマ CSV だけがあってコードが無い。provision は、このテーブルも作ってしまう。

東京電力、関西電力など、足す予定の電力会社が複数ある。足す前に、型を 1 か所に固定する。

制約として、バケット名（`jp-power-grid-*`、`src/` に 19 か所）とカタログ名（`dlh_dev`、17 か所）の直書きが、
dev / prd の分離の障害になっている（設計メモ参照）。**雛形は、これ以上直書きを増やさない。**
既存の直書きを解消する作業は、この設計の範囲外とする。

## 設計

### 範囲

- 対象は **暦年 CSV 型**の 1 つだけ。日付を指定できず、年ファイルを毎回まるごと取得する型で、
  手本は需給実績の東北。
- 範囲外: 日付キー型（北陸、OCCTO）、JSON 型（JMA）、既存 7 データセットのコードの変更、
  共通基底クラスへの抽出、既存の直書きの解消。

### 生成方式

- `tools/scaffold/` に、テンプレート（`*.tmpl`）と生成スクリプト `new_dataset.py` を置く。
  標準ライブラリの `string.Template`（`substitute`）だけを使い、新しい依存は足さない。
  欠けたキーはエラーになる。
- 呼び出し: `uv run python tools/scaffold/new_dataset.py --dataset <名前> --url-template <{year} を含む URL>
  [--encoding cp932] [--header-skip-rows 1]`
- `--dataset` は `DATASET_NAME` = テーブル名（アンダースコア区切り）。raw の `DATASET_NAME` が正で、
  bronze はそこから import する（CLAUDE.md の規則）。
- 既存のファイルがあれば、何も書かずに中止する。`--url-template` に `{year}` が無ければ拒否する。

### 生成するもの

| 種類 | パス |
| --- | --- |
| raw | `src/pipeline/raw/source_to_raw_<dataset>.py` |
| bronze | `src/pipeline/bronze/source_to_bronze_<dataset>.py` |
| silver | `src/pipeline/silver/bronze_to_silver_<dataset>.py` |
| スキーマ CSV | `configuration/iceberg/schema/{bronze,silver}/<dataset>/<dataset>.csv`（データセットごとに 1 フォルダ。JEPX や OCCTO と同じ） |
| CLI | `src/cli/commands/<dataset>.py`（`CommandSpec` 3 本: scrape / raw-to-bronze / bronze-to-silver） |
| テスト | `tests/pipeline/{raw,bronze,silver}/test_*_<dataset>.py` |

生成後に、手で足す箇所を標準出力にチェックリストとして出す（`commands/__init__.py` の import、
`tests/test_main_cli.py` の期待値、README、`data_model.md`、`infrastructures.md`、`tasks.md`、CLAUDE.md）。
これらは自動編集しない。壊れやすいため。

### 直書きしない作り

| 層 | 規則 |
| --- | --- |
| raw | `bucket_name` は必須引数。デフォルトなし |
| bronze | `catalog_name` は必須引数。デフォルトなし（既存の `"dlh_dev"` のデフォルトは踏襲しない） |
| silver | bronze の場所は定数にせず、呼び出し時に `table_location()` で導出し、`iceberg_scan_relation()` を通す |
| CLI | `--bucket` の既定値は `cli.defaults.DEFAULT_BUCKET`、`--catalog` は `add_catalog_arg()`。リテラルは書かない |
| テスト | ダミー名（`test-bucket`、`test_catalog`）を使う |

`table_location(catalog_name, namespace, table, environ)` は `common/iceberg/catalog.py` に足す小関数で、
既存の `warehouse_bucket()` を使い、`s3://<warehouse のバケット>/<namespace>/<table>` を返す。
設計メモの `VOLTLAKE_CATALOG` と `common/target_env.py` は、まだリポジトリに無いので、依存しない。
入ったときは、`table_location` と `cli/defaults.py` の中だけを直せば、生成コードは変わらない。

### 食い違いの再発防止

- ヘッダーのスキップ行数、DATE の正規化、列の対応表は、生成コードの冒頭の 1 か所にまとめ、`TODO` で目立たせる。
- `--object-key` のヘルプ文は、汎用の文面にする。
- 生成コードの列の対応表は、需給実績（DATE / TIME / 実績）を出発点にする。別の形式の CSV では、手で直す。

### 直書きを増やさないための機械的な守り（ラチェット）

`tests/test_no_hardcoded_environment_names.py` を足す。`src/**/*.py`の
`jp-power-grid|dlh_dev` を数え、ファイルごとの現状の件数を上限として持つ。

- 上限を超えたら失敗する（新しい直書き、または既存ファイルでの増加）。
- 減っているのに許可リストが古いままでも失敗する（下げ忘れ防止）。
- `cli/defaults.py`（単一の定義場所）と `cli/commands/storage.py`（`BucketPlan` は dev と prd の両方を作る意図的な記述）は、
  理由を書いて許可する。

### 道具の設定

`noxfile.py` の `PYTHON_PATHS` と `pyrightconfig.json` の `include` は、現状 `src` と `tests` だけなので、
`tools` を足す。カバレッジ（`--cov=src`）は変えない。生成スクリプトのテストは `tests/tools/` に置く。

## タスク

- [x] `table_location()` と単体テスト（`tests/common/iceberg/test_table_location.py`）
- [x] ラチェットのテスト（`tests/test_no_hardcoded_environment_names.py`）
- [x] テンプレートと `new_dataset.py`、単体テスト（`tests/tools/test_scaffold.py`、`tests/tools/conftest.py`）
- [x] `noxfile.py` と `pyrightconfig.json` に `tools` を追加
- [x] CLAUDE.md と README に、雛形の使い方を追記

## 受け入れ条件

1. サンプル名で生成すると、上表のファイルが揃い、すべて構文として正しい（`ast.parse`）。
2. 生成物とテンプレートに、`jp-power-grid` と `dlh_dev` が含まれない。
3. 既存のファイルがあるときは、何も書かずに中止する。`{year}` を含まない URL は拒否する。
4. ラチェットのテストが、現状の `main` と同じ状態で通る。わざとリテラルを 1 つ足すと失敗する。
5. `table_location()` が warehouse から導出し、未定義のカタログでは `ValueError` になる。
6. `uv run nox`（lint / format_check / typecheck / test）が成功し、カバレッジの下限 71% を下回らない。
7. 使い捨ての名前で、ブランチ上で雛形を生成して `uv run nox` が通ることを確認し、生成物を削除する（コミットしない）。

## 実装メモ（設計からの逸脱）

- スキーマ CSV のフォルダは `<dataset>`（データセットごとに 1 フォルダ）。計画段階では `--family` を持たせる案
  だったが、東北のような「会社ごとの共有フォルダ」を作る必要が、今の範囲（暦年 CSV の 1 データセット）には無いので見送った。
- 生成する bronze と silver は、`DATASET_NAME` を raw から import し、テーブル名とスキーマのパスをそこから作る
  （CLAUDE.md の規則どおり。データセット名の文字列が複数の場所に残らない）。
- 生成する CLI のログ文とヘルプ文には、データセット名を埋め込まない（`DATASET_NAME` を `%s` で渡し、コマンド名に任せる）。
  最初のテンプレートでは埋め込んでいて、36 文字の名前で生成すると、整形後にも長い行（E501）が 9 件残った。
  実地のスモークで見つけて直した。
- それでも、整形前の生成直後には長い行が出る（名前の長さで整形結果が変わるため）。生成後の手順の 4 番
  （`uv run nox -s fmt`）が必要で、チェックリストに書いてある。
- raw のテストの `upload_bytes` の回数は 4 回（ファイル、`metadata.json`、マニフェスト、取得ログ）。最初のテンプレートで
  3 回と書いて、手本と食い違っていた。生成したテストを実行して見つけて直した。
- 生成するテストは、`bucket_name`（raw）と `catalog_name`（bronze、silver）にデフォルトが無いことを固定する。
  あとから直書きのデフォルトが戻ってきたら、そのデータセットのテストが失敗する。
- `table_location()` は、`namespace` と `table` に平易な名前（英数字、`_`、`-`）だけを許す。パスに入って
  クエリが走査する値なので、エスケープではなく拒否にした。内部で `warehouse_bucket()` を使うため、文字列を作るだけなのに
  `AWS_ENDPOINT_URL` が要る。設計メモの「warehouse から導出する関数」と統合するときに整理する。
- 道具の設定: `noxfile.py` の `PYTHON_PATHS` と `pyrightconfig.json`（`include`、`extraPaths`）に `tools` を追加。
  カバレッジ（`--cov=src`）は変えていない。テストから `tools` を import するため、`tests/tools/conftest.py` を足した。
- 実施した確認: 使い捨ての名前（`supply_demand_actuals_smoke`）で生成し、生成されたテスト 22 件の通過、3 コマンドの
  引数解析と、`--bucket` / `--catalog` の既定値が `cli.defaults` 由来であること、`uv run nox -s lint format_check
  typecheck test`（881 件通過、カバレッジ 81.64%）を確認してから、生成物を削除した。`worker` と `audit` のセッションは
  実行していない（この変更と無関係）。
- 範囲外のまま: 生成した bronze の `run_*` が Iceberg に追記する経路のテストは無い（既存のデータセットにも無い）。

### 2026-12-18 テンプレートの見直し

JEPX の bronze を差分 append に変えた (#8) のを機に、雛形を最新の型へ合わせた。

- **bronze は差分 append にした。** それまでは「その `target_date` の行が bronze に 1 行でもあれば取り込まない」
  近道で、同じ日が訂正されて再公開されても拾えなかった。今は `common/revision_diff.py` の
  `rows_changed_since_latest()` で、`(target_date, target_time)` が新しい行と、最新の bronze 行から値が
  変わった行だけを append する。訂正の履歴は bronze に残り、silver が最新行を採る。差分が 0 行なら append しない。
  `skip_if_exists` と CLI の `--allow-duplicate-target-date` は、役目がなくなったので外した。
- **CLI テンプレートが、廃止済みの `DEFAULT_BUCKET` を import していた。** `cli.defaults` は定数から
  `default_bucket()` 関数に変わっていて、生成した CLI は型チェックで落ちた。関数を使う形に直した。
- **raw のテストテンプレートが、条件付き書き込みの double を使っていなかった。** 取得ログの読み書きが
  `get_object_with_etag_or_none` に変わったあとも `MagicMock` のままで、生成した 2 件が失敗した。
  `tests/_storage_doubles.route_conditional_io` を通す形に直した。
- 上の 2 点は、使い捨ての名前で実際に生成して `ruff` / `pyright` / 生成テストを通して見つけた。
  同じ劣化を雛形のテスト (`tests/tools/test_scaffold.py`) で固定した。
- 範囲外のまま: 生成した bronze の `run_*` が Iceberg に追記する経路のテストは無い（既存のデータセットにも無い）。
  `changed_rows()` の比較は、生成するテストで単体として検証する。

## レビュー指摘

### 第1回 (2026-11-22) — VERDICT: approved

- スコープ: `CLAUDE.md`、`README.md`、`noxfile.py`、`pyrightconfig.json`、`src/common/iceberg/catalog.py`、
  `tests/common/iceberg/test_table_location.py`、`tests/test_no_hardcoded_environment_names.py`、`tests/tools/`、
  `tools/scaffold/`（`new_dataset.py` とテンプレート 9 つ）、本設計書。範囲外: なし。
- このリポジトリには `AGENTS.md` が無い。規約と品質ゲートは `CLAUDE.md` のものを、Codex に指定した。
- 品質ゲート: `uv run nox -s lint format_check typecheck test` 全て成功、850 passed、15 deselected、
  カバレッジ 82.65%（下限 71%）、pyright は `tools/` を含めて 0 エラー。`worker` と `audit` は実行していない
  （この変更と無関係）。

**指摘**: なし（blocking も advisory も、Codex は挙げなかった）。

Codex の所見（原文）:

> The generated modules follow the stated conventions: raw calls `reject_html_body()`, `DATASET_NAME` is owned by raw and imported by bronze and silver, silver uses `iceberg_scan_relation()` with a location from `table_location()`, and its tests use `create_duckdb_connection()`. The generator validates the dataset name, URL, encoding, and header skip count before interpolating them into generated source. The environment-name ratchet catches new or removed matches per source file; its count-based design can miss a replacement if one matching occurrence is removed as another is added in the same file, but the stated ratchet requirement is per-file occurrence counts.
>
> The implementation memo's deviations are justified: per-dataset schema folders fit the scaffold's narrow scope; importing `DATASET_NAME` avoids duplicate naming; generic CLI text avoids long generated lines; and the added tests, source settings, and `tools` configuration address discovered issues or project conventions. Requiring `AWS_ENDPOINT_URL` in `table_location()` follows its use of `warehouse_bucket()`.

対応状況: 指摘なし。ただし上の所見のうち、ラチェットが「同じファイルで 1 つ減らして 1 つ足す」置き換えを
見逃しうるという点は、設計上の限界として認識している（下の追記を参照）。

**受け入れ条件（Codex の判断）**: 1〜3 と 5〜7 は、記録された確認で検証済み。生成物の構文、リテラルが無いこと、
上書きの拒否、カタログからの導出と未定義カタログのエラー、品質ゲート、使い捨てデータセットのスモークと削除。

**Codex が検証できなかったこと**: 受け入れ条件 4 の、わざとリテラルを足してラチェットが失敗することの確認が
設計書に記録されていない。`worker` と `audit` のセッションは未実行（変更と無関係）。

**前回の修正への判断（Codex）**: 該当なし（第 1 回）。

**Claude Code の追記**（Codex の指摘とは別）

- 受け入れ条件 4 の確認は、実装中に実施済みだったが、設計書に書いていなかった。結果は次のとおり。
  - 現状のままで 3 件とも通る。
  - 新しいファイルにリテラルを 1 つ足すと失敗する（`src/_ratchet_probe.py: (1, 0)`）。
  - 許可済みのファイル（`cli/defaults.py`）に 1 つ足すと失敗する（`(3, 2)`）。
  - リテラルを 1 つ減らす（`common/repo_paths.py`）と、許可の下げ忘れとして失敗する（`(0, 1)`）。
  - 確認に使った変更は、いずれも元に戻し、作業ツリーに残していない。
  これは当初、手動の確認だった。レビュー後に自動テストへ変えた（`tests/test_no_hardcoded_environment_names.py`、
  判定を `_grew` / `_stale` に切り出し、`tmp_path` の偽の `src/` で次の 4 通りを再現する）。回帰は検知される。
  - 許可済みのファイルにリテラルを足すと失敗する。
  - 新しいファイルにリテラルがあると失敗する。
  - リテラルを減らしたのに許可表が古いままだと失敗する。
  - 件数が一致すれば通り、`notebooks/` は src の外なので数えない。
  このファイルのテストは 7 件通り、`lint` / `format_check` / `typecheck` も成功した。この追加のあとの
  `test` セッション全体は未実行。
- ラチェットの限界（Codex の所見）は受け入れる。件数で数えるので、同じファイルで 1 つ減らして 1 つ足すと、件数が
  同じで通る。ファイルあたりの件数が 1〜4 と少なく、置き換えは差分のレビューで見える範囲なので、行ごとの
  照合に変えるほどの価値は、今は無いと判断した。
- Status は blocking が無いため `approved`。Codex の VERDICT と一致。
- 未了の確認（コミット前に必要なものは無い）: `worker` と `audit` は変更と無関係。CI で実行される。
