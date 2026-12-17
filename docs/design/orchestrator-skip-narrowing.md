# オーケストレーターがエラーを「スキップ」にして握りつぶす問題を直す

Status: approved

関連: `docs/design/power-usage-scheduled-pipeline.md`(PR #227 で power_usage を直した)、#224、#140。

## 背景

JEPX・OCCTO・需給実績のオーケストレーターは、bronze(需給実績は取り込みログの解決)の `ValueError` をすべて
SKIPPED にしていた。「該当するスナップショットが無い」は正常系だが、デコードの失敗や、取り込みログが空・壊れている
といった異常も exit 0 になる。JEPX と OCCTO は定期実行中なので、失敗メールが出ない。
需給実績の CSV パーサーのエラーは catch の外で、もともと外へ出ていた。

さらに JEPX の通常実行と OCCTO は、例外が出ると `record_pipeline_run()` に届かず、失敗が run log に残らなかった。

## 設計

1. `NoUnprocessedSnapshotError` を `NoSnapshotFoundError` に改名し(`require_unprocessed=False` の呼び出しもある)、
   年度版の `resolve_latest_raw_object` も「該当なし」でこれを送出する。`ValueError` の派生のまま。
2. JEPX・OCCTO・需給実績・power_usage の catch は、この例外だけを SKIPPED にする。
3. JEPX の通常実行と OCCTO は、実行中のステップ名を持ち、例外を `failed` ステップとして記録して
   `record_pipeline_run()` を呼んでから再送出する。silver の範囲が決まる前に JEPX が失敗した場合、
   run log の `target_scope` は `not resolved` とする。
4. JEPX のバックフィルは、年ごとの `except Exception` を変えない。ただし catch を絞った
   `run_raw_to_bronze_step` を使うので、デコード失敗などの年は SKIPPED ではなく `failed` になる(意図した変化)。
5. 失敗の run log もカタログへの書き込みになる。定期実行のワークフローは失敗後もバックアップする。手動実行が
   失敗した場合は、CLI は自動でバックアップしないので、`backup-catalog` を手で実行する。

範囲外: #224 の残り(`--silver-to-date` 単独が無視される件、日付の使用エラー)。

## タスク

- [x] テスト(先に失敗を確認する)
- [x] 実装
- [x] 例外名を参照するドキュメントの更新

## 受け入れ条件

1. 該当するスナップショットが無いときは、これまでどおり SKIPPED で silver まで進む。
2. それ以外の `ValueError` は、`failed` ステップとして run log に残り、再送出される。silver は走らない。
3. JEPX と OCCTO の raw の例外も、run log に残ってから再送出される。
4. `uv run nox` が全成功(`tests/e2e/` を含む)。

## 確認(マージ後)

次の JEPX と OCCTO の定期実行が成功のままであることを確かめる。失敗した場合は、隠れていた異常が表に出た可能性が
あるので、ログを見る。

## レビュー指摘

### 第1回 (2026-12-05) — Codex: approved / Status: approved
ゲート: `uv run nox` 全成功 (1168 passed)

指摘なし(blocking・advisory とも 0 件)。

未検証: マージ後の JEPX / OCCTO の定期実行。
