# 取り込みログの排他:条件付き書き込みで、同時書き込みによる行の消失を無くす

Status: approved

関連: issue #210(この設計)、#179(気象庁 Bronze / Silver の定期実行)、#159(共有カタログの評価)、
`docs/design/jma-worker-raw-scrape.md`(レビュー第1回の指摘 1 が、この競合を指摘している)。

## 背景

`metadata/raw_ingestion_log.parquet` は、全データセットで共有する 1 つの parquet。書き手は「読む → 変える → 丸ごと上書き」
をする。2 つの書き込みが重なると、後の上書きが先の行を消す(lost update)。行が消えた raw スナップショットは、
bronze から見えなくなる。

今は運用ルールで避けている:JMA の取得時間帯(05/06/11/12/17/18 時台 JST の :10〜:59)にローカルから書かない、
JEPX を 13:20 / 21:20 JST に置く。定期実行を増やすほど空き時間が減るので、これが定期化の障害の 1 つになっている。

書き手は 3 か所だけ(すべて `src/` の Python。Cloudflare Worker はログを書かない):

| 書き手 | 呼び出し元 |
|---|---|
| `common/raw_ingestion_log.append_ingestion_log_entry()` | raw の全スクレイパー |
| `common/raw_ingestion_log.mark_raw_objects_processed()`(`mark_raw_object_processed()` 経由を含む) | bronze 全般 |
| `pipeline/raw/jma_raw_reconcile.reconcile_jma_raw_log()` | `reconcile-jma-raw-log`、JMA の bronze の先頭 |

## 確認した前提

- **R2 は PutObject の `If-Match` / `If-None-Match` を、書き込みと同時にアトミックに評価する**。競合する条件付き書き込みは
  直列化され、条件が合わなければ `412 PreconditionFailed`(Cloudflare docs: R2 → S3 API → Conditional operations、
  R2 → Reference → Consistency → Conditional writes)。412 も Class A 操作として課金されるが、ログの書き込みは 1 日数十回なので無視できる。
- boto3 1.42.84 の `put_object` は `IfMatch` / `IfNoneMatch` を引数で持つ(R2 のドキュメントにある、イベントフックで
  ヘッダーを足す回避策は不要)。
- moto 5.2.5 も、`If-Match` の不一致と `If-None-Match: *` の既存キーに 412 を返す(2026-11-29 に手元で確認)。

## 設計

**楽観ロック**。ETag 付きで読み、変換し、読んだ時の ETag を条件に書く。412 なら読み直して、変換をやり直す。

ファイルの形式、キー、スキーマ、読み手(`load_ingestion_log()` と、その上の `resolve_*` / `list_unprocessed_raw_objects()`)は変えない。

### `src/common/storage_client.py`

- `PreconditionFailedError(Exception)`:条件付き書き込みが、他の書き手に先を越されたことを表す。
- `get_object_with_etag_or_none(bucket, key) -> tuple[bytes, str] | None`:本体と `ETag` を返す。無ければ None。
- `put_object_if_unchanged(bucket, key, body, *, etag, content_type=None)`:`etag` があれば `IfMatch=etag`、
  None なら `IfNoneMatch="*"`(まだ無いキーにだけ作る)。`412 PreconditionFailed` と `409 ConditionalRequestConflict`
  (同じキーへの条件付き書き込みが進行中)を `PreconditionFailedError` に変換する。それ以外の失敗はそのまま送出。

### `src/common/raw_ingestion_log.py`

- `update_ingestion_log(client, bucket, transform, *, log_key=..., max_attempts=5, sleep=time.sleep) -> pl.DataFrame | None`
  - `transform: Callable[[pl.DataFrame], pl.DataFrame | None]`。今のログ(空なら `build_empty_ingestion_log()`)を受け取り、
    新しいログを返す。None なら書かない。**再試行で何度も呼ばれるので、副作用を持たない**。
  - 1 回の試行:ETag 付きで読む → transform → `put_object_if_unchanged()`。
  - `PreconditionFailedError` なら WARNING を出し、待って(0.2 秒起点の指数バックオフ+ジッタ)やり直す。
    `max_attempts` 回とも失敗したら `IngestionLogConflictError` を送出する。黙って上書きはしない。
  - 戻り値は書いたログ(書かなかったら None)。
- `append_ingestion_log_entry()` と `mark_raw_objects_processed()` は、今の処理を変換関数にして、これを呼ぶ。
  変換の中身(`is_latest` の降格の範囲、`processed` の付け方)は変えない。`mark_raw_objects_processed()` の戻り値は、
  書けた試行で数えた件数。

### `src/pipeline/raw/jma_raw_reconcile.py`

- バケットの一覧と、足りないスナップショットの `metadata.json` 読みは、ループの外で 1 回だけ(最初に読んだログに無いキー)。
- 変換関数は、**その時点のログに無い行だけ**を足し、JMA の `is_latest` を再計算する。足す行が無ければ None。
  再試行の間に別の reconcile が同じ行を足していても、二重にならない。

### 失敗時の挙動

再試行が尽きた場合(5 回とも他の書き手に先を越された場合)は、呼び出し元のコマンドが失敗する。

- raw:スナップショット本体は保存済みだが、manifest はログの後に書くので更新されない。次の実行で、同じ内容をもう一度保存し、
  ログに行が入る(既存の、ログ書き込みが失敗した時と同じ)。
- bronze:Iceberg への追記は済んでいて、`processed` が付かない。次の実行で同じスナップショットをもう一度読む。
  これも既存の失敗時と同じで、重複の扱いは各 bronze の既存の仕組み(`source_data` の確認など)による。

## 範囲外

- カタログ DB の二重管理(#159 / #179)。JEPX の「13:20 / 21:20 JST の前後30分は手で書かない」ルールは、カタログのためなので残る。
- manifest(`.../manifests/.../latest.json`)。データセットごとに書き手が 1 系統で、消えても次の実行が同じ内容を保存し直すだけ。

## タスク

1. 設計書(この文書)
2. テスト(先に書いて、失敗を確認)
   - `tests/common/test_storage_client_conditional_put.py`(moto):412 / 409 → `PreconditionFailedError`、ETag 一致で成功、無いキーへの作成
   - `tests/common/test_raw_ingestion_log_conditional_write.py`(moto):初回作成、**競合の再現(transform 中に別の書き手が書く →
     再試行 → 両方の行が残る)**、再試行が尽きたら `IngestionLogConflictError`、transform が None なら書かない
   - reconcile の競合:再試行の間に別の書き手が同じスナップショットの行を足しても、二重にならない
   - 既存のテストの `FakeStorage` を新しいメソッドに合わせる(期待値は変えない)
   - `tests/object_storage_network_verification/test_r2_conditional_put.py`(`integration`):実 R2 で 412 と成功
3. 実装(`storage_client.py`、`raw_ingestion_log.py`、`jma_raw_reconcile.py`)
4. ドキュメント:`CLAUDE.md`(JMA の段落末尾の「:10〜:59 に書かない」)、`README.md`、`.github/workflows/jepx-pipeline.yml` の
   コメント、`docs/design/area-supply-demand.md` の注意書き。過去の設計書のレビュー記録は履歴なので変えない。

## 受け入れ条件

1. `uv run nox` が全成功。
2. moto の競合テストで、再試行のあと両方の行が残る。
3. `uv run nox -s integration` で、実 R2 が古い ETag に 412 を返す。
4. dev で、JMA の時間帯の外に、`reconcile-jma-raw-log` と 1 データセットの scrape → bronze を流し、ログが正しく更新される。

## 受け入れ条件 4 の結果(2026-11-29 01:43 JST、dev)

`restore-catalog --force` のあと、`reconcile-jma-raw-log`(足りないスナップショットは 0 件で、書き込みなし)、
`scrape-power-usage-okinawa --target-date 2026-11-28`(保存し、ログに 1 行追記)、
`ingest-power-usage-okinawa-raw-to-bronze --target-date 2026-11-28 --use-ingestion-log`(3 表に 1 行ずつ、`processed` を付与)。
ログは 2,852 行、`file_path` の重複なし、沖縄の 11-28 の行は `is_latest=true`・`processed`。再試行の警告は出なかった
(競合が起きなかったため。競合時の挙動は moto と実 R2 のテストで確認)。reconcile の書き込み経路は、dev では足りない
スナップショットが無く通らなかった(moto のテストで確認)。

## レビュー指摘

### 第1回 (2026-11-29) — VERDICT: changes-requested

- スコープ: `git diff main...HEAD`(コミット 446febd、31 ファイル)。範囲外: なし。
- 品質ゲート(Claude Code が実行): `uv run nox` の lint / format_check / typecheck / test(1032 件、カバレッジ 83.45%)/
  worker / audit すべて成功。`uv run --env-file .env pytest -m integration tests/object_storage_network_verification/test_r2_conditional_put.py`
  は実 R2(検証用バケット)で 2 件成功。

**指摘**

1. **advisory** — `docs/design/dev-prd-environment-separation.md:219`
   > This note still says the three workflows write the log "without locking" and tells operators to avoid the JMA windows,
   > then adds that avoiding those windows is no longer necessary. It also changes a prior design document despite the new
   > design doc's instruction to leave historical review records unchanged. An operator relying on the original warning could
   > continue avoiding those windows unnecessarily; the contradictory wording also obscures which restriction remains for
   > catalog safety.

   対応状況: 対応済み(古い文を、今の制約に書き直した。冒頭の現状の箇条にも、取込ログの方は不要になったと注記)

**Codex が確認したこと**: `src/` でログのキーを書くのは `update_ingestion_log()` 経由の 3 か所だけ。変換関数の件数
(`marked` / `added`)は試行ごとに数え直され、成功した試行の値が返る。reconcile は試行ごとに今のログで候補を絞り直す。
再試行が尽きたら `IngestionLogConflictError`、raw は manifest より先にログを書き、bronze は Iceberg への書き込みの後に
`processed` を付ける(設計書の「失敗時の挙動」どおり)。ETag は `GetObject` のまま(引用符つき)`IfMatch` に渡る。
412 と 409 だけが競合扱いで、他の `ClientError` は送出される。受け入れ条件 1〜3 は検証済み。

**Codex が検証できなかったこと**: 受け入れ条件 4(dev での実行)。結果がまだ無い。

**前回の修正への判断**: 初回のため無し。

**Claude Code の追記**

- Codex の VERDICT は `changes-requested` だが、指摘は advisory の 1 件だけで blocking は無い。Status は指摘の重さから
  `approved` にした。
- 指摘 1 は妥当。`dev-prd-environment-separation.md` は過去のレビュー記録ではなく、まだ draft の設計書なので更新の対象には
  してよいが、元の文を残したまま追記したので矛盾して読める。元の文を、今の制約(カタログのための JEPX の前後30分だけ)に
  書き直す。
- Codex は「AGENTS.md が見つからない」と報告している。このリポジトリには `AGENTS.md` が無く、規約は `CLAUDE.md` にある。
