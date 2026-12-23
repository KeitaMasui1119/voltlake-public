# JMA の raw 取得を Cloudflare Worker から R2 へ直接書く

Status: approved

関連: `docs/architecture/pl_jma_weather_forecast_design.md`、`infra/cloudflare/jma-dispatch/README.md`
(いまの dispatch 方式、issue #178)、`docs/design/jepx-dispatch-worker.md`(同じ Worker の JEPX 起動)。

## 背景

JMA 予報 API は最新の発表だけを返し、アーカイブが無い。取り逃した発表は永久に失われる。
いまの取得経路は、Worker の Cron Trigger が `workflow_dispatch` を呼び、GitHub Actions が
`scrape-jma-forecast` を実行する。2026-11-20 以降の窓では発表の約5分後に起動し、失敗は0件で安定している。

ただしこの経路は GitHub と、1年期限の fine-grained トークン(Worker の secret)に依存する。
データの重要度に応じて、取り直せない JMA だけは GitHub の外の安定基盤で取る、というのがユーザー方針
(JEPX / OCCTO は後から取り直せるので Actions のままでよい)。定時外の随時修正の取得は、今回は対象外。

## 設計

Worker が気象庁の JSON を取得し、R2 にバインディングで直接書く。取得(Source → Raw)だけを担い、
bronze / silver は従来どおり Python(手元の `run-jma-orchestrator`)が書く。

```
Cron Trigger(05/11/17 時 JST の窓、10分おき)
  → Worker: 10 事務所の JSON を GET
  → R2 に snapshot + metadata + manifest を書く(R2 バインディング)
```

### 書くもの(Python 版と同じキー・同じ形式)

Python 版 `_snapshot_office`(`src/pipeline/jma/source_to_raw_jma_forecast.py`)と同じキー規約・書き込み順にする。
Python 版と Worker 版のどちらが書いても、同じ bronze 取り込みが読める。

1. `raw/jma/forecast/office=<code>/ingested_at=<UTC YYYYMMDDTHHMMSS>/forecast.json`
2. 同 prefix の `metadata.json`(`source_url`, `ingested_at`, `office_code`, `sha256`, `content_length`, `etag`, `last_modified`)
3. `raw/jma/forecast/manifests/office=<code>/latest.json`(**最後**に書く。metadata と同じ内容)

manifest が最後なのは、途中で落ちても次の run が同じ発表を保存し直せるようにするため(Python 版と同じ)。

### 変更なしの判定

取得した本文の sha256 を、R2 上の manifest の `sha256` と比べ、同じなら保存しない。ハッシュの保管は
manifest で足りるので KV は使わない。manifest が読めない場合は「無い」とみなして保存する
(重複1件のほうが、取り逃しより安い。Python 版と同じ判断)。

### 取得の検証

- HTTP が 200 以外なら保存しない。
- 本文が HTML(先頭が `<`)なら保存しない(Python の `reject_html_body` と同じ方針)。
- JSON として読めなければ保存しない。
- 1事務所の失敗で他の事務所を止めない。失敗が1つでもあれば、最後に throw して Cloudflare のログに出す。
- 事務所の間に 1 秒を空ける(Python 版の `OFFICE_INTERVAL_SECONDS`)。

### 事務所の一覧

Worker は `JMA_OFFICES` の10事務所の `office_code` を持つ。Python の一覧と食い違うと取り逃しや過剰取得に
なるので、テストで Python 側の `JMA_OFFICES` と突き合わせる(ファイルを読んで比べる)。

### 取り込みログは Worker が触らない

`metadata/raw_ingestion_log.parquet` は全データセットが読み書きする1つの parquet で、ロックが無い。
JS から書き換えると、並行する書き込みの行を失う(`CLAUDE.md` に既知の制約として記載)。
そこで、ログの書き手は Python だけに保つ。

Python に `reconcile` を足す。R2 の `raw/jma/forecast/office=*/ingested_at=*/forecast.json` を列挙し、
ログに無い `file_path` を追記する(`append_ingestion_log_entry` と同じ列。`execution_id` は reconcile 自身のもの)。
`is_latest` は事務所ごとに最新の1件だけ True。ログへの追記は1回の書き換えにまとめる
(`mark_raw_objects_processed` と同じ配慮)。冪等(ログにある file_path は飛ばす)。

reconcile は bronze の取り込みの先頭(`list_unprocessed_raw_objects` の前)で呼ぶ。単独で呼べる CLI
コマンドも用意する。

### 並行運用と切り替え

JMA の cron(`5,15,25,35,45,55 20,2,8 * * *`)の動作を、「dispatch だけ」から
「**直接取得してから dispatch**」にする。直接取得する cron は `SCRAPE_CRONS`(`src/index.js`)に
並べ、`WORKFLOW_BY_CRON` の dispatch 先はそのまま。

1. Worker がまず直接取得して R2 に書く(await で完了を待つ)。
2. その後で、これまでどおり `jma-forecast.yml` を dispatch する。Actions は manifest が一致するので
   「変更なし」でスキップする。Worker の直接取得が失敗しても、dispatch は走るので取りこぼしにならない
   (直接取得の失敗は、dispatch の後で throw して Cloudflare のログに出す)。
3. Worker の直接取得が数日安定したら、dispatch の呼び出しを外す別PRを出す。`jma-forecast.yml` の
   `schedule` は、Worker が止まったときのバックアップとして残す。

直接取得を先にするので、同じ発表を Worker と Actions が二重に保存することは起きにくい。
競合しても重複1件で済み、bronze は `source_data` で重複を飛ばす。

## 既知のリスク

- **取り込みログの書き手の競合**: bronze 実行(WSL)と JEPX の CI(13:20 / 21:20 JST)も同じログを書く。
  これは既存の制約で、reconcile も同じ時間帯を避ける。
- **R2 Bucket Lock(issue #161)**: スナップショットの prefix は上書き不可になる予定。Worker は新しいキーにしか
  書かない(manifest は prefix の外)ので両立する。
- **バインディングの範囲**: Worker にバインドするのは dev バケット(`jp-power-grid-dev`)だけ。
  バケット単位なので、dev 全体に書ける(R2 は token をバケット以下に絞れない、既存の制約と同じ)。
- **Worker の実行時間**: 10 事務所 × (取得 + R2 書き込み 3 回) + 1秒間隔 ≒ 20 秒前後。
  Cron Trigger の実行時間制限の範囲内の見込み。
- **デプロイは手作業**(`npx wrangler deploy`)。マージだけでは Worker は更新されない。
- **GitHub トークン**: JEPX の dispatch にも、並行運用中の JMA の dispatch にも使うので、これで不要には
  ならない。dispatch を外した後は、JEPX の分だけが残る。

## タスク

- [x] 設計メモ(このファイル)
- [x] Worker: R2 バインディング、取得・保存モジュール、`SCRAPE_CRONS`
- [x] Worker のテスト(変更なしはスキップ、HTML 拒否、キー形式、manifest は最後、1事務所の失敗が波及しない、事務所一覧の突き合わせ)
- [x] Python: `reconcile`、bronze の先頭での呼び出し、CLI コマンド、テスト
- [x] README と `CLAUDE.md` の更新
- [ ] マージ後、`npx wrangler deploy`(手元)
- [ ] 数日後、dispatch の呼び出し(JMA 分)を外す(別PR)

## 受け入れ条件

1. `uv run nox` と `uv run nox -s worker` が成功する。
2. Worker 版が書くキーと形式が、Python 版と一致する(テストで固定する)。
3. 同じ本文を2回取得しても、保存は1回(manifest 一致でスキップ)。
4. `reconcile` は冪等で、Worker 由来と Python 由来のスナップショットが混在していても、
   ログの行は file_path ごとに1つ。
5. 直接取得が失敗しても dispatch は呼ばれ、その後に失敗が throw される。
6. (マージ後)次の発表窓で Worker がスナップショットを書き、`reconcile` と bronze 取り込みが成功する。

## レビュー指摘

### 第1回 (2026-11-28) — VERDICT: changes-requested

- スコープ: `git diff main...HEAD` の13ファイル(Worker、Python の reconcile、bronze / CLI の配線、テスト、README、`CLAUDE.md`、本設計書)。範囲外: なし。
- 品質ゲート: `uv run nox` 全成功(lint, format_check, typecheck, test, worker, audit)。`AGENTS.md` は無い。

**指摘**

1. **blocking** — `infra/cloudflare/jma-dispatch/src/scrape.js:102`
   > Snapshot keys have only second-level timestamp precision, so concurrent Worker and Python saves can target the same key. For example, if the Actions scraper and Worker fetch different forecast revisions in the same second, each can overwrite `forecast.json` and `metadata.json`; the final key may contain only one revision, while the other is lost. This matters because JMA does not provide an archive.

   対応状況: 対応済み(第2回で再確認)。`putNewSnapshot`(`scrape.js`)が R2 の条件付き書き込み
   (`onlyIf: { etagDoesNotMatch: "*" }`、キーが無いときだけ書く)で `forecast.json` を書き、
   既にあれば1秒ずらして最大5回試す。metadata は実際に書けたキーの隣に書く。5回とも取られていれば
   その事務所は失敗にする(manifest は書かない)。Python 側の衝突は、Worker が先に書く順序で避ける。

2. **advisory** — `src/pipeline/raw/jma_raw_reconcile.py:116`
   > Reconciliation reads and later rewrites the entire shared ingestion log without locking. If another Python job appends a row after this read but before this upload, reconciliation's upload can erase that row. The design documents this shared-log race and recommends avoiding overlapping runs, but the risk remains for concurrent bronze, JEPX, or scrape activity.

   対応状況: 対応しない(設計書に記載済みの既存の制約。下の「Claude Code の追記」を参照)

**受け入れ条件**: 1〜5 はテストで確認済み。6(マージ後の実機確認)は未確認。

**Codex が検証できなかったこと**: `npx wrangler deploy` と、デプロイ後の発表窓での確認(受け入れ条件6)。

**前回の修正への判断**: 初回のため無し。

**Claude Code の追記**

- 指摘1は、実害が起きる条件がかなり狭い。Worker の取得が終わってから dispatch するので、Actions の取得は
  早くて約20秒後。同じ秒に別の改訂を取る必要があり、同じ本文なら manifest の一致でスキップされる。
  とはいえ取り直せないデータなので、Worker 側で上書きを防ぐ安価な対策を入れる(既存キーがあれば1秒ずらす)。
  Python 側の同じ衝突は、この変更の範囲外で、Worker が先に書く順序で避けている。
- 指摘2は設計書の「既知のリスク」に記載済みの既存の制約と同じ。reconcile を bronze の先頭に置いたことで、
  書き換えの機会が1回分増える点は、設計の想定内として追加の対応はしない(JEPX の窓を避ける運用は維持)。
- Status は blocking が1件あるため `changes-requested`。Codex の VERDICT と一致。

### 第2回 (2026-11-28) — VERDICT: approved

- スコープ: 第1回の修正(HEAD の1コミット)と、それを含む `git diff main...HEAD`。範囲外: なし。
- 品質ゲート: `uv run nox` 全成功(Worker のテスト29件)。

**指摘**: なし。

**前回の修正への判断(Codex)**: 指摘1は解決。R2 の `put` は条件失敗で `null` を返す(例外ではない)ので、
`onlyIf: { etagDoesNotMatch: "*" }` で上書きされない。1秒ずらす再試行、metadata を実際に書けたキーの隣に
書くこと、5回とも取られた場合に manifest を書かず事務所を失敗にすることは妥当で、新しいテストが覆っている。
Worker の取得を dispatch より先にする順序で Python との衝突も避けられるが、Actions が独立して重ならない
ことに依存する(第1回の対応で明記済み)。指摘2(advisory)は記録どおり未解決で、新しい指摘ではない。

**Codex が検証できなかったこと**: 受け入れ条件6(マージ後の実機での発表窓の確認)。

**Claude Code の追記**: Status は blocking が無いため `approved`。Codex の VERDICT と一致。
