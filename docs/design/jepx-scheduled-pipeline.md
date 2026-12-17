# JEPX パイプラインの定期実行

Status: approved

関連: `docs/tasks/tasks.md` §9、`docs/architecture/pl_jepx_spot_price_design.md`、
`docs/architecture/pl_jma_weather_forecast_design.md` §2（同じ論点: カタログ DB はローカル状態）、
`docs/design/jepx-dispatch-worker.md`（`schedule` の遅延を避けるため、起動を Cloudflare Worker に移した）。

## 背景

JEPX は `run-jepx-orchestrator` を手で回す運用で、2026-11-01 から 11-19 まで取り込みが止まっていた
（`check-jepx-gold` の鮮度チェックで発覚。11-19 に手動で最新化済み）。
JEPX は年度ファイルを毎回まるごと再公開するので、取り逃しても失われない。
自動化の目的は取りこぼし防止ではなく **Silver / Gold の鮮度維持**であり、raw だけでなく全段を回す。

## 設計

新規 `.github/workflows/jepx-pipeline.yml`。`jma-forecast.yml` の骨格（R2 secrets の必須チェック、
setup-python-with-uv、`DEV_R2_*` を AWS_* に写す、トークン期限ステップ）を踏襲する。
secrets は使うステップにだけ渡す（checkout と setup-uv に見せない）。

### ステップ（順序が重要）

1. R2 secrets の存在確認。
2. checkout、uv セットアップ。
3. `restore-catalog`: runner にカタログ DB が無いので必須。`latest.db` から復元し、内部の `check_catalog` が
   `behind` / `unreadable` を見つけると exit 1。古い `latest.db` でテーブルが巻き戻るのをここで止める。
4. `run-jepx-orchestrator`: raw → bronze → silver（取り込んだ年度のみ）。失敗ステップがあれば exit 1。
   成功後に `catalog_backup_hook` が自動でバックアップする。
5. `ingest-jepx-silver-to-gold`: orchestrator の `--run-gold-step`(Python の Gold 実装を呼ぶ)は使わず、ステップを分けてどの層で失敗したかをログで見分けられるようにする。
   成功後に自動バックアップ。
6. `check-jepx-gold`: 鮮度と整合性が崩れていれば run を失敗させる。
7. `backup-catalog`: 失敗時も走る（`!cancelled()` かつ restore が成功した場合のみ）。CLI のバックアップは
   コマンドの成功後にしか走らないため、orchestrator が bronze / silver を書いた後で後続が失敗すると、
   ストレージだけが先に進み、以降の run が全て `restore-catalog` で止まる。ここで到達済みの状態を
   必ず `latest.db` に反映する。restore が成功していれば、このローカル DB は run 開始時点でストレージと
   一致していた DB に、この run が成功させたコミットだけを足したものなので、公開しても `latest.db` を
   後退させない。ただしコミット途中の失敗（Iceberg がメタデータを書いた後、ポインタ更新前に落ちる）は
   救えない。下の「既知のリスク」を参照。
8. トークン期限チェック（JMA と同じ `TOKEN_EXPIRES_ON`、14日前から失敗）。`if: ${{ !cancelled() }}`。

### スケジュールと排他

- cron は1日1回（12:20 UTC = 21:20 JST。#204 で 2 本から減らした）と `workflow_dispatch`(Worker が 13:20 / 21:20 JST に起動する)。
  GitHub が scheduled を間引くため2回にしていたが、Worker 起動が安定したので #204 で 21:20 JST の 1 本にした。鮮度の許容は `check-jepx-gold` の既定3日に任せる。
- ingestion log は全データセット共有でロック無し。JMA の取得時間帯
  （05/06/11/12/17/18 時台 JST の :10〜:59）と重ならない時刻にする。
- `concurrency: group: jepx-pipeline`、`cancel-in-progress: false`。
- JEPX の公開時刻はリポジトリ内に記載が無い。初回は上記2回で運用し、数日分のログで更新時刻を確認して詰める。

### 既知のリスク

- カタログ DB の二重管理: WSL と CI の双方が書く。どちらも実行後に `latest.db` を更新し、CI は実行前に必ず復元する。
  同時刻に WSL で手動実行すると衝突するため、手動実行は 13:20 / 21:20 JST の前後30分を避ける。
- バックアップ失敗は `try_backup_catalog` がログのみで raise しない。次回の `restore-catalog` が `behind` で
  失敗するので、検知は1周期遅れる（許容）。最後の `backup-catalog` は raise するので、そこで失敗すれば
  その run が赤くなる。
- コミット途中の失敗: Iceberg が新しいメタデータを書いた後、カタログのポインタを更新する前に落ちると、
  ストレージだけが先行する。`backup-catalog` はポインタの古い DB を公開するが、これは何もバックアップしない
  場合より悪くはなく（バックアップしなければ、他テーブルの進捗も `latest.db` に載らない）、進捗は反映される。ただし次回の
  `restore-catalog` は `behind` で止まるので、復旧は手動の `verify-catalog --repair`。自動修復は、未コミットの
  メタデータを採用してしまうおそれがあるため入れない。
- runner が途中で強制終了された場合（タイムアウトやキャンセル）は最後のバックアップが走らず、ストレージが
  先行して以降の run が止まる。復旧は手動で `verify-catalog --repair` を実行する。

## タスク

- [x] `.github/workflows/jepx-pipeline.yml` を追加する
- [x] `CLAUDE.md` の Scheduled collection に JEPX を追記する
- [x] `docs/tasks/tasks.md` §9 の項目を更新する（設計書へのリンクを含む）
- [ ] マージ後に `gh workflow run jepx-pipeline.yml` で実機確認する

## 受け入れ条件

1. `actionlint` と `uv run nox` が成功する。
2. ステップの順序が restore → orchestrator → gold → check → backup で、`restore-catalog` の失敗時に
   後続（backup を含む）が走らない。orchestrator や gold が失敗しても backup は走る。
3. R2 secrets を使うステップだけに secrets を渡している。
4. JMA の取得時間帯と cron が重ならず、concurrency group で並行実行を防いでいる。
5. （マージ後）手動実行で全ステップが成功し、`metadata/catalog_backup/dlh_dev/latest.db` が更新される。

## 実装メモ（設計からの逸脱）

## レビュー指摘

### 第1回 (2026-11-19) — VERDICT: changes-requested

- スコープ: `.github/workflows/jepx-pipeline.yml`、本設計書、`CLAUDE.md`、`docs/tasks/tasks.md`。範囲外: なし。
- 品質ゲート: `uv run nox` 全成功（808 passed）、`actionlint` は pre-commit 経由で通過。

**指摘**

1. **blocking** — `.github/workflows/jepx-pipeline.yml:67`
   > The failure behavior assumes a failed orchestrator run cannot leave the catalog behind storage.
   > The CLI backs up only after a handler returns successfully; if the orchestrator writes bronze or
   > silver and a later step fails, the workflow stops before Gold, and no backup hook runs. The next
   > run restores the prior `latest.db`, sees newer metadata on storage, and `restore-catalog` exits 1.
   > That leaves subsequent scheduled runs unable to recover automatically and Gold stale until manual
   > repair/backup.

   対応状況: 対応済み（第2回で再確認、第3回で再度確認）。最後に `backup-catalog` ステップを追加（`!cancelled()` かつ
   `steps.restore.outcome == 'success'`）。restore に `id: restore` を付けた。`actionlint` 通過、`nox` 全成功。

2. （Codex が自分で調べて取り下げたもの）cron 04:20 / 12:20 UTC は JMA の cron 時（20,21,2,3,8,9 UTC）と
   重ならない。指摘なし。

**Codex が検証できなかったこと**: 受け入れ条件5（マージ後の実機での手動実行と `latest.db` の更新確認）。

**前回の修正への判断**: 初回のため無し。

**Claude Code の追記**

- 指摘1は妥当で、設計の欠陥。バックアップが各コマンドの成功後にしか走らないため、途中で失敗した run が
  ストレージだけを進め、以降の run が全て `restore-catalog` で止まる（自動復旧しない）。
  修正案: 最後に `backup-catalog` を、失敗時も走るように（`!cancelled()` かつ restore が成功した場合のみ）置く。
  restore が検証済みなので、その後のローカル DB は最新の状態であり、失敗後にバックアップしても安全。
- Status は blocking が1件あるため `changes-requested`。Codex の VERDICT と一致。

### 第2回 (2026-11-20) — VERDICT: changes-requested

- スコープ: 第1回と同じ。範囲外: なし。
- 品質ゲート: `uv run nox` 全成功（808 passed）、`actionlint` は pre-commit 経由で通過。

**指摘**

1. **blocking** — `.github/workflows/jepx-pipeline.yml:87`
   > The final backup runs after any failed orchestrator or Gold step, but it cannot tell whether the
   > Iceberg catalog DB reflects a completed commit. Iceberg can write a newer metadata file and then
   > fail before updating the catalog pointer; backup then publishes the older pointer as `latest.db`.
   > On a later restore, `check_catalog` sees that metadata file as newer and stops the workflow. [...]
   > This also means the design's claim that any state reached after a successful restore is safe to
   > publish is too broad. The backup may need a catalog-to-storage check before publication, while
   > accounting for orphan metadata files from incomplete commits.

   対応状況: 対応済み（第3回で再確認）。設計書の主張を正確な表現に直し、コミット途中の失敗を既知の
   リスクとして明記した（下の「Claude Code の追記」を参照）。ワークフローは変更なし。

**前回の修正への判断（Codex）**: 第1回の指摘のうち「コマンドは書き込みを終えたが後続が失敗した」ケースは
解決。コミット途中の失敗は救えず、設計書の主張が広すぎる。`backup-catalog` はアップロード/スナップショットの
失敗で raise するので、バックアップ自体の失敗は run に現れる。トークン期限ステップは `!cancelled()` なので、
バックアップ失敗後も走り、先の失敗を隠さない。30分のタイムアウトでは最後のバックアップが走らず、復旧は手動。

**Codex が検証できなかったこと**: 受け入れ条件5（マージ後の実機での実行と `latest.db` の更新確認）。

**Claude Code の追記**

- 設計書の主張が広すぎる点は妥当なので、正確な表現に直した。
- 一方で、これを blocking とは見ていない。コミット途中の失敗では、バックアップを足さない場合も次回の
  `restore-catalog` は同じく `behind` で止まる。足した場合は `latest.db` が少なくとも他テーブルの進捗を
  含むので、後退ではない。自動修復（`verify-catalog --repair` を CI で回す）は、未コミットのメタデータを
  採用するおそれがあるため入れない判断にした。Codex の判定は記録のとおり `changes-requested`、
  Status もそれに合わせて `changes-requested` のままにし、第3回でこの判断を確認する。

### 第3回 (2026-11-20) — VERDICT: approved

- スコープ: 第1回と同じ。範囲外: なし。
- 品質ゲート: `uv run nox` 全成功（808 passed）、`actionlint` 通過。

**指摘**: なし。

**前回の修正への判断（Codex）**: 設計書は、コミット途中の失敗を正確に記述している。最後のバックアップは
`backup-catalog` を省く場合と比べて回帰を起こさない（どちらでも次回の restore は止まる）。他テーブルの
進捗を保てるという理屈は妥当。手動の `verify-catalog --repair` は、未完了コミットのメタデータを採用する
可能性があるが、復旧手段としては妥当。
補足: 設計書の「`latest.db` はさらに古くなる」は不正確（タイムスタンプは新しく、古いのはそのテーブルの
ポインタ）。→ 表現を直した。

**Codex が検証できなかったこと**: 受け入れ条件5（マージ後の実機での実行と `latest.db` の更新確認）。

**Claude Code の追記**: Status は blocking が無いため `approved`。Codex の VERDICT と一致。
