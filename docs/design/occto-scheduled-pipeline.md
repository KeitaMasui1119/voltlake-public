# OCCTO ユニット別発電実績を GitHub Actions で毎日自動実行する

Status: approved

関連: PR #212(カタログを書くワークフローの共通 concurrency グループ `dlh-dev-catalog`)、
`docs/design/jepx-scheduled-pipeline.md`(手本)、#169(R2 トークンの更新)、#162 / #166(未公開日の HTML)、
`docs/tasks/plan_occto_pipeline.md`。

## 背景

OCCTO は手動でしか流しておらず、dev のデータはとびとびの数日分しかない(2024-03-25 / 2025-03-25 / 2026-03-25 /
2026-10-24。2026-08-10 は raw だけで bronze 未処理)。後から取り直せるデータなので、方針どおり GitHub Actions で
JEPX と同じ形にし、これからの分を途切れずに貯める。

## 確認した事実

- 前日分は当日 15:30 JST ごろ公開される(`plan_occto_pipeline.md` 0-3、`更新日時 2026/08/02 15:30:28` の実測)。
  未公開の日は 200 で HTML を返し、`reject_html_body()` が `UnexpectedHtmlResponseError` で止める(何も保存しない)。
- `run-occto-orchestrator` は `--target-date`〜`--to-date` の日ごとに raw → bronze、最後に silver を 1 回流す。
  raw は manifest のハッシュが同じならスキップ、bronze は未処理のスナップショットが無ければ SKIPPED。
  失敗したステップがあれば exit 1。`--catalog` を取るので、成功すると CLI がカタログをバックアップする。
- bronze / silver のテーブルは dev に作成済み。Python の変更は要らない。

## 設計

**毎日 16:40 JST(07:40 UTC)に、直近 7 日分(D-7〜D-1、JST)を流す。**

- **7 日の遡り**: GitHub の `schedule` が落ちた日や、公開が遅れた日の分を、次の実行が自動で取り戻す。取得済みの日は
  raw がスキップされるので、追加の負荷は 1 回あたり CSV 7 件のダウンロード(1 件 471 行程度)だけ。
- **16:40 JST**: 15:30 の公開の後。JEPX(13:20 / 21:20)とは、同じ `dlh-dev-catalog` グループで待ち合う。
  GitHub はグループごとに待機中の実行を 1 本しか持たないので、時刻をずらす。JMA の取得はカタログに触れず、別グループ。
- **起動は `schedule` だけ**(Worker は使わない)。取りこぼしは 7 日の遡りが吸収し、失われるものは無い。
- **D-1 が 16:40 にまだ未公開**なら、その実行は失敗する(GitHub の失敗メール)。オーケストレーターは古い日から順に
  raw → bronze を進めるので D-7〜D-2 は bronze まで入るが、silver は最後に 1 回だけなので、その回は更新されない。
  翌日の実行が D-1 を取り、7 日分の silver を作り直す。未公開の日を黙って飛ばす処理は入れない(公開の遅れに
  気づけなくなるため)。

### ワークフロー `.github/workflows/occto-pipeline.yml`

`jepx-pipeline.yml` と同じ構成:

1. secrets(`DEV_R2_*`)の確認
2. checkout、`./.github/actions/setup-python-with-uv`
3. `restore-catalog`(バックアップがストレージより古ければ止まる)
4. 日付の決定: 既定は `TZ=Asia/Tokyo date -d '7 days ago'` 〜 `-d yesterday`。`workflow_dispatch` の入力
   `from_date` / `to_date`(YYYY-MM-DD)で上書きできる(手動の取り戻し用)。入力は形式を検査してから使う。
5. `run-occto-orchestrator --target-date <from> --to-date <to>`
6. `backup-catalog`(restore が成功していれば、途中で失敗しても実行)
7. トークン期限の確認

`concurrency: dlh-dev-catalog`(`cancel-in-progress: false`)、`permissions: contents: read`、`timeout-minutes: 30`、
secrets はステップ単位(checkout や setup-uv に見せない)。

### トークン期限の確認を composite action にする

`.github/actions/check-r2-token-expiry/action.yml`。今は JMA と JEPX のワークフローに同じステップが 1 つずつあり、
期限の日付も 2 か所にある。3 本目を足すと、#169 の更新で直し漏れる場所が増えるので、日付を 1 か所にまとめる。
JMA / JEPX のワークフローもこれを使うように置き換える(振る舞いは同じ)。

## 範囲外(別途判断)

- 2024-03-25 からの過去分の一括取得(約 980 日)。`workflow_dispatch` の日付入力、または手元から流せる。
- 2026-08-10 の未処理の raw(`ingest-occto-raw-to-bronze --target-date 2026-08-10 --use-ingestion-log`)。

## タスク

1. 設計書(この文書)
2. `.github/actions/check-r2-token-expiry/action.yml`、JMA / JEPX のワークフローの置き換え
3. `.github/workflows/occto-pipeline.yml`
4. ドキュメント: `CLAUDE.md`(定期実行の段落)、`README.md` の OCCTO 節、#169 の手順に書く場所

## 受け入れ条件

1. `uv run nox` が全成功(actionlint がワークフローと composite action を検査する)。
2. マージ後の手動起動(`gh workflow run occto-pipeline.yml`): 全ステップ成功、silver に D-7〜D-1 の日付が入る、
   `verify-catalog` で全テーブルが最新。
3. 2 回目の手動起動: raw は全日スキップ、bronze は SKIPPED、silver の行数は変わらない。
4. 翌日 16:40 の定期実行が `schedule` で起動している。

## レビュー指摘

### 第1回 (2026-11-29) — VERDICT: approved

- スコープ: コミット 25e1c0f(このブランチの 1 コミット。下の e4dcbf2 は PR #212 で範囲外)。範囲外: なし。
  依頼文の基点のハッシュを誤って書いた(3f3d8b4)が、Codex は `HEAD^...HEAD` を正しく見た。
- 品質ゲート(Claude Code が実行): `uv run nox` の lint / format_check / typecheck / test(1032 件、カバレッジ 83.45%)/
  worker / audit すべて成功。pre-commit の actionlint と check-yaml も成功。

**指摘**

1. **advisory** — `.github/workflows/occto-pipeline.yml:78`
   > The date check accepts impossible calendar dates because GNU `date -d` normalizes some invalid dates. For example,
   > `2026-02-31` passes this step, then the CLI rejects it when parsing the date, so the run fails later than the
   > workflow's input validation suggests.

   対応状況: 対応不要(下の追記を参照)

**Codex が確認したこと**: 入力は env 経由で、引用符つきでコマンドに渡るので、シェルの注入は起きない。checkout は
2 つのローカル composite action より前。日付は `Asia/Tokyo` で計算している。取得済みの日は raw がスキップ、最後の日が
未公開なら前の日は bronze まで入り silver は動かず、restore が成功していれば backup は走る。トークンの確認は、
取り消し以外の失敗の後でも走る。16:40 JST は JEPX の 13:20 / 21:20 と離れている。受け入れ条件 1 は検証済み。

**Codex が検証できなかったこと**: 受け入れ条件 2〜4(マージ後の手動起動と定期実行)。

**前回の修正への判断**: 初回のため無し。

**Claude Code の追記**

- 指摘 1 の前提は、このリポジトリの環境では成り立たない。GNU coreutils の `date -d` は、手元(WSL、GitHub の
  ubuntu ランナーと同じ GNU)で `2026-02-31`・`2026-02-29`・`2026-13-01` をすべて拒否し、`2026-02-28` だけを通した
  (2026-11-29 に確認)。仮に通っても、CLI の `date.fromisoformat()` が、何も書く前に拒否する。変更しない。
- Status は blocking が無いため `approved`。Codex の VERDICT と一致。
