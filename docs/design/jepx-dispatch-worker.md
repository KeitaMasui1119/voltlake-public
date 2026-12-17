# JEPX パイプラインを Cloudflare Worker から起動する

Status: approved

関連: `docs/design/jepx-scheduled-pipeline.md`(パイプライン本体)、`infra/cloudflare/jma-dispatch/README.md`
(JMA 用に作った同じ仕組み、issue #178)。

## 背景

`jepx-pipeline.yml` は `schedule`(04:20 / 12:20 UTC = 13:20 / 21:20 JST)で1日2回走る設計だが、
2026-11-20〜27 の実績は次のとおりだった(`gh run list --workflow jepx-pipeline.yml`)。

- 実行は1日1回(夜の分だけ)。昼の分(04:20 UTC)は9日間で1回も起動していない。
- 夜の分の起動は予定の 12:20 UTC より 22〜160 分遅れ、最近は延びている(11-24: 160分、11-27: 100分)。
- 起動すれば約6分で100%成功している。遅れているのは起動だけで、パイプラインは壊れていない。

JEPX は年度ファイルを毎回まるごと再公開するので、取り逃しても失われない。ただし目的である
Silver / Gold の鮮度(1日2回の更新)は守れていない。

JMA 収集は同じ原因(GitHub の `schedule` の間引き)を、Cloudflare Worker の Cron Trigger から
`workflow_dispatch` を呼ぶ形で解決した。発表の約5分後に起動し、直近の全窓で失敗0。
`workflow_dispatch` は `schedule` のように間引かれない。

## 設計

既存の Worker(`voltlake-jma-dispatch`)に JEPX の起動を足す。新しい Worker は作らない。

- `wrangler.jsonc` の `crons` に `"20 4,12 * * *"` を追加する(13:20 / 21:20 JST)。JMA の cron は変えない。
- `src/index.js` は、cron 文字列からワークフローを選ぶ表 `WORKFLOW_BY_CRON` を持つ。
  `scheduled(controller, env)` は `controller.cron` で対象を引く。**表に無い cron は throw する**
  (黙って別のワークフローを起動しない)。`wrangler.jsonc` から `WORKFLOW` 変数は外す。
- HTTP 呼び出し、ヘッダー、204 以外で throw、トークンをメッセージに出さない、という既存の挙動は変えない。
- トークンは変えない。fine-grained token は repo 全体の Actions: read/write なので、`jepx-pipeline.yml` も呼べる。
- 名前(`voltlake-jma-dispatch`)とディレクトリ(`infra/cloudflare/jma-dispatch/`)は変えない。
  変えると Cloudflare 上は別の Worker になり、トークン(読み戻せない)の再登録と旧 Worker の削除が要る。
  切り替え中に JMA の取りこぼしも出うる。名前が実態より狭い点は README に書く。

### スケジュールと排他

- JEPX の起動時刻は JMA の取得時間帯(05/06/11/12/17/18 時台 JST の :10〜:59)と重ならない。
  ingestion log は全データセット共有でロックが無いため。
- `jepx-pipeline.yml` の `concurrency: group: jepx-pipeline`(`cancel-in-progress: false`)は変えない。
  Worker と GitHub の `schedule` が両方起動しても直列化される。
- JEPX は JMA と違い、再実行が「未変更なので skip」にならない。同じ時刻に2回起動すると全体を2回走らせる
  (約6分ずつ)。JEPX の Worker は1スロットだけにし、リトライ用の追加スロットは置かない。
  Worker が落ちた日は、`schedule`(バックアップ)が遅れて拾う。

### GitHub `schedule` の扱い

この変更では `jepx-pipeline.yml` の `schedule` は残す。Worker が数日動くのを確認してから、
別PRで1日1回程度のバックアップに間引く(JMA の #193 と同じ進め方)。Worker 未検証のまま
`schedule` を減らすと、Worker が動かなかった場合に更新が止まるため。
併用期間の消費は約720分/月(1日4回 × 約6分)で、無料枠 2,000 分に収まる(JMA の約900分を足しても)。

### 既知のリスク

- Worker と `schedule` の両方が走る間は、同じ日に最大4回走る。`concurrency` で直列化されるだけで、
  結果は同じ。消費は上記のとおり。
- トークンの期限切れ、Cloudflare 側の障害では起動しない。`schedule` のバックアップが拾う。
  期限は README の「Token expiry」で管理する(JMA と共通)。
- デプロイは手作業(`npx wrangler deploy`)。マージしただけでは Worker は更新されない。

## タスク

- [x] 設計メモ(このファイル)
- [x] `index.js` と `wrangler.jsonc`(cron → ワークフローの表)
- [x] テスト(JEPX / JMA / 未知の cron、`wrangler.jsonc` の cron と表のずれ)
- [x] README、`jepx-pipeline.yml` のコメント、`CLAUDE.md` の更新
- [ ] マージ後、`npx wrangler deploy`(手元)
- [x] 数日後、`schedule` の間引き(#204。cron を 21:20 JST の 1 本にした)
- [ ] JMA の信頼性調査(Worker から R2 へ直接書く案など)の結果次第で、この Worker の構成を見直す

## 受け入れ条件

1. `uv run nox -s worker` と `uv run nox` が成功する。
2. `wrangler.jsonc` のすべての cron に対応するワークフローがあり、表に無い cron は起動せずに失敗する(テスト)。
3. JEPX の cron は JMA の取得時間帯と重ならない。
4. (デプロイ後)13:20 / 21:20 JST の数分後に `workflow_dispatch` の run が出て、`check-jepx-gold` まで成功する。
