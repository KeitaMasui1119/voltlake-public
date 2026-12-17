# でんき予報(power_usage 3社)を GitHub Actions で毎日自動実行する

Status: approved

関連: `docs/design/occto-scheduled-pipeline.md`(手本)、`docs/design/power-demand-orchestrators.md`(#140)、
`docs/design/power-usage-areas.md`、#169(R2 トークンの更新)。

## 背景

北陸・中部・沖縄のでんき予報は `run-power-usage-orchestrator --area …` で raw → bronze → silver を 1 回で通せるが、
手動でしか流していない。過去の日別ファイルは各社のサイトに残り、後から取り直せるので、OCCTO と同じ形にする。

## 確認した事実

- bronze / silver の 9+9 テーブルは dev のカタログに作成済み。
- raw は manifest のハッシュが同じならスキップし、bronze は未処理のスナップショットが無ければ SKIPPED、
  silver は日ごとに最新の `file_updated_at` を採る。7 日を毎回流しても重複せず、後からの訂正も拾える。
- 前日分(2026-12-04)のファイルの `UPDATE` 時刻は、2026-12-05 11:43 の時点で、北陸 08:00、中部 11:35、
  沖縄 00:13 だった。**中部の D-1 は 10:10 より後にも更新される。** 次の実行が新しいハッシュを新しい
  スナップショットとして取り込むので、D-1 の silver は約 1 日遅れて確定する(1 回の観測に基づく)。

## 設計

**毎日 10:10 JST(`cron: "10 1 * * *"`)に、3 社それぞれ D-7〜D-1(JST)を流す。起動は `schedule` だけ。**

- **Worker を使わない**(ユーザー決定、2026-12-05): 取り直せるデータで、7 日の遡りが落ちた実行と遅れを吸収する。
  `schedule` の遅れが問題になったら、JEPX と同じ形で Worker を足す。
- **時刻**: `dlh-dev-catalog` を使う JEPX(13:20 / 21:20)と OCCTO(16:40)から離す。ただし `schedule` は数時間
  遅れることがあり、重なりは防ぎきれない。グループは待機中の実行を 1 本しか持たないので、取り消された
  でんき予報の実行は翌日の遡りが取り戻す。中部の更新を待って 13:20 に寄せると JEPX と重なるので、10:10 とする。
- **1 ジョブで 3 社を順に**: restore は 1 回。1 社が失敗しても残りを続け、最後に失敗があれば exit 1。
  backup は失敗の後でも実行する。
- **手動起動**: `from_date` / `to_date` / `areas`。入力は env 経由で受け、日付は `YYYY-MM-DD`、会社は固定の
  3 つだけを許す。既定の `to_date` は昨日(JST)。

### ワークフローを安全にするための Python の修正(承認済みの計画からの追加)

オーケストレーターは bronze の `ValueError` をすべて SKIPPED にしていた。「未処理のスナップショットが無い」
(7 日のうち大半が当たる正常系)のほかに、**パーサーの形式エラーも `ValueError`** なので、定期実行では
ファイルの形式が変わっても exit 0 になり、失敗メールが出ないまま毎日スキップされる。

- `common/raw_ingestion_log.py` に `ValueError` の派生 `NoUnprocessedSnapshotError` を足し、
  `resolve_latest_raw_object_by_snapshot_date` の「該当なし」だけで送出する(他の呼び出し元は変わらない)。
- `pl_power_usage.py` はこの例外だけを SKIPPED にする。他の `ValueError` は `failed` ステップとして
  run log に記録して再送出する。
- 壊れた日があると、その会社はその日で止まり silver も更新されない。失敗は、その日が 7 日の窓から出るまで毎日続く。
  窓から出た日は未処理のまま残るので、直してから `from_date` / `to_date` で取り戻す。
- JEPX・OCCTO・需給実績の同じ形は `docs/design/orchestrator-skip-narrowing.md` で直した。例外はそこで
  `NoSnapshotFoundError` に改名した。

## 初回の実行と変更(2026-12-05)

手動起動(run 47481371047、既定の 3 社・7 日)の結果:

- 北陸と中部は silver まで成功。1 社あたり約 12 分で、大半は 5 分値(`interval5`)の silver だった。
- 沖縄は、最初のファイルの取得で `www.okiden.co.jp` が **403** を返した。同じスクレイパーは自宅の PC からは取得
  できた(2026-12-05 14:24 JST)。GitHub のランナーからの接続を拒否していると考えられるが、理由は未確認。
- 3 社なら約 36 分以上になり、30 分の制限を超えていた。

変更(ユーザー承認):

- 既定の会社を**北陸と中部**にする。`areas` で沖縄を指定することはできる(拒否が続く間は失敗する)。
  拒否を回避する方法は取らない。当面、沖縄は必要なときに自宅の PC から手動で流す。
- 制限時間を **60 分**にする。
- 手動でカタログを書くコマンドは、09:40 JST からこの実行が終わるまで避ける。

上の「設計」の「3 社」は当初の内容で、この変更で既定は北陸と中部になった。受け入れ条件は書き換えた。
範囲外: `interval5` の silver の高速化、沖縄の取得方法(利用条件の確認を含む)。

## 追記: 中国と関西を既定に加える(2026-12-06)

2026-12-06 の手動起動(`areas: chugoku kansai`、7 日)で、ランナーから 2 社とも 403 なしで取得でき、約 11 分で成功した
(北陸と中部の 2 社は約 5 分、#231 の PyIceberg 読み取りの効果)。これを受け、ユーザーの指示で既定の会社を
**北陸・中部・中国・関西**の 4 社にした。制限時間(60 分)は変えない。沖縄は従来どおり既定に入れない。
受け入れ条件 1 の「既定の会社」は、この 4 社を指す。

## タスク

- [x] `NoUnprocessedSnapshotError`(テスト先行)
- [x] `.github/workflows/power-usage-pipeline.yml`
- [x] ドキュメント(`CLAUDE.md`、`.github/workflows/CLAUDE.md`、関連する設計書と `tasks.md`)

## 受け入れ条件

1. 毎日の実行で、既定の会社(北陸と中部)の D-7〜D-1 が silver まで入り、`metadata.pipeline_run_log` に `power_usage_<area>` が残る。
2. 1 社が失敗しても残りの会社は流れ、ジョブは失敗で終わる。
3. bronze のパースエラーは SKIPPED にならず、ジョブが失敗する。
4. `uv run nox` が全成功。

## 確認(マージ後)

- 手動起動を 1 回(既定の 7 日・3 社)。直前に、実行中・待機中の JEPX / OCCTO が無いことを確かめる
  (待機中があると、新しい実行に置き換えられて取り消される)。中部・沖縄の初の実データ実行を兼ねる。
- 翌日以降に `schedule` の実行が起きたことを確かめる。

## 実装メモ(計画からの逸脱)

- 承認済みの計画は「Python の変更は不要」だったが、上の `NoUnprocessedSnapshotError` を追加した。
- 計画の「前日分は日付が変われば出そろう」は誤りで、中部は昼ごろにも更新していた(「確認した事実」)。時刻は変えていない。

## レビュー指摘

### 第1回 (2026-12-05) — Codex: approved / Status: approved
ゲート: `uv run nox` 全成功 (1161 passed)

| # | 重要度 | 箇所 | 指摘（要約） | 対応 |
|---|---|---|---|---|
| 1 | advisory | .github/workflows/power-usage-pipeline.yml:78 | 日付の検証は形式と `date` が解釈できることだけを見る。`2026-02-30` は正規化されて通り、CLI に渡りうる。往復一致で検証すべき | 対応不要（下の見解） |

未検証: マージ後の手動起動（3社の実データ、受け入れ条件 1・2）と、翌日以降の `schedule` の実行。
Claude の見解: #1 は再現しない。GNU `date -d 2026-02-30` は `invalid date` で終了コード 1 を返し（2026-12-05 に実行して確認）、ワークフローの `is_date` はこれを拒否する。

### 第2回 (2026-12-05) — Codex: changes-requested / Status: changes-requested
ゲート: `uv run nox` 全成功 (1168 passed)。対象は「初回の実行と変更(2026-12-05)」の差分。

| # | 重要度 | 箇所 | 指摘（要約） | 対応 |
|---|---|---|---|---|
| 1 | blocking | docs/design/power-usage-scheduled-pipeline.md:78 | 受け入れ条件が毎日 3 社の silver を求めたままで、沖縄を既定から外した定期実行では満たせない | 済: 受け入れ条件 1・2 を書き換えた（文言のみ。再レビューは省略、2026-12-05 にユーザーが合意） |

> "As written, the scheduled workflow cannot satisfy that criterion when Okinawa is excluded by default."

未検証: マージ後の定期実行（北陸と中部、60 分以内）。
