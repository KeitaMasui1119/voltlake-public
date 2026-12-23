# でんき予報に中国と関西を追加する

Status: approved

関連: `docs/design/power-usage-areas.md`、`docs/design/power-usage-scheduled-pipeline.md`、
`docs/design/power-usage-silver-read.md`、#141。

## 背景

残り 7 社の調査(2026-12-05、`docs/architecture/data_model.md`)で、中国と関西は今の `parse_snapshot` で
そのまま読めると分かった。ユーザーの決定: 対象は中国と関西、定期実行には手動で確認してから入れる、過去分は直近だけ。

## 確認した事実

| 会社 | 番号 | 日別の URL | 確認できた過去 |
|---|---|---|---|
| chugoku | 07 | `https://www.energia.co.jp/nw/jukyuu/sys/juyo_07_{YYYYMMDD}.csv` | 2023-04-01 は読めた(下限は未確認) |
| kansai | 06 | `https://www.kansai-td.co.jp/yamasou/juyo_06_{YYYYMMDD}.csv` | 2026-11-01 は 200、2025-04-01 は 404 |

- ブロックの数と行数は北陸と同じ。見出しの違いは関西の毎時表の「予想値」(北陸は「予測値」)だけで、解析は位置で読む。
- 利用条件: 両社とも私的使用を超える無断の複製・二次利用は不可。実ファイルはコミットせず、公開しない。

## 設計

会社の表に 2 行足す。コマンド、raw / bronze / silver、オーケストレーターの `--area` は表から決まる。

- `src/pipeline/power_usage/power_usage_common.py`: `chugoku` と `kansai`。`earliest_date` は確認できた日で、下限ではない。
- 関西の月別 ZIP(`/yamasou/{YYYYMM}_jisseki.zip`)は足さない。日別ファイルは古い日から消えるようで、今の ZIP の
  条件(固定の `daily_files_from` より前だけ)に合わない。直近 7 日は日別で足りる。過去分を取るときに設計する。
- スキーマ CSV: `power_usage_{chugoku,kansai}/` に、既存の会社と同じ内容(同一はテストで固定)。
- `power-usage-pipeline.yml`: 手動の `areas` で 2 社を許す。既定(定期実行)は北陸と中部のまま。

## タスク

- [x] テスト(先に失敗を確認する)
- [x] 会社の表、スキーマ CSV、ワークフロー、ドキュメント
- [x] 読み取りだけの確認

## 受け入れ条件

1. `chugoku` と `kansai` の 3 コマンドずつと `run-power-usage-orchestrator --area` が使える。
2. 2 社のスキーマ CSV が既存の会社と同一(テストで固定)。
3. ワークフローは手動の `areas` で 2 社を受け付け、既定は北陸と中部のまま。
4. 両社の直近 1 日の実ファイルが、実装したスクレイパーと `parse_snapshot` で読める(R2 とカタログに書かない)。
5. `uv run nox` が全成功。

## 確認(マージ後。カタログと R2 に書くので、始める前に確認を取る)

1. `restore-catalog --force` → `setup.manage_iceberg` で bronze の 3 + 3 テーブルを作る(silver は書き込み時に
   できる)。カタログのバックアップを確かめる。
2. ワークフローを手動起動(`areas: chugoku kansai`、直近 7 日)。GitHub から取得できること、所要時間、silver の
   行数を確かめる。
3. 成功したら、別の PR で定期実行の既定に 2 社を足す。拒否されたら足さず、回避もしない。

テーブルを作る前に 2 社を指定して実行すると、bronze で失敗する。

## 実装メモ

- 受け入れ条件 4 は 2026-12-05 に確認した: 2026-12-04 のファイルを実装した `PowerUsageScraper` で取得し(保存なし)、
  `parse_snapshot` に通すと、中国は 8,738 バイト、関西は 9,049 バイトで、どちらも毎時の実績 24 個、5 分の実績 288 個
  が埋まっていた。

## レビュー指摘

### 第1回 (2026-12-05) — Codex: changes-requested / Status: approved
ゲート: `uv run nox` 全成功 (1212 passed)

| # | 重要度 | 箇所 | 指摘（要約） | 対応 |
|---|---|---|---|---|
| 1 | advisory | docs/tasks/tasks.md:77 | `run-power-usage-orchestrator --area` の選択肢に中国と関西が無い | 済: 追記した |

未検証: 受け入れ条件 4 は実装メモの記録のみ(リポジトリのテストは実ファイルを読まない)。マージ後のテーブル作成と
手動実行。
Claude の見解: Codex の VERDICT は changes-requested だが、指摘は advisory の 1 件だけで blocking は無いため、
定義どおり approved とする。
