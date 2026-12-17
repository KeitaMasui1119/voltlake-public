# 需給データ(supply_demand_actuals / area_supply_demand)を毎日取り込む

Status: approved

関連: `docs/design/area-supply-demand.md`(定期実行を見送っていた)、`docs/design/power-demand-orchestrators.md`、
`docs/design/power-usage-scheduled-pipeline.md`(手本)、`docs/design/occto-scheduled-pipeline.md`。
ユーザーの指示(2026-12-12): 「定期実行を足してください。」

## 背景

定期実行が無かったのは、次の 2 種類のデータだった。どちらも公開が続くファイルなので、取りこぼしても後から取り直せる。

| データ | 会社 | ファイル | 実行する単位 |
|---|---|---|---|
| supply_demand_actuals | 東北・中国・四国 | 暦年 1 本の CSV(1 時間値) | `run-supply-demand-actuals-orchestrator --company X` |
| area_supply_demand | 北海道・東京・中部・関西 | 月 1 本の CSV(30 分値) | scrape → raw-to-bronze → bronze-to-silver(`--area X`) |

## 設計

**毎日 05:40 JST(`cron: "40 20 * * *"`)に 1 本のワークフロー(`supply-demand-pipeline.yml`)で両方を流す。起動は `schedule` と `workflow_dispatch`。**

- **時刻**: `dlh-dev-catalog` を使う他の実行(JEPX 13:20 / 21:20、電力使用状況 10:10、OCCTO 16:40、JMA 19:20、
  HJKS 23:40、日曜 02:50 のメンテナンス)から離す。`schedule` は数時間ずれるので、手動実行の前は
  `gh run list --status in_progress` / `--status queued` を見る。
- **supply_demand_actuals**: 3 社それぞれ D-7〜D-1(JST)。年 CSV を 1 回取得し、日ごとに bronze へ。bronze は
  取り込み済みの日を飛ばす(修正は拾わない。従来どおり)。
- **area_supply_demand**: 4 エリアそれぞれ、scrape の既定(前月と当月)。前月を毎回取り直すのは、翌月中の修正を拾うため。
  raw は sha256 が manifest と同じならスキップ。bronze は変わった行だけ追記。silver は日付範囲を指定せず、
  bronze 全体から作り直す(1 エリア 2 年分で約 3 万行。小さい)。
- **失敗の扱い**: 1 社・1 エリアの失敗で他を止めない。全部回してから、ステップを失敗にする。2 つ目のステップは、
  1 つ目が失敗しても動く(取得元のサイトが別)。raw の取得に失敗したエリアは bronze に進まない。
- **カタログ**: 他の実行と同じく、先頭で `restore-catalog`、最後に `backup-catalog`(失敗しても実行)、
  `dlh-dev-catalog` の `concurrency` を共有する。
- **入力**: `from_date` / `to_date`(supply_demand_actuals の範囲)、`companies`、`areas`。日付と名前は
  環境変数経由で検証してからコマンドラインに渡す。
- **トークン期限の確認**: 他と同じ composite action を最後に呼ぶ。

## マージ後の手動実行(2026-12-12)

3 社・4 エリアすべて成功、9 分 17 秒。7 社のサイトはランナーに 403 を返さなかった。`schedule` の実行もその後成功している(run 49089477341、2026-12-13 ほか)。

## 当初の未検証事項

- 7 社のサイトが GitHub Actions のランナーに 403 を返さないか。電力使用状況の沖縄は返した(CLAUDE.md)。返す場合は、
  その会社を既定から外し、回避はしない。
- 所要時間。実測するまでジョブの上限は 60 分のままにし、測ってから詰める。
- 初回の `schedule` の実行(2026-12-13 に成功を確認)。

## 受け入れ条件

1. `workflow_dispatch` の手動実行で、既定の 3 社・4 エリアが全部成功する(変更が無ければ raw は「保存なし」)。
2. 失敗した会社・エリアがあっても、他は取り込まれ、ステップが最後に失敗する。
3. カタログが復元され、最後にバックアップされる。

## 追加: OCCTO の需要実績(2026-12-15)

3 つ目のステップとして `occto_area_demand_actuals`(OCCTO 系統情報サービスの需要実績・日別、全 10 エリア)を足した。
範囲は supply_demand_actuals と同じ D-7..D-1(`from_date` / `to_date` の入力もそのまま効く)。前の 2 ステップが
失敗しても動く(取得元が別)。1 つのコマンドが失敗したらそこで止まる(scrape が失敗すれば bronze・silver は動かない)。
マージ後の手動実行(2026-12-16、run 49575123483)でランナーから occtonet3.occto.or.jp に届くことを確かめた。
このステップは 55 秒、ジョブ全体は 10 分 15 秒で、全ステップ成功。
OCCTO のステップを含む初回の `schedule` の実行(2026-12-16、run 49762453822)も全ステップ成功。設計・時間の見積もり・実行結果は
`docs/design/occto-area-demand-actuals.md`。
