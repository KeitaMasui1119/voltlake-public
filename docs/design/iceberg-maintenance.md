# Iceberg の保守: スナップショットの失効と orphan ファイルの削除(#156)

Status: approved(2026-12-12。Bronze の保持期間 30 日はあなたが決めた)

関連: issue #156、`docs/architecture/replay_strategy.md`、`docs/architecture/layers.md`。

## 背景

窓を置き換えて書くたびに、Iceberg のスナップショットが 1 つ増える。古い版のデータファイルは、古いスナップショットが
参照しているので、R2 に残り続ける。失効させて初めて、その版だけが使っていたファイルが orphan になり、物理的に消せる。

2026-12-12 時点の dev(読み取りだけで確認):
- `silver.occto_unit_generation_actuals` に orphan が 315 件。
- JEPX の Silver は、スナップショットが約 141 件(約 100 件は 7 日より古い)。「JEPX は終わった」状態ではない。
- Gold(約 85 件が失効可)と Bronze(`jepx_spot_price` が 41 件など)は、コマンドの対象外で、溜まる一方だった。
- `expire-silver-snapshots` は、`--delete` なしでも失効(カタログの書き込み、取り消せない)を実行していた。

## 決定

### コマンド

- 新しい `expire-snapshots --layer {bronze,silver,gold}`。`--layer` は必須(層を選び忘れて Gold を触らない)。
- `expire-silver-snapshots` は、prd-admin ワークフローが使っているので残し、`--layer silver` 固定の別名にする。
- **`--delete` なしは、何も変えない**。失効させるスナップショットの数と、それで orphan になるファイルの数を報告するだけ。
  orphan の数は、失効させる予定のスナップショットを除いて数える(`find_orphan_data_files(excluding_snapshot_ids=…)`)。
- `--delete` は、失効 → orphan の削除の順に実行する。
- `--delete` では、テーブルごとに失効を確定したらすぐ(orphan の走査の前に)カタログをバックアップする。
  失効はテーブルのメタデータをその場で書き換えるが、orphan の走査は大きいテーブルで何十分もかかる。2026-12-20 の定期実行は
  Bronze の北海道 power_usage で 120 分の上限に当たって止められ、その前に失効した `bronze.jepx_spot_price` が
  `latest.db` に入らず、以降のワークフローが復元で止まった。上限も 240 分に延ばした(公開リポジトリなので Actions は無料)。

### 保持期間(スナップショット)

| 層 | 既定 | 理由 |
|---|---|---|
| Bronze | 30 日 | Silver の作り直しの入力。壊れたときに前の版へ戻せる期間を、Silver より長く取る |
| Silver | 7 日 | これまでどおり。Bronze から作り直せる |
| Gold | 7 日 | Silver から作り直せる |

`--older-than-days` で上書きできる。現在の版(ブランチの HEAD)は、期間にかかわらず必ず残る。
**スナップショットの履歴は、復旧の手段ではない**。期間より古い復旧は、Raw → Bronze → Silver → Gold の作り直しで行う
(`replay_strategy.md`)。Raw(`raw/` の元ファイル)は、この保守の対象外。

### 実機での実行と、定期実行

1. この PR は、コードとテスト、文書だけ。実機では何も実行しない。
2. マージ後、dev で `expire-snapshots --layer <層>`(dry run)を層ごとに実行し、件数を確認してから `--delete` を実行する。
   カタログを書くので、`restore-catalog --force` のあと、実行中のワークフローが無いことを確認してから、1 層ずつ行う。
3. 手動の実行で問題が無ければ、週 1 回の定期実行(`dlh-dev-catalog` の `concurrency` group、他の定期実行と時刻をずらす)を、
   別の PR で足す。**足した**: `iceberg-maintenance.yml`、日曜 02:50 JST、`schedule` は `--delete` つき。手動実行は、
   `apply` にチェックを入れない限り、報告だけの dry run。

実績(2026-12-12、dev): Silver 436 件・1573 ファイル、Gold 233 件・797 ファイル、Bronze 45 件(ファイルは 0)を処理し、
全 61 テーブルの現在のスナップショットの行数とファイルの集合が、前後で一致した。

### 既知の制約

- orphan の判定は「`data/` の下にあり、どの生きたスナップショットからも参照されていないファイル」。コミット前の
  書き込み中のファイルも、そう見える。そのため、**更新から 1 日以内のファイルは、orphan として報告も削除もしない**
  (`ORPHAN_GRACE_PERIOD`)。それでも、削除はカタログを書く他のワークフローと同時に走らせない。
- カタログにテーブルが無いスキーマ CSV(まだ作っていないデータセット)は、警告を出して飛ばし、残りを続ける。
- `--older-than-days` は 1 以上。0 や負の値は、全スナップショットを失効させるので、受け付けない。
