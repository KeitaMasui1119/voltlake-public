# JEPX 以外の Gold を dbt で作る

Status: approved

関連: `docs/design/basin-catalog-poc.md`(12/25 の dbt の決定)、`docs/design/jepx-gold.md`、`docs/design/basin-catalog-migration.md`。

## 背景

Gold があるのは JEPX だけで、ほかのデータは Silver までで止まっている。2026-12-30 に Keita から「残りのデータソースの gold table と、
gold までの pipeline を、DuckDB + dbt などのモダンデータスタックで作る」という指示があり、次の 3 点を決めた。

| 決めること | 決定(2026-12-30 Keita) |
|---|---|
| dbt の結果をどう Iceberg に書くか | 変換とデータテストは dbt と DuckDB。**テストに通った結果だけ**を、今の PyIceberg の書き込みで Gold に書く |
| 本番のどこまで進めるか | CI が通った PR のマージ、定期実行への組み込み、本番カタログへの新しい Gold 表の作成と全期間分の書き込みまで |
| 表の構成 | データごとに 1 組の表と、データをまたぐ「日 × エリア」の表 1 つ |

### 12/25 の決定からの変更

12/25 には「dbt は、Basin への本移行の後に、gold の新しい 1 表で試し、全体に広げるかはその結果で決める」とした。これを次のとおり変える。

- **移行の前に始める。** 12/25 の案は dbt が Iceberg に直接書く形で、SQLite のカタログには DuckDB から書けないため、移行を待つ必要があった。
  今回は dbt に Iceberg を書かせないので、カタログの種類に関係なく動く。
- **1 表で試す段階を、データごとの PR に置き換える。** 1 つ目(OCCTO のエリア別需要)を本番で確かめてから、次のデータに進む。
- Silver と JEPX の Gold を Python のままにする決定は変えない。

## 設計

### 流れ

`run-gold-orchestrator --dataset <名前>`(`src/orchestration/pl_gold.py`)が、データごとに次を行う。

1. 一時フォルダに DuckDB のファイルを作る。`dbt parse` の依存関係から、必要な Silver の表だけを調べ、`silver.<表>` というビューにする
   (場所は `table_location()`、読み方は `iceberg_scan_relation()`)。
2. そのファイルに対して `dbt build` を実行する。モデル(表の計算)とデータテストが動く。
3. **すべて合格したときだけ**、できた表を 1 つずつ Iceberg に書く(`src/common/gold_publish.py`)。不合格なら何も書かず、公開中の表は前のまま残る。
4. 各段の結果を `metadata.pipeline_run_log` に記録する。`run_id` は Gold の行の `execution_id` と同じ。

dbt を別プロセスで動かすのは、dbt の DuckDB アダプタが接続を開いたままにし、DuckDB は同じファイルを別の設定で同時に開けないため。

12/25 の試験では「dbt のデータテストは書き込みの後に動き、不正な行はもう表に入っている」ことが分かっていた。この形では書き込みの前にテストが動く。

### 毎回、全期間を作り直す

- Gold は日単位の集計で小さい(エリア別需要は 1 万行)。元の Silver を全期間読んでも、数秒から十数秒で終わる(最大は OCCTO ユニット別の 2,060 万行)。
- 後から訂正された日を追いかける仕組みが要らず、初回の実行がそのまま全期間の作成になる。
- 書き込みは、表全体の置き換えを 1 回のコミットで行う(`write_window_replace(overwrite_filter=AlwaysTrue())`)。

その代わり、入力が欠けたまま作り直すと行が消える。書く前に次を確かめ、合わなければ書かない。

- モデルの列と、スキーマ CSV の列が一致する(`write_window_replace()` は、足りない列を黙って null で埋め、余分な列を捨てるため)。
- キー(スキーマ CSV の `is_identifier`)が重複しない。
- 0 行ではない。公開中の行数の 9 割を下回らない(意図した減少なら `--allow-shrink`。0 行は常に拒否)。

### 1 つのデータの中の複数の表

表ごとに別のコミットになる。途中で書き込みに失敗すると、同じデータの表の間で世代がずれる。次の実行で全体を作り直すので自然に直る。
ずれは `execution_id` の違いで分かる。

### dbt プロジェクト

空だった `src/dbt/jepx_power/` を `src/dbt/voltlake/` に置き換える。

| 場所 | 内容 |
|---|---|
| `models/sources.yml` | 読む Silver の表 |
| `models/marts/<データ>/` | Gold の表。ファイル名が `gold.<表>`、フォルダ名が `--dataset` の値 |
| `tests/generic/` | 共通のデータテスト(キーの重複、値の範囲、鮮度) |
| `.sqlfluff` | SQL の書き方の規則。`nox -s lint` で動く |

- **スキーマの正は、これまでどおり `configuration/iceberg/schema/gold/<データ>/<表>.csv`。** 列の型は SQL で明示する。
- 「今日」は変数 `as_of_date`(JST)で渡す。モデルの中で現在時刻を読まない。
- `profiles.yml` の値はすべて環境変数から取る。利用統計の送信は止める。

### 定期実行

元の Silver を作る workflow の最後、カタログのバックアップの前に Gold の段を足す。前の段が失敗しても動かす
(複数のデータを扱う workflow で、1 つの失敗がほかの Gold を止めないため)。

### Basin への切り替え後

カタログは `get_catalog()` / `table_location()` を通すので、切り替え後もそのまま動く見込み。新しい Gold 表も移行の対象に自動で入る。
dbt から Iceberg に直接書く形に変えるかは、切り替えの後に改めて決める。

## 表

### `gold.occto_area_demand_daily`(日 × エリア、10 エリア)

`silver.occto_area_demand_actuals` の 1 時間値を日にまとめる。需要電力量(MWh)、最大・最小の需要(MW)とその時刻、値のある時間数。

- 1 時間の MWh は、その 1 時間の平均 MW と同じ数になる。最大・最小は「1 時間平均の MW」で、瞬間の値ではない。
- 同じ値が並ぶときは早い時刻を取る。
- 24 時間そろわない日も載せ、`hour_count` で分かるようにする。

### `gold.area_supply_demand_daily`(日 × エリア、8 社)

`silver.area_supply_demand_<エリア>` の 30 分値(MW)を日にまとめ、8 社を 1 つの表にする。電力量は「MW × 0.5 時間」の合計(MWh)。
沖縄と九州はない(沖縄は未取得、九州は規約で取得できない)。

- **公表ファイルの「合計」欄は使わない。** 東京の 2024 年 1 月に、合計が 0 や数千 MW ずれたコマがある(417 コマ。最大は 2024-01-30 の
  13:30 で、需要 37,080 MW に対して合計 0)。需要と電源別の値から計算する。
- **再エネは、水力・地熱・バイオマス・太陽光・風力の合計**(揚水は入れない)。比率は需要に対する割合で、余りを他エリアに送ったり
  ためたりする日は 1 を超えうる。
- **揚水・蓄電池・連系線は符号付きなので、向きごとに 2 列に分け、どちらも正の数で持つ**(発電と動力、放電と充電、受電と送電)。
- **会社が空欄にしている電源は null のまま**にする(四国の地熱など)。0 とは意味が違う。
- 需要が空欄のコマ(先の日付の空の行)は除く。**48 コマそろわない日も載せる**(OCCTO の表と同じ)。当日は途中までの合計と最大・最小になるので、
  1 日分として使う側が `slot_count = 48` で選ぶ。
- エリアごとの鮮度(5 日)は警告に留める。1 社のサイトが長く止まっても、ほかのエリアを更新するため(東北は 2026-10-31 で止まっている)。
  全エリアが止まったときは失敗にする。

### `gold.power_usage_daily`(日 × エリア、7 社)

でんき予報の 1 時間値と日次まとめを、7 社まとめて 1 つの表にする。Silver の単位は万 kW なので、10 倍して MW にする。

- **予想最大電力は 2 種類持つ。** 当日の最後の報告に載った当日予想と、前日の最後の報告に載った翌日予想。当日予想は日中に
  直す会社があるので、予想の当たり具合は前日予想で見る。
- 差は「実績の最大 − 予想」、比率は実績の最大に対する割合。24 時間そろわない日は、最大がまだ出ていないかもしれないので null。
- 前日の報告を持っていない日は、前日予想も null。
- 沖縄は定期実行に入れていないので、エリアごとの鮮度の警告から外す。
- **中国の需要は、OCCTO のエリア別需要より毎日 1% ほど小さい**(ほかは 0.0〜0.2%)。公表元の定義の差とみられ、直さずに載せる。

**北陸の 2025-12-12 以前は載せない。** `silver.power_usage_hokuriku_*` の 2020-04-01〜2025-12-12(2,082 日)は、中身が沖縄の
でんき予報だった。OCCTO のエリア別需要と比べられる 14,894 時間で、96% が沖縄の値と 10 MW 以内で一致し(相関 0.9997)、北陸の値と
一致した時間は 1 つもない。2026-10-30 以降は、北陸の値と全時間で一致する。Raw のファイル(2026-08-15 に取得)の時点で沖縄の値なので、
直すには取り直しが要る。既存の表は変えず、Gold で除くだけにした(`macros/power_usage.sql` の `keep_reported_by`)。

### `gold.supply_demand_actuals_daily`(日 × エリア、東北・中国・四国)

需給実績の 1 時間値(万 kW)を日にまとめる。需要電力量、最大・最小の需要とその時刻、時間数。供給力を公表しているのは四国だけなので、
最大需要の時刻の供給力は四国だけに入る。今あるのは 2026-08-14 以降の 26 日分(東北は 16 日分)。

### `gold.occto_unit_generation_daily`(日 × ユニット)と `gold.occto_generation_by_fuel_daily`(日 × エリア × 燃種)

OCCTO のユニット別発電実績(30 分ごとの kWh)を日にまとめ、さらにエリアと燃種で足し上げる。

- 最大出力は、いちばん多いコマの kWh を 2 倍した平均出力(MW)。
- 発電所名・エリア・燃種は、その日の行の値を使う。6 ユニットは途中で変わる。
- **日本語の区分は dbt の seed で英語名に直す**(`seeds/area_names.csv`、`seeds/occto_fuel_types.csv`)。seed は使い捨ての DuckDB の中だけに
  でき、公開しない。知らないエリア名が来たら公開を止める。知らない燃種は `unmapped` として載せ、警告を出す(発電量は正しいため)。元の区分が空なら `unknown`。
- 値が空のコマは 0 とみなさない。`slot_count` と `missing_slot_count` で分かるようにする(関西の揚水などに、2 年半で 4,019 コマ)。
- 水力には揚水を含む。元のデータが分けていない。
- **載るのは OCCTO が公開するユニットだけ**なので、エリアの発電量の合計ではない。
- 2026-08-14〜11-21 のうち 99 日は Silver にもない。欠けた日は行を作らない。

ほかのデータの表は、それぞれの PR でここに足す。

## タスク

- [x] dbt プロジェクトと共通のデータテスト
- [x] 実行(`common/dbt_project.py`)、書き込み(`common/gold_publish.py`)、オーケストレータ、CLI
- [x] `gold.occto_area_demand_daily` と、`supply-demand-pipeline.yml` への組み込み
- [x] SQLFluff を `nox -s lint` に追加
- [x] 本番で動かし、Gold を Silver と突き合わせる(PR 1 のマージ後)
- [x] `gold.area_supply_demand_daily`
- [x] `gold.power_usage_daily`、`gold.supply_demand_actuals_daily`
- [x] `gold.occto_unit_generation_daily`、`gold.occto_generation_by_fuel_daily`
- [ ] 気象庁の予報、HJKS の停止情報
- [ ] データをまたぐ「日 × エリア」の表

## 受け入れ条件

1. `uv run nox` が成功する。
2. moto の S3 で、Silver → dbt → Gold が通しで動く。訂正した Silver で再実行すると行が置き換わり、増えない。Silver の読み込みから書き込みまでは、
   すべてのデータで通す(`tests/e2e/test_gold_e2e.py`)。
3. データテストが 1 つでも落ちると、Gold は前のまま残り、実行ログに失敗が残る(同上)。
4. モデルの計算結果が、手で計算した値と一致する(`tests/gold/`)。
5. 列の食い違い、0 行、1 割を超える減少は書き込まれない(`tests/common/test_gold_publish.py`)。
6. (本番)初回の実行の後、Gold の行数と合計が、Silver から別に計算した値と一致する。

## 実装メモ

- 2026-12-30、本番の Silver を読み取り専用で読み、手元で `occto_area_demand` を作った(公開はしていない)。10,020 行、2024-04-01〜2026-12-28、
  全日 24 時間そろい、データテスト 8 件はすべて合格、8.9 秒。
- 同日、本番で初めて動かした(run 52567483761)。Gold の段は 30 秒。`gold.occto_area_demand_daily` は 10,020 行で、Silver から Polars で
  別に計算した需要・最大・最小・時間数と全行一致し、需要の合計も一致した。実行ログの `run_id` と行の `execution_id` も同じ。
- 同日、`area_supply_demand` も同じ方法で作った。8,273 行、2024-01-01〜2026-12-29、12.4 秒。東北の鮮度だけが警告になった。
  - Silver から Polars で別に計算した値(需要、太陽光、石炭、連系線、最大需要、コマ数)と、8 エリアの全日で一致した。
  - 48 コマそろった日の需要は、OCCTO のエリア別需要と平均 0.07% 以内で合う(最大の差は東北の 3.0%、四国の 2.1%)。
  - 電源別の合計と需要の差が 0.5% を超えるのは、東京の 2024 年 1 月の 6 日だけ(公表ファイル側の誤り)。
- 同日、`power_usage`(1,568 行)と `supply_demand_actuals`(68 行)も手元で作った。Silver から Polars で別に計算した値(需要、最大、予想と
  その差、前日予想、最大使用率、時間数)と全行一致した。OCCTO のエリア別需要との差は、中国の −0.96% を除いて 0.25% 以内。
- 同日、`occto_unit_generation` も手元で作った。ユニット別 429,339 行、燃種別 52,184 行で、手元の構築は 9.9 秒。Silver の 20,608,272 行から
  Polars で別に計算した値(発電量、最大、稼働コマ数、値のあるコマ数)と全行一致し、3 つの表の発電量の合計も一致した。

## レビュー指摘

### 第1回 (2026-12-30) — Codex: approved / Status: approved
対象: 共通の仕組みと `gold.occto_area_demand_daily`(PR 1)
ゲート: `uv run nox` 全成功 (1963 passed、カバレッジ 91.66%)

指摘なし。

未検証: 受け入れ条件 6(本番での突き合わせ。マージ後に行う)

### 第2回 (2026-12-30) — Codex: changes-requested / Status: changes-requested
対象: `gold.area_supply_demand_daily`(PR 2)
ゲート: `uv run nox` 相当の全項目 全成功 (1972 passed)

| # | 重要度 | 箇所 | 指摘(要約) | 対応 |
|---|---|---|---|---|
| 1 | blocking | area_supply_demand_daily.sql:64 | 設計書は「`slot_count` が 48 の日だけを使う」としているのに、途中までの日も載せている | 設計書の書き方が原因。途中までの日も載せ、使う側が選ぶ意図だったので、文を直した。済(第3回で確認) |
| 2 | blocking | tests/e2e/test_gold_e2e.py | 受け入れ条件 2 の通しのテストが OCCTO だけで、エリア需給の Silver の読み込みと書き込みを確かめていない | すべてのデータについて、Silver から書き込みまでを moto で通すテストを足した。済(第3回で確認) |

> The existing moto S3 end-to-end test exercises only OCCTO.

### 第3回 (2026-12-30) — Codex: approved / Status: approved
対象: 第2回の修正
ゲート: 全成功 (1974 passed)

指摘なし。

### 第4回 (2026-12-30) — Codex: approved / Status: approved
対象: `gold.power_usage_daily` と `gold.supply_demand_actuals_daily`
ゲート: 全成功 (1987 passed)

指摘なし。レビューのあとに変えたのは、`docs/pipelines/` の 3 つの文書の「gold はない」という記述だけ。

### 第5回 (2026-12-30) — Codex: approved / Status: approved
対象: `gold.occto_unit_generation_daily` と `gold.occto_generation_by_fuel_daily`
ゲート: 全成功 (1996 passed)

指摘なし。
