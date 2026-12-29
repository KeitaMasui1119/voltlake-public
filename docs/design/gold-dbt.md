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

ほかのデータの表は、それぞれの PR でここに足す。

## タスク

- [x] dbt プロジェクトと共通のデータテスト
- [x] 実行(`common/dbt_project.py`)、書き込み(`common/gold_publish.py`)、オーケストレータ、CLI
- [x] `gold.occto_area_demand_daily` と、`supply-demand-pipeline.yml` への組み込み
- [x] SQLFluff を `nox -s lint` に追加
- [ ] 本番で動かし、Gold を Silver と突き合わせる(PR 1 のマージ後)
- [ ] エリア需給、でんき予報、需給実績、OCCTO ユニット別、気象庁の予報、HJKS の停止情報
- [ ] データをまたぐ「日 × エリア」の表

## 受け入れ条件

1. `uv run nox` が成功する。
2. moto の S3 で、Silver → dbt → Gold が通しで動く。訂正した Silver で再実行すると行が置き換わり、増えない(`tests/e2e/test_gold_e2e.py`)。
3. データテストが 1 つでも落ちると、Gold は前のまま残り、実行ログに失敗が残る(同上)。
4. モデルの計算結果が、手で計算した値と一致する(`tests/gold/`)。
5. 列の食い違い、0 行、1 割を超える減少は書き込まれない(`tests/common/test_gold_publish.py`)。
6. (本番)初回の実行の後、Gold の行数と合計が、Silver から別に計算した値と一致する。

## 実装メモ

- 2026-12-30、本番の Silver を読み取り専用で読み、手元で `occto_area_demand` を作った(公開はしていない)。10,020 行、2024-04-01〜2026-12-28、
  全日 24 時間そろい、データテスト 8 件はすべて合格、8.9 秒。

## レビュー指摘

### 第1回 (2026-12-30) — Codex: approved / Status: approved
対象: 共通の仕組みと `gold.occto_area_demand_daily`(PR 1)
ゲート: `uv run nox` 全成功 (1963 passed、カバレッジ 91.66%)

指摘なし。

未検証: 受け入れ条件 6(本番での突き合わせ。マージ後に行う)
