# JEPX Gold: 月次サマリと価格イベント

Status: approved(2026-12-12、ユーザーが 4 点の方針を決定)

関連: issue #150、`docs/tasks/plan_jepx_gold.md` §0-2・§0-5、`docs/design/jepx-gold-quality-checks.md`、
`docs/architecture/layers.md`(State ownership、Partitioning)、#151(`iceberg_window_write` の改名。今回は含めない)。

## 背景

JEPX の Gold には `daily`・`period_profile`・`area_spread` の 3 テーブルがある。計画には、あと 2 つ
(`gold_jepx_monthly`、`gold_jepx_price_events`)が残っていた。計画の定義は、実装済みの 3 テーブルより前に
書かれたもので、命名・粒度・保存する値の考え方が合っていない。この設計書は、それを実装に合わせて見直す。

既存の 3 テーブルに共通する考え方:

- 価格はエリアごとの行に持つ(システム価格は intensive なので各エリア行に非正規化する)。
  全国値の量(約定量など)は持たない。
- 率ではなく件数を保存する。畳むときに観測数の重みが消えないようにする。
- 閾値は 1 か所で定義する(`SPLIT_THRESHOLD`、`SPIKE_THRESHOLD`、`FLOOR_THRESHOLD`)。
- 書き込みは区間置換。`ensure_unique_keys` で全テーブルを書く前に検査する。

## 決定(ユーザー承認済み)

| 論点 | 決定 | 理由 |
|---|---|---|
| 月次の集計元 | Silver から `daily` と同じ JOIN で直接集計する | 中央値・p05・p95・標準偏差は、日次の値から月次へ畳めない |
| 前年同月比(YoY) | テーブルに保存しない。読むときに計算する | 年度スコープの実行では前年が走査範囲の外になる。前年度を作り直すと翌年度の保存値が古くなる。「率ではなく件数を保存する」方針にも反する |
| イベントが日をまたぐ場合 | 受渡日で区切る(1 イベントは 1 受渡日の中) | 年度スコープの実行と全期間の再構築で結果が変わらない(冪等)。日ごとの合計コマ数が `daily` と突き合わせられる |
| イベントの名前と検出方式 | `gold.jepx_spot_price_events`。`detection_method` は持たず、使った閾値の価格を保存する | 命名を `gold.jepx_spot_price_*` にそろえる。SIGMA 方式は `plan_jepx_gold.md` §7 とコードのコメントですでに退けている |

ダッシュボードでの利用は、この変更の範囲外とした。2026-12-12 に使うと決め、「月次推移」「価格イベント」の 2 タブを足した(#150)。

## 設計

### `gold.jepx_spot_price_monthly`

- **粒度**: 対象月 × エリア。キーは `delivery_month`(月初の日付)と `area_name`。
- **列**: `daily` の価格統計(`avg_price`、`min_price`、`max_price`、`median_price`、`p05_price`、`p95_price`、
  `stddev_price`、`avg_system_price`、`avg_spread`、`max_abs_spread`)、件数(`split_time_code_count`、
  `spike_time_code_count`、`floor_time_code_count`、`time_code_count`)、そして `day_count`(月内の実在日数)。
  `intraday_range` は日の概念なので持たない。
- **`day_count`**: 当月のように途中の月や、欠けのある月が見えるようにする。完全な月の `time_code_count` は
  `48 × 月の日数`。
- **パーティションなし**: 全期間で約 2 万行。`daily` と同じ理由で、パーティションを切ると small files になる。
- **書き込みの窓**: 対象月。`--fiscal-year` を付けた実行は、その年度の 12 か月を置き換える。
  年度の境界は月の境界と一致するので、月が分割されない。付けない実行は、集計した月の範囲を置き換える。

### `gold.jepx_spot_price_events`

- **粒度**: 1 レコード = 1 受渡日の中の、連続したコマの塊(1 つの事象)。
- **イベントの種類**: `SPIKE`(エリア価格が `SPIKE_THRESHOLD` 以上)と `FLOOR`(`FLOOR_THRESHOLD` 以下)。
  `daily` の `spike_time_code_count` / `floor_time_code_count` と同じ判定(以上・以下)にそろえる。
- **キー**: `delivery_date`、`area_name`、`event_type`、`start_time_code`。
- **列**: `start_time_code`、`end_time_code`、`start_datetime`(最初のコマの開始)、`end_datetime`(最後のコマの
  終了。最後のコマの開始 + 30 分)、`duration_time_codes`、`peak_price`(`SPIKE` は最大、`FLOOR` は最小)、
  `avg_price`、`threshold_price`(判定に使った閾値)。
- **連続の定義**: 同じ (受渡日, エリア, 種類) の中で、`time_code` が連続しているコマ。間に 1 コマでも
  条件を満たさないコマ、または欠けたコマがあれば別のイベント。
- **日をまたがない**: コマ 48 と翌日のコマ 1 は、別のイベントになる。
- **パーティションなし**: イベントは疎なテーブル(スパイクと下限張り付きだけ)。
- **書き込みの窓は、イベントの行ではなく JOIN した受渡日の範囲**: イベントは疎なので、「書いた行の最小と最大」を
  窓にすると、イベントが無くなった端の日が置き換えられず、古い行が残る。窓は `daily` のステージングと同じ
  受渡日の範囲(年度スコープなら年度の範囲)にする。base にだけ行があり area に行が無い日は、`daily` が
  何も書かないのと同じく、`monthly` と `events` も書かず、消さない(レビューで指摘、2026-12-12)。
- **空の窓**: 窓にイベントが 1 つも無いとき、`write_window_replace()` は空のフレームで何もせず戻るため、
  以前のイベントが残ってしまう。`write_window_replace()` に `replace_when_empty`(既定は偽)を足し、真のときは
  窓の既存行を削除する。`events` だけが真を渡す。

### コード

- `silver_to_gold_jepx_spot_price.py` はすでに 639 行で、2 つの集計を足すと上限(800 行)に近づく。
  新しい 2 つの集計は `src/pipeline/gold/jepx_gold_monthly_events.py` に置く。
- 両方のモジュールが使う SQL の断片(JOIN、価格統計、件数、閾値、`PRICE_TYPE`)は
  `src/pipeline/gold/jepx_gold_sql.py` に移す。循環 import を避けるため。名前は変えず、
  `silver_to_gold_jepx_spot_price.py` からも同じ名前で使える。
- `run_silver_to_gold_jepx_spot_price()` は今の場所に置いたまま、5 つのテーブルを書く。
  `build_profile_month_window()` は列名を引数にして、月次でも使う。
- スキーマ CSV を 2 本足す(`configuration/iceberg/schema/gold/jepx_spot_price/`)。監査列は宣言しない。
- CLI の説明文(「gold daily table」)を、5 テーブルに合わせて直す。

### 品質チェック(`check-jepx-gold`)

`jepx_gold_monthly_events` の整合を、既存の 3 テーブルの整合と同じ形で足す(読み取り専用):

- `monthly` の `time_code_count` の合計 = `daily` の `time_code_count` の合計(行数の整合)。
- `events` の `duration_time_codes` の合計(種類ごと)= `daily` の `spike_time_code_count` / `floor_time_code_count` の合計。

`jepx-pipeline.yml` は引数なしで `ingest-jepx-silver-to-gold` を実行する(全期間を毎回置き換える)ので、
新しいテーブルも毎回全期間になる。年度スコープの実行でテーブルが部分的になることは、定期実行では起きない。
手動の年度スコープ実行の後は、`check-jepx-gold` の突き合わせは年度で絞られないため、全期間の再構築で
そろえてから実行する。

## 範囲外

- ダッシュボードでの利用(#150 の 3 つ目の項目)。
- `common/iceberg_window_write.py` の改名(#151)。
- orchestrator の gold ステップの扱い(#148)。
- 既存の dev への全期間の再構築。マージ後に、カタログを書くコマンドとして別途確認を取って実行する。

## タスク

- [x] 設計メモ(このファイル)
- [x] テスト(先に失敗を確認した)
- [x] スキーマ CSV 2 本
- [x] SQL 断片の移動(`jepx_gold_sql.py`)、`jepx_gold_monthly_events.py`
- [x] `write_window_replace(replace_when_empty=...)`
- [x] `run_silver_to_gold_jepx_spot_price()` と CLI への配線
- [x] `check-jepx-gold` の整合チェック
- [x] ドキュメント(`CLAUDE.md`、`plan_jepx_gold.md`、`tasks.md`、`docs/pipelines/jepx.md`、`layers.md`、README)
- [ ] マージ後: dev で全期間の再構築(カタログを書くので、実行前に確認を取る)

## 受け入れ条件

1. `monthly` の `time_code_count` の合計が、`daily` の合計と一致する。`day_count` が月内の実在日数と一致する。
2. `monthly` の中央値が、月内の全コマの中央値になる(日次の中央値の平均ではない)。
3. 連続したコマが 1 イベントになり、間が空けば別のイベント、日をまたげば別のイベントになる。
4. 種類ごとの `duration_time_codes` の合計が、`daily` の `spike_time_code_count` / `floor_time_code_count` と
   受渡日・エリアごとに一致する。
5. 窓にイベントが 1 つも無い再実行で、以前のイベントが削除される。
6. `--fiscal-year` を付けた実行と付けない実行で、同じ年度の `events` が同じになる(冪等)。
7. `uv run nox` が全成功する。
