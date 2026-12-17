# Plan: 気象庁 天気予報 パイプライン

> **策定日**: 2026-08-20
> **状態**: 未着手（Phase 0 の調査のみ完了。本ドキュメントがその成果物）
> **既存の枠**: `docs/tasks/tasks.md` §2 / `docs/architecture/data_model.md` §4 に
> プレースホルダが存在する。本プランはそれを実測で置き換え、確定させるもの。
> **雛形**: `docs/tasks/plan_occto_pipeline.md`（同じ粒度で書いている）

## ゴール

気象庁の予報 JSON API から**電力10エリア**（北海道・東北・東京・北陸・中部・関西・
中国・四国・九州・沖縄）の天気予報を取得し、Raw → Bronze → Silver で取り込む。

```
気象庁 bosai API (JSON)
  → Raw    (R2 s3://jp-power-grid-dev/raw/jma/forecast/)
  → Bronze (PyIceberg bronze.jma_forecast / 全列 string・縦持ち)
  → Silver (PyIceberg silver.jma_forecast_* / 粒度別・型付き)
```

最終的な用途は **JEPX スポット価格・でんき予報の需給データと同一エリア軸で結合すること**。
ユーザが挙げた10エリアは `docs/electric_forecast.txt` が列挙する
でんき予報10社のエリア区分と完全に一致しており、そこが結合キーになる。

---

## ⚠️ 最重要制約：このデータは遡って取得できない

**気象庁の予報 API は「現時点の最新スナップショット」しか返さない。過去分のアーカイブ
エンドポイントは存在しない。**

JEPX（年度別 CSV が丸ごと再取得できる）や OCCTO（日付指定で過去分が取れる）と決定的に
違う点で、パイプライン設計の順序そのものを変える：

| | JEPX / OCCTO | 気象庁 予報 |
|---|---|---|
| 過去データ | 何度でも再取得できる | **取得不可能** |
| 取りこぼしの回復 | `backfill-*` で回復 | **永久に欠測** |
| 実装順序の最適解 | Bronze/Silver を固めてから Raw を回す | **Raw を最優先で稼働させる** |

したがって本プランは **Phase 1（Raw 収集の常時稼働）を Bronze/Silver より先に完了させる**
構成を取る。Bronze の設計に迷っている間の1日は、そのまま失われる1日である。

> 補足: 実況（過去の観測値）は別系統なら取得できる。アメダスの
> `https://www.jma.go.jp/bosai/amedas/data/point/{amedas_id}/{yyyyMMdd}_{HH}.json`
> は疎通確認済み（HTTP 200 / 9.8 KB）。ただし保持期間には限りがあり、
> 長期の実況が要るなら「過去の気象データ・ダウンロード」（CSV、API ではない）が別途必要。
> **実況は Phase 5 の任意課題**とし、本プランの主対象は予報とする。

---

## Phase 0: 調査結果（2026-08-20 実測）

以下はすべて実際に叩いて確認した値であり、推測ではない。

### エンドポイント

| 用途 | URL | 実測 |
|---|---|---|
| 府県天気予報 | `https://www.jma.go.jp/bosai/forecast/data/forecast/{office}.json` | HTTP 200 / 2.4〜5.3 KB / 27〜65 ms |
| 天気概況（文章） | `https://www.jma.go.jp/bosai/forecast/data/overview_forecast/{office}.json` | HTTP 200 |
| 地域コード定義 | `https://www.jma.go.jp/bosai/common/const/area.json` | HTTP 200 / 256 KB |
| アメダス実況 | `https://www.jma.go.jp/bosai/amedas/data/point/{id}/{yyyyMMdd}_{HH}.json` | HTTP 200 |

**10官署ぶんの1回の取得は合計 34.2 KiB。** 認証・セッション確立・同意フローはいずれも不要で、
`requests` の素の GET だけで完結する（OCCTO のような `prepare()` は要らない）。

### レスポンスヘッダ（重複排除に使える）

```
last-modified: Thu, 20 Aug 2026 07:44:21 GMT
etag: "c6f6d57fd4f13f36780ef90773a14afb"
cache-control: max-age=60
```

`ETag` と `Last-Modified` の両方が返る。既存の ingestion log
（`common/raw_ingestion_log.py`）は `etag` / `last_modified` / `file_hash` の3列を
すでに持っており、そのまま使える。

> 注意: 上の `Last-Modified` は **16:44 JST**、本文の `reportDatetime` は **17:00 JST**。
> 気象庁は定時より前に「定時の名目時刻を刻んだファイル」を置く。
> **`Last-Modified` と `reportDatetime` は一致しない。**重複排除は本文の sha256 で行い、
> ヘッダは補助情報として記録するだけに留める（既存 JEPX と同じ方針）。

### 地域コード体系

`area.json` は4階層。実測件数は次のとおり：

| 階層 | 件数 | 内容 |
|---|---|---|
| `centers` | 11 | 地方（北海道地方、東北地方 …） |
| `offices` | 58 | **府県予報区。予報 API の URL キーはこれ** |
| `class10s` | 142 | 予報細分区（「東京地方」「多摩西部」…） |
| `class15s` | 375 | |
| `class20s` | 1805 | 市区町村 |

**`centers`（11地方）は電力10エリアと一致しない。** 実測した対応のズレ：

| JMA center | 電力エリアとのズレ |
|---|---|
| 中国地方（山口県を除く） | 中国電力は山口県を含む |
| 九州北部地方（山口県を含む） | 逆に山口県を含んでいる |
| 北陸地方 | 新潟県を含む（新潟は東北電力エリア） |
| 関東甲信地方 | 長野県を含む（長野は中部電力エリア） |
| 九州 | 「九州北部」「九州南部・奄美」の2 center に割れている |

そのため **center を使わず、エリアごとに代表官署（office）を1つ選ぶ**方式を採る（後述）。

### 予報 JSON の構造（ここが実装上の最大の罠）

トップレベルは**2要素の配列**。10官署すべてで構造が一致することを確認済み：

| 要素 | 内容 | timeSeries の timeDefines 長 |
|---|---|---|
| `[0]` | 短期予報（3日） | `[3, 5, 2]` |
| `[1]` | 週間予報（7日） | `[7, 7]` + `tempAverage` / `precipAverage` |

**罠 1 — timeSeries は zip できない。**
`[0]` の3系列は timeDefines の長さが 3 / 5 / 2 と**すべて異なる**。それぞれ
「日別の天気」「6時間別の降水確率」「最低/最高気温」という別の粒度である。
1つの横持ちテーブルに畳むことはできない。

```
element[0].timeSeries[0]  3 defines  weatherCodes, weathers, winds, waves   ← 日別
element[0].timeSeries[1]  5 defines  pops                                   ← 6時間別
element[0].timeSeries[2]  2 defines  temps                                  ← 最低/最高
element[1].timeSeries[0]  7 defines  weatherCodes, pops, reliabilities      ← 日別（週間）
element[1].timeSeries[1]  7 defines  tempsMin/Max(+Upper/Lower)             ← 日別（週間）
```

**罠 2 — `areas[].area.code` の意味が系列によって違う。**
同じ `area.code` というキー名なのに、指しているコード体系が2種類ある：

| 系列 | code の正体 | 実測例 |
|---|---|---|
| 天気・降水確率・風・波 | **class10 コード（6桁）** | `130010` 東京地方 |
| 気温（`temps`, `tempsMin/Max`） | **アメダス観測所番号（5桁）** | `44132` 東京 |

これを1本の `area_code` 列として持つと、意味の異なる値が混ざる。
**気温は別テーブルに分ける**（後述の Silver 設計）。

**罠 3 — 短期と週間で class10 の粒度が違う。**
官署によって、週間予報側が office コードまで粗くなる：

| 官署 | 短期の class10 | 週間の class10 |
|---|---|---|
| 040000 宮城県 | `040010` 東部 / `040020` 西部 | `040010` / `040020`（同じ） |
| 230000 愛知県 | `230010` 西部 / `230020` 東部 | **`230000` 愛知県（粗い）** |
| 400000 福岡県 | `400010`〜`400040` の4区分 | **`400000` 福岡県（粗い）** |

短期と週間を同じ `class10_code` で単純結合すると、官署によって繋がったり繋がらなかったり
する。**結合はエリア代表 class10 に正規化してから行う。**

**罠 4 — 配列長は公表時刻で変わる。**
上の `[3, 5, 2]` / `[7, 7]` は **17:00 JST 発表時点の実測値**である。気象庁の短期予報は
05:00 / 11:00 / 17:00 の3回発表で、発表時刻によって「今日」が含まれるか否かが変わり、
特に `temps` の要素数は 2 と 4 のあいだで変動する（05:00 発表は今日の最高気温を含む）。
**要素数をハードコードしてはならない。`timeDefines` の長さを読んで回すこと。**
→ Phase 1 稼働後、3発表時刻ぶんの実物を採取して確定させる（受け入れ条件に含める）。

---

## 確定済みの設計判断（再検討不要）

| 項目 | 決定 | 理由 |
|---|---|---|
| 実装順序 | **Raw を最優先で常時稼働。Bronze/Silver は後追い** | 過去データが取れないため（上記） |
| 取得方式 | 素の GET 10本。`BaseHttpScraper` を継承、`prepare()` は不要 | セッション確立フローが無いことを実測で確認済み |
| エリア対応 | **1エリア = 代表官署1つ**（下表） | center が電力エリアと一致しないため |
| Bronze の形 | **全列 string の縦持ち（EAV 風）1テーブル** | JSON の配列長が発表時刻で変わるため、横持ちは壊れる |
| Silver の形 | **粒度別に4テーブル**へピボット | timeSeries が zip できないため |
| 気温の扱い | class10 系とは**別テーブル** | `area.code` の体系が違うため |
| 重複排除 | 本文 sha256。既存 ingestion log をそのまま利用 | JEPX / 北陸と同一方式 |
| Silver 書き込み | `common/iceberg_window_write.py` の区間 replace | 既存6データセットと同一。`upsert()` は使わない |
| エリア名の表記 | JEPX に合わせた英語名（**小文字**: `hokkaido`, `tohoku`, …） | JEPX の silver / gold の `area_name` と結合するため。JEPX は `area_price_<area>` 列名から切り出すので小文字。当初は先頭大文字と書いていたが、それでは結合が 0 行になる（#146 で修正） |
| マッピングの置き場 | **Python の定数 + スキーマ CSV**（dbt seed ではない） | dbt にモデルが1本も無く、seed だけ導入するのは経路が増える。`data_model.md` の「dbt seed で管理」という記述は本プランで**上書き**する |

### エリア ↔ 代表官署の対応表（全件 HTTP 200 で疎通確認済み）

| 電力エリア | `area_name` | 代表官署 | 官署名 | 代表 class10 | 代表アメダス | 代表都市 |
|---|---|---|---|---|---|---|
| 北海道 | `hokkaido` | `016000` | 札幌管区気象台 | `016010` 石狩地方 | `14163` | 札幌 |
| 東北 | `tohoku` | `040000` | 仙台管区気象台 | `040010` 東部 | `34392` | 仙台 |
| 東京 | `tokyo` | `130000` | 気象庁 | `130010` 東京地方 | `44132` | 東京 |
| 北陸 | `hokuriku` | `170000` | 金沢地方気象台 | `170010` 加賀 | `56227` | 金沢 |
| 中部 | `chubu` | `230000` | 名古屋地方気象台 | `230010` 西部 | `51106` | 名古屋 |
| 関西 | `kansai` | `270000` | 大阪管区気象台 | `270000` 大阪府 | `62078` | 大阪 |
| 中国 | `chugoku` | `340000` | 広島地方気象台 | `340010` 南部 | `67437` | 広島 |
| 四国 | `shikoku` | `370000` | 高松地方気象台 | `370000` 香川県 | `72086` | 高松 |
| 九州 | `kyushu` | `400000` | 福岡管区気象台 | `400010` 福岡地方 | `82182` | 福岡 |
| 沖縄 | `okinawa` | `471000` | 沖縄気象台 | `471010` 本島中南部 | `91197` | 那覇 |

選定基準は**各エリアの最大需要地を管轄する官署**。電力需要との相関を見るのが目的なので、
エリアの地理的重心ではなく人口・需要の集中点を採る。

> **既知の割り切り（承知のうえで受け入れる）**
> - 1官署は電力エリア全域を代表しない。北海道電力エリアは札幌の天気だけでは説明しきれず、
>   九州は福岡と鹿児島で気温が数度違う。**エリア加重平均が要るとわかった時点で、
>   同一エリア内の複数官署を取りに行く**。Bronze が縦持ちなので、官署を足すのは
>   行が増えるだけでスキーマ変更を伴わない（この設計を選んだ理由のひとつ）。
> - `Okinawa` に対応する JEPX エリアプライスは存在しない（JEPX は9エリア）。
>   需給データ側とは繋がるが、スポット価格とは繋がらない。

---

## Phase 1: Raw 収集を稼働させる（最優先）

### 成果物

| ファイル | 内容 |
|---|---|
| `src/pipeline/raw/source_to_raw_jma_forecast.py` | `JMAForecastScraper` + `scrape_jma_forecast_raw()` |
| `src/cli/commands/jma.py` | `CommandSpec`（`scrape-jma-forecast`） |
| `src/cli/commands/__init__.py` | `*jma.COMMANDS` を `ALL_COMMANDS` に追加 |
| `tests/pipeline/raw/test_source_to_raw_jma_forecast.py` | |

`src/main.py` は**触らない**（`CommandSpec` を足すだけ。CLAUDE.md の規約）。

### 設計

```python
JMA_FORECAST_URL = "https://www.jma.go.jp/bosai/forecast/data/forecast/{office_code}.json"
OBJECT_PREFIX    = "raw/jma/forecast"
DATASET_NAME     = "jma_forecast"
```

オブジェクトキーは既存の北陸 power_usage と同じ「スナップショット堆積」型：

```
raw/jma/forecast/office=130000/ingested_at=20260820T080000/forecast.json
raw/jma/forecast/manifests/office=130000/latest.json
```

- 1回の実行で10官署ぶんを順に取得する。官署間は 1 秒スリープ（10リクエストなので
  JEPX の 3 秒より短くてよいが、無遅延にはしない）。
- 本文の sha256 が ingestion log の直近と一致したら**その官署だけスキップ**し、
  他官署は続行する。10官署が一斉に更新されるとは限らないため。
- 1官署の失敗は他官署を止めない（OCCTO backfill と同じ「記録して続行」方式）。
  最後に失敗官署を列挙して非ゼロ終了する。
- ingestion log の `fiscal_year` 列は JEPX 由来で本データセットに意味を持たない。
  **`snapshot_date`（JST の取得日）を使い、`fiscal_year` は null とする。**
- **`is_latest` の範囲は官署ごと。** 既存の `append_ingestion_log_entry()` は
  「データセット + 日付」の範囲で `is_latest` を付け替えるため、10 官署が同じ
  データセット名・同じ取得日で順に追記すると、後の官署が前の官署の `is_latest` を
  落としてしまう（実装時に判明）。そこで同関数に任意引数 `scope_prefix` を足し、
  官署の `raw/jma/forecast/office=<code>/` を渡す。範囲は日付によらず「その官署の
  最新」になり、他のデータセットの行は従来どおり触らない。
- **manifest は最後に更新する。** スナップショット → `metadata.json` → ログ追記 →
  manifest の順にする。ログの追記に失敗したとき、manifest が前のハッシュのままなので、
  次の実行は「変化あり」として保存し直す（manifest が先だと、ログに載らないまま
  以後ずっとスキップされる）。
- 保存前に本文を検証する。HTML（`reject_html_body()`）と、JSON として読めない本文は
  保存せず、その官署を失敗として記録する。

### スケジューリング（要判断・下の「未決事項」参照）

Raw を「常時稼働」させる仕組みが**現時点でリポジトリに存在しない**。
Airflow は `[dependency-groups] airflow` に退避済みで、DAG も実行環境も無い。
Phase 1 は**この決着を含めて完了**とする。決まるまでは手動実行でもよいので毎日叩く。

### 受け入れ条件

- [x] `uv run python src/main.py scrape-jma-forecast` が10官署ぶんの JSON を Raw に置く（2026-10-31、dev で確認）
- [x] 同じコマンドを連続実行すると2回目は10官署とも `skipped` になる（同上）
- [x] 1官署を故意に 404 にしても残り9官署は成功し、終了コードが非ゼロになる（単体テストで確認: `test_one_failing_office_does_not_stop_the_others`、`test_one_failed_office_exits_nonzero`）
- [x] ingestion log に10行が `is_latest=true` / `bronze_status='pending'` で載る（2026-10-31、dev で確認）
- [x] **毎日自動で走る経路が決まっている**: GitHub Actions の `schedule`（`.github/workflows/jma-forecast.yml`、05:10 / 11:10 / 17:10 JST、各回の 30 分後に予備の実行）。`DEV_R2_*` の Secrets を登録するまでは動かない
- [ ] 定期実行が実際に回り始めた（Secrets 登録 → `workflow_dispatch` で 1 回 → 翌日以降の 3 回/日を確認）。
      **未達（2026-11-02 時点）**: 回ってはいるが 3 発表のうち 11:00 を取り逃し続けている（未決事項 #2 の追記）

---

### Phase 1 追補: Cloudflare Worker による dispatch（#178）

GitHub の `schedule` は、1 日 30 枠に増やしても 11:00 発表の枠を 1 回も実行しなかった（未決事項 #2）。
`workflow_dispatch` は `schedule` のようには間引かれないので、Cloudflare の Cron Trigger から叩く。

| # | 決定 | 理由 |
|---|---|---|
| 1 | `infra/cloudflare/jma-dispatch/` に Worker を置く。素の JavaScript でビルド工程なし。`scheduled()` が `POST /repos/<repo>/actions/workflows/jma-forecast.yml/dispatches` を 1 回呼ぶだけ | 収集の本体（ワークフロー、`DEV_R2_*`）は変えない。Worker に R2 の鍵は渡らない |
| 2 | Cron は `5,15,25,35,45,55 20,2,8 * * *`（UTC）。発表の直後 1 時間を 10 分おき、1 日 18 回 | 発表は約 6 時間は最新のままなので、遅れた枠や取りこぼした枠を次の枠が拾う |
| 3 | GitHub のトークンは fine-grained PAT（このリポジトリのみ・Actions: Read and write・期限 1 年）を **Worker の secret** にだけ置く。`vars` やリポジトリには置かない | Worker から読み戻せず、権限はこのリポジトリの Actions に限られる |
| 4 | 204 以外は例外にする。メッセージはステータスと応答の冒頭だけで、**トークンは含めない**。トークン未設定は、リクエストを出す前に名指しで失敗させる。再試行はしない | 呼び出しが Cloudflare のログで失敗として見える。次の枠が 10 分後にある |
| 5 | 配備は手動（トークン作成、`wrangler secret put`、`wrangler deploy`）。手順は Worker の README | 認証が要る操作は私にはできず、デプロイ用の強い鍵を増やさない |
| 6 | **GitHub の `schedule` は、Worker の dispatch が動くのを確認するまで今のまま**にし、確認後に各発表の :10 と :40（1 日 6 回）へ減らす（別 PR） | 先に減らすと、Worker が無いのに密度だけが落ちる。バックアップを残すのは、Worker かトークンが壊れても収集が完全には止まらないため |
| 7 | Worker のテストは `node --test`（依存なし）を nox の `worker` セッションにし、CI のジョブが同じセッションを呼ぶ | 「CI のコマンドは nox に一本化する」という既存の規則に合わせる |

#### 受け入れ条件

- [x] Worker の単体テストが通る（8 件: リクエストの形、必要なヘッダー、401/404/500 での失敗とトークンを含まないメッセージ、トークン未設定、ネットワーク失敗、`scheduled()`）
- [x] `uv run nox` が `worker` を含めて通る
- [ ] 配備して、手元のスモークテストで `gh run list --event workflow_dispatch` に新しい実行が出る（ユーザーが実施）
- [x] 発表ごとの枠で dispatch が実行される（2026-11-19 20:00 UTC から 11-22 02:00 UTC までの 8 枠すべてで 6/6 成功、各枠の最初の :05 の実行が全オフィスを保存）
- [x] **3 つの発表（05:00 / 11:00 / 17:00）が、数日続けて Raw に載る**（2026-11-20 から 11-28 まで毎日、東京の Raw に 3 発表とも保存されているのを確認。11:00 発表の配列の形も確認済み: 下の「11:00 発表の配列の形を実物で確認する」）
- [x] GitHub の `schedule` を疎なバックアップへ減らす（2026-11-22、各発表の :10 と :40 の 1 日 6 回）

## Phase 2: Bronze

### テーブル: `bronze.jma_forecast`（1テーブル・縦持ち）

JSON の構造を**そのまま平坦化した不変スキーマ**にする。横持ちにしないのは罠4の通り、
配列長が発表時刻で変わるため。この形なら気象庁が系列を1本増やしても行が増えるだけで済む。

`configuration/iceberg/schema/bronze/jma_forecast/jma_forecast.csv`

| field_id | name | type | is_identifier | 内容 |
|---|---|---|---|---|
| 1 | `office_code` | string | TRUE | `130000` |
| 2 | `report_datetime` | string | TRUE | `2026-08-20T17:00:00+09:00` |
| 3 | `block_index` | string | TRUE | `0` = 短期 / `1` = 週間 |
| 4 | `series_index` | string | TRUE | element 内の timeSeries 添字 |
| 5 | `area_code` | string | TRUE | class10 コード or アメダス番号 |
| 6 | `element_name` | string | TRUE | `weathers`, `pops`, `tempsMax` … |
| 7 | `time_index` | string | TRUE | timeDefines の添字 |
| 8 | `time_define` | string | FALSE | `2026-08-21T00:00:00+09:00` |
| 9 | `area_name` | string | FALSE | `東京地方` |
| 10 | `value` | string | FALSE | 値（空文字あり） |
| 11 | `publishing_office` | string | FALSE | `気象庁` |
| + | `source_data` / `status` / `ingestion_time` / `ingestion_date` / `execution_id` | | | 既存メタデータ列 |

パーティション: **なし**（実装時に変更。下の「実装で決めたこと」#2）。
当初は `ingestion_date` の `year` としていた。

`tempAverage` / `precipAverage`（平年値）は時系列ではないので、
`block_index='1'` / `series_index='normal'` / `element_name='tempAverage.min'` のように
同じ縦持ちに載せる。専用テーブルは作らない。

### 取り込み対象の選び方（Phase 1 の実装で判明）

ingestion log の `is_latest` は「その官署の最新 1 件」で、1 日 3 回の発表のたびに
前の行が `false` になる。Bronze を 1 日 1 回しか回さないと、`is_latest` だけで探す
実装は 05:00 と 11:00 の発表を取りこぼす。**Bronze は `dataset='jma_forecast'` かつ
`bronze_status='pending'` の行を全部拾うこと。** 既存の `resolve_latest_raw_object()`
は整数の `fiscal_year` を取り、この dataset の行は `fiscal_year` が null なので使えない。
専用の解決関数が要る。

### 実装上の注意

**このリポジトリ初の JSON ソースである。** 既存6データセットはすべて CSV で、
`build_schema_exprs()`（`common/polars_utils.py`）は
「CSV の列名 → Polars キャスト」を前提にしている。

- cp932 デコードは**不要**。JMA は UTF-8。
- 平坦化は Python 側で行い、`pl.DataFrame` を組んでから `add_metadata()` を掛ける。
  全列 string なので `build_schema_exprs()` は実質パススルーになる。
  **`build_schema_exprs()` を JSON 対応に改造しない**こと（CSV 6データセットへの影響が出る）。
- 想定行数（2026-08-20 実測）: 東京 `130000` が1スナップショット **277 行**、
  10官署合計で **1,323 行**。1日3発表なら **約 3,969 行/日 ≒ 145 万行/年**。
  年パーティションで妥当（月次に切ると small file problem 側に倒れる）。

### 実装で決めたこと（2026-11-01, #145）

上の設計で決まっていなかった点と、コードを読んで設計どおりにできなかった点。

| # | 決定 | 理由 |
|---|---|---|
| 1 | コマンド名は **`ingest-jma-forecast-raw-to-bronze`**（当初案 `ingest-jma-forecast-bronze`） | 他の全データセットが `ingest-<dataset>-raw-to-bronze` |
| 2 | **パーティションなし** | パーティションはスキーマ CSV からしか作られず、`ingestion_date` は `build_table_schema()` が注入する監査列なので CSV に書けない。既存 bronze もすべて非パーティション。年 145 万行の短い行なら非パーティションで足りる。#156 で再検討 |
| 3 | 取り込み対象は `list_unprocessed_raw_objects()`（`common/raw_ingestion_log.py`）で、`is_latest` を見ずに pending を全部拾う | 上の「取り込み対象の選び方」 |
| 4 | ingestion log の書き換えは**1回の実行で1回**（`mark_raw_objects_processed()`）。既存の `mark_raw_object_processed()` はその1キー版になり、他6データセットの挙動は変わらない | log の書き換えのたびに定期スクレイプと競合する窓が開く |
| 5 | Iceberg への append も**1回の実行で1回**。append 後に processed を付ける。付け損ねたら、次の実行が `source_data` で既取込と判定して skip し、そこで付ける | OCCTO と同じ回復経路 |
| 6 | `office_code` はオブジェクトキー（`office=(\d{6})`）から取る | JSON 本体に官署コードが無い |
| 7 | 平年値の行は `series_index='normal'`、`element_name='tempAverage.min'` 等、`time_index=''`、`time_define` は null | 時間軸が無い。`time_index` は識別子列で required なので null にできない |
| 8 | 要素リストの値が文字列でなければ `json.dumps()` して格納、JSON の null は null のまま。トップレベルがブロックのリストでなければ例外 | 想定外の形は例外ではなく行として残し、Silver で見られるようにする。null と `""` は区別して残す |
| 9 | **`report_datetime` と `publishing_office` はブロックごと**に取る | 実データ（2026-10-31 05:00 発表）で、短期ブロックは 05:00、週間ブロックは前日 17:00 の発表だった。スナップショットに1つの値ではない |

#9 の帰結: 05:00 / 11:00 のスナップショットは前日 17:00 の週間ブロックを同じ内容で持つので、
識別子列（1〜7）はスナップショットをまたぐと重複する。Bronze は追記のみで `source_data` が
区別するので問題ないが、Silver（Phase 3）は `report_datetime` 単位で重複排除すること。

実測（東京 `130000`）: 17:00 発表 `[3,5,2]` / `[7,7]`、05:00 発表 `[2,7,4]` / `[7,7]`。
どちらも 277 行（短期 76 + 週間 189 + 平年値 12）。テストのフィクスチャは
この2つの実物（`tests/fixtures/jma_forecast/`）。

### 受け入れ条件

- [x] `ingest-jma-forecast-raw-to-bronze` が Raw の JSON を読んで Bronze に append する
      （`tests/e2e/test_jma_bronze_e2e.py`）
- [x] 処理済みスナップショットは `--allow-duplicate-source` なしでは再取込されない
- [x] `[3,5,2]` 以外の配列長（05:00 発表の実物 `[2,7,4]`）でも例外なく取り込める
- [x] 空文字の値（週間予報の初日の `pops` は `""`）が null ではなく空文字として残る
      （Iceberg の往復後も。e2e で確認）

---

## Phase 3: Silver

Bronze の縦持ちを **粒度ごとに4テーブルへピボット**する。粒度が違うものを1本に畳めない
（罠1）ので、テーブルを分けるのが最小の設計になる。

すべて `configuration/iceberg/schema/silver/jma_forecast/` 配下。
パーティションは3テーブルとも `forecast_date` の `year`（`jma_forecast_pop` にも `forecast_date` を
持たせた。下の「実装で決めたこと」#9）。

### 3-1. `silver.jma_forecast_daily`（日別の天気）

短期3日と週間7日を**統合**し、`source_kind` で出所を区別する。重複する2〜3日目は
両方の行が残る（短期のほうが精度が高いので、利用側は `source_kind='short'` を優先する）。

| 列 | 型 | key | 内容 |
|---|---|---|---|
| `area_name` | string | ✓ | `tokyo`（電力エリア名。JEPX と同じ小文字） |
| `forecast_date` | date | ✓ | 予報対象日（JST） |
| `source_kind` | string | ✓ | `short` / `weekly` |
| `report_datetime` | timestamptz | ✓ | 発表時刻 |
| `office_code` | string | | `130000` |
| `class10_code` | string | | `130010` |
| `weather_code` | string | | `111` |
| `weather_text` | string | | `晴れ　夜　くもり…`（短期のみ） |
| `wind_text` | string | | 短期のみ |
| `wave_text` | string | | 短期のみ |
| `pop_pct` | int | | 週間のみ（短期の pops は 6 時間別なので 3-2 へ） |
| `reliability` | string | | `A`〜`C`。週間のみ |

`report_datetime` をキーに含めるのは、**同じ予報対象日に対する複数回の発表を履歴として
残すため**。「発表ごとに予報がどう変わったか」は電力需要予測の重要な特徴量であり、
最新だけ上書きすると失われる。区間 replace の窓は `forecast_date` で取る。

### 3-2. `silver.jma_forecast_pop`（6時間別 降水確率）

| 列 | 型 | key | 内容 |
|---|---|---|---|
| `area_name` | string | ✓ | |
| `valid_from` | timestamptz | ✓ | 対象6時間の開始（JST） |
| `report_datetime` | timestamptz | ✓ | |
| `class10_code` | string | | |
| `pop_pct` | int | | 0〜100 |

### 3-3. `silver.jma_forecast_temp`（気温）

`area.code` がアメダス番号である系列（罠2）を独立させたテーブル。

| 列 | 型 | key | 内容 |
|---|---|---|---|
| `area_name` | string | ✓ | |
| `forecast_date` | date | ✓ | |
| `source_kind` | string | ✓ | `short` / `weekly` |
| `report_datetime` | timestamptz | ✓ | |
| `amedas_code` | string | | `44132` |
| `amedas_name` | string | | `東京` |
| `temp_min_c` | double | | |
| `temp_max_c` | double | | |
| `temp_min_lower_c` / `temp_min_upper_c` | double | | 週間のみ（信頼区間） |
| `temp_max_lower_c` / `temp_max_upper_c` | double | | 週間のみ |

短期の `temps`（2要素、`00:00` と `09:00` の timeDefine）は
**「00:00 の値 = その日の最低、09:00 の値 = その日の最高」として `forecast_date` に畳む。**
timeDefine を素直に時刻として扱うと「深夜0時の気温25℃」という誤った意味になる。

### 3-4. `silver.jma_area_mapping`（静的マッピング）

上のエリア対応表をそのままテーブル化した10行の静的表。
`area_name`, `office_code`, `office_name`, `class10_code`, `amedas_code`, `city_name`,
`has_jepx_area_price`（沖縄のみ false）。

Python の定数を単一の出典とし、provision 時に書き出す。dbt seed は使わない（前述）。

### 実装で決めたこと（2026-11-01, #146）

dev の bronze（10 官署 × 4 発表 + 臨時 3 発表）を読んで決めた点。

| # | 決定 | 理由 |
|---|---|---|
| 1 | `area_name` は**小文字**（`tokyo` …） | JEPX の `area_name` が小文字。先頭大文字では結合 0 行 |
| 2 | `JMAOffice` に `class10_code` / `amedas_code` / `city_name` / `has_jepx_area_price` を追加。`pipeline/raw/source_to_raw_jma_forecast.py` の `JMA_OFFICES` が唯一の出典 | 上の対応表をコードに一本化する |
| 3 | 各テーブルは**エリア代表の地域・地点の行だけ**を持つ。週間の天気は、その発表に代表 class10 があればそれ、なければ官署コード | キーが電力エリア。週間は北海道・北陸・中部・関西・四国・九州・沖縄が官署単位で、中国は発表ごとに `340000` と `340010` が入れ替わる（罠3の実測）。`class10_code` 列に実際に使ったコードを残す |
| 4 | 行は `block_index` + `element_name` で選び、`series_index` は使わない | 系列の並びに依存しない |
| 5 | 短期の `temps` は**時刻で**読む（00:00 = 最低、09:00 = 最高）。**発表日当日の最低は null** | 05:00 発表は `[今日09:00, 今日00:00, 明日00:00, 明日09:00]` の順で、位置では読めない。当日 00:00 の値は最高の繰り返し（実測 25/25、22/22）で予報ではない。どの発表時刻でも当日の夜は過ぎている |
| 6 | `forecast_date` は `time_define` に書かれた JST の日付、`report_datetime` は ISO 文字列から timestamptz | セッションのタイムゾーンに依存しない |
| 7 | 型付き列では `""` を null にする。週間の気温で6値すべて null の行（週間初日）は落とす。天気の行は残す | 初日の気温行は情報を持たない。天気は天気コードがある |
| 8 | キーごとに `ingestion_time` 最新の行を残す | 05:00 / 11:00 のスナップショットは前日 17:00 の週間ブロックを持ち回る |
| 9 | `jma_forecast_pop` にも `forecast_date`（`valid_from` の JST 日付、非キー）を持たせる | 3テーブルの区間置換とパーティションを同じ列にそろえる |
| 10 | 区間置換は `forecast_date`。日付指定なしなら bronze にある全期間を作り直す（需給実績と同じ） | 発表履歴を残すので、bronze の全スナップショットから窓を作り直せばよい。bronze は年 約145万行で全走査でも軽い |
| 11 | `jma_area_mapping` は silver 実行のたびに 10 行を丸ごと置換する（provision 時ではない） | `provision-silver-tables` はテーブルを作るだけ |

### 受け入れ条件

dev で確認（2026-11-01 23:10 JST。JEPX を FY2026 で最新化し、gold は 11-02 まで）:

- [x] 4テーブルが `provision-silver-tables` で作成できる
- [x] 10エリアすべてに `jma_forecast_daily` の行が存在する（forecast_date 10-31〜11-08、310 行）
- [x] `ensure_unique_keys()` がキー重複ゼロを確認する（書き込み時。dev の3テーブルでも重複 0）
- [x] `jma_forecast_daily` を `jepx_spot_price_daily` に `area_name` + 日付で内部結合し、
      沖縄以外の9エリアぶんが結合できる（10-31〜11-02、135 行）
- [x] 同じ `forecast_date` に対する複数 `report_datetime` の行が残っている
      （東京 11-01 の短期は 4 発表）

---

## Phase 4: オーケストレーター・ドキュメント

| 成果物 | 内容 |
|---|---|
| `src/orchestration/pl_jma_weather_forecast.py` | `run-jma-orchestrator`。Raw→Bronze→Silver を1コマンドで。既存の `PipelineStepResult` を返す形に揃える |
| `docs/architecture/pl_jma_weather_forecast_design.md` | `pl_jepx_spot_price_design.md` と同形式の Mermaid 設計図 |
| `docs/architecture/data_model.md` §4 | プレースホルダを本プランの確定内容で置換。「dbt seed で管理」の記述を撤回 |
| `docs/tasks/tasks.md` §2 | チェックリストを本プランの Phase に差し替え |
| `README.md` | データセット表・コマンド例に追加 |
| `CLAUDE.md` | データセット一覧に `jma_forecast` を追記 |

### 実装で決めたこと（2026-11-02, #147）

| # | 決定 | 理由 |
|---|---|---|
| 1 | `run-jma-orchestrator` は Raw → Bronze → Silver を 1 コマンドで実行し、3 層と run log が同じ `run_id`（= `execution_id`）を持つ。オプションは `--bucket` / `--catalog` / `--allow-duplicate-source` / `--bronze-location` / `--schema-dir` / `--target-date` / `--from-date` / `--to-date` | 他データセットのオーケストレーターと同じ形。日付オプションは Silver の `forecast_date` 窓だけに効く（Raw は常に「今の発表」を取る） |
| 2 | 1 官署の失敗は `source_to_raw` を `failed` にするが、実行は続ける | 取れなかった発表は二度と取れないので終了コードで知らせる。ただし他の官署のスナップショットは保存済みで、Bronze に載せられる |
| 3 | Bronze が例外で落ちたら `raw_to_bronze` は `failed`、`bronze_to_silver` は `skipped`（"bronze failed"） | Bronze は pending を 1 回の append にまとめるので、壊れたスナップショットが 1 つあると全部が止まる（Phase 2 レビューで #147 に送った論点）。隔離や自動再試行はしない: 失敗ステップの `detail` に対象オブジェクトを含むエラーが残り、終了コードが警報になる。欠けた Bronze から Silver を作り直すと欠落が見えなくなる |
| 4 | Silver は Bronze に行が増えた時か、日付範囲を指定した時だけ走る | 新しい発表が無い実行（大半）で作り直しても同じ結果になる。範囲指定は、Silver の SQL を直した後などに強制する手段 |
| 5 | Silver の検証は `verify_jma_silver_writes()`: `daily` / `pop` / `temp` が 1 行以上、`jma_area_mapping` がちょうど 10 行（官署数） | `verify_silver_row_counts()` は staged 件数を要るが、JMA の Silver の戻り値には無い。新しい Bronze 行の後に空のテーブルが正当であることは無い |
| 6 | `raw_to_bronze` は追加行数、`bronze_to_silver` は 4 テーブルに書いた行の合計を `actual_row_count` に残す。`expected_row_count` は空 | run log で「何行が Silver に届いたか」を後から見られるようにする |
| 7 | **定期実行（GitHub Actions）には載せない**。Actions は引き続き `scrape-jma-forecast`（Raw のみ） | Bronze / Silver は PyIceberg の SQLite カタログ（git 管理外のローカル状態）を使う。Actions で回すと毎回 `restore-catalog` と backup が要り、CI と WSL のカタログが食い違う恐れがある。別 Issue で決める |
| 8 | e2e の `isolated_s3` で、起動のたびに moto の状態をリセットする（`/moto-api/reset`） | moto のバックエンド状態は**プロセス単位**で、サーバーを作り直しても前のテストのバケット（Raw のマニフェスト・ingestion log）が残っていた。「変化が無ければスキップ」を検証するオーケストレーターの e2e で、2 本目以降が全ステップ `skipped` になって露見した |

### 受け入れ条件

dev で確認（2026-11-02 22:29〜22:34 JST、スクレイプ時間帯の外）:

- [x] `run-jma-orchestrator` が 1 コマンドで Raw → Bronze → Silver を実行する。
      取りこぼしていた 21 スナップショット（3,031 行）を Bronze に載せ、Silver は
      `daily` 433 / `pop` 365 / `temp` 331 / `jma_area_mapping` 10 行、終了コード 0
- [x] 続けて 2 回目を実行すると 3 ステップとも `skipped`、終了コード 0
- [x] 実行が `metadata.pipeline_run_log` に `pipeline_name = jma_forecast` で 1 実行 3 行として残る
- [x] 3 層のうち 1 つが失敗した時の終了コードと後続ステップの扱いが単体テストで固定されている
      （`tests/orchestration/test_jma_pipeline_orchestrator.py`、`tests/cli/commands/test_jma.py`）
- [x] 実 moto S3 上で Raw → Bronze → Silver → run log を通す e2e がある
      （`tests/e2e/test_jma_orchestrator_e2e.py`）
- [x] 設計書、`data_model.md` §4、`tasks.md` §2、README、CLAUDE.md が更新されている
- [x] **11:00 発表の配列の形を実物で確認する — 達成（2026-11-28）**。#178 の Worker 以降、11:00 発表が
      毎日取れている。東京(130000)の Raw の全スナップショットで、短期・週間ブロックの `timeDefines` の
      本数（天気・降水確率・気温・週間天気・週間気温の順）は、05:00 発表が `[2,7,4,7,7]`、
      **11:00 発表が `[3,6,4,7,7]`**、17:00 発表が `[3,5,2,7,7]`（22:00 の随時発表も `[3,5,2,7,7]`）で、
      同じ発表時刻では常に同じ形だった。Silver(`jma_forecast_daily`)にも 11:00 JST（UTC 02:00）の発表が
      入っている。
      （以前の記録: 10-31・11-01・11-02 は 11:00 発表を 1 件も取れていなかった。下の未決事項 #2 の 2026-11-02 追記）

---

## Phase 5（任意・別プラン化してよい）

- **アメダス実況の取り込み** — 予報の精度検証と、需要実績との相関分析に必要。
  疎通は確認済み（上記）。保持期間の実測が必要。
- **Gold 層** — 需要予測用の特徴量テーブル（エリア×日×気温・HDD/CDD・予報誤差）。
  `plan_jepx_gold.md` §D+14 が「2週間先は気象予報の精度が無いので点予測にしない」と
  書いており、本パイプラインはその判断の裏付けデータを供給する立場になる。
- **複数官署への拡張** — エリア加重平均が必要になった場合。Bronze 縦持ちなので
  スキーマ変更なしで官署を追加できる。

---

## 未決事項（着手前に決めること）

| # | 論点 | 選択肢 | 推奨 |
|---|---|---|---|
| 1 | **Raw を毎日走らせる仕組み** | (a) GitHub Actions の `schedule` (b) ホスト側 cron (c) Airflow を戻す (d) 当面手動 | **決定（2026-10-31）: (a)**。R2 への移行で、CI から書き込めるストレージという前提条件は満たされた。書き込み先は dev バケットで、`jp-power-grid-dev` だけに権限を持つ専用トークンを `DEV_R2_*` の Secrets に登録する（検証用バケットの `R2_*` では書けない）。トークンは `.env` の `AWS_*` と同じものを使う（期限 2027-10-29、更新は1回で両方に効く）。prd は未稼働なので、今は dev に集める。2026-11-01 に気象庁専用バケット案も検討したが、全パイプラインを常時実行に移せば実行環境はいずれバケット全体を書ける鍵を持つため、見送った。取り直せない予報は `raw/jma/forecast/office=` への Bucket Lock で守る（#161） |
| 2 | **取得頻度** | (a) 1日3回（発表時刻直後 05:10/11:10/17:10 JST） (b) 1時間ごと | **決定（2026-10-31）: (a)**。定時発表が3回で、随時更新は警報級の変化時のみ。sha256 で弾くので (b) でも害は無いが、リクエスト数が8倍になる割に増える情報が少ない。2026-11-01 に各回の 30 分後（:40）の予備実行を追加した: GitHub は混雑時に定期実行を捨てることがあり、1発表1回では捨てられた発表が永久に欠ける。予備は変化が無ければ `skipped` になるだけ。Actions の使用量は月 約360 分（private の無料枠は 2,000 分）。1時間ごとは 約1,440 分で無料枠を圧迫するので採らない。**2026-11-01 改定（#173）**: 実行 + 予備の 6 回中 2 回しか動かず（05 時台の分は 08:18 に約 3 時間遅れ、11 時台は 2 回とも実行されず、17 時台の分は 18:06）、11:00 発表を 10-31・11-01 とも失った。発表ごとに直後 2 時間・10 分おき（1 日 30 回）に増やした。発表は約 6 時間は最新のままなので遅れた実行でも取れ、2 本目以降は `skipped` になるだけ。月 約900 分で無料枠の大半を使うので、CI を増やすときはこの枠と比べること。それでも欠けるなら、Cloudflare の Cron Trigger から `workflow_dispatch` を叩く（schedule のように間引かれない）。**2026-11-02 追記（#147 の調査）**: 改定は効いていない。#174 のマージ（11-01 23:01 JST）後の 3 つの発表時間帯のうち、05:00 は 10 回の枠から 1 回だけが 08:33 JST（約 3 時間遅れ）に、17:00 は 1 回だけが 18:24 JST に動き、**11:00 の枠は 1 回も動かなかった**。10-31 以降の定期実行は合計 4 回で、11:00 発表は 10-31・11-01・11-02 とも Silver にも Raw にも無い。cron を密にしても、この時間帯の枠は GitHub にほぼ捨てられる。Cloudflare の Cron Trigger 案に進む根拠が揃った。**決定（2026-11-02, #178）**: Cloudflare Worker（`infra/cloudflare/jma-dispatch/`）の Cron Trigger が、発表ごとの直後 1 時間を 10 分おき（1 日 18 回）に `workflow_dispatch` を叩く。収集の本体（ワークフロー）は変えない。配備は手動で、GitHub の fine-grained トークン（このリポジトリのみ・Actions: Read and write・期限 1 年）を Worker の secret に置く。GitHub の `schedule` は、Worker の dispatch が動いたのを確認してから疎なバックアップ（各発表の :10 と :40、1 日 6 回。Actions は月 約720 分）へ減らす: 先に減らすと密度だけが落ちる。バックアップを残すのは、Worker かトークンが壊れても収集が完全には止まらないため |
| 3 | **`overview_forecast`（文章）を取るか** | 取る / 取らない | **当面取らない**。自由文で分析に使いにくく、`headlineText` が要るとわかってからでよい |
| 4 | **Silver に発表履歴を残すか** | 残す / 最新のみ | **残す**（3-1 に記載済み。予報の改訂履歴は特徴量になる）。ただし行数が発表回数ぶん増える点は承知しておく |
| 5 | **`data_model.md` の既存記述の扱い** | 上書き / 併記 | **上書き**。`bronze.jma_forecast` の PK を `forecast_date, area_code, forecast_time` としているが、実データの構造と合わない |

---

## リスク

| リスク | 影響 | 対策 |
|---|---|---|
| **収集開始が遅れるほどデータが失われる** | 回復不能 | Phase 1 を最優先。Bronze 未完成でも Raw だけ回す |
| 配列長がハードコードされる | 05:00 発表で例外 | `timeDefines` 長を読んで回す。3発表時刻の実物でテストする（Phase 1 受け入れ条件） |
| `area.code` の二重の意味を取り違える | 気温とclass10 が混ざった無意味なテーブル | Silver でテーブルを分離（3-3） |
| 短期と週間の class10 粒度差（罠3） | 官署によって結合できない | エリア代表 class10 に正規化してから結合 |
| 代表都市1点がエリアを代表しない | 相関分析の精度が頭打ち | 承知のうえで採用。必要になれば官署を追加（Bronze 縦持ちで吸収可能） |
| 気象庁 API の非公式性 | 予告なく仕様変更・停止 | 縦持ち Bronze なら構造変化を行として吸収できる。Raw に生 JSON を残すので再解釈も可能 |
| ~~RustFS がローカル Compose のみ~~ | ~~CI からの定期実行ができない~~ | 解消済み。R2 に移行し、GitHub Actions から dev バケットへ書く（未決事項 #1） |
| ingestion log を全データセットが共有し、排他制御が無い | 同時刻に 2 か所から書くと 1 行が消える | Actions 同士は `concurrency` で直列にする。ローカルから dev へ書く作業は 05・06・11・12・17・18 時台の :10〜:59 を避ける（#173 以降）。困るようなら別 Issue で扱う |
| GitHub の `DEV_R2_*` が漏れる | dev 全体を読み書き・削除される | トークンを作り直し、`.env` と Secrets の両方を書き換える。予報の本体は Bucket Lock（#161）で消せないようにする |
| `DEV_R2_*` トークンの期限切れ | 収集が止まり、その間の予報は永久に欠測 | 期限の 14 日前から、ワークフローの最後のステップが毎回失敗し、GitHub の失敗メールが警報になる（収集自体は先に済んでいる）。手順は #169。更新時はワークフローの `TOKEN_EXPIRES_ON` も書き換える |

---

## 関連ドキュメント

- `docs/architecture/data_model.md` §4 — 本プランで置換する既存記述
- `docs/tasks/tasks.md` §2 — 本プランで差し替えるチェックリスト
- `docs/architecture/pipeline_flow.md` — 層ごとの契約（ソース非依存）
- `docs/tasks/plan_occto_pipeline.md` — 本プランの書式の雛形
- `docs/tasks/plan_jepx_gold.md` §D+14 — 気象予報の精度に関する既存の判断
- `docs/electric_forecast.txt` — 電力10エリアの出典

---

## レビュー指摘

Status: approved

### 第1回 (2026-11-01) — VERDICT: approved

**対象**: Phase 2: Bronze（#145）。ブランチ `feat/jma-forecast-bronze-145` の未コミット差分すべて
（`CLAUDE.md`, `README.md`, `docs/architecture/data_model.md`, 本ドキュメント,
`src/cli/commands/jma.py`, `src/common/raw_ingestion_log.py`, `tests/test_main_cli.py`、
新規の `configuration/iceberg/schema/bronze/jma_forecast/jma_forecast.csv`,
`src/pipeline/bronze/source_to_bronze_jma_forecast.py`,
`tests/common/test_raw_ingestion_log_bronze_status.py`, `tests/e2e/test_jma_bronze_e2e.py`,
`tests/fixtures/jma_forecast/130000_{0500,1700}.json`,
`tests/pipeline/bronze/test_source_to_bronze_jma_forecast.py`）。対象外: なし。

**品質ゲート（Claude Code が実行）**: `uv run nox` → pass
（lint / format_check / typecheck / test すべて success。722 passed, 15 deselected、
branch coverage 81.45%、下限 71%）。

**dev での手動確認（Claude Code が実行、2026-11-01 18:24〜18:26 JST、収集時間帯の外）**:
テーブル作成 → `ingest-jma-forecast-raw-to-bronze` で 40 スナップショット・5,450 行を append、
ingestion log の 40 行を processed → 再実行で 0 行。他データセットの log 行数は実行前と同一。
DuckDB で 10 官署、`value = ''` が 486 行・null 0 行、(source_data + 識別子7列) の重複 0。
`verify-catalog` で 23 テーブル一致。

**Codex の指摘**: なし。Codex の原文:

> No blocking or advisory findings.

**受け入れ条件（Codex の判定）**: 4 件とも検証済み。

> All four Phase 2 acceptance criteria are verified: the CLI appends raw JSON to Bronze; an already loaded snapshot is skipped by default; the 05:00 snapshot's changed array lengths are handled; and empty strings survive the Iceberg round trip. The supplied e2e tests and dev-bucket results support these checks.

**Codex が検証できなかったもの**:

> No Phase 2 acceptance criterion remains unverified. The supplied Phase 1 plan still lists the scheduled workflow's sustained operation as unverified; that is outside this review's Phase 2 scope.

前回指摘への判定: 初回のため該当なし。

#### Claude Code の追記

- Codex は read-only のサンドボックスで動くので、上の dev 確認結果は Claude Code の報告をそのまま
  使っている。Codex 自身は再現していない。
- 設計どおりの挙動だが留意点: 1回の実行は全スナップショットを1回の append にまとめるので、
  JSON として壊れた（またはトップレベルがブロックのリストでない）スナップショットが1つあると、
  その実行は何も書かずに例外で止まり、対象キーを含むエラーを出す。直すまで後続の取り込みも
  止まる。Raw 側の `reject_html_body()` が HTML 応答は弾くので、現実的な経路は少ない。
  スケジュール化（#147）の際に、失敗の通知経路と合わせて扱いを決める。
- `uv run nox` の test セッションで sqlite の `ResourceWarning: unclosed database` が
  本モジュールの行番号付きで出ることがある。新規テスト単体・pytest 単体の実行では 0 件で、
  他テストが閉じ忘れた catalog 接続が GC されたタイミングの行が表示されているだけ。本変更とは無関係。

### 第2回 (2026-11-01) — VERDICT: changes-requested

**対象**: Phase 3: Silver（#146）。ブランチ `feat/jma-forecast-silver-146` の未コミット差分すべて
（`CLAUDE.md`, `README.md`, `docs/architecture/data_model.md`, 本ドキュメント,
`src/cli/commands/jma.py`, `src/pipeline/raw/source_to_raw_jma_forecast.py`,
`tests/e2e/conftest.py`, `tests/e2e/test_jma_bronze_e2e.py`,
`tests/pipeline/raw/test_source_to_raw_jma_forecast.py`, `tests/test_main_cli.py`、
新規の `configuration/iceberg/schema/silver/jma_forecast/*.csv`（4本）,
`src/pipeline/silver/bronze_to_silver_jma_forecast.py`, `tests/e2e/test_jma_silver_e2e.py`,
`tests/pipeline/silver/test_bronze_to_silver_jma_forecast.py`）。対象外: なし。
Phase 2 の第1回とは対象が別なので、前回指摘の再確認はない（第1回は指摘なし）。

**品質ゲート（Claude Code が実行）**: `uv run nox` → pass
（lint / format_check / typecheck / test すべて success。753 passed, 15 deselected、
branch coverage 81.81%、下限 71%）。

**dev での手動確認（Claude Code が実行、2026-11-01 23:09〜23:13 JST）**: Phase 3 の受け入れ条件の欄に記載。
`provision-silver-tables` は JMA の4テーブルに加えて、dev で未作成だった
`silver.supply_demand_actuals_tokyo`（既存のスキーマ CSV、空）も作成した。`verify-catalog` は 28 テーブル一致。

**Codex の指摘**

1. **blocking** — `src/pipeline/silver/bronze_to_silver_jma_forecast.py:364` — 対応状況: 対応済み（第3回で確認）

   > `bronze_location` is interpolated directly into the DuckDB SQL string, and the CLI exposes it as an argument. A caller can supply a value containing SQL syntax that escapes the `iceberg_scan` string; if DuckDB accepts the resulting statement, the command could run unintended SQL. Validate or safely quote the location before constructing the query.

**受け入れ条件（Codex の判定）**: 5 件とも、Claude Code が報告した dev の結果で検証済み。

> All five Phase 3 acceptance criteria are verified by the supplied dev-bucket results: the four tables were provisioned; daily contains all ten areas; keys are unique in all three fact tables; daily joins JEPX for the nine priced areas; and multiple Tokyo issuances remain for the same forecast date.

**Codex が検証できなかったもの**:

> The unit tests cover those transformations on the Tokyo fixtures, but the supplied results do not independently verify every office's representative rows or every 05:00/11:00/17:00 array shape.

**対応**:
- 指摘 1: `common/duckdb_utils.py` に `iceberg_scan_relation(location)` を追加した。`s3://<bucket>/<path>`
  （英数字と `. _ - = /` だけ）以外は `ValueError` にし、引用符の付け直しはしない。JMA の silver は
  `iceberg_scan('{bronze_location}')` の代わりにこれを使う。テストは `tests/common/test_duckdb_utils.py`
  （引用符・セミコロン・ローカルパス・空白・空文字を拒否）。同じ形の既存4か所は #175 に切り出した。

#### Claude Code の追記

- 指摘 1 は CLAUDE.md の S608 の注記（呼び出し側から渡される断片を SQL に入れるなら ignore をやめ、
  安全な箇所を個別に示す）にも当たる。同じ形（CLI 引数の location を `iceberg_scan('{...}')` に
  埋め込む）は既存の `bronze_to_silver_jepx_spot_price.py:405`、
  `bronze_to_silver_occto_unit_generation_actuals.py:433`、`silver_to_gold_jepx_spot_price.py:507-508`
  にもある。本 PR では JMA を直し、既存箇所は別 Issue で扱う。
- 11:00 発表の配列長は、#173 の修正前に取り逃していたため実物が bronze に無い。#173 の後に集まった
  ものでの確認は #147 の作業時に行う。

### 第3回 (2026-11-01) — VERDICT: approved

**対象**: 第2回と同じ差分に、指摘 1 の対応（`src/common/duckdb_utils.py`,
`tests/common/test_duckdb_utils.py`）を加えたもの。対象外: 同じ形の既存4か所（#175）。

**品質ゲート（Claude Code が実行）**: `uv run nox` → pass
（lint / format_check / typecheck / test すべて success。759 passed, 15 deselected、
branch coverage 81.84%、下限 71%）。

**Codex の指摘**: なし。

> No findings.

**前回指摘への判定**: 指摘 1 は解消。

> The previous blocking finding is resolved. `iceberg_scan_relation()` accepts only the intended plain S3 location format and rejects the tested quote-escape and semicolon payloads before SQL construction. The JMA silver path uses it, and the supplied moto e2e result exercises the default S3 location. I found no new problem from this change.

**Codex が検証できなかったもの**:

> I did not independently inspect the dev bucket or repeat the manual checks. The supplied results do not establish production behavior or independently confirm every office and all three daily issuance shapes.

#### Claude Code の追記

- 「3 発表時刻すべての配列長」は 11:00 発表の実物が無い（#173 の前に取り逃した）ため、
  第2回の追記どおり #147 の作業時に、#173 以降に集まった 11:00 発表で確認する。

### 第4回 (2026-11-02) — VERDICT: approved

**対象**: Phase 4（#147）の未コミット差分すべて。
`src/orchestration/pl_jma_weather_forecast.py`、`src/cli/commands/jma.py`、
`tests/orchestration/test_jma_pipeline_orchestrator.py`、`tests/e2e/test_jma_orchestrator_e2e.py`、
`tests/e2e/conftest.py`（moto のリセット）、`tests/cli/commands/test_jma.py`、`tests/test_main_cli.py`、
設計書、`data_model.md`、`tasks.md`、README、CLAUDE.md、本ファイル。対象外: なし。

**品質ゲート（Claude Code が実行）**: `uv run nox` → pass
（lint / format_check / typecheck / test すべて success。783 passed, 15 deselected、
branch coverage 82.45%、下限 71%）。

**dev での確認（Claude Code が実行、2026-11-02 22:29〜22:34 JST）**: Phase 4 の受け入れ条件の欄に記載。

**Codex の指摘**: なし。

> No blocking or advisory findings.

**受け入れ条件（Codex の判定）**: 実装・テスト・Claude Code が報告した dev の結果から、
チェック済みの項目（通し実行、変化なしの実行のスキップ、run log、失敗時の挙動、moto の e2e、
ドキュメント更新）は検証済み。11:00 発表の形の確認は「未達」と正直に記録されていると判断した。

**Codex が検証できなかったこと**: dev の確認結果の再現、run log の実レコードの確認、品質ゲートの再実行
（いずれも read-only のサンドボックスのため依頼どおり行っていない）。
11:00 発表の配列の形は未検証のまま。

前回指摘への判定: 第3回の指摘は対象外（Phase 3）で、持ち越しなし。

#### Claude Code の追記

- Codex は「リポジトリに `AGENTS.md` が無い」と述べた。事実で、このリポジトリのプロジェクト規約と
  品質ゲートは `CLAUDE.md` にある。品質ゲートは `CLAUDE.md` の `uv run nox` に従って実行した。
- `tests/e2e/conftest.py` の変更（起動のたびに moto をリセット）は、既存の e2e 9 件を含む 13 件が
  通ることを確認済み。ただし moto の状態がテスト間で残っていたこと自体は、既存の e2e が
  偶然影響を受けなかっただけの分離漏れだった（決めたこと #8）。
- **収集の問題は #147 の範囲外で未解決**: 密にした cron でも 11:00 発表を取り逃し続けている
  （未決事項 #2 の 2026-11-02 追記）。11:00 発表の形の確認は、それが取れるまで終わらない。

### 第5回 (2026-11-02) — VERDICT: approved

**対象**: #178 の PR A の未コミット差分すべて。`infra/cloudflare/jma-dispatch/`（`src/index.js`、
`test/index.test.js`、`wrangler.jsonc`、`package.json`、`package-lock.json`、`.gitignore`、`README.md`）、
`noxfile.py`、`.github/workflows/ci.yml`、`CLAUDE.md`、`docs/tasks/tasks.md`、本ファイル。
設計は「Phase 1 追補: Cloudflare Worker による dispatch（#178）」。対象外: なし。

**品質ゲート（Claude Code が実行）**: `uv run nox` → pass
（lint / format_check / typecheck / test すべて success。783 passed、coverage 82%。
新設の `worker` セッション = `node --test` 8 件も success）。

**Codex の指摘**: なし。

> No findings.

**受け入れ条件（Codex の判定）**: Worker の単体テスト（8 件）と `nox` の通過は検証済み。
dispatch のリクエストの形（エンドポイント、`POST`、`{ref: "main"}`、必要なヘッダー）、
Cron が 05:00 / 11:00 / 17:00 JST の直後 1 時間を覆うこと、`jma-forecast.yml` がこの PR で
変わっていないこと、トークンの値がレビュー対象に現れないことを確認した。

**Codex が検証できなかったこと**: 配備後のスモークテスト、定期的な dispatch の実行、
3 つの発表が数日続けて Raw に載ること（いずれも配備と観察が要り、未チェックのまま）。
GitHub の `schedule` を減らす作業も、それらの確認後の別 PR として未実施。

前回指摘への判定: 第4回の指摘は無く、持ち越しなし。

#### Claude Code の追記

- 受け入れ条件のうち未チェックの項目は、すべて**ユーザーによる配備と数日間の観察**が要る。
  この PR を merge しても #178 は閉じない（閉じるのは PR B の後）。
- Worker のテストを書く過程で、`new Response("", {status: 204})` が仕様上拒否されることに
  当たった（204 は本文を持てない）。テストの補助関数の問題で、実装は 204 を正しく扱う。
