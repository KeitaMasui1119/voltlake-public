# Tasks

今後の実装・整理タスク一覧。アーキテクチャドキュメントをもとに整理。

**未完了の作業は GitHub Issue で管理する。** このファイルは経緯と設計判断の記録で、
Issue のある項目は `→ #N` で指す。進捗はここでは更新しない（二重管理を避けるため）。
Issue の無い未完了項目だけが、このファイルにチェックボックスとして残る。

---

## 1. 電力需給データ パイプライン

`data/electric_forecast/` および `data/tepco_juyo/` にローカルファイルが存在する。
これらを Raw → Bronze → Silver の流れで取り込むパイプラインを構築する。

対象電力会社:

| 会社 | データ形式 | ディレクトリ |
|------|-----------|-------------|
| 東京電力 (tepco) | CSV | `data/tepco_juyo/` |
| 中部電力 (chubu) | CSV / ZIP | `data/electric_forecast/chubu/` |
| 中国電力 (chugoku) | Parquet | `data/electric_forecast/chugoku/` |
| 北海道電力 (hokkaido) | ZIP | `data/electric_forecast/hokkaido/` |
| 北陸電力 (hokuriku) | CSV | `data/electric_forecast/hokuriku/` |
| 関西電力 (kansai) | ZIP | `data/electric_forecast/kansai/` |
| 九州電力 (kyushu) | Parquet | `data/electric_forecast/kyushu/` |
| 沖縄電力 (okinawa) | CSV | `data/electric_forecast/okinawa/` |
| 四国電力 (shikoku) | Parquet | `data/electric_forecast/shikoku/` |
| 東北電力 (tohoku) | Parquet | `data/electric_forecast/tohoku/` |

### タスク

親 Issue は #137。残りの会社の調査と取り込み対象の確定は #141、過去ファイルの扱いは #143。
以下の3項目（調査・Raw→Bronze・Bronze→Silver）は会社ごとの経緯で、残りは #141 の結論後に実装 Issue を起こす。

- 各社のファイル形式・カラム構成を調査し、スキーマCSV（`configuration/iceberg/schema/bronze/`）を定義する
      → 北陸電力（パイロット、電力使用状況＝`power_usage`カテゴリ）は完了。当初は716列＋監査列5の
      単一Bronzeテーブル案だったが、扱いにくさと性質の異なるブロックの混在を理由に3テーブルへ分割：
      `configuration/iceberg/schema/bronze/power_usage_hokuriku/power_usage_hokuriku_{daily_summary,hourly,interval5}.csv`
      （44/98/578列、`build_table_schema()`/`build_partition_spec()`で検証済み）。詳細は
      `docs/architecture/data_model.md` 3.1 を参照。フォーマットは会社ごとに
      「リッチなスナップショット形式」（北陸・沖縄・関西）と「単純な実績のみの時系列」
      （東京電力・中部電力・中国電力等）の2系統に分かれることが判明したため、他社は個別調査が必要。
      でんき予報データは「電力使用状況（`power_usage`）」「需給実績（`supply_demand_actuals`）」
      「系統の需給（`grid_supply_demand`）」の3分類に整理する（`docs/architecture/data_model.md` 3参照）。
      → 需給実績も東北・中国・四国電力で完了。`configuration/iceberg/schema/bronze/supply_demand_actuals/supply_demand_actuals_{tohoku,chugoku,shikoku}.csv`
      （`power_usage`と同じくエリアごとに独立テーブル、共有1テーブル案は不採用）。東京電力は
      今年分の年次アーカイブが未公開で別方式検討中、関西・北海道・沖縄・中部・系統の需給は未調査。
- ローカルファイルを Raw（オブジェクトストレージ）にアップロードするスクリプトを実装する → #143
- Raw → Bronze Ingestion を実装する（`src/pipeline/bronze/`）
      → 北陸電力（power_usage）は完了。`build_schema_exprs()`（1 CSVカラム→1ターゲット列の単純リネーム）は
      そのまま使えず（ソースが複数セクションのレポート形式）、
      `src/pipeline/bronze/source_to_bronze_power_usage_hokuriku.py`の`parse_snapshot()`で
      専用パーサを実装（空行区切りのブロック順序に基づき1ファイルを3行に展開、実データ2,083ファイルで
      検証済み）。Rawスクレイパー（`src/pipeline/raw/source_to_raw_power_usage_hokuriku.py`、
      URLは`https://www.rikuden.co.jp/nw/denki-yoho/csv/juyo_05_{YYYYMMDD}.csv`）と、
      `src/main.py`の`scrape-power-usage-hokuriku`/`ingest-power-usage-hokuriku-raw-to-bronze`
      コマンドも実装済み。
      → 東北・中国・四国電力（supply_demand_actuals）も完了。こちらはソースが`DATE,TIME,実績(万kW)`の
      フラットなCSVなので`build_schema_exprs()`がそのまま使える。年次CSV全体から`target_date`
      （デフォルト前日）分だけ抽出してBronzeにappendする方式。RawとBronzeはともに
      `power_usage_hokuriku`と同じ「1社1ファイル」方針で
      `source_to_raw_supply_demand_actuals_{tohoku,chugoku,shikoku}.py`／
      `source_to_bronze_supply_demand_actuals_{tohoku,chugoku,shikoku}.py`の3本ずつに分割
      （Bronzeも当初は3社共通の1モジュールだったが、Rawの分割に合わせて統一）。CLI:
      `scrape-supply-demand-actuals-{tohoku,chugoku,shikoku}`／
      `ingest-supply-demand-actuals-raw-to-bronze-{tohoku,chugoku,shikoku}`（いずれも会社ごと独立
      コマンド）。実データ（2026-08-14分、3社）で動作確認済み。東京電力は未着手
      （電力使用状況型のリッチなスナップショット`juyo-d1-j.csv`から実績列を抜く方式が必要になりそうで別途検討）。
- Bronze → Silver 変換を実装する（JEPX/OCCTOに倣いPython+DuckDB+PyIcebergで実装、dbtは使わない）
      → 北陸電力は完了。`src/pipeline/silver/bronze_to_silver_power_usage_hokuriku.py`。
      Bronzeの3テーブルに1:1対応する3つのSilverテーブル（`silver.power_usage_hokuriku_{daily_summary,hourly,interval5}`）。
      `hourly`/`interval5`はOCCTOの48コマUNPIVOTパターンを指標ごとに個別UNPIVOT→再JOINする形に拡張。
      `src/main.py`の`ingest-power-usage-hokuriku-bronze-to-silver`コマンドも実装済み。
      実データ全件（2,082日分）で変換・値検証済み。
      → 東北・中国・四国電力（supply_demand_actuals）も完了。RawとBronzeに続きSilverも会社ごとに
      独立したモジュール（`bronze_to_silver_supply_demand_actuals_{tohoku,chugoku,shikoku}.py`、
      当初は3社共通の1モジュールだったが統一）。BronzeがすでにDATE,TIME1行=1レコードのため
      UNPIVOT不要、型付けと`hour_of_day`/`delivery_datetime`導出のみ。CLI:
      `ingest-supply-demand-actuals-bronze-to-silver-{tohoku,chugoku,shikoku}`。
      実データ（2026-08-14分）で検証済み。他社は未着手。
- [x] 各社オーケストレーターを実装する（`src/orchestration/`）
      → 完了（#140、設計書 `docs/design/power-demand-orchestrators.md`）。データセット系統ごとに1本で、
      会社は引数で選ぶ: `run-power-usage-orchestrator --area {hokkaido,tokyo,hokuriku,chubu,okinawa,chugoku,kansai}` /
      `run-supply-demand-actuals-orchestrator --company {tohoku,chugoku,shikoku}`。
      実データ（2026-12-03分、北陸・東北）でRaw→Bronze→Silverと `metadata.pipeline_run_log` への記録を確認済み。
      Silverの行数検証は未着手。定期実行は power_usage が `.github/workflows/power-usage-pipeline.yml`、
      supply_demand_actuals が `.github/workflows/supply-demand-pipeline.yml`。
- [x] CLI コマンドを追加する（`src/cli/commands/` の `CommandSpec`。`src/main.py` は編集しない）
- [x] 北海道のでんき予報（`power_usage`）の過去分を入れる（2021-04-01〜2023-02-02 の 673 日、2026-12-30。
      結果は `docs/design/power-usage-bronze-range-commit.md` の「本番の結果」）
- [x] 東京のでんき予報の過去分のうち、日別ファイルがある 2024-04-01〜2026-12-12 の 986 日を入れる（2026-12-31。
      結果は `docs/design/power-usage-bronze-range-commit.md` の「本番の結果」）
- [ ] 東京の残り 2022-04-01〜2024-03-31 の 731 日をどうするか決める（月別 ZIP にしか無く、GitHub Actions からの取得は
      2026-12-31 に 2 回とも 403。Actions からはもう試さない。自宅の PC からは取れるが、手元のトークンは読み取り専用）
- [x] `gold.power_usage_daily` の `day_ahead_*` を、前日までに更新された予想だけにする（2026-12-31。理由は
      `docs/pipelines/power_usage.md` の §7、規則は `docs/design/gold-dbt.md`）
- [ ] 中部・中国・関西・沖縄のでんき予報の過去分を入れるかどうかを決める（会社ごとの範囲と制約は
      `docs/pipelines/power_usage.md` の「持っている範囲」）

---

## 2. 気象庁 天気予報 パイプライン

気象庁APIからデータを取得し、Bronze・Silver に格納する。

### タスク

設計は `docs/design/jma-forecast.md`、親 Issue は #138。以前のチェックリスト
（dbt モデルと dbt seed を前提にしていた）は、下の Phase ごとの Issue に置き換えた。
Silver は dbt ではなく既存データセットと同じ DuckDB + PyIceberg の区間置換で、エリアの
対応表は dbt seed ではなく Python の定数（`JMA_OFFICES`）で持つ。

- [x] Phase 0〜1：Raw 収集を毎日自動で回す — #144（クローズ済み）。コードは完了しているが、GitHub Actions の
      定期実行が間引かれる問題が残っている（#173 で cron を密にしたが、2026-11-02 も 11:00 発表を
      取り逃した）。Cloudflare の Cron Trigger から `workflow_dispatch` を叩く Worker を #178 で
      用意した（`infra/cloudflare/jma-dispatch/`）。配備と動作確認は手動で、確認後に GitHub の
      `schedule` を疎なバックアップへ減らす。Worker は #178（クローズ済み）で配備・確認した。
      JSON 取得を止める作業は #203
- [x] Phase 2：Bronze（`bronze.jma_forecast`、全列 string の縦持ち）— #145
- [x] Phase 3：Silver（`silver.jma_forecast_daily` / `_pop` / `_temp` / `jma_area_mapping`）— #146
- [x] Phase 4：オーケストレーター `run-jma-orchestrator` と設計書
      （`docs/architecture/pl_jma_weather_forecast_design.md`）— #147
- [x] XML フィード（防災情報 XML の PULL 型）からの取得 — #225、設計書 `docs/design/jma-xml-feed.md`。
      長期フィードは約 7 日分を保持するので、取り逃しを取り戻せる。Raw は無加工の XML（`scrape-jma-xml`、
      `jma-xml.yml`）、Bronze は同じ縦持ちの表に追記、Silver は変更なし。JSON の取得は動かしたまま。
      JSON の取得を止める作業（Worker の cron と dispatch、#203）は次の PR
- Bronze / Silver の定期実行：カタログ DB がローカル状態のため、Actions で回すなら
      `restore-catalog` / backup が要る。#147 では見送った → #179
- [ ] Phase 5（任意）：アメダス実況、Gold、官署の追加。必要になった時点で Issue を起こす

---

## 3. Yahoo Finance 株価 パイプライン

株価インデックスを取得し、Bronze・Silver に格納する。

### タスク

- [ ] 対象ティッカーシンボルを確定する
- [ ] `YahooFinanceScraper` を実装する（`src/pipeline/raw/`）
- [ ] スキーマCSVを定義する
- [ ] Raw → Bronze Ingestion を実装する
- [ ] Bronze → Silver dbt モデルを実装する
- [ ] dbt seed でティッカーマッピングテーブルを追加する（`stock_ticker`）
- [ ] `src/main.py` にコマンドを追加する

---

## 4. Silver レイヤー メタデータ対応

`metadata_columns.md` に定義されていた Silver 専用メタデータ列と、ステータス遷移。

### 結論（#153、2026-12-12）

実装しない。Silver / Gold は upsert ではなく区間置換で書くため、3 列（`record_ingestion_time` /
`record_updated_time` / `is_deleted`）、`updated` への遷移、Bronze を `loaded` に更新する処理、論理削除フィルターは、
どれも要らない。理由と、`status` の値の定義（Bronze は `new`、Silver / Gold は `loaded`）は
`docs/design/silver-metadata-columns.md` と `docs/architecture/metadata_columns.md` に残した。

---

## 5. オーケストレーター拡張

定期実行の全パイプラインがオーケストレーター経由になった（2026-12-28）。JMA XML（raw だけ）は P5 で記録を有効にする。

### タスク

- [x] OCCTO オーケストレーターを実装する（`src/orchestration/pl_occto_unit_generation_actuals.py`）
      → 完了。`run-occto-orchestrator` CLI を追加。共通の `PipelineStepResult` は
      `src/orchestration/pipeline_result.py` に切り出し、JEPX/OCCTO 両オーケストレーターで共有。
- [x] 電力需給 オーケストレーターを実装する（系統ごとに1本、会社は引数。#140、上の §1 を参照）
- [ ] クロスデータセット依存関係を宣言する仕組みを設計する
- [x] 実行履歴(`metadata.pipeline_run_log`)を全パイプラインに広げる（2026-12-28、Basin 移行の R1。
      `docs/design/basin-catalog-migration.md`）。HJKS(outages、units)、エリア需給、OCCTO エリア需要に
      オーケストレーターを足し、run id を raw の取り込み台帳・bronze・silver の `execution_id` に渡す。
      共通部分は `src/orchestration/recorded_run.py` の `RecordedRun`。スキーマ変更なし
- [ ] JMA XML の実行履歴を有効にする（Basin 切り替えの P5 で `jma-xml.yml` に `--run-log-catalog` を足した。
      切り替えの後、`metadata.pipeline_run_log` に行が入ることを確かめたら閉じる）
- [ ] Basin への切り替え（本移行）をする（手順は `docs/design/basin-catalog-migration.md` の「切り替え手順」。
      P5 の PR のマージが切り替えそのもの）
- [x] リトライポリシー（上限回数・非一時エラーの除外）を組み込んだ。層はオーケストレーターではなく
      `BaseHttpScraper`(HTTP の 1 リクエスト単位。設計: `docs/design/http-retry.md`） → #154

---

## 6. ドキュメント補完

`layers.md` に未記載のセクションがある。

### タスク

- `layers.md` の「State ownership」「Layer Entry / Exit Criteria」「Partitioning / Granularity View」
  「Evolution Policy」を記述する → #157
- `data_model.md` の Open Questions を解決する
  - 電力各社の対象会社を確定する → #141
  - [x] OCCTOの `plant_id` と `plant_number` の一意性を確認する
        → 解決済み。`(power_plant_code, unit_name, target_date)` で重複ゼロを実データ確認

---

## 7. インフラ整備

### タスク

- [x] ~~RustFS の Docker イメージバージョンを確定する（`compose.yaml`）~~ — 不要になった。2026-10-04 に dev を Cloudflare R2 へ移行し、RustFS は #119 で撤去する
- [x] SQLite カタログファイルのバックアップ方針を決める — 2026-10-04：Git 管理から外して `local_catalog/` へ移し、成功した `--catalog` コマンドの後に毎回 R2（各カタログの warehouse バケットの `metadata/catalog_backup/`）へ自動バックアップする。`restore-catalog` / `verify-catalog [--repair]` で、R2 上の最新メタデータとの照合と修正ができる（README「Catalog backup and restore」）
- [x] ~~Devcontainer のボリュームマウント設定を確認する~~ — 不要になった。開発は WSL ホスト + uv で行い、DevContainer は #119 で撤去する
- [x] ~~Silver テーブルの snapshot 保持ポリシーを実装する（orphan ファイル削除）~~ →
      実装・実行済み。詳細は本セクション末尾の注記を参照。

---

### Silver snapshot 保持ポリシー（実装・実行済み）

**問題**: Iceberg の `overwrite()` はマニフェストから古いファイルの参照を外すだけで、
物理ファイルは削除しない（タイムトラベル用に過去 snapshot が参照し続けるため）。

**方針**: `docs/architecture/replay_strategy.md` は「Silver の復旧は Bronze からの
再構築が正の手順」と定めており（snapshot ロールバックは正式な復旧経路ではない）、
Silver 自身の snapshot 履歴を長期保持する必要性は薄い。よって Silver テーブルの
snapshot 保持期間は**直近7日分のみ**とする（直近の誤実行をロールバックできる程度の
運用上のバッファであり、正式な復旧手段ではない。それより古い障害復旧は
replay_strategy.md 通り Bronze からの再構築で行う）。Bronze テーブルの保持方針は
別途検討（本タスクのスコープ外）。

**実装**: PyIceberg 0.11.1 の `table.maintenance.expire_snapshots()` は snapshot
メタデータの削除のみ行い、それによって不要になった物理ファイルの削除
（orphan file removal）は行わない（PySpark 等にある同等機能が PyIceberg には無い）ため、
`src/common/iceberg/maintenance.py` に自前で実装した：

- `expire_old_snapshots()` — `expire_snapshots().older_than(...)` のラッパー。
  branch HEAD（現行 snapshot）は cutoff より古くても常に保護されることを
  ローカルカタログで確認済み。
- `find_orphan_data_files()` — expire 後に**残った全 snapshot**（current だけでなく）の
  マニフェストが参照するファイル集合の和集合を取り、ストレージ上の実ファイル一覧との
  差分を返す。生存中の非current snapshotが参照するファイルを誤って orphan 扱いしない
  ことをテストで担保。
- `delete_orphan_data_files()` — 実際の物理削除（S3 DeleteObjects、1000件単位でバッチ）。
- CLI: `expire-silver-snapshots`（`--older-than-days`既定7、`--delete`未指定ならdry run）。
  `provision-silver-tables` 等と同様スキーマディレクトリ全走査のため、実行対象は
  silver配下の全テーブル（OCCTOも含む）になる点に注意。
  → #156 で `expire-snapshots --layer {bronze,silver,gold}` を追加し、`--delete` なしは何も変えない
  本当の dry run にした（Bronze は 30 日、設計: `docs/design/iceberg-maintenance.md`）。

**実行結果・訂正**: 実装前に「3テーブル合計99ファイル・約65MBがorphan」と見積もったが、
これは current snapshot のみとストレージを比較した誤った測定だった（生存中の他snapshotが
参照するファイルも誤ってorphanとカウントしていた）。全snapshot横断で正しく計算した結果、
JEPXの3テーブル（base/block/area）の**真のorphanは合計7ファイル**（base 3, block 3,
area 1、ディレクトリプレースホルダー1件含む）で、これを実際に削除した。削除後も
current snapshotのファイル数・行数（base/block 374,400行、area 3,364,896行）は
削除前と完全一致することを確認済み。なお同時に実行したdry runで OCCTO
（`silver.occto_unit_generation_actuals`）に315件のorphanが見つかったが、
今回はJEPXのみを対象とする判断のため未削除のまま残している。

---

## 8. JEPX Silver 書き込み経路の残タスク

FY2005–FY2026 バックフィル時に発生した障害の恒久対応（`upsert` → 区間 `overwrite`）で
出た残件。恒久対応のコミットは `25c385a`。

### 8.1 Silver テーブルへのパーティション適用（優先度: 高、解決済み）

以下は解決前の状況の記録。移行手順と実測結果はチェックリストを参照。

**現状の問題（コード側は解決済み）。** `provision_table()`（`src/common/iceberg/catalog.py`）は
`create_table()` に partition spec を渡しておらず、スキーマCSVの `partition_transform` 列は
完全に無視されていた。→ **`ba66297` で解決済み。**
`build_partition_spec()` がスキーマCSVの `partition_transform` を読み、新規テーブル作成時に
`partition_spec` を渡すようになった。OCCTO silver（`silver.occto_unit_generation_actuals`）は
このコードで最初から `day(target_date)` パーティション付きで作成され、実データ backfill
（約1,968万行）でも `spec: [1000: target_date_day: day(3)]` を実測確認済み。

**残っているのは JEPX 側の既存テーブル移行のみ。** `provision_table()` は新規作成時にしか
partition spec を渡さず、既存テーブルの spec 差分は警告ログのみで自動 evolve しない
（意図的な設計。`update_spec()` しても既存データファイルは旧レイアウトのまま残るため）。
実測で JEPX silver 3テーブルは依然 `spec: []`（未パーティション）のまま。

そのため JEPX の区間 `overwrite` の削除側は各データファイルの min/max メトリクスでしか
枝刈りできず、窓の境界をまたぐファイルは丸ごと書き換えられる。**書き込みコストがテーブル全体の
サイズに比例したまま**で、「履歴量から切り離す」という恒久対応の狙いは半分しか達成できていない。

実測（全年度実行の直後 = 全22年度が2〜3ファイルに同居した最悪配置で、年度スコープ実行）:
9.3秒 / ピークRSS 1.7GB。現時点では耐えるが、履歴が伸びれば線形に悪化する。

- [x] `provision_table()` でスキーマCSVの `partition_transform` を partition spec に反映する
- [x] ~~既存 JEPX silver テーブルの移行方針を決める（`update_spec()` での spec 進化か、作り直しか）~~ →
      解決済み。3テーブルとも `delivery_date` に `year` のみ（`area_name` は付与しない。エリア横断
      クエリの方が多い想定のため、列統計によるファイルスキップに任せる方針）。移行手順は
      2ステップ：①`evolve_partition_spec()`（`src/common/iceberg/catalog.py`、新規CLI
      `evolve-silver-partition-spec`）で `update_spec()` によりメタデータのみ追加（データ再書き込み
      不要）。②既存データファイルは旧レイアウトのまま残るため、`ingest-jepx-bronze-to-silver`
      （`--fiscal-year` 省略で全年度）を1回実行し、全履歴を新パーティション配置で書き直した。
      実行結果：base/block 各374,400行、area 3,364,896行、計約12秒。各テーブルとも
      FY2005〜FY2026の22ファイル（1ファイル/年度）に分割された（従来は2〜3ファイルに同居）。
      副産物として、spec evolution後は `provision_table()` の drift 警告が spec_id の違いだけで
      誤検知することが判明し、`fields` 比較に修正（回帰テスト
      `test_provision_table_does_not_warn_after_evolve_partition_spec` 追加）。
- [x] ~~移行後に同じ最悪配置で再実測し、ファイル書き換えが起きなくなったことを確認する~~ →
      確認済み。単一年度スコープ実行（`--fiscal-year 2026`）の前後でファイルパスを比較し、
      22ファイル中 **変更は対象年度の1ファイルのみ**、残り21ファイルは完全に不変だったことを実測。
      書き込みコストがテーブル全体の履歴量ではなく対象年度のみに比例するようになったことを確認。
- [x] 後日追記: `bronze_to_silver_jepx_spot_price.py` の `DELIVERY_DATE_COLUMN` に付いていた
      コメントが「silverテーブルは未パーティション、`provision_table()` は partition spec を
      渡さない」という移行前の記述のまま残っていたため、現状（3テーブルとも
      `year(delivery_date)`）に合わせて書き直した。カタログ実測でも
      `silver.jepx_spot_price_{base,block,area}` は `delivery_date_year: year(...)`、
      `silver.occto_unit_generation_actuals` は `target_date_day: day(3)` を確認済み。

### 8.2 新しいガードのテスト追加（優先度: 中、解決済み）

コードレビュー指摘で入れた防御が実挙動確認のみで、回帰防止のテストがなかった。

- [x] ~~`ensure_unique_keys()` を全フレームに対し**書き込み前に**一括実行することのテスト
      （3テーブル目で重複を検出した際に、base/block だけ更新済みになる部分適用が起きないこと）~~ →
      `tests/pipeline/silver/test_bronze_to_silver_jepx_spot_price.py` に
      `test_run_validates_every_frame_before_writing_any_table` を追加。
      `run_bronze_to_silver_jepx_spot_price()` を通しで実行し、`write_silver_table` を
      呼び出し記録用に差し替えたうえで、3番目の `extract_area_frame` だけ重複キーを持つ
      フレームを返すよう注入する。`ValueError` が上がり、**どのテーブルも書かれていない**
      （記録が空）ことを検証する。対になる `test_run_writes_every_target_table`
      （正常時は3テーブルとも書かれる）も追加し、テストが「そもそも到達していないから
      空」で通ってしまわないようにした。なお重複はステージングSQLからは発生し得ない
      （`(delivery_date, time_code)` で dedup 済み、UNPIVOTは各エリア1回）ため、
      将来の `extract_*` のバグを模した注入という形をとっている。
- [x] ~~`--silver-all-fiscal-years` と `--silver-fiscal-year` の同時指定が
      `parser.error` で弾かれることのテスト（`src/main.py` と
      `src/orchestration/pl_jepx_spot_price.py` の2箇所）~~ →
      CLI側（現 `src/cli/commands/jepx.py`）は `tests/test_main_cli.py` の
      `test_dispatch_validation_exits_before_touching_external_systems` で既にカバー済みだった。
      未カバーだったオーケストレーターモジュール自身の `main()` について
      `tests/orchestration/test_jepx_pipeline_orchestrator.py` に
      `test_main_rejects_both_silver_scope_flags`（`SystemExit` かつ終了コード2、
      さらに `run_jepx_orchestrated_pipeline` が呼ばれていないこと）と、
      ガードが広すぎないことを示す `test_main_accepts_either_silver_scope_flag_alone`
      （片方のみ／どちらも無しの3パターン）を追加した。

### 8.3 ドキュメントの追従（優先度: 中、解決済み）

- [x] ~~`README.md`（152行目付近）が旧仕様のまま。「PyIceberg upserts the result」
      「Every fiscal year is upserted by default」という記述を実態に合わせ、
      `--silver-all-fiscal-years` を追記する。~~ →
      「5) Build the JEPX silver layer」節を書き換え、区間overwrite方式である旨と、
      `ingest-jepx-bronze-to-silver`（無指定なら全年度）と`run-jepx-orchestrator`
      （既定は取り込んだ会計年度のみ、`--silver-all-fiscal-years`/`--silver-fiscal-year`で変更）
      の既定挙動の違いを明記した。
- [x] ~~`docs/architecture/metadata_columns.md` の削除方針が区間物理削除する新実装と矛盾している。~~ →
      「Implementation Status」節を新設し、Silver専用列（`record_ingestion_time`/
      `record_updated_time`/`is_deleted`）とupsert前提のステータス遷移・削除方針は
      JEPX/OCCTOどちらも未実装であることを明記。「Deletion Policy」節にも、実装済みの
      区間物理削除（overwrite）方式との違いを注記した。
- [x] ~~`docs/tasks/tasks_bts_jepx_sp.md`（公開前の整理で削除）の「確定済みの設計判断（再検討不要）」表にある
      `upsert 方式: PyIceberg ネイティブ Table.upsert` と
      `実行範囲: 全期間 upsert が既定` は、どちらも今回の変更で覆っている。~~ →
      該当2行を取り消し線付きで残し、後日`upsert`→区間`overwrite`へ置き換わった経緯
      （コミット`5525fab`/PR #72、障害の詳細、`run-jepx-orchestrator`の既定変更）を注記として追加。

### 8.4 実行結果判定の厳格化（優先度: 中、解決済み）

障害2件はいずれも「正常終了」に見えた。さらに当時の実装では、
`delivery_date` が両フォーマットとも解釈できなくなった場合、
`_build_fiscal_year_filter` が violation 判定より前に全行を捨てるため、
`dropped=0 / written=0 / status=success` で Silver が静かに更新されなくなっていた。

- [x] ~~`PipelineStepResult` に想定行数と実測行数を持たせ、乖離時に `status="failed"` とする~~ →
      `expected_row_count` / `actual_row_count`（いずれも既定 `None`）を追加。
      行を動かさないステップ（dbt・スクレイピング）は未設定のまま。
      あわせて `STATUS_SUCCESS` / `STATUS_SKIPPED` / `STATUS_FAILED` 定数と
      `has_failed_step()` を `src/orchestration/pipeline_result.py` に置いた。
- [x] ~~書き込み0行かつ除外0行を異常として扱う（正常に0行となるケースの切り分けも含めて設計する）~~ →
      `BronzeToSilverResult` に `staged_row_count`（ステージング関係の全行数、
      正常・異常を問わない）と `valid_row_count` プロパティを追加し、
      `count_staged_rows()` で採取するようにした。これが「スコープに該当行が無かった」と
      「行はあったが検証で落ちた」を区別する。

**判定ルール**（`verify_silver_row_counts()`、`src/orchestration/pipeline_result.py`。
JEPX/OCCTO 両オーケストレーターが呼ぶ共通実装）。次の3つを success ではなく failed とする：

1. `staged_row_count == 0` — Bronze にスコープ内の行が1行も無い。これが本節冒頭の
   静かな失敗そのもの（解釈不能な `delivery_date` は検証より前に会計年度フィルタで
   捨てられるため `dropped=0 / written=0` になる）。
2. `valid_row_count == 0` — ステージングした行が全て検証で落ちた。何も書かれないので
   対象ウィンドウには前回実行の値が残ったままになる。
3. `actual != expected` — 期待行数と実際の書き込み行数が食い違う
   （ステージングからテーブルまでの間で行が失われた）。

期待行数の取り方はデータセットごとに異なる：

- **JEPX**: 検証通過行数 = `silver.jepx_spot_price_base` の行数。base のみを見るのは、
  block も同数・area はエリア数倍という関係のうち、base だけが「1検証行=1行」で
  UNPIVOT の枚数に依存しないため（area の UNPIVOT は NULL のエリア価格を落とすので
  固定倍にならない）。
- **OCCTO**: 検証通過行数 × 48（`expected_silver_row_count` プロパティ）。
  こちらの UNPIVOT は `INCLUDE NULLS` なので、空きコマも1行になり倍率が厳密に確定する。

**「正常に0行」の切り分け**: どちらのパイプラインにも該当ケースが無いと判断した。
オーケストレーターは直前に取り込んだスコープに対して Silver を走らせるので Bronze は
必ず行を持つ。単体実行で未取り込みのスコープを指定した場合も、成功と報告されるより
失敗として気づけた方がよい。よって carve-out 用のフラグは設けていない（判断理由は
`verify_silver_row_counts()` の docstring にも記載）。

**終了コード**: `status="failed"` がログに出るだけでは終了コード0のままで、
「正常終了に見える」問題が半分残るため、`has_failed_step()` で失敗ステップを検出したら
`SystemExit(1)` とするようにした（`src/cli/commands/{jepx,occto}.py` の
オーケストレーターハンドラと、各 `pl_*.py` の `main()` の計4箇所）。あわせて
`status` の文字列リテラルを `STATUS_SUCCESS` / `STATUS_SKIPPED` / `STATUS_FAILED`
定数に置き換えた。

**実データ確認**（いずれも読み取りのみ、Silver への書き込みなし）:

- JEPX: FY1999（該当行なし）→ `staged=0 dropped=0` で failed。
  FY2024 → `staged=17,520`（365日×48コマ）、FY2026 → `staged=6,288` で success。
  書き込み行数を1行減らすと failed。
- OCCTO: 1999年範囲（該当行なし）→ failed。全期間 → `staged=421,071 dropped=9,180`、
  期待 19,770,768 行で success、1行減らすと failed。
- 期待値の式が実態と一致することを Silver の実行数と突き合わせて確認した
  （誤検知で毎回 failed になる回帰を避けるため）。OCCTO 2026-08-13 / 2026-08-12 は
  ともに期待 22,224 行に対し Silver 実測 22,224 行、JEPX は FY2024 → 17,520 行、
  FY2026 → 6,288 行で完全一致。

### 8.5 バックフィル用 CLI コマンドの追加（優先度: 中、解決済み）

今回の22年度バックフィルは使い捨てのシェルループで実施しており、
`docs/architecture/replay_strategy.md` が定める再構築手順が実行可能な形で残っていなかった。

- [x] ~~年度範囲を受け取る一次コマンドを `src/main.py` に実装する
      （例: `backfill-jepx --from-fiscal-year 2005 --to-fiscal-year 2026`）~~ →
      `backfill-jepx` を追加（`src/cli/commands/jepx.py` + `run_jepx_backfill_pipeline()`）。
      `--to-fiscal-year` の既定は `--from-fiscal-year`（OCCTO の `--to-date` と同じ規約）、
      逆順範囲は `parser.error`。

**処理フロー**: 年度ごとに raw→bronze を回し、**Silver は最後に全年度1回**。
スコープ付き Silver 実行は会計年度フィルタがキャスト後の列に掛かるため Iceberg
スキャンに押し込めず Bronze 全体を再スキャンする。22回繰り返すより、スコープ無しの
1パスで全年度を1スキャン分のコストで賄う方が安い（8.1 の実測で約12秒）。

**`--from-raw`（replay_strategy.md の再構築手順）**: 実装時に、単にスクレイプを
飛ばすだけでは**機能しない**ことが判明した。Bronze 取り込みは
`require_unprocessed=True` で呼ばれており、取り込み済みスナップショットは ingestion log で
`bronze_status='processed'` になるため、全年度が `ValueError` → skipped となって
Raw→Bronze が何もしない（`src/common/raw_ingestion_log.py:52-60`）。よって
`--from-raw` では `require_unprocessed=False` を渡す。`skip_if_exists` は既定のままなので、

- Bronze が健全 → 年度ごとに no-op、最後に Silver だけ再構築（Silver Corruption Recovery）
- Bronze を消したあと → `source_data` が無いので再 append（Bronze Corruption Recovery）

と、消したかどうかで自然に分岐する。専用フラグは不要。

**その他の設計判断**:

- 年度が1つ失敗しても範囲は継続し、`status="failed"` のステップを記録して最後に
  失敗年度一覧をログ出力、8.4 の `has_failed_step()` で `SystemExit(1)`。
  1年度で止まるより、対応が必要な年度が分かる方が replay として有用と判断。
- スクレイパーには sleep も retry も無く、範囲実行は1年度=1リクエストが連続するため、
  年度間に固定待機（`--request-delay-seconds`、既定3秒）を入れた。最終年度の後と
  `--from-raw` 時は待機しない。
- スクレイパーセッションは範囲全体で1つだけ開き、`finally` で必ず閉じる（OCCTO の
  日次ループと同じ形）。
- gold ステップは持たせない（モデルが無く、バックフィルに不要）。
- `run_jepx_orchestrated_pipeline` に埋まっていた raw / bronze のステップ本体を
  `run_source_to_raw_step()` / `run_raw_to_bronze_step()` に抽出し、日次とバックフィルで
  共有した。会計年度→対象日時の変換も `resolve_fiscal_year_start()`
  （`pipeline/jepx_common.py`）に集約し、`scrape-jepx --fiscal-year` と共用している。

**実データ確認**: `backfill-jepx --from-fiscal-year 2024 --to-fiscal-year 2026 --from-raw`
を実行。3年度とも `raw_to_bronze status=success rows=0`（＝スナップショットは解決できた
が `source_data` 既存のため append 無し）、Silver は `staged=374,400 / written=4,113,696`
（374,400 + 374,400 + 3,364,896）で success、終了コード0。実行前後で
bronze 380,256 / base 374,400 / block 374,400 / area 3,364,896 と**全テーブル行数が不変**
であることを確認した。あわせて ingestion log 上で対象3年度が `bronze_status='processed'`
であることも確認しており、`require_unprocessed=False` が無ければ全年度 skipped に
なっていた状況で正しく再解決できたことが裏付けられている。

**スコープ外**: Bronze の行を範囲削除する CLI は作っていない
（replay_strategy.md の "Remove invalid Bronze data" は手動前提）。必要になったら別タスク。

### 8.6 メタデータ列と変更検知（優先度: 低）

`add_metadata()` は実行ごとに `ingestion_time` / `execution_id` を新規採番するため、
業務値が不変でも全行が「変更あり」と判定される。区間置換に移行したことで
実害は解消しているが、将来 `upsert` 系の処理を書く場合は再燃する。

- [x] 変更検知の比較対象からメタデータ列を除外する方針を決めた → #153。監査列は比べない。
      今のコードは比べていない（`changed_rows()` は業務列だけ）。将来 upsert を使うなら同じ規則にする

---

## 9-0. JEPX 以外の Gold 層（dbt）

設計とデータごとの進み具合は [`gold-dbt.md`](../design/gold-dbt.md) を参照。

- [x] dbt プロジェクトと書き込みの仕組み、`gold.occto_area_demand_daily`
- [x] `gold.area_supply_demand_daily`、`gold.power_usage_daily`、`gold.supply_demand_actuals_daily`、
      `gold.occto_unit_generation_daily`、`gold.occto_generation_by_fuel_daily`、`gold.jma_forecast_latest_daily`、
      `gold.hjks_outage_daily`、`gold.area_market_daily`(価格・需要・再エネ・停止を日 × エリアで並べた表)
- [x] `gold.hjks_outage_daily` に、2026-12-12 より前に廃止されたユニットの停止を載せる（OCCTO の発電実績に最後に
      載った日まで。2024-03-25 より前に廃止されたユニットは、廃止日が分からないので除く。`gold-dbt.md`）
- [x] `silver.power_usage_hokuriku_*` の沖縄の値を直し、`gold.power_usage_daily` に載せる（2026-12-30）。2020-12-31 以降は
      取り直し、サイトに無い 274 日は消した（`gold-dbt.md`）
- [x] 別のエリアの需要が入ったら公開しない検査を、でんき予報・エリア需給・需給実績の Gold に足す（2026-12-30。需要の
      1 時間値が、OCCTO の自分のエリアより別のエリアに近い日があれば止まる。`gold-dbt.md`）
- [x] 残りのデータと、データをまたぐ「日 × エリア」の表（2026-12-30、上の 9 表）

---

## 9. JEPX Gold 層

設計は [`jepx-gold.md`](../design/jepx-gold.md) を参照。

### タスク

- [x] `gold.jepx_spot_price_daily` を実装する →
      完了。`src/pipeline/gold/silver_to_gold_jepx_spot_price.py` + CLI
      `ingest-jepx-silver-to-gold`。Silver の area/base を
      `(delivery_date, time_code)` で JOIN し、1日48コマを
      (受渡日 × エリア) 1行へ集約する。実測 70,102行（FY2005–FY2026）。
      **粒度の判断**: `system_price` は intensive（エリア横断で平均しても
      システム価格に戻る）なので各エリア行に非正規化した。一方 volume 系は
      extensive で全国値のため**意図的に持たせていない**（9行に複製すると
      エリア横断の SUM が9倍になる）。全国粒度の別テーブルの持ち物。
      **命名**: 計画の `gold_jepx_daily` ではなく `gold.jepx_spot_price_daily`。
      既存の `silver.jepx_spot_price_*` と `{layer}.{table}` 規約に合わせた。
      **パーティションなし**: 全期間で7万行しかなく、年単位で切ると
      1ファイル数千行の small files になるため。区間置換は全件書き直しになるが
      7万行では一瞬。
- [x] `gold_jepx_period_profile`（日内カーブ）を実装する →
      完了。`gold.jepx_spot_price_period_profile`。同じ `ingest-jepx-silver-to-gold`
      が daily と一緒に書く（Silver が base/block/area を1コマンドで書くのと同じ形）。
      **粒度**: (対象月 × エリア × 曜日区分 × コマ)。実測 **221,856行**。
      季節ではなく月を最小軸にしたのは、月→季節/年代へは畳めるが逆はできないため。
      **曜日区分**: `weekday` / `holiday`（土日＋祝日）。祝日は `jpholiday` を追加して判定。
      祝日を平日に混ぜると平日カーブが濁るため（年16〜18日 ≒ 平日の6%）。
      **レート値ではなくカウントを保存**: 月や曜日区分を跨いで畳むとき、
      保存済みの割合を単純平均すると観測数の重みが消えるため。
      `avg_price` は `sum(avg_price*observation_count)/sum(observation_count)` で畳める
      （中央値・パーセンタイルは原理的に畳めない）。
- [x] `gold_jepx_area_spread`（簡易版: システム価格乖離）を実装する →
      完了。`gold.jepx_spot_price_area_spread`。**唯一集約しないGoldテーブル**で、
      粒度は silver の area テーブルと同じ (受渡日 × コマ × エリア) = **3,364,896行**。
      置く理由: ヒートマップが必要とする粒度であり、ダッシュボードが Silver を
      直読みすると層の規律に反する。事前 JOIN 済みにすることで、336万行 × base の
      JOIN をクエリのたびに回さずに済み、分断閾値の適用箇所も1箇所に収まる。
      `year(delivery_date)` でパーティション（daily と違い行数が多いため）。
      **3テーブル相互の整合を実測で確認済み**: area_spread の行数 =
      daily の `sum(time_code_count)`、`is_split` 行数 = daily の
      `sum(split_time_code_count)` = profile の `sum(split_observation_count)`、
      daily の `avg_price` を area_spread から再計算しても不一致0。
- [x] 可視化をデプロイする（Streamlit 想定） →
      完了。`src/dashboard/`（`queries.py` / `charts.py` / `app.py` / `theme.py`）と
      `.streamlit/config.toml`。起動は `PYTHONPATH=src uv run streamlit run src/dashboard/app.py`。
      （当初は `docker compose up dashboard` と Dockerfile の `dashboard` ステージだったが、2026-11-03 に Docker ごと撤去済み。）
      3タブ: 価格ヒートマップ（`_area_spread`）/ 市場分断（`_daily`）/
      日内カーブ（`_period_profile`）。**gold のみを参照**。
      **配色は検証済み**: カテゴリ3色が色覚多様性・通常視の分離フロアを通過
      （検証スクリプト実測、最悪ペア CVD ΔE 9.2 / 通常視 24.0）。3色が上限で、
      4本目は「新しい色を作る」のではなく選択を制限する。1色がコントラスト3:1未満
      だったため、全系列に直接ラベル＋全チャートに表テーブルを付けて救済。
      **色は順位ではなく実体に従う**（`assign_series_slots`）。年度を1つ外しても
      残りの線の色が変わらない。実装当初は選択順で色を割り当てており、
      アンチパターンを踏んでいたのを修正した。
- [x] ダッシュボードに、JEPX 以外の gold のページを足す(2026-12-30)
      「需給と停止」: 価格と需給 / 停止出力 / 電源構成 / 需要予想の誤差 の 4 タブ。
      設計: `docs/design/dashboard-power-system.md`。
- [x] ダッシュボードに「蓄電池の収入」のタブを足す(2026-12-30)
      エリアと年度ごとに、上限と、単純な 2 つの方法での収入。設計: `docs/design/dashboard-battery-tab.md`。
- [x] `gold_jepx_monthly` / `gold_jepx_price_events` を実装する → #150
      完了。`gold.jepx_spot_price_monthly`(月 × エリア。Silver から直接集計、前年同月比は保存しない)と
      `gold.jepx_spot_price_events`(連続したスパイク / 下限張り付きのコマの塊。受渡日で区切る)。
      同じ `ingest-jepx-silver-to-gold` が 5 テーブルを書く。`check-jepx-gold` に、monthly と events が
      daily と合う整合チェックを足した。設計: `docs/design/jepx-gold-monthly-events.md`。
      ダッシュボードでは「月次推移」「価格イベント」の 2 タブで使う(2026-12-12、#150)。
- [x] Gold のデータ品質モニタリング（Silver に quarantine が無いため唯一の検知経路） →
      完了（一部繰り延べ）。`src/pipeline/gold/quality_jepx_spot_price.py` + CLI
      `check-jepx-gold`（読み取り専用、fail があれば exit 1、warn は exit 0）。
      チェック: 空テーブル / 48コマ完全性 / 3テーブル整合（行数・分断数）/
      既知停止以外のエリア日欠損 / 鮮度（既定3日）/ 日次平均価格の急変（warn）。
      **未実装**: `raw_ingestion_log` と Gold の突合、
      orchestrator への配線（gold ステップの扱いが下の項目で未決のため一緒に決める）。
      **初回実測（dev, 2026-11-19）**: 整合性は全 pass、鮮度は fail
      （gold の最新受渡日 2026-11-02 = 17日遅れ。`run-jepx-orchestrator` の gold
      ステップが skipped のため、Gold は手動実行でしか更新されない）。
- `common/silver_write.py` の命名を層非依存に変えた（`common/iceberg_window_write.py`、`write_window_replace()`。Gold が複数テーブルを書くため） → #151
- `run-jepx-orchestrator` の gold ステップをどうするか決める → #148
      `--run-gold-step` を Python の Gold 実装の呼び出しに差し替えた(設計:
      `docs/design/jepx-orchestrator-gold-step.md`)。dbt を呼ぶ経路と `--gold-select` などは削除。
- [x] JEPX の定期実行 → 完了。`.github/workflows/jepx-pipeline.yml` が 13:20 / 21:20 JST に
      `restore-catalog` → `run-jepx-orchestrator` → `ingest-jepx-silver-to-gold` →
      `check-jepx-gold` → `backup-catalog` を回す（設計: `docs/design/jepx-scheduled-pipeline.md`、
      2026-12-16 時点で直近の実行は成功）。背景: 2026-11-01 から 11-19 まで取り込みが止まっていた
      （`check-jepx-gold` の鮮度チェックで発覚）。JEPX の公開時刻は未確認のため、1日2回のまま運用している。
      WSL での手動実行は 13:20 / 21:20 JST の前後30分を避ける。

- [x] 発電所の停止と価格の関係を調べる(段階5、2026-12-30)
      停止を足しても、価格の説明は良くなるとは言えなかった。設計: `docs/design/jepx-outage-effect.md`、結果: `docs/analysis/jepx/README.md`。
- [x] 価格予測を、エリア価格と予測の幅（P10〜P90）に広げて評価する(段階6、2026-12-30)
      9 エリアとも決めた条件を満たした。幅は、直近の外れ方で直したものを採用。設計: `docs/design/jepx-forecast-area-bands.md`、
      結果: `docs/analysis/jepx/README.md`。
- [x] 蓄電池を置いたらいくら稼げたかを計算し、予測の価値を円で見る(段階7、2026-12-30)
      予測が全部の相手に両年度で勝ったのは 9 エリア中 5。直近 7 日の平均でも、かなりの部分を稼げる。
      設計: `docs/design/jepx-battery-value.md`、結果: `docs/analysis/jepx/README.md`。
- [x] LightGBM、LASSO、Prophet などの予測モデルを比べて、混ぜる(段階8、2026-12-30)
      5 つの単純平均は FY2025 で勝ち FY2026 で負けたので、決めた条件どおり不採用。前の年度で学習した重みは両年度で一番良かったが、結果を見た後の
      発見なので、下の答え合わせで決める。設計: `docs/design/jepx-model-ensemble.md`、結果: `docs/analysis/jepx/README.md`。
- [x] 欧米 5 市場の公開データで、段階8 の手法を試す(段階9、2027-01-02)
      単純な方法には 5 市場すべてで勝ち、論文の LEAR には 5 市場とも負けた(誤差が 3〜5% 大きい)。「学習した重み」は、単純平均と今のモデルに 5 市場とも勝った。
      設計: `docs/design/epf-benchmark.md`、結果: `docs/analysis/epf/README.md`。
- [x] 短い期間で学習した LASSO を、JEPX の混ぜる候補に足して試す(段階10、2027-01-02)
      両年度で誤差は減ったが、偶然の範囲。効いたのは短い期間より、罰則を 1 日先だけで選ぶことと、毎日の学習だった(後から分けて調べた)。採用はしていない。
      設計: `docs/design/jepx-short-windows.md`、結果: `docs/analysis/jepx/README.md`。
- [ ] 2027-04-01 以降に、2026-12-06〜2027-03-31 の受渡分で予測の答え合わせを一度だけ行う(今のモデルと「学習した重み」)
      乗り換える条件と手順は `docs/design/jepx-model-ensemble.md` の「3 月末の答え合わせ」。期間を分けて判定するコード(`judge-models`)は、
      作り物のデータでテストして入れた(2027-01-02)。**それまで、この期間の予測の誤差を計算しない。**
- [ ] 上の答え合わせの後に、毎日学習する LASSO(`lasso_3y`)を、同じ期間で一度だけ判定する(段階10 の続き)
      条件と手順は `docs/design/jepx-daily-lasso-check.md`。判定のコード(`judge-windows`)は入れた(2027-01-03)。上の答え合わせの相手と条件は変えない。
- [ ] 予測を実運用の形にする（今は `docs/analysis/jepx/` の段階4b と段階6 が手元の評価で、定期実行はしていない。
      設計: `docs/design/jepx-forecast-daily.md`。2026-12-30 に方針、2027-01-03 に段階 1 の計画を決めた。
      段階 1 は、天気の履歴の取り込みと予測を入れた（2027-01-03。手動の実行だけ）。毎日動かすかは未定。
      実績との突き合わせは、2027-04-01 の答え合わせが済むまで作らない）。計画していた内容:
      本命は翌日(D+1)。前日同コマ・前週同曜日同コマ・直近 7 日の同コマ平均をベースラインにし、
      これに勝てないモデルは採らない。分割は時系列順で、予測時点に無い情報は使わない。通常時とスパイク時の
      誤差は分けて評価する。0.01 円に張り付くコマ(九州で多い)は、分類と回帰を分けることを検討する。
      2 週間先は点予測にせず分布(P10 / P50 / P90)にする(使える気象予報が無いため)。予測は上書きせず
      追記し、後から実績と突き合わせる
- [x] CLI を引数なしで実行すると `bootstrap-storage`（バケットを作る）が走っていた。usage を表示して
      終了コード 2 にした（2026-12-30。引数なしで呼ぶ workflow やスクリプトは無いことを確かめた）

### 実装時に判明した事実

**JEPX は2回エリア取引を停止している。** 全年度ビルドが 7,800日 × 9エリア = 70,200 ではなく
**70,102行**になるのはこのため（パイプラインの欠損ではない）:

| エリア | 期間 | 日数 | 事象 |
|---|---|---:|---|
| 東京 | 2011-03-15 〜 2011-05-31 | 78 | 東日本大震災（2011-03-11）後の取引停止 |
| 北海道 | 2018-09-07 〜 2018-09-26 | 20 | 北海道胆振東部地震（2018-09-06）のブラックアウト後 |

該当エリア日は Silver に行が無いため集約対象にならない。
なお `time_code_count` は全70,102行で48であり、コマ単位の欠損はゼロ。
`period_profile` 側にも同じ影響が出ており、257ヶ月 × 9エリア × 2区分 × 48コマ = 222,048 に対し
**221,856行**。差の192行は東京の2011年4月・5月（丸2ヶ月停止）× 2区分 × 48コマ。
`sum(observation_count)` は 3,364,896 で `silver.jepx_spot_price_area` の行数と完全一致しており、
全行が過不足なく1回ずつ集計されていることを確認済み。

**市場分断率の定義を1ティック境界に確定した。** 探索時は `> 0.01` で測っていたが、
きっかり0.01円差の分断を取りこぼすため実装は `>= 0.01`。
これにより実測値が 2007年 17.3%→17.7%、2026年 92.1%→92.8% とわずかに上がる。

---
