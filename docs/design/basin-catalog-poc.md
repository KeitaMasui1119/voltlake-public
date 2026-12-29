# Basin Catalog 1テーブル検証(手順2:検証用コード)

Status: approved(2026-12-21。計画「Basin Catalog 1テーブル検証計画」の手順2として承認)

関連: `docs/architecture/infrastructures.md`(「SQLite から共有カタログへ」、#159)、`.github/workflows/CLAUDE.md`(カタログの restore / backup)。

## 背景

カタログは PyIceberg の SQL カタログ(SQLite ファイル)で、書く場所ごとに別のコピーがある(手元 WSL、各 Actions 実行、R2 の `latest.db`)。
2026-12-19〜12-21 のずれ 3 回は、どれも北海道 power_usage の手元バックフィルと Actions の定期実行が同じテーブルを書いたことから起きた。
カタログを Cloudflare の Basin Catalog(Iceberg REST)に一本化すれば、コピーそのものがなくなる。
それを、本番から切り離した専用バケット `voltlake-basin-poc` の 1 テーブル(`bronze.power_usage_hokkaido_daily_summary`)で確かめる。

このドキュメントは、検証に使うコードとその実行手順、結果の記入欄を持つ。本番カタログ `dlh_dev`(`jp-power-grid-dev`)の動きは変えない。

## 決定

### カタログ設定

- `.pyiceberg.yaml` に `dlh_basin_poc` を足す。`type: rest`、`bucket: voltlake-basin-poc`。
  `uri` / `warehouse` / `token` は機械ごとに違い、token は秘密なので、YAML には値ではなく環境変数の名前を書く(`uri_env` / `warehouse_env` / `token_env`)。
- `build_catalog_properties()` は REST カタログに SQLite の uri を付けない。上の 3 つを環境変数から入れ、空なら変数名を挙げて止まる。
- バケットは、`bucket` キーがあればそれ、なければ今までどおり warehouse の `s3://<bucket>` から出す。Basin の warehouse は s3:// ではなく名前なので。
- `configured_warehouse_buckets()`(`bootstrap-storage` の既定対象)は SQL カタログだけを返す。検証バケットは Keita が wrangler で作る。
- `dispatch()` の後のカタログ自動バックアップは、REST カタログでは何もしない。SQLite ファイルがないので、`sqlite3.connect` が空の DB を作って `latest.db` として上げてしまうため。

### 資格情報

boto3・PyIceberg の `s3.*`・DuckDB は、どれも `AWS_*` を読む。手元 `.env` の `AWS_*` は `jp-power-grid-dev` に限ったトークンなので、検証バケットには使えない。

- 検証バケット専用の S3 API トークン(Object Read & Write、`voltlake-basin-poc` に限定)を `BASIN_POC_S3_ACCESS_KEY_ID` / `BASIN_POC_S3_SECRET_ACCESS_KEY` に置く。
- `tools/basin_poc.py` は起動時に、この 2 つで `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` を上書きする。上書き前の値は `copy-raw` の読み取り側だけが使う。
- `src/main.py` から検証カタログに書くときは、同じ上書きをコマンドの前に付ける(下の「実行手順」)。
- ワークフロー `basin-poc.yml` には `DEV_R2_*` を渡さない。本番バケットへの資格情報を持たないので、本番に書けない。
  GitHub に登録するシークレットは `BASIN_POC_URI` / `BASIN_POC_WAREHOUSE` / `BASIN_POC_TOKEN` / `BASIN_POC_S3_ACCESS_KEY_ID` / `BASIN_POC_S3_SECRET_ACCESS_KEY` と、S3 エンドポイントの `BASIN_POC_S3_ENDPOINT_URL`(`DEV_R2_ENDPOINT_URL` と同じ値)の 6 つ。

### 検証スクリプト `tools/basin_poc.py`

書き込むサブコマンドは、対象が REST カタログで、そのバケットが `voltlake-basin-poc` のときだけ動く。

| サブコマンド | すること | 計画の手順 |
| --- | --- | --- |
| `copy-raw --from-date --to-date` | `dlh_dev` のバケットの `raw/power_usage/hokkaido/target_date=…` を dev の資格情報で読み、検証バケットへ同じキーで書く | 3 |
| `ingest --from-date --to-date` | 検証バケットの raw を日ごとに列挙し、`run_raw_to_bronze_power_usage()` で取り込む。ingestion log は読まず書かない。1 ファイルごとの秒数を出す | 4, 5 |
| `append-concurrent --writer --count --retries` | `bronze.basin_poc_concurrency` に 1 行ずつ append。競合(`CommitFailedException`)では読み直して最大 `--retries` 回やり直す。件数・例外の型・最終行数を出す | 7 |
| `register-test` | 一時 SQLite カタログで検証バケットに小テーブルを作り、その metadata.json を Basin に `register_table` して行数を比べる | 8 |
| `compare-reads --table` | PyIceberg の scan、DuckDB の ATTACH(REST)、`iceberg_scan` のパス直読みで行数を比べ、metadata の場所を出す | 9 |
| `snapshots --table` | スナップショット数と最新時刻を出す | 6, 10 |

同時コミットは、計画では daily_summary に書くことになっていたが、専用の小テーブル `bronze.basin_poc_concurrency` に書く。
daily_summary にダミー行が 40 行入ると、確認項目 1 の「30 日分の行がそろう」が行数で判断できなくなるため。コミットの競合の仕方はテーブルによらない。

### ワークフロー `basin-poc.yml`

`workflow_dispatch` のみ。失敗通知(`notify-failure.yml`)の対象にも加える。`concurrency: basin-poc` で、`dlh-dev-catalog` には入れない(本番の定期実行と並べて動かしても干渉しないことも見るため)。restore-catalog / backup-catalog はしない。

## 実行手順

前提: 計画の「Keitaが手でやること」と、上の検証バケット用 S3 トークン。手元 `.env` に次の 5 つ。

```
BASIN_POC_URI=...
BASIN_POC_WAREHOUSE=...
BASIN_POC_TOKEN=...
BASIN_POC_S3_ACCESS_KEY_ID=...
BASIN_POC_S3_SECRET_ACCESS_KEY=...
```

```bash
# 手順3: 元データのコピー(本番側は読むだけ)
PYTHONPATH=src uv run --env-file .env python tools/basin_poc.py copy-raw --from-date 2026-11-01 --to-date 2026-11-30
# 手順4: 手元から 11/1〜11/15
PYTHONPATH=src uv run --env-file .env python tools/basin_poc.py ingest --from-date 2026-11-01 --to-date 2026-11-15
# 手順5: Actions で basin-poc.yml を action=ingest、11/16〜11/30 で実行
# 手順6: 突き合わせ
PYTHONPATH=src uv run --env-file .env python tools/basin_poc.py compare-reads --table bronze.power_usage_hokkaido_daily_summary
PYTHONPATH=src uv run --env-file .env python tools/basin_poc.py snapshots --table bronze.power_usage_hokkaido_daily_summary
# 手順7: 手元と Actions(action=append-concurrent)を同時に
PYTHONPATH=src uv run --env-file .env python tools/basin_poc.py append-concurrent --writer local --count 20 --retries 0
# 手順8
PYTHONPATH=src uv run --env-file .env python tools/basin_poc.py register-test
```

同じ CLI(`src/main.py`)で書くことも確かめるなら、資格情報を上書きしてから実行する。

```bash
set -a && . ./.env && set +a && AWS_ACCESS_KEY_ID=$BASIN_POC_S3_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY=$BASIN_POC_S3_SECRET_ACCESS_KEY VOLTLAKE_CATALOG=dlh_basin_poc uv run python src/main.py ingest-power-usage-hokkaido-raw-to-bronze --object-key <key> --target-date 2026-11-01
```

## 結果(2026-12-21〜22 実施。7 は 12/25、4 は 12/30 に確認)

| # | 確認項目 | 結果 | メモ |
| --- | --- | --- | --- |
| 1 | 手元と Actions の両方から書ける | 合格 | 手元が 11/1〜15、Actions が 11/16〜30。restore / backup なしで互いの書き込みが見え、daily_summary は 30 行・30 スナップショット |
| 2 | 同時コミット | 再試行込みで合格 | 外側の再試行なしでは Actions 側に `CommitFailedException` が 2 回出て、その 2 行が入らなかった(20 + 18 = 38)。PyIceberg 0.12 にも内部の再試行(`commit.retry.num-retries`、既定 4 回、100 ms から倍々に待つ)はあり、ログには 4 回とも出ている。しかし Basin のコミットは 1 回に数秒かかるので、その 4 回を使い切ってから失敗した(2026-12-22 に Actions のログで確認。当初「自動では再試行しない」と書いたのは誤り)。読み直して最大 5 回の再試行を入れると、競合 2 回を吸収して 40/40(78 行)。壊れた metadata はなし(3 経路とも 78 行) |
| 3 | DuckDB ATTACH の行数一致 | 合格 | 3 テーブルとも PyIceberg・ATTACH・パス直読みで一致(30 / 30 / 29) |
| 4 | 費用(1 週間のカタログ操作) | 合格(12/30) | 12/21〜12/28(UTC)のカタログ操作は 3,598 回、圧縮で読んだ量は約 11.3 MB で、どちらも無料枠内。12/25 の追加試験の操作も入っている。指標からの判断で、請求額は見ていない。詳しくは下の「費用の結果」 |
| 5 | register_table | 不合格 | `InvalidLocation`: metadata が `s3://<bucket>/__r2_data_catalog` の外にあると登録できない。本番の 88 テーブルはそのままでは登録できず、本移行は書き直す方式になる |
| 6 | パス直読み | 合格 | `iceberg_scan` に PyIceberg の `table.location()` を渡し、版の推測(`unsafe_enable_version_guessing`)で gzip の metadata も読めた |
| 7 | サービス側の保守 | 合格(12/25) | 圧縮は 12/22 に、期限切れは 12/25 13:25 に動き、daily_summary のスナップショットは 32 個から設定どおりの 5 個に減った。12/22 に wrangler で入れた daily_summary の期限切れ(2 日・5 件)は効いておらず、12/25 に API で入れ直した。表単位の期限切れはカタログ全体を先に有効にしないと 40013 で拒否される。詳しくは下の「自動保守の結果」 |

1 コミットの秒数(取り込み 1 日 = 3 コミット): 手元 約 4 秒(1 日 11〜14 秒、1 回だけ 35 秒) / Actions 約 6 秒(1 日 17〜21 秒)。同時 append の平均は手元 3.9〜4.4 秒、Actions 9.3〜11.5 秒(競合の再試行込み)。SQLite のときの値は測っていない。

### 検証で分かったこと

- **ファイルの置き場所:** Basin はテーブルを `s3://<bucket>/__r2_data_catalog/<UUID>/<UUID>/` の下に置き、名前(`bronze/<table>`)のパスは使わない。`common/iceberg/catalog.table_location()` の「バケット/名前空間/テーブル」から場所を組み立てる読み方は、本移行では使えない。場所はカタログから取る必要がある。
- **metadata の名前:** `00030-<UUID>.gz.metadata.json`(gzip)。
- **3 テーブルへの書き込みは非原子的:** 11/11 は daily_summary と hourly を書いたところで手元のネットワークが切れ、interval5 の 11/11 だけが欠けた(interval5 は 29 行)。再実行は daily_summary を見て「取り込み済み」と判断するので、欠けは埋まらない。本番の SQLite でも同じ作り。
- **手元のネットワーク:** 取り込み中に接続・DNS のタイムアウトが 2 回出た(3 秒で打ち切り)。どちらも再実行で続けられた。
- **GitHub シークレット:** 最初の Actions 実行は、`BASIN_POC_URI` に S3 の URL が入っていて `Missing x-amz-content-sha256` で失敗した。`.env` の値で登録し直して解決。
- **検証バケットに残したもの:** register_table を試したテーブルのファイルが `s3://voltlake-basin-poc/register_test/` に残っている。12/25 の追加試験の表(名前空間 `dbt_poc` の 37 表と `bronze.basin_poc_partition_delete`)も残した。daily_summary には、期限切れを確かめるために書いた 1 行(`source_data` が `maintenance-check-2026-12-25`)があり、いまは 31 行。片付けのときにバケットごと消える。

## 追加試験(2026-12-25):DuckDB と dbt からの書き込み

DuckDB は SQLite のカタログには書けないが、Basin(REST)には書ける。そこで、silver と gold の書き込みを DuckDB や dbt に替えられるかを検証バケットで試した。本番は JEPX の silver と gold を読んだだけで、書いていない。スクリプトと出力は手元にだけあり、リポジトリには入れていない。

### DuckDB での更新・削除

`provision_table()` で作った year 分割の表を、DuckDB 2.0.1 から直接更新した。

- UPDATE も DELETE も、年をまたぐ DELETE も成功し、対象外の行は変わらなかった。
- DELETE と INSERT を 1 つのトランザクションにまとめると、コミットは 1 回になる。INSERT が失敗したときも、別の書き手と競合したとき(別の日と同じ日で 1 回ずつ)も、DuckDB の変更は何も入らず、行の消失も重複もなかった。
- DuckDB の削除は、データファイルを書き直さず、位置削除(position delete)のファイルを足す。PyIceberg はこれを正しく読み、その後に PyIceberg で区間を置き換えても、消した行は戻らなかった。
- **INSERT が失敗した後の `COMMIT` はエラーを返さない。** 何も書かれていないのに成功に見えるので、INSERT の例外を必ず拾う。

### dbt-oss と dbt v1 の違い

year 分割の表(4 日分、192 行)で、年をまたぐ 2 日分を置き換えた。どちらも `incremental` モデルの標準の `delete+insert` を使った。

| | dbt v1(`dbt-core` 1.12.8、`dbt-duckdb` 1.11.1) | `dbt-oss` 2.0.15 |
| --- | --- | --- |
| 使う DuckDB | `uv.lock` の 2.0.1 | 初回の実行時に自分でダウンロードする 1.5.4。`uv.lock` にも `nox -s audit` にも入らない |
| 置き換えのコミット | 1 回 | **2 回**(DELETE と INSERT が別) |
| INSERT が失敗 | 元のまま | **2 日分が空になる** |
| 別の書き手と競合 | 2 回とも元のまま | **3 回とも 2 日分が空になる** |
| `--full-refresh` | エラーで止まり、表は元のまま | 成功するが、分割・必須列・履歴が消える |

- `dbt-oss` で空になった日は、入力を直して再実行すれば戻る。ただし、その間に読んだ gold には欠けた値が入る。
- `dbt-oss` でも、`begin; delete …; insert …; commit;` を 1 つの文字列で送る自作マクロなら、コミットは 1 回になり、失敗でも競合でも元のままだった。`begin` / `commit` を hook に書く方法では 1 回にならない。
- 競合は、相手が別の年の行を書いていても起きる。どちらの dbt も自動では再試行せず、実行は失敗で終わる。

dbt v1 では、さらに次のことを確かめた。

- **実データ:** JEPX の silver 2 表を検証バケットに写し、今の SQL をモデルにして gold 2 表を作った。`jepx_spot_price_daily`(71,344 行)も `jepx_spot_price_area_spread`(3,424,512 行)も、監査列を除く全列で本番と一致した。全期間を作った後と、2026 年度だけを置き換えた後の両方で比べた。SQL は同じなので、これは読み書きと型の確認で、集計式の検算ではない。
- **所要時間:** 1 年度分(116,208 行)の置き換えを手元で 3 回測り、今の方式が 8.6〜11.2 秒、dbt が 10.7〜11.2 秒だった。
- **同じ日を PyIceberg と同時に置き換え(3 回):** 必ずどちらか一方が拒否され、行は混ざらず、重複もなかった。dbt が負けた 1 回は `dbt retry` で成功した。
- **`table` モデルは使えない。** 新規作成も作り直しもエラーになる。REST カタログは、表の更新と改名を 1 つのトランザクションに混ぜられないからだ。`incremental` モデルなら新しい表を作れるが、分割と必須列が付かない。
- **結果が 0 件の日:** 標準の `delete+insert` では古い行が残る。
- **データテストは書き込みの後に動く。** 失敗すると後続のモデルは止まるが、不正な行はもう表に入っている。
- **モデルに列を足したとき:** `on_schema_change` が既定の `ignore` だと、新しい列は警告なしに捨てられる。

以上から、dbt v1 のモデルは次の形にする。表は `provision_table()` で先に作る。

```jinja
{{ config(
    materialized='incremental',
    incremental_strategy='append',
    pre_hook="{% if is_incremental() %}delete from {{ this }}
              where delivery_date between date '{{ var('from') }}' and date '{{ var('to') }}'{% endif %}",
    on_schema_change='fail',
    full_refresh=false
) }}
```

pre-hook の DELETE とモデルの INSERT は 1 回のコミットになり、結果が 0 件の期間も正しく空になる。初回、再実行、列の追加(エラーで止まる)、結果 0 件、`--full-refresh`(普通の増分更新になる)、競合と `dbt retry` を試し、どれも期待どおりだった。取得の失敗で入力が空のときも消えるので、上流の成功を確かめてから動かす。

### 自動保守の結果(確認項目 7、2026-12-25 13:30 JST 時点)

**圧縮は動いた。**

- カタログ全体で有効になっていて(目標 128 MB)、daily_summary だけ目標を 64 MB にしている。試験中に書いた表では、書き込みの約 1 時間後にまとまった。
- まとまったのは、1 つのパーティションに 6 個以上のファイルがあるところだけだった。4 個以下のパーティションは、8 時間以上たってもそのまま(5 個の例はない)。表全体で 25 ファイルあっても、1 パーティション 4 個までなら動かなかった。
- 前後を比べた 4 表は、全行が一致し、PyIceberg と DuckDB の結果も同じだった。このうち 2 表では、DuckDB が書いた位置削除も反映され、0 件になった。
- まとまらなかったパーティションでは、位置削除も残る。

**スナップショットの期限切れも、正しく設定すれば動いた。** daily_summary で次の順に確かめた。

| 時刻(12/25) | したこと・起きたこと | スナップショット |
| --- | --- | --- |
| 10:45 | API で 2 日・5 件に設定 | 31 |
| 11:25 | 保守の予定時刻。動かず、次の予定が 13:25 に延びた | 31 |
| 11:27 | 1 行を追記 | 32 |
| 13:25 | 保守が動き、27 個が消えた | 5 |

消えた後も、元の 30 行は全列が前と一致し、DuckDB の行数も PyIceberg と同じだった。

- **wrangler の表単位の設定は効かない。** `basin catalog snapshot-expiration enable <bucket> <namespace> <table>` は、期間と件数を `older_than_days` / `retain_last` という名前で送る。API が読むのは `max_snapshot_age` / `min_snapshots_to_keep` で、違う名前は黙って捨てる。wrangler は成功と表示するが、実際に効いているのはカタログ全体の 30 日・100 件のままだった。12/22 に使った 4.176.1 も、12/25 時点で最新の 4.177.0 も同じ。カタログ全体の設定は正しい名前で送る。
- **表単位の期限切れは API で設定し、読み返して確かめる。** Cloudflare API の `POST /accounts/<account>/r2-catalog/<bucket>/namespaces/<namespace>/tables/<table>/maintenance-configs` に `{"snapshot_expiration": {"state": "enabled", "max_snapshot_age": "2d", "min_snapshots_to_keep": 5}}` を送る。同じ URL の GET で設定を、`…/maintenance-runs` の GET で実行履歴を読める。
- **新しい書き込みのない表では、保守が動かないことがある。** 12/25 の daily_summary では、予定時刻が来ても実行されず、次の予定が 1〜2 時間先に延びる。daily_summary には消せるスナップショットが 26 個あったのに、書き込むまで動かなかった。Cloudflare の文書には書かれていない動きで、期限切れで確かめたのはこの 1 表だけ。毎日書く表なら支障はない見込み。一方、12/26〜12/28 の指標では、書き込みのない `dbt_poc.prov_refresh` で保守が毎時動いていた(消したものも、まとめたものもない)。表によって違う理由は分かっていない。
- **古いデータファイルが消えるかは、まだ分からない。** 残った 5 個のスナップショットが、圧縮前のファイルも含めて 32 個すべてを参照しているので、消してよいファイルがなかった。マニフェストリストは 5 個に減ったが、metadata.json は 34 個すべて残っている。

### 費用の結果(確認項目 4、2026-12-30 時点)

| 項目 | 12/21〜12/28(UTC)の使用量 | 無料枠(月) | 超過分の単価 |
| --- | --- | --- | --- |
| カタログ操作 | 3,598 回 | 100 万回 | 100 万回あたり 9 ドル |
| 圧縮で読んだ量 | 約 11.3 MB(書き出しは約 0.7 MB) | 10 GB | 1 GB あたり 0.005 ドル |
| 圧縮したファイル | 227 個 | 100 万個 | 100 万個あたり 2 ドル |

スナップショットの期限切れは無料。料金は 2026-12-30 に Cloudflare の Basin Catalog の料金ページで確かめた。

- **本移行の後も、カタログ操作は無料枠に収まる見込み。** 書き込みのない `dbt_poc.prov_refresh` では、毎時の保守だけで 1 時間に 6 回の操作が記録された。本番の 88 表すべてで同じことが起きても、月に約 38 万回。各パイプラインの操作はこれに加わる(まだ測っていない)。
- **見方:** 使用量を出す wrangler のコマンドはない。GraphQL Analytics API の `r2CatalogDataOperationsAdaptiveGroups`(操作)と `r2CatalogTableMaintenanceAdaptiveGroups`(保守)を読む。`wrangler login` 済みなら、`wrangler auth token` のトークンで読める。

### 決定(2026-12-25 Keita)

- **silver は今の方式のままにする。** DuckDB で変換し、PyIceberg でコミットする。1 回のコミットでの区間の置き換え、書き込み前のキー重複の検査、競合したときの再試行、実行ログがすでにそろっていて、dbt に移す理由が弱い。
- **dbt は、Basin への本移行の後に、gold の新しい 1 表で試す。** 使うのは、リポジトリに固定済みの dbt v1。`dbt-oss` は見送る。移行と同時にしないのは、差が出たときに原因を切り分けられないからだ。gold 全体に広げるかは、その 1 表の結果で決める。(2026-12-30 に変更: dbt には Iceberg を書かせず、移行の前に JEPX 以外の gold を dbt で作る。`gold-dbt.md`)

### まだ確かめていないこと

- 期限切れで参照されなくなったデータファイルを、Basin が消すかどうか。文書には消すとある。消えなくても、今の `find_orphan_data_files()` を残せば片付けられる(`basin-catalog-migration.md` の P6)。
- 請求画面での実際の金額。費用は指標と料金表から判断した。
- GitHub Actions からの dbt の実行と、手元との同時書き込み。12/25 の競合は、すべて手元の中で起こした。
- コミットの応答が途切れたときの復旧。
- 競合のエラーが勧める `write.delete.isolation-level=snapshot`。同じ日への追記と重なったときに行が重複しないかを確かめていないので、設定しない。
- dbt v2 のもう 1 つの配布版(プロプライエタリの `dbt`)。試したのは `dbt-oss` だけ。

## レビュー指摘

### 第1回 (2026-12-21) — Codex: approved / Status: approved
ゲート: uv run nox 全成功(lint / format_check / typecheck / test 1635 passed / worker / audit)

指摘なし(blocking・advisory とも 0 件)。専用テーブルへの変更は妥当と判断された。

未検証: 実際の Basin に対する動作すべて(認証と書き込み、同時コミットの再試行あり / なし、取り込み結果と行数、DuckDB の読み取り経路、register_table、スナップショットとサービス側の保守、本番ワークフローとの並走)。手順1の手作業の後、手順3以降で確かめて「結果」の表に書く。
