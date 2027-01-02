# Basin Catalog への本移行(移行スクリプトと切り替え手順)

Status: draft(**2026-12-30 に Keita が go と判定**。手順 0 は合格。R1 は実装済み(2026-12-28 にマージ、PR #57)。P1、P2a、P2b、P3 は approved、2026-12-22 第1〜5回レビュー。P4 は approved(第6〜7回)、実装済み・未実行。P6 は前半だけ approved(第8回)。P5 は approved(第9回)、PR #73 の下書きのまま(2026-12-30。マージが切り替えそのものなので、本移行までマージしない)。予行は合格(12/30)。**1 回目の切り替え(2027-01-01)は、最初のコピーが失敗したので延期した**(下の「1 回目の切り替え」)。同じ夜に直し、全テーブルの試しコピーは成功した。それ以外は 2026-12-22 時点で設計のみ。go の条件だった確認項目 4(費用、12/30)と 7(サービス側の保守、12/25)は、どちらも合格)

関連: `docs/design/basin-catalog-poc.md`(検証の設計と結果)、`docs/design/iceberg-maintenance.md`、`.github/workflows/CLAUDE.md`(カタログの restore / backup)。

## 背景

検証(`basin-catalog-poc.md`)で次のことが分かった。

- 手元と Actions のどちらから書いても、カタログは 1 つのまま。ずれは出ない(確認 1、6)。
- 同時コミットは競合する。PyIceberg 0.12 にも内部の再試行(既定 4 回、100 ms〜800 ms 待つ)はあるが、Basin のコミットは数秒かかるので使い切って失敗する。そのため呼び出し側でも再試行が要る(確認 2)。
- **既存テーブルは `register_table` できない(確認 5)。** Basin は `s3://<bucket>/__r2_data_catalog/` の外にある metadata を `InvalidLocation` で拒否する。Cloudflare の文書にも、`create_table` で場所を指定する方法はない。そのため移行はテーブルの**書き直し**になる。
- Basin はテーブルを `__r2_data_catalog/<UUID>/<UUID>/` に置く。`bronze/<table>` のような名前のパスは使わない。

本番カタログ `dlh_dev` の中身(2026-12-22 時点)は次のとおり。

- テーブルは 88 個:bronze 38、silver 44、gold 5、`metadata.pipeline_run_log` 1。
- `bronze/` `silver/` `gold/` `metadata/pipeline_run_log/` の合計は、データファイル約 1.1 GB、metadata 約 2.3 GB。期限切れ前の古いファイルも含む。
- 一番大きいのは `bronze.power_usage_hokkaido_interval5` で、データファイルは 393 MB、1,320 個。次が `gold.jepx_spot_price_area_spread` の 202 MB。

## 決定

### 移行先

- **Data Catalog は `jp-power-grid-dev` 自体で有効にする**(2026-12-22 Keita が決定)。
  - raw、`metadata/raw_ingestion_log.parquet`、今の R2 キー(`.env` の `AWS_*` と GitHub の `DEV_R2_*`)はそのまま使える。
  - 移行前のテーブルファイル(`bronze/` など)も同じバケットに残るので、それがロールバック先になる。
- 文書から読み取れなかった点が 1 つある:データの入ったバケットで有効にしたとき、既存オブジェクトや S3 トークンがどうなるか。文書には「既存のバケット名を入れてよい」とだけある。そこで `jp-power-grid-dev` で有効にする前に、`jp-power-grid-r2-poc`(週次の結合テスト用。パイプラインのデータはない)で試す(手順 0)。
- カタログ設定の名前は `dlh_basin`(`type: rest`、`bucket: jp-power-grid-dev`)。`dlh_dev`(SQL)は、ロールバック期間が終わるまで消さない。切り替えは `VOLTLAKE_CATALOG` と既定のカタログ名で行う。
- **切り替えた後も、名前は `dlh_basin` のまま使う**(2026-12-22 Keita が決定)。30 日のロールバック期間が過ぎたら `dlh_dev` を消し、`dlh_basin` を `dlh_dev` に改名することはしない。改名すると、`tests/test_no_hardcoded_environment_names.py` が数えている `src/` の literal をすべて数え直すことになり、ワークフローも書き換えになるからだ。`dlh_dev` の literal は、既定の切り替えと後片付けで `dlh_basin` に置き換えるか、消す。

### 移行の全体の順序

移行スクリプトは、全体の一部にすぎない。今のコードは Basin ではそのまま動かないので、先に次の準備 PR を入れる。どれも SQL カタログでの動きは変えないので、go 判定の後すぐに 1 本ずつマージできる。

| 順 | 内容 | 理由 |
| --- | --- | --- |
| P1 | テーブルの場所をカタログから取る | `common/iceberg/catalog.table_location()` は `s3://<bucket>/<ns>/<table>` を組み立てる。これを使っているのが silver の 10 モジュール、gold の build と品質チェック、`dashboard/queries.py` で、約 20 か所ある。Basin ではすべて誤ったパスになる。CLI の `--bronze-location` などの引数(14 個)も、場所を手で渡す前提なので見直す。カタログの `load_table(...).metadata_location` を `iceberg_scan` に渡す形に変える。metadata ファイルを直接渡せば、版の推測(`unsafe_enable_version_guessing`)にも頼らずに済む。今の `_TABLE_LOCATION` の正規表現は、このパスを受け付ける。**実装(2026-12-22):** 呼び出し側は変えず、`table_location()` の中でカタログの種類によって分ける。SQL カタログは今と同じく名前から組み立て、カタログ DB を開かない。REST カタログは `get_catalog(name).load_table(...).metadata_location` を返す。CLI の `--*-location` 引数は手で場所を渡すときの上書きとして残す |
| P2 | コミットの再試行を共通部品にする | 確認 2。共通部品は `common/iceberg/commit_retry.retry_commit()`。テーブルの読み込みから書き込みまでを 1 回の試行として、最初からやり直す。やり直すのは、PyIceberg が「何も書かれていない」と保証する `CommitFailedException` と `ValidationException` だけ。`ValidationException` は、上書きしようとした範囲を別の書き手が変えたときに出る。`CommitStateUnknownException` はやり直さない。書けている可能性があり、やり直すと二重に書くからだ。**PyIceberg の内部の再試行は、同じ行を読み直さずに重ねる**(2026-12-22 に SQLite のカタログで確認)。そのため次の 2 本に分ける |
| P2a | ウィンドウ置き換えと実行ログ | silver と gold の書き込みはすべて `iceberg_window_write.write_window_replace()` を通るので、ここで置き換え(`overwrite`)と空の範囲の削除(`delete`)を包む。用意した行は範囲全体を作り直したものなので、やり直しでは表を読み込み直してスキーマに合わせ直すだけでよい。`metadata.pipeline_run_log` への追記も包む。全パイプラインが書くので一番競合しやすく、しかも `record_pipeline_run()` は失敗を報告するだけで止まらないので、競合で負けた分が黙って消える。この 2 つは PyIceberg の内部の再試行が働いても害がないので、そのまま残す。**実装(2026-12-22):** この PR |
| P2b | bronze の追記(10 モジュール) | jepx、hjks(outages と units が共通の関数)、area_supply_demand、occto(unit と area_demand)、supply_demand_actuals ×3、power_usage、jma_forecast は、どれも表を読んで決めてから追記する(2026-12-22 にモジュールごとに確認)。決め方は 3 種類:`source_data` があるか、`target_date` があるか、まだない行や hash の差分。内部の再試行は古い判断のまま同じ行を重ねるので、二重に書きうる。**実装(2026-12-22):** `retry_read_then_write(catalog, identifier, attempt)` を足した。これは、テーブルの `commit.retry.num-retries` が `"0"` でなければ 1 回だけ `"0"` にコミットし、そのあと試行ごとに読み込み直して `attempt(table)` を呼ぶ。各モジュールは「読む → 決める → 追記する」をこの `attempt` に入れた。raw の読み込みと変換は `functools.cache` で 1 回だけにした。存在の確認が先、という順番は今と同じ。power_usage では、daily_summary が「取り込むかどうか」を決めるのでこれで包む。hourly と interval5 はその決定に従う追記で、表を読まないので `retry_commit` だけで包み、内部の再試行は残す。hjks は hash の集合を 1 回読み、手元で更新して使い続ける。ただし表の現在のスナップショットが、この実行が最後に書いたものと違えば読み直す。`commit.retry.num-retries` はテーブルのプロパティなので、移行スクリプト(P4)は移行元から写すのではなく、意図して設定する(写しても `"0"` だが、移行先で最初の取り込みが設定するので、どちらでもよい)。power_usage の 3 テーブルへの書き込みが原子的でない問題(検証の 11/11 の interval5 の欠け)は、再試行では直らない。これは別の問題として扱う |
| P3 | `dlh_basin` をカタログ設定に足す | 検証の `dlh_basin_poc` と同じ形。トークンは `BASIN_TOKEN`(`.env` と GitHub シークレット)。S3 のキーは今のものを使う。**実装(2026-12-22):** `.pyiceberg.yaml` に `dlh_basin`(`type: rest`、`bucket: jp-power-grid-dev`、`uri_env: BASIN_URI`、`warehouse_env: BASIN_WAREHOUSE`、`token_env: BASIN_TOKEN`)を足し、`.env.example` に 3 変数を足した。まだ既定ではないので、`VOLTLAKE_CATALOG` で選ばない限り使われない。REST なのでバックアップの対象外で、`bootstrap-storage` の対象にも入らない。検証用ツールは、本番バケットを指すので拒否する。Data Catalog を `jp-power-grid-dev` で有効にするのは手順 0 の後で、Keita の手作業。GitHub シークレットは切り替えの PR(P5)で足す |
| P4 | 移行スクリプト `tools/migrate_to_basin.py` とワークフロー `basin-migrate.yml` | 下の「移行スクリプト」。**実装(2026-12-22):** 下の設計どおり。加えて次の安全策を入れた。起動時に、移行元が SQL、移行先が REST、両者が同じバケットであることを確かめる(`require_migration_pair()`)。`purge_table` を呼ぶ関数(`purge_target()`)は、呼び出し側が何を確かめたかによらず、SqlCatalog を渡されたら拒む。消せば本番のデータファイルが消えるからだ。移行元は、DuckDB でも PyIceberg でも、カタログが指す metadata ファイルから読む。パスから版を推測すると、12/19〜21 のようにカタログより先に進んだ metadata を読みうるからだ。パーティションとソート順は、列名と変換で比べる。移行先ではフィールド ID が振り直されるので、ID では比べられない。`plan` の大きさは、今のスナップショットのファイルから数える。プレフィックスを数えると、期限切れの古いファイルも入るからだ。ワークフローの入力は action、table(空白区切りで複数可)、apply。`restore-catalog --force` は `backs_up_catalog=False` なので、移行の実行は `latest.db` を上げない。レポートは成果物として 90 日残す。**まだ動かしていない。** 動かすには、`jp-power-grid-dev` で Data Catalog を有効にし、GitHub シークレット `BASIN_URI` / `BASIN_WAREHOUSE` / `BASIN_TOKEN` を足す必要がある(2026-12-28 から、置き場所は `production-admin` environment。P5 で定期実行が使うときは `production` にも。`docs/secrets.md`) |
| R1 | 実行履歴を全パイプラインに広げる | 2026-12-28 Keita の依頼(「Basin に移行する際にそれも実装に含めて」)。`metadata.pipeline_run_log` に記録していなかった HJKS(outages、units)、エリア需給、OCCTO エリア需要に、オーケストレーター(`run-hjks-orchestrator`、`run-area-supply-demand-orchestrator`、`run-occto-area-demand-actuals-orchestrator`)を足し、ワークフローを 3 つのコマンドからそれに替えた。raw、bronze、silver のどれも、もともと `execution_id` を受け取れたので、オーケストレーターの run id を渡すだけでよかった。**テーブルのスキーマは変えない。** `execution_id` は全テーブルにある監査列で、実行ログと `raw_ingestion_log.parquet` にも列がある。そのため移行スクリプトはこれまでどおり行をそのまま写せばよく、別の移行は要らない。SQL カタログでの動きも、ワークフローが呼ぶコマンドが替わるだけなので、切り替えの前にいつでもマージできる。切り替えの前にマージすると、この 4 本の実行ログも `dlh_dev` から一緒に写る。JMA XML(raw だけ)は、カタログに書かない前提で動いている(切り替え手順 1 でも止めない)。そのため `scrape-jma-xml --run-log-catalog <名前>` を足したが、REST カタログしか受け付けず、既定では記録しない。ワークフローで有効にするのは P5 |
| 切替 | 書き込みを止め、移行、検証、切り替え | 下の「切り替え手順」 |
| P5 | restore / backup の段を外す | 切り替えと同じ PR。対象は、restore / backup を持つ 7 本(hjks、jepx、jma、occto、power-usage、supply-demand の各パイプラインと iceberg-maintenance)と、見落としていた `prd-admin.yml`。`dlh-dev-catalog` の `concurrency` は残す。カタログの整合のためではなく、同時コミットの競合を減らすため。あわせて `jma-xml.yml` の `scrape-jma-xml` に `--run-log-catalog "$VOLTLAKE_CATALOG"` と `BASIN_*` シークレットを足す(R1)。切り替えの前に有効にしてはいけない。移行の前に `dlh_basin` の実行ログに書くと、移行スクリプトは「移行先にあるが合格していない」とみなしてそのテーブルを消し、写し直す。そのとき JMA XML の行が消える。**実装(2026-12-30):** 下の「P5 の実装」 |
| P6 | Iceberg の保守を Basin に合わせる | 確認 7 の結果しだい。Basin の期限切れが働くなら、`iceberg-maintenance.yml` の期限切れの段は外す。孤児ファイルの削除は Basin の自動保守に含まれない(文書に「スナップショットに参照されたことのないファイルは消えない」とある)ので、今の `find_orphan_data_files()` を P1 の場所の取り方で残す。**実装(2026-12-22、前半だけ):** 孤児ファイルを探す場所を、テーブル名から組み立てた `<ns>/<table>/data/` から、テーブル自身の場所(`write.data.path`、なければ `<location>/data`)に変えた。これは切り替えの前に必要だった。名前から組み立てたままだと、切り替えの後に `dlh_basin` で保守を動かしたとき、`bronze/<table>/data/` にある `dlh_dev` の旧ファイルを数えてしまう。Basin のテーブルはそれを 1 つも参照していないので、全部が孤児として消える。それはロールバック先そのものだ。場所が、削除対象のバケットの外、または 3 階層より浅い(1 テーブルに絞れない)場合は拒む。`dlh_dev` の全 88 テーブルで、新しい場所が今の場所と一致することを確かめた(2026-12-22、読むだけ)。SQL カタログでの動きは変わらない。**残り(確認 7 の後):** Basin の期限切れが働くなら、`iceberg-maintenance.yml` から期限切れを外し、孤児の削除だけにする。保守を `dlh_basin` に向けるのは P5 で、restore / backup を外すのと一緒に行う |

### 移行スクリプト `tools/migrate_to_basin.py`

argparse のサブコマンドで作る。既定は読むだけで、書くのは `--apply` を付けたときだけ。

- `plan`:移行元(`dlh_dev`)の全テーブルを一覧し、行数とデータファイルの大きさ、パーティション、移行先にもうあるかどうかを出す。
- `copy [--table NS.NAME ...] --apply`:テーブルを 1 つずつ書き直す。
- `verify [--table ...]`:移行元と移行先を比べ、表にして出す(下の「検証」)。結果は `--report` の JSON にも書く。

**移行先は、CSV ではなく移行元のテーブルから作る。** `provision_table()` はスキーマを足すことがあるので、生きているテーブルが CSV と一致する保証はない。移行先の作り方は次のとおり。

- `create_table(identifier, schema=src.schema(), partition_spec=src.spec(), sort_order=src.sort_order(), properties=…)` で作る。
- properties は移行元から写す。ただし、場所に関わるキー(`write.data.path`、`write.metadata.path`、`write.object-storage.*`)は写さない。
- フィールド ID は移行先で振り直される。名前と型と必須かどうかが一致すればよい。

**行はそのまま写す。raw から作り直すことはしない。** 理由は次の 2 つ。

- 監査列(`source_data`、`status`、`ingestion_time`、`ingestion_date`、`execution_id`)と、bronze の「変わった行だけ持つ」履歴を、元のまま残すため。
- raw からの再実行は時間がかかるうえ、今は手に入らなくなった元データ(Tohoku の止まったホストなど)もある。

**1 テーブル = 1 コミット。メモリは一定に保つ。**

- `src.scan().to_arrow_batch_reader()` で読み、約 128 MB ずつまとめて、1 つのトランザクションの中で `txn.append()` する。
- コミットは最後の 1 回だけ。途中で落ちたときは、移行先のテーブルに行が入っていない状態で残る。
- 小さいファイルもここでまとめ直される(北海道 interval5 の 1,320 ファイルは数個になる)。
- スナップショットの履歴は引き継がない。古いスナップショット ID やタイムトラベルを使うコードはない(2026-12-22 に `snapshot_id` / `as_of` / `history()` を検索して確認)。

**テーブル単位でやり直せるようにする。**

- 移行先に既にあって `verify` が合格したテーブルは飛ばす。
- 移行先にあるが合格していないテーブルは、`purge_table` で消してから写し直す。消すときは、必ずカタログを通す。Cloudflare の文書に「ファイルを直接消すとカタログが壊れる」とある。
- 写す前に、移行元の metadata の場所を記録する。写している間に移行元が動いたら、そのテーブルは失敗にする(書き込みを止め忘れたときの安全策)。

**どこで動かすか。** Actions の `basin-migrate.yml` で動かす(`workflow_dispatch` のみ)。検証の手順 4 では、手元の回線が 2 回切れた。

- 最初の段で `restore-catalog --force` をして、最新の `latest.db` から移行元を読む。
- `concurrency` は `dlh-dev-catalog` に入れる。
- 入力は、action(plan / copy / verify)、table(空なら全部)、apply(既定 false)。
- レポートは成果物として残す。

### 検証(`verify`)

テーブルごとに、次をすべて満たしたら合格とする。

1. 行数が同じ。
2. スキーマが同じ(列名、型、必須かどうか、列の順番)。パーティションとソート順が同じ。
3. 中身のチェックサムが同じ。DuckDB で、移行元と移行先それぞれについて `SELECT count(*), sum(hash(t)::HUGEINT) FROM iceberg_scan(...) t` を計算する。行の順番には左右されない。型や値の変化は行数では分からないので、これで見る。

全テーブルが合格するまで、切り替えには進まない。

### P5 の実装(2026-12-30)

既定のカタログ(`common/target_env.STAGE1_DEFAULT_CATALOG`)を `dlh_basin` にし、カタログを開く 9 本のワークフローから restore / backup の段を外して `BASIN_*` を渡した。`jma-xml.yml` は `--run-log-catalog` を渡す。`jma-forecast.yml` は raw だけなので、カタログ名だけを替え、`BASIN_*` は渡さない。`tests/test_workflow_catalog.py` が、対象のカタログ、シークレット、共有の group、古い段が残っていないことを全ワークフローで確かめる。restore / backup / verify のコードと `dlh_dev` の設定は、ロールバックのために残す。

設計に書いていなかった点が 5 つ見つかり、次のように決めた。

1. **`prd-admin.yml` も `dlh_dev` を復元して書き戻していた。** 切り替えの対象に加え、SQLite 専用の `verify-catalog` を選択肢から外した。
2. **Worker の鮮度チェックが `dlh_dev` の `latest.db` の更新時刻(期限 30 時間)を見ていた。** 切り替えの後は誰も更新しないので、毎日誤報になる。この行を外した。代わりに見るものはないので、JMA の bronze / silver が**起動しなかった**ことには気づけなくなる。失敗した実行は `notify-failure.yml` が知らせ、起動しなかった分は raw が pending のまま次の実行を待つので、データは失われない。Worker の変更なので、マージすると `deploy-worker.yml` が承認待ちになる。承認が遅れると、最後のバックアップから 30 時間を過ぎた 18:20 JST に誤報が 1 日 1 回出る(実害はない)。
3. **切り替えの後に `basin-migrate.yml` の `copy` を動かすと、新しい行を古い行で上書きする。** パイプラインが書き足したテーブルは「検証に合格していない」とみなされ、消して写し直されるからだ。移行先が既定のカタログになっていたら `copy --apply` を拒むようにした(`require_before_cutover()`)。そのため、**コピーはこの PR のマージの前に済ませる**。
4. **`BASIN_*` は `production` environment にも要る。** 今は `production-admin` にしかない。足さずにマージすると、定期実行は最初の段で止まる。
5. **ロールバックすると、気象庁の予報が自動では戻らない。** 「ロールバック」に書いた。

ほかに、次のことが変わる。

- 手元のコマンドも既定が `dlh_basin` になる。ダッシュボードや分析には、読み取り専用の `BASIN_TOKEN` が要る(`docs/secrets.md`)。用意するまでは `VOLTLAKE_CATALOG=dlh_dev` で、切り替え時点までのデータを読める。
- `BASIN_TOKEN` の期限を見張る仕組みはない。`R2_PRD_TOKEN_EXPIRES_ON` に、早い方の期限日を入れる。
- `iceberg-maintenance.yml` は `dlh_basin` に向け、期限切れと孤児削除の両方を残した。期限切れの段を外すかどうかは P6 の残り。

### 有効化と予行の結果(2026-12-30)

- **有効化:** `jp-power-grid-dev` で Data Catalog を有効にした。既存の 54,084 個のオブジェクトは変わらなかった。その後の OCCTO の定期実行(run 52557950915)も成功した。
- **予行:** `silver.supply_demand_actuals_tohoku`(384 行)で、コピー(run 52559461709、14 秒)、検証(run 52560846620、384 / 384 行で合格)、2 回目のコピー(run 52561331218、検証済みとして飛ばした)を確かめた。既存の 54,110 個のオブジェクトは変わらず、`__r2_data_catalog/` の下に 5 個増えた。2 回目のコピーで増えたものはない。
- **全テーブルの手元での予行(2026-12-30、9 時台):** 本番を読み取り専用のトークンで読み、手元の SQLite カタログ(ファイルは手元のディスク)へ、移行スクリプトの `copy_table` と `verify_table` をそのまま使って写した。97 テーブル、33,153,285 行、817 MB、7,717 ファイル。**97 テーブルすべてがコピーでき、検証の不一致は 0 件。** 時間の合計はコピー約 6 分、検証約 1.5 分(家の回線、3〜4 本並行)。
  - **見つかった問題:** `silver.occto_unit_generation_actuals`(2,060 万行、保存時 38 MB、展開すると 7 GB)のコピーで、メモリを最大 10.8 GB 使った。PyIceberg 0.12 の `to_arrow_batch_reader()` は全ファイルを一度に読み始め、書き込みを待つ分をすべてメモリに持つ。Actions の実行環境は 16 GB で、この表はまだ増える。16 ファイルずつ読むように直し(PR #90)、最大 1.3 GB になった。時間は変わらない。直したコードでも 97 テーブルを写し直し、不一致は 0 件。
  - 128 MB を超えて複数回に分かれるトランザクションも、手元のカタログでは通った。
- **全テーブルの手元での予行、2 回目(2026-12-31、13 時台):** 北海道(673 日)と東京(986 日)のでんき予報の過去分が入り、OCCTO の欠けていた日と gold も変わったので、10:34 JST のカタログのバックアップを元に、同じやり方でもう一度写した。97 テーブル、36,034,402 行、847 MB、8,140 ファイル。**97 テーブルすべてがコピーでき、検証の不一致は 0 件。** 4 本並行で約 2 分(足し合わせるとコピー 6.2 分、検証 1.6 分)、メモリは 1 本あたり最大 2.6 GB。いちばん長いのは `bronze.power_usage_hokkaido_interval5`(93 秒)で、2,110 行が 1,439 個のファイルに分かれ、合計 429 MB と全体の半分を占める。
- **まだ確かめていないこと(Basin でしか分からないもの):** `purge_table`、複数の追記を 1 つにまとめた大きいコミットを Basin が受け付けるか、Basin へ書くときの全テーブルの所要時間。大きいコミットは、切り替えの手順 2 で最初に `silver.occto_unit_generation_actuals` だけをコピーすると早く分かる。

### 1 回目の切り替え(2027-01-01、延期)

21:26 JST に 7 本のワークフローを止めて始め、22:48 JST に戻した。PR #73 はマージしていない。本番(`dlh_dev`)のデータは変わっていない。

- **トークンが使えなかった。** `plan`(run 53138206273、97 テーブル、36,075,938 行)は成功扱いだが、ログに `Target not reachable … 403` が出ていた。`production-admin` の `BASIN_TOKEN` は 12/30 には使えた値なので、Cloudflare 側で無効になったと見ている(再発行すると前の値は使えなくなる)。再発行し、両方の environment に同じ値を入れて直した。**`plan` が成功しても、移行先に届いたとは限らない。ログのこの行を見る。**
- **最初のコピーが、コミットを送れずに失敗した。** `silver.occto_unit_generation_actuals`(run 53143971139)は、1,011 ファイル、22,837,776 行を 9 分半で書き終えたが、コミットの返事が来ないまま約 16 分後に `[Errno 110] Connection timed out` で終わった。移行先の表はスナップショットが 0 個で、コミットは届いていない。書いている間カタログへの接続が無通信になり、途中の NAT に切られたと見ている。PR #113 で、60 秒ごとに確認の信号を送り、5 分返事がなければ打ち切るようにした。
- **修正を入れて、ワークフローを止めずに試しコピーをした(同じ夜)。**
  - `silver.occto_unit_generation_actuals` だけ(run 53148706593):約 7 分書いたあとのコミットが届いた。56 回分の追記を 1 つにまとめたコミットを、Basin は受け付けた。前回 0 行で残った表は、ツールが `purge_table` で消して作り直した。
  - 全テーブル(run 53150570822):97 テーブルのうち 95 がコピー、先に写してあった 2 つは照合に合格して「飛ばす」になった。失敗は 0 件、合計 36,075,938 行で `plan` と同じ。**所要時間は 40 分**(23:34〜0:14 JST)。1 テーブルの中央値は 11 秒、最長は 6 分。
  - `purge_table` は表をカタログから消したが、ファイル(1,124 個、約 42 MB)は 1 時間後も R2 に残っていた。Basin が後で消すかは分からない。手では消さない。
- **切り替えのときの見込み:** 変わっていない表は照合だけで飛ばし、その後に変わった表だけを写し直すので、コピーは長くても 40 分ほど。
- **まだ確かめていないこと:** 写した 95 テーブルの中身の照合(次の `copy` か `verify` で行う)、`production` environment の `BASIN_TOKEN` での書き込み、切り替え後の各パイプライン。

### 切り替え手順

0. **準備(止める前)。** `production` environment に `BASIN_URI` / `BASIN_WAREHOUSE` / `BASIN_TOKEN` を足す。P5 の PR に main を取り込み、CI が通っていることを確かめる。移行の対象はその時点の全テーブルなので、12/22 の 88 個より増えていてよい。
1. **書き込みを止める。**
   - `gh workflow disable` で、カタログに書く定期ワークフロー(上の 7 本)を止める。`prd-admin.yml` は手動なので、動かさなければよい。
   - JEPX は Worker がワークフローを起動する。ワークフローが止まっている間、Worker の起動は失敗する。ただし JEPX の raw は公開されたまま残るので、再開後の実行で取り戻せる。
   - raw だけを書くワークフロー(`jma-forecast.yml`、`jma-xml.yml`)と Worker の JMA の保存は止めない。カタログに書かないからだ。気象庁の予報は後から取れないので、止めてはいけない。
   - `gh run list --status in_progress` と `--status queued` が空になるのを待つ。
2. `basin-migrate.yml` を `plan`、`copy --apply`、`verify` の順で動かす。シークレット `BASIN_URI` / `BASIN_WAREHOUSE` / `BASIN_TOKEN` は、この前に `production-admin` environment に足しておく(P5 では間に合わない)。全テーブル合格まで繰り返す。データは約 1.1 GB なので、1 回で終わる見込み。一部の表だけで再開しない:`area_supply_demand`、`supply_demand_actuals`、`power_usage` の gold は、`silver.occto_area_demand_actuals` も読んで、ほかのエリアの需要が混ざっていないかを確かめる(PR #99)。
3. 切り替えの PR(P5 を含む)をマージする:既定のカタログを `dlh_basin` にし、restore / backup の段を外す。続けて、承認待ちになった Deploy Worker を承認する。
4. まず OCCTO だけを戻し(`gh workflow enable`)、手で動かす。`production` の `BASIN_TOKEN` を最初に使う実行なので、ここで失敗しても影響が小さいものを選ぶ。D-7..D-1 を取り直すので、ロールバックしても失うものがない。
5. 成功したら、残りを JEPX、需給、でんき予報、HJKS、JMA の順に 1 本ずつ戻し、手で動かして、成功することを確かめる。HJKS と JMA を最後にするのは、ロールバックのときに台帳の「処理済み」が自動では戻らないからだ。その後、次の定期実行を確かめる。
6. JEPX の Worker 起動が、次の 13:20 / 21:20 JST で成功することを確かめる。
7. 次の日曜 02:50 JST までに、`iceberg-maintenance.yml` を手動(`apply` なし)で動かす。消す候補が `__r2_data_catalog/` の下だけであることを、ログで確かめる。候補に `bronze/` などがあれば、定期実行の前に止める。

書き込みを止める時間は、2〜4 の間。

**切り替えの前に、1 テーブルだけで予行する(推奨)。** 手元のテストでは、Basin でしか確かめられないことがある。たとえば、複数の追記を 1 つのトランザクションにしたコミット、`purge_table`、大きいテーブルの書き込み時間だ。書き込みを止めている間にここで失敗すると高くつく。そこで、有効にした後、止める前に、小さいテーブル 1 つで `copy --apply --table <ns.name>`、`verify` を動かし、もう一度 `copy --apply` して「飛ばす」になることを確かめる。予行で作ったテーブルは、本番の移行でも検証に合格すればそのまま使われる。各パイプラインは D-7..D-1 を取り直すので、1 日以内なら取りこぼしはない。

### ロールバック

- 切り替えから **30 日間**は、次のものを消さない:`dlh_dev`(SQLite と `latest.db`)、`bronze/` `silver/` `gold/` `metadata/pipeline_run_log/` の旧ファイル。
- その間、`iceberg-maintenance.yml` は `dlh_dev` に対して動かさない。期限切れと孤児削除で、旧ファイルが消えるのを防ぐためだ。
- 戻し方:カタログに書くワークフローを止め、P5 の PR を revert する(既定のカタログ、restore / backup の段、Worker の鮮度チェックが一度に戻る)。Deploy Worker を承認し、ワークフローを戻す。手元では `restore-catalog --force`。
- 切り替えの後に Basin にだけ書かれた分は、各パイプラインの D-7..D-1 の取り直しで埋まる。7 日を超えて戻すときは、その期間をバックフィルする。
- **raw の取り込み台帳で「処理済み」になった分は、自動では戻らない。** 台帳はカタログの外に 1 つだけあり、Basin に取り込んだスナップショットも処理済みになっているからだ。
  - JMA の予報(JSON と XML):`dlh_dev` の bronze に入らないままになる。raw は残っているので、切り替え後に処理済みになったキーごとに `ingest-jma-forecast-raw-to-bronze --object-key <キー>` を動かす。気象庁からは取り直せないので、raw を消してはいけない。
  - HJKS:次の CSV が全履歴を持つので、今の状態には追いつく。切り替え後に捕まえた途中の版は、raw からキーごとに入れ直さないと欠ける。
  - エリア需給:次のスナップショットに今月と先月の値が入っているので追いつく。

### 後片付け(ロールバック期間の後)

- 旧ファイルを消す。消すのは `bronze/`、`silver/`、`gold/`、`metadata/pipeline_run_log/` の下だけ。`raw/`、`metadata/raw_ingestion_log.parquet`、`__r2_data_catalog/` は消さない。
- `metadata/catalog_backup/` と `configuration/iceberg/local_catalog/` を消す。
- 次のコードを消す:`catalog_backup*`、`restore-catalog` / `verify-catalog`、`catalog_backup_hook`、`dlh_dev` の設定。
- `CLAUDE.md` と `.github/workflows/CLAUDE.md` から、restore / backup / If-Match / BACKUP 関係の規則を消す。
- 検証用の `voltlake-basin-poc`、そのトークンとシークレット、`tools/basin_poc.py` を片付ける。

## 手順 0(`jp-power-grid-dev` で有効にする前に)

`jp-power-grid-r2-poc` で Data Catalog を有効にし、次の 3 点を確かめる。

- 既存のオブジェクトの数と中身が変わらない。
- 今の S3 トークンで、`__r2_data_catalog/` の外を読み書きできる。
- 週次の結合テスト(`uv run nox -s integration`)が通る。

確かめたら無効にする。どれか 1 つでも崩れたら、移行先を新しいバケットに変えて設計し直す。

**結果(2026-12-30):3 点とも合格。移行先は `jp-power-grid-dev` のままでよい。**

| 確認 | 結果 |
| --- | --- |
| 既存のオブジェクト | 16 個のキー、サイズ、更新日時、中身(SHA-256)が、有効化の直後、結合テストの後、無効に戻した後のどれでも、有効化の前と同じ。`__r2_data_catalog/` の下にも何もできなかった |
| S3 トークン | 既存の `R2_*` トークンで、書く、読む、一覧する、消すがどれも成功(有効な間と、無効に戻した後) |
| 結合テスト | 17 件すべて成功、スキップなし(有効な間に手元から実行) |

有効だったのは数分間で、このバケットにはテーブルを作っていない。オブジェクトは 16 個だけなので、5 万個を超える `jp-power-grid-dev` でも同じかどうかは、そこで有効にするときに件数で確かめる。無効にしても、状態は `inactive` として残る。

## 未決

1. **圧縮(compaction)を有効にするか。** 確認 4 では約 1 週間で約 11.3 MB と、月 10 GB の無料枠に対してごくわずかだった。費用は妨げにならない。有効にするかはまだ決めていない。
2. **`dlh_sandbox` も移すか。** 今回は移さない。sandbox は手元だけで使うので、ずれが起きないからだ。

## レビュー指摘

### 第1回 (2026-12-22) — Codex: approved / Status: approved(P1 のみ)
対象: P1(`table_location()` の REST 分岐)。ゲート: `uv run nox` 全成功(1640 passed)

指摘なし。

未検証(Codex): 実際の Basin の metadata ファイルを DuckDB で読めるか。→ Claude が検証カタログで確かめた。`table_location("dlh_basin_poc", "bronze", "power_usage_hokkaido_daily_summary")` が `…/__r2_data_catalog/<uuid>/<uuid>/metadata/00031-….gz.metadata.json` を返し、`iceberg_scan_relation()` を通した DuckDB の count は 30 行。検証の結果と一致した。

### 第2回 (2026-12-22) — Codex: approved / Status: approved(P2a)
対象: P2a(`common/iceberg/commit_retry.py` の `retry_commit()`、およびそれで包んだウィンドウ置き換えと実行ログの追記)。第1回(P1)とは別の作業で、差分全体を見てもらった。ゲート: `uv run nox` 全成功(1658 passed)

指摘なし。

未検証(Codex): 実際の Basin で競合したときの動き。PyIceberg の内部の再試行については、Codex がインストール済みのソースで確かめた。Claude は検証の Actions ログ(run 50829468617)で、内部の再試行が 4 回とも出てから `CommitFailedException` になったことを確かめた。

### 第3回 (2026-12-22) — Codex: approved / Status: approved(P2b)
対象: P2b(`retry_read_then_write()` と bronze 10 モジュールの書き換え)。差分全体を見てもらった。ゲート: `uv run nox` 全成功(1662 passed)。全体を流したあとに lint の指摘が 2 件出た。テストにだけある 2 つのクラス属性を `ClassVar` にして直し、bronze のテスト 116 件が通ることを確かめた。

指摘なし。

未検証: 実際の Basin で bronze どうしが競合したときの動き。SQLite のカタログを使ったテストで、「確認と追記の間に別の書き手が同じ日を入れた → やり直しで確認し直し、何も追記しない」ことは確かめた。

### 第4回 (2026-12-22) — Codex: changes-requested / Status: changes-requested(P3)
対象: P3(`dlh_basin` の設定)。ゲート: `uv run nox` 全成功(1668 passed)

| # | 重要度 | 箇所 | 指摘(要約) | 対応 |
|---|---|---|---|---|
| 1 | blocking | configuration/iceberg/.pyiceberg.yaml:41 | 手で動かすカタログ管理コマンド(`backup-catalog`、`restore-catalog`、`verify-catalog --repair`)は REST カタログを拒まない。`dlh_basin` を指定すると、空の SQLite DB を本番バケットの `metadata/catalog_backup/dlh_basin/` に上げうる。追加したテストは自動バックアップしか見ていない | 修正:`catalog_backup.require_sql_catalog()` を足した。`backup_catalog_to_warehouse()`、`restore-catalog`、`verify-catalog` の先頭で REST カタログを拒む。`try_backup_catalog()` は REST なら何もせずに戻る。テストは `tests/cli/test_catalog_admin_rest_guard.py`。済(第5回で確認) |

> Adding `dlh_basin` makes it selectable by the existing catalog admin commands, which do not reject REST catalogs. … That could place a backup under `metadata/catalog_backup/dlh_basin/` in the production bucket

### 第5回 (2026-12-22) — Codex: approved / Status: approved(P3)
対象: 第4回の指摘 1 の修正だけ(再レビュー)。ゲート: `uv run nox` 全成功(1674 passed)

指摘なし。Codex は `backup_catalog`、`restore_catalog`、`check_catalog`、`repair_catalog`、`try_backup_catalog` の呼び出し元を `src/` 全体で調べた。そのうえで、REST カタログをバックアップ、復元、検証、修復できる経路は残っていないとした。

### 第6回 (2026-12-22) — Codex: changes-requested / Status: changes-requested(P4)
対象: P4(`tools/migrate_to_basin.py`、テスト、`basin-migrate.yml`、`notify-failure.yml`、この設計書)。ゲート: `uv run nox` 全成功(1695 passed)、actionlint 成功

| # | 重要度 | 箇所 | 指摘(要約) | 対応 |
|---|---|---|---|---|
| 1 | blocking | tools/migrate_to_basin.py:312 | 移行元が動いていないかをコミットの前に確かめているだけ。確かめた後、コミットまでの間に移行元へ書き込みがあると、古い写しをコミットして `copied` と報告する | 修正:コミットの後にもう一度確かめる。動いていたら、コミットした写しを `purge_target()` で消して失敗にする。前の確認も残す(無駄なコミットを避けるため)。テストは `test_a_source_that_moves_just_before_the_commit_fails_and_is_purged`。済(第7回で確認) |

> If a writer advances the source after this check but before `txn.commit_transaction()`, the script commits a stale copy and reports it as `copied`.

未検証: Basin での実行と予行(Data Catalog の有効化とシークレットが先に要る)。

### 第7回 (2026-12-22) — Codex: approved / Status: approved(P4)
対象: 第6回の指摘 1 の修正だけ(再レビュー)。ゲート: `uv run nox` 全成功(1696 passed)

指摘なし。コミットの後の確認で移行元の変化を見つけ、写しを消して `failed` と報告すること、テストがその両方を確かめていることを確認した。

未検証: Basin での実行と予行(Data Catalog の有効化とシークレットが先に要る)。

### 第8回 (2026-12-22) — Codex: approved / Status: approved(P6 の前半)
対象: 孤児ファイルを探す場所をテーブル自身の場所から取る変更(`maintenance.py`、テスト、この設計書)。ゲート: `uv run nox` は audit 以外成功(1702 passed)。audit は Pillow 13.0.0 の勧告 GHSA-rr9w-vmjp-9cg9(修正版なし)で失敗。この変更とは無関係で、main でも同じく落ちる

指摘なし。

未検証: `dlh_dev` 全 88 テーブルでの場所の一致(レビューの外で確認済み)。

### 第9回 (2026-12-30) — Codex: approved / Status: approved(P5)
対象: P5(PR #73 の差分全体)。ゲート: `uv run nox` 全成功(1963 passed)、actionlint 成功

指摘なし。

未検証: 切り替え前の準備(書き込みの停止、全テーブルのコピーと検証、`production` environment の `BASIN_*`)と、切り替え後の保守の試し実行。どれも本移行のときにしか確かめられない。
Claude の見解: ワークフローを Basin に対して動かしたことはまだない。gold の段を足す別の PR が先に main に入るので、取り込んだ後にその段へ `BASIN_*` を足し、差分をもう一度確かめる。→ 12/30 朝に PR #74〜#81 を取り込み、gold の 5 つの段に `BASIN_*` を渡した。gold は `table_location()` と `get_catalog()` を通すので、コードの変更は要らなかった。

### 第10回 (2026-12-30) — Codex: approved / Status: approved(P5、main の取り込み分)
対象: main(PR #74〜#81、dbt の gold)を取り込んだ差分だけ。gold のコードが REST カタログで動くか、移行スクリプトが新しい gold の 9 テーブルを扱えるかも見てもらった。ゲート: `uv run nox` 全成功(2055 passed)、actionlint 成功

指摘なし。

### main の取り込み (2026-12-30 午後) — Codex: 省略
main(PR #92〜#102)を取り込んだ。衝突は無し。取り込んだコードは、それぞれの PR でレビュー済み。このブランチで足したのは文書だけなので、Codex には出していない。
直したのは、切り替え後に合わなくなる `docs/pipelines/` と `docs/architecture/layers.md` の記述と、手順 2 の「一部の表だけで再開しない」。

この日の昼に `dlh_dev` の中身が変わった:`silver.power_usage_hokuriku_*` から別エリアの古い 274 日を消し、`silver.occto_unit_generation_actuals` に欠けていた 99 日を入れ、gold を作り直した(gold の作業からの報告)。
前に手元で通した全表コピーの予行(97 表、33,153,285 行)とは行数が変わる。本番のコピーでは、その時点の `dlh_dev` と比べるので影響は無い。

### main の取り込み (2026-12-30 夜) — Codex: 省略
main(PR #104〜#107)を取り込んだ。衝突は無し。取り込んだコードは、それぞれの PR でレビュー済み。このブランチで足したのはこの記録だけなので、Codex には出していない。
ゲート: `uv run nox` の 6 セッション全成功(2268 passed)。

同じ日の夜に、北海道のでんき予報の過去分(2021-04-01〜2023-02-02 の 673 日)が `dlh_dev` に入った(手動実行 3 回、20:18 JST に終了)。
増えたのは bronze と silver の `power_usage_hokkaido_*` と `gold.power_usage_daily` で、新しい表は無い。

### main の取り込み (2026-12-31 未明) — Codex: 省略
main(PR #108、文書だけ)を取り込んだ。3 つの文書(`CLAUDE.md`、`.github/workflows/CLAUDE.md`、`docs/pipelines/power_usage.md`)が、同じ段落を両側で直していたため衝突した。このブランチの書き方を残し、main が直した語句だけを当てた。コードの変更は無いので、Codex には出していない。
ゲート: `uv run nox` の 6 セッション全成功(2268 passed)。

同じ夜に、東京のでんき予報の過去分のうち 2024-04-01〜2026-12-12 の 986 日が `dlh_dev` に入った(手動実行 3 回。それより前の 731 日は、月別 ZIP が 403 で取れず未取得)。
01:44 JST の行数は `gold.power_usage_daily` が 5,389 行、bronze の `power_usage_tokyo_*` が各 1,003 日(取り込みをした作業からの報告)。新しい表は無い。

### 第11回 (2027-01-01) — Codex: approved / Status: approved(PR #113、接続の修正)
対象: `get_catalog()` が REST カタログに付ける `KeepAliveAdapter` と、`s3.request-timeout=30`。ゲート: `uv run nox` の 6 セッション全成功(2251 passed)

| # | 重要度 | 箇所 | 指摘(要約) | 対応 |
|---|---|---|---|---|
| 1 | advisory | src/common/iceberg/catalog.py:247 | PyIceberg は最初の `/config` を別の一時的なセッションで取るので、そこで返事が止まると 5 分の打ち切りが効かない。コミット前の長い無通信は後から付けたセッションで起きるので、今回の修正は損なわれない | 見送り(止まるのは開始時だけで、データに影響しない) |

未検証: 読み取りが何度も止まったときの定期実行の所要時間。
