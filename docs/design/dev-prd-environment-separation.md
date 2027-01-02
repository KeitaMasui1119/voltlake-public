# dev / prd の環境分離

Status: draft（dev のバケット名 `jp-power-grid-sandbox` とカタログ名 `dlh_sandbox` は確定。レビュー反映済み。2026-11-20 に、保守用ワークフロー、Bucket Lock の対象、#140 との順序、
カタログの競合の対策を追記）

関連: Issue #159（共有カタログの評価）、#161（prd の Bucket Lock）、#169（R2 トークン更新）、
#178（JMA の定期収集）、#179（JMA の Bronze / Silver の定期実行）、
`docs/design/jepx-scheduled-pipeline.md`（カタログ DB の二重管理）、
`docs/architecture/pl_jma_weather_forecast_design.md` §2。

## 背景

`jp-power-grid-dev` は名前こそ dev だが、実態は本番である。Actions が JMA（取り戻せないデータ）と JEPX を
定期的に書き込み、WSL からも同じバケットに手動で書いている。書き手は WSL、Actions、手動の3か所で、
カタログ DB（SQLite）はそれぞれが別のコピーを持つ。その結果、次の問題が起きている。

- WSL のカタログが CI の進行に置いていかれ、`verify-catalog` が BEHIND を報告する（2026-11-20、初回の CI 実行後）。
  手動実行の前に `restore-catalog --force` が要る。
- 手動実行と定期実行が衝突しないよう、「13:20 / 21:20 JST の前後30分は手動実行しない」
  「JMA の取得時間帯の :10〜:59 に、ローカルから取込ログに書かない」という運用ルールで避けている
  (取込ログの方は、#210 の条件付き書き込みで不要になった)。
- 開発中の操作が、取り戻せない JMA の Raw と同じ倉庫に触れる。

## 目標 / 非目標

目標

- dev と prd で、**バケット、カタログ、認証情報を別にする**。dev の操作が prd に届かない構造にする。
- 実行基盤（Actions、Worker、VPS など）の選択から独立して実施できる。
- 今の定期実行（JMA、JEPX）を止めない。移行中も既存のワークフローは動き続ける。

非目標

- 実行基盤の移行（VPS、Lambda、Worker 化）。別の設計で扱う。
- カタログの REST 化（#159）。dev / prd が分かれた後に、dev で試験する。
- Actions の cron が間引かれる問題の解決。この設計では解決しない。

## 現状の事実（コードで確認した範囲）

1. **バケット名とカタログ名は直書きされており、環境変数では切り替わらない。**
   バケット名 `jp-power-grid-dev` の直書きは `src/` の12ファイル19か所（`cli/defaults.py`、
   `cli/commands/storage.py`、silver / gold / quality / dashboard のデフォルトの場所）。
   カタログ名 `"dlh_dev"` の直書きは17ファイル17か所。`AWS_*` を変えても、これらは同じ名前を向く。
2. **一方、バケットはカタログから導出できる仕組みがすでにある。** `.pyiceberg.yaml` がカタログごとに
   `warehouse` を持ち、`warehouse_bucket()`（`src/common/iceberg/catalog.py:69`）がカタログ名からバケットを
   導出する。カタログ DB のバックアップ先（`metadata/catalog_backup/<catalog>/`）もこれで決まる
   （`src/common/iceberg/catalog_backup.py`）。
3. **Iceberg のメタデータは絶対パス（`s3://<bucket>/...`）を持つ。** そのため、Iceberg テーブル
   （bronze / silver / gold / metadata）が入ったバケットを、別名のバケットにコピーしても動かない。
   2026-10-04 の RustFS から R2 への移行が成り立ったのは、バケット名を変えなかったからである。
4. **Raw 層は、場所に依存しない（JMA で確認）。** 取込ログ（`metadata/raw_ingestion_log.parquet`）は
   `file_path` にオブジェクトキーだけを持ち、バケット名は呼び出し側が渡す（`src/common/raw_ingestion_log.py`）。
   JMA の Raw モジュールもバケット名を引数で受け取る。**ほかの6つの Raw モジュールは未確認。**
5. **取込ログには、Bronze の処理状況が入っている。** `list_unprocessed_raw_objects()` は
   `bronze_status != "processed"` の行だけを返す（`raw_ingestion_log.py:257`）。処理済みの印は
   `bronze_status` と `bronze_processed_at` の列にある。
6. R2 のトークンはバケット単位で発行でき、バケットより細かい範囲は指定できない（CLAUDE.md の記述）。
   現在、`.env` の `AWS_*` と GitHub の `DEV_R2_*` は**同じトークン**で、`jp-power-grid-dev` の全体に書ける。
   つまり、WSL は今、本番に書き込める認証情報を持っている。
7. **手動で回しているデータセットがある。** JMA の Bronze / Silver（`run-jma-orchestrator`）、
   北陸の power_usage、東北・中国・四国の supply_demand_actuals は、定期実行がなく、
   WSL からの手動実行で prd のバケットに書いている。

## 設計

### 1. 環境の定義

| | prd | dev |
|---|---|---|
| 役割 | 定期収集と、取り戻せないデータの保管 | 開発・検証・再構築の試験 |
| バケット | `jp-power-grid-dev`（現行のまま） | `jp-power-grid-sandbox`（新規） |
| カタログ名 | `dlh_dev`（現行のまま） | `dlh_sandbox`（新規） |
| 書き込む主体 | GitHub Actions のみ | 手元の WSL |
| 認証情報 | 書き込み可能なトークンは GitHub Secrets にのみ置く | WSL の `.env`。dev バケットだけに書けるトークン |
| WSL から prd | 読み取り専用のトークンを別に用意（任意） | – |

**prd は、現行のバケットとカタログをそのまま昇格させる。** 名前が `-dev` で紛らわしいが、
事実3のとおりメタデータの絶対パスがあるため、リネームやコピーによる移行はできない。名前を直すには、
Raw から Bronze 以降を再構築する必要があり、費用に見合わない。名前の食い違いは、このメモと README に明記して受け入れる。

### 2. 切り替えの仕組み: つまみは1つ（カタログ名）

環境変数は **`VOLTLAKE_CATALOG` の1つだけ**とする。バケットは設けない。

- `.pyiceberg.yaml` に、dev 用のカタログのエントリを1つ追加する。`warehouse` は dev のバケットを指す。
- バケット、テーブルの場所、バックアップ先は、すべてカタログから導出する（事実2）。
  **カタログとバケットの食い違い（dev のカタログで prd のバケットを指す、など）が、構造上起きない。**
- `cli/defaults.py` の `DEFAULT_CATALOG` は、`VOLTLAKE_CATALOG` から取る。silver / gold / quality / dashboard の
  `s3://jp-power-grid-dev/...` のデフォルト値は、カタログの `warehouse` から組み立てる関数に置き換える。
  `cli/commands/storage.py` の `BucketPlan` も、カタログから導出する。
- 新規モジュール `common/target_env.py`。「このプロセスがどのカタログを対象にするか」だけを知る
  （`CLAUDE.md` の `common/` の規則どおり、`utils.py` には置かない）。
- **環境変数は、呼び出し時に読む。** モジュールのトップレベルの定数にすると、テストで差し替えにくくなる
  （`src/` に `load_dotenv` はなく、`.env` はシェル側で読まれるので、読み込み順の問題はない）。

#### 既定値は2段階で閉じる

- **第1段階（この設計の範囲）:** 未設定のときは、現行の `dlh_dev`（prd。Basin への切り替え後は `dlh_basin`）にする。既存のワークフローを
  変えずに済む。ただし、ワークフローには `VOLTLAKE_CATALOG: dlh_dev` を明示的に書く。
- **第2段階（移行の最後）:** 既定値をなくし、未設定ならエラーで止める。dev / prd のどちらを対象にするかを、
  毎回、明示させる。未設定のまま prd に書く事故を、構造的に消す。

### 3. 事故を防ぐ境界は、トークンである

環境変数の設定ミスは起こり得る。**これを防ぐのは名前の規則ではなく、認証情報の範囲である。**
WSL の `.env` に prd へ書けるトークンを置かなければ、設定を誤っても、書き込みは 403 で失敗する。

- WSL: dev バケットだけに書けるトークン。
- prd への読み取りが要る場合（ダッシュボード、分析）: Object Read のみの別トークン。
- 現行のトークン（prd に書ける）は、GitHub Secrets にだけ残す。WSL の `.env` から外したら、
  **再発行して更新する**（#169 の更新と合わせる）。WSL に置いていた期間があるため、漏えいの可能性をゼロと
  はみなさない。
- WSL に残る `configuration/iceberg/local_catalog/dlh_dev.db`（prd の古いコピー）は、切り替え時に
  リネームまたは削除する。読み違いの元になる。

### 4. 手動で回しているデータセットの扱い

事実7のとおり、WSL が prd に書けなくなると、手動実行の更新手段がなくなる。次のとおりに分ける。

#### JMA の Bronze / Silver: Actions の手動起動ワークフローにする

`.github/workflows/jma-pipeline.yml`（**実装済み**。`workflow_dispatch` のみ。定期実行は #179 で別に判断する）。
`jepx-pipeline.yml` の骨格を踏襲する。

1. R2 secrets の存在確認、checkout、uv セットアップ。
2. `restore-catalog`（runner にカタログ DB がないため）。`behind` / `unreadable` なら失敗する。
3. `run-jma-orchestrator --from-raw`。**`--from-raw` を外さない。** 外すと Raw の取得まで含み、
   Worker の取得と二重になるため。当初は2つの単独コマンドを呼んでいたが、Silver の書き込み検証と
   `pipeline_run_log` への記録が抜けていたので、2026-12-28 に置き換えた。
4. `backup-catalog`（`!cancelled()` かつ restore 成功時）。`jepx-pipeline.yml` と同じ。

#### OCCTO: 定期実行済み（#214）

`occto-pipeline.yml` が毎日 16:40 JST に直近7日を取り込み、`dlh-dev-catalog` グループで prd に書く。
JEPX と同じ扱いで、分離後も prd の更新は止まらない。

#### そのほかのデータセット（北陸、東北・中国・四国）: 当面は dev だけで扱う

- prd には JMA と JEPX だけを置く。これらは、WSL から dev に対して実行する。
- **prd のこれらのデータは、更新が止まる。** すでに取り込まれた分は残るが、増えない。定期実行の
  ワークフローを用意して prd に載せる段階で、改めて取り込み直す。
- 取り込み直しには、各ソースから過去分を再取得できる必要がある。**これらのソースが過去分を提供するかは未確認**
  （ソースに履歴がなければ、prd の Raw を dev にコピーして使う）。
- **止まる期間の長さは、分離が終わるまでの時間と、#140（電力需給オーケストレーター）が終わるまでの時間で決まる。**
  これらの prd への定期実行は #140 の成果物（`pl_<dataset>.py` と、それを回すワークフロー）が前提なので、
  **#140 は、環境分離と並行して進められない。** 分離の後に、prd 用のワークフローと一緒に作る。
  止まる期間を短くする手段は、分離を急ぐことだけである。
- 更新が止まる間に、取得元が古い日付を公開し続けるかどうかは、取得元ごとに違う。止まる前に、
  各ソースで「いつまでの分を再取得できるか」を確かめて、この節に書き足すこと（未決事項）。

### 5. データの流れ: prd から dev へ、Raw だけをコピーする

事実3により、Iceberg テーブルはコピーできない。**Raw とその取込ログだけをコピーして、dev 側で Bronze 以降を再構築する。**

```
prd: raw/ + metadata/raw_ingestion_log.parquet
        │  （読み取り専用トークンで取得、dev に書き込み）
        ▼
dev:  raw/ → bronze → silver → gold   （ローカルで ingest-* を実行）
```

- JMA は取り戻せないので、dev でも使うなら prd からコピーする。JEPX は再取得できるので、dev で自前取得してもよい。
- **コピーした取込ログの `bronze_status` と `bronze_processed_at` は、リセットが必須である**（事実5）。
  リセットしないと、dev の Bronze は全行を処理済みとみなし、何も取り込まない。
- コピーは、`rclone` などで2つのリモートを使う方法が簡単である。専用の CLI コマンド化は、必要になってから決める。
- 事実4のとおり、JMA 以外の Raw モジュールがバケット名に依存しないかは、コピーする前に確認する。

### 6. スキーマの昇格

スキーマ CSV（`configuration/iceberg/schema/`）が正本なので、流れは次のとおり。

1. dev で CSV を変更し、`provision-*` を dev に対して実行して確認する。
2. マージ後、prd に対して `provision-*` を実行する。

`jepx-pipeline.yml` と `jma-forecast.yml` は `provision-*` を呼ばない。**prd のスキーマ変更は、今は手動の
実行になる**（WSL は prd に書けないので、Actions の手動起動が要る）。自動化は、このメモの対象外とする。

#### prd の保守は、手動起動の管理用ワークフローで行う

WSL が prd に書けなくなると、スキーマの昇格だけでなく、prd に対する保守のすべてが WSL から消える。
たとえば次のとおり。

- `provision-silver-tables` / `provision-metadata-tables`（スキーマの昇格、上記）。
- Iceberg の保守。`expire-silver-snapshots` による orphan ファイルの削除や、Bronze の snapshot 保持方針（#156）は、
  「開発用マシンで実行する」前提で書かれている。分離後は、prd の分を WSL で実行できない。
- 障害対応。`verify-catalog`、`restore-catalog --force`、`repair_catalog` を prd に対して実行する場面。

そこで、**`workflow_dispatch` のみの管理用ワークフロー** `.github/workflows/prd-admin.yml`（**実装済み**）を、
`jma-pipeline.yml` と同じ時期に用意する。実行するコマンドは入力（`choice`）で選ばせ、
`restore-catalog` → 選んだコマンド → `backup-catalog` の順で回す。`jepx-pipeline.yml` と同じ骨格にする。
危険な操作（`--delete` や `--force` を伴うもの）は、別の入力で明示させる。

実装では、選べるコマンドは `verify-catalog`、`provision-silver-tables`、`provision-metadata-tables`、
`evolve-silver-partition-spec`、`expire-silver-snapshots` の5つで、`apply` を付けたときだけ
`expire-silver-snapshots --delete` と `verify-catalog --repair` になる。`restore-catalog --force` は選択肢に入れない
（ランナーは毎回空なので、置き換える DB が無い）。`verify-catalog` だけは、復元した DB がストレージより古くても
先に進む（その状態を調べて直すためのコマンドなので）。その場合も、最後の `backup-catalog` は実行しない。古い DB を
`latest.db` として公開してしまうため。

この管理用ワークフローは、`jepx-pipeline.yml` / `jma-pipeline.yml` と同じカタログを書くので、
下の「既知のリスク」の `concurrency` グループに加える。

### 7. ワークフローとシークレット

- シークレット名 `DEV_R2_*` は、実態が prd なので `PRD_R2_*` にするのが望ましい。ただし、シークレットの
  改名は、実行中のワークフローを壊しうる。**新しい名前を先に作成し、ワークフローを切り替えてから、古い名前を消す。**
  別の手順として切り出し、環境の分離とは独立に行ってよい。
- CI（`ci.yml`）の e2e は moto を使い、`AWS_*` を上書きしてカタログも `tmp_path` に向ける。ただし
  `tests/e2e/conftest.py` などが `dlh_dev` を参照するので、`.pyiceberg.yaml` の読み方を変える改修の後に、
  e2e が通ることを確認する。
- `integration.yml` が使う `jp-power-grid-r2-poc` は、今のまま。dev バケットとは兼ねない。

#### Bucket Lock（#161）は、現行バケットに掛ける

#161 の本文は「prd バケットを作成する」ことを前提に書かれており、`CLAUDE.md` は同じ Bucket Lock を
「dev に掛ける」と書いている。このメモは**現行の `jp-power-grid-dev` を prd に昇格させる**ので、
ロックの対象は、新しく作る dev ではなく、現行のバケットになる。実装前に次の3か所を揃える。

- #161 の本文を、「prd バケットを作成する」から「現行の `jp-power-grid-dev` に掛ける」に直す。
  JMA の `raw/jma/forecast/office=` が最優先（取り戻せない）。JEPX などのプレフィックスは本文のとおり。
- `CLAUDE.md` の「dev に掛ける」を、移行手順の9で「prd（現行バケット）に掛ける」に直す。
- 新しい dev バケットには、ロックを掛けない。dev は壊して作り直せることが目的なので、上書きと削除を妨げない。

ロックは上書きも禁止する（#161）。分離後の dev から、`jma-pipeline.yml` や管理用ワークフローが prd の
ロック済みプレフィックスの下に書き込む設計にはしない。固定キーのログとマニフェストを、プレフィックスの外に
置く規則（`CLAUDE.md`）は、そのまま守る。

## 移行手順

各段階は、前の段階が終わらなくても、既存の定期実行には影響しない。

1. **コード改修**（カタログからバケットを導出し、`VOLTLAKE_CATALOG` で切り替え）。既定値が現行の値なので、
   挙動は変わらない。リテラルの再混入を防ぐテストを追加する（`tests/test_no_container_literals.py` と同じ形で、
   `jp-power-grid-dev` と `"dlh_dev"` が決まった定義箇所以外に現れたら失敗する）。
2. **dev バケットの作成と、トークンの発行。** `.pyiceberg.yaml` に dev カタログを追加する。
3. **`jma-pipeline.yml`（手動起動）と、管理用ワークフロー（第6節。`provision-*`、Iceberg の保守、障害対応）を
   追加する。** WSL を dev に切り替える前に用意する。この2つも、`jepx-pipeline.yml` / `occto-pipeline.yml` と
   同じ `concurrency` グループ `dlh-dev-catalog` に入れる（既知のリスク）。
4. **WSL の `.env` を dev に切り替える。** 新しいトークンと `VOLTLAKE_CATALOG` を設定し、
   WSL の旧カタログ DB を退避する。dev のカタログは、`provision-*` で空から作る。
5. **dev に Raw をコピーして（取込ログの処理済みフラグをリセット）、Bronze 以降を再構築する。** 動作確認が目的。
6. **旧トークンを再発行する。** GitHub Secrets と、必要なら `.env` の読み取り専用トークンを更新する。
7. **既定値をなくす**（第2段階）。ワークフローは、すでに `VOLTLAKE_CATALOG` を明示している。
8. （別手順）`DEV_R2_*` を `PRD_R2_*` に改名する。
9. ドキュメントの更新: README、`CLAUDE.md`（「Where the dev loop runs」「Scheduled collection」
   「JEPX pipeline」。`restore-catalog --force` が手動実行の前に必要、という規則は dev では不要になり、
   JMA の Bronze / Silver が手動である、という記述は Actions の手動起動に変わる）。あわせて、
   Bucket Lock の対象が現行バケットであることを、`CLAUDE.md` と #161 に反映する（第7節）。

#140（電力需給オーケストレーター）と、北陸・東北・中国・四国の prd への定期実行は、この手順の完了後に
行う（第4節）。

## 検討した代替案

- **同じバケットで、プレフィックスだけを分ける。** Iceberg のテーブルの場所は絶対パスで、カタログ DB も共有され、
  トークンの範囲でも分けられない。却下。
- **dev を作らず、WSL を読み取り専用にする。** 手元で書き込みの検証ができなくなる。却下。
- **バケットをコピーして、名前を `-prd` に直す。** 事実3のとおり、メタデータが壊れる。Raw から再構築する手間と
  リスクがあるわりに、得られるのは名前の整合だけ。今回は見送り。
- **環境変数を、バケットとカタログの2つにする。** 食い違いが起きうる。事実2の仕組みで、1つに畳める。却下。
- **WSL に prd 用の `.env.prd` を置き、手動実行に使う。** 境界がトークンから規約に移り、この設計の目的を
  損なう。JMA の Bronze / Silver については却下（Actions の手動起動にする）。

## 未決事項

- prd の読み取り専用トークンを、WSL に置くかどうか。置かない場合、prd のデータの確認は、
  Actions のログか、手動でトークンを使う操作になる。
- ダッシュボード（`src/dashboard/queries.py` の gold の場所）は、dev と prd のどちらを読むか。
- 北陸、東北・中国・四国のソースが過去分を再取得できるか（4の「そのほか」）。更新が止まる前に確かめる。
- JMA 以外の6つの Raw モジュールが、バケット名に依存しないか。
- 管理用ワークフローで、どのコマンドを `choice` の選択肢にするか。`--delete` や `--force` を伴うものを、
  どう明示させるか（第6節）。

## 既知のリスク

- **この設計は、Actions の cron が間引かれる問題を解決しない。** JMA の取りこぼしの対策は、#178 の Worker か、
  別途検討する実行基盤の移行で行う。
- **取込ログへの書き込みは、重なっても行が消えない。** `jma-pipeline.yml` は取込ログを書き換える。
  `jma-forecast.yml`（取得）、`jepx-pipeline.yml`、`occto-pipeline.yml` も同じログを書き換えるが、#210 で
  全ての書き込みが条件付き書き込み＋再試行になったので、JMA の取得時間帯を避ける必要は無い。
- **`jma-pipeline.yml` に、`jma-forecast.yml` と同じ `concurrency` グループを使ってはならない。** GitHub は
  グループごとに待機中の実行を1つしか持たず、新しい実行が来ると、古い待機中の実行をキャンセルする。
  Worker が10分ごとに起動する取得が、手動起動した Bronze / Silver を、気づかないうちに取り消す。
- **カタログ DB（`latest.db`）の競合は、`concurrency` グループ `dlh-dev-catalog` の共有で、構造的に防ぐ（#212 で実装済み）。**
  カタログを復元してバックアップするワークフローは、重なると互いの進行を巻き戻して、次の実行の `restore-catalog` が
  「ストレージより古い」と判断して止まる。`jepx-pipeline.yml` と `occto-pipeline.yml` は、すでにこのグループに
  入っている（`cancel-in-progress: false`）。**新しく作る `jma-pipeline.yml` と管理用ワークフローも、このグループに入れる。**
  そうすれば、時間帯を避ける運用規則は要らない。待機中の実行が1つに限られる点は残る。取り消しが起きうる場面と、
  その害は次のとおり。
  - 定期の JEPX / OCCTO が待機中のときに別の起動が来ると、待機中の側が取り消される。JEPX は年度ファイルをまるごと
    再公開し、OCCTO は直近7日を毎回取り直すので、次の定期実行で取り戻せる。
  - 手動の起動が待機中のときに定期の実行が来ると、手動の起動が取り消される。取り消しは Actions の画面に見える。
    手動の起動は、やり直せばよい。
  - `jma-forecast.yml` は、カタログに書かない（Raw の取得のみ）ので、このグループには入れない。
  なお、この共有は #159（共有カタログへの移行）が結論を出して、カタログ DB の復元が不要になるまでの手当てである。
  dev の `dlh_sandbox` は WSL からだけ書くので、このグループの対象外である。
- 環境変数の既定値が prd の間（第1段階）は、**`VOLTLAKE_CATALOG` を設定せずに、prd に書ける認証情報で
  実行すると、prd に書く。** 防御はトークンの範囲に依存する（3）。トークンの切り替えが済むまでは、
  この防御は効かない。第2段階で既定値をなくして閉じる。
- dev に JMA の過去データがない。prd からのコピーが済むまでは、JMA に関する開発の検証はできない。
- 名前の食い違い（prd が `-dev`）は、受け入れる。ドキュメントで明示する。
