# OCCTO 系統情報サービスのエリア別需要実績を取り込む(occto_area_demand_actuals)

Status: implemented (2026-12-15)

関連: issue #141(九州の需要実績。九州電力送配電は規約でプログラムによる取得を禁止)、
`docs/architecture/data_model.md` §3、`docs/design/area-supply-demand.md`(改訂を差分で持つ bronze の先例)、
`docs/design/supply-demand-scheduled-pipeline.md`(定期実行)。

## 背景

九州の需要実績は九州電力送配電のサイトにあるが、同社の規約がプログラムによるデータ取得を禁じている
(data_model.md §3 末尾、#141)。**kyuden.co.jp には一切アクセスしない。** 代わりに、電力広域的運営推進機関
(OCCTO)の「系統情報サービス」が公開する需要実績を使う。1 ファイルに 10 エリアすべてと 10 エリア計が
1 時間単位で入っているので、九州だけでなく全エリアをそのまま取り込む。

出典: **電力広域的運営推進機関 系統情報サービス**(`https://occtonet3.occto.or.jp/public/dfw/RP11/OCCTO/SD/LOGIN_login`)。
silver は縦持ちへの変換・型付け・10 エリア計の除外という加工をしている。

## 取得元の調査(2026-12-15)

### 利用条件と robots.txt

- 利用条件は「系統情報サービス・広域予備率 Web 公表システムのご利用に際して」
  (`https://www.occto.or.jp/assets/keitoujouhou/files/0.keitou_webkohyo_menseki.pdf`)。
  コンテンツは**出典を記載すれば自由に利用でき**、編集・加工した場合はその旨も記載する。
  **自動取得や連続アクセスを禁じる条文はない。** ほかに「CSV の仕様を予告なく変更することがある」
  「公表値は過去にさかのぼり修正することがある」「修正前の実績は提供しない」とある。
- 画面(メニュー、需要実績(日別)、情報ダウンロード)にも、自動取得を禁じる表示はなかった。
- **robots.txt は確認できなかった**: `https://occtonet3.occto.or.jp/robots.txt` は 3 回とも接続リセット
  (curl exit 56)、`https://www.occto.or.jp/robots.txt` は 404 の HTML ページ。どちらも制限を示すものは得られていない。
- ログイン画面・同意画面はない(メニューの「ログイン」は事業者向けで、公表画面は不要)。

### CSV を得るまでの流れ

画面は 公表 → ダウンロード情報 → CSVダウンロード → 情報ダウンロード(`CF01S010C`)→ エリア・広域ブロック情報タブ
→ 需要実績・日別。同じデータは 公表 → 需給関連情報 → 需要実績参照 → 需要実績(`CC01S042C`)でも見られる。

1 回の取得は 1 セッション(Cookie)で **5 リクエスト**:

1. `GET  /public/dfw/RP11/OCCTO/SD/LOGIN_login` — セッションを作る。これを省くと 3 の応答が
   `returnCode: "2"`、`interceptorErr: 一定時間操作が行われなかったため、タイムアウトが発生しました…` になる(HTTP は 200)。
2. `POST /SD/CF01S010C?fwExtention.pathInfo=CF01S010C&fwExtention.prgbrh=0` — 情報ダウンロード画面を開く。
3. `POST /SD/CF01S010C`(ヘッダ `sdReqType: AJAX`)`fwExtention.actionType=reference`、`actionSubType=print`
   — 確認(「CSVを保存します。よろしいですか？」)。JSON の `bizRoot.header.requestToken` を返す。
4. 同じく `actionSubType=ok`、`requestToken` を付ける — 検査。`downloadKey` と新しい `requestToken` を返す。
5. 同じく(AJAX ヘッダなし)`actionSubType=download`、`requestToken` と `downloadKey` を付ける — CSV 本体
   (`Content-Disposition: attachment; filename=<時刻>_需要実績(日別).csv`)。

フォームの値: `tabSntk=1`(エリアタブ)、`areaDataKnd=12`(需要実績・日別)、`areaNngpFrom` / `areaNngpTo`
(`YYYY/MM/DD`)、エリアのチェックボックス `hkd=01 thk=02 tko=03 chb=04 hkr=05 kns=06 cgk=07 skk=08 kys=09 oki=10`
と `areaSum=11`(10 エリア計)。3 と 4 の JSON は、HTTP 200 のまま `returnCode` / `errMessage` / `interceptorErr`
でエラーを返すので、それを見て止める。

### 形式(実データで確認)

- 文字コード **CP932**、BOM なし、改行 **LF**。
- 1 行目が列名: `年月日,時間帯,北海道,東北,東京,中部,北陸,関西,中国,四国,九州,沖縄,１０エリア計`
  (`１０` は全角数字)。エリアの並びは北から南、最後が 10 エリア計。
- 1 日 26 行: 時間帯 `00:00～01:00` … `23:00～24:00` の **24 行(開始時刻 0-23、終了 1-24)**、続いて
  `日電力量(MWh)` と `日最大電力(MW)` の 2 行。
- 毎時の値は電力消費量(MWh)。小数あり(北陸 `2501.5`、関西 `12136.489` など。エリアによって桁が違う)。
- 期間指定で複数日を 1 ファイルに入れられる。7 日(2026-12-07..13)で見出し 1 行 + 182 行。
- **未公表の日を範囲に含めてもエラーにならず、その日の行がないだけ**(2026-12-15 夜に 12/14..12/15 を指定して 12/14 の
  26 行のみ)。
- 遡れる範囲: 画面の表示で **2024/04/01 〜 前日**(2026-12-15 時点で `(2024/04/01〜2026/12/14)`)。
  年間・月間の需要実績は別の種別(`areaDataKnd=10/11`)で、今回は使わない。

フィクスチャ: `tests/fixtures/occto_area_demand_actuals/` に 1 日分(2026-12-13)と 7 日分を、取得したバイト列のまま置く。

## 設計

データセット名 `occto_area_demand_actuals`。Raw → Bronze → Silver。

### Raw

`src/pipeline/occto/source_to_raw_occto_area_demand_actuals.py`。`BaseHttpScraper` を継承し、`scrape(from_date, to_date)`
が上の 5 リクエストを順に送る。

- リクエストの間に間隔を置く(既定 2 秒、`request_interval_seconds`)。連続で叩かない。テストでは 0。
- `print` / `ok` の JSON を検査し、`returnCode != "0"`、`errMessage`、`interceptorErr`、トークンの欠落で例外にする。
- 本体に `reject_html_body()` を呼ぶ。
- 1 回の要求は 31 日まで(サーバー側の上限は未確認。7 日は確認済み)。それより長い範囲は CLI が断る。
- 実コードでの確認(2026-12-15 23:5x JST、保存はメモリのみ): 12/09..12/15 を要求して 9.9 秒、未公表の 12/15 を除く 6 日 156 行。
- キー: `raw/occto/area_demand_actuals/target_range=<from>_<to>/ingested_at=<UTC>/demand_actuals_daily_<from>_<to>.csv` と
  `metadata.json`。範囲が毎日ずれるので内容は毎回変わり、sha256 によるスキップ(manifest)は持たない。キーは毎回新しく、
  上書きはしない。
- 取り込みログ: `append_ingestion_log_entry(dataset="occto_area_demand_actuals", snapshot_date=取得日(JST),
  scope_prefix=".../target_range=<from>_<to>/")`。

### Bronze

`bronze.occto_area_demand_actuals`。全列 string、横持ちのまま。

- 列: `target_date`(ISO に正規化)、`time_slot`(時間帯の文字列を NFKC で正規化。`00:00～01:00` → `00:00~01:00`。
  `～` は cp932 で U+FF5E、shift_jis で U+301C に読まれるので、U+301C も `~` にそろえる)、`hokkaido` … `okinawa`、`ten_area_total`。
  キーは (`target_date`, `time_slot`)。**毎時 24 行も日計 2 行も 10 エリア計も持つ**(取得したものを落とさない)。
- 列は見出しの名前で対応づける(NFKC 正規化して比較するので `１０` と `10` の違いは吸収)。必要な列がなければ失敗、
  知らない列は警告して無視する。時間帯が毎時の形でも既知の日計 2 種でもない行は失敗にする(CSV 仕様の変更を黙って取り込まない)。
- 公表値は後から修正されるので、area_supply_demand と同じく**新しい行か値が変わった行だけ追記**する。修正の履歴は bronze に残り、
  silver が最新を取る。差分の判定は `common/revision_diff.py` に切り出し、area_supply_demand と共有する。
- テーブルがなければ `provision_table()` で作る(HJKS と同じ。初回の手作業をなくす)。

### Silver

`silver.occto_area_demand_actuals`。縦持ち、1 行 = 対象日 × 時 × エリア。

| 列 | 型 | 内容 |
|---|---|---|
| target_date | date | 対象日(キー、パーティション year) |
| hour_of_day | int | 時間帯の開始時(0-23、キー) |
| area | string | エリアコード(キー): hokkaido, tohoku, tokyo, chubu, hokuriku, kansai, chugoku, shikoku, kyushu, okinawa |
| delivery_datetime | timestamptz | 時間帯の開始時刻(JST) |
| demand_mwh | double | 1 時間の電力消費量(MWh)。1 時間値なので数値上は平均 MW と同じ |

- 毎時の 24 行だけを使い、(`target_date`, `time_slot`)ごとに `ingestion_time` が最新の行を取ってから縦持ちにする。
- **10 エリア計と日計 2 行は silver に持たない**(エリアの和と、毎時値からの集計で出せる)。bronze には残る。
- 書き込みは対象日の窓置換(`write_window_replace`)。`--from-date` / `--to-date` がなければ bronze にある全日付。

### CLI

`src/cli/commands/occto_area_demand.py` に CommandSpec を 3 つ(`src/main.py` は触らない):

- `scrape-occto-area-demand-actuals [--from-date] [--to-date]`(既定 D-7..D-1、JST)
- `ingest-occto-area-demand-actuals-raw-to-bronze [--object-key]`
- `ingest-occto-area-demand-actuals-bronze-to-silver [--target-date | --from-date --to-date]`
- `run-occto-area-demand-actuals-orchestrator [--from-date] [--to-date]`(2026-12-28 から。上の 3 つを 1 つの run id で動かし、`metadata.pipeline_run_log` に記録する。定期実行はこれを使う)

バケット名・カタログ名は `cli.defaults` から取り、コードに書かない。

## 定期実行

新しい workflow は作らず、`supply-demand-pipeline.yml` に 1 ステップ足す(`dlh-dev-catalog` の concurrency を共有するため)。
既存の 2 ステップのあと、カタログのバックアップの前。前のステップが失敗しても走る(取得元が別)。範囲は既存と同じ
D-7..D-1(`steps.target.outputs.from/to`)で、silver もその範囲だけ置き換える。

- 増える時間の見積もり: 同じジョブの area_supply_demand のステップが 12 コマンドで 222 秒(2026-12-14 の定期実行)、
  1 コマンド約 18 秒。今回は 3 コマンドと取得の約 10 秒(WSL から実コードで 5 リクエスト 9.9 秒、2026-12-15)で
  **1 回 60〜70 秒、月 30 回で約 30〜45 分**。ジョブは 1 つなので課金の切り上げは増えない。アカウントの無料枠
  2,000 分/月(#275)の約 2%。

### マージ後の手動実行(2026-12-16)

`workflow_dispatch`(run 49575123483、main の 5555f1a、00:23 JST 開始)で全ステップ成功、ジョブ全体 10 分 15 秒。

- **GitHub Actions のランナーから occtonet3.occto.or.jp に届いた**(403 も接続拒否もなし)。
- OCCTO のステップは **55 秒**(見積もり 60〜70 秒)。scrape は uv の起動込みで約 16 秒。
- 範囲 2026-12-09..12-15 を要求し、raw は 15,552 bytes。12-15 は未公開で CSV に無く(深夜 0 時台の実行)、
  bronze は 6 日 × 26 行 = 156 行、silver は 6 日 × 24 時間 × 10 エリア = 1,440 行。bronze・silver のテーブルは
  この実行で作られた。
- silver の初回は PyIceberg の「Delete operation did not match any records」警告が出る(空のテーブルなので想定どおり)。
- 初回の `schedule` の実行は下の節。

### 過去分のバックフィル(2026-12-16)

2024-04-01..2026-12-08 を、暦月ごと(最後は 12-01..12-08)の 33 回に分け、5 分間隔で手元から
`scrape-occto-area-demand-actuals` した(00:40〜03:27 JST、raw のみ)。33 回すべて成功、1 か月分は約 73〜81 KB。
取り込みは次の `schedule` の実行に任せ、silver の全期間だけを手元で作り直した。

- `restore-catalog --force` のあと `ingest-occto-area-demand-actuals-bronze-to-silver --from-date 2024-04-01 --to-date 2026-12-15`。
- silver は **237,360 行**(989 日 × 24 時間 × 10 エリア)。`(target_date, hour_of_day, area)` の重複、240 行でない日、
  `demand_mwh` の null はいずれも 0。

### 初回の `schedule` の実行(2026-12-16)

run 49762453822(main の 3691518、18:18 JST 開始。起動予定は 05:40 JST)で全ステップ成功、ジョブ全体 約 13 分。

- OCCTO のステップは 5 分 46 秒。バックフィルの raw をまとめて取り込んだ回なので、通常より長い。
- bronze は未処理の 34 ファイル(バックフィル 33 + この回の 12-09..12-15)を古い順に取り込み、計 **25,558 行**。
  この回のファイルは 182 行中、新規の 26 行(12-15)だけ。
- silver はいつもどおり D-7..D-1(12-09..12-15)の 1,680 行を置き換えた。

## 今回やらないこと

- 年間・月間の需要実績(`areaDataKnd=10/11`)、需要予想・ピーク時供給力など、同じ画面の他の種別。
- gold・分析への組み込み。→ 2026-12-30 に `gold.occto_area_demand_daily` を作った(`docs/design/gold-dbt.md`)。
