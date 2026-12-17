# JMA 予報の取得元を防災情報 XML フィードへ移す

Status: approved

関連: issue #225（調査と決定）、#207（随時修正は収集しない）、#203（Worker 直接取得が安定したら dispatch を外す）、
#179（Bronze / Silver の定期実行）、`docs/plan_jma_weather_forecast.md`、`docs/design/jma-worker-raw-scrape.md`。

## 背景

予報 JSON API は最新分しか残さず、発表を取り逃すと戻せない（2026-11-02 の 11:00 発表を逃した）。
気象庁の防災情報 XML の PULL 型フィードのうち長期フィード（`regular_l.xml`）は、実測（2026-12-05）で
**6 日 23 時間 50 分**分（9,462 件、約 4.6 MB）を保持している。公式 FAQ も「過去７日間程度」で、ただし保存は約束されていない。
このため、取りこぼしを次の実行で取り戻せる。VPFD51 には随時発表も流れる。

## 決めたこと

- **取得元を XML に移す**。数日間の並行取得による検証はしない（ユーザー決定）。ただし切替前に、既存の JSON 由来の silver と
  同じキーの行を 1 回だけ突き合わせる（下の「確認」）。
- **対象は今の `JMA_OFFICES` の 10 官署**だけ。フィードは 56 官署分を流している。
- **既存の JSON 由来の行は残し、XML 由来の行を同じ bronze / silver に追記する**。JSON と XML が同じキー
  `(area_name, forecast_date, source_kind, report_datetime)` の行を作っても、silver は `ingestion_time` の新しい方を採る。
- **Raw は XML を無加工で保存し、Bronze で今と同じ縦持ちの文字列行に変換する。Silver は、同点の選び方（下の「訂正」）だけを直す。**
- この PR では **JSON の取得は止めない**（Worker、`jma-forecast.yml`、`scrape-jma-forecast`、`run-jma-orchestrator` はそのまま）。
  止めるのは次の PR（#203）。

## 設計

### Raw: `src/pipeline/raw/source_to_raw_jma_xml.py`

- フィードの `<id>` のファイル名 `{YYYYMMDDHHMMSS}_{n}_{データ種別}_{官署コード6桁}.xml` から、データ種別が `VPFD51` /
  `VPFW50` で、官署が `JMA_OFFICES` にあるものだけを選ぶ。ファイルの URL は**フィードの href ではなくファイル名から組み立てる**
  （フィードが別ホストを指しても取得しない）。
- 保存先は `raw/jma/forecast_xml/office={官署コード}/{元のファイル名}`。ファイル名が発表ごとに一意なので、**同じキーを書き直さない**
  （R2 Bucket Lock と両立する）。本文は無加工。
- 取得済みの判定は ingestion log（dataset `jma_forecast_xml`）の `file_path`。保存後に `append_ingestion_log_entry()` で記録する。
  ストレージにあるのにログに無いファイル（保存とログの間で止まった実行）は、取得も書き直しもせず、ログだけ足す。
- 各ファイルは `reject_html_body()` を通し、整形式の XML で、ルートが `<Report>`（フィードは `<feed>`）であることを確認してから保存する。
  1 件の失敗は続行し、結果に `failed` を残す。**フィードそのものが取れない場合は例外**（空の結果は「新着なし」と読めてしまう）。
- 取得間隔は 1 秒。初回の追いつきは約 370 ファイル（約 35 KB / 件）。1 日あたり数十 MB で、IP 遮断の 10 GB/日には遠い。

### Bronze: `src/pipeline/bronze/jma_xml_flatten.py`

`flatten_xml_report(xml_text, office_code)` が、JSON の `flatten_forecast()` と同じ行（`BRONZE_COLUMNS`）を返す。
`Head/InfoKind` が `府県天気予報` なら block `0`、`府県週間天気予報` なら block `1`、それ以外は `ValueError`。

| XML | 要素名 | 備考 |
|---|---|---|
| VPFD51 天気（`WeatherCode`） | `weatherCodes` | `area_code` = 一次細分区域（例 130010） |
| VPFD51 天気（`WeatherForecastPart/Sentence`） | `weathers` | 全角スペース区切りの文をそのまま |
| VPFD51 風 / 波 | `winds` / `waves` | 同上 |
| VPFD51 `降水確率`（6 時間） | `pops` | |
| VPFD51 `朝の最低気温` / `日中の最高気温` | `temps` | `area_code` = 地点コード（例 44132）。`time_define` が 00:00 / 09:00 になり、silver の時刻選択に合う |
| VPFW50 `天気` / `降水確率` / `信頼度` | `weatherCodes` / `pops` / `reliabilities` | |
| VPFW50 `最低気温` / `最高気温` | `tempsMin` / `tempsMax` | |
| VPFW50 `…予測範囲`（上端 / 下端） | `tempsMin|MaxUpper` / `…Lower` | 同じ Type の 2 つの Property を `type` 属性で見分ける |

- 値は `refID`（= `TimeDefine` の `timeId`）で時刻に対応づける。「値なし」は `''`（JSON と同じ）。
- 3 時間ごとの天気・風・気温と平年値は、silver に列が無いので読まない（Raw に残るので後から足せる）。
- `series_index` は、行を出した `TimeSeriesInfo` だけに 0 から番号を振る。silver は参照していないが、JSON の番号付けに合わせる。
- `source_to_bronze_jma_forecast.py`: キーが `.xml` なら XML、それ以外は JSON として変換する。取り込み対象は、ingestion log の
  `jma_forecast` と `jma_forecast_xml` の未処理分の和集合。`office_code_from_key` は XML のキーでもそのまま使える。

### CLI と定期実行

- `scrape-jma-xml [--bucket] [--feed {long,high-frequency}]`（既定 `long`）。失敗した報があれば終了コード 1。
- `.github/workflows/jma-xml.yml`: 05:20 / 11:20 / 17:20 JST と、追いつき用の 18:30 JST（`schedule` のみ、Raw のみ）。
  GitHub の `schedule` が間引かれても、次の実行が 7 日分の窓から未取得分を取る。`concurrency: jma-xml`。

### 訂正（`InfoType` = `訂正`）

訂正電文は、元の発表と**同じ `ReportDateTime`** で、別のファイルとして流れる（実データに 4 件、2026-11-28〜12-01）。
同じ Bronze の実行で両方を読むと `ingestion_time`（実行ごとに 1 つ）が同点になり、Silver の
`ORDER BY ingestion_time DESC` ではどちらが残るか決まらない。**実データでは、訂正のあった 12 キー中、Silver の代表地点にあった
5 キーのうち 3 キーで古い発表の値が残った**（広島 11/28 11:00 報の最高気温 18 → 19 の訂正など）。

直し方: `_latest_per_key()` の並びを、次の順にする。
1. `ingestion_time DESC`（後の実行で読んだ版は今までどおり勝つ）
2. **XML を JSON より先**に置く。2026-11-27〜12-04 の 355 報（両方に残っていた報）で、JSON のスナップショット 1 件ごとに、
   取得より前に生成された XML の最新版と比べた 30,262 件の比較では、**JSON が古い値を持っていたのは 1 件**
   （広島の 2026-11-28 11:00 報の最高気温。訂正の 71 秒後に取得した JSON が、まだ訂正前の 18 を持っていた）で、
   **JSON が XML より新しかった例は 0 件**だった。この範囲の観測に基づく規則で、すべての報や将来のフィードの欠落について
   保証するものではない（XML の取得が長く止まって版が欠ければ、JSON にしか無い新しい版が、同じ実行で読んだ古い XML に負けうる。
   その場合は、JSON を止める次の PR の前に、取得の失敗通知で気づく）。
3. 同じ種類どうしでは、キーの中の時刻が後の方。JSON は `ingested_at=`（取得時刻）、XML はファイル名の先頭 14 桁（生成時刻、UTC）。
4. 最後に `source_data` そのもの。

### 利用条件

出典: https://xml.kishou.go.jp/considerationforxml.pdf（令和 2 年 9 月 1 日）、https://www.data.jma.go.jp/developer/ryuui.pdf（平成 29 年 3 月 3 日）。
二次利用は原則制限なしで商用も可。**出典に気象庁を明記**し、編集・加工したらその旨と編集責任を明記する。
予報の値を書き換えて他者に提供するのは予報業務（気象業務法第 17 条、許可制）。この PR は XML を無加工で保存し、Bronze で
値を変えずに並べ替えるだけで、第三者への提供はしない。2026-12-17 に両 PDF を読み直し、上の内容から変わっていない
(気象庁ホームページ全体は「公共データ利用規約(第1.0版)」準拠)。

## タスク

- [x] Raw の取得処理と ingestion log 記録
- [x] XML → Bronze の変換と、取り込み対象への追加
- [x] CLI `scrape-jma-xml`
- [x] ワークフロー `jma-xml.yml`
- [x] 単体・e2e テスト（XML の Raw → Bronze → Silver）
- [x] 実データでの 1 回の突き合わせ（下の「確認」）
- [x] 訂正が発表に勝つように Silver の同点の選び方を直す

## 受け入れ条件

1. `scrape-jma-xml` が、フィード内の VPFD51 / VPFW50 のうち、10 官署の未保存分だけを保存し、同じキーを書き直さない。
2. 保存した XML は無加工で、各ファイルが ingestion log に 1 行ずつ残る。
3. Bronze が XML を取り込み、既存の silver（変更なし）が `daily` / `pop` / `temp` に正しい値を作る（e2e で確認）。
4. 既存の JSON の経路（取得、Bronze、Silver、Worker）の挙動とテストが変わらない。
5. フィードが取れないとき、または 1 件でも失敗したときは終了コード 非 0。
6. 同じ報の訂正は、同じ実行で読んだ発表に勝つ（行の並び順に依らない）。
7. `uv run nox` が全成功。

## 範囲外（次の PR）

- JSON の取得を止める: Worker の JMA cron と dispatch を外し（手作業の `wrangler deploy`）、`jma-forecast.yml` を整理する（#203）。
- `run-jma-orchestrator` の Raw ステップを XML に切り替える。#207 を更新する。
- 3 時間ごとの天気・気温、平年値、官署の追加。Bronze / Silver の定期実行（#179）。

## 確認

- 単体・e2e: `tests/pipeline/raw/test_source_to_raw_jma_xml.py`、`tests/pipeline/bronze/test_jma_xml_flatten.py`、
  `tests/e2e/test_jma_xml_e2e.py`、`tests/cli/commands/test_jma.py`。
- 実データ（2026-12-05 実施）: `scrape-jma-xml`（372 件、2 回目は 0 件保存・372 件スキップで冪等）→ bronze（88,881 行）→ silver。
  Bronze で、JSON 由来と XML 由来の**同じ発表**（355 報）を、同じキーで比べた:
  - 一致した行 23,263。値が食い違った 18 行は、すべて**同じ報に複数の版（発表と訂正）がある**ことが原因で、写像の誤りは無かった。
    要素名・地域コード・時刻・降水確率・天気コードに不一致は無い。
  - XML にあって JSON に無い行は 0。JSON にあって XML に無い行 411 は、すべて「報の当日 00:00 の最低気温」で、
    Silver はこの値を使わない（`temp_min_c` は報の当日は NULL。JSON のみの期間 367 行・XML の期間 160 行ともに全て NULL）。
    JSON をやめても Silver は変わらない。
  - 訂正の実例が 4 件見つかり、上の欠陥を見つけた。直した後に Silver を作り直し、代表地点にある訂正 4 キーがすべて訂正後の値になった。
- 初回の取得で 1 件が失敗した（ingestion log への書き込み中に回線が切れた）。2 回目は 372 件すべてを記録済みとして飛ばし、重複は出なかった。

## 実装メモ

- 当初は「Silver は変えない」としたが、実データの確認で、訂正が発表に負ける場合があると分かり、Silver の同点の選び方だけを直した
  （`bronze_to_silver_jma_forecast.py` の `_latest_per_key()`。各ピボットが `source_data` を持ち回る）。
- 第 1 回のレビュー後に入れた変更で、第 2・3 回で Codex の指摘を受けて直した（下の「レビュー指摘」）。

## レビュー指摘

### 第1回 (2026-12-05) — Codex: approved / Status: approved
ゲート: `uv run nox` 全成功 (1144 passed)

指摘なし。受け入れ条件 1〜6 はコードとテストで確認された（条件 3 は e2e、条件 6 は nox）。

未検証: 実データでの突き合わせ（上の「確認」）。`(area_name, forecast_date, source_kind, report_datetime)` が JSON 由来の行と一致する行での値の比較と、訂正電文の実例。
e2e は、JSON の行と XML の行が同じキーを作ったとき ingestion_time の新しい方が採られることまでは検証していない。**`/ship` の前に実データで確認する。**
Codex の全出力: `/tmp/tmp.5Qb3jljpPb.codex-review.md`

### 第2回 (2026-12-05) — Codex: changes-requested / Status: changes-requested
ゲート: `uv run nox` 全成功 (1153 passed)。対象は、第 1 回の後に実データで見つけた「訂正が発表に負ける」欠陥の修正（Silver の同点の選び方）。

| # | 重要度 | 箇所 | 指摘（要約） | 対応 |
|---|---|---|---|---|
| 1 | blocking | src/pipeline/silver/bronze_to_silver_jma_forecast.py:138 | `source_data DESC` は JSON と XML の間では「新しい版」を意味しない。同点のとき `forecast_xml` が `forecast/` より大きいというだけで XML が勝ち、JSON の方が新しい版でも負ける | 対応済（第 3 回で確認待ち）: 並びをキーの中の時刻（JSON の `ingested_at=`、XML のファイル名の生成時刻）にした。両方向のテストを追加（JSON が新しい / XML が新しい） |

> "When a JSON snapshot and an XML report for the same silver key have the same `ingestion_time`, the XML path sorts higher because `forecast_xml` sorts above `forecast/`, regardless of the JSON snapshot's `ingested_at` timestamp."

未検証: 修正後の Silver 再構築の結果（実データ）。Codex はサンドボックスで再現できないため、報告された結果として扱った。
Claude の見解: 指摘に同意する。理由は、第 1 回の設計書が「JSON と XML が同点なら XML が勝つ」と書いていて、それを根拠づけるものが無かったため。
JSON のキーの時刻は取得時刻、XML のファイル名の時刻は生成時刻で意味は違うが、どちらも「その時刻の状態」なので大小で比べられる。
Codex の全出力: `/tmp/tmp.p3eXO7dYYq.codex-review.md`

### 第3回 (2026-12-05) — Codex: changes-requested / Status: changes-requested
ゲート: `uv run nox` 全成功 (1155 passed)。対象は第 2 回の指摘への対応（キーの中の時刻で同点を決める）。

| # | 重要度 | 箇所 | 指摘（要約） | 対応 |
|---|---|---|---|---|
| 1 | blocking | src/pipeline/silver/bronze_to_silver_jma_forecast.py:138 | 「JSON のスナップショットは取得時刻の最新を持つ」という前提が強すぎる。JSON API が XML より遅れていれば、後で取得した古い JSON が、先に生成された新しい XML に勝つ | 対応済: 実データで検証し、指摘どおり遅れが実在した（30,262 件中 1 件、71 秒）。時刻比較をやめ、同点では XML を JSON より優先し、同じ種類どうしだけ時刻で比べる。並びを変えたテストを追加 |
| 2 | advisory | 同上 | `ingested_at=` の形が違う JSON キーは、時刻が空文字になり XML に負ける | 対応不要: XML 優先に変えたので JSON と XML の比較にキーの時刻は使わない。JSON どうしでは空文字は `source_data` に落ちる。キーの形は固定 |
| 3 | advisory | tests/pipeline/silver/test_jma_forecast_correction.py:142 | 「JSON が先」のケースは修正前でも通る（修正前も XML が勝つため）で、新旧を区別できない | 対応済: テストを作り直した。XML 優先を「JSON の取得が後でも先でも」「行の並びが両方向でも」確かめ、JSON どうしの時刻順も両方向で確かめる。修正前の実装では失敗することを確認した |

> "A JSON snapshot fetched at T could contain an older version than an XML report generated at G < T."

未検証: JSON API の遅れの原因（キャッシュか更新の遅延か）。1 件しか見つかっておらず、71 秒という大きさだけが分かっている。
Claude の見解: 指摘 1 に同意する。手元のデータで確かめたところ、指摘どおりの事例が実在した。第 2 回の修正は、根拠の弱い前提（JSON の取得時刻 = その時点の最新）に立っていた。
JSON が XML より新しかった例は 0 件なので、XML を優先するのが、データに合う。
Codex の全出力: `/tmp/tmp.XkVnI3XqlO.codex-review.md`

### 第4回 (2026-12-05) — Codex: approved / Status: approved
ゲート: `uv run nox` 全成功 (1159 passed)。対象は第 3 回の指摘への対応（同点では XML を JSON より優先する）。

blocking なし。第 3 回の指摘は、XML 優先の規則と、並びを両方向で確かめるテストで解消した。

| # | 重要度 | 箇所 | 指摘（要約） | 対応 |
|---|---|---|---|---|
| 1 | advisory | docs/design/jma-xml-feed.md:78、src/pipeline/silver/CLAUDE.md:3、コードのコメント | 「JSON が XML より新しかった例は 0 件」が、確認した範囲（355 報、約 1 週間）より広く読める | 対応済: 3 か所とも、観測した範囲と件数を添え、保証ではないと書いた |

未検証: Codex は実データの確認とゲートを再現していない（報告された結果として扱った）。
Codex の補足: 同じ実行で、古い XML と新しい JSON が読まれると、古い XML が勝ちうる。ただし、手元のデータには該当例が無く、コードと証拠からは成立を示せない。→ 上の本文に、前提と、気づく手段を明記した。
Codex の全出力: `/tmp/tmp.oOSCTIsiDC.codex-review.md`
