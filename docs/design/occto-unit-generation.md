# OCCTO ユニット別発電実績: 取得手順と設計判断

コードを読むだけでは分からない、取得元の性質と判断の理由をまとめる。運用は `docs/pipelines/occto.md`、
定期実行は `docs/design/occto-scheduled-pipeline.md`。

## 取得手順

「発電情報公開システム」(`https://hatsuden-kokai.occto.or.jp/hks-web-public/`)に、ブラウザなしの
`requests.Session` で次の順にアクセスする。

1. `GET /home`: セッション(`JSESSIONID`)を受け取る。
2. `POST /disclaimer-agree/next`(`agreed=0`): 免責事項に同意する。
3. `POST /info/hks/search`: 検索を実行する。
4. `GET /info/hks/downloadCsv`: CSV を取得する。

- **同意の値は `1` ではなく `0`。** `assets/js/HKSHS004.js` が hidden の `agreed` を反転させるため、
  同意した状態で送られる値は `0` になる。`1` や `on` では免責事項のページが返る。
- **検索(手順 3)は省けない。** 同意して Cookie を持つだけでは CSV の取得が失敗する(502)。
- **エリアと発電方式は、全件でもコードをすべて列挙する。** 省くとエラーにならず、結果が絞られる。

## CSV の性質

- UTF-8(BOM 付き)。1 行目がヘッダー、56 列。更新日時は `YYYY/MM/DD HH:MM:SS`。
- **2024-03-24 以前は試験データ**と公表されている。本運用は 2024-03-25 分から。コードは下限を
  強制しないので、過去分を取るときは指定する側で避ける。
- 1 日 471 ユニット程度(2026-08-01、全国・全方式)。Silver では 1 日 22,608 行、年約 826 万行。
- **`ユニット名` が空のユニットがある**(単機の発電所)。空文字も区別の値として扱う。

## 判断

- **自然キーは `(power_plant_code, unit_name, target_date)`。** `area` や発電所名はコードに従属する。
  `updated_datetime` はキーではなく版の列で、改訂があれば新しい版を採る。
- **コマの列名は終了時刻、`time_code` は開始時刻基準。** `timeslot_00_30`(00:00〜00:30)が
  `time_code` 1、`timeslot_24_00` が 48 で、列の並び順がそのまま `time_code` になる。ずれると JEPX との
  結合が 30 分ずれる。
- **`source_data` にはオブジェクトキー全体**(`ingested_at=` を含む)を入れる。ファイル名だけだと、
  改訂版が取り込み済みと判定される。
- **日量(`daily_amount`)は Silver に入れず、検算に使う。** 48 コマの合計と合わない行は警告を出すだけで、
  落とさない。見た目の差で実績を失う方が害が大きい。
- **Silver は `day(target_date)` でパーティションし、区間置換で書く。** 年や月で切ると、日次実行のたびに
  大きな範囲を書き直すことになる。`upsert()` は使わない(JEPX で OOM を起こした)。
