# silver のデータチェックのひな形

`check-silver` は、[個別パイプラインのひな形](pipeline.md) 5.2 の 5 項目を、1 回の実行でまとめて確かめるコマンド。読むだけで、何も書き込まない。

## 使い方

```bash
uv run python src/main.py restore-catalog --force     # 先にカタログを最新にする
uv run python src/main.py check-silver                # 登録済みの全データセット
uv run python src/main.py check-silver --dataset power_usage --area tokyo
```

テーブルごとに 5 行が出る。

```
silver.power_usage_tokyo_hourly
  OK   件数: 2026-12-18..2026-12-27 の全日で1 日 24 行
  OK   主キーの一意性: target_date × hour_of_day に重複なし
  OK   必須列の NULL: actual_demand に空なし
  OK   鮮度: 値のある最新日 2026-12-27(1 日前、上限 3 日)
  注意 データ固有: 需要の実績が供給力を超えている: 違反 1 行
```

| 印 | 意味 | 終了コード |
| --- | --- | --- |
| OK | 問題なし | 0 |
| 注意 | 普通ではないが、本当のこともある | 0 |
| NG | データが間違っているか、届いていない | 1 |
| -- | 定義していない、または判定できる日がまだない | 0 |

## 5 項目が見るもの

| 項目 | NG になるとき | 注意になるとき |
| --- | --- | --- |
| 件数 | 1 日の行数が決まった数と違う日がある。間の日が丸ごと抜けた場合も分かる | なし |
| 主キーの一意性 | 同じキーの行が 2 行以上ある | なし |
| 必須列の NULL | 値の列が 1 日まるごと空の日がある | 一部だけ空の日がある |
| 鮮度 | 値のある最新日が、上限より古い | なし |
| データ固有 | 決めた条件に反する行がある(`status=STATUS_FAIL` を付けたとき) | 同じ(既定) |

件数と NULL は、値のある最新日までを見る。それより後の日が無いことは、鮮度だけが知らせる。

## データセットを足すとき

1. 下を `src/pipeline/<source>/silver_checks_<dataset>.py` に写し、`(...)` を埋める。キーや行数の定数が source の側にあれば、書き写さずに import する

```python
"""What the five basic data checks look for in (dataset) silver."""

from __future__ import annotations

import polars as pl

from common.data_checks import CustomCheck, TableCheckSpec

# エリアや会社に分かれていなければ ("all",) のまま
DEFAULT_CHECK_AREAS = ("all",)


def silver_check_specs(area: str) -> tuple[TableCheckSpec, ...]:
    """The checks for one area's tables."""
    return (
        TableCheckSpec(
            table="silver.(table)",
            date_column="target_date",
            # 1. 件数: 1 日の行数。日によって違うなら None(1 行以上あればよい)
            rows_per_day=24,
            # 2. 主キーの一意性
            key_columns=("target_date", "hour_of_day"),
            # 3. 必須列の NULL: 空では困る値の列。0 がありえない値なら True
            value_columns=("demand",),
            zero_is_missing=False,
            # 4. 鮮度: 値のある最新日が、何日前までなら正常か
            max_age_days=3,
            # 5. データ固有: 「おかしい行」の条件。無ければ custom を消す
            custom=(CustomCheck("需要がマイナス", pl.col("demand") < 0),),
            # 何日前の分なら出そろっているか。1 は「昨日の分はそろっている」
            settled_after_days=1,
        ),
    )
```

2. `src/cli/commands/data_checks.py` の `DATASETS` に 1 行足す
3. `check-silver --dataset <dataset>` を手元で流し、今のデータで NG が出ないことを見る。出たら、データと条件のどちらが間違っているかを確かめてから直す

## 決めておくこと

- **上限の日数は、公開の遅れに合わせる**: 毎日更新なら 3 日。北海道のエリア需給のように週 1 回の更新なら、それに合わせて長くする
- **データ固有の条件は、注意から始める**: 普段のデータで 1 件も出ないと分かってから、`status=STATUS_FAIL` にする
- **定期実行のチェックの代わりではない**: 定期実行は、各 orchestrator の検証で止まる。`check-silver` は手元で流す確認用で、まだ定期実行に入れていない
