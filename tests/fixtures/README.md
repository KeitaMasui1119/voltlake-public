# Test fixtures

Where each folder's files come from, and the credit their publisher asks for.

| Folder | What it holds | Source and credit |
|---|---|---|
| `jma_forecast/` | two forecast JSON snapshots for the Tokyo office (130000), as published | 出典：気象庁ホームページ（https://www.jma.go.jp/bosai/forecast/data/forecast/130000.json） |
| `jma_forecast_xml/` | two forecast XML messages for the Tokyo office, issued 2026-12-04, as published | 出典：気象庁ホームページ（気象庁防災情報XML、https://www.data.jma.go.jp/developer/xml/feed/regular_l.xml） |
| `occto_area_demand_actuals/` | OCCTO's daily area demand actuals for 2026-12-07 to 2026-12-13, as downloaded | 出典：電力広域的運営推進機関 系統情報サービス（https://occtonet3.occto.or.jp/public/dfw/RP11/OCCTO/SD/） |
| `power_usage_hokuriku/` | **synthetic**: the layout of three Hokuriku でんき予報 CSVs (2020-04-01, 2023-01-01, 2025-12-12) with every number replaced by an invented value | none: no published figures are in these files |

The power companies' terms allow no reproduction of their data beyond private
use, so no real file from a power company is committed here or anywhere else in
the repository. A fixture that needs one keeps the file's layout and invents the
numbers, as `power_usage_hokuriku/` does.
