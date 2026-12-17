# Silver のメタデータ列とステータス遷移を、区間置換の前提で見直す(#153)

Status: approved(2026-12-12)

関連: issue #153、`docs/architecture/metadata_columns.md`、`docs/design/iceberg-maintenance.md`。

## 背景

`tasks.md` §4(Silver 専用のメタデータ列とステータス遷移)と §8.6(変更検知)は、Silver を行単位の upsert で
書く前提だった。今の Silver / Gold は、すべて区間の置き換え(`write_window_replace`)で書く。upsert は、
JEPX の area テーブルが数百万行になったとき、メモリを使い果たした。

## 確認したこと(コードと設定の grep、2026-12-12)

- `record_ingestion_time` / `record_updated_time` / `is_deleted` は、どのスキーマ CSV にも、どのコードにも無い。
- `status`: Bronze の書き込み 8 か所はすべて `new`、Silver / Gold の書き込みは `loaded`。`updated` を書くコードも、
  Bronze を `loaded` に更新するコードも無い。`status` を読んで分岐するコードも無い。
- 処理済みの管理は、Raw の取り込みログの `bronze_status`(`pending` / `processed`)が担っている。
- 変更検知: メタデータ列を比べるコードは無い。`area_supply_demand` の `changed_rows()` はキー列と値列だけを比べ、
  他の Bronze はファイル単位(`source_data`)で重複を判定する。

## 決定

| 項目 | 決定 | 理由 |
|---|---|---|
| Silver 専用の 3 列 | 計画から外す | 窓を丸ごと書き直すので、行の「初回」「更新」は無い。古い行は物理削除される。初回の時刻は、取り込みログと Iceberg のスナップショットで分かる |
| `loaded` → `updated` | 外す | 区間置換に「行の更新」は無い |
| 論理削除のフィルター | 外す | 列が無く、dbt のモデルも無い |
| Bronze を `loaded` に更新 | しない | 大きな追記専用テーブルの既存行を書き換えるコストがかかり、結果を読むコードが無い |
| `status` の値 | 文書で固定 | Bronze は `new`、Silver / Gold は `loaded`。列は残す(60 テーブルの変更を避ける) |
| 変更検知(§8.6) | 規則だけ残す | 監査列は比べない。将来 upsert を使うなら、`changed_rows()` と同じく業務列だけを比べる |

コードの変更は無い。文書だけを整える(`metadata_columns.md`、`tasks.md` §4・§8.6)。

## 見直す条件

- `status` を読む処理が必要になったとき(例: Silver が取り込み済みの Bronze 行の判定)。そのときは、行を書き換える
  のではなく、`execution_id` を取り込みログや `pipeline_run_log` と結ぶ形を先に検討する。
