# リポジトリのフォルダ構造

リポジトリのルートからの構造です（2026-12-17 時点）。どこに clone しても同じ構造で動きます
（パスは `src/common/repo_paths.py` がリポジトリのルートから解決します）。

```
<repo>/
├── CLAUDE.md — Claude Code 向けのリポジトリガイド（アーキテクチャ・コマンド・設計判断）
├── README.md — 概要と始め方、データの出典
├── CONTRIBUTING.md — ブランチ名・コミット・PR の約束
├── .env.example — 環境変数のひな形（`AWS_*` が接続先のオブジェクトストレージを決める）
├── pyproject.toml, uv.lock, ruff.toml, pyrightconfig.json, .python-version
├── noxfile.py — lint / format / typecheck / test の定義（CI も同じものを呼ぶ）
├── .pre-commit-config.yaml, .coveragerc, renovate.json
├── **.claude/** — Claude Code の共有設定（編集後の ruff フック）と `/ship` スキル
├── **.github/**
│   ├── **workflows/** — 13 ファイル。`ci.yml`（PR の検査）、`audit.yml`（脆弱性検査を毎晩）、
│   │   `integration.yml`（R2 の検査を毎週）、データセットごとの定期実行、`iceberg-maintenance.yml`、
│   │   `prd-admin.yml`（手動の管理操作）
│   └── **actions/** — Python と uv の準備、R2 トークンの期限チェック
├── **.vscode/**, **.zed/** — 共有のエディタ設定（整形の設定だけ。個人の設定は Git 管理外）
├── **.streamlit/** — ダッシュボードの `config.toml`
├── **configuration/**
│   └── **iceberg/**
│       ├── `.pyiceberg.yaml` — カタログ設定。マシンに依存しない項目だけ（`type` / `warehouse`）
│       ├── **local_catalog/** — SQLite カタログの実体（`dlh_sandbox.db`、切り替え前の `dlh_dev.db`）。**Git 管理外**の
│       │   ローカル状態で、R2 に自動バックアップされる
│       └── **schema/** — **全テーブルスキーマの正本**（CSV）
│           ├── **bronze/** — 29 ファイル
│           ├── **silver/** — 34 ファイル
│           ├── **gold/** — 5 ファイル（JEPX）
│           └── **metadata/** — 1 ファイル（`pipeline_run_log`）
├── **data/** — 北陸のでんき予報 CSV 3 件だけ（bronze のテストが読む実ファイル）。
│   パイプラインはここを読まない（データの正本はオブジェクトストレージ）
├── **docs/**
│   ├── `commands.md` — データセットごとの CLI コマンド集
│   ├── **architecture/** — 12 ファイル（インフラ、レイヤー定義、データモデル、メタデータ戦略など）
│   ├── **design/** — 33 ファイル（機能ごとの設計書）
│   ├── **pipelines/** — 6 ファイル（データセットごとの運用メモ）
│   ├── **analysis/** — JEPX の分析結果と図
│   ├── **tasks/** — タスク一覧（`tasks.md`）
│   └── **templates/** — 設計書のひな形
├── **infra/cloudflare/jma-dispatch/** — 気象庁の予報の保存と、ワークフローを起動する Worker
├── **src/** — `main.py`（唯一の CLI エントリポイント、40 行未満）
│   ├── **cli/** — argparse の配線。`registry.py`（振り分け）、`catalog_backup_hook.py`
│   │   │   （SQLite のカタログを `--catalog` に取ったコマンドの後にバックアップ。Basin では何もしない）、共通ヘルパー
│   │   └── **commands/** — データセットごとのコマンド定義（`jepx` / `occto` / `power_usage` /
│   │       `supply_demand` / `area_supply_demand` / `occto_area_demand` / `hjks` / `jma`）と
│   │       管理系（`storage` / `silver_admin` / `metadata_admin` / `catalog_admin`）
│   ├── **common/** — データセットに依存しない共通基盤（ストレージクライアント、DuckDB 接続、
│   │   │   スクレイパーの基底クラス、silver の書き込み、`repo_paths.py` など）
│   │   └── **iceberg/** — `catalog.py` / `schema.py` / `maintenance.py` / `catalog_backup.py`
│   ├── **orchestration/** — データセットごとのエンドツーエンド実行（`pl_*.py`）と実行ログ
│   ├── **pipeline/** — データソースごとのフォルダ。中は層ごとのモジュール
│   │   │   （`source_to_raw_*` / `raw_to_bronze_*` / `bronze_to_silver_*` / `silver_to_gold_*`）と
│   │   │   共通部品（`*_common.py`）
│   │   ├── **jepx/** — raw から gold までと品質検査
│   │   ├── **occto/** — ユニット別発電実績とエリア需要実績の 2 データセット
│   │   ├── **area_supply_demand/** / **supply_demand_actuals/** / **power_usage/** —
│   │   │   会社ごとに同じ形式のデータ。実装は 1 つで、会社の表を `*_common.py` に持つ
│   │   ├── **hjks/** — 停止情報とユニット一覧
│   │   └── **jma/** — 気象庁の予報（JSON と防災情報 XML）
│   ├── **analysis/** — JEPX の分析（読み取りのみ。`python -m analysis.jepx`）
│   ├── **setup/** — `object_storage_bucket_setup.py`（バケット作成）、`manage_iceberg.py`
│   │   （Iceberg 管理 CLI）
│   ├── **dashboard/** — gold を読む Streamlit アプリ（`app.py` / `queries.py` / `charts.py` /
│   │   `theme.py`）
│   └── **dbt/**
│       └── **jepx_power/** — `dbt_project.yml`, `profiles.yml`
│           （**モデルはまだない**。silver / gold は Python + DuckDB + PyIceberg で実装済みで、
│           dbt は今後の導入に向けて枠だけ保持）
├── **tools/scaffold/** — 新しいデータセットのひな形を作るスクリプト
├── **notebooks/** — 本番経路ではない分析ノートブック（`analysis/` 2 ファイル、出力は保存しない）
└── **tests/** — `src/` と同じ構成の pytest テスト。`e2e/` は moto の S3 で通しの実行、
    `object_storage_network_verification/` は実際の R2 に接続する integration テスト
```

> ファイル数は変動します。実装の責務分担は `CLAUDE.md`、レイヤーの定義は `layers.md`、
> インフラ構成は `infrastructures.md` を参照してください。
