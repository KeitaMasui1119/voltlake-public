# シークレット管理

VoltLake のシークレットの名前、置き場所、権限、期限、作り直し方をまとめる。
**値、アカウント ID、バケット名はここに書かない。** 値はそれぞれの置き場所にだけある。

## 原則

1. **本番に書けるトークンは、GitHub の Environment にだけ置く。** 手元にもリポジトリ全体の
   secret にも置かない。
2. **Environment は2つで、どちらも `main` からしか使えない。**
   - `production`: 定期実行と Worker からの起動用。承認なし(承認を付けると cron が承認待ちで止まる)。
   - `production-admin`: 修復・保守・デプロイ用。実行のたびにレビュアーの承認を待つ。
   PR やほかのブランチの実行からは、どちらの secret も見えない。
3. **手元は読み取り専用。** 原本は Bitwarden Secrets Manager で、`tools/secrets/bws-run.sh` が実行のときだけ
   環境変数に入れる。平文の `.env` は予備として残す。
4. **トークンには期限を付けて発行し、名前は `voltlake-<場所>-<対象>-<権限>` にする**
   (例: `voltlake-gha-prd-rw`、`voltlake-local-prd-read`)。

## 一覧

| 名前 | 置き場所 | 使うもの | 中身・権限 | 期限 |
|---|---|---|---|---|
| `R2_PRD_ENDPOINT_URL` / `R2_PRD_ACCESS_KEY_ID` / `R2_PRD_SECRET_ACCESS_KEY` | Environment `production` と `production-admin`(同じ値) | 定期実行の8本、`prd-admin.yml`、`basin-migrate.yml`、`iceberg-maintenance.yml` | R2 API トークン `voltlake-gha-prd-rw`。Object Read & Write、本番バケットだけ | 1年。日付はリポジトリ変数 `R2_PRD_TOKEN_EXPIRES_ON` |
| `R2_PRD_TOKEN_EXPIRES_ON` | リポジトリ変数(secret ではない) | 各ワークフロー末尾の期限チェック | `R2_PRD_*` と `BASIN_TOKEN` のうち、早い方の期限日 `YYYY-MM-DD` | — |
| `BASIN_URI` / `BASIN_WAREHOUSE` / `BASIN_TOKEN` | Environment `production` と `production-admin`(同じ値) | カタログを開く定期実行の8本(`jma-forecast` 以外)、`prd-admin.yml`、`basin-migrate.yml` | 本番バケットの Data Catalog(本番カタログ `dlh_basin`)。トークンは Admin Read & Write | `BASIN_TOKEN` の期限日も `R2_PRD_TOKEN_EXPIRES_ON` で見張る(早い方の日付を入れる) |
| `BASIN_URI` / `BASIN_WAREHOUSE` / `BASIN_TOKEN`(手元) | 手元(Bitwarden、予備で `.env`) | 手元で表を読むコマンド(ダッシュボード、分析、`check-silver`) | URI と WAREHOUSE は上と同じ値。トークンは別に発行した**読み取り専用**のもの。上の書けるトークンは手元に置かない | 発行時に決める |
| `CLOUDFLARE_API_TOKEN` / `CLOUDFLARE_ACCOUNT_ID` | Environment `production-admin` | `deploy-worker.yml` | Workers Scripts: Edit だけのトークンと、アカウント ID | 発行時に TTL を付ける |
| `SLACK_WEBHOOK_URL` | リポジトリ secret と Worker secret(同じ値) | `notify-failure.yml`、Worker の鮮度チェック | #voltlake-alerts の Incoming Webhook | なし |
| `R2_ENDPOINT_URL` / `R2_ACCESS_KEY_ID` / `R2_SECRET_ACCESS_KEY` | リポジトリ secret と手元 | `integration.yml`、手元の R2 検証テスト | 検証用バケットだけのトークン | 発行時に決める |
| `BASIN_POC_*`(6つ) | リポジトリ secret と手元 | `basin-poc.yml`、`tools/basin_poc.py` | PoC バケットだけのトークン | 発行時に決める |
| `GITHUB_TOKEN` | Worker secret | Worker からのワークフロー起動 | このリポジトリの Actions を起動できる fine-grained token | 1年(`infra/cloudflare/jma-dispatch/README.md` の Token expiry) |
| `AWS_ENDPOINT_URL` / `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | 手元(Bitwarden、予備で `.env`) | 手元のコマンドすべて | R2 API トークン `voltlake-local-prd-read`。Object Read only | 発行時に決める |
| Secrets Manager のアクセストークン | Bitwarden Password Manager の項目 `voltlake-local-bws-read` | `tools/secrets/bws-run.sh` | マシンアカウントのトークン。プロジェクトの読み取りだけ | 発行時に決める |

リポジトリ secret のまま残すもの(`SLACK_WEBHOOK_URL`、`R2_*`、`BASIN_POC_*`)は、本番のデータに届かない。
リポジトリ secret はどのブランチの実行からも読めるので、本番に届くものをここに足さない。
フォークからの PR には、リポジトリ secret も Environment の secret も渡らない。

ワークフローが Environment を宣言しているかは `tests/test_workflow_environments.py` が確かめる。
Environment の secret を使うジョブは、`environment:` を書かないと値が空になり、
最初の「secrets set?」のステップで止まる。

## GitHub の Environment

| | `production` | `production-admin` |
|---|---|---|
| 使うワークフロー | `jma-forecast` `jma-xml` `jma-pipeline` `jepx-pipeline` `occto-pipeline` `power-usage-pipeline` `supply-demand-pipeline` `hjks-pipeline` `jepx-forecast`、`iceberg-maintenance`(定期と、`apply` なしの手動) | `prd-admin` `basin-migrate` `deploy-worker`、`iceberg-maintenance`(`apply` 付きの手動) |
| Deployment branches | `main` だけ | `main` だけ |
| Required reviewers | なし | Keita(*Prevent self-review* は付けない。自分で承認するため) |
| secret | `R2_PRD_*`、`BASIN_*` | `R2_PRD_*`、`BASIN_*`、`CLOUDFLARE_*` |

`deploy-worker.yml` は `main` へのマージで動くので、Worker を変える PR をマージしたら、
Actions の画面で承認する(*Review deployments*)。承認するまでデプロイは始まらない。

## 手元: Bitwarden Secrets Manager

### なぜ Secrets Manager(`bws`)か

- `bws run -- <command>` が、読めるシークレットをすべて環境変数にして実行する。ディスクに平文が残らない。
- Password Manager の CLI(`bw`)には同じことをするコマンドがなく、項目ごとに `bw get` して export する
  スクリプトを自作することになる。
- Secrets Manager の Free プランは、ユーザー 2、プロジェクト 3、マシンアカウント 3、シークレット無制限
  (2026-12 時点の公式ページ)。Free の organization の中で使う。

`bw` は、`bws` のアクセストークンを保管庫から取り出すためだけに使う。トークンをファイルに置かずに済む。

### 構成

- Organization(Free)に Secrets Manager を有効にし、プロジェクト `voltlake-local` を作る。
- `voltlake-local` に、`.env.example` で**値が空の名前**と同じ名前でシークレットを登録する。
  値が入っている名前(`AWS_REGION=auto`、`PYTHONPATH=src` など)は設定なので登録しない。
  `bws-run.sh` が既定値として入れる。
- マシンアカウント `voltlake-local-bws-read` を作り、`voltlake-local` に **Can read** だけを付ける。
  アクセストークンは期限付きで発行し、Password Manager の項目 `voltlake-local-bws-read` の
  パスワード欄に保存する。

### WSL への導入

- `bws`: Bitwarden のヘルプ(Secrets Manager CLI)が案内するリリースページから Linux x86_64 版をダウンロードし、
  `~/.local/bin` などパスの通った場所に置く。
- `bw`: Linux 版のネイティブ実行ファイル(依存なし)、または `npm install -g @bitwarden/cli`。
  一度 `bw login` しておく。

### 使い方

```bash
# ターミナルを開いたら1回。保管庫を開き、セッションをこのシェルにだけ持たせる
export BW_SESSION="$(bw unlock --raw)"

# 以後は、コマンドの前に付けるだけ(--env-file .env は要らない)
tools/secrets/bws-run.sh uv run python src/main.py check-silver
tools/secrets/bws-run.sh uv run nox -s integration

# .env.example と Bitwarden の名前の食い違いを確かめる(名前だけを表示する)
tools/secrets/bws-run.sh --check

# 終わったら
bw lock
```

`BWS_ACCESS_TOKEN` を自分で export していれば、`bw` は使わない。
アクセストークンと `BW_SESSION` は、実行するコマンドには渡さない。

### 変数を足すとき

1. `.env.example` に名前を足す(シークレットなら値は空)。
2. Bitwarden の `voltlake-local` に同じ名前で登録する。
3. `tools/secrets/bws-run.sh --check` で漏れがないことを確かめる。

### 予備: 平文の `.env`

Bitwarden が使えないときは、これまでどおり `cp .env.example .env` で作って値を入れ、
`uv run --env-file .env ...` で実行する。Bitwarden に移したら、`.env` は `shred -u .env` で消す。

### 注意

- `bws` は認証の状態を `~/.config/bws/state` に暗号化して保存する。アクセストークンを取り消したら、
  このファイルを消す。消さないと、セッションが切れるまで古いトークンで動くことがある。
- 短時間に何度も新しいセッションを作ると、Bitwarden 側の回数制限にかかることがある。

## 作り直し方

### `R2_PRD_*`(本番に書くトークン)

1. Cloudflare → R2 → *Manage API tokens* で、`voltlake-gha-prd-rw` を作る。権限は Object Read & Write、
   対象は本番バケットだけ、TTL は1年。
2. GitHub → Settings → Environments で、`production` と `production-admin` の両方の
   `R2_PRD_ACCESS_KEY_ID` / `R2_PRD_SECRET_ACCESS_KEY` を新しい値にする。`R2_PRD_ENDPOINT_URL` は変わらない。
3. Settings → Secrets and variables → Actions → *Variables* で、`R2_PRD_TOKEN_EXPIRES_ON` を新しい期限日にする。
4. 次の定期実行が成功したら、古いトークンを Cloudflare で削除する。

漏えいが疑われるときは、4 を先にする(古いトークンをすぐ削除し、新しいものを入れるまで定期実行は失敗してよい)。
期限の2週間前からは、各ワークフローの最後のステップが失敗して知らせる(issue #169)。

### `BASIN_TOKEN`(本番カタログのトークン)

1. Cloudflare → *Manage account* → *Account API tokens* でカスタムトークンを作る。R2 Data Catalog と、
   カタログのファイルを読み書きする R2 Storage の権限を付ける(Actions 用は読み書き、手元用は読み取りだけ)。TTL も付ける。
   *My Profile* のトークン画面には R2 の権限の選択肢が出てこない(2026-12-30)。値が表示されるのは1回だけ。
2. `production` と `production-admin` の両方の `BASIN_TOKEN` を新しい値にする。
3. 期限日が `R2_PRD_TOKEN_EXPIRES_ON` より早ければ、変数をその日付にする。`BASIN_TOKEN` だけを見張る仕組みはない。
4. 次の定期実行が成功したら、古いトークンを削除する。

### `CLOUDFLARE_API_TOKEN`

Cloudflare → My Profile → API Tokens で *Roll* し、`production-admin` の値を更新する。
作り方は `infra/cloudflare/jma-dispatch/README.md` の Automatic deploy。

### `GITHUB_TOKEN`(Worker)と `SLACK_WEBHOOK_URL`

`infra/cloudflare/jma-dispatch/README.md` の Token expiry を参照。`SLACK_WEBHOOK_URL` を変えたら、
Worker secret とリポジトリ secret の両方を更新する。

### 手元の `AWS_*` と Secrets Manager のアクセストークン

新しいトークンを作り、Bitwarden の該当シークレット(またはパスワード項目)を書き換えてから、古いものを削除する。
アクセストークンを取り消したら、`~/.config/bws/state` を消す。

## 履歴

- Basin への切り替え(`docs/design/basin-catalog-migration.md` の P5): `BASIN_*` を `production` にも置いた。
- 2026-12-28: `DEV_R2_*`(リポジトリ secret)を `R2_PRD_*`(Environment の secret)に改め、トークンを再発行。
  `CLOUDFLARE_*` を `production-admin` に移した。期限の日付をコードからリポジトリ変数に移した。
  手元の `.env` の原本を Bitwarden Secrets Manager にした。
- 2026-12-24: 手元の `AWS_*` を読み取り専用のトークン `voltlake-local-prd-read` に替えた。
