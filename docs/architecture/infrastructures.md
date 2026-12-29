# Infrastructure

## Purpose

Describe the infrastructure the data platform runs on, as implemented.

This document was rewritten on 2026-10-12. The earlier version was a
pre-implementation sketch (a `dlh_dev` bucket, `RUSTFS_*` variables, a
`catalog/iceberg.db` file) that the code never matched; the history of how the
platform got here is in issue #115.

## Scope

- Object storage: Cloudflare R2 (S3-compatible). Dev has run on it since
  2026-10-04; prd is designed but not live.
- Iceberg catalog: the Basin Catalog `dlh_basin` in production; a local SQLite
  file for `dlh_sandbox` (and for `dlh_dev`, the rollback copy).
- Compute: Python on the developer's machine or CI. No cluster, no container
  required.

---

## Architecture Overview

```
Host (WSL / Linux / CI)  --  uv, Python 3.14
│   Polars, DuckDB, PyIceberg, boto3 -- all four read the same AWS_* variables
│
├── SQLite catalogs: dlh_sandbox, old dlh_dev (local state, not in git)
│   └── configuration/iceberg/local_catalog/<catalog>.db
│        "which metadata file is current" for every table
│
└── Cloudflare R2 (the source of truth for data)
    └── s3://jp-power-grid-dev/
        ├── raw/        files as fetched, one immutable snapshot per scrape
        ├── bronze/     Iceberg tables
        ├── silver/     Iceberg tables
        ├── gold/       Iceberg tables
        ├── metadata/   ingestion log, run-log table, catalog backups
        └── sandbox/
```

---

## Object Storage

### Buckets

| Bucket | Use |
|---|---|
| `jp-power-grid-dev` | Dev data. Copied byte-for-byte from RustFS on 2026-10-04 under the same name, so Iceberg metadata (which stores absolute `s3://` paths) stayed valid |
| `jp-power-grid-prd` | Planned, not live |
| `jp-power-grid-r2-poc` | Shared verification bucket for the R2 network tests (weekly in CI). It holds no pipeline data; the `dlh_r2_poc` catalog used for the 2026-10-04 end-to-end run was removed |

`bootstrap-storage` creates a bucket and its prefix markers. It sets no
retention (see "Retention on prd").

### Writers other than a developer's machine

`.github/workflows/jma-forecast.yml` writes raw JMA forecast snapshots to
`jp-power-grid-dev` three times a day (05:10 / 11:10 / 17:10 JST, each with a spare run at :40
because GitHub drops a scheduled run under load). It uses the
`R2_PRD_ENDPOINT_URL`, `R2_PRD_ACCESS_KEY_ID` and `R2_PRD_SECRET_ACCESS_KEY`
secrets of the `production` GitHub Environment (main only): an R2 token with
Object Read & Write on that one bucket. They are separate from the `R2_*`
repository secrets, which belong to the verification bucket and cannot write
to dev. Since 2026-12-28 this token is held only in GitHub: the developer's
`.env` has a separate read-only token, so a local command cannot write to
production (`docs/secrets.md`). From 14 days before the expiry (the repository
variable `R2_PRD_TOKEN_EXPIRES_ON`), the workflow's last step fails every run
(the scrape has already saved by then), so GitHub's failure email is the
reminder (issue #169).

An R2 token cannot be scoped below a bucket, so this one can read, overwrite
and delete all of dev. That was accepted on 2026-11-01: once every pipeline
runs unattended (GitHub Actions or a server), the runner holds a key of that
reach anyway, and a dedicated bucket would only have postponed it. What does
need protecting is the JMA snapshots, which cannot be fetched again: they are
to get a Bucket Lock rule on `raw/jma/forecast/office=` (issue #161). The
manifests are under `raw/jma/forecast/manifests/`, outside that prefix, so
the lock does not block the scrape. Renew the token before it expires, or the job
fails and the forecasts of that day are lost for good (the API has no archive).

The ingestion log (`metadata/raw_ingestion_log.parquet`) is a single object
that every scrape reads, appends to and writes back. Each write is conditional
on the ETag that was read (R2 evaluates `If-Match` atomically), and a writer
that lost the race reads again and redoes its change, so two writers at the
same moment both keep their rows (issue #210,
`docs/design/ingestion-log-conditional-write.md`).

### Layout inside a bucket

| Path | Content |
|---|---|
| `raw/<dataset>/{year=\|target_date=}…/ingested_at=<ts>/` | One snapshot per scrape: the fetched file plus `metadata.json`. Written once, never rewritten |
| `raw/<dataset>/manifests/…/latest.json` | Pointer to the newest snapshot. **Rewritten in place** on every scrape |
| `raw/jepx/spot_summary/<file>` | `run-jepx-raw-pipeline` (manual only): fixed file names, rewritten on re-run |
| `<namespace>/<table>/data/`, `…/metadata/` | Iceberg tables for the `bronze`, `silver`, `gold` and `metadata` namespaces |
| `metadata/raw_ingestion_log.parquet` | Which file each scrape fetched. One object, **rewritten** per scrape |
| `metadata/catalog_backup/<catalog>/` | Backups of a SQLite catalog DB: `<UTC ts>.db` and `latest.db`. `dlh_dev`'s stopped changing at the Basin cutover |
| `__r2_data_catalog/` | The tables of the Basin Catalog `dlh_basin`; never delete a file here by hand |

`<dataset>` is each raw module's `OBJECT_PREFIX`: `jepx/spot_price`,
`occto/unit_generation`, `power_usage/hokuriku`,
`supply_demand_actuals/{tohoku,chugoku,shikoku}`.

### Connection settings

Four environment variables decide which store every client talks to. boto3
(`common/storage_client.py`), DuckDB (`common/duckdb_utils.py`), PyIceberg
(`common/iceberg/catalog.py`) and dbt (`src/dbt/jepx_power/profiles.yml`) all
read them, so pointing the platform at another S3-compatible store changes
`.env` and nothing else. `.env.example` lists them.

```bash
AWS_ENDPOINT_URL=https://<account-id>.r2.cloudflarestorage.com
AWS_REGION=auto            # default us-east-1, which R2 treats as auto
AWS_ACCESS_KEY_ID=…
AWS_SECRET_ACCESS_KEY=…
```

Never write an endpoint or a container path into code or config;
`tests/test_no_container_literals.py` fails on a `rustfs` host or a
`/workspace` path.

### What R2 does and does not do

Verified against a live bucket (issue #115; tests under
`tests/object_storage_network_verification/`):

| Behaviour | Result |
|---|---|
| put / get / list / delete, multipart upload | Works |
| Region `auto`, `us-east-1`, or unset | All work |
| Path-style and virtual-hosted addressing | Both work |
| PyIceberg create / append / scan; DuckDB `iceberg_scan` | Work |
| Credentials taken from `AWS_*` by PyIceberg (no keys in catalog properties) | Works |
| S3 Object Lock (`CreateBucket` with lock, `PutObjectLockConfiguration`) | **501 NotImplemented** |
| Bucket versioning (`PutBucketVersioning`) | **Not implemented** (per R2's S3 compatibility table) |

### Retention on prd

The goal is protection against accidental or malicious deletion, not an audit
requirement. Because R2 has neither Object Lock nor versioning, the plan is
**R2 Bucket Lock rules**:

- Lock only the raw snapshots. Bronze, silver and gold can be rebuilt from raw;
  a source may stop serving old files, so raw cannot.
- One rule per dataset on the snapshot prefix, 7 days, e.g.
  `raw/jepx/spot_price/year=`, `raw/occto/unit_generation/target_date=`. The
  prefix stops before `manifests/`, which must stay rewritable.
- A bucket lock blocks **overwrites as well as deletes** (there is no
  versioning to absorb an overwrite). Nothing that is rewritten in place may
  sit under a locked prefix.
- Rules are set through the Cloudflare API with a token separate from the
  pipeline's S3 keys, so the pipeline's own credentials cannot lift them.

Not set up yet. Unverified: that a rule's prefix matches mid-segment
(`…/year=`) as the docs suggest.

---

## Iceberg Catalog

Production is `dlh_basin`, a REST catalog the Basin service keeps. The rest of
this section up to "Configuration" is about the SQLite catalogs.

### What it holds

One SQLite file per catalog, with two tables: `iceberg_tables` (for each table,
the location of its current metadata file) and `iceberg_namespace_properties`.
The data and every metadata file are on object storage; the catalog only says
which metadata file is current.

### Configuration

`configuration/iceberg/.pyiceberg.yaml` keeps only what is the same on every
machine:

```yaml
catalog:
  dlh_basin:                       # production, and the default
    type: rest
    bucket: jp-power-grid-dev
    uri_env: BASIN_URI
    warehouse_env: BASIN_WAREHOUSE
    token_env: BASIN_TOKEN
  dlh_dev:                         # production until the cutover; rollback copy
    type: sql
    warehouse: s3://jp-power-grid-dev
    s3.path-style-access: "true"   # ignored by pyiceberg 0.11.1; R2 serves both styles
```

`get_catalog()` reads that file directly (no `PYICEBERG_HOME`) and adds the
rest at load time (`build_catalog_properties()`):

| Property | Source |
|---|---|
| `uri` (SQL) | `sqlite:///<repo>/configuration/iceberg/local_catalog/<catalog>.db` |
| `uri`, `warehouse`, `token` (REST) | the variables the `*_env` keys name |
| `s3.endpoint` | `AWS_ENDPOINT_URL` (required; without it PyIceberg would fall back to AWS S3) |
| `s3.region` | `AWS_REGION`, default `us-east-1` |

Values derived from the environment win over anything left in the file.

### Why the DB is not in git

It is local state that changes on every run. Git tracked it until 2026-10-04,
and restoring an older version (stash, checkout, an old branch) rewound every
table to a stale snapshot with no error. The live DB also moved out of the
formerly tracked `configuration/iceberg/catalog/`, because git overwrites an
ignored file at a path an older commit tracks.

### Backup, restore, verify (SQLite catalogs only)

A REST catalog has no DB: these commands refuse it, and the automatic backup
skips it.

Losing the DB fails silently: the next silver write creates an empty table at
the same location, and orphan cleanup then treats the old data as orphans.

- After every successful command that takes `--catalog`, the DB is copied to
  `metadata/catalog_backup/<catalog>/` in its own warehouse bucket.
- `restore-catalog` brings it back on a new machine, then verifies it.
- `verify-catalog` compares each table's pointer with the newest
  `NNNNN-<uuid>.metadata.json` on storage. A backup can predate the last run;
  `--repair` repoints tables that are behind.

Details: `common/iceberg/catalog_backup.py`, and "Catalog backup and restore"
in `docs/commands.md`.

### Namespaces and tables

`bronze`, `silver`, `gold`, `metadata`. Schemas come
from the CSV files under `configuration/iceberg/schema/`, which are the source
of truth; `provision_table()` creates or evolves tables from them.

---

## DuckDB

Silver and gold transforms scan Iceberg tables straight off object storage.
Every connection is built by `create_duckdb_connection()`
(`common/duckdb_utils.py`), which:

- loads `httpfs` and `iceberg`
- sets the S3 endpoint, TLS flag, region and credentials from `AWS_*`
- pins `SET TimeZone = 'UTC'`, so a `TIMESTAMPTZ` renders the same on every
  machine

```python
from common.duckdb_utils import create_duckdb_connection

conn = create_duckdb_connection()
rows = conn.execute(
    "SELECT count(*) FROM iceberg_scan('s3://jp-power-grid-dev/silver/jepx_spot_price_base')"
).fetchall()
```

Tests must build their connection through the same helper, never
`duckdb.connect()` directly.

---

## Migration Path: SQLite → shared catalog

Production moved from the SQLite catalog `dlh_dev` to the Basin Catalog
`dlh_basin`, an Iceberg REST catalog on the same bucket. A SQLite catalog is one
copy per machine, so every writer had to restore it first and back it up
afterwards, and two copies could each move their own pointer. Basin is one
catalog for every writer. The old catalog and its files stay as the rollback
copy for 30 days (`docs/design/basin-catalog-migration.md`).

---

## Open Questions

- [ ] Set up the R2 Bucket Lock rules for prd, and verify prefix matching
- [ ] Decide whether the `run-jepx-raw-pipeline` files (`raw/jepx/spot_summary/`)
      need locking; they are outside the planned rules and are rewritten on re-run
- [ ] Evaluate R2 Data Catalog (or another REST catalog) as the shared catalog
- [x] ~~Remove the local RustFS service and the dev container~~ — removed
      from the repo in issue #119 (2026-10-24). A `rustfs-data` volume left on
      a machine holds only the pre-migration data
- [x] ~~SQLite catalog backup policy~~ — automatic backup to object storage
      plus `verify-catalog` (2026-10-04)
