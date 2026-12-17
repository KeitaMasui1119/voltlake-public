# src/setup

Infra provisioning. `object_storage_bucket_setup.py` creates buckets and initializes prefixes — no retention: R2 does not implement S3 Object Lock, so prd's raw snapshots are to be protected by R2 Bucket Lock rules managed outside this code — not set up yet, prd is not live (issue #115); `manage_iceberg.py` is the admin CLI for namespace/table create/drop/recreate, split into `build_parser()` / `handle_namespace()` / `handle_table()` so the routing is testable without a live catalog (`tests/setup/`). Handlers return an exit code — a missing `--csv` exits 2, not 0.
