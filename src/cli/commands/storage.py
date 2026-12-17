"""bootstrap-storage command: create and configure object storage buckets."""

from __future__ import annotations

import argparse
import logging

from cli.registry import CommandSpec
from common.iceberg.catalog import configured_warehouse_buckets
from common.storage_client import ObjectStorageClient
from setup.object_storage_bucket_setup import BucketPlan, apply_bucket_plans

logger = logging.getLogger(__name__)

DEFAULT_PREFIXES = ("raw", "bronze", "silver", "gold", "sandbox")
# No retention is set here. prd used to get S3 Object Lock (COMPLIANCE, 7 days),
# but R2 answers both CreateBucket-with-Object-Lock and
# PutObjectLockConfiguration with 501 NotImplemented. prd's raw snapshots are
# to be protected by R2 Bucket Lock rules instead (not set up yet; prd is not
# live). Those rules live in the Cloudflare API rather than the S3 API and are
# to be managed with a separate token, so the pipeline's own credentials cannot
# lift them (issue #115).
# One plan per catalog in .pyiceberg.yaml (production and sandbox), so a bucket
# is named in one place only. There is no separate `-prd` bucket: production is
# the existing jp-power-grid-dev (docs/design/dev-prd-environment-separation.md).
DEFAULT_BUCKET_PLANS = [
    BucketPlan(name=bucket, prefixes=DEFAULT_PREFIXES)
    for bucket in configured_warehouse_buckets()
]


def _configure(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--bucket",
        action="append",
        dest="buckets",
        help="Bucket name to initialize. Default is every catalog's bucket.",
    )


def _handle(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    storage_client = ObjectStorageClient()

    # getattr(): when main.py falls back to this command for a bare,
    # argument-less invocation, no subparser ran, so args has no `buckets`
    # attribute at all.
    buckets = getattr(args, "buckets", None)
    if buckets:
        target_set = set(buckets)
        known_names = {plan.name for plan in DEFAULT_BUCKET_PLANS}
        unknown_names = sorted(target_set - known_names)
        if unknown_names:
            parser.error(f"Unknown bucket names: {', '.join(unknown_names)}")

        selected_plans = [
            plan for plan in DEFAULT_BUCKET_PLANS if plan.name in target_set
        ]
    else:
        selected_plans = DEFAULT_BUCKET_PLANS

    created, existing = apply_bucket_plans(storage_client, selected_plans)

    if created:
        logger.info(f"Created buckets: {created}")
    if existing:
        logger.info(f"Existing buckets: {existing}")


COMMAND = CommandSpec(
    name="bootstrap-storage",
    help="Create and configure object storage buckets",
    configure=_configure,
    handler=_handle,
)
