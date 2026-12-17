from collections.abc import Iterable
from dataclasses import dataclass

from common.storage_client import ObjectStorageClient


@dataclass(frozen=True)
class BucketPlan:
    name: str
    prefixes: tuple[str, ...]


def ensure_buckets(
    client: ObjectStorageClient, bucket_names: Iterable[str]
) -> tuple[list[str], list[str]]:
    """Ensure required buckets exist and return (created, already_existing)."""
    created: list[str] = []
    existing: list[str] = []

    for bucket_name in bucket_names:
        if client.ensure_bucket(bucket_name):
            created.append(bucket_name)
        else:
            existing.append(bucket_name)

    return created, existing


def apply_bucket_plan(client: ObjectStorageClient, plan: BucketPlan) -> bool:
    created = client.ensure_bucket(plan.name)
    client.ensure_prefixes(plan.name, list(plan.prefixes))
    return created


def apply_bucket_plans(
    client: ObjectStorageClient, plans: Iterable[BucketPlan]
) -> tuple[list[str], list[str]]:
    created: list[str] = []
    existing: list[str] = []

    for plan in plans:
        if apply_bucket_plan(client, plan):
            created.append(plan.name)
        else:
            existing.append(plan.name)

    return created, existing
