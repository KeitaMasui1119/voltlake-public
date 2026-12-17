"""Unit tests for setup/object_storage_bucket_setup.py and its CLI plans.

The fake client implements only bucket creation and prefix markers. R2 answers
CreateBucket-with-Object-Lock and PutObjectLockConfiguration with 501
NotImplemented (issue #115), so bootstrap-storage must not reach for either:
any Object Lock call here fails with AttributeError on the fake.
"""

from __future__ import annotations

from typing import cast

from cli.commands.storage import DEFAULT_BUCKET_PLANS, DEFAULT_PREFIXES
from common.storage_client import ObjectStorageClient
from setup.object_storage_bucket_setup import (
    BucketPlan,
    apply_bucket_plan,
    apply_bucket_plans,
)


class _FakeStorageClient:
    def __init__(self, existing_buckets: set[str] | None = None) -> None:
        self.buckets = set(existing_buckets or ())
        self.prefixes: dict[str, list[str]] = {}

    def ensure_bucket(self, bucket_name: str) -> bool:
        if bucket_name in self.buckets:
            return False
        self.buckets.add(bucket_name)
        return True

    def ensure_prefixes(self, bucket_name: str, prefixes: list[str]) -> None:
        self.prefixes[bucket_name] = list(prefixes)


def _client(fake: _FakeStorageClient) -> ObjectStorageClient:
    return cast(ObjectStorageClient, fake)


def test_apply_bucket_plan_creates_missing_bucket_with_prefixes() -> None:
    fake = _FakeStorageClient()

    created = apply_bucket_plan(
        _client(fake), BucketPlan(name="bucket-a", prefixes=("raw", "bronze"))
    )

    assert created is True
    assert fake.buckets == {"bucket-a"}
    assert fake.prefixes == {"bucket-a": ["raw", "bronze"]}


def test_apply_bucket_plan_reports_existing_bucket_and_still_ensures_prefixes() -> None:
    fake = _FakeStorageClient(existing_buckets={"bucket-a"})

    created = apply_bucket_plan(
        _client(fake), BucketPlan(name="bucket-a", prefixes=("raw",))
    )

    assert created is False
    assert fake.prefixes == {"bucket-a": ["raw"]}


def test_apply_bucket_plans_splits_created_from_existing() -> None:
    fake = _FakeStorageClient(existing_buckets={"old"})

    created, existing = apply_bucket_plans(
        _client(fake),
        [BucketPlan(name="new", prefixes=()), BucketPlan(name="old", prefixes=())],
    )

    assert created == ["new"]
    assert existing == ["old"]


def test_default_plans_apply_without_any_object_lock_call() -> None:
    fake = _FakeStorageClient()

    created, existing = apply_bucket_plans(_client(fake), DEFAULT_BUCKET_PLANS)

    assert created == ["jp-power-grid-dev", "jp-power-grid-sandbox"]
    assert existing == []
    assert fake.prefixes == {
        "jp-power-grid-dev": list(DEFAULT_PREFIXES),
        "jp-power-grid-sandbox": list(DEFAULT_PREFIXES),
    }
