"""Shared S3-compatible object storage client utilities."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import boto3
from botocore.client import BaseClient
from botocore.config import Config
from botocore.exceptions import ClientError

from common.utils import get_logger

logger = get_logger(__name__)

# 412: the condition did not hold. 409: R2 / S3 refused because another
# conditional write to the same key was in flight. Both mean "someone else
# wrote first; read again and retry".
_LOST_RACE_ERROR_CODES = frozenset(
    {"PreconditionFailed", "412", "ConditionalRequestConflict", "409"}
)


class PreconditionFailedError(Exception):
    """A conditional write found the object changed since it was read."""


@dataclass(frozen=True)
class ObjectStorageConfig:
    """Connection settings for S3-compatible object storage."""

    endpoint_url: str
    access_key: str
    secret_key: str
    region: str = "us-east-1"

    @classmethod
    def from_env(cls) -> ObjectStorageConfig:
        """Build storage configuration from environment variables."""
        endpoint_url = os.environ.get("AWS_ENDPOINT_URL", "").strip()
        access_key = os.environ.get("AWS_ACCESS_KEY_ID", "").strip()
        secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY", "").strip()
        region = os.environ.get("AWS_REGION", "us-east-1").strip()

        if not endpoint_url:
            raise ValueError("AWS_ENDPOINT_URL is not set.")
        if not access_key or not secret_key:
            raise ValueError("AWS_ACCESS_KEY_ID or AWS_SECRET_ACCESS_KEY is not set.")

        return cls(
            endpoint_url=endpoint_url,
            access_key=access_key,
            secret_key=secret_key,
            region=region,
        )


class ObjectStorageClient:
    """Wrapper around boto3 S3 client for object storage operations."""

    def __init__(
        self,
        config: ObjectStorageConfig | None = None,
        s3_client: BaseClient | None = None,
    ) -> None:
        self.config = config or ObjectStorageConfig.from_env()
        self.s3 = s3_client or boto3.client(
            "s3",
            endpoint_url=self.config.endpoint_url,
            aws_access_key_id=self.config.access_key,
            aws_secret_access_key=self.config.secret_key,
            config=Config(signature_version="s3v4"),
            region_name=self.config.region,
        )

    def get_storage_options(self) -> dict[str, str | dict[str, str]]:
        """Return object storage options consumable by libraries like Polars."""
        return {
            "key": self.config.access_key,
            "secret": self.config.secret_key,
            "endpoint_url": self.config.endpoint_url,
            "client_kwargs": {"region_name": self.config.region},
        }

    def upload_file(
        self, bucket_name: str, file_path: str, object_name: str | None = None
    ) -> None:
        """Upload a local file to object storage."""
        if object_name is None:
            object_name = Path(file_path).name

        try:
            self.s3.upload_file(file_path, bucket_name, object_name)
            logger.info(
                "File %s uploaded to %s/%s", file_path, bucket_name, object_name
            )
        except Exception as error:
            logger.error("Error uploading file: %s", error)
            raise

    def upload_bytes(
        self,
        bucket_name: str,
        object_name: str,
        body: bytes,
        content_type: str | None = None,
    ) -> None:
        """Upload in-memory bytes to object storage."""
        params: dict[str, str | bytes] = {
            "Bucket": bucket_name,
            "Key": object_name,
            "Body": body,
        }
        if content_type:
            params["ContentType"] = content_type

        try:
            self.s3.put_object(**params)
            logger.info("Uploaded bytes to %s/%s", bucket_name, object_name)
        except Exception as error:
            logger.error("Error uploading bytes: %s", error)
            raise

    def put_object_if_unchanged(
        self,
        bucket_name: str,
        object_name: str,
        body: bytes,
        *,
        etag: str | None,
        content_type: str | None = None,
    ) -> str:
        """Write only if the object is still the one read with ``etag``.

        ``etag=None`` means "only if the key does not exist yet"
        (``If-None-Match: *``). R2 evaluates either condition atomically with
        the write, so of two writers that read the same version, exactly one
        succeeds; the other gets PreconditionFailedError and must re-read.

        Returns the new object's ETag, to pass as ``etag`` on the next write.
        """
        params: dict[str, str | bytes] = {
            "Bucket": bucket_name,
            "Key": object_name,
            "Body": body,
        }
        if etag is None:
            params["IfNoneMatch"] = "*"
        else:
            params["IfMatch"] = etag
        if content_type:
            params["ContentType"] = content_type

        try:
            response = self.s3.put_object(**params)
        except ClientError as error:
            code = error.response.get("Error", {}).get("Code", "")
            if code in _LOST_RACE_ERROR_CODES:
                raise PreconditionFailedError(
                    f"s3://{bucket_name}/{object_name} changed since it was read"
                ) from error
            logger.error("Error uploading bytes: %s", error)
            raise
        logger.info("Uploaded bytes to %s/%s", bucket_name, object_name)
        return response["ETag"]

    def get_etag_or_none(self, bucket_name: str, object_name: str) -> str | None:
        """The object's current ETag without downloading it; None if it is absent."""
        try:
            response = self.s3.head_object(Bucket=bucket_name, Key=object_name)
        except ClientError as error:
            error_code = error.response.get("Error", {}).get("Code", "")
            if error_code in {"404", "NoSuchKey", "NotFound"}:
                return None
            logger.error(
                "Error reading the ETag of %s in %s: %s",
                object_name,
                bucket_name,
                error,
            )
            raise
        return response["ETag"]

    def download_file(self, bucket_name: str, object_name: str, file_path: str) -> None:
        """Download an object into a local file path."""
        try:
            self.s3.download_file(bucket_name, object_name, file_path)
            logger.info(
                "File %s downloaded from %s to %s",
                object_name,
                bucket_name,
                file_path,
            )
        except Exception as error:
            logger.error("Error downloading file: %s", error)
            raise

    def list_files(self, bucket_name: str, prefix: str = "") -> list[str]:
        """List object keys under the bucket/prefix."""
        try:
            response = self.s3.list_objects_v2(Bucket=bucket_name, Prefix=prefix)
            files = [obj["Key"] for obj in response.get("Contents", [])]
            logger.info("Files in %s/%s: %s", bucket_name, prefix, files)
            return files
        except Exception as error:
            logger.error("Error listing files: %s", error)
            raise

    def list_keys(self, bucket_name: str, prefix: str = "") -> list[str]:
        """List every object key under the bucket/prefix, across all pages.

        Unlike list_files(), this follows continuation tokens (one
        list_objects_v2 call stops at 1,000 keys) and does not log the keys.
        """
        paginator = self.s3.get_paginator("list_objects_v2")
        return [
            obj["Key"]
            for page in paginator.paginate(Bucket=bucket_name, Prefix=prefix)
            for obj in page.get("Contents", [])
        ]

    def delete_file(self, bucket_name: str, object_name: str) -> None:
        """Delete a single object from a bucket."""
        try:
            self.s3.delete_object(Bucket=bucket_name, Key=object_name)
            logger.info("File %s deleted from %s", object_name, bucket_name)
        except Exception as error:
            logger.error("Error deleting file: %s", error)
            raise

    def delete_folder(self, bucket_name: str, prefix: str) -> None:
        """Delete all objects matching the provided prefix."""
        try:
            response = self.s3.list_objects_v2(Bucket=bucket_name, Prefix=prefix)

            if "Contents" not in response:
                logger.info(
                    "No files found with prefix '%s' in bucket '%s'",
                    prefix,
                    bucket_name,
                )
                return

            objects_to_delete = [{"Key": obj["Key"]} for obj in response["Contents"]]

            delete_response = self.s3.delete_objects(
                Bucket=bucket_name,
                Delete={"Objects": objects_to_delete},
            )

            deleted_count = len(delete_response.get("Deleted", []))
            logger.info(
                "Successfully deleted %s objects under prefix '%s'",
                deleted_count,
                prefix,
            )

            if "Errors" in delete_response:
                raise RuntimeError(
                    f"Errors occurred during batch delete: {delete_response['Errors']}"
                )
        except Exception as error:
            logger.error("Error deleting folder '%s': %s", prefix, error)
            raise

    def create_bucket(self, bucket_name: str) -> None:
        """Create a bucket."""
        try:
            self.s3.create_bucket(Bucket=bucket_name)
            logger.info("Bucket %s created", bucket_name)
        except Exception as error:
            logger.error("Error creating bucket: %s", error)
            raise

    def bucket_exists(self, bucket_name: str) -> bool:
        """Return True when bucket exists, False when not found."""
        try:
            self.s3.head_bucket(Bucket=bucket_name)
            return True
        except ClientError as error:
            error_code = error.response.get("Error", {}).get("Code", "")
            if error_code in {"404", "NoSuchBucket", "NotFound"}:
                return False

            logger.error("Error checking bucket existence: %s", error)
            raise

    def ensure_bucket(self, bucket_name: str) -> bool:
        """Ensure bucket existence; returns True only when newly created."""
        if self.bucket_exists(bucket_name):
            logger.info("Bucket %s already exists", bucket_name)
            return False

        self.create_bucket(bucket_name)
        return True

    def ensure_prefixes(self, bucket_name: str, prefixes: list[str]) -> None:
        """Ensure prefix placeholders exist under a bucket."""
        for prefix in prefixes:
            normalized = prefix if prefix.endswith("/") else f"{prefix}/"
            self.s3.put_object(Bucket=bucket_name, Key=normalized, Body=b"")
            logger.info("Ensured prefix s3://%s/%s", bucket_name, normalized)

    def get_object(self, bucket_name: str, object_name: str) -> bytes:
        """Get object bytes from storage."""
        try:
            response = self.s3.get_object(Bucket=bucket_name, Key=object_name)
            logger.info("Object %s retrieved from %s", object_name, bucket_name)
            return response["Body"].read()
        except Exception as error:
            logger.error(
                "Error getting object %s from %s: %s", object_name, bucket_name, error
            )
            raise

    def get_object_or_none(self, bucket_name: str, object_name: str) -> bytes | None:
        """Get object bytes from storage; returns None if the object does not exist."""
        found = self.get_object_with_etag_or_none(bucket_name, object_name)
        return None if found is None else found[0]

    def get_object_with_etag_or_none(
        self, bucket_name: str, object_name: str
    ) -> tuple[bytes, str] | None:
        """Get object bytes and the ETag to pass to put_object_if_unchanged().

        None if the object does not exist.
        """
        try:
            response = self.s3.get_object(Bucket=bucket_name, Key=object_name)
            logger.info("Object %s retrieved from %s", object_name, bucket_name)
            return response["Body"].read(), response["ETag"]
        except ClientError as error:
            error_code = error.response.get("Error", {}).get("Code", "")
            if error_code in {"404", "NoSuchKey"}:
                logger.info("Object %s not found in %s", object_name, bucket_name)
                return None
            logger.error(
                "Error getting object %s from %s: %s", object_name, bucket_name, error
            )
            raise
