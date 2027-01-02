"""S3 listing and batched deletion for the orphan sweep of ``LakeMaintenance``.

PyArrow deletes one object per request and, after each one, writes an empty
object named like the parent directory (``metadata/``) to keep the directory
visible. On a table that is a write per deleted file, many of them to the same
key, which S3 throttles (``SlowDown``); with Iceberg's object storage layout,
where every data file has its own directory, each deleted file also leaves an
empty object behind for good. ``DeleteObjects`` takes 1,000 keys per request
and writes nothing.
"""

from __future__ import annotations

import time
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

S3_SCHEMES = frozenset({"s3", "s3a", "s3n"})
DELETE_BATCH = 1_000  # the limit of DeleteObjects
# Codes S3 reports per key inside a successful DeleteObjects response.
_RETRYABLE = frozenset({"SlowDown", "InternalError", "ServiceUnavailable", "RequestTimeout"})
_ROUNDS = 5
# FileIO settings that decide who signs the requests or how they travel and that
# have no direct boto3 counterpart here: the sweep then stays on the FileIO.
_FILE_IO_ONLY = (
    "s3.role-arn",
    "client.role-arn",
    "s3.signer",
    "s3.anonymous",
    "s3.proxy-uri",
)


@dataclass(frozen=True, slots=True)
class S3Object:
    key: str
    size: int
    modified: float
    """Last modification, seconds since the epoch."""

    @property
    def is_directory_marker(self) -> bool:
        return self.size == 0 and self.key.endswith("/")


def client_for(properties: Mapping[str, Any]) -> Any | None:
    """A boto3 S3 client with the endpoint, region and credentials of a
    PyIceberg FileIO; ``None`` when boto3 is missing or the FileIO is set up in
    a way only the FileIO can honour."""
    if any(properties.get(name) for name in _FILE_IO_ONLY):
        return None
    try:
        import boto3
        from botocore.config import Config
    except ImportError:
        return None

    def first(*names: str) -> str | None:
        return next((str(properties[n]) for n in names if properties.get(n)), None)

    endpoint = first("s3.endpoint")
    virtual = str(properties.get("s3.force-virtual-addressing", "")).lower() == "true"
    options: dict[str, Any] = {"retries": {"mode": "adaptive", "max_attempts": 10}}
    if endpoint and not virtual:
        options["s3"] = {"addressing_style": "path"}  # as PyArrow does with an endpoint
    session = boto3.Session(profile_name=first("s3.profile-name", "client.profile-name"))
    return session.client(
        "s3",
        endpoint_url=endpoint,
        region_name=first("s3.region", "client.region"),
        aws_access_key_id=first("s3.access-key-id", "client.access-key-id"),
        aws_secret_access_key=first("s3.secret-access-key", "client.secret-access-key"),
        aws_session_token=first("s3.session-token", "client.session-token"),
        config=Config(**options),
    )


def list_directory(client: Any, bucket: str, directory: str) -> Iterator[S3Object]:
    """Every object below ``directory``. The prefix ends in ``/``: a sibling
    whose name only starts the same (``app_logs_quarantine`` next to
    ``app_logs``) is never listed."""
    prefix = directory.strip("/") + "/"
    if prefix == "/":
        raise ValueError("refusing to list a whole bucket as one table")
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", ()):
            yield S3Object(item["Key"], item["Size"], item["LastModified"].timestamp())


def delete_keys(client: Any, bucket: str, keys: Sequence[str]) -> None:
    """Deletes ``keys``, up to 1,000 per request. Keys S3 throttles are sent
    again; what is left after that raises ``OSError`` once every batch was
    tried, so one bad key does not keep the others."""
    failed: list[tuple[str, str]] = []
    for start in range(0, len(keys), DELETE_BATCH):
        pending = list(keys[start : start + DELETE_BATCH])
        for attempt in range(_ROUNDS):
            response = client.delete_objects(
                Bucket=bucket,
                Delete={"Objects": [{"Key": key} for key in pending], "Quiet": True},
            )
            errors = response.get("Errors", ())
            failed += [(e["Key"], e["Code"]) for e in errors if e["Code"] not in _RETRYABLE]
            pending = [e["Key"] for e in errors if e["Code"] in _RETRYABLE]
            if not pending:
                break
            if attempt + 1 < _ROUNDS:
                time.sleep(min(0.2 * 2**attempt, 2.0))
        failed += [(key, "throttled") for key in pending]
    if failed:
        key, code = failed[0]
        raise OSError(f"{len(failed)} objects of {bucket} were not deleted (first: {key}, {code})")
