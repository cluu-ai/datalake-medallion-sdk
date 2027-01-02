"""The native S3 client of the orphan sweep, set up from a PyIceberg FileIO."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from ._core import S3Sweep

S3_SCHEMES = frozenset({"s3", "s3a", "s3n"})
# FileIO settings that decide who signs the requests or how they travel and that
# the native client does not take: the sweep then stays on the FileIO.
_FILE_IO_ONLY = (
    "s3.role-arn",
    "client.role-arn",
    "s3.signer",
    "s3.anonymous",
    "s3.proxy-uri",
)


def sweep_for(properties: Mapping[str, Any]) -> S3Sweep | None:
    """An S3 client with the endpoint, region and credentials of a PyIceberg
    FileIO; ``None`` when the FileIO is set up in a way only it can honour."""
    if any(properties.get(name) for name in _FILE_IO_ONLY):
        return None

    def first(*names: str) -> str | None:
        return next((str(properties[n]) for n in names if properties.get(n)), None)

    endpoint = first("s3.endpoint")
    virtual = str(properties.get("s3.force-virtual-addressing", "")).lower() == "true"
    return S3Sweep(
        region=first("s3.region", "client.region"),
        endpoint_url=endpoint,
        force_path_style=endpoint is not None and not virtual,  # as PyArrow does
        profile=first("s3.profile-name", "client.profile-name"),
        access_key_id=first("s3.access-key-id", "client.access-key-id"),
        secret_access_key=first("s3.secret-access-key", "client.secret-access-key"),
        session_token=first("s3.session-token", "client.session-token"),
    )
