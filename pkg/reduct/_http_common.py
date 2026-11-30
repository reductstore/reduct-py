"""Transport-neutral pieces of the ReductStore HTTP protocol."""

from __future__ import annotations

import warnings

from reduct.error import ReductError
from reduct.version import __version__

VERSION_MAJOR, VERSION_MINOR = map(int, __version__.split(".")[:2])
API_PREFIX = "/api/v1"
FILE_SIZE_FOR_100_CONTINUE = 64_000_000


def request_headers(
    default_headers: dict[str, str], kwargs: dict
) -> tuple[dict[str, str], bool]:
    """Pop Reduct-specific options and make the final request headers."""
    extra_headers = dict(kwargs.pop("extra_headers", {}))
    expect100 = False
    if "content_length" in kwargs:
        content_length = kwargs.pop("content_length")
        if content_length is not None:
            extra_headers["Content-Length"] = str(content_length)
            expect100 = content_length > FILE_SIZE_FOR_100_CONTINUE
    if "content_type" in kwargs:
        extra_headers["Content-Type"] = str(kwargs.pop("content_type"))
    if "labels" in kwargs:
        labels = kwargs.pop("labels")
        if labels:
            extra_headers.update(
                {f"x-reduct-label-{name}": str(value) for name, value in labels.items()}
            )
    return dict(default_headers, **extra_headers), expect100


def extract_api_version(version: str) -> tuple[int, int]:
    """Extract a major/minor version from an API header."""
    major, minor = version.split(".")
    return int(major), int(minor)


def check_server_api_version(api_version: str) -> None:
    """Check server compatibility and warn for old compatible servers."""
    major, minor = extract_api_version(api_version)
    if major != VERSION_MAJOR:
        raise ReductError(
            400,
            f"Unsupported API version {major}.{minor}. "
            f"Client version is {VERSION_MAJOR}.{VERSION_MINOR}.",
        )
    if minor + 2 < VERSION_MINOR:
        warnings.warn(
            f"Warning: Server API version is too old: {api_version}, "
            f"please update the server to {VERSION_MAJOR}.{VERSION_MINOR}\\n",
            UserWarning,
        )
