"""Blocking record model and response parser."""

# pylint: disable=duplicate-code

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Callable, Iterator

import httpx

from reduct.record import LABEL_PREFIX
from reduct.time import unix_timestamp_to_datetime


@dataclass
class Record:  # pylint: disable=too-many-instance-attributes
    """A record returned by the blocking query and read APIs."""

    timestamp: int
    entry: str | None
    size: int
    last: bool
    content_type: str
    read_all: Callable[[], bytes]
    read: Callable[[int], Iterator[bytes]]
    labels: dict[str, str]

    def get_datetime(self) -> datetime:
        """Get the timestamp as a UTC datetime."""
        return unix_timestamp_to_datetime(self.timestamp)


def parse_record(resp: httpx.Response, entry_name: str, last: bool = True) -> Record:
    """Parse a single-record response without consuming its body."""
    labels = {
        name[len(LABEL_PREFIX) :]: value
        for name, value in resp.headers.items()
        if name.lower().startswith(LABEL_PREFIX)
    }
    return Record(
        timestamp=int(resp.headers["x-reduct-time"]),
        entry=entry_name,
        size=int(resp.headers["content-length"]),
        last=last,
        content_type=resp.headers.get("content-type", "application/octet-stream"),
        read_all=resp.read,
        read=resp.iter_bytes,
        labels=labels,
    )
