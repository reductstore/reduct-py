"""Blocking decoders for the ReductStore batch response protocols."""

from __future__ import annotations

from functools import partial
from typing import Iterator

import httpx

from reduct.batch.batch_v1 import TIME_PREFIX, _parse_header_as_csv_row
from reduct.batch.batch_v2 import _parse_batched_headers
from reduct.sync.record import Record


def _read_all(buffer: list[bytes]) -> bytes:
    return b"".join(buffer)


def _read(buffer: list[bytes], size: int) -> Iterator[bytes]:
    while buffer:
        part = buffer.pop(0)
        for offset in range(0, len(part), size):
            yield part[offset : offset + size]


class _ResponseReader:
    """Single-pass response reader retaining bytes across record boundaries."""

    def __init__(self, response: httpx.Response):
        self._chunks = response.iter_bytes()
        self._pending = b""

    def take(self, size: int) -> list[bytes]:
        """Consume exactly one non-final record from the response."""
        result: list[bytes] = []
        remaining = size
        while remaining:
            if not self._pending:
                try:
                    self._pending = next(self._chunks)
                except StopIteration as error:
                    raise ValueError("Unexpected end of batched response") from error
            chunk = self._pending[:remaining]
            self._pending = self._pending[len(chunk) :]
            result.append(chunk)
            remaining -= len(chunk)
        return result

    def read(self, size: int) -> Iterator[bytes]:
        """Yield the unconsumed response body in chunks."""
        if self._pending:
            pending, self._pending = self._pending, b""
            for offset in range(0, len(pending), size):
                yield pending[offset : offset + size]
        for part in self._chunks:
            for offset in range(0, len(part), size):
                yield part[offset : offset + size]

    def read_all(self) -> bytes:
        """Read all remaining response data."""
        return b"".join(self.read(16_000))


def _record_readers(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    reader: _ResponseReader,
    response: httpx.Response,
    size: int,
    index: int,
    total: int,
    head: bool,
):
    if index == total:
        return (
            reader.read,
            reader.read_all,
            response.headers.get("x-reduct-last") == "true",
        )
    buffer = [] if head else reader.take(size)
    return partial(_read, buffer), partial(_read_all, buffer), False


def parse_batched_records_v1(
    response: httpx.Response, default_entry_name: str
) -> Iterator[Record]:
    """Yield v1 batched records while retaining protocol response ownership."""
    headers = list(response.headers.items())
    reader = _ResponseReader(response)
    total = sum(1 for name, _ in headers if name.lower().startswith(TIME_PREFIX))
    count = 0
    for name, value in headers:
        if name.lower().startswith(TIME_PREFIX):
            count += 1
            size, content_type, labels = _parse_header_as_csv_row(value)
            read, read_all, last = _record_readers(
                reader, response, size, count, total, response.request.method == "HEAD"
            )
            yield Record(
                timestamp=int(name[len(TIME_PREFIX) :]),
                entry=default_entry_name,
                size=size,
                last=last,
                content_type=content_type,
                labels=labels,
                read_all=read_all,
                read=read,
            )


def parse_batched_records_v2(response: httpx.Response) -> Iterator[Record]:
    """Yield v2 multi-entry batch records."""
    parsed = _parse_batched_headers(
        {name.lower(): value for name, value in response.headers.items()}
    )
    total = len(parsed)
    reader = _ResponseReader(response)
    for count, entry_header in enumerate(parsed, start=1):
        header = entry_header.header
        read, read_all, last = _record_readers(
            reader,
            response,
            header.content_length,
            count,
            total,
            response.request.method == "HEAD",
        )
        yield Record(
            timestamp=entry_header.timestamp,
            entry=entry_header.entry,
            size=header.content_length,
            last=last,
            content_type=header.content_type,
            labels=header.labels,
            read_all=read_all,
            read=read,
        )
