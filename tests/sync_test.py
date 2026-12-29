"""Focused unit tests for the optional blocking HTTPX API."""

from __future__ import annotations

from unittest.mock import patch

import httpx
import pytest

from reduct import Batch
from reduct.error import ReductError
from reduct.sync import Client
from reduct.sync.http import HttpClient


def _client(handler):
    """Create a client with a deterministic mock transport."""
    return httpx.Client(transport=httpx.MockTransport(handler))


def test_sync_client_info_and_headers():
    """The high-level client should use HTTPX with shared headers."""

    def handler(request):
        assert request.url.path == "/api/v1/info"
        assert request.headers["authorization"] == "Bearer token"
        assert request.headers["x-extra"] == "value"
        return httpx.Response(
            200,
            headers={"x-reduct-api": "1.21"},
            json={
                "version": "1.21.0",
                "bucket_count": 0,
                "usage": 0,
                "uptime": 1,
                "oldest_record": 0,
                "latest_record": 0,
                "defaults": {"bucket": {}},
            },
        )

    with Client(
        "http://example.test",
        api_token="token",
        extra_headers={"x-extra": "value"},
        client=_client(handler),
    ) as client:
        assert client.info().version == "1.21.0"


def test_sync_request_maps_protocol_and_transport_errors():
    """Protocol and connection failures should become ReductError values."""
    http = HttpClient(
        "http://example.test",
        client=_client(
            lambda _request: httpx.Response(
                403, headers={"x-reduct-api": "1.21", "x-reduct-error": "denied"}
            )
        ),
    )
    with pytest.raises(ReductError, match="denied") as error:
        http.request_all("GET", "/info")
    assert error.value.status_code == 403

    http = HttpClient(
        "http://example.test",
        client=_client(
            lambda _request: (_ for _ in ()).throw(httpx.ConnectError("down"))
        ),
    )
    with pytest.raises(ReductError, match="down") as error:
        http.request_all("GET", "/info")
    assert error.value.status_code == -1


def test_sync_request_adds_record_headers_and_streams_body():
    """Write-specific options should map to headers without buffering input."""
    received = {}

    def handler(request):
        received["headers"] = request.headers
        received["body"] = request.read()
        return httpx.Response(200, headers={"x-reduct-api": "1.21"}, content=b"ok")

    http = HttpClient("http://example.test", client=_client(handler))
    body, _ = http.request_all(
        "POST",
        "/b/test/entry",
        data=iter((b"one", b"two")),
        content_length=6,
        content_type="application/octet-stream",
        labels={"camera": "one"},
    )
    assert body == b"ok"
    assert received["body"] == b"onetwo"
    assert received["headers"]["x-reduct-label-camera"] == "one"
    assert received["headers"]["content-length"] == "6"


def test_sync_external_client_is_not_closed():
    """A caller-provided HTTPX client remains caller-owned."""
    external = _client(
        lambda _request: httpx.Response(200, headers={"x-reduct-api": "1.21"})
    )
    client = Client("http://example.test", client=external)
    client.__exit__(None, None, None)
    assert not external.is_closed
    external.close()


def test_sync_transport_configures_owned_httpx_client():
    """Timeout, TLS verification, and HTTP/2 options reach HTTPX unchanged."""
    with patch("reduct.sync.http.httpx.Client") as factory:
        transport = HttpClient(
            "http://example.test", timeout=12, verify_ssl=False, http2=True
        )
        factory.assert_called_once_with(timeout=12, verify=False, http2=True)
        transport.close()
        factory.return_value.close.assert_called_once_with()


def test_sync_query_parses_and_buffers_legacy_batch_records():
    """A blocking query should parse each record before advancing the stream."""
    calls = []

    def handler(request):
        calls.append(request.url.path)
        if request.method == "POST":
            return httpx.Response(200, headers={"x-reduct-api": "1.21"}, json={"id": 1})
        return httpx.Response(
            200,
            headers={
                "x-reduct-api": "1.21",
                "x-reduct-entries": "entry",
                "x-reduct-start-ts": "1",
                "x-reduct-0-0": "3,text/plain",
                "x-reduct-0-1": "3,text/plain",
                "x-reduct-last": "true",
            },
            content=b"onetwo",
        )

    client = Client("http://example.test", client=_client(handler))
    bucket = client.get_bucket("bucket")
    records = list(bucket.query("entry"))
    assert calls == [
        "/api/v1/b/bucket",
        "/api/v1/io/bucket/q",
        "/api/v1/io/bucket/read",
    ]
    assert [record.read_all() for record in records] == [b"one", b"two"]


def test_sync_batch_write_uses_raw_batch_payload():
    """The blocking API must not call async record callbacks for batch writes."""
    received = {}

    def handler(request):
        if request.method == "POST":
            received["body"] = request.read()
            received["headers"] = request.headers
        return httpx.Response(200, headers={"x-reduct-api": "1.21"})

    client = Client("http://example.test", client=_client(handler))
    bucket = client.get_bucket("bucket")
    batch = Batch()
    batch.add(1, b"payload", labels={"id": "one"})
    assert not bucket.write_batch("entry", batch, sync=True)
    assert received["body"] == b"payload"
    assert received["headers"]["x-reduct-sync-write"] == "true"
