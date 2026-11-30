"""HTTPX transport for the blocking ReductStore client."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Iterator

import httpx

from reduct._http_common import (
    API_PREFIX,
    check_server_api_version,
    extract_api_version,
    request_headers,
)
from reduct.error import ReductError


class HttpClient:
    """Blocking HTTP transport which maps protocol errors to ``ReductError``."""

    def __init__(
        self,
        url: str,
        api_token: str | None = None,
        timeout: float | None = None,
        extra_headers: dict[str, str] | None = None,
        **kwargs,
    ):
        self._url = url + API_PREFIX
        self._headers = (
            {"Authorization": f"Bearer {api_token}"} if api_token is not None else {}
        )
        if extra_headers:
            self._headers.update(extra_headers)
        self._api_version: tuple[int, int] | None = None
        self._client = kwargs.pop("client", None)
        self._owns_client = self._client is None
        if self._client is None:
            self._client = httpx.Client(
                timeout=timeout,
                verify=kwargs.pop("verify_ssl", True),
                http2=kwargs.pop("http2", False),
            )

    def close(self) -> None:
        """Close the client only when this transport created it."""
        if self._owns_client:
            self._client.close()

    @contextmanager
    def request(
        self, method: str, path: str = "", **kwargs
    ) -> Iterator[httpx.Response]:
        """Make a streaming request and leave response lifetime to the caller."""
        headers, expect100 = request_headers(self._headers, kwargs)
        if expect100:
            headers["Expect"] = "100-continue"
        if "data" in kwargs:
            kwargs["content"] = kwargs.pop("data")
        try:
            with self._client.stream(
                method, f"{self._url}{path.strip()}", headers=headers, **kwargs
            ) as response:
                self._check_response(response)
                yield response
        except httpx.RequestError as error:
            raise ReductError(-1, str(error)) from None

    def _check_response(self, response: httpx.Response) -> None:
        api_version = response.headers.get("x-reduct-api")
        if api_version is not None:
            check_server_api_version(api_version)
            if self._api_version is None:
                self._api_version = extract_api_version(api_version)
        if response.is_success:
            return
        raise ReductError(
            response.status_code,
            response.headers.get("x-reduct-error", "Unknown error"),
        )

    def request_all(
        self, method: str, path: str = "", **kwargs
    ) -> tuple[bytes, dict[str, str]]:
        """Make a request and return its complete body and headers."""
        with self.request(method, path, **kwargs) as response:
            return response.read(), dict(response.headers)

    def request_chunked(
        self, method: str, path: str = "", chunk_size: int = 1024, **kwargs
    ) -> Iterator[bytes]:
        """Yield response chunks while reliably closing the stream."""
        with self.request(method, path, **kwargs) as response:
            yield from response.iter_bytes(chunk_size)

    @property
    def api_version(self) -> tuple[int, int] | None:
        """The server API version first observed by this transport."""
        return self._api_version
