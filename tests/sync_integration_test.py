"""Representative integration coverage for the blocking HTTPX client."""

from __future__ import annotations

from reduct import Batch, Permissions, ReductError
from reduct.sync import Client


def test_sync_client_bucket_io(url, api_token, random_prefix):
    """Create, write, read, query, batch-write, and update through ``reduct.sync``."""
    bucket_name = f"{random_prefix}-sync"
    with Client(url, api_token=api_token) as client:
        assert client.info().version >= "1.10.0"
        bucket = client.create_bucket(bucket_name)
        try:
            bucket.write("entry", b"one", timestamp=1, labels={"number": "1"})
            with bucket.read("entry", timestamp=1) as record:
                assert record.labels == {"number": "1"}
                assert record.read_all() == b"one"

            batch = Batch()
            batch.add(2, b"two", labels={"number": "2"})
            assert not bucket.write_batch("entry", batch, sync=True)
            records = list(bucket.query("entry"))
            assert [(record.timestamp, record.read_all()) for record in records] == [
                (1, b"one"),
                (2, b"two"),
            ]

            bucket.update("entry", 2, {"number": "updated"})
            with bucket.read("entry", timestamp=2, head=True) as record:
                assert record.labels == {"number": "updated"}
        finally:
            try:
                bucket.remove()
            except ReductError as error:
                if error.status_code not in (404, 409):
                    raise


def test_sync_client_token_lifecycle(url, api_token, random_prefix):
    """Exercise blocking token creation, lookup, rotation, listing, and removal."""
    token_name = f"{random_prefix}-sync-token"
    with Client(url, api_token=api_token) as client:
        value = client.create_token(token_name, Permissions(full_access=True))
        try:
            assert value
            assert client.get_token(token_name).permissions.full_access
            assert token_name in [token.name for token in client.get_token_list()]
            assert client.rotate_token(token_name) != value
        finally:
            client.remove_token(token_name)
