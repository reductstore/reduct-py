"""Blocking HTTPX-backed ReductStore API.

Install it with ``pip install 'reduct-py[httpx]'`` and import ``Client`` from
this namespace; the top-level :mod:`reduct` API remains asynchronous.
"""

from reduct.sync.bucket import Bucket
from reduct.sync.client import Client
from reduct.sync.record import Record

__all__ = ["Bucket", "Client", "Record"]
