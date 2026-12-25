"""Names the documentation's code snippets use without defining them (scripts/check_snippets.py).

A snippet that uses one of these names without binding it imports it from here, so that it is
type-checked as if the application around it had defined it. Keep the declarations close to what
the snippets assume: the message classes of the examples, the resources and objects of an
application (`client`, `orders`, `db`), and its own helpers.
"""

import asyncio as asyncio
import contextlib as contextlib
import json as json
import logging as logging
import math as math
import os as os
import pathlib as pathlib
import signal as signal
import sqlite3 as sqlite3
import threading as threading
import time as time
import types as types
from collections.abc import AsyncGenerator as AsyncGenerator
from collections.abc import Sequence as Sequence
from contextvars import ContextVar as ContextVar
from datetime import datetime as datetime
from datetime import timedelta as timedelta
from decimal import Decimal as Decimal
from typing import Any as Any

import pytest as pytest
from pydantic import BaseModel as BaseModel
from pydantic import ValidationError as ValidationError

import fanferro as fanferro
from fanferro import Message as Message
from fanferro import Payload as Payload
from fanferro import PreparedMessage as PreparedMessage
from fanferro import RetryPolicy as RetryPolicy
from fanferro import WireMessage as WireMessage
from fanferro import aws as aws
from fanferro import matchers as matchers
from fanferro import testing as testing
from fanferro.codecs import CodecRegistry as CodecRegistry
from fanferro.codecs import EncodedBody as EncodedBody
from fanferro.envelopes import default_envelopes as default_envelopes
from fanferro.envelopes.compat import MetadataProtobuf as MetadataProtobuf
from fanferro.middleware import HandlerNext as HandlerNext
from fanferro.middleware import PrepareNext as PrepareNext
from fanferro.middleware import PublishContext as PublishContext
from fanferro.outbox import OutboxRecord as OutboxRecord
from fanferro.testing import build_message as build_message
from fanferro.testing import consume_until as consume_until
from fanferro.testing import dispatch as dispatch
from fanferro.testing import dispatch_batch as dispatch_batch
from fanferro.testing import drain as drain
from fanferro.testing import peek as peek
from fanferro.testing import record_published as record_published
from fanferro.testing import wait_for as wait_for

# Message classes: the snippets build them with the fields their page defines, or `(...)`; the
# attributes are those the snippets read.

class _Model:
    def __init__(self, *arguments: Any, **fields: Any) -> None: ...

class OrderPlaced(_Model):
    order_id: str
    customer_id: str
    amount_cents: int
    express: bool

class OrderPlacedV2(_Model):
    order_id: str

class OrderShipped(_Model):
    order_id: str

class OrderCreated(_Model):
    id: int
    total: int
    test: bool

class Order(_Model):
    id: int

class OrderV1(_Model): ...
class OrderV2(_Model): ...
class CancelledV2(_Model): ...

class InvoicePaid(_Model):
    invoice_id: str
    amount_cents: int

class InvoiceDue(_Model):
    invoice_id: str

class ReceiptSent(_Model):
    invoice_id: str

class PaymentCaptured(_Model):
    payment_id: str
    amount: int

class PaymentFailed(_Model):
    payment_id: str

class SignedUp(_Model):
    user_id: str
    email: str

class SignedUpV1(_Model):
    user_id: str

class ResizeImage(_Model):
    id: int

class Job(_Model):
    id: str

class MyEvent(_Model):
    id: str

class Line(_Model):
    sku: str

class AvroRecord:
    """A class of a schema library the snippets encode with a codec of their own."""

    def serialize(self) -> bytes: ...
    @classmethod
    def deserialize(cls, data: bytes) -> AvroRecord: ...

class asyncpg:
    """The parts of asyncpg (not installed) that the snippets use."""

    @staticmethod
    def create_pool(
        dsn: str, *, min_size: int = 10, command_timeout: float | None = None
    ) -> contextlib.AbstractAsyncContextManager[asyncpg.Pool]: ...

    class Record:
        def __getitem__(self, key: str) -> Any: ...

    class Connection:
        def transaction(self) -> contextlib.AbstractAsyncContextManager[None]: ...
        async def fetch(self, query: str, *arguments: object) -> list[asyncpg.Record]: ...
        async def execute(self, query: str, *arguments: object) -> str: ...

    class Pool:
        def acquire(self) -> contextlib.AbstractAsyncContextManager[asyncpg.Connection]: ...
        async def fetch(self, query: str, *arguments: object) -> list[asyncpg.Record]: ...
        async def execute(self, query: str, *arguments: object) -> str: ...

# The application's objects ---------------------------------------------------------------------

client: fanferro.Client
outbox: fanferro.outbox.SqliteOutbox
relay: fanferro.outbox.OutboxRelay
logger: logging.Logger
topic: fanferro.Topic
orders: fanferro.Topic
orders_topic: fanferro.Topic
events: fanferro.Topic
other_region_topic: fanferro.Topic
queue: fanferro.Queue
dlq: fanferro.Queue
jobs: fanferro.Queue
consumer: fanferro.Consumer
router: fanferro.Router
loop: asyncio.AbstractEventLoop
envelope: fanferro.Envelope
order: OrderPlaced
job: Job
message: fanferro.Message[OrderPlaced]
messages: list[fanferro.Message[OrderPlaced]]
seen: list[OrderPlaced]
attempts: list[int]
path: pathlib.Path
event: InvoicePaid
receipts: fanferro.Topic
audit: list[fanferro.Event]
s3_notification: dict[str, Any]
OUR_ACCOUNT: str

class MyEnvelope:
    """An envelope of the application's own."""

    name: str
    def wrap(self, payload: Payload) -> WireMessage: ...
    def unwrap(self, wire: WireMessage) -> Payload | None: ...

class MyAvroCodec:
    """A codec of the application's own."""

    @property
    def name(self) -> str: ...
    def can_encode(self, value: object, /) -> bool: ...
    def encode(self, value: Any, /) -> EncodedBody: ...
    def can_decode(self, target: Any, content_type: str | None, /) -> bool: ...
    def decode(self, data: bytes, target: Any, content_type: str | None, /) -> Any: ...
    def type_name(self, target: Any, /) -> str | None: ...

class MyPostgresOutbox:
    """An outbox store of the application's own."""

    def __init__(self, pool: asyncpg.Pool, lease: float = 60) -> None: ...
    async def claim_batch(self, limit: int) -> list[OutboxRecord]: ...
    async def mark_published(self, ids: Sequence[str]) -> None: ...
    async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None: ...
    async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> None: ...

class _Database:
    def transaction(self) -> Any: ...
    async def execute(self, query: str, *arguments: object) -> str: ...
    async def insert_orders(self, orders: list[OrderPlaced]) -> Any: ...
    async def insert_many(self, orders: list[OrderPlaced]) -> list[int]: ...

db: _Database
broker: fanferro.MemoryBroker
running: asyncio.Task[None]
pool: asyncpg.Pool

class _Outcome:
    ok: bool
    reason: str

class _SearchApi:
    async def index(self, documents: list[OrderPlaced]) -> list[_Outcome]: ...

api: _SearchApi

class _Inventory:
    async def available(self) -> bool: ...

inventory: _Inventory

class _Pager:
    async def notify(self, *arguments: object, **fields: object) -> None: ...
    async def trigger(self, summary: str) -> None: ...

pager: _Pager

class _Metrics:
    def observe(self, name: str | None, seconds: float) -> None: ...
    def record(self, value: float, attributes: dict[str, str | None]) -> None: ...

metrics: _Metrics
histogram: _Metrics

# The application's helpers ---------------------------------------------------------------------

def current_tenant() -> str: ...
def current_correlation_id() -> str: ...
async def index(*arguments: object) -> None: ...
async def suppress(*arguments: object) -> None: ...
async def record_open(*arguments: object) -> None: ...
async def mark_delivered(*arguments: object) -> None: ...
async def page_on_call(*arguments: object) -> None: ...
async def report(*arguments: object) -> None: ...
async def charge_card(*arguments: object) -> None: ...
async def process(*arguments: object) -> None: ...
async def store(*arguments: object) -> None: ...
async def remind(*arguments: object) -> None: ...
def upgrade(event: Any) -> Any: ...
async def place_order(client: fanferro.Client, *, order_id: int) -> None: ...
def ready() -> bool: ...
def idempotent(*arguments: object) -> Any: ...
def metrics_bridge(*arguments: object) -> Any: ...
async def handle(*arguments: Any) -> None: ...
async def main() -> None: ...
async def handle_v1(order: OrderV1) -> None: ...
async def handle_v2(order: OrderV2) -> None: ...
async def express(message: fanferro.Message[Any]) -> None: ...
async def from_returns_topic(message: fanferro.Message[Any]) -> None: ...
async def log_unknown(message: fanferro.Message[Any]) -> None: ...
async def book(payment: PaymentCaptured) -> None: ...
async def record_payment(event: InvoicePaid) -> None: ...
async def validating_handler(message: fanferro.Message[InvoicePaid]) -> None: ...
async def drain_instance(instance_id: str) -> None: ...

class _AutoScaling:
    """A boto3 Auto Scaling client."""

    async def complete_lifecycle_action(self, **parameters: object) -> None: ...

autoscaling: _AutoScaling

class orders_pb2:
    """A module protoc generated."""

    class OrderPlaced:
        order_id: str

    class OrderShipped:
        order_id: str

m = matchers
