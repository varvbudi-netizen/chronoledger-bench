"""Length-prefixed JSON client frames and a bounded multiplexed service adapter."""

from __future__ import annotations

import inspect
import struct
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from threading import Lock
from typing import Any

from .compat.formats import canonical, parse
from .routing import identifier, require_integer
from .types import ChronoError, ValidationError, WalCorruptionError

HEADER = struct.Struct(">I")
DEFAULT_LIMIT = 16 * 1024 * 1024
CLIENT_VERSIONS = (2, 3)

LEDGER_METHODS = frozenset(
    (
        "partition_for",
        "create_group",
        "create_account",
        "deposit",
        "transfer",
        "place_hold",
        "capture_hold",
        "partial_refund",
        "release_hold",
        "advance_tick",
        "posted_balance",
        "available_balance",
        "balance_at",
        "group_exposure",
        "verify_conservation",
        "state_digest",
        "open_period",
    )
)
EXTENDED_METHODS = frozenset(
    (
        "request_payout",
        "get_payout",
        "dispatch_pending",
        "reconcile",
        "close_period",
        "statement",
        "post_adjustment",
    )
)
ADMIN_METHODS = frozenset(
    (
        "format_floor",
        "current_lsn",
        "committed_lsn",
        "epoch",
        "role",
        "set_role",
        "promote_leader",
        "export_replication",
        "apply_replication",
        "ack_quorum",
        "activate_v3",
        "recover",
        "compact",
        "run_gc",
    )
)


def encode_frame(message: dict, *, limit=DEFAULT_LIMIT) -> bytes:
    if not isinstance(message, dict):
        raise ValidationError("Expected a JSON object")
    body = canonical(message)
    if len(body) > limit:
        raise ValidationError("Frame exceeds negotiated limit")
    return HEADER.pack(len(body)) + body


def decode_body(raw: bytes) -> dict:
    try:
        return parse(raw)
    except WalCorruptionError as exc:
        raise ValidationError("Malformed client JSON") from exc


def decode_frame(raw: bytes, *, limit=DEFAULT_LIMIT) -> dict:
    if len(raw) < HEADER.size:
        raise ValidationError("Incomplete frame length")
    (size,) = HEADER.unpack_from(raw)
    if size > limit or len(raw) != HEADER.size + size:
        raise ValidationError("Invalid frame length")
    return decode_body(raw[HEADER.size :])


class FrameDecoder:
    """Incremental decoder for arbitrary transport chunk boundaries."""

    def __init__(self, *, limit=DEFAULT_LIMIT):
        self.limit = require_integer(limit, "frame limit", 1)
        self._data = bytearray()
        self._expected = None
        self.closed = False

    def feed(self, chunk: bytes) -> list[dict]:
        if self.closed:
            raise ValidationError("Stream closed")
        if not isinstance(chunk, (bytes, bytearray, memoryview)):
            raise ValidationError("Expected binary data")
        view = memoryview(chunk)
        messages = []
        while view:
            target = self._expected if self._expected is not None else HEADER.size
            take = min(len(view), target - len(self._data))
            self._data.extend(view[:take])
            view = view[take:]
            if len(self._data) < target:
                break
            if self._expected is None:
                (self._expected,) = HEADER.unpack(self._data)
                self._data.clear()
                if not 0 < self._expected <= self.limit:
                    self.closed = True
                    raise ValidationError("Invalid frame length")
            else:
                body = bytes(self._data)
                self._data.clear()
                self._expected = None
                try:
                    messages.append(decode_body(body))
                except ValidationError:
                    self.closed = True
                    raise
        return messages

    def finish(self):
        self.closed = True
        if self._expected is not None or self._data:
            raise ValidationError("Truncated client frame")


@dataclass(frozen=True)
class Request:
    version: int
    request_id: str
    method: str
    args: tuple[Any, ...]
    kwargs: dict[str, Any]

    @classmethod
    def parse(cls, obj):
        if not isinstance(obj, dict):
            raise ValidationError("Expected request object")
        extra = obj.keys() - {"version", "request_id", "method", "args", "kwargs"}
        if extra:
            raise ValidationError(f"Unknown request fields {sorted(extra)}")
        version = obj.get("version")
        if type(version) is not int or version not in CLIENT_VERSIONS:
            raise ValidationError("Unsupported protocol version")
        request_id = identifier(obj.get("request_id"), "request_id")
        method = identifier(obj.get("method"), "method")
        args = obj.get("args", [])
        kwargs = obj.get("kwargs", {})
        if not isinstance(args, list) or not isinstance(kwargs, dict):
            raise ValidationError("Invalid call arguments")
        if any(not isinstance(key, str) for key in kwargs):
            raise ValidationError("Expected string argument names")
        return cls(version, request_id, method, tuple(args), kwargs)

    def bind(self, service, *, admin=False):
        if self.method in ADMIN_METHODS and not admin:
            raise ValidationError("Administrative command unavailable")
        if self.method in EXTENDED_METHODS and self.version < 3:
            raise ValidationError("Requires client protocol 3")
        if self.method not in LEDGER_METHODS | EXTENDED_METHODS | ADMIN_METHODS:
            raise ValidationError("Unknown client command")
        handler = getattr(service, self.method)
        try:
            bound = inspect.signature(handler).bind(*self.args, **self.kwargs)
        except TypeError as exc:
            raise ValidationError("Invalid argument list") from exc
        return handler, bound

    def response(self, *, value=None, error=None):
        data = {"version": self.version, "request_id": self.request_id}
        if error is None:
            data["result"] = value
        else:
            data["error"] = {"code": error.code, "message": str(error)}
        return data


class ClientEndpoint:
    """Dispatch independent calls without holding a transport lock during service I/O."""

    def __init__(
        self, service, *, admin=False, workers=8, max_pending=128, limit=DEFAULT_LIMIT
    ):
        self.service = service
        self.admin = admin
        self.limit = require_integer(limit, "limit", 1)
        self.max_pending = require_integer(max_pending, "max_pending", 1)
        self._executor = ThreadPoolExecutor(
            max_workers=require_integer(workers, "workers", 1),
            thread_name_prefix="ledger-client",
        )
        self._lock = Lock()
        self._pending = {}
        self._closed = False

    def _invoke(self, request):
        try:
            handler, bound = request.bind(self.service, admin=self.admin)
            value = handler(*bound.args, **bound.kwargs)
            return encode_frame(request.response(value=value), limit=self.limit)
        except ChronoError as exc:
            return encode_frame(request.response(error=exc), limit=self.limit)

    def _complete(self, request_id, future):
        with self._lock:
            self._pending.pop(request_id, None)

    def submit(self, frame: bytes) -> Future:
        request = Request.parse(decode_frame(frame, limit=self.limit))
        with self._lock:
            if self._closed:
                raise RuntimeError("Client endpoint is closed")
            if request.request_id in self._pending:
                raise ValidationError("Duplicate in-flight request ID")
            if len(self._pending) >= self.max_pending:
                raise ValidationError("Too many pending calls")
            future = self._executor.submit(self._invoke, request)
            self._pending[request.request_id] = future
        future.add_done_callback(lambda f: self._complete(request.request_id, f))
        return future

    def cancel(self, request_id):
        with self._lock:
            pending = self._pending.get(request_id)
        return pending.cancel() if pending is not None else False

    def close(self, *, cancel_pending=False):
        with self._lock:
            self._closed = True
        self._executor.shutdown(wait=True, cancel_futures=cancel_pending)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
