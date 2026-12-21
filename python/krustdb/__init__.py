"""Typed, synchronous q IPC. Only submit trusted q programs."""

from . import _native
from ._native import QError as QError
from ._native import UnknownOutcome as UnknownOutcome
from .ingest import IncompleteImport as IncompleteImport
from .ingest import insert_batches, plan_import
from .values import FRAME_BYTES as FRAME_BYTES
from .values import Schema, Value, _batch, _identifier, _normalize


class Connection:
    """One synchronous session. Use separate sessions for concurrent calls."""

    plan_import = staticmethod(plan_import)
    insert_batches = insert_batches

    def import_parquet(self, path, *, table, **options):
        """Check all rows before sending. Later failures carry a receipt."""
        plan = self.plan_import(
            path, target=self.schema(table), **options
        ).require_compatible()
        return self.insert_batches(table, plan.batches()).require_complete()

    def __init__(self, wire):
        self._wire = wire

    @property
    def capability(self):
        return self._wire.capability

    def close(self):
        """End this session and interrupt any wait. Server execution may continue."""
        self._wire.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def q(self, source):
        data = source.encode() if isinstance(source, str) else bytes(source)
        return Value(self._wire.send(data, False))

    def call(self, function, *args):
        return Value(
            self._wire.send(
                _native.call(function.encode(), [v.raw for v in args]), True
            )
        )

    def schema(self, table):
        name = _identifier(table)
        schema = Schema(name, self.q("0#" + name))
        _ = schema.fields
        return schema

    def insert(self, table, source, *, exact=False):
        """Insert one bounded batch. No automatic replay on an unknown outcome."""
        schema = self.schema(table)
        value = schema.encode(_normalize(_batch(source)), exact=exact)
        return self.call("insert", Value.symbol(table), value)


def connect_ipc(
    host="127.0.0.1", port=5010, *, timeout=30.0, tls=False, identity=b"krustdb"
):
    """Open an IPC session. Plain connections are restricted to loopback."""
    return Connection(_native.Wire(host, port, timeout, tls, identity))
