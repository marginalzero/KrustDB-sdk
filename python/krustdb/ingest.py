"""Client-side streaming imports. No submitted range is replayed."""

from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from . import _native
from ._native import QError, UnknownOutcome
from .values import FRAME_BYTES, Value, _identifier, _normalize


@dataclass(frozen=True)
class BatchReceipt:
    submission: str
    group: int | None
    start: int
    stop: int
    size: int
    outcome: str


@dataclass(frozen=True)
class Receipt:
    table: str
    schema_hash: str
    source_hash: str | None
    batches: tuple[BatchReceipt, ...]
    confirmed: int
    error: Exception | None

    def require_complete(self):
        if self.error is not None:
            raise IncompleteImport(self) from self.error
        return self


class IncompleteImport(Exception):
    def __init__(self, receipt):
        self.receipt = receipt
        super().__init__(
            f"Stopped after {receipt.confirmed} confirmed rows: {receipt.error}"
        )


def _identity(path):
    stat = path.stat()
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)


def _digest(path):
    h = sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _split(target, batch, exact, limit, start):
    """Bound the complete encoded IPC frame, including the typed application."""
    try:
        table = target.encode(batch, exact=exact)
        body = _native.call(b"insert", [Value.symbol(target.table).raw, table.raw])
        if len(body) + 8 <= limit:
            yield body, batch.num_rows
            return
        cause = "request overhead or column payload"
    except ValueError as exc:
        if "frame limit" not in str(exc) and str(exc) != "Limit":
            raise
        cause = str(exc)
    if batch.num_rows <= 1:
        raise ValueError(f"row {start} cannot fit in {limit} bytes ({cause})")
    half = batch.num_rows // 2
    yield from _split(target, batch.slice(0, half), exact, limit, start)
    yield from _split(target, batch.slice(half), exact, limit, start + half)


def _pack(target, groups, exact, frame_bytes, symbol_limit):
    if not 0 < frame_bytes <= FRAME_BYTES or symbol_limit < 0:
        raise ValueError("invalid frame or symbol budget")
    symbols = set()
    used = 0
    start = 0
    for group, source in groups:
        source = _normalize(source)
        for i, col in enumerate(source.columns):
            if pa.types.is_string(col.type) or pa.types.is_binary(col.type):
                for cell in col:
                    v = cell.as_py()
                    if v and v not in symbols:
                        used += len(v if isinstance(v, bytes) else v.encode())
                        if len(symbols) >= symbol_limit or used > 16 * 1024 * 1024:
                            raise ValueError(
                                f"symbol budget exceeded at {source.column_names[i]}"
                            )
                        symbols.add(v)
        if not source.num_rows:
            target.encode(source, exact=exact)
            continue
        for body, count in _split(target, source, exact, frame_bytes, start):
            yield group, start, start + count, body
            start += count


@dataclass(frozen=True)
class ImportPlan:
    path: Path
    target: object
    columns: tuple[str, ...]
    rows: int
    identity: tuple
    source_hash: str
    exact: bool
    batch_rows: int
    frame_bytes: int
    symbol_limit: int

    def _check(self):
        if _identity(self.path) != self.identity:
            raise ValueError("source changed after inspection")

    def _groups(self):
        self._check()
        if _digest(self.path) != self.source_hash:
            raise ValueError("source digest mismatch")
        with pq.ParquetFile(self.path) as f:
            for i in range(f.num_row_groups):
                for batch in f.iter_batches(
                    self.batch_rows,
                    row_groups=[i],
                    columns=list(self.columns),
                    use_threads=False,
                ):
                    self._check()
                    yield i, batch
        self._check()

    def batches(self):
        return PlannedBatches(self)

    def validate(self):
        count = sum(stop - start for _, start, stop, _ in self.batches())
        if count != self.rows:
            raise ValueError("row count changed")
        return count

    def require_compatible(self):
        self.validate()
        return self


@dataclass(frozen=True)
class PlannedBatches:
    plan: ImportPlan

    def __iter__(self):
        p = self.plan
        yield from _pack(p.target, p._groups(), p.exact, p.frame_bytes, p.symbol_limit)


def plan_import(
    path,
    *,
    target,
    columns=None,
    exact=False,
    batch_rows=65536,
    frame_bytes=FRAME_BYTES,
    symbol_limit=100000,
):
    """Inspect a trusted local file. Call validate() for a complete value check."""
    if not 1 <= batch_rows <= 1_000_000:
        raise ValueError("invalid batch size")
    path = Path(path).resolve(strict=True)
    identity = _identity(path)
    with pq.ParquetFile(path) as f:
        schema = f.schema_arrow
        names = tuple(schema.names if columns is None else columns)
        if (
            len(set(schema.names)) != len(schema.names)
            or names != tuple(target.fields)
            or not set(names) <= set(schema.names)
        ):
            raise ValueError("choose columns in destination order")
        if any(pa.types.is_nested(schema.field(name).type) for name in names):
            raise ValueError("nested columns are unsupported")
        projected = pa.schema(
            [schema.field(n) for n in names], metadata=schema.metadata
        )
        empty = _empty(projected)
        target.encode(_normalize(empty), exact=exact)
        rows = f.metadata.num_rows
    return ImportPlan(
        path,
        target,
        names,
        rows,
        identity,
        _digest(path),
        exact,
        batch_rows,
        frame_bytes,
        symbol_limit,
    )


def _empty(schema):
    return pa.RecordBatch.from_arrays(
        [pa.array([], type=f.type) for f in schema], schema=schema
    )


def _groups(source):
    if isinstance(source, pa.RecordBatch):
        yield None, source
    elif isinstance(source, pa.Table):
        if not source.num_rows:
            yield None, _empty(source.schema)
        for batch in source.to_batches(max_chunksize=65536):
            yield None, batch
    else:
        reader = (
            source
            if isinstance(source, pa.RecordBatchReader)
            else pa.RecordBatchReader.from_stream(source)
        )
        try:
            yield None, _empty(reader.schema)
            for batch in reader:
                yield None, batch
        finally:
            reader.close()


def insert_batches(
    db, table, source, *, exact=False, frame_bytes=FRAME_BYTES, symbol_limit=100000
):
    table = _identifier(table)
    target = db.schema(table)
    schema_hash = sha256(target.template.raw).hexdigest()
    source_hash = None
    if isinstance(source, PlannedBatches):
        if source.plan.target != target:
            raise ValueError("target or schema changed since planning")
        source_hash = source.plan.source_hash
        iterator = iter(source)
    else:
        iterator = _pack(target, _groups(source), exact, frame_bytes, symbol_limit)
    history = []
    confirmed = 0
    error = None
    try:
        for group, start, stop, body in iterator:
            key = uuid4().hex
            outcome = "not_sent"
            try:
                if db.schema(table) != target:
                    raise ValueError("target schema changed during ingestion")
                outcome = "unknown"
                try:
                    db._wire.send(body, True)
                except QError:
                    outcome = "rejected"
                    raise
                except UnknownOutcome:
                    raise
                except (ValueError, ConnectionError):
                    outcome = "not_sent"
                    raise
                outcome = "confirmed"
                confirmed = stop
            finally:
                history.append(
                    BatchReceipt(key, group, start, stop, len(body) + 8, outcome)
                )
    except Exception as exc:  # noqa: BLE001 - retain progress even for a third-party iterator error
        error = exc.with_traceback(None)
    finally:
        iterator.close()
    return Receipt(table, schema_hash, source_hash, tuple(history), confirmed, error)
