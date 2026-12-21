"""Typed, synchronous q IPC. Only submit trusted q programs."""

import re
import struct
from dataclasses import dataclass

import pyarrow as pa

from . import _native, files

FRAME_BYTES = 8 * 1024 * 1024


def _identifier(name):
    if not isinstance(name, str) or not re.fullmatch(
        r"[a-zA-Z][a-zA-Z0-9_]{0,127}", name
    ):
        raise ValueError("expected an unqualified table name")
    return name


@dataclass(frozen=True)
class Value:
    """Canonical little-endian q IPC body, without the frame header."""

    raw: bytes

    @property
    def tag(self):
        return struct.unpack_from("b", self.raw)[0]

    @staticmethod
    def long(n):
        return Value(struct.pack("<bq", -7, n))

    @staticmethod
    def symbol(name):
        data = name.encode() if isinstance(name, str) else bytes(name)
        if b"\0" in data:
            raise ValueError("NUL in symbol")
        return Value(b"\xf5" + data + b"\0")

    def as_long(self):
        if self.tag != -7:
            raise TypeError("expected q Long atom")
        return struct.unpack("<q", self.raw[1:])[0]

    def to_arrow(self, *, exact=False):
        return pa.Table.from_batches([_native.batch(self.raw, exact)])

    def to_parquet(self, path, *, exact=False, overwrite=False):
        files.export(
            self.to_arrow(exact=exact), path, kind="parquet", overwrite=overwrite
        )

    def to_ipc(self, path, *, stream=False, exact=False, overwrite=False):
        files.export(
            self.to_arrow(exact=exact),
            path,
            kind="stream" if stream else "file",
            overwrite=overwrite,
        )

    def to_pandas(self):
        import pandas as pd

        return self.to_arrow().to_pandas(types_mapper=pd.ArrowDtype)

    def to_polars(self):
        import polars as pl

        return pl.from_arrow(self.to_arrow(), rechunk=False)

    def reader(self, *, exact=False, batch_rows=65536):
        return self.to_arrow(exact=exact).to_reader(max_chunksize=batch_rows)

    def __arrow_c_stream__(self, requested_schema=None):
        return self.reader().__arrow_c_stream__(requested_schema)


@dataclass(frozen=True)
class Schema:
    table: str
    template: Value

    @property
    def arrow(self):
        return self.template.to_arrow().schema

    @property
    def fields(self):
        return {f.name: int(f.metadata[b"q.tag"]) for f in self.arrow}

    def encode(self, batch, *, exact=False):
        return Value(_native.encode(batch, self.template.raw, exact))


def _normalize(batch):
    # Decode chunk-local dictionaries and normalize string offset widths only.
    for i, field in enumerate(batch.schema):
        kind = field.type
        if pa.types.is_dictionary(kind):
            kind = kind.value_type
        if pa.types.is_large_string(kind) or pa.types.is_string_view(kind):
            kind = pa.string()
        if kind != field.type:
            batch = batch.set_column(
                i, field.with_type(kind), batch.column(i).cast(kind, safe=True)
            )
    return batch


def _batch(source):
    module = type(source).__module__.split(".")[0]
    if module == "pandas":
        source = pa.Table.from_pandas(source, preserve_index=False)
    elif module == "polars":
        source = source.to_arrow()
    if isinstance(source, pa.RecordBatch):
        return source
    if isinstance(source, pa.Table):
        if not source.num_rows:
            return pa.RecordBatch.from_arrays(
                [pa.array([], type=f.type) for f in source.schema], schema=source.schema
            )
        batches = source.combine_chunks().to_batches()
        if len(batches) == 1:
            return batches[0]
    raise TypeError("expected a single Arrow table or batch")
