"""Publish a verified, bounded result in the destination directory."""

import os
from pathlib import Path
from tempfile import NamedTemporaryFile

import pyarrow as pa
import pyarrow.parquet as pq


def _equal(left, right):
    if not left.equals(right, check_metadata=True):
        return False
    # Arrow considers positive and negative zero equal.
    return all(
        not pa.types.is_float64(x.type)
        or x.cast(pa.float64())
        .combine_chunks()
        .view(pa.uint64())
        .equals(y.combine_chunks().view(pa.uint64()))
        for x, y in zip(left.columns, right.columns)
    )


def export(table, path, *, kind, overwrite):
    path = Path(path)
    if not overwrite and path.exists():
        raise FileExistsError(path)
    with NamedTemporaryFile(dir=path.parent, delete=False) as f:
        tmp = Path(f.name)
    try:
        if kind == "parquet":
            pq.write_table(
                table,
                tmp,
                version="2.6",
                compression="zstd",
                store_schema=True,
                allow_truncated_timestamps=False,
            )
            check = pq.read_table(tmp, use_threads=False, partitioning=None)
        else:
            writer, reader = (
                (pa.ipc.new_stream, pa.ipc.open_stream)
                if kind == "stream"
                else (pa.ipc.new_file, pa.ipc.open_file)
            )
            with tmp.open("wb") as file, writer(file, table.schema) as sink:
                sink.write_table(table)
            with tmp.open("rb") as file:
                check = reader(file).read_all()
        if not _equal(table, check):
            raise ValueError("readback changed data or metadata")
        with tmp.open("rb") as f:
            os.fsync(f.fileno())
        if overwrite:
            os.replace(tmp, path)
        else:
            os.link(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)
