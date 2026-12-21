# KrustDB SDK

The Rust client and Python package speak synchronous q IPC. Python adds Arrow, Parquet, pandas and Polars. The SDK works with a separately running KrustDB instance.

## Build and install

Use a Rust 2024 toolchain with Cargo, CPython 3.10 or later with PyArrow wheels and an isolated Python environment.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install 'maturin>=1.9,<2'
maturin build --release --locked -o dist
python -m pip install dist/krustdb-*.whl
python -m pip install pandas polars duckdb
```

Choose the wheel for your host when several are present. Build the client alone with `cargo build --locked -p krustdb-client`. The client has an optional `tls` feature. The Arrow crate and Python extension depend on it through the workspace. The Python extension enables TLS.

## Local example

Run `krustdb -p 5010` in a fresh, disposable directory. This uses a volatile local database. Use an existing table with appropriate permissions for production data. Never replay a possibly committed write without reconciliation.

```python
import krustdb as kdb
import pyarrow as pa

with kdb.connect_ipc("127.0.0.1", 5010) as db:
    db.q("example:([]id:`long$();sym:`symbol$();qty:`long$())")
    db.insert("example", pa.table({"id": [2**53 + 1, None],
                                   "sym": ["ABC", "DEF"], "qty": [4, 9]}))
    result = db.q("example")
    print(result.to_arrow())
    print(db.call("count", kdb.Value.long(1)).as_long())
    result.to_parquet("out.parquet")
```

See the [market notebook](../examples/market.ipynb) for a Parquet import and DuckDB analysis. Only run trusted q. Use `connect_ipc(host, port, tls=True, identity=credential_bytes)` with a trusted server certificate for remote access. The identity is a q handshake credential provided by your application. Closing interrupts local waits. It does not undo remote changes. Use one session per concurrent caller.

## Transfer boundary

* A q result can be a scalar, a keyed table or a complex value. Inspect `.raw` for the canonical IPC body. Only supported flat tables convert to Arrow. Ungroup or unkey explicitly in q when appropriate. The reader and C stream interfaces chunk an already bounded reply. Results must fit one 8 MiB IPC frame.
* `db.insert(name, source)` takes one bounded Arrow, pandas or Polars table. `db.insert_batches(name, source).require_complete()` accepts Arrow tables, record batches and stream producers. It consumes a reader once. A stream is validated one batch at a time.
* `db.import_parquet(path, table=name)` validates a local file in full, then ingests it with a fresh pass. It never creates or replaces the target. For explicit control, use `plan = db.plan_import(path, target=db.schema(name), columns=["id", "sym", "qty"])`, `plan.validate()`, then `db.insert_batches(name, plan.batches()).require_complete()`. Projection order must match the target. Columns must use its exact supported widths. Use `batch_rows`, `frame_bytes` and `symbol_limit` to lower resource limits. A very large individual string or compressed page can still require significant decoder memory. Use trusted local files.
* An `IncompleteImport` carries a `.receipt` with confirmed row count, schema and source digests where available, and half-open row ranges. IDs are local tracking references. They are not server deduplication keys. A q error is a rejection signal, not proof arbitrary code had no effects. An `UnknownOutcome` means inspect the destination before retrying.
* The default pandas path uses nullable Arrow dtypes. Keep raw metadata or an explicit target schema when a dataframe loses q metadata. See [mapping](mapping.md) and [reader checks](consumers.md). For exact raw exchange use `exact=True` on both export and import. File writers check readback before publishing. Pass `overwrite=True` only when replacing an existing file is intended.
