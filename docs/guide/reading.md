# Read into Arrow, pandas or Polars

{func}`quickhouse.read` (new in 0.23.0) reads a source table or query into a
[`pyarrow.Table`](https://arrow.apache.org/docs/python/generated/pyarrow.Table.html),
with no destination. It runs the same engine as `sync()`: the native
wire-protocol decoders, parallel range partitions, `column_transforms`,
retries and warnings. From the table, pandas and Polars are one call away.

It needs pyarrow:

```bash
pip install 'quickhouse[arrow]'
```

## Reading a table or a query

Pass the same source descriptor `sync()` takes, and `source_table` or
`source_query`:

```python
import quickhouse as qh

src = qh.Postgres("postgresql://user:pw@localhost:5432/shop")

orders = qh.read(src, source_table="public.orders", parallelism=4)
print(orders.num_rows, orders.schema)

recent = qh.read(
    src,
    source_query="SELECT id, customer_id, total FROM orders "
                 "WHERE created_at > now() - interval '1 day'",
)
```

Every source works: `Postgres`, `MySQL`, `ClickHouse` and `BigQuery`, and the
API sources (`CleverTap`, `AppsFlyer`, `HttpApi`), which take neither
`source_table` nor `source_query` since their descriptor says what to read.

A read that matches no rows returns an empty table with the same schema, so
code downstream of it doesn't need a special case.

## pandas and Polars

```python
df = orders.to_pandas()           # pandas

import polars as pl
frame = pl.from_arrow(orders)     # Polars
```

## Column types

The columns keep the Arrow types the decoders produce (the same types `sync()`
sends a destination; see [type mapping](type-mapping.md)) and the source's
nullability: a `NOT NULL` column is a non-nullable field, except where a decoder
can turn a value it can't represent into a NULL (an out-of-range date, say).

- A decimal that declares its precision (`numeric(12, 2)`, `DECIMAL(12, 2)`) is
  an exact `decimal128(12, 2)`. An unconstrained PostgreSQL `numeric` is a
  `float64`, unless `numeric_as_decimal="Decimal(P, S)"` asks for a decimal.
- `type_overrides` changes the Arrow type where it changes how a value is
  decoded: a decimal's precision and scale (`{"amount": "Decimal(18, 4)"}`) or a
  timestamp's time zone (`"DateTime64(6, 'UTC')"` or `"TIMESTAMP"` for UTC,
  `"DATETIME"` for naive). Any other override is refused with an error rather
  than ignored. To change another type, `CAST` it in `source_query`, or in
  `column_transforms` with `column_transform_types`, or cast the returned table.
- `include`, `exclude` and `rename` shape the columns as they do for `sync()`.

## The result

With `return_result=True`, `read()` returns the table and a
{class}`quickhouse.TransferResult`, with the row counts, timings and any
`warnings`:

```python
table, result = qh.read(src, source_table="public.orders", return_result=True)
print(result.rows_read, result.read_secs)
for w in result.warnings:
    print(w.kind, w.message)
```

`fail_on_warnings` fails the read on the warning kinds you name instead.

## Memory

```{admonition} The whole result is held in memory
:class: important
`read()` returns a fully materialized table, so the rows it reads must fit in
memory. They are held outside the `max_memory_bytes` budget, which bounds only
what is in flight between the source and the result. Filter or aggregate in
`source_query` to read less, or, for a table larger than memory, `sync()` it
into a destination (or [CSV files](destinations/csv.md)) instead.
```

The table is handed from the Rust engine to Python as Arrow IPC, one batch at a
time, so it is held once, not twice. `batch_rows` and `batch_bytes` set the
size of each batch, which becomes a chunk of the table's columns.

## Consistency and order

A read with `parallelism` above 1 splits the source into range partitions, and
each partition runs its own query, so each reads its own snapshot of the
source. A table being written to while it is read can therefore come back as of
slightly different moments in different partitions. `parallelism=1` reads in
one statement, so one snapshot.

The partitions' rows arrive interleaved, so a parallel read returns rows in no
particular order. A single-stream read (`parallelism=1`, or a `source_query`
without `partition_source_expr`) keeps the order the source sends its rows in,
so an `ORDER BY` in `source_query` holds. Otherwise sort the table
(`table.sort_by("id")`) when order matters.

## What a read doesn't take

There is no destination, so the options that shape one are not parameters:
`target`, `dest_table`, `mode`, `watermark`, `key`, `engine`, `order_by`,
`validate` and the rest. A read always reads everything `source_table` or
`source_query` selects, so the incremental-only options (`chunk_rows`,
`windowed`, `window_bounds`, `lookback_seconds`) don't apply either. To check
the data, check the returned table.
