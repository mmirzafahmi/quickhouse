"""Read a source table or query into a ``pyarrow.Table`` (new in 0.23.0).

``quickhouse.read(source, source_table=...)`` runs the same engine as
:func:`quickhouse.sync` — the wire-protocol decoders, parallel range
partitions, ``type_overrides``, ``column_transforms``, retries and warnings —
with memory as the destination. The Rust side hands the table back as Arrow IPC
streams, which are opened here without copying the column data again.

pyarrow is imported only when :func:`read` is called, so it stays an optional
dependency (``pip install 'quickhouse[arrow]'``).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Callable, Mapping, Optional, Sequence, Tuple, Union

if TYPE_CHECKING:  # pragma: no cover - typing only
    import pyarrow

    from ._quickhouse import Progress, TransferResult

__all__ = ["read"]


def _require_pyarrow():
    """Import pyarrow, or explain which extra provides it."""
    try:
        import pyarrow as pa
        import pyarrow.ipc  # noqa: F401 - makes sure pa.ipc is loaded
    except ImportError as e:
        raise ImportError(
            "quickhouse.read() returns a pyarrow.Table and needs pyarrow: "
            "pip install 'quickhouse[arrow]' (or pip install pyarrow)"
        ) from e
    return pa


def read(
    source: Any,
    *,
    source_table: Optional[str] = None,
    source_query: Optional[str] = None,
    parallelism: int = 0,
    batch_rows: int = 100_000,
    batch_bytes: int = 4_194_304,
    max_memory_bytes: int = 536_870_912,
    max_memory_fraction: float = 0.0,
    partition_column: Optional[str] = None,
    partition_source_expr: Optional[str] = None,
    read_max_rows_per_sec: Optional[int] = None,
    read_idle_timeout_secs: int = 0,
    retry_max_attempts: int = 1,
    fail_on_warnings: Union[str, Sequence[str], None] = None,
    column_transforms: Optional[Mapping[str, str]] = None,
    column_transform_types: Optional[Mapping[str, str]] = None,
    application_name: str = "quickhouse",
    type_overrides: Optional[Mapping[str, str]] = None,
    rename: Optional[Mapping[str, str]] = None,
    include: Optional[Sequence[str]] = None,
    exclude: Optional[Sequence[str]] = None,
    tinyint1_as_bool: bool = True,
    numeric_as_decimal: Optional[str] = None,
    on_progress: Optional[Callable[["Progress"], None]] = None,
    return_result: bool = False,
) -> Union["pyarrow.Table", Tuple["pyarrow.Table", "TransferResult"]]:
    """Read a source table or query into a ``pyarrow.Table``.

    New in 0.23.0. Runs the same engine as :func:`quickhouse.sync`, with
    memory as the destination: the native wire-protocol decoders, parallel
    range partitions, ``type_overrides``, ``column_transforms``, retries and
    warnings all work as they do there. Requires pyarrow
    (``pip install 'quickhouse[arrow]'``).

    Parameters
    ----------
    source:
        A ``Postgres``, ``MySQL``, ``ClickHouse``, ``BigQuery``, ``CleverTap``,
        ``AppsFlyer`` or ``HttpApi`` descriptor: the same objects
        :func:`quickhouse.sync` takes as its ``source``.
    source_table, source_query:
        What to read, as for :func:`quickhouse.sync`: one of the two for a
        database source, neither for an API source (whose descriptor says
        what to read). ``source_table`` keeps range partitioning available;
        ``source_query`` needs ``partition_source_expr`` for that.
    parallelism, partition_column, partition_source_expr:
        Read in parallel range partitions, as for :func:`quickhouse.sync`.
        Each partition reads its own snapshot of the source, so a table
        written to during the read can come back as of slightly different
        moments per partition; ``parallelism=1`` reads one snapshot. With
        more than one partition the rows come back in no particular order;
        a single-stream read (``parallelism=1``, or a ``source_query``
        without ``partition_source_expr``) keeps the order the source sends,
        so an ``ORDER BY`` in ``source_query`` holds.
    batch_rows, batch_bytes:
        The size of each decoded Arrow batch: each becomes a chunk of the
        returned table's columns.
    max_memory_bytes, max_memory_fraction:
        Bound what is in flight between the source and the result, as for
        :func:`quickhouse.sync`. The result itself is not counted: see the
        notes below.
    read_max_rows_per_sec, read_idle_timeout_secs, retry_max_attempts:
        Pace the read, time out a stalled source, and retry the whole read
        on a transient source error, as for :func:`quickhouse.sync`. A retry
        reads from the start again; the rows of a failed attempt are never
        part of the result.
    fail_on_warnings:
        Warning kinds that fail the read instead of being returned on
        ``TransferResult.warnings`` (see :func:`quickhouse.sync`).
    column_transforms, column_transform_types, include, exclude, rename:
        Shape the columns read, as for :func:`quickhouse.sync`.
    type_overrides, numeric_as_decimal:
        On a read, an override changes the Arrow type only where it changes
        how the value is decoded: a decimal column's precision and scale
        (``"Decimal(18, 2)"``, read as ``decimal128(18, 2)``) or a
        timestamp's time zone (``"DateTime64(6, 'UTC')"`` or ``"TIMESTAMP"``
        for UTC, ``"DATETIME"`` for naive). Any other type is refused with an
        error rather than ignored: ``CAST`` in ``source_query`` or
        ``column_transforms`` (with ``column_transform_types``), or cast the
        returned table.
    tinyint1_as_bool, application_name:
        As for :func:`quickhouse.sync`.
    on_progress:
        Called with a :class:`quickhouse.Progress` as rows arrive, as for
        :func:`quickhouse.sync`.
    return_result:
        Return ``(table, TransferResult)`` instead of the table alone, for
        the row counts, timings and ``warnings``.

    Returns
    -------
    pyarrow.Table
        Every row read, with the columns' Arrow types and the source's
        nullability. A read that matches no rows returns an empty table
        with the same schema. With ``return_result=True``, a
        ``(table, TransferResult)`` tuple.

    Notes
    -----
    The whole result is held in memory, outside the ``max_memory_bytes``
    budget, which bounds only the batches in flight. Size a read for the
    memory you have, or filter it in ``source_query``; for a table larger
    than memory, :func:`quickhouse.sync` it into a destination instead.

    There is no destination, so the options that shape one (``mode``,
    ``watermark``, ``key``, ``engine``, ``validate``, ...) are not
    parameters; validate the returned table instead.

    Examples
    --------
    >>> import quickhouse as qh
    >>> src = qh.Postgres("postgresql://user:pw@localhost:5432/shop")
    >>> table = qh.read(src, source_table="public.orders", parallelism=4)
    >>> df = table.to_pandas()

    >>> import polars as pl
    >>> recent = pl.from_arrow(qh.read(
    ...     src, source_query="SELECT id, total FROM orders WHERE created_at > now() - interval '1 day'"
    ... ))

    >>> table, result = qh.read(src, source_table="public.orders", return_result=True)
    >>> result.rows_read, result.warnings
    """
    pa = _require_pyarrow()
    from ._quickhouse import _read

    parts, result = _read(
        source,
        source_table=source_table,
        source_query=source_query,
        parallelism=parallelism,
        batch_rows=batch_rows,
        batch_bytes=batch_bytes,
        max_memory_bytes=max_memory_bytes,
        max_memory_fraction=max_memory_fraction,
        partition_column=partition_column,
        partition_source_expr=partition_source_expr,
        read_max_rows_per_sec=read_max_rows_per_sec,
        read_idle_timeout_secs=read_idle_timeout_secs,
        retry_max_attempts=retry_max_attempts,
        fail_on_warnings=fail_on_warnings,
        column_transforms=dict(column_transforms) if column_transforms is not None else None,
        column_transform_types=(
            dict(column_transform_types) if column_transform_types is not None else None
        ),
        application_name=application_name,
        type_overrides=dict(type_overrides) if type_overrides is not None else None,
        rename=dict(rename) if rename is not None else None,
        include=list(include) if include is not None else None,
        exclude=list(exclude) if exclude is not None else None,
        tinyint1_as_bool=tinyint1_as_bool,
        numeric_as_decimal=numeric_as_decimal,
        on_progress=on_progress,
    )
    # Each part is one batch as its own IPC stream. The tables read from them
    # point into the bytes objects rather than copying them, and
    # concat_tables only collects their chunks, so the data is held once.
    tables = [pa.ipc.open_stream(part).read_all() for part in parts]
    del parts
    table = tables[0] if len(tables) == 1 else pa.concat_tables(tables)
    if return_result:
        return table, result
    return table

