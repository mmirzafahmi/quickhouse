"""End-to-end tests for ``quickhouse.read`` (new in 0.23.0): a source table or
query into a ``pyarrow.Table``, from PostgreSQL, MySQL and ClickHouse.

Run against the services in ``docker-compose.yml`` after building the module:

    docker compose up -d
    pip install -e '.[test]'
    maturin develop --release
    pytest -v tests/test_read.py
"""

from __future__ import annotations

import builtins
import datetime as dt
from decimal import Decimal

import pytest

import quickhouse

pa = pytest.importorskip("pyarrow")
pc = pytest.importorskip("pyarrow.compute")

N = 5000


def _expected_sum(n: int) -> int:
    return n * (n + 1) // 2


# --------------------------------------------------------------------------
# Seeding
# --------------------------------------------------------------------------


@pytest.fixture
def pg_table(pg_conn, unique_name):
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{unique_name}"')
        cur.execute(
            f"""
            CREATE TABLE "{unique_name}" (
                id          bigint PRIMARY KEY,
                name        text,
                amount      numeric(12, 2),
                ratio       numeric,
                is_active   boolean NOT NULL,
                note        text,
                created_at  timestamp NOT NULL
            )
            """
        )
        cur.execute(
            f"""
            INSERT INTO "{unique_name}" (id, name, amount, ratio, is_active, note, created_at)
            SELECT i, 'row-' || i, (i * 1.25)::numeric(12, 2), i / 8.0, i % 2 = 0,
                   CASE WHEN i % 10 = 0 THEN 'n' || i END,
                   timestamp '2024-01-01 00:00:00' + i * interval '1 second'
            FROM generate_series(1, {N}) AS i
            """
        )
    yield unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{unique_name}"')


@pytest.fixture
def mysql_table(mysql_conn, unique_name):
    with mysql_conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS `{unique_name}`")
        cur.execute(
            f"""
            CREATE TABLE `{unique_name}` (
                id          BIGINT PRIMARY KEY,
                name        VARCHAR(64),
                amount      DECIMAL(12, 2),
                flag        TINYINT(1) NOT NULL,
                created_at  DATETIME(6) NOT NULL
            )
            """
        )
        rows = [
            (i, f"row-{i}", Decimal(i) * Decimal("1.25"), i % 2, dt.datetime(2024, 1, 1) + dt.timedelta(seconds=i))
            for i in range(1, N + 1)
        ]
        cur.executemany(
            f"INSERT INTO `{unique_name}` (id, name, amount, flag, created_at) "
            "VALUES (%s, %s, %s, %s, %s)",
            rows,
        )
    yield unique_name
    with mysql_conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS `{unique_name}`")


@pytest.fixture
def ch_table(ch_client, unique_name):
    ch_client.command(f"DROP TABLE IF EXISTS `{unique_name}`")
    ch_client.command(
        f"""
        CREATE TABLE `{unique_name}` (
            id          Int64,
            name        LowCardinality(String),
            amount      Float64,
            qty         Nullable(Int32),
            created_at  DateTime64(6, 'UTC')
        ) ENGINE = MergeTree ORDER BY id
        """
    )
    ch_client.command(
        f"INSERT INTO `{unique_name}` SELECT number + 1, concat('row-', toString(number % 7)), "
        f"(number + 1) * 1.5, if(number % 3 = 0, NULL, toInt32(number)), "
        f"toDateTime64('2024-01-01 00:00:00', 6, 'UTC') + number "
        f"FROM numbers({N})"
    )
    yield unique_name
    ch_client.command(f"DROP TABLE IF EXISTS `{unique_name}`")


def _sorted(table):
    return table.sort_by("id")


# --------------------------------------------------------------------------
# PostgreSQL
# --------------------------------------------------------------------------


def test_postgres_table_reads_every_row_with_its_types(pg_source, pg_table):
    table = quickhouse.read(pg_source, source_table=pg_table)
    assert isinstance(table, pa.Table)
    assert table.num_rows == N
    assert table.column_names == ["id", "name", "amount", "ratio", "is_active", "note", "created_at"]
    schema = table.schema
    assert schema.field("id").type == pa.int64()
    assert schema.field("name").type == pa.string()
    # A declared numeric(12, 2) is an exact decimal; an unconstrained numeric
    # is a float unless asked otherwise.
    assert schema.field("amount").type == pa.decimal128(12, 2)
    assert schema.field("ratio").type == pa.float64()
    assert schema.field("is_active").type == pa.bool_()
    assert pa.types.is_timestamp(schema.field("created_at").type)
    # The source's NOT NULL carries over where no decoder can make a NULL.
    assert not schema.field("id").nullable
    assert not schema.field("is_active").nullable
    assert schema.field("note").nullable

    t = _sorted(table)
    assert pc.sum(t["id"]).as_py() == _expected_sum(N)
    assert pc.sum(t["amount"]).as_py() == Decimal("1.25") * _expected_sum(N)
    assert t["note"].null_count == N - N // 10
    assert t["name"][41].as_py() == "row-42"
    assert t["created_at"][0].as_py() == dt.datetime(2024, 1, 1, 0, 0, 1)


def test_postgres_query_reads_what_it_selects(pg_source, pg_table):
    table = quickhouse.read(
        pg_source,
        source_query=f'SELECT id, name FROM "{pg_table}" WHERE id <= 1000 ORDER BY id DESC',
        # Many small batches: a single-stream read keeps them in order, so
        # the ORDER BY holds across the whole table.
        batch_rows=10,
    )
    assert table.column_names == ["id", "name"]
    assert table.num_rows == 1000
    assert table["id"].num_chunks == 100
    assert table["id"].to_pylist() == list(range(1000, 0, -1))


def test_an_empty_result_keeps_its_schema(pg_source, pg_table):
    table, result = quickhouse.read(
        pg_source,
        source_query=f'SELECT id, amount, created_at FROM "{pg_table}" WHERE id < 0',
        return_result=True,
    )
    assert table.num_rows == 0
    assert table.column_names == ["id", "amount", "created_at"]
    assert table.schema.field("id").type == pa.int64()
    assert table.schema.field("amount").type == pa.decimal128(12, 2)
    assert pa.types.is_timestamp(table.schema.field("created_at").type)
    assert result.rows_read == 0
    assert result.rows_written == 0


def test_parallel_partitions_read_the_same_rows(pg_source, pg_table):
    one = quickhouse.read(pg_source, source_table=pg_table, parallelism=1)
    four = quickhouse.read(pg_source, source_table=pg_table, parallelism=4, partition_column="id")
    assert four.num_rows == N
    assert _sorted(four).equals(_sorted(one))


def test_parallelism_on_a_query_without_partition_source_expr_warns(pg_source, pg_table):
    # #64: a source_query hides the key range partitioning needs, so without
    # partition_source_expr the read is single-stream. That has to show up on
    # the result, not only in the log.
    query = f"SELECT id, amount FROM \"{pg_table}\""
    table, result = quickhouse.read(
        pg_source, source_query=query, parallelism=4, partition_column="id",
        return_result=True,
    )
    assert table.num_rows == N
    inert = [w for w in result.warnings if w.kind == "parallelism_inert"]
    assert len(inert) == 1
    assert inert[0].sample == "4"
    assert inert[0].column is None
    assert "partition_source_expr" in inert[0].message

    # Naming the raw key splits the read, and nothing is raised.
    query = f"SELECT id AS id_raw, id, amount FROM \"{pg_table}\""
    table, result = quickhouse.read(
        pg_source, source_query=query, parallelism=4,
        partition_source_expr="id_raw", return_result=True,
    )
    assert table.num_rows == N
    assert not [w for w in result.warnings if w.kind == "parallelism_inert"]

    # The default parallelism=0 derives a fan-out nobody asked for: no warning.
    _, result = quickhouse.read(
        pg_source, source_query=f"SELECT id FROM \"{pg_table}\"", return_result=True,
    )
    assert not result.warnings

    # fail_on_warnings can stop such a read.
    with pytest.raises(Exception, match="parallelism_inert"):
        quickhouse.read(
            pg_source, source_query=f"SELECT id FROM \"{pg_table}\"", parallelism=4,
            fail_on_warnings={"parallelism_inert"},
        )


def test_return_result_reports_the_read(pg_source, pg_table):
    seen = []
    table, result = quickhouse.read(
        pg_source,
        source_table=pg_table,
        batch_rows=1000,
        on_progress=seen.append,
        return_result=True,
    )
    assert isinstance(result, quickhouse.TransferResult)
    assert result.rows_read == N
    assert result.rows_written == N
    assert result.new_watermark is None
    assert table.num_rows == N
    # batch_rows sizes the column chunks.
    assert max(len(c) for c in table["id"].chunks) <= 1000
    assert seen and seen[-1].rows_written <= N


def test_type_overrides_change_the_arrow_type(pg_source, pg_table):
    table = quickhouse.read(
        pg_source,
        source_table=pg_table,
        include=["id", "ratio", "created_at"],
        rename={"created_at": "ts"},
        type_overrides={"ratio": "Decimal(20, 4)", "created_at": "DateTime64(6, 'UTC')"},
    )
    assert table.column_names == ["id", "ratio", "ts"]
    assert table.schema.field("ratio").type == pa.decimal128(20, 4)
    assert table.schema.field("ts").type == pa.timestamp("us", tz="UTC")
    t = _sorted(table)
    assert t["ratio"][7].as_py() == Decimal("1.0000")  # 8 / 8.0


def test_numeric_as_decimal_and_column_transforms(pg_source, pg_table):
    table = quickhouse.read(
        pg_source,
        source_table=pg_table,
        include=["id", "ratio", "is_active"],
        numeric_as_decimal="Decimal(18, 3)",
        column_transforms={"is_active": "CASE WHEN is_active THEN 'yes' ELSE 'no' END"},
        column_transform_types={"is_active": "Utf8"},
    )
    assert table.schema.field("ratio").type == pa.decimal128(18, 3)
    assert table.schema.field("is_active").type == pa.string()
    t = _sorted(table)
    assert t["is_active"][1].as_py() == "yes"


def test_a_type_override_a_read_cannot_apply_is_refused(pg_source, pg_table):
    with pytest.raises(RuntimeError, match=r"type_overrides id=\"String\""):
        quickhouse.read(pg_source, source_table=pg_table, type_overrides={"id": "String"})


def test_destination_options_are_not_parameters(pg_source, pg_table):
    for kwargs in (
        {"mode": "incremental"},
        {"watermark": "created_at"},
        {"key": ["id"]},
        {"dest_table": "x"},
        {"validate": lambda info: None},
        {"chunk_rows": 100},
    ):
        with pytest.raises(TypeError):
            quickhouse.read(pg_source, source_table=pg_table, **kwargs)


def test_a_missing_source_fails_naming_the_read(pg_source, unique_name):
    with pytest.raises(RuntimeError, match=rf"{unique_name} -> pyarrow.Table"):
        quickhouse.read(pg_source, source_table=unique_name)


def test_it_converts_to_pandas_and_polars(pg_source, pg_table):
    table = quickhouse.read(pg_source, source_table=pg_table, include=["id", "name"])
    pd = pytest.importorskip("pandas")
    df = table.to_pandas()
    assert isinstance(df, pd.DataFrame)
    assert len(df) == N
    pl = pytest.importorskip("polars")
    frame = pl.from_arrow(table)
    assert frame.height == N
    assert frame["id"].sum() == _expected_sum(N)


def test_missing_pyarrow_names_the_extra(monkeypatch, pg_source):
    real_import = builtins.__import__

    def no_pyarrow(name, *args, **kwargs):
        if name == "pyarrow" or name.startswith("pyarrow."):
            raise ImportError("No module named 'pyarrow'")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", no_pyarrow)
    with pytest.raises(ImportError, match=r"pip install 'quickhouse\[arrow\]'"):
        quickhouse.read(pg_source, source_table="anything")


# --------------------------------------------------------------------------
# MySQL
# --------------------------------------------------------------------------


def test_mysql_table_reads_every_row_with_its_types(mysql_source, mysql_table):
    table = quickhouse.read(mysql_source, source_table=mysql_table, parallelism=2)
    assert table.num_rows == N
    assert table.column_names == ["id", "name", "amount", "flag", "created_at"]
    assert table.schema.field("id").type == pa.int64()
    assert table.schema.field("amount").type == pa.decimal128(12, 2)
    # TINYINT(1) is a bool unless tinyint1_as_bool=False.
    assert table.schema.field("flag").type == pa.bool_()
    assert pa.types.is_timestamp(table.schema.field("created_at").type)
    t = _sorted(table)
    assert pc.sum(t["id"]).as_py() == _expected_sum(N)
    assert pc.sum(t["amount"]).as_py() == Decimal("1.25") * _expected_sum(N)
    assert t["name"][9].as_py() == "row-10"

    raw = quickhouse.read(
        mysql_source,
        source_query=f"SELECT id, flag FROM `{mysql_table}` WHERE id <= 10",
        tinyint1_as_bool=False,
    )
    assert raw.num_rows == 10
    assert pa.types.is_integer(raw.schema.field("flag").type)


def test_mysql_empty_query_keeps_its_schema(mysql_source, mysql_table):
    table = quickhouse.read(
        mysql_source, source_query=f"SELECT id, amount FROM `{mysql_table}` WHERE id < 0"
    )
    assert table.num_rows == 0
    assert table.column_names == ["id", "amount"]
    assert table.schema.field("amount").type == pa.decimal128(12, 2)


# --------------------------------------------------------------------------
# ClickHouse
# --------------------------------------------------------------------------


def test_clickhouse_table_reads_every_row_with_its_types(ch_source, ch_table):
    one = quickhouse.read(ch_source, source_table=ch_table, parallelism=1)
    table = quickhouse.read(ch_source, source_table=ch_table, parallelism=4, partition_column="id")
    assert table.num_rows == N
    assert table.column_names == ["id", "name", "amount", "qty", "created_at"]
    assert table.schema.field("id").type == pa.int64()
    assert table.schema.field("amount").type == pa.float64()
    assert table.schema.field("qty").type == pa.int32()
    assert table.schema.field("created_at").type == pa.timestamp("us", tz="UTC")
    assert not table.schema.field("id").nullable
    assert table.schema.field("qty").nullable
    t = _sorted(table)
    assert t.equals(_sorted(one))
    assert pc.sum(t["id"]).as_py() == _expected_sum(N)
    assert pc.sum(t["amount"]).as_py() == 1.5 * _expected_sum(N)
    assert t["qty"].null_count == len(range(0, N, 3))


def test_clickhouse_query_and_empty_result(ch_source, ch_table):
    table = quickhouse.read(
        ch_source, source_query=f"SELECT id, name FROM `{ch_table}` WHERE id <= 7"
    )
    assert table.num_rows == 7
    empty = quickhouse.read(
        ch_source, source_query=f"SELECT id, name FROM `{ch_table}` WHERE id < 0"
    )
    assert empty.num_rows == 0
    assert empty.schema == table.schema


# --------------------------------------------------------------------------
# A DataFrame written by from_pandas reads back the same
# --------------------------------------------------------------------------


def test_a_frame_written_with_from_pandas_reads_back(ch_client, ch_source, ch_target, unique_name):
    frame = pa.table(
        {
            "id": pa.array(range(1, 101), pa.int64()),
            "label": pa.array([f"l{i}" for i in range(1, 101)]),
            "value": pa.array([i / 4 for i in range(1, 101)], pa.float64()),
        }
    )
    try:
        quickhouse.from_pandas(frame, ch_target, dest_table=unique_name, mode="full", key=["id"])
        back = quickhouse.read(ch_source, source_table=unique_name)
        assert _sorted(back).to_pylist() == frame.to_pylist()
    finally:
        ch_client.command(f"DROP TABLE IF EXISTS `{unique_name}`")
