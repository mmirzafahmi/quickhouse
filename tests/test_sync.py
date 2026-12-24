"""End-to-end integration tests: PostgreSQL -> ClickHouse.

Run against the services in ``docker-compose.yml`` after building the module:

    docker compose up -d
    pip install -e '.[test]'
    maturin develop --release
    pytest -v
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta

import pytest

import quickhouse


def _seed_table(pg_conn, table: str, rows: int, base_ts: str = "2024-01-01 00:00:00"):
    """Create and populate a table with mixed types + a NULL column."""
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(
            f"""
            CREATE TABLE "{table}" (
                id          bigint PRIMARY KEY,
                name        text,
                amount      double precision,
                qty         integer,
                is_active   boolean,
                note        text,          -- left NULL to exercise Nullable
                write_date  timestamp NOT NULL
            )
            """
        )
        with cur.copy(
            f'COPY "{table}" (id, name, amount, qty, is_active, write_date) FROM STDIN'
        ) as copy:
            for i in range(1, rows + 1):
                copy.write_row((i, f"row-{i}", i * 1.5, i, i % 2 == 0, base_ts))


def _drop_ch(ch_client, table: str):
    ch_client.command(f"DROP TABLE IF EXISTS `{table}`")
    ch_client.command(f"DROP TABLE IF EXISTS `{table}_quickhouse_tmp`")


def test_full_refresh_reconciles(pg_conn, ch_client, pg_source, ch_target, unique_name):
    table = unique_name
    n = 5000
    _seed_table(pg_conn, table, n)
    _drop_ch(ch_client, table)
    try:
        result = quickhouse.sync(
            pg_source,
            ch_target,
            dest_table=table,
            source_table=table,
            mode="full",
            key=["id"],
            create_if_missing=True,
            parallelism=4,
            batch_rows=1000,
        )
        assert result.rows_written == n

        ch_count = ch_client.command(f"SELECT count() FROM `{table}`")
        assert int(ch_count) == n

        # Column-level reconciliation.
        pg_sum = _pg_scalar(pg_conn, f'SELECT sum(amount) FROM "{table}"')
        ch_sum = float(ch_client.command(f"SELECT sum(amount) FROM `{table}`"))
        assert abs(pg_sum - ch_sum) < 1e-6

        # NULL column round-trips.
        ch_nulls = ch_client.command(f"SELECT countIf(note IS NULL) FROM `{table}`")
        assert int(ch_nulls) == n
    finally:
        _drop_ch(ch_client, table)


def test_full_refresh_coerces_out_of_range_dates_to_null(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Regression test: a valid PostgreSQL date/timestamp whose year is outside
    ClickHouse's Date32/DateTime64 window ([1900-01-01, 2299-12-31]) used to
    abort the whole transfer at insert time (VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE).
    PostgreSQL's date range is far wider than ClickHouse's, so this is reachable
    with ordinary data; out-of-range values must coerce to NULL and complete."""
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(
            f"""
            CREATE TABLE "{table}" (
                id          bigint PRIMARY KEY,
                event_date  date,
                event_at    timestamp
            )
            """
        )
        with cur.copy(f'COPY "{table}" (id, event_date, event_at) FROM STDIN') as copy:
            copy.write_row((1, "2024-05-01", "2024-05-01 10:00:00"))  # in range
            copy.write_row((2, "3000-01-01", "3000-01-01 00:00:00"))  # far future
            copy.write_row((3, "1000-01-01", "1000-01-01 00:00:00"))  # far past
    _drop_ch(ch_client, table)
    try:
        result = quickhouse.sync(
            pg_source,
            ch_target,
            dest_table=table,
            source_table=table,
            mode="full",
            key=["id"],
            create_if_missing=True,
        )
        assert result.rows_written == 3

        null_dates = ch_client.command(f"SELECT countIf(event_date IS NULL) FROM `{table}`")
        assert int(null_dates) == 2
        null_ts = ch_client.command(f"SELECT countIf(event_at IS NULL) FROM `{table}`")
        assert int(null_ts) == 2

        valid = ch_client.command(f"SELECT event_date FROM `{table}` WHERE id = 1")
        assert str(valid) == "2024-05-01"
    finally:
        _drop_ch(ch_client, table)


def test_time_column_stored_as_text(pg_conn, ch_client, pg_source, ch_target, unique_name):
    """PostgreSQL TIME maps to a ClickHouse String and round-trips as canonical
    HH:MM:SS[.ffffff] text. Previously the column carried an Arrow Time64
    physical type into a String destination, which stored a bogus value."""
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, t time, t2 time)')
        with cur.copy(f'COPY "{table}" (id, t, t2) FROM STDIN') as copy:
            copy.write_row((1, "10:30:00", "23:59:59.123456"))
            copy.write_row((2, "00:00:00", None))
    _drop_ch(ch_client, table)
    try:
        result = quickhouse.sync(
            pg_source,
            ch_target,
            dest_table=table,
            source_table=table,
            mode="full",
            key=["id"],
            create_if_missing=True,
        )
        assert result.rows_written == 2

        col_type = ch_client.command(
            f"SELECT type FROM system.columns "
            f"WHERE database = currentDatabase() AND table = '{table}' AND name = 't'"
        )
        assert "String" in col_type

        assert str(ch_client.command(f"SELECT t FROM `{table}` WHERE id = 1")) == "10:30:00"
        assert str(ch_client.command(f"SELECT t2 FROM `{table}` WHERE id = 1")) == "23:59:59.123456"
        assert int(ch_client.command(f"SELECT countIf(t2 IS NULL) FROM `{table}`")) == 1
    finally:
        _drop_ch(ch_client, table)


def test_uuid_column_round_trips(pg_conn, ch_client, pg_source, ch_target, unique_name):
    """Binary COPY sends a uuid as 16 raw bytes. It used to be decoded as UTF-8
    text, so any table with a uuid column failed with "invalid utf8"."""
    table = unique_name
    ids = ["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "ffffffff-ffff-ffff-ffff-ffffffffffff"]
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(f'CREATE TABLE "{table}" (id uuid PRIMARY KEY, other uuid)')
        cur.execute(f'INSERT INTO "{table}" VALUES (%s, %s), (%s, NULL)', (ids[0], ids[0], ids[1]))
    _drop_ch(ch_client, table)
    try:
        result = quickhouse.sync(
            pg_source, ch_target, dest_table=table, source_table=table, mode="full", key=["id"]
        )
        assert result.rows_written == 2
        rows = ch_client.query(
            f"SELECT toString(id), toString(other) FROM `{table}` ORDER BY id"
        ).result_rows
        assert rows == [(ids[0], ids[0]), (ids[1], None)]
    finally:
        _drop_ch(ch_client, table)


def test_column_transforms_are_decoded_in_their_own_type(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """A transformed column used to keep its source column's type for decoding.
    A jsonb extraction lost its first character, a numeric rounding of a float8
    column came out as a denormal, and a time cast to text was read as
    microseconds — all silently."""
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(
            f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, payload jsonb, ratio float8, t time)'
        )
        cur.execute(
            f"""INSERT INTO "{table}" VALUES (1, '{{"user_id": "12345"}}', 0.1234, '14:30:00')"""
        )
    _drop_ch(ch_client, table)
    try:
        quickhouse.sync(
            pg_source,
            ch_target,
            dest_table=table,
            source_table=table,
            mode="full",
            key=["id"],
            column_transforms={
                "payload": "payload->>'user_id'",
                "ratio": "ROUND(ratio::numeric, 2)",
                "t": "CAST(t AS TEXT)",
            },
        )
        row = ch_client.query(f"SELECT payload, ratio, t FROM `{table}`").result_rows[0]
        assert row == ("12345", 0.12, "14:30:00")
    finally:
        _drop_ch(ch_client, table)


def test_decimal_with_more_digits_than_fit_is_rounded_not_nulled(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """An unconstrained numeric with 46 significant digits fits Decimal(38, 9)
    once rounded, but decoding used to add up every digit first, overflow, and
    land the value as NULL."""
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, v numeric)')
        cur.execute(
            f'INSERT INTO "{table}" VALUES (1, (\'1.\' || repeat(\'6\', 45))::numeric), (2, 2.5)'
        )
    _drop_ch(ch_client, table)
    try:
        quickhouse.sync(
            pg_source,
            ch_target,
            dest_table=table,
            source_table=table,
            mode="full",
            key=["id"],
            type_overrides={"v": "Decimal(38, 9)"},
        )
        rows = ch_client.query(f"SELECT id, toString(v) FROM `{table}` ORDER BY id").result_rows
        assert rows == [(1, "1.666666667"), (2, "2.5")]
    finally:
        _drop_ch(ch_client, table)


def test_full_refresh_zstd_with_tight_memory_budget(
    pg_conn, ch_client, pg_source, ch_target_zstd, unique_name
):
    """zstd compression (the new default codec) reconciles exactly, and a
    deliberately tight memory ceiling at high parallelism still completes —
    exercising the streaming-compressed upload path and the MemoryBudget
    backpressure together."""
    table = unique_name
    n = 20000
    _seed_table(pg_conn, table, n)
    _drop_ch(ch_client, table)
    try:
        result = quickhouse.sync(
            pg_source,
            ch_target_zstd,
            dest_table=table,
            source_table=table,
            mode="full",
            key=["id"],
            create_if_missing=True,
            parallelism=8,
            batch_rows=1000,
            # 2 MiB ceiling forces backpressure across the 8 partitions.
            max_memory_bytes=2 * 1024 * 1024,
        )
        assert result.rows_written == n

        ch_count = ch_client.command(f"SELECT count() FROM `{table}`")
        assert int(ch_count) == n

        pg_sum = _pg_scalar(pg_conn, f'SELECT sum(amount) FROM "{table}"')
        ch_sum = float(ch_client.command(f"SELECT sum(amount) FROM `{table}`"))
        assert abs(pg_sum - ch_sum) < 1e-3
    finally:
        _drop_ch(ch_client, table)


def test_incremental_appends_and_is_idempotent(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    table = unique_name
    _seed_table(pg_conn, table, 100, base_ts="2024-01-01 00:00:00")
    _drop_ch(ch_client, table)
    try:
        # First incremental run backfills everything (no prior watermark).
        r1 = quickhouse.sync(
            pg_source,
            ch_target,
            dest_table=table,
            source_table=table,
            mode="incremental",
            watermark="write_date",
            key=["id"],
            create_if_missing=True,
            engine="ReplacingMergeTree",
            order_by=["id"],
            parallelism=2,
            batch_rows=50,
        )
        assert r1.rows_written == 100

        # Add newer rows.
        with pg_conn.cursor() as cur:
            with cur.copy(
                f'COPY "{table}" (id, name, amount, qty, is_active, write_date) FROM STDIN'
            ) as copy:
                for i in range(101, 151):
                    copy.write_row((i, f"row-{i}", i * 1.5, i, True, "2024-02-01 00:00:00"))

        r2 = quickhouse.sync(
            pg_source,
            ch_target,
            dest_table=table,
            source_table=table,
            mode="incremental",
            watermark="write_date",
            key=["id"],
            parallelism=2,
            batch_rows=50,
        )
        assert r2.rows_written == 50  # only the new rows

        # Re-running with no new data changes nothing.
        r3 = quickhouse.sync(
            pg_source,
            ch_target,
            dest_table=table,
            source_table=table,
            mode="incremental",
            watermark="write_date",
            key=["id"],
        )
        assert r3.rows_written == 0

        total = ch_client.command(f"SELECT count() FROM `{table}` FINAL")
        assert int(total) == 150
    finally:
        _drop_ch(ch_client, table)


def test_incremental_lookback_reprocesses_row_whose_watermark_moved_forward(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """lookback_seconds widens the tracked watermark's lower bound so a run
    re-includes a trailing window of already-synced rows -- the mechanism
    that makes a "resync the last N days" pattern safe. Simulates a row
    whose write_date moves forward (a late edit) but stays behind the
    previous run's high-water mark, so a plain incremental rerun's
    `write_date > last` filter never sees it; lookback_seconds must catch it,
    and ReplacingMergeTree/FINAL must upsert it rather than duplicate it."""
    table = unique_name
    base = datetime(2024, 1, 1)
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(
            f"""
            CREATE TABLE "{table}" (
                id          bigint PRIMARY KEY,
                amount      double precision,
                write_date  timestamp NOT NULL
            )
            """
        )
        with cur.copy(f'COPY "{table}" (id, amount, write_date) FROM STDIN') as copy:
            for i in range(1, 101):
                copy.write_row((i, i * 1.5, base + timedelta(seconds=i)))
    _drop_ch(ch_client, table)
    try:
        r1 = quickhouse.sync(
            pg_source,
            ch_target,
            dest_table=table,
            source_table=table,
            mode="incremental",
            watermark="write_date",
            key=["id"],
            create_if_missing=True,
            engine="ReplacingMergeTree",
            order_by=["id"],
        )
        assert r1.rows_written == 100

        # id=1's write_date moves forward (1s -> 60s) but stays well behind
        # the persisted high-water mark (100s, from id=100).
        with pg_conn.cursor() as cur:
            cur.execute(
                f'UPDATE "{table}" SET amount = 99999.0, write_date = %s WHERE id = 1',
                (base + timedelta(seconds=60),),
            )

        r2 = quickhouse.sync(
            pg_source,
            ch_target,
            dest_table=table,
            source_table=table,
            mode="incremental",
            watermark="write_date",
            key=["id"],
        )
        assert r2.rows_written == 0, "without lookback the moved-forward-but-still-behind row is invisible"
        stale = ch_client.command(f"SELECT amount FROM `{table}` FINAL WHERE id = 1")
        assert float(stale) == 1.5, "the update hasn't propagated yet"

        r3 = quickhouse.sync(
            pg_source,
            ch_target,
            dest_table=table,
            source_table=table,
            mode="incremental",
            watermark="write_date",
            lookback_seconds=45,
            key=["id"],
        )
        # Lower bound becomes (last=100s) - 45s = 55s: re-reads ids 56..100
        # (45 rows, write_date 56s..100s) plus id=1 (now at 60s) = 46 rows.
        assert r3.rows_written == 46

        total = ch_client.command(f"SELECT count() FROM `{table}` FINAL")
        assert int(total) == 100, "upserted, not duplicated"
        updated = ch_client.command(f"SELECT amount FROM `{table}` FINAL WHERE id = 1")
        assert float(updated) == 99999.0
        unaffected = ch_client.command(f"SELECT amount FROM `{table}` FINAL WHERE id = 60")
        assert float(unaffected) == 90.0
    finally:
        _drop_ch(ch_client, table)


def test_column_mapping(pg_conn, ch_client, pg_source, ch_target, unique_name):
    table = unique_name
    _seed_table(pg_conn, table, 10)
    _drop_ch(ch_client, table)
    try:
        quickhouse.sync(
            pg_source,
            ch_target,
            dest_table=table,
            source_table=table,
            mode="full",
            key=["id"],
            exclude=["note"],
            rename={"amount": "amt"},
            parallelism=1,
        )
        cols = ch_client.command(
            f"SELECT groupArray(name) FROM system.columns "
            f"WHERE database = currentDatabase() AND table = '{table}'"
        )
        assert "amt" in cols
        assert "note" not in cols
    finally:
        _drop_ch(ch_client, table)


def test_a_key_named_before_its_rename_is_a_config_error(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #45: key takes destination names, and the source name reached
    the DDL, failing with ClickHouse's UNKNOWN_IDENTIFIER. It is now refused
    before the destination is created."""
    table = unique_name
    _seed_table(pg_conn, table, 3)
    _drop_ch(ch_client, table)
    try:
        with pytest.raises(RuntimeError, match="rename turns source column 'id' into 'order_id'"):
            quickhouse.sync(
                pg_source,
                ch_target,
                dest_table=table,
                source_table=table,
                mode="full",
                key=["id"],
                rename={"id": "order_id"},
            )
        assert not int(ch_client.command(f"EXISTS TABLE `{table}`")), "nothing was created"
    finally:
        _drop_ch(ch_client, table)


def test_a_fatal_warning_before_the_first_swap_says_the_new_table_is_left_empty(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #45: a full refresh into a table that didn't exist creates it
    before reading, so stopping at the swap leaves it there, empty. The error
    said the destination was untouched."""
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, amount numeric)')
        # Twelve integer digits: past Decimal(10,2), so it becomes NULL.
        cur.execute(f'INSERT INTO "{table}" VALUES (1, 1.5), (2, 123456789012.5)')
    _drop_ch(ch_client, table)
    try:
        with pytest.raises(RuntimeError, match="fail_on_warnings: coerced_decimal") as err:
            quickhouse.sync(
                pg_source,
                ch_target,
                dest_table=table,
                source_table=table,
                mode="full",
                key=["id"],
                numeric_as_decimal="Decimal(10,2)",
                fail_on_warnings={"coerced_decimal"},
            )
        assert "the destination this run created is left empty" in str(err.value)
        assert "untouched" not in str(err.value)
        assert int(ch_client.command(f"SELECT count() FROM `{table}`")) == 0
    finally:
        _drop_ch(ch_client, table)


def test_full_refresh_decimal_override_preserves_exact_precision(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Regression test (bug report): `type_overrides={"col": "Decimal(P,S)"}`
    previously only changed the destination DDL type -- the value itself
    still went through a lossy Float64 round-trip before ever reaching
    ClickHouse, silently corrupting exact NUMERIC values beyond ~15-17
    significant digits despite the destination column being correctly typed.
    Also covers PostgreSQL numeric's NaN/Infinity/-Infinity sentinels (only
    NaN was previously even checked) and precision overflow on a NOT NULL
    column (proving it's forced nullable, so the coercion doesn't abort the
    whole transfer with an Arrow schema-consistency error)."""
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        # amount_wide is a bare (unconstrained) numeric: PostgreSQL rejects
        # Infinity/-Infinity outright in a precision/scale-constrained
        # numeric(P,S) column ("numeric field overflow ... cannot hold an
        # infinite value") even though NaN is accepted there -- confirmed
        # live against this project's postgres:16 container.
        cur.execute(
            f"""
            CREATE TABLE "{table}" (
                id            bigint PRIMARY KEY,
                amount_wide   numeric,
                amount_narrow numeric(10, 2) NOT NULL
            )
            """
        )
        cur.execute(
            f"""
            INSERT INTO "{table}" (id, amount_wide, amount_narrow) VALUES
                (1, 123456789012345.6789012345, 12.34),
                (2, 'NaN', 1.00),
                (3, 'Infinity', 2.00),
                (4, '-Infinity', 3.00),
                (5, NULL, 12345.67)
            """
        )
    _drop_ch(ch_client, table)
    try:
        result = quickhouse.sync(
            pg_source,
            ch_target,
            dest_table=table,
            source_table=table,
            mode="full",
            key=["id"],
            create_if_missing=True,
            type_overrides={"amount_wide": "Decimal(30, 10)", "amount_narrow": "Decimal(5, 2)"},
        )
        assert result.rows_written == 5

        col_types = {
            row[0]: row[1]
            for row in ch_client.query(
                f"SELECT name, type FROM system.columns "
                f"WHERE database = currentDatabase() AND table = '{table}'"
            ).result_rows
        }
        assert "Nullable" in col_types["amount_wide"] and "Decimal(30, 10)" in col_types["amount_wide"]
        # amount_narrow is NOT NULL in Postgres but must be forced Nullable in
        # the destination: a Decimal128 value can be coerced to NULL on
        # overflow (see types::may_coerce_to_null).
        assert "Nullable" in col_types["amount_narrow"] and "Decimal(5, 2)" in col_types["amount_narrow"]

        rows = {
            row[0]: (row[1], row[2])
            for row in ch_client.query(
                f"SELECT id, toString(amount_wide), toString(amount_narrow) FROM `{table}` ORDER BY id"
            ).result_rows
        }
        assert rows[1] == ("123456789012345.6789012345", "12.34")
        assert rows[2][0] is None, "NaN must coerce to NULL"
        assert rows[3][0] is None, "Infinity must coerce to NULL"
        assert rows[4][0] is None, "-Infinity must coerce to NULL"
        assert rows[5][0] is None, "source NULL stays NULL"
        assert rows[5][1] is None, "12345.67 overflows Decimal(5,2)'s max of 999.99"
    finally:
        _drop_ch(ch_client, table)


def _staging_orphans(ch_client, table: str) -> list[str]:
    """Any leftover `{table}_quickhouse_tmp*` staging tables in the current DB.
    (`table` is a test-generated unique_name, so f-string interpolation here is
    safe from injection.)"""
    return [
        row[0]
        for row in ch_client.query(
            f"SELECT name FROM system.tables "
            f"WHERE database = currentDatabase() AND name LIKE '{table}_quickhouse_tmp%' ORDER BY name"
        ).result_rows
    ]


def test_full_refresh_leaves_no_staging_orphan(pg_conn, ch_client, pg_source, ch_target, unique_name):
    """A successful full refresh must drop its per-run staging table — with
    per-run-unique staging names (bug 10 fix) nothing else ever reclaims them,
    so a leak here would accumulate forever."""
    table = unique_name
    _seed_table(pg_conn, table, 100)
    _drop_ch(ch_client, table)
    try:
        quickhouse.sync(
            pg_source, ch_target, dest_table=table, source_table=table,
            mode="full", key=["id"], create_if_missing=True, parallelism=4,
        )
        orphans = _staging_orphans(ch_client, table)
        assert orphans == [], f"staging table(s) left behind after a successful run: {orphans}"
    finally:
        _drop_ch(ch_client, table)
        for name in _staging_orphans(ch_client, table):
            ch_client.command(f"DROP TABLE IF EXISTS `{name}`")


def test_rapid_successive_full_refreshes_both_succeed(pg_conn, ch_client, pg_source, ch_target, unique_name):
    """Two back-to-back full refreshes into the same destination both succeed
    and reconcile. This is the pattern bug 10 broke on BigQuery (fixed-name
    staging drop+recreate blocked streaming on the immediate second run);
    ClickHouse shares the exact staging-name code path, so this exercises the
    per-run-unique-name plumbing end-to-end against a real sink."""
    table = unique_name
    _drop_ch(ch_client, table)
    try:
        _seed_table(pg_conn, table, 100)
        r1 = quickhouse.sync(
            pg_source, ch_target, dest_table=table, source_table=table,
            mode="full", key=["id"], create_if_missing=True,
        )
        assert r1.rows_written == 100

        # Immediate second run (different data) into the same dest.
        _seed_table(pg_conn, table, 150)
        r2 = quickhouse.sync(
            pg_source, ch_target, dest_table=table, source_table=table,
            mode="full", key=["id"], create_if_missing=True,
        )
        assert r2.rows_written == 150
        assert int(ch_client.command(f"SELECT count() FROM `{table}`")) == 150
        assert _staging_orphans(ch_client, table) == []
    finally:
        _drop_ch(ch_client, table)
        for name in _staging_orphans(ch_client, table):
            ch_client.command(f"DROP TABLE IF EXISTS `{name}`")


def test_rows_of_every_size_survive_copy_chunking(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """PostgreSQL sends a binary COPY as one message per row, and quickhouse
    regroups the messages into multi-row chunks before decoding them. Every row
    must still arrive byte-for-byte, on both PostgreSQL read paths (one-shot and
    keyset-chunked): short rows, NULLs, and rows bigger than a whole chunk (a
    300 KiB value is a single message over the 256 KiB chunk ceiling)."""
    table = unique_name
    n = 20_000
    big = {i: f"{i:08d}" + "x" * (300 * 1024) for i in (1, 2, 5_000, 12_345, n)}

    def body(i):
        return big.get(i) or (None if i % 7 == 0 else f"row-{i}")

    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(
            f'CREATE TABLE "{table}" '
            "(id bigint PRIMARY KEY, body text, write_date timestamp NOT NULL)"
        )
        with cur.copy(f'COPY "{table}" (id, body, write_date) FROM STDIN') as copy:
            for i in range(1, n + 1):
                copy.write_row((i, body(i), "2024-01-01 00:00:00"))
    expected = [(i, body(i)) for i in range(1, n + 1)]

    read_paths = {
        "one_shot": dict(mode="full", parallelism=2),
        "keyset": dict(
            mode="incremental",
            watermark="write_date",
            chunk_rows=3_000,
            engine="ReplacingMergeTree",
            order_by=["id"],
        ),
    }
    for label, kwargs in read_paths.items():
        dest = f"{table}_{label}"
        _drop_ch(ch_client, dest)
        try:
            result = quickhouse.sync(
                pg_source,
                ch_target,
                dest_table=dest,
                source_table=table,
                key=["id"],
                create_if_missing=True,
                **kwargs,
            )
            assert result.rows_written == n, label
            got = ch_client.query(f"SELECT id, body FROM `{dest}` ORDER BY id").result_rows
            assert got == expected, label
        finally:
            _drop_ch(ch_client, dest)


def _ch_types(ch_client, table: str) -> dict:
    return dict(
        ch_client.query(
            "SELECT name, type FROM system.columns "
            f"WHERE database = currentDatabase() AND table = '{table}'"
        ).result_rows
    )


def _seed_numeric_table(pg_conn, table: str):
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(
            f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, price numeric(15, 2), ratio numeric)'
        )
        cur.execute(
            f'INSERT INTO "{table}" VALUES (1, 32.90, 0.1), (2, 1234567890123.45, 2.5), '
            "(3, NULL, NULL)"
        )


def test_declared_numeric_lands_as_exact_decimal(
    pg_conn, ch_client, pg_source, ch_target_zstd, unique_name
):
    """A numeric(P, S) column lands as the exact Decimal(P, S): ClickHouse holds
    32.9, not the 32.89999999999999 a Float64 round-trip produces. An
    unconstrained numeric carries no precision, so it stays Float64."""
    table = unique_name
    _seed_numeric_table(pg_conn, table)
    _drop_ch(ch_client, table)
    try:
        quickhouse.sync(
            pg_source, ch_target_zstd, dest_table=table, source_table=table,
            mode="full", key=["id"], create_if_missing=True,
        )
        types = _ch_types(ch_client, table)
        assert types["price"] == "Nullable(Decimal(15, 2))"
        assert types["ratio"] == "Nullable(Float64)"
        rows = ch_client.query(f"SELECT id, toString(price) FROM `{table}` ORDER BY id").result_rows
        assert rows == [(1, "32.9"), (2, "1234567890123.45"), (3, None)]
    finally:
        _drop_ch(ch_client, table)


def test_existing_float_column_keeps_its_type(
    pg_conn, ch_client, pg_source, ch_target_zstd, unique_name
):
    """A table an earlier version created holds numeric(P, S) as Float64. Later
    runs keep writing floats into it instead of changing its type underneath
    whatever reads it; on BigQuery a decimal payload aimed at a FLOAT64 column
    would be rejected outright."""
    table = unique_name
    _seed_numeric_table(pg_conn, table)
    _drop_ch(ch_client, table)
    ch_client.command(
        f"CREATE TABLE `{table}` (id Int64, price Nullable(Float64), ratio Nullable(Float64)) "
        "ENGINE = ReplacingMergeTree ORDER BY id"
    )
    try:
        for mode in ("full", "incremental"):
            quickhouse.sync(
                pg_source, ch_target_zstd, dest_table=table, source_table=table,
                mode=mode, key=["id"], watermark="id" if mode == "incremental" else None,
            )
            assert _ch_types(ch_client, table)["price"] == "Nullable(Float64)", mode
        total = ch_client.command(f"SELECT round(sum(price), 2) FROM `{table}` FINAL")
        assert float(total) == 1234567890156.35
    finally:
        _drop_ch(ch_client, table)


def test_numeric_as_decimal_float64_restores_the_old_mapping(
    pg_conn, ch_client, pg_source, ch_target_zstd, unique_name
):
    table = unique_name
    _seed_numeric_table(pg_conn, table)
    _drop_ch(ch_client, table)
    try:
        quickhouse.sync(
            pg_source, ch_target_zstd, dest_table=table, source_table=table,
            mode="full", key=["id"], create_if_missing=True, numeric_as_decimal="Float64",
        )
        assert _ch_types(ch_client, table)["price"] == "Nullable(Float64)"
    finally:
        _drop_ch(ch_client, table)


def test_lz4_compressed_inserts_land_intact(
    pg_conn, ch_client, pg_source, ch_target_lz4, unique_name
):
    table = unique_name
    n = 5000
    _seed_table(pg_conn, table, n)
    _drop_ch(ch_client, table)
    try:
        result = quickhouse.sync(
            pg_source, ch_target_lz4, dest_table=table, source_table=table,
            mode="full", key=["id"], create_if_missing=True,
        )
        assert result.rows_written == n
        assert int(ch_client.command(f"SELECT count() FROM `{table}`")) == n
        pg_sum = _pg_scalar(pg_conn, f'SELECT sum(amount) FROM "{table}"')
        ch_sum = float(ch_client.command(f"SELECT sum(amount) FROM `{table}`"))
        assert abs(pg_sum - ch_sum) < 1e-6
    finally:
        _drop_ch(ch_client, table)


def _pg_scalar(pg_conn, sql: str):
    with pg_conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchone()[0]


def test_quiet_incremental_runs_raise_no_cursor_warnings(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #3's checks compare the MAX probe with the saved cursor. A run with
    nothing new must say nothing, including on a ``timestamptz``, whose MAX
    renders with the session's offset, and with a lookback."""
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(
            f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, write_date timestamptz NOT NULL)'
        )
        cur.execute(
            f"INSERT INTO \"{table}\" SELECT g, '2024-01-01 00:00:00+00' "
            "FROM generate_series(1, 10) g"
        )
    for lookback in (0, 3600):
        dest = f"{table}_{lookback}"
        _drop_ch(ch_client, dest)
        kw = dict(
            dest_table=dest, source_table=table, mode="incremental", watermark="write_date",
            key=["id"], create_if_missing=True, engine="ReplacingMergeTree", order_by=["id"],
            lookback_seconds=lookback, probe_max_cost=0.0,
        )
        try:
            assert quickhouse.sync(pg_source, ch_target, **kw).rows_written == 10
            quiet = quickhouse.sync(pg_source, ch_target, **kw)
            kinds = {w.kind for w in quiet.warnings}
            assert not {"watermark_not_advanced", "watermark_ahead_of_source"} & kinds, (
                lookback,
                quiet.warnings,
            )
        finally:
            _drop_ch(ch_client, dest)


def _chunked_query_sync(pg_source, ch_target, dest, query, **kw):
    return quickhouse.sync(
        pg_source,
        ch_target,
        dest_table=dest,
        source_query=query,
        mode="incremental",
        watermark="write_date",
        key=["id"],
        create_if_missing=True,
        engine="ReplacingMergeTree",
        order_by=["id"],
        chunk_rows=40,
        **kw,
    )


def test_chunk_rows_accepts_a_source_query_whose_keyset_is_a_not_null_column(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #7: every column of a PostgreSQL source_query resolves as
    nullable, which refused chunk_rows outright. A keyset that is a plain
    reference to a NOT NULL column, in a query with no outer join, is now
    proven from the query itself, and chunks like source_table does."""
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(
            f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, qty numeric(12, 3), '
            "write_date timestamptz NOT NULL)"
        )
        cur.execute(
            f"INSERT INTO \"{table}\" SELECT g, g / 7.0, '2024-01-01 00:00:00+00' "
            "FROM generate_series(1, 250) g"
        )
    query = (
        f'SELECT "id", CAST(ROUND("qty", 9) AS TEXT) AS "qty", '
        f'("write_date" AT TIME ZONE \'UTC\') AS "write_date" FROM "{table}"'
    )
    _drop_ch(ch_client, table)
    try:
        r = _chunked_query_sync(pg_source, ch_target, table, query)
        assert r.rows_written == 250
        assert int(ch_client.command(f"SELECT count() FROM `{table}` FINAL")) == 250
        # Committed a marker per chunk on the way, and cleared it at the end.
        assert ch_client.command(
            f"SELECT chunk_cursor FROM _quickhouse_state FINAL WHERE dest_table = '{table}' "
            "ORDER BY run_ts DESC LIMIT 1"
        ) == ""
    finally:
        _drop_ch(ch_client, table)
        with pg_conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}"')


def test_chunk_rows_refuses_a_keyset_a_query_can_null_unless_asserted(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """PostgreSQL reports a column's table straight through the nullable side
    of a LEFT JOIN and through GROUPING SETS, so the NOT NULL constraint alone
    proves nothing there: both stay refused, and the error names the explicit
    assertion, which is then accepted."""
    table, other = unique_name, f"{unique_name}_b"
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}", "{other}"')
        cur.execute(
            f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, write_date timestamp NOT NULL)'
        )
        cur.execute(f'CREATE TABLE "{other}" (id bigint PRIMARY KEY, k bigint)')
        cur.execute(
            f"INSERT INTO \"{table}\" SELECT g, '2024-01-01' FROM generate_series(1, 50) g"
        )
        cur.execute(f'INSERT INTO "{other}" SELECT g, g FROM generate_series(1, 50) g')
    nullable_side = (
        f'SELECT t.id, t.write_date FROM "{other}" o LEFT JOIN "{table}" t ON t.id = o.k'
    )
    grouping_sets = (
        f'SELECT id, max(write_date) AS write_date FROM "{table}" '
        "GROUP BY GROUPING SETS ((id), ())"
    )
    _drop_ch(ch_client, table)
    try:
        for query in (nullable_side, grouping_sets):
            with pytest.raises(Exception, match="keyset_not_null=True"):
                _chunked_query_sync(pg_source, ch_target, table, query)
        # Every o.k matches, so asserting it is true here.
        r = _chunked_query_sync(pg_source, ch_target, table, nullable_side, keyset_not_null=True)
        assert r.rows_written == 50
    finally:
        _drop_ch(ch_client, table)
        with pg_conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}", "{other}"')


def test_numeric_decodes_to_the_correctly_rounded_float(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #8: an unconstrained numeric landed one ulp off the nearest
    double (-0.03 as -0.030000000000000002). It now equals PostgreSQL's own
    ::float8, bit for bit."""
    table = unique_name
    values = ["-0.03", "0.12", "-0.06", "32.9", "0.1", "123456789.123456789", "1e-20"]
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(f'CREATE TABLE "{table}" (id int PRIMARY KEY, v numeric)')
        for i, v in enumerate(values):
            cur.execute(f'INSERT INTO "{table}" VALUES (%s, %s::numeric)', (i, v))
        cur.execute(f'SELECT id, v::float8 FROM "{table}" ORDER BY id')
        expected = cur.fetchall()
    _drop_ch(ch_client, table)
    try:
        quickhouse.sync(
            pg_source, ch_target, dest_table=table, source_table=table, mode="full",
            key=["id"], create_if_missing=True,
        )
        got = ch_client.query(f"SELECT id, v FROM `{table}` ORDER BY id").result_rows
        assert [(i, float(v)) for i, v in got] == expected
    finally:
        _drop_ch(ch_client, table)


def test_portable_datetime_overrides_keep_microseconds_on_clickhouse(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #10: type_overrides {"c": "DATETIME"} created ClickHouse's
    second-precision DateTime alias and dropped the microseconds. The portable
    names now create DateTime64(6) / DateTime64(6, 'UTC'); ClickHouse's own
    DateTime still means seconds."""
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(
            f'CREATE TABLE "{table}" (id int PRIMARY KEY, a timestamp, b timestamp, c timestamp)'
        )
        cur.execute(
            f"INSERT INTO \"{table}\" VALUES (1, '2026-09-21 17:21:00.002835', "
            "'2026-09-21 17:21:00.002835', '2026-09-21 17:21:00.002835')"
        )
    _drop_ch(ch_client, table)
    try:
        quickhouse.sync(
            pg_source, ch_target, dest_table=table, source_table=table, mode="full",
            key=["id"], create_if_missing=True,
            type_overrides={"a": "DATETIME", "b": "TIMESTAMP", "c": "DateTime"},
        )
        types = _ch_types(ch_client, table)
        assert types["a"] == "Nullable(DateTime64(6))", types
        assert types["b"] == "Nullable(DateTime64(6, 'UTC'))", types
        assert types["c"] == "Nullable(DateTime)", types
        row = ch_client.query(
            f"SELECT toString(a), toString(b), toString(c) FROM `{table}`"
        ).result_rows[0]
        assert row == (
            "2026-09-21 17:21:00.002835",
            "2026-09-21 17:21:00.002835",
            "2026-09-21 17:21:00",
        )
    finally:
        _drop_ch(ch_client, table)


def test_an_engine_version_column_from_a_source_query_is_created_non_nullable(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #11: every source_query column resolves as nullable, so a
    computed ReplacingMergeTree(ver) column was declared Nullable and the
    CREATE failed with Code 169. It is now forced non-nullable, as a sort key
    is, with or without an explicit not_null."""
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(f'CREATE TABLE "{table}" (id int PRIMARY KEY, write_date timestamp)')
        cur.execute(f"INSERT INTO \"{table}\" VALUES (1, '2024-01-01'), (2, NULL)")
    query = (
        "SELECT id, (COALESCE(write_date, TIMESTAMP '1987-12-01') + INTERVAL '7 hours') "
        f'AS write_date FROM "{table}"'
    )
    try:
        for i, extra in enumerate(({}, {"not_null": ["write_date"]})):
            dest = f"{table}_{i}"
            _drop_ch(ch_client, dest)
            r = quickhouse.sync(
                pg_source, ch_target, dest_table=dest, source_query=query, mode="incremental",
                watermark="id", key=["id"], order_by=["id"], create_if_missing=True,
                engine="ReplacingMergeTree(`write_date`)", **extra,
            )
            assert r.rows_written == 2
            assert _ch_types(ch_client, dest)["write_date"] == "DateTime64(6)", extra
    finally:
        for i in range(2):
            _drop_ch(ch_client, f"{table}_{i}")
        with pg_conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}"')


def test_a_chunk_marker_repeated_from_an_earlier_read_still_lands(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Regression: a replicated ClickHouse table drops an insert whose block it
    has seen before. A chunk marker written while re-reading a window repeats,
    byte for byte, the marker an earlier read of that window wrote, so it was
    dropped: the latest state row stayed the earlier run's cleared marker, and
    the retry after a failure started over from the first chunk. Every state
    write now carries a dedup token of its own.

    ClickHouse Cloud leaves a column default out of the block's hash; a local
    MergeTree doesn't, so `run_ts` (a default) would keep every row distinct
    here. This state table pins `run_ts` to a constant and turns on a dedup
    window, which makes the local server drop a repeated row the way Cloud does.
    """
    table = unique_name
    state = f"{table}_state"
    n, chunk = 1000, 100
    _seed_table(pg_conn, table, n)
    _drop_ch(ch_client, table)
    ch_client.command(f"DROP TABLE IF EXISTS `{state}`")
    ch_client.command(
        f"CREATE TABLE `{state}` (source_table String, dest_table String, "
        f"last_watermark String, rows UInt64, chunk_cursor String DEFAULT '', "
        f"chunk_upper String DEFAULT '', "
        f"run_ts DateTime64(3) DEFAULT toDateTime64('2000-01-01 00:00:00', 3)) "
        f"ENGINE = ReplacingMergeTree(run_ts) ORDER BY (source_table, dest_table) "
        f"SETTINGS non_replicated_deduplication_window = 1000"
    )
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="id",
        key=["id"], chunk_rows=chunk, advance_watermark=False, create_if_missing=True,
        engine="ReplacingMergeTree", order_by=["id"], state_table_name=state,
    )
    try:
        # A full read of the window, then a second one that fails in chunk 5 of
        # 10, after committing the same 4 markers the first read did.
        assert quickhouse.sync(pg_source, ch_target, **kw).rows_read == n
        ch_client.command(f"ALTER TABLE `{table}` ADD CONSTRAINT stop_here CHECK id <= 450")
        with pytest.raises(RuntimeError, match="stop_here"):
            quickhouse.sync(pg_source, ch_target, **kw)
        ch_client.command(f"ALTER TABLE `{table}` DROP CONSTRAINT stop_here")

        assert quickhouse.sync(pg_source, ch_target, **kw).rows_read == n - 400, (
            "the retry must resume after the 4 committed chunks, not start over"
        )
    finally:
        _drop_ch(ch_client, table)
        ch_client.command(f"DROP TABLE IF EXISTS `{state}`")


def test_a_rolling_source_query_filter_raises_no_false_warning(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #23, PostgreSQL: a quiet table read through a source_query whose
    filter has dropped the newest rows. Its MAX sits below the saved cursor,
    which raised watermark_ahead_of_source about time zones (10-01 against
    09-21 in production). With source_table set the cursor is checked against
    the unfiltered table: no warning. It still goes back to the MAX, which
    costs a re-read at most."""
    table = unique_name
    _seed_table(pg_conn, table, 100, base_ts="2024-01-01 00:00:00")
    with pg_conn.cursor() as cur:
        cur.execute(
            f"INSERT INTO \"{table}\" (id, name, write_date) "
            "SELECT g, 'new', '2024-03-01 00:00:00' FROM generate_series(101, 110) g"
        )
    _drop_ch(ch_client, table)
    state_key = f"{table}:rolling"
    kw = dict(
        dest_table=table, source_table=table,
        source_query=f'SELECT id, name, write_date FROM "{table}" WHERE id <= 100',
        mode="incremental", watermark="write_date", key=["id"], create_if_missing=True,
        engine="ReplacingMergeTree", order_by=["id"], probe_max_cost=0.0,
        lookback_seconds=3600, state_key=state_key,
    )

    def cursor():
        return ch_client.command(
            "SELECT last_watermark FROM _quickhouse_state FINAL "
            f"WHERE source_table = '{state_key}' ORDER BY run_ts DESC LIMIT 1"
        )

    try:
        assert quickhouse.sync(pg_source, ch_target, **kw).rows_written == 100
        ch_client.command(
            "INSERT INTO _quickhouse_state "
            "(source_table, dest_table, last_watermark, rows, chunk_cursor, chunk_upper) "
            f"VALUES ('{state_key}', '{table}', '2024-02-01 00:00:00', 0, '', '')"
        )
        for _ in range(2):
            r = quickhouse.sync(pg_source, ch_target, **kw)
            assert not [w for w in r.warnings if w.kind.startswith("watermark_")], r.warnings
            assert cursor() == "2024-01-01 00:00:00"
    finally:
        _drop_ch(ch_client, table)


def _chunked_stream_table(pg_conn, ch_client, table):
    """200 rows keyed by an integer primary key, with a watermark no index
    serves, so its MAX prices as a scan and the cursor comes from the rows
    read."""
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(
            f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, v int, write_date timestamp NOT NULL)'
        )
        cur.execute(
            f"INSERT INTO \"{table}\" SELECT g, 0, '2024-01-01' FROM generate_series(1, 200) g"
        )
    _drop_ch(ch_client, table)


def _latest_state(ch_client, state_key):
    return ch_client.query(
        "SELECT last_watermark, chunk_cursor, chunk_upper FROM _quickhouse_state FINAL "
        f"WHERE source_table = '{state_key}' ORDER BY run_ts DESC LIMIT 1"
    ).result_rows[0]


def test_a_resumed_chunked_stream_read_saves_the_cursor_its_marker_froze(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Review of #13: a chunked read whose cursor comes from the rows read
    (MAX too costly), interrupted, and resumed by a later sync. The resume
    reads only the chunks after the marker, so a cursor taken from them would
    pass over a row in an earlier chunk that changed in between: id=30 below,
    updated to 02-01 while id=180, read by the resume, went to 03-01. Each
    marker records the cursor the interrupted read could have saved, and the
    resume reads up to it and saves it."""
    table = unique_name
    _chunked_stream_table(pg_conn, ch_client, table)
    state_key = f"{table}:chunked"
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="write_date",
        key=["id"], create_if_missing=True, engine="ReplacingMergeTree", order_by=["id"],
        chunk_rows=50, probe_max_cost=1.0, lookback_seconds=60, state_key=state_key,
    )
    try:
        assert quickhouse.sync(pg_source, ch_target, **kw).rows_written == 200
        committed = _latest_state(ch_client, state_key)[0]
        # Interrupted in its third chunk, after committing two.
        ch_client.command(f"ALTER TABLE `{table}` ADD CONSTRAINT stop_here CHECK id <= 100")
        with pytest.raises(RuntimeError, match="stop_here"):
            quickhouse.sync(pg_source, ch_target, **kw)
        ch_client.command(f"ALTER TABLE `{table}` DROP CONSTRAINT stop_here")
        last, marker, upper = _latest_state(ch_client, state_key)
        assert (last, marker) == (committed, "100")
        assert upper == "2024-01-01 00:00:00.000000", "the cursor the read could have saved"

        with pg_conn.cursor() as cur:
            cur.execute(f"UPDATE \"{table}\" SET v = 1, write_date = '2024-02-01' WHERE id = 30")
            cur.execute(f"UPDATE \"{table}\" SET v = 1, write_date = '2024-03-01' WHERE id = 180")
        r = quickhouse.sync(pg_source, ch_target, **kw)
        assert r.rows_read == 99, "the resume reads past the marker, up to its bound"
        assert r.new_watermark == upper
        assert _latest_state(ch_client, state_key) == (upper, "", "")

        quickhouse.sync(pg_source, ch_target, **kw)
        assert ch_client.command(f"SELECT sum(v) FROM `{table}` FINAL WHERE id IN (30, 180)") == 2, (
            "the row changed in a chunk the interrupted read had committed lands, and so does "
            "the one past the resume's bound"
        )
    finally:
        _drop_ch(ch_client, table)


def test_a_resume_past_a_marker_with_no_bound_keeps_the_committed_cursor(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """A marker written by 0.20.6, or before the interrupted read saw a
    watermark, records no bound for a stream-derived cursor. The resume can't
    tell what changed in the chunks before it, so it keeps the committed
    cursor, and the next run reads everything changed since."""
    table = unique_name
    _chunked_stream_table(pg_conn, ch_client, table)
    state_key = f"{table}:chunked"
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="write_date",
        key=["id"], create_if_missing=True, engine="ReplacingMergeTree", order_by=["id"],
        chunk_rows=50, probe_max_cost=1.0, lookback_seconds=60, state_key=state_key,
    )
    try:
        assert quickhouse.sync(pg_source, ch_target, **kw).rows_written == 200
        committed = _latest_state(ch_client, state_key)[0]
        with pg_conn.cursor() as cur:
            cur.execute(f"UPDATE \"{table}\" SET v = 1, write_date = '2024-02-01' WHERE id = 30")
            cur.execute(f"UPDATE \"{table}\" SET v = 1, write_date = '2024-03-01' WHERE id = 180")
        ch_client.command(
            "INSERT INTO _quickhouse_state "
            "(source_table, dest_table, last_watermark, rows, chunk_cursor, chunk_upper) "
            f"VALUES ('{state_key}', '{table}', '{committed}', 100, '100', '')"
        )
        r = quickhouse.sync(pg_source, ch_target, **kw)
        assert r.rows_read == 100
        assert r.new_watermark is None, "the cursor stays where it was committed"
        assert _latest_state(ch_client, state_key) == (committed, "", ""), (
            "and the resume marker is cleared"
        )

        quickhouse.sync(pg_source, ch_target, **kw)
        assert ch_client.command(f"SELECT v FROM `{table}` FINAL WHERE id = 30") == 1, (
            "the row changed in a chunk the interrupted attempt had read lands"
        )
    finally:
        _drop_ch(ch_client, table)



def test_a_resume_past_a_marker_with_no_bound_records_none_with_a_max_of_its_own(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Review of #13: a resume past a marker with no bound, in a run that
    probes the MAX (an index added, say, or probe_max_cost=0), bounds its read
    by that fresh MAX. Recorded in its own markers, it would read as a bound
    the interrupted read froze, and a later resume would save it as the
    cursor, past rows in the first chunks that changed in between. It records
    none, so that later resume keeps the committed cursor too."""
    table = unique_name
    _chunked_stream_table(pg_conn, ch_client, table)
    state_key = f"{table}:chunked"
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="write_date",
        key=["id"], create_if_missing=True, engine="ReplacingMergeTree", order_by=["id"],
        chunk_rows=50, lookback_seconds=60, state_key=state_key,
    )
    try:
        assert quickhouse.sync(pg_source, ch_target, probe_max_cost=1.0, **kw).rows_written == 200
        committed = _latest_state(ch_client, state_key)[0]
        with pg_conn.cursor() as cur:
            cur.execute(f"UPDATE \"{table}\" SET v = 1, write_date = '2024-02-01' WHERE id = 30")
            cur.execute(f"UPDATE \"{table}\" SET v = 1, write_date = '2024-03-01' WHERE id = 180")
        ch_client.command(
            "INSERT INTO _quickhouse_state "
            "(source_table, dest_table, last_watermark, rows, chunk_cursor, chunk_upper) "
            f"VALUES ('{state_key}', '{table}', '{committed}', 100, '100', '')"
        )
        # Resumed with the MAX probed, and interrupted again after one chunk.
        ch_client.command(f"ALTER TABLE `{table}` ADD CONSTRAINT stop_here CHECK id <= 150")
        with pytest.raises(RuntimeError, match="stop_here"):
            quickhouse.sync(pg_source, ch_target, probe_max_cost=0.0, **kw)
        ch_client.command(f"ALTER TABLE `{table}` DROP CONSTRAINT stop_here")
        assert _latest_state(ch_client, state_key) == (committed, "150", "")

        r = quickhouse.sync(pg_source, ch_target, probe_max_cost=0.0, **kw)
        assert r.new_watermark is None
        assert _latest_state(ch_client, state_key) == (committed, "", "")
        quickhouse.sync(pg_source, ch_target, probe_max_cost=0.0, **kw)
        assert ch_client.command(f"SELECT v FROM `{table}` FINAL WHERE id = 30") == 1
    finally:
        _drop_ch(ch_client, table)


def test_a_resumed_first_read_lands_rows_with_no_watermark(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Review of #13: a first read whose cursor comes from the rows read has
    no bound, so it lands rows whose watermark is NULL. Resumed, it is held to
    its marker's bound, and `watermark <= bound` matches no NULL: the rows
    past the marker would never land. The resume reads them too. (Not into a
    ReplacingMergeTree, whose version column, the watermark, can't be NULL.)"""
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, v int, write_date timestamp)')
    _drop_ch(ch_client, table)
    state_key = f"{table}:chunked"
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="write_date",
        key=["id"], create_if_missing=True, engine="MergeTree", order_by=["id"],
        chunk_rows=50, probe_max_cost=1.0, lookback_seconds=60, state_key=state_key,
    )
    try:
        # An empty source: the destination is created, and no cursor saved.
        assert quickhouse.sync(pg_source, ch_target, **kw).new_watermark is None
        with pg_conn.cursor() as cur:
            cur.execute(
                f"INSERT INTO \"{table}\" SELECT g, 0, "
                "CASE WHEN g BETWEEN 150 AND 160 THEN NULL ELSE timestamp '2024-01-01' END "
                "FROM generate_series(1, 200) g"
            )
        ch_client.command(f"ALTER TABLE `{table}` ADD CONSTRAINT stop_here CHECK id <= 100")
        with pytest.raises(RuntimeError, match="stop_here"):
            quickhouse.sync(pg_source, ch_target, **kw)
        ch_client.command(f"ALTER TABLE `{table}` DROP CONSTRAINT stop_here")
        upper = _latest_state(ch_client, state_key)[2]
        assert upper == "2024-01-01 00:00:00.000000"

        r = quickhouse.sync(pg_source, ch_target, **kw)
        assert r.rows_read == 100
        assert r.new_watermark == upper
        assert ch_client.command(f"SELECT count() FROM `{table}`") == 200
        assert ch_client.command(f"SELECT count() FROM `{table}` WHERE write_date IS NULL") == 11
    finally:
        _drop_ch(ch_client, table)



def test_a_resume_that_reads_only_rows_with_no_watermark_saves_its_bound(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """The resume above, with every row past the marker NULL: it saves its
    marker's bound all the same, so the read-side null_watermark, which says
    there is no cursor to save, isn't raised (and can't fail the run)."""
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, v int, write_date timestamp)')
    _drop_ch(ch_client, table)
    state_key = f"{table}:chunked"
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="write_date",
        key=["id"], create_if_missing=True, engine="MergeTree", order_by=["id"],
        chunk_rows=50, probe_max_cost=1.0, lookback_seconds=60, state_key=state_key,
        fail_on_warnings={"null_watermark"},
    )
    try:
        assert quickhouse.sync(pg_source, ch_target, **kw).new_watermark is None
        with pg_conn.cursor() as cur:
            cur.execute(
                f"INSERT INTO \"{table}\" SELECT g, 0, "
                "CASE WHEN g > 100 THEN NULL ELSE timestamp '2024-01-01' END "
                "FROM generate_series(1, 200) g"
            )
        ch_client.command(f"ALTER TABLE `{table}` ADD CONSTRAINT stop_here CHECK id <= 100")
        with pytest.raises(RuntimeError, match="stop_here"):
            quickhouse.sync(pg_source, ch_target, **kw)
        ch_client.command(f"ALTER TABLE `{table}` DROP CONSTRAINT stop_here")
        upper = _latest_state(ch_client, state_key)[2]

        r = quickhouse.sync(pg_source, ch_target, **kw)
        assert r.rows_read == 100
        assert not [w for w in r.warnings if w.kind == "null_watermark"], r.warnings
        assert r.new_watermark == upper == "2024-01-01 00:00:00.000000"
        assert _latest_state(ch_client, state_key) == (upper, "", "")
    finally:
        _drop_ch(ch_client, table)



def test_a_date_cursor_from_a_chunked_read_across_midnight_keeps_that_day(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #26: a DATE is the day of a change, up to a day before it. A
    chunked read whose cursor comes from the rows read, crossing midnight,
    saw a row changed after midnight (id 200, dated 01-02), so the newest
    DATE read is 01-02. A row read before midnight and changed again that
    day is dated 01-01, below `'01-02' - lookback` for a lookback of a day or
    less, and was never read again. The cursor now goes back a day."""
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, v int, d date NOT NULL)')
        cur.execute(
            f"INSERT INTO \"{table}\" SELECT g, 0, "
            "CASE WHEN g = 200 THEN date '2024-01-02' ELSE date '2024-01-01' END "
            "FROM generate_series(1, 200) g"
        )
    _drop_ch(ch_client, table)
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="d",
        key=["id"], create_if_missing=True, engine="ReplacingMergeTree", order_by=["id"],
        chunk_rows=50, probe_max_cost=1.0, lookback_seconds=3600, state_key=f"{table}:date",
    )
    try:
        r = quickhouse.sync(pg_source, ch_target, **kw)
        assert r.rows_written == 200
        assert r.new_watermark == "2024-01-01", "moved back a day from 01-02"

        with pg_conn.cursor() as cur:
            cur.execute(f"UPDATE \"{table}\" SET v = 1 WHERE id = 10")
        quickhouse.sync(pg_source, ch_target, **kw)
        assert ch_client.command(f"SELECT v FROM `{table}` FINAL WHERE id = 10") == 1
    finally:
        _drop_ch(ch_client, table)


def _null_watermark_table(pg_conn, ch_client, table):
    """200 rows with no index on `write_date`, NULL on ids 150-160."""
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, v int, write_date timestamp)')
        cur.execute(
            f"INSERT INTO \"{table}\" SELECT g, 0, "
            "CASE WHEN g BETWEEN 150 AND 160 THEN NULL ELSE timestamp '2024-01-01' END "
            "FROM generate_series(1, 200) g"
        )
    _drop_ch(ch_client, table)


def test_a_first_read_into_a_replacing_merge_tree_leaves_out_null_watermarks(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #27: a ReplacingMergeTree's version column is the watermark, so
    it can't be NULL. A first read bounded by the MAX leaves rows with a NULL
    watermark out; one whose MAX probe was skipped had no bound at all, read
    them, and failed the insert with an Arrow error. It leaves them out too
    now, and says so."""
    table = unique_name
    _null_watermark_table(pg_conn, ch_client, table)
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="write_date",
        key=["id"], create_if_missing=True, lookback_seconds=60, state_key=table,
    )
    try:
        r = quickhouse.sync(pg_source, ch_target, probe_max_cost=1.0, **kw)
        assert r.rows_written == 189
        kinds = {w.kind for w in r.warnings}
        assert kinds & {"null_watermark", "null_check_skipped"}, r.warnings
        # As a read bounded by the MAX lands.
        _drop_ch(ch_client, table)
        r = quickhouse.sync(
            pg_source, ch_target, probe_max_cost=0.0, **{**kw, "state_key": f"{table}:max"}
        )
        assert r.rows_written == 189
    finally:
        _drop_ch(ch_client, table)


def test_a_resumed_first_read_into_a_replacing_merge_tree_leaves_out_null_watermarks(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #27, resumed: the read it finishes left NULL watermarks out, so
    the resume does too, rather than read them and fail the insert."""
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, v int, write_date timestamp)')
    _drop_ch(ch_client, table)
    state_key = f"{table}:chunked"
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="write_date",
        key=["id"], create_if_missing=True, engine="ReplacingMergeTree", order_by=["id"],
        chunk_rows=50, probe_max_cost=1.0, lookback_seconds=60, state_key=state_key,
    )
    try:
        assert quickhouse.sync(pg_source, ch_target, **kw).new_watermark is None
        with pg_conn.cursor() as cur:
            cur.execute(
                f"INSERT INTO \"{table}\" SELECT g, 0, "
                "CASE WHEN g BETWEEN 150 AND 160 THEN NULL ELSE timestamp '2024-01-01' END "
                "FROM generate_series(1, 200) g"
            )
        ch_client.command(f"ALTER TABLE `{table}` ADD CONSTRAINT stop_here CHECK id <= 100")
        with pytest.raises(RuntimeError, match="stop_here"):
            quickhouse.sync(pg_source, ch_target, **kw)
        ch_client.command(f"ALTER TABLE `{table}` DROP CONSTRAINT stop_here")

        r = quickhouse.sync(pg_source, ch_target, **kw)
        assert r.rows_read == 89
        assert ch_client.command(f"SELECT count() FROM `{table}` FINAL") == 189
    finally:
        _drop_ch(ch_client, table)


def test_a_destination_column_no_source_column_feeds_is_reported_before_writing(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #28: a ClickHouse row a sync writes carries no value for a
    destination column the source doesn't feed, so in a ReplacingMergeTree the
    stored value is replaced with NULL. The run reports each such column before
    writing, and fail_on_warnings stops it with the destination untouched. A
    column the destination fills itself isn't reported."""
    table = unique_name
    _seed_table(pg_conn, table, 10)
    _drop_ch(ch_client, table)
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="write_date",
        key=["id"], create_if_missing=True, engine="ReplacingMergeTree", order_by=["id"],
        state_key=f"{table}:unsourced",
    )
    row = f"SELECT name, legacy FROM `{table}` FINAL WHERE id = 1"
    try:
        first = quickhouse.sync(pg_source, ch_target, **kw)
        assert first.rows_written == 10
        assert "unsourced_destination_column" not in {w.kind for w in first.warnings}
        # Columns another loader added: one only it fills, and three the
        # destination fills itself.
        ch_client.command(
            f"ALTER TABLE `{table}` ADD COLUMN legacy Nullable(String), "
            "ADD COLUMN loaded_at DateTime DEFAULT now(), "
            "ADD COLUMN doubled Int64 MATERIALIZED id * 2, "
            "ADD COLUMN label String ALIAS concat('#', toString(id))"
        )
        ch_client.command(
            f"ALTER TABLE `{table}` UPDATE legacy = 'kept' WHERE 1",
            settings={"mutations_sync": 2},
        )
        with pg_conn.cursor() as cur:
            cur.execute(
                f"UPDATE \"{table}\" SET name = 'changed', write_date = '2024-02-01' WHERE id = 1"
            )
        # A column list that drifted from the table: `note` is no longer fed.
        drifted = dict(kw, exclude=["note"])
        fatal = {"unsourced_destination_column"}

        with pytest.raises(
            RuntimeError, match="fail_on_warnings: unsourced_destination_column"
        ) as err:
            quickhouse.sync(pg_source, ch_target, fail_on_warnings=fatal, **drifted)
        assert "Nothing was written" in str(err.value)
        assert ch_client.query(row).result_rows == [("row-1", "kept")]
        full = dict(drifted, mode="full", allow_full_refresh_shrink=True)
        with pytest.raises(RuntimeError, match="Nothing was written"):
            quickhouse.sync(pg_source, ch_target, fail_on_warnings=fatal, **full)
        assert ch_client.query(row).result_rows == [("row-1", "kept")]

        # Without it the run goes ahead, and says what it did.
        r = quickhouse.sync(pg_source, ch_target, **drifted)
        assert r.rows_written == 1
        unsourced = [w for w in r.warnings if w.kind == "unsourced_destination_column"]
        assert sorted(w.column for w in unsourced) == ["legacy", "note"]
        assert all(w.count == 0 for w in unsourced)
        assert "ReplacingMergeTree" in unsourced[0].message
        assert ch_client.query(row).result_rows == [("changed", None)]
    finally:
        _drop_ch(ch_client, table)


def test_a_resume_marker_from_another_query_on_the_same_state_key_is_not_resumed(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """A chunked backfill of ids 1-500 fails after committing ids 1-200, and
    leaves its resume marker. A backfill of ids 501-1000 on the same
    state_key used to resume that marker: it read past id 200 up to the
    other range's upper bound, 500, which this range has no ids in, so it
    read nothing, reported success, and cleared the marker. Both ranges were
    left unread. A marker now records which query wrote it, and another
    query reads its own range and says what it didn't resume."""
    table = unique_name
    _seed_table(pg_conn, table, 1000)
    _drop_ch(ch_client, table)
    state_key = f"{table}:backfill"
    query = f'SELECT * FROM "{table}" WHERE id {{}}'
    kw = dict(
        dest_table=table, mode="incremental", watermark="id", key=["id"], chunk_rows=100,
        advance_watermark=False, create_if_missing=True, engine="ReplacingMergeTree",
        order_by=["id"], state_key=state_key,
    )
    first = dict(kw, source_query=query.format("<= 500"))
    second = dict(kw, source_query=query.format("> 500"))
    try:
        assert quickhouse.sync(pg_source, ch_target, **first).rows_read == 500
        ch_client.command(f"ALTER TABLE `{table}` ADD CONSTRAINT stop_here CHECK id <= 250")
        with pytest.raises(RuntimeError, match="stop_here"):
            quickhouse.sync(pg_source, ch_target, **first)
        ch_client.command(f"ALTER TABLE `{table}` DROP CONSTRAINT stop_here")
        assert _latest_state(ch_client, state_key)[1:] == ("200", "500")

        r = quickhouse.sync(pg_source, ch_target, **second)
        assert r.rows_read == 500
        assert ch_client.command(f"SELECT count() FROM `{table}` FINAL WHERE id > 500") == 500
        abandoned = [w for w in r.warnings if w.kind == "abandoned_resume_marker"]
        assert len(abandoned) == 1, r.warnings
        assert "200" in abandoned[0].message
        assert _latest_state(ch_client, state_key)[1:] == ("", "")

        # The same query still resumes its own marker, and says nothing.
        ch_client.command(f"ALTER TABLE `{table}` ADD CONSTRAINT stop_here CHECK id <= 750")
        with pytest.raises(RuntimeError, match="stop_here"):
            quickhouse.sync(pg_source, ch_target, **second)
        ch_client.command(f"ALTER TABLE `{table}` DROP CONSTRAINT stop_here")
        r = quickhouse.sync(pg_source, ch_target, **second)
        assert r.rows_read == 300, "resumes after the two committed chunks, ids 501-700"
        assert "abandoned_resume_marker" not in {w.kind for w in r.warnings}
    finally:
        _drop_ch(ch_client, table)


def _dated_table(pg_conn, table: str, rows: int):
    """`rows` rows created a minute apart, each last written a minute after
    it was created, as in issue #34's reproduction."""
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(
            f"""
            CREATE TABLE "{table}" (
                id          bigint PRIMARY KEY,
                qty         integer NOT NULL,
                create_date timestamp NOT NULL,
                write_date  timestamp NOT NULL
            )
            """
        )
        cur.execute(
            f"INSERT INTO \"{table}\" SELECT g, g, "
            "timestamp '2026-07-01' + g * interval '1 minute', "
            "timestamp '2026-07-01' + (g + 1) * interval '1 minute' "
            f"FROM generate_series(1, {rows}) g"
        )


def test_delete_stale_in_window_is_refused_unless_the_watermark_is_the_window_column(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #34: the delete removes every destination row in the staged
    batch's range of the window column that the batch doesn't hold. An
    incremental read on write_date holds only the rows that changed, so two
    changed rows far apart on create_date deleted the 989 unchanged rows
    between them, and the run reported success. It is a config error now,
    raised before anything is written, and it names the safe set-up."""
    table = unique_name
    _dated_table(pg_conn, table, 1000)
    _drop_ch(ch_client, table)
    try:
        with pytest.raises(RuntimeError, match="watermark='create_date'") as e:
            quickhouse.sync(
                pg_source, ch_target, source_table=table, dest_table=table, mode="incremental",
                watermark="write_date", key=["id"], merge_prune_partition_by="create_date",
                delete_stale_in_window=True,
            )
        assert "lookback_seconds" in str(e.value) and "state_key" in str(e.value)
        assert ch_client.command(f"EXISTS TABLE `{table}`") == 0
    finally:
        _drop_ch(ch_client, table)


def test_delete_stale_in_window_on_the_window_column_deletes_only_the_rows_the_source_deleted(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #34's safe set-up: the watermark is the window column, so the
    read returns every row past `cursor - lookback_seconds` on it, and the
    staged range holds every source row in it. Deleting 2 source rows inside
    the lookback deletes exactly those 2, and the rows before the lookback
    are left alone."""
    table = unique_name
    _dated_table(pg_conn, table, 1000)
    _drop_ch(ch_client, table)
    kw = dict(
        source_table=table, dest_table=table, mode="incremental", watermark="create_date",
        key=["id"], merge_prune_partition_by="create_date", delete_stale_in_window=True,
        # 500 minutes: the second run re-reads ids 501-1000.
        lookback_seconds=500 * 60, state_key=f"{table}:window", create_if_missing=True,
    )
    try:
        first = quickhouse.sync(pg_source, ch_target, **kw)
        assert (first.rows_written, first.rows_deleted) == (1000, 0)

        with pg_conn.cursor() as cur:
            cur.execute(f'DELETE FROM "{table}" WHERE id IN (600, 995)')
        second = quickhouse.sync(pg_source, ch_target, **kw)
        assert (second.rows_read, second.rows_deleted) == (498, 2), second
        assert second.warnings == []
        ids = [r[0] for r in ch_client.query(
            f"SELECT id FROM `{table}` FINAL ORDER BY id"
        ).result_rows]
        assert ids == [i for i in range(1, 1001) if i not in (600, 995)]
    finally:
        _drop_ch(ch_client, table)


def test_a_full_refresh_over_unmerged_versions_is_refused_only_when_it_shrinks(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #38: a ReplacingMergeTree keeps an updated row's old version
    until a merge removes it, so its plain count() can sit above the rows it
    holds. The shrink guard compared that count with the rows staged, and
    refused a refresh with every one of the source's rows. It counts both
    sides with FINAL now, so that refresh goes through, and one that does
    shrink the table is still refused."""
    table = unique_name
    _seed_table(pg_conn, table, 10)
    _drop_ch(ch_client, table)
    incremental = dict(
        source_table=table, dest_table=table, mode="incremental", watermark="write_date",
        key=["id"], create_if_missing=True,
    )
    full = dict(source_table=table, dest_table=table, mode="full", key=["id"])

    def update_with_merges_stopped(ids):
        # Stopping merges only makes the timing deterministic: a refresh
        # that runs before ClickHouse merges the parts sees the same.
        ch_client.command(f"SYSTEM STOP MERGES `{table}`")
        with pg_conn.cursor() as cur:
            cur.execute(
                f'UPDATE "{table}" SET qty = qty + 1, write_date = now() WHERE id IN {ids}'
            )
        assert quickhouse.sync(pg_source, ch_target, **incremental).rows_written == 2
        assert ch_client.command(f"SELECT count() FROM `{table}`") == 12
        assert ch_client.command(f"SELECT count() FROM `{table}` FINAL") == 10

    try:
        assert quickhouse.sync(pg_source, ch_target, **incremental).rows_written == 10
        update_with_merges_stopped((1, 2))
        r = quickhouse.sync(pg_source, ch_target, **full)
        assert r.rows_written == 10
        assert "full_refresh_shrink" not in {w.kind for w in r.warnings}
        assert ch_client.command(f"SELECT count() FROM `{table}` FINAL") == 10

        # The swapped-in table merges again; stop it, and lose 3 source rows.
        update_with_merges_stopped((3, 4))
        with pg_conn.cursor() as cur:
            cur.execute(f'DELETE FROM "{table}" WHERE id IN (8, 9, 10)')
        with pytest.raises(
            RuntimeError,
            match=r"REPLACE 10 row\(s\) with only 7 row\(s\) \(both counted with FINAL",
        ):
            quickhouse.sync(pg_source, ch_target, **full)
        assert ch_client.command(f"SELECT count() FROM `{table}` FINAL") == 10
    finally:
        _drop_ch(ch_client, table)


def test_read_idle_timeout_secs_times_the_wait_for_the_first_row(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #41: PostgreSQL starts a COPY only once the statement's first
    rows are ready, and that wait wasn't timed. A query that produced nothing
    for 6 seconds finished despite read_idle_timeout_secs=2, with read_secs
    0.0. The wait is source time now: it trips the timer, and a read that
    outlasts it counts it in read_secs."""
    table = unique_name
    _seed_table(pg_conn, table, 100)
    _drop_ch(ch_client, table)
    stalled = 'SELECT o.* FROM "{}" o CROSS JOIN (SELECT pg_sleep({})) s'
    kw = dict(dest_table=table, mode="full", key=["id"], create_if_missing=True)
    try:
        started = time.monotonic()
        with pytest.raises(RuntimeError, match="read_idle_timeout_secs"):
            quickhouse.sync(
                pg_source, ch_target, source_query=stalled.format(table, 6),
                read_idle_timeout_secs=1, **kw,
            )
        assert time.monotonic() - started < 5, "it waited out the stall"

        r = quickhouse.sync(
            pg_source, ch_target, source_query=stalled.format(table, 2),
            read_idle_timeout_secs=10, **kw,
        )
        assert r.rows_written == 100
        assert r.read_secs >= 1.5, r.read_secs
    finally:
        _drop_ch(ch_client, table)


def _ch_columns(ch_client, table):
    return [
        r[0]
        for r in ch_client.query(
            "SELECT name FROM system.columns WHERE database = currentDatabase() "
            f"AND table = '{table}' ORDER BY position"
        ).result_rows
    ]


def test_a_source_column_the_destination_lacks_is_reported_before_writing(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #35: with evolve_schema=False a ClickHouse destination leaves a
    source column it lacks out of every row written, and the run said
    nothing. Turning evolve_schema on afterwards added the column but left it
    NULL on the rows synced in between, which the cursor had passed. The run
    now reports each such column, by its source name, before writing, and
    fail_on_warnings stops it with the destination untouched."""
    table = unique_name
    _seed_table(pg_conn, table, 3)
    _drop_ch(ch_client, table)
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="write_date",
        key=["id"], create_if_missing=True, state_key=f"{table}:dropped",
    )
    row = f"SELECT name FROM `{table}` FINAL WHERE id = 1"
    try:
        first = quickhouse.sync(pg_source, ch_target, **kw)
        assert first.rows_written == 3
        assert "dropped_source_column" not in {w.kind for w in first.warnings}
        with pg_conn.cursor() as cur:
            cur.execute(f'ALTER TABLE "{table}" ADD COLUMN channel text')
            cur.execute(
                f"UPDATE \"{table}\" SET channel = 'app', name = 'changed', "
                "write_date = '2024-02-01' WHERE id = 1"
            )
        fatal = {"dropped_source_column"}

        with pytest.raises(RuntimeError, match="fail_on_warnings: dropped_source_column") as err:
            quickhouse.sync(pg_source, ch_target, fail_on_warnings=fatal, **kw)
        assert "on column 'channel'" in str(err.value)
        assert "Nothing was written" in str(err.value)
        assert ch_client.query(row).result_rows == [("row-1",)]
        with pytest.raises(RuntimeError, match="Nothing was written"):
            quickhouse.sync(pg_source, ch_target, fail_on_warnings=fatal, **dict(kw, mode="full"))
        # A renamed column goes by the source name, which exclude= takes.
        with pytest.raises(RuntimeError, match=r"'channel' \(renamed 'chan'\)"):
            quickhouse.sync(
                pg_source, ch_target, fail_on_warnings=fatal, rename={"channel": "chan"}, **kw
            )
        assert ch_client.query(row).result_rows == [("row-1",)]

        # Without it the run goes ahead, and says what it left out.
        r = quickhouse.sync(pg_source, ch_target, **kw)
        assert r.rows_written == 1
        dropped = [w for w in r.warnings if w.kind == "dropped_source_column"]
        assert [(w.column, w.count) for w in dropped] == [("channel", 0)], r.warnings
        assert "evolve_schema=True" in dropped[0].message
        assert "channel" not in _ch_columns(ch_client, table)
        assert ch_client.query(row).result_rows == [("changed",)]

        # evolve_schema adds the column, so nothing is left out and nothing is
        # reported; the row the run above wrote stays NULL there.
        with pg_conn.cursor() as cur:
            cur.execute(
                f"UPDATE \"{table}\" SET channel = 'web', write_date = '2024-03-01' WHERE id = 2"
            )
        r = quickhouse.sync(pg_source, ch_target, evolve_schema=True, **kw)
        assert r.rows_written == 1
        assert "dropped_source_column" not in {w.kind for w in r.warnings}
        assert ch_client.query(
            f"SELECT id, channel FROM `{table}` FINAL WHERE id <= 2 ORDER BY id"
        ).result_rows == [(1, None), (2, "web")]
    finally:
        _drop_ch(ch_client, table)


def test_a_recreated_destination_starts_over_instead_of_reading_past_its_old_cursor(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #36: the cursor lives in _quickhouse_state, so dropping the
    destination (the usual way to change an engine or order_by, which only
    apply when a table is created) left it behind, and the run that created
    the table again read only the rows past it: 1,000 rows came back as 1.
    That run now starts over as a first run does, says so, and clears the old
    cursor; fail_on_warnings refuses it before anything is created."""
    table = unique_name
    _seed_table(pg_conn, table, 1000)
    _drop_ch(ch_client, table)
    state_key = f"{table}:recreated"
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="write_date",
        key=["id"], create_if_missing=True, state_key=state_key,
    )
    count = f"SELECT count() FROM `{table}` FINAL"
    try:
        first = quickhouse.sync(pg_source, ch_target, **kw)
        assert first.rows_written == 1000
        assert "recreated_destination" not in {w.kind for w in first.warnings}
        # Into the table it made, the cursor holds: nothing new, nothing said.
        again = quickhouse.sync(pg_source, ch_target, **kw)
        assert again.rows_written == 0
        assert "recreated_destination" not in {w.kind for w in again.warnings}

        _drop_ch(ch_client, table)
        with pg_conn.cursor() as cur:
            cur.execute(
                f"UPDATE \"{table}\" SET qty = qty + 1, write_date = '2024-02-01' WHERE id = 7"
            )
        with pytest.raises(
            RuntimeError, match="fail_on_warnings: recreated_destination"
        ) as err:
            quickhouse.sync(
                pg_source, ch_target, fail_on_warnings={"recreated_destination"}, **kw
            )
        assert "Nothing was written" in str(err.value)
        assert ch_client.command(f"EXISTS TABLE `{table}`") == 0

        r = quickhouse.sync(pg_source, ch_target, **kw)
        assert r.rows_written == 1000
        assert ch_client.command(count) == 1000
        recreated = [w for w in r.warnings if w.kind == "recreated_destination"]
        assert len(recreated) == 1, r.warnings
        assert recreated[0].sample == first.new_watermark
        assert f"state_key '{state_key}'" in recreated[0].message
        assert first.new_watermark in recreated[0].message
        assert r.new_watermark.startswith("2024-02-01")

        # The new table's cursor is the one that counts from here on.
        r = quickhouse.sync(pg_source, ch_target, **kw)
        assert r.rows_written == 0
        assert "recreated_destination" not in {w.kind for w in r.warnings}
    finally:
        _drop_ch(ch_client, table)


def test_a_recreated_destination_does_not_resume_the_old_tables_chunked_read(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #36, chunked: a chunk_rows read cut short leaves a resume marker.
    A rerun into a destination dropped since then resumed past it, so the new
    table got only the rows after the marker. It reads them all now."""
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, v int, write_date timestamp)')
    _drop_ch(ch_client, table)
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="write_date",
        key=["id"], create_if_missing=True, engine="ReplacingMergeTree", order_by=["id"],
        chunk_rows=50, state_key=f"{table}:chunked",
    )
    try:
        assert quickhouse.sync(pg_source, ch_target, **kw).rows_written == 0
        with pg_conn.cursor() as cur:
            cur.execute(
                f"INSERT INTO \"{table}\" SELECT g, 0, timestamp '2024-01-01' "
                "FROM generate_series(1, 200) g"
            )
        ch_client.command(f"ALTER TABLE `{table}` ADD CONSTRAINT stop_here CHECK id <= 100")
        with pytest.raises(RuntimeError, match="stop_here"):
            quickhouse.sync(pg_source, ch_target, **kw)
        _drop_ch(ch_client, table)

        r = quickhouse.sync(pg_source, ch_target, **kw)
        assert r.rows_read == 200
        assert ch_client.command(f"SELECT count() FROM `{table}` FINAL") == 200
        recreated = [w for w in r.warnings if w.kind == "recreated_destination"]
        assert len(recreated) == 1, r.warnings
        assert recreated[0].sample == "100"
        assert "stopped past id 100" in recreated[0].message
    finally:
        _drop_ch(ch_client, table)


def test_an_incremental_run_into_a_table_that_keeps_duplicates_is_reported_before_writing(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #37: an incremental run with a key creates a ReplacingMergeTree,
    but into an existing table whose engine keeps every row, such as the
    MergeTree a full refresh makes, it appended: the first run, with no
    cursor yet, doubled the table, and each later one added another copy of
    every changed row, silently. The run now names the engine before
    writing. engine= naming such an engine says the copies are wanted."""
    table = unique_name
    _seed_table(pg_conn, table, 10)
    _drop_ch(ch_client, table)
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="write_date",
        key=["id"], create_if_missing=True, state_key=f"{table}:dups",
    )
    engine = (
        "SELECT engine FROM system.tables WHERE database = currentDatabase() "
        f"AND name = '{table}'"
    )

    def kinds(r):
        return {w.kind for w in r.warnings}

    try:
        full = quickhouse.sync(
            pg_source, ch_target, dest_table=table, source_table=table, mode="full",
            key=["id"], create_if_missing=True,
        )
        assert full.rows_written == 10
        assert ch_client.command(engine) == "MergeTree"
        with pg_conn.cursor() as cur:
            cur.execute(f"UPDATE \"{table}\" SET qty = qty + 1, write_date = '2024-02-01' WHERE id = 3")

        fatal = {"non_replacing_incremental_target"}
        with pytest.raises(
            RuntimeError, match="fail_on_warnings: non_replacing_incremental_target"
        ) as err:
            quickhouse.sync(pg_source, ch_target, fail_on_warnings=fatal, **kw)
        assert "Nothing was written" in str(err.value)
        assert ch_client.command(f"SELECT count() FROM `{table}`") == 10

        r = quickhouse.sync(pg_source, ch_target, **kw)
        assert r.rows_written == 10, "no cursor yet, so the whole table again"
        warned = [w for w in r.warnings if w.kind == "non_replacing_incremental_target"]
        assert len(warned) == 1, r.warnings
        assert warned[0].sample == "MergeTree"
        assert "is a MergeTree" in warned[0].message
        with pg_conn.cursor() as cur:
            cur.execute(f"UPDATE \"{table}\" SET qty = qty + 1, write_date = '2024-03-01' WHERE id = 4")
        r = quickhouse.sync(pg_source, ch_target, **kw)
        assert r.rows_written == 1
        assert "non_replacing_incremental_target" in kinds(r)
        ch_client.command(f"OPTIMIZE TABLE `{table}` FINAL")
        assert ch_client.query(
            f"SELECT count(), uniqExact(id) FROM `{table}`"
        ).result_rows == [(21, 10)]

        # engine= naming an engine that keeps copies is the caller's choice.
        r = quickhouse.sync(pg_source, ch_target, engine="MergeTree", **kw)
        assert "non_replacing_incremental_target" not in kinds(r)

        # The fix the message gives: drop the table, and the next run creates
        # a ReplacingMergeTree and reads the source from the start (#36).
        _drop_ch(ch_client, table)
        r = quickhouse.sync(pg_source, ch_target, **kw)
        assert r.rows_written == 10
        assert ch_client.command(engine) == "ReplacingMergeTree"
        assert "non_replacing_incremental_target" not in kinds(r)
        assert "recreated_destination" in kinds(r)
        with pg_conn.cursor() as cur:
            cur.execute(f"UPDATE \"{table}\" SET qty = qty + 1, write_date = '2024-04-01' WHERE id = 5")
        r = quickhouse.sync(pg_source, ch_target, **kw)
        assert r.rows_written == 1
        assert "non_replacing_incremental_target" not in kinds(r)
        assert ch_client.command(f"SELECT count() FROM `{table}` FINAL") == 10
    finally:
        _drop_ch(ch_client, table)


def _null_key_table(pg_conn, table):
    """Keyed on a nullable `code`, NULL on ids 2 and 4. Id 4 holds the newest
    write_date."""
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(f'CREATE TABLE "{table}" (id bigint, code text, write_date timestamp NOT NULL)')
        cur.execute(
            f"INSERT INTO \"{table}\" VALUES "
            "(1, 'A', '2024-01-01'), (2, NULL, '2024-01-02'), (3, 'C', '2024-01-03'), "
            "(4, NULL, '2024-01-09'), (5, 'E', '2024-01-05')"
        )


def _null_keys(result):
    return [(w.column, w.count) for w in result.warnings if w.kind == "null_key"]


def test_a_null_key_from_postgres_is_left_out_with_a_null_key_warning(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #49: a NULL in a nullable key column failed the write partway with
    Arrow's "Column 'code' is declared as non-nullable but contains null
    values", which named neither `key` nor a fix. The row is left out now, and
    null_key names the column and counts it. The cursor moves past such a row
    like past any other row the run read, whether it is the MAX or comes from
    the rows read."""
    table = unique_name
    _null_key_table(pg_conn, table)
    _drop_ch(ch_client, table)
    try:
        full = quickhouse.sync(
            pg_source, ch_target, dest_table=table, source_table=table, mode="full", key=["code"]
        )
        assert (full.rows_read, full.rows_written) == (5, 3)
        assert _null_keys(full) == [("code", 2)]
        assert "left out" in [w for w in full.warnings if w.kind == "null_key"][0].message
        rows = sorted(ch_client.query(f"SELECT code FROM `{table}`").result_rows)
        assert rows == [("A",), ("C",), ("E",)]

        kw = dict(
            dest_table=table, source_table=table, mode="incremental", watermark="write_date",
            key=["code"], create_if_missing=True, state_key=table,
        )
        for extra in ({}, {"probe_max_cost": 1.0, "lookback_seconds": 60}):
            _drop_ch(ch_client, table)
            r = quickhouse.sync(pg_source, ch_target, **kw, **extra)
            assert (r.rows_read, r.rows_written) == (5, 3), extra
            assert _null_keys(r) == [("code", 2)], extra
            assert r.new_watermark.startswith("2024-01-09"), (extra, r.new_watermark)
    finally:
        _drop_ch(ch_client, table)


def test_fail_on_null_key_stops_a_postgres_run_before_it_commits(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #49: null_key is counted while reading, so fail_on_warnings checks
    it where each run commits. A full refresh stops before its swap, and the
    destination keeps its rows. An incremental run into a ReplacingMergeTree
    stops before its cursor is saved, so the next run reads the rows again."""
    table, inc = unique_name, f"{unique_name}_inc"
    _null_key_table(pg_conn, table)
    _drop_ch(ch_client, table)
    _drop_ch(ch_client, inc)
    fatal = {"null_key"}
    try:
        full = dict(dest_table=table, source_table=table, mode="full", key=["code"])
        quickhouse.sync(pg_source, ch_target, **full)
        with pg_conn.cursor() as cur:
            cur.execute(f"INSERT INTO \"{table}\" VALUES (6, 'F', '2024-01-06')")
        with pytest.raises(RuntimeError, match="fail_on_warnings: null_key on column 'code'") as err:
            quickhouse.sync(pg_source, ch_target, fail_on_warnings=fatal, **full)
        assert "(count 2)" in str(err.value), err.value
        assert "untouched" in str(err.value), err.value
        assert ch_client.command(f"SELECT count() FROM `{table}`") == 3

        kw = dict(
            dest_table=inc, source_table=table, mode="incremental", watermark="write_date",
            key=["code"], create_if_missing=True, state_key=inc,
        )
        with pytest.raises(RuntimeError, match="fail_on_warnings: null_key") as err:
            quickhouse.sync(pg_source, ch_target, fail_on_warnings=fatal, **kw)
        assert "the cursor was not saved" in str(err.value), err.value
        assert ch_client.command(
            f"SELECT count() FROM _quickhouse_state WHERE source_table = '{inc}'"
        ) == 0
        r = quickhouse.sync(pg_source, ch_target, **kw)
        assert (r.rows_read, r.rows_written) == (6, 4)

        # Staged (validate= stages a ClickHouse incremental run): it stops
        # before the insert-select from staging, and the gate never runs.
        gated = []
        staged = dict(kw, dest_table=f"{inc}_stg", state_key=f"{inc}_stg")
        with pytest.raises(RuntimeError, match="fail_on_warnings: null_key") as err:
            quickhouse.sync(
                pg_source, ch_target, fail_on_warnings=fatal, validate=gated.append, **staged
            )
        assert "Nothing was merged in" in str(err.value), err.value
        assert gated == []
        assert ch_client.command(f"SELECT count() FROM `{inc}_stg`") == 0
    finally:
        _drop_ch(ch_client, table)
        _drop_ch(ch_client, inc)
        _drop_ch(ch_client, f"{inc}_stg")


def test_a_chunked_read_leaves_null_keys_out_and_keeps_going(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #49: a chunk_rows read takes its keyset cursor from every row it
    read, so a chunk whose rows are all left out for a NULL key still moves
    the cursor on, and the rows around it all land."""
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(
            f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, code text, write_date timestamp NOT NULL)'
        )
        cur.execute(
            f"INSERT INTO \"{table}\" SELECT g, "
            "CASE WHEN g IN (3, 4, 7) THEN NULL ELSE 'c' || g END, "
            "timestamp '2024-01-01' + g * interval '1 hour' FROM generate_series(1, 9) g"
        )
    _drop_ch(ch_client, table)
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="write_date",
        key=["id", "code"], create_if_missing=True, chunk_rows=2, state_key=table,
    )
    try:
        r = quickhouse.sync(pg_source, ch_target, **kw)
        assert (r.rows_read, r.rows_written) == (9, 6)
        assert _null_keys(r) == [("code", 3)]
        ids = [i for (i,) in ch_client.query(f"SELECT id FROM `{table}` ORDER BY id").result_rows]
        assert ids == [1, 2, 5, 6, 8, 9]
        assert _latest_state(ch_client, table) == ("2024-01-01 09:00:00", "", "")
    finally:
        _drop_ch(ch_client, table)


def _null_grp_table(pg_conn, table):
    """Keyed on `id`. `grp` is NULL on ids 2 and 4, and `ts`, `amt`, `flag` and
    `u` on some rows too. write_date grows with id."""
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(
            f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, grp text, ts timestamp, '
            "amt numeric(10, 2), flag boolean, u uuid, write_date timestamp NOT NULL)"
        )
        cur.execute(
            f"INSERT INTO \"{table}\" VALUES "
            "(1, 'a', '2024-05-01 10:00', 1.50, true, "
            "'11111111-1111-1111-1111-111111111111', '2024-01-01'), "
            "(2, NULL, NULL, NULL, NULL, NULL, '2024-01-02'), "
            "(3, 'c', '2024-05-03 10:00', 3.25, false, "
            "'33333333-3333-3333-3333-333333333333', '2024-01-03'), "
            "(4, NULL, '2024-05-04 10:00', 4.00, true, NULL, '2024-01-04'), "
            "(5, 'e', NULL, NULL, false, '55555555-5555-5555-5555-555555555555', '2024-01-05')"
        )


def _defaulted(result):
    return sorted((w.column, w.count) for w in result.warnings if w.kind == "null_defaulted")


@pytest.mark.parametrize("option", [{"order_by": ["grp", "id"]}, {"not_null": ["grp"]}])
def test_a_null_in_a_not_null_column_from_postgres_lands_as_the_default(
    pg_conn, ch_client, pg_source, ch_target, unique_name, option
):
    """Issue #53: a NULL in a column the plan makes NOT NULL other than the key
    (an order_by or not_null column) failed the write partway
    with Arrow's "Column 'grp' is declared as non-nullable but contains null
    values". The row lands now, with the type's default there, and
    null_defaulted names the column, counts the rows and says why."""
    table = unique_name
    _null_grp_table(pg_conn, table)
    _drop_ch(ch_client, table)
    try:
        r = quickhouse.sync(
            pg_source, ch_target, dest_table=table, source_table=table, mode="full",
            key=["id"], **option,
        )
        assert (r.rows_read, r.rows_written) == (5, 5)
        assert _defaulted(r) == [("grp", 2)]
        (w,) = [w for w in r.warnings if w.kind == "null_defaulted"]
        assert f"{next(iter(option))} names it" in w.message, w.message
        assert "''" in w.message, w.message
        assert _ch_type(ch_client, table, "grp") == "String"
        rows = ch_client.query(f"SELECT id, grp FROM `{table}` ORDER BY id").result_rows
        assert rows == [(1, "a"), (2, ""), (3, "c"), (4, ""), (5, "e")]
    finally:
        _drop_ch(ch_client, table)


def test_each_not_null_column_takes_its_own_types_default(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #53: the default is the column type's own: '' for text, 0 for a
    decimal, false for a boolean, 1970-01-01 for a timestamp, and the zero
    UUID for a uuid, which ClickHouse can't read from ''. One warning per
    column, counting its rows."""
    table = unique_name
    _null_grp_table(pg_conn, table)
    _drop_ch(ch_client, table)
    try:
        r = quickhouse.sync(
            pg_source, ch_target, dest_table=table, source_table=table, mode="full",
            key=["id"], not_null=["grp", "ts", "amt", "flag", "u"],
        )
        assert (r.rows_read, r.rows_written) == (5, 5)
        assert _defaulted(r) == [("amt", 2), ("flag", 1), ("grp", 2), ("ts", 2), ("u", 2)]
        assert _ch_type(ch_client, table, "u") == "UUID"
        rows = ch_client.query(
            f"SELECT grp, ts, toString(amt), flag, toString(u) FROM `{table}` WHERE id = 2"
        ).result_rows
        assert rows == [
            ("", datetime(1970, 1, 1), "0", False, "00000000-0000-0000-0000-000000000000")
        ]
    finally:
        _drop_ch(ch_client, table)


@pytest.mark.parametrize(
    "extra",
    [
        {},
        {"chunk_rows": 2},
        {"windowed": True, "read_window_rows": 2},
        {"probe_max_cost": 1.0, "lookback_seconds": 60},
        {"validate": "staged"},
    ],
    ids=["direct", "chunked", "windowed", "stream-cursor", "staged"],
)
def test_an_incremental_run_stores_the_default_and_counts_it_once(
    pg_conn, ch_client, pg_source, ch_target, unique_name, extra
):
    """Issue #53 on every incremental read shape: each chunk, window and
    partition counts its own rows, and the run reports one null_defaulted per
    column with the total."""
    table = unique_name
    _null_grp_table(pg_conn, table)
    _drop_ch(ch_client, table)
    gated = []
    if extra.get("validate") == "staged":
        extra = dict(extra, validate=gated.append)
    try:
        r = quickhouse.sync(
            pg_source, ch_target, dest_table=table, source_table=table, mode="incremental",
            watermark="write_date", key=["id"], order_by=["grp", "id"], create_if_missing=True,
            state_key=table, **extra,
        )
        assert (r.rows_read, r.rows_written) == (5, 5)
        assert _defaulted(r) == [("grp", 2)]
        assert r.new_watermark.startswith("2024-01-05"), r.new_watermark
        rows = ch_client.query(f"SELECT id, grp FROM `{table}` FINAL ORDER BY id").result_rows
        assert rows == [(1, "a"), (2, ""), (3, "c"), (4, ""), (5, "e")]
        if "validate" in extra:
            assert len(gated) == 1
    finally:
        _drop_ch(ch_client, table)


def test_a_null_key_in_an_order_by_column_is_left_out_not_defaulted(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #53 leaves #49's rule alone: a key column in order_by too is
    still a key, so its NULL rows are left out and counted once, in
    null_key."""
    table = unique_name
    _null_key_table(pg_conn, table)
    _drop_ch(ch_client, table)
    try:
        r = quickhouse.sync(
            pg_source, ch_target, dest_table=table, source_table=table, mode="full",
            key=["code"], order_by=["code", "id"], not_null=["code"],
        )
        assert (r.rows_read, r.rows_written) == (5, 3)
        assert _null_keys(r) == [("code", 2)]
        assert _defaulted(r) == []
    finally:
        _drop_ch(ch_client, table)


def test_fail_on_null_defaulted_stops_a_full_refresh_before_its_swap(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #53: null_defaulted is counted while reading, as null_key is, so
    fail_on_warnings stops a full refresh at its swap, and the destination
    keeps its rows."""
    table = unique_name
    _null_grp_table(pg_conn, table)
    with pg_conn.cursor() as cur:
        cur.execute(f"UPDATE \"{table}\" SET grp = 'x' || id")
    _drop_ch(ch_client, table)
    kw = dict(dest_table=table, source_table=table, mode="full", key=["id"], order_by=["grp", "id"])
    try:
        quickhouse.sync(pg_source, ch_target, **kw)
        with pg_conn.cursor() as cur:
            cur.execute(f"UPDATE \"{table}\" SET grp = NULL WHERE id = 3")
        with pytest.raises(
            RuntimeError, match="fail_on_warnings: null_defaulted on column 'grp'"
        ) as err:
            quickhouse.sync(pg_source, ch_target, fail_on_warnings={"null_defaulted"}, **kw)
        assert "(count 1)" in str(err.value), err.value
        assert "untouched" in str(err.value), err.value
        rows = ch_client.query(f"SELECT id, grp FROM `{table}` ORDER BY id").result_rows
        assert rows == [(1, "x1"), (2, "x2"), (3, "x3"), (4, "x4"), (5, "x5")]
    finally:
        _drop_ch(ch_client, table)


def test_a_fail_on_warnings_error_leaves_out_a_count_of_0(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #50: a warning about the destination counts no rows, so its
    count is 0, and the fail_on_warnings error read "(count 0) stopped the
    run". A count of 0 is left out now."""
    table = unique_name
    _seed_table(pg_conn, table, 3)
    _drop_ch(ch_client, table)
    try:
        quickhouse.sync(
            pg_source, ch_target, dest_table=table, source_table=table, mode="full",
            key=["id"], create_if_missing=True,
        )
        fatal = "non_replacing_incremental_target"
        with pytest.raises(RuntimeError, match=f"fail_on_warnings: {fatal} stopped the run"):
            quickhouse.sync(
                pg_source, ch_target, dest_table=table, source_table=table, mode="incremental",
                watermark="write_date", key=["id"], state_key=f"{table}:count",
                fail_on_warnings={fatal},
            )
    finally:
        _drop_ch(ch_client, table)


def _ch_type(ch_client, table, column):
    # query(), not command(): command() returns TSV, which escapes a quote.
    return ch_client.query(
        "SELECT type FROM system.columns WHERE database = currentDatabase() "
        f"AND table = '{table}' AND name = '{column}'"
    ).result_rows[0][0]


def _ignored_overrides(r):
    return [w for w in r.warnings if w.kind == "ignored_type_override"]


def test_a_type_override_an_existing_column_ignores_is_reported_before_writing(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #50: type_overrides applies only when quickhouse creates the
    table, so an override naming a column the existing destination types
    differently did nothing, and the run said nothing. It now names the
    column, its type and the override before writing, unless the two are the
    same type however they are spelled."""
    table = unique_name
    _seed_table(pg_conn, table, 3)
    _drop_ch(ch_client, table)
    kw = dict(dest_table=table, source_table=table, mode="full", key=["id"], create_if_missing=True)
    try:
        # Overrides that create the table apply: nothing to report.
        first = quickhouse.sync(
            pg_source, ch_target,
            type_overrides={"amount": "Decimal(12,2)", "write_date": "TIMESTAMP"}, **kw,
        )
        assert _ignored_overrides(first) == [], first.warnings
        assert _ch_type(ch_client, table, "amount") == "Nullable(Decimal(12, 2))"
        assert _ch_type(ch_client, table, "write_date") == "Nullable(DateTime64(6, 'UTC'))"

        # The type a column has, spelled another way, is no news.
        for same in (
            {"amount": "Decimal(12, 2)"},
            {"amount": "Nullable(Decimal(12, 2))"},
            {"amount": "numeric(12,2)"},
            {"write_date": "DateTime64(6,'UTC')"},
            {"write_date": "TIMESTAMP"},
            {"id": "BIGINT"},
        ):
            r = quickhouse.sync(pg_source, ch_target, type_overrides=same, **kw)
            assert _ignored_overrides(r) == [], (same, r.warnings)

        # Another type is reported before anything is written.
        changed = {"amount": "Decimal(18, 4)", "qty": "Int64"}
        with pytest.raises(RuntimeError, match="fail_on_warnings: ignored_type_override") as err:
            quickhouse.sync(
                pg_source, ch_target, type_overrides=changed,
                fail_on_warnings={"ignored_type_override"}, **kw,
            )
        assert "Nothing was written" in str(err.value)
        # A warning about the destination counts no rows, and says no count.
        assert "(count" not in str(err.value), str(err.value)

        r = quickhouse.sync(pg_source, ch_target, type_overrides=changed, **kw)
        assert r.rows_written == 3
        got = sorted((w.column, w.sample, w.count) for w in _ignored_overrides(r))
        assert got == [
            ("amount", "Nullable(Decimal(12, 2))", 0),
            ("qty", "Nullable(Int32)", 0),
        ], r.warnings
        msg = next(w.message for w in _ignored_overrides(r) if w.column == "amount")
        assert "'Decimal(18, 4)'" in msg and "'Nullable(Decimal(12, 2))'" in msg, msg
        assert _ch_type(ch_client, table, "amount") == "Nullable(Decimal(12, 2))"
        assert _ch_type(ch_client, table, "qty") == "Nullable(Int32)"
    finally:
        _drop_ch(ch_client, table)


def test_a_numeric_as_decimal_an_existing_column_ignores_is_reported(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #52: numeric_as_decimal applies only when quickhouse creates the
    column, so on a table that already held an unconstrained numeric as
    Float64 it did nothing, and the run said nothing. It now raises
    ignored_type_override for that column, but only when the caller passes
    the setting, and not once an override pins the column's own type."""
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(f'CREATE TABLE "{table}" (id bigint PRIMARY KEY, amount numeric, qty int)')
        cur.execute(f'INSERT INTO "{table}" VALUES (1, 1.5, 1), (2, 2.25, 2)')
    _drop_ch(ch_client, table)
    kw = dict(dest_table=table, source_table=table, mode="full", key=["id"])
    try:
        first = quickhouse.sync(pg_source, ch_target, **kw)
        assert _ignored_overrides(first) == [], first.warnings
        assert _ch_type(ch_client, table, "amount") == "Nullable(Float64)"

        r = quickhouse.sync(pg_source, ch_target, numeric_as_decimal="Decimal(38, 9)", **kw)
        assert r.rows_written == 2
        (w,) = _ignored_overrides(r)
        assert (w.column, w.sample, w.count) == ("amount", "Nullable(Float64)", 0)
        assert w.message.startswith(
            "numeric_as_decimal asks for column 'amount' to be 'Decimal(38, 9)'"
        ), w.message
        assert "type_overrides={'amount': 'Float64'}" in w.message, w.message
        assert _ch_type(ch_client, table, "amount") == "Nullable(Float64)"

        # Pinning the column's own type, as the message suggests, is quiet.
        r = quickhouse.sync(
            pg_source, ch_target, numeric_as_decimal="Decimal(38, 9)",
            type_overrides={"amount": "Float64"}, **kw,
        )
        assert _ignored_overrides(r) == [], r.warnings

        # A table numeric_as_decimal created has the type it asks for.
        _drop_ch(ch_client, table)
        for _ in range(2):
            r = quickhouse.sync(pg_source, ch_target, numeric_as_decimal="Decimal(38, 9)", **kw)
            assert _ignored_overrides(r) == [], r.warnings
        assert _ch_type(ch_client, table, "amount") == "Nullable(Decimal(38, 9))"
    finally:
        _drop_ch(ch_client, table)
        with pg_conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{table}"')


def test_a_type_override_an_existing_column_ignores_is_reported_for_a_frame(
    ch_client, ch_target, unique_name
):
    """Issue #50, from a DataFrame: the same check runs on the frame path, and
    an override keyed by the source name of a renamed column counts too."""
    pd = pytest.importorskip("pandas")
    table = unique_name
    _drop_ch(ch_client, table)
    frame = pd.DataFrame({"id": [1, 2], "amount": [1.5, 2.5]})
    kw = dict(dest_table=table, mode="incremental", key=["id"], rename={"amount": "amt"})
    try:
        first = quickhouse.from_pandas(frame, ch_target, **kw)
        assert _ignored_overrides(first) == [], first.warnings
        assert _ch_type(ch_client, table, "amt") == "Nullable(Float64)"
        r = quickhouse.from_pandas(
            frame, ch_target, type_overrides={"amount": "Decimal(12, 2)"}, **kw
        )
        assert r.rows_written == 2
        (w,) = _ignored_overrides(r)
        assert (w.column, w.sample, w.count) == ("amount", "Nullable(Float64)", 0)
        assert "'amt'" in w.message, w.message
        assert _ch_type(ch_client, table, "amt") == "Nullable(Float64)"
        r = quickhouse.from_pandas(frame, ch_target, type_overrides={"amt": "Float64"}, **kw)
        assert _ignored_overrides(r) == [], r.warnings
    finally:
        _drop_ch(ch_client, table)


def test_a_non_replacing_target_says_the_whole_source_only_when_the_run_reads_it(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #50: non_replacing_incremental_target said a first run with no
    cursor writes the whole source, even with skip_to_max=True, whose first
    run wrote nothing. The clause is there only when the run reads from the
    start: no saved cursor, no seed_watermark, no skip_to_max."""
    table = unique_name
    _seed_table(pg_conn, table, 10)
    _drop_ch(ch_client, table)
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="write_date",
        key=["id"],
    )
    whole = "the whole source"

    def warned(r):
        (w,) = [w for w in r.warnings if w.kind == "non_replacing_incremental_target"]
        assert w.count == 0
        return w.message

    try:
        quickhouse.sync(
            pg_source, ch_target, dest_table=table, source_table=table, mode="full",
            key=["id"], create_if_missing=True,
        )
        r = quickhouse.sync(pg_source, ch_target, skip_to_max=True, state_key=f"{table}:max", **kw)
        assert r.rows_written == 0
        assert whole not in warned(r)
        r = quickhouse.sync(
            pg_source, ch_target, seed_watermark="2024-01-01 00:00:00",
            state_key=f"{table}:seed", **kw,
        )
        assert r.rows_written == 0
        assert whole not in warned(r)

        start = dict(kw, state_key=f"{table}:start")
        fatal = {"non_replacing_incremental_target"}
        with pytest.raises(
            RuntimeError, match="fail_on_warnings: non_replacing_incremental_target"
        ) as err:
            quickhouse.sync(pg_source, ch_target, fail_on_warnings=fatal, **start)
        assert whole in str(err.value)
        assert "(count" not in str(err.value), str(err.value)
        r = quickhouse.sync(pg_source, ch_target, **start)
        assert r.rows_written == 10
        assert whole in warned(r)
        # With its cursor saved, the next run reads only past it.
        r = quickhouse.sync(pg_source, ch_target, **start)
        assert r.rows_written == 0
        assert whole not in warned(r)
    finally:
        _drop_ch(ch_client, table)


def _pg_latest_cursor(ch_client, table):
    return ch_client.command(
        "SELECT last_watermark FROM _quickhouse_state FINAL "
        f"WHERE dest_table = '{table}' ORDER BY run_ts DESC LIMIT 1"
    )


def _sequence_table(pg_conn, table, rows, id_type):
    """A table whose ids come from a sequence (``bigserial``, or an identity
    column), dropped and created anew."""
    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(f'CREATE TABLE "{table}" (id {id_type} PRIMARY KEY, name text)')
        if rows:
            cur.execute(
                f"INSERT INTO \"{table}\" (name) SELECT 'row-' || g FROM generate_series(1, {rows}) g"
            )


_ID_TYPES = ["bigserial", "bigint GENERATED ALWAYS AS IDENTITY"]


@pytest.mark.parametrize("id_type", _ID_TYPES, ids=["serial", "identity"])
@pytest.mark.parametrize("probe_max_cost", [0.0, 1e-9], ids=["probed", "probe-priced-out"])
def test_a_recreated_table_whose_ids_restart_fails_the_run(
    pg_conn, ch_client, pg_source, ch_target, unique_name, id_type, probe_max_cost
):
    """Issue #58: the source table is recreated and its sequence starts over.
    Moving the cursor back to the new MAX skipped every row up to it, and the
    run reported success. It now fails before anything is read or written,
    with the cursor left as it was, whether or not the planner's estimate
    let the MAX probe through, and whatever fail_on_warnings says."""
    table = unique_name
    _sequence_table(pg_conn, table, 50, id_type)
    _drop_ch(ch_client, table)
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="id", key=["id"],
        create_if_missing=True, engine="ReplacingMergeTree", order_by=["id"],
        probe_max_cost=probe_max_cost,
    )
    try:
        assert quickhouse.sync(pg_source, ch_target, **kw).rows_written == 50
        assert str(_pg_latest_cursor(ch_client, table)) == "50"

        _sequence_table(pg_conn, table, 20, id_type)
        with pytest.raises(Exception, match="source_key_reset") as err:
            quickhouse.sync(pg_source, ch_target, **kw)
        assert "handed out ids only up to 20" in str(err.value)
        assert str(_pg_latest_cursor(ch_client, table)) == "50"
        assert ch_client.command(f"SELECT count() FROM `{table}`") == 50

        # Recreated empty: the sequence has handed out nothing yet.
        _sequence_table(pg_conn, table, 0, id_type)
        with pytest.raises(Exception, match="the source holds no rows"):
            quickhouse.sync(pg_source, ch_target, **kw)
        assert str(_pg_latest_cursor(ch_client, table)) == "50"
    finally:
        _drop_ch(ch_client, table)
        pg_conn.execute(f'DROP TABLE IF EXISTS "{table}"')


@pytest.mark.parametrize("probe_max_cost", [0.0, 1e-9], ids=["probed", "probe-priced-out"])
def test_deleted_newest_rows_still_move_the_cursor_back(
    pg_conn, ch_client, pg_source, ch_target, unique_name, probe_max_cost
):
    """Issue #58: the newest rows deleted, the sequence stays past the cursor,
    so the cursor goes back to the MAX as before (a re-read at most), and the
    warning says why. Not silent when the planner's estimate is unavailable
    either."""
    table = unique_name
    _sequence_table(pg_conn, table, 50, "bigserial")
    _drop_ch(ch_client, table)
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="id", key=["id"],
        create_if_missing=True, engine="ReplacingMergeTree", order_by=["id"],
        probe_max_cost=probe_max_cost,
    )
    try:
        assert quickhouse.sync(pg_source, ch_target, **kw).rows_written == 50
        pg_conn.execute(f'DELETE FROM "{table}" WHERE id > 40')
        r = quickhouse.sync(pg_source, ch_target, **kw)
        (ahead,) = [w for w in r.warnings if w.kind == "watermark_ahead_of_source"]
        assert "newest rows were deleted" in ahead.message
        assert str(_pg_latest_cursor(ch_client, table)) == "40"
        pg_conn.execute(f"INSERT INTO \"{table}\" (name) VALUES ('new')")
        assert quickhouse.sync(pg_source, ch_target, **kw).rows_written == 1
        assert str(_pg_latest_cursor(ch_client, table)) == "51"
    finally:
        _drop_ch(ch_client, table)
        pg_conn.execute(f'DROP TABLE IF EXISTS "{table}"')


def test_an_integer_cursor_ahead_with_no_sequence_warns_that_it_cannot_tell(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    """Issue #58: no sequence feeds the watermark, so nothing tells a
    recreated table from deleted rows. The cursor goes back to the MAX as
    before; the warning says rows may be skipped for good, and
    fail_on_warnings can stop the run before the cursor moves."""
    table = unique_name
    _sequence_table(pg_conn, table, 0, "bigint")
    pg_conn.execute(
        f"INSERT INTO \"{table}\" SELECT g, 'row-' || g FROM generate_series(1, 50) g"
    )
    _drop_ch(ch_client, table)
    kw = dict(
        dest_table=table, source_table=table, mode="incremental", watermark="id", key=["id"],
        create_if_missing=True, engine="ReplacingMergeTree", order_by=["id"],
    )
    try:
        assert quickhouse.sync(pg_source, ch_target, **kw).rows_written == 50
        pg_conn.execute(f'DELETE FROM "{table}" WHERE id > 30')
        with pytest.raises(Exception, match="fail_on_warnings: watermark_ahead_of_source"):
            quickhouse.sync(
                pg_source, ch_target, fail_on_warnings=["watermark_ahead_of_source"], **kw
            )
        assert str(_pg_latest_cursor(ch_client, table)) == "50"
        r = quickhouse.sync(pg_source, ch_target, **kw)
        (ahead,) = [w for w in r.warnings if w.kind == "watermark_ahead_of_source"]
        assert "could not be checked" in ahead.message
        assert str(_pg_latest_cursor(ch_client, table)) == "30"
    finally:
        _drop_ch(ch_client, table)
        pg_conn.execute(f'DROP TABLE IF EXISTS "{table}"')


def _out_of_order_commit_sync(pg_conn, ch_client, pg_source, ch_target, table, **kw):
    """Seed 5 rows (serial ids) and sync them; leave id 6 uncommitted while
    another connection commits id 7; sync; commit id 6; sync again. Returns
    the second and third runs' results."""
    import psycopg

    from conftest import PG_DSN

    def run():
        return quickhouse.sync(
            pg_source,
            ch_target,
            dest_table=table,
            source_table=table,
            mode="incremental",
            watermark="id",
            key=["id"],
            engine="ReplacingMergeTree",
            order_by=["id"],
            **kw,
        )

    with pg_conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS "{table}"')
        cur.execute(f'CREATE TABLE "{table}" (id bigserial PRIMARY KEY, name text)')
        cur.execute(f"INSERT INTO \"{table}\" (name) SELECT 'seed-' || g FROM generate_series(1, 5) g")
    _drop_ch(ch_client, table)
    assert run().rows_written == 5
    slow = psycopg.connect(PG_DSN, autocommit=False)
    try:
        with slow.cursor() as cur:
            cur.execute(f"INSERT INTO \"{table}\" (name) VALUES ('late') RETURNING id")
            assert cur.fetchone()[0] == 6
        with pg_conn.cursor() as cur:
            cur.execute(f"INSERT INTO \"{table}\" (name) VALUES ('early') RETURNING id")
            assert cur.fetchone()[0] == 7
        # Reads past id 7 while id 6 is still invisible.
        during = run()
        slow.commit()
    finally:
        slow.close()
    return during, run()


def test_lookback_ids_reads_an_id_committed_after_a_higher_one(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    table = unique_name
    try:
        during, after = _out_of_order_commit_sync(
            pg_conn, ch_client, pg_source, ch_target, table, lookback_ids=10
        )
        assert during.new_watermark == "7"
        assert after.rows_written >= 1
        assert ch_client.query(f"SELECT count(), uniqExact(id) FROM `{table}` FINAL").result_rows == [
            (7, 7)
        ]
        assert int(ch_client.command(f"SELECT count() FROM `{table}` FINAL WHERE name = 'late'")) == 1
    finally:
        _drop_ch(ch_client, table)


def test_without_lookback_ids_an_id_committed_late_is_skipped(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    # The hazard lookback_ids exists for: the cursor passed id 6 before it
    # was committed, and no later run reads under the cursor.
    table = unique_name
    try:
        during, after = _out_of_order_commit_sync(pg_conn, ch_client, pg_source, ch_target, table)
        assert during.new_watermark == "7"
        assert after.rows_written == 0
        ids = [r[0] for r in ch_client.query(f"SELECT id FROM `{table}` FINAL ORDER BY id").result_rows]
        assert ids == [1, 2, 3, 4, 5, 7]
    finally:
        _drop_ch(ch_client, table)


def test_lookback_ids_on_a_timestamp_watermark_is_refused(
    pg_conn, ch_client, pg_source, ch_target, unique_name
):
    table = unique_name
    _seed_table(pg_conn, table, 3)
    _drop_ch(ch_client, table)
    try:
        with pytest.raises(Exception, match="lookback_ids requires the watermark column 'write_date' to be an integer"):
            quickhouse.sync(
                pg_source,
                ch_target,
                dest_table=table,
                source_table=table,
                mode="incremental",
                watermark="write_date",
                key=["id"],
                lookback_ids=10,
            )
    finally:
        _drop_ch(ch_client, table)


def test_require_tls_refuses_a_server_without_tls(pg_conn, unique_name, tmp_path):
    """The default falls back to plaintext when the server declines TLS;
    `require_tls` fails instead, with the discrete fields and with a DSN that
    turns TLS off."""
    from conftest import PG_DSN
    from psycopg.conninfo import conninfo_to_dict

    if pg_conn.pgconn.ssl_in_use:
        pytest.skip("this server offers TLS")
    c = conninfo_to_dict(PG_DSN)
    fields = dict(
        host=c["host"],
        port=int(c.get("port", 5432)),
        user=c["user"],
        password=c.get("password"),
        database=c["dbname"],
    )
    table = unique_name
    with pg_conn.cursor() as cur:
        cur.execute(f"CREATE TABLE {table} AS SELECT 1 AS id")

    def rows(source):
        target = quickhouse.Csv(str(tmp_path))
        r = quickhouse.sync(source, target, dest_table=table, source_table=table, mode="full")
        return r.rows_written

    try:
        assert rows(quickhouse.Postgres(**fields)) == 1
        with pytest.raises(RuntimeError, match="TLS"):
            rows(quickhouse.Postgres(**fields, require_tls=True))
        with pytest.raises(RuntimeError, match="TLS"):
            rows(quickhouse.Postgres(f"{PG_DSN}?sslmode=disable", require_tls=True))
    finally:
        with pg_conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
