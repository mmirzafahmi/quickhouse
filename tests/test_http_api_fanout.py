"""HttpApi fan-out, page pagination, window splitting, retries and per-request
auth (#67), against a local mock HTTP server and ClickHouse.

The server answers each request with whatever the test's ``respond(path,
headers)`` returns, and records every request, so a test can see both what was
loaded and what was asked for.

    docker compose up -d
    maturin develop --release
    pytest tests/test_http_api_fanout.py -v
"""

from __future__ import annotations

import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

import pytest

import quickhouse


@pytest.fixture
def api():
    """``api(respond) -> base URL``; ``api.requests`` holds ``(path, headers)``."""
    state = {"respond": None}
    requests: list[tuple[str, dict]] = []
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802 — the http.server hook name
            headers = {k.lower(): v for k, v in self.headers.items()}
            with lock:
                requests.append((self.path, headers))
            status, body = state["respond"](self.path, headers)
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    def serve(respond) -> str:
        state["respond"] = respond
        return f"http://127.0.0.1:{server.server_address[1]}"

    serve.requests = requests
    yield serve
    server.shutdown()
    server.server_close()


def _drop(ch_client, *tables: str):
    for t in tables:
        ch_client.command(f"DROP TABLE IF EXISTS `{t}`")


def _query(path: str) -> dict:
    return {k: v[0] for k, v in parse_qs(urlsplit(path).query).items()}


COLUMNS = [("user_id", "STRING"), ("day", "DATE"), ("hours", "INTEGER")]


def test_fan_out_reads_its_ids_from_the_destination_and_stamps_them(
    ch_client, ch_target, api, unique_name
):
    """One request per id from ids_query, each id written into user_id, which
    the API leaves out of the body."""
    table, staff = unique_name, f"{unique_name}_staff"
    _drop(ch_client, table, staff)
    ch_client.command(f"CREATE TABLE `{staff}` (user_id UInt32, active UInt8) ENGINE = Memory")
    ch_client.command(f"INSERT INTO `{staff}` VALUES (101, 1), (102, 1), (103, 0), (101, 1)")

    def respond(path, _):
        uid = int(urlsplit(path).path.rsplit("/", 2)[-2])
        return 200, {"data": [{"day": "2026-12-01", "hours": uid % 100}]}

    base = api(respond)
    src = quickhouse.HttpApi(
        base + "/v2/attendance/{id}/history?start={from}&end={to}",
        COLUMNS,
        records_path="data",
        fan_out=quickhouse.FanOut(
            ids_query=f"SELECT toString(user_id) FROM `{staff}` WHERE active",
            as_column="user_id",
            max_workers=2,
        ),
        from_date="2026-12-01",
        to_date="2026-12-02",
    )
    try:
        r = quickhouse.sync(src, ch_target, dest_table=table, mode="full", create_if_missing=True)
        assert (r.rows_read, r.warnings) == (2, [])
        rows = sorted(ch_client.query(f"SELECT user_id, hours FROM `{table}`").result_rows)
        assert rows == [("101", 1), ("102", 2)]
        paths = sorted(p for p, _ in api.requests)
        assert [urlsplit(p).path for p in paths] == [
            "/v2/attendance/101/history",
            "/v2/attendance/102/history",
        ]
    finally:
        _drop(ch_client, table, staff)


def test_an_id_from_a_table_cannot_ask_for_anything_else(ch_client, ch_target, api, unique_name):
    """Ids holding `/`, `?` or `&` reach the server as one path segment, and
    `as_column` keeps the id as the table has it."""
    ids = ["../admin", "1?all=1", "2&x=y", "a/b", "é"]
    table = unique_name
    _drop(ch_client, table)
    base = api(lambda path, _: (200, {"data": [{"day": "2026-12-01"}]}))
    src = quickhouse.HttpApi(
        base + "/users/{id}/days?from={from}",
        COLUMNS,
        records_path="data",
        fan_out=quickhouse.FanOut(ids=ids, as_column="user_id"),
        from_date="2026-12-01",
        to_date="2026-12-01",
    )
    try:
        quickhouse.sync(src, ch_target, dest_table=table, mode="full", create_if_missing=True)
        stored = ch_client.query(f"SELECT user_id FROM `{table}`").result_rows
        assert sorted(r[0] for r in stored) == sorted(ids)
        assert len(api.requests) == len(ids)
        for path, _ in api.requests:
            _, users, one_id, days = urlsplit(path).path.split("/")
            assert (users, days) == ("users", "days"), path
            assert unquote(one_id) in ids, path
            assert _query(path) == {"from": "2026-12-01"}, path
    finally:
        _drop(ch_client, table)


def test_a_secret_in_the_url_is_not_saved_and_its_old_cursor_still_counts(
    ch_client, ch_target, api, unique_name
):
    """Up to 0.24.1 the default state key was the whole url. The cursor saved
    under it is carried over, and the url isn't written again."""
    table, state = unique_name, f"{unique_name}_state"
    _drop(ch_client, table, state)
    base = api(lambda path, _: (200, {"data": [{"user_id": "1", "day": "2026-12-05"}]}))
    url = base + "/days?api_key=s3cret&from={from}&to={to}"

    def run(to_date, **kw):
        api.requests.clear()
        src = quickhouse.HttpApi(
            url, COLUMNS, records_path="data", from_date="2026-12-01", to_date=to_date
        )
        quickhouse.sync(
            src,
            ch_target,
            dest_table=table,
            mode="incremental",
            watermark="day",
            key=["user_id"],
            create_if_missing=True,
            state_table_name=state,
            **kw,
        )
        ((path, _),) = api.requests
        assert _query(path)["api_key"] == "s3cret"
        return _query(path)["from"]

    def keys():
        return {
            k.state_key: k.last_watermark
            for k in quickhouse.state_keys(ch_target, state_table_name=state)
        }

    try:
        # What an older release leaves behind.
        earlier = "http:" + url
        assert run("2026-12-05", state_key=earlier) == "2026-12-01"
        assert keys() == {earlier: "2026-12-05"}

        assert run("2026-12-09") == "2026-12-05"
        saved = keys()
        assert saved.pop(earlier) == "2026-12-05"
        ((key, cursor),) = saved.items()
        assert "s3cret" not in key and "api_key=***" in key, key
        assert cursor == "2026-12-09"
        assert run("2026-12-12") == "2026-12-09"

        # The table is gone, so its cursors are too: the older one included.
        _drop(ch_client, table)
        assert run("2026-12-15") == "2026-12-01"

        # Without the older row, nothing is left that holds the secret.
        ch_client.command(f"DELETE FROM `{state}` WHERE source_table LIKE '%s3cret%'")
        assert run("2026-12-20") == "2026-12-15"
        assert "s3cret" not in str(keys())
    finally:
        _drop(ch_client, table, state)


def test_a_secret_in_the_url_is_not_shown():
    url = "http://user:s3cret@127.0.0.1:1/days?api_key=s3cret&from={from}"
    src = quickhouse.HttpApi(
        url, COLUMNS, from_date="2026-12-01", retry=quickhouse.RetryPolicy(attempts=1)
    )
    assert "url='http://***@127.0.0.1:1/days?api_key=***&from={from}'" in repr(src)
    dst = quickhouse.ClickHouse("http://user:s3cret@127.0.0.1:1/?password=s3cret", database="d")
    assert repr(dst) == "ClickHouse(url='http://***@127.0.0.1:1/?password=***', database='d')"

    with pytest.raises(RuntimeError, match=r"127\.0\.0\.1:1/") as from_dst:
        quickhouse.sync(src, dst, dest_table="t", mode="full")
    assert "s3cret" not in str(from_dst.value)


def test_a_failed_request_names_the_server_only(ch_client, ch_target, unique_name):
    src = quickhouse.HttpApi(
        "http://127.0.0.1:1/s3cret/days?api_key=s3cret&from={from}",
        COLUMNS,
        from_date="2026-12-01",
        retry=quickhouse.RetryPolicy(attempts=1),
    )
    try:
        with pytest.raises(RuntimeError, match=r"127\.0\.0\.1:1/\*\*\*") as e:
            quickhouse.sync(src, ch_target, dest_table=unique_name, mode="full")
        assert "s3cret" not in str(e.value)
    finally:
        _drop(ch_client, unique_name)


def test_page_pagination_and_window_days_cover_every_page_of_every_window(
    ch_client, ch_target, api, unique_name
):
    """window_days splits the run into 3 requests; each is paged by number,
    stopping on its short last page."""
    table = unique_name
    _drop(ch_client, table)

    def respond(path, _):
        q = _query(path)
        page, size = int(q["page"]), int(q["limit"])
        n = 2 if page == 1 else 1  # a full first page, then a short one
        assert size == 2
        return 200, {
            "data": [
                {"user_id": f"{q['start']}-{page}-{i}", "day": q["start"], "hours": i}
                for i in range(n)
            ]
        }

    base = api(respond)
    src = quickhouse.HttpApi(
        base + "/days?start={from}&end={to}",
        COLUMNS,
        records_path="data",
        page=quickhouse.PageParams(page="page", size="limit", size_value=2),
        window_days=7,
        from_date="2026-12-01",
        to_date="2026-12-21",
    )
    try:
        r = quickhouse.sync(src, ch_target, dest_table=table, mode="full", create_if_missing=True)
        assert (r.rows_read, r.warnings) == (9, [])  # 3 windows x (2 + 1)
        windows = sorted({(_query(p)["start"], _query(p)["end"]) for p, _ in api.requests})
        assert windows == [
            ("2026-12-01", "2026-12-07"),
            ("2026-12-08", "2026-12-14"),
            ("2026-12-15", "2026-12-21"),
        ]
        assert len(api.requests) == 6
    finally:
        _drop(ch_client, table)


def test_auth_signs_every_request_and_its_error_fails_the_run(
    ch_client, ch_target, api, unique_name
):
    table = unique_name
    _drop(ch_client, table)
    calls = []

    def sign(method, path_and_query, date):
        calls.append((method, path_and_query, date))
        return {"Authorization": f"hmac {method} {path_and_query}"}

    base = api(lambda path, _: (200, {"data": [{"user_id": "a", "day": "2026-12-01"}]}))
    src = quickhouse.HttpApi(
        base + "/x/{id}?from={from}&to={to}",
        COLUMNS,
        records_path="data",
        fan_out=quickhouse.FanOut(ids=["1", "2"]),
        auth=sign,
        from_date="2026-12-01",
        to_date="2026-12-01",
    )
    try:
        quickhouse.sync(src, ch_target, dest_table=table, mode="full", create_if_missing=True)
        assert sorted(c[1] for c in calls) == [
            "/x/1?from=2026-12-01&to=2026-12-01",
            "/x/2?from=2026-12-01&to=2026-12-01",
        ]
        for path, headers in api.requests:
            assert headers["authorization"] == f"hmac GET {path}"
            assert headers["date"].endswith(" GMT")

        def broken(*_):
            raise KeyError("no signing key")

        src = quickhouse.HttpApi(
            base + "/x?from={from}&to={to}",
            COLUMNS,
            records_path="data",
            auth=broken,
            from_date="2026-12-01",
        )
        with pytest.raises(RuntimeError, match="no signing key"):
            quickhouse.sync(src, ch_target, dest_table=table, mode="full")
    finally:
        _drop(ch_client, table)


def test_retry_failed_reports_an_id_that_keeps_failing(ch_client, ch_target, api, unique_name):
    """By default a failed id fails the run and names it; retry_failed loads
    the others and reports it as incomplete_export, which fail_on_warnings can
    still stop the cursor on."""
    table = unique_name
    _drop(ch_client, table)

    def respond(path, _):
        if "/u/bad" in path:
            return 400, {"errors": ["no such user"]}
        return 200, {"data": [{"day": "2026-12-01", "hours": 1}]}

    base = api(respond)

    def source(retry_failed):
        return quickhouse.HttpApi(
            base + "/u/{id}?from={from}&to={to}",
            COLUMNS,
            records_path="data",
            fan_out=quickhouse.FanOut(
                ids=["1", "bad", "2"], as_column="user_id", retry_failed=retry_failed
            ),
            from_date="2026-12-01",
            state_id=table,
        )

    kw = dict(
        dest_table=table,
        mode="incremental",
        watermark="day",
        key=["user_id"],
        create_if_missing=True,
    )
    try:
        with pytest.raises(RuntimeError, match="id bad") as err:
            quickhouse.sync(source(False), ch_target, **kw)
        assert "no such user" in str(err.value)

        with pytest.raises(RuntimeError, match="fail_on_warnings: incomplete_export"):
            quickhouse.sync(
                source(True), ch_target, fail_on_warnings={"incomplete_export"}, **kw
            )

        r = quickhouse.sync(source(True), ch_target, **kw)
        assert r.rows_written == 2
        (w,) = [w for w in r.warnings if w.kind == "incomplete_export"]
        assert "id bad" in w.message and "no such user" in w.message, w.message
        bad = [p for p, _ in api.requests if "/u/bad" in p]
        assert len(bad) == 1 + 2 + 2  # failed once; then tried twice in each run
    finally:
        _drop(ch_client, table)
        ch_client.command(f"DELETE FROM _quickhouse_state WHERE dest_table = '{table}'")


def test_body_contains_retries_a_transient_error_answered_with_200(
    ch_client, ch_target, api, unique_name
):
    """The vendor in #66 answered the same request with a 200 error body, then
    with records: body_contains retries it instead of failing the run."""
    table = unique_name
    _drop(ch_client, table)
    seen = []

    def respond(path, _):
        seen.append(path)
        if len(seen) == 1:
            return 200, {"errors": ["Undefined property: stdClass::$data"]}
        return 200, {"data": [{"user_id": "a", "day": "2026-12-01", "hours": 8}]}

    src = quickhouse.HttpApi(
        api(respond) + "/x?from={from}&to={to}",
        COLUMNS,
        records_path="data",
        retry=quickhouse.RetryPolicy(body_contains={200: ["Undefined property"]}),
        from_date="2026-12-01",
    )
    try:
        r = quickhouse.sync(src, ch_target, dest_table=table, mode="full", create_if_missing=True)
        assert (r.rows_written, len(seen)) == (1, 2)
    finally:
        _drop(ch_client, table)


@pytest.mark.parametrize(
    "kwargs, message",
    [
        (
            {"fan_out": quickhouse.FanOut(ids=["1"])},
            "{id}",
        ),
        (
            {
                "url": "http://x/{id}",
                "fan_out": quickhouse.FanOut(ids=["1"], as_column="nope"),
            },
            "declared columns",
        ),
        (
            {"page": quickhouse.PageParams(), "offset": quickhouse.OffsetParams()},
            "one of page= and offset=",
        ),
        (
            {"page": quickhouse.PageParams(), "next_cursor_path": "n", "cursor_param": "c"},
            "choose one pagination",
        ),
        ({"auth": "token"}, "callable"),
        ({"window_days": 0}, "window_days"),
        ({"max_requests_per_second": 0}, "max_requests_per_second"),
    ],
)
def test_options_that_cannot_work_are_refused_by_the_constructor(kwargs, message):
    kwargs = {"url": "http://x/a", **kwargs}
    with pytest.raises(ValueError, match=message.replace("{", r"\{").replace("}", r"\}")):
        quickhouse.HttpApi(columns=COLUMNS, **kwargs)


def test_option_classes_check_their_values_and_repr():
    with pytest.raises(ValueError, match="exactly one"):
        quickhouse.FanOut()
    with pytest.raises(ValueError, match="exactly one"):
        quickhouse.FanOut(ids=["1"], ids_query="SELECT 1")
    with pytest.raises(ValueError, match="size_value"):
        quickhouse.PageParams(size_value=0)
    with pytest.raises(ValueError, match="attempts"):
        quickhouse.RetryPolicy(attempts=0)
    assert repr(quickhouse.FanOut(ids=["1", "2"])) == (
        "FanOut(ids=<2 ids>, as_column=None, max_workers=4, retry_failed=False)"
    )
    assert "pause_secs=120" in repr(quickhouse.BlockPage())
    assert "start=1" in repr(quickhouse.PageParams())


# Live BigQuery: the same features with BigQuery as the destination, which
# answers ids_query and receives every chain's rows.

BQ_DATASET = os.environ.get("QUICKHOUSE_BQ_DATASET")
BQ_PROJECT = os.environ.get("QUICKHOUSE_BQ_PROJECT")

live_bq = pytest.mark.skipif(
    not BQ_DATASET,
    reason="set QUICKHOUSE_BQ_DATASET to a writable dataset to run the live BigQuery tests",
)


@pytest.fixture
def bq():
    bigquery = pytest.importorskip("google.cloud.bigquery")
    return bigquery.Client(project=BQ_PROJECT)


@pytest.fixture
def bq_dest(bq, unique_name):
    """A BigQuery table name; every table starting with it is removed after."""
    yield unique_name
    for t in bq.list_tables(f"{bq.project}.{BQ_DATASET}"):
        if t.table_id.startswith(unique_name):
            bq.delete_table(t, not_found_ok=True)


def _bq_target():
    return quickhouse.BigQuery(project_id=BQ_PROJECT, dataset_id=BQ_DATASET)


def _fq(bq, table):
    return f"`{bq.project}.{BQ_DATASET}.{table}`"


@live_bq
def test_bigquery_ids_query_fans_out_and_pages_every_chain(bq, api, bq_dest):
    """ids_query runs on BigQuery; each id's chain is paged to its short last
    page, and every chain's rows land in BigQuery stamped with the id."""
    table, staff = bq_dest, f"{bq_dest}_staff"
    bq.query(
        f"CREATE TABLE {_fq(bq, staff)} AS SELECT * FROM UNNEST(["
        "STRUCT(101 AS user_id, TRUE AS active), (102, TRUE), (103, FALSE), (101, TRUE)])"
    ).result()

    def respond(path, _):
        uid = int(urlsplit(path).path.rsplit("/", 2)[-2])
        page = int(_query(path)["page"])
        n = 2 if page == 1 else 1  # a full first page, then a short one
        return 200, {
            "data": [{"day": f"2026-12-0{page}", "hours": uid * 10 + i} for i in range(n)]
        }

    base = api(respond)
    src = quickhouse.HttpApi(
        base + "/v2/attendance/{id}/history?start={from}&end={to}",
        COLUMNS,
        records_path="data",
        page=quickhouse.PageParams(page="page", size="limit", size_value=2),
        fan_out=quickhouse.FanOut(
            ids_query=f"SELECT CAST(user_id AS STRING) FROM {_fq(bq, staff)} WHERE active",
            as_column="user_id",
            max_workers=2,
        ),
        from_date="2026-12-01",
        to_date="2026-12-02",
    )
    r = quickhouse.sync(src, _bq_target(), dest_table=table, mode="full", create_if_missing=True)
    assert (r.rows_read, r.rows_written, r.warnings) == (6, 6, [])
    rows = sorted(
        (row.user_id, row.day.isoformat(), row.hours)
        for row in bq.query(f"SELECT user_id, day, hours FROM {_fq(bq, table)}").result()
    )
    assert rows == [
        ("101", "2026-12-01", 1010),
        ("101", "2026-12-01", 1011),
        ("101", "2026-12-02", 1010),
        ("102", "2026-12-01", 1020),
        ("102", "2026-12-01", 1021),
        ("102", "2026-12-02", 1020),
    ]
    assert len(api.requests) == 4  # 2 ids x 2 pages


@live_bq
def test_bigquery_incremental_fan_out_merges_and_reports_a_failed_id(bq, api, bq_dest):
    """Incremental into BigQuery: retry_failed loads the good ids and reports
    the bad one; a rerun merges on the key, so nothing is duplicated."""
    table = bq_dest

    def respond(path, _):
        if "/u/bad" in path:
            return 400, {"errors": ["no such user"]}
        return 200, {"data": [{"day": "2026-12-01", "hours": 1}]}

    base = api(respond)
    src = quickhouse.HttpApi(
        base + "/u/{id}?from={from}&to={to}",
        COLUMNS,
        records_path="data",
        fan_out=quickhouse.FanOut(ids=["1", "bad", "2"], as_column="user_id", retry_failed=True),
        from_date="2026-12-01",
        state_id=table,
    )
    kw = dict(
        dest_table=table,
        mode="incremental",
        watermark="day",
        key=["user_id", "day"],
        create_if_missing=True,
        state_table_name=f"{table}_state",
    )
    r = quickhouse.sync(src, _bq_target(), **kw)
    assert r.rows_written == 2
    (w,) = [w for w in r.warnings if w.kind == "incomplete_export"]
    assert "id bad" in w.message and "no such user" in w.message, w.message

    quickhouse.sync(src, _bq_target(), **kw)
    rows = sorted(
        (row.user_id, row.day.isoformat(), row.hours)
        for row in bq.query(f"SELECT user_id, day, hours FROM {_fq(bq, table)}").result()
    )
    assert rows == [("1", "2026-12-01", 1), ("2", "2026-12-01", 1)]
    (state,) = bq.query(f"SELECT COUNT(*) AS n FROM {_fq(bq, table + '_state')}").result()
    assert state.n >= 1
