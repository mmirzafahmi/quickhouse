"""Type stubs for the compiled ``quickhouse._quickhouse`` extension module."""

# The docs build imports this stub as real Python (docs/conf.py), where an
# annotation naming a class defined further down (BigQuery's `archive`, typed
# with S3Archive / GcsArchive) would otherwise be evaluated too early.
from __future__ import annotations

import os
from typing import Callable, Iterable, List, Mapping, Optional, Sequence, Tuple, Union

# A declared API-source schema: a list of (name, bq_type) / (name, bq_type,
# path) tuples, or a {name: bq_type} dict.
_ApiColumns = Union[Sequence[Union[Tuple[str, str], Tuple[str, str, str]]], Mapping[str, str]]

__version__: str

class Postgres:
    """PostgreSQL source connection descriptor.

    Parameters
    ----------
    dsn:
        libpq connection string, e.g. ``postgresql://user:pw@host:5432/db``.
        Whether TLS is used follows the standard ``sslmode`` query parameter,
        which takes ``disable``, ``prefer`` (the default) or ``require``.
        libpq's ``verify-ca`` and ``verify-full`` fail the ``sync`` as an
        invalid value, and aren't needed: whenever TLS is used, the server's
        certificate is verified against the public CA store plus
        ``ca_cert_file``, host name included, so ``require`` is libpq's
        ``verify-full`` in effect. ``prefer`` reads in plaintext when the
        server declines TLS; a certificate that fails verification still fails
        the connection.

        For a read-only session, add
        ``options=-c%20default_transaction_read_only%3Don`` to the DSN. Every
        transaction then starts read-only, and the server refuses any
        statement that would write (SQLSTATE ``25006``), such as a function a
        ``source_query`` calls that inserts, whatever the user's grants allow.
        Unlike ``MySQL``, there is no keyword for it: only a DSN can carry it.
    statement_timeout_secs:
        Per-connection statement timeout in seconds (0 = server default).
    ca_cert_file:
        Path to a PEM file with extra trusted CA certificate(s), trusted in
        addition to the public CA store. Needed when the server's certificate
        doesn't chain to a public CA — e.g. AWS RDS's regional CA bundle. It
        adds trust without turning TLS on: pair it with ``require_tls=True``
        or ``sslmode=require``.
    require_tls:
        Require TLS, as ``sslmode=require`` in the DSN does: the connection
        fails instead of falling back to plaintext when the server declines
        TLS. It outranks an ``sslmode`` in the DSN, and is the way to require
        TLS with the discrete ``host``/``user``/... fields. New in 0.25.0.
    """

    def __init__(
        self,
        dsn: Optional[str] = None,
        *,
        host: Optional[str] = None,
        port: Optional[int] = None,
        user: Optional[str] = None,
        password: Optional[str] = None,
        database: Optional[str] = None,
        statement_timeout_secs: int = 0,
        ca_cert_file: Optional[str] = None,
        client_cert_file: Optional[str] = None,
        client_key_file: Optional[str] = None,
        require_tls: bool = False,
    ) -> None:
        """Pass either ``dsn`` or discrete ``host``/``port``/``user``/
        ``password``/``database`` fields (not both). The discrete fields are
        percent-encoded and assembled into a DSN without query parameters, so
        they use ``sslmode=prefer`` unless ``require_tls`` is set, and can't
        ask for a read-only session: pass a ``dsn`` for that. For mTLS
        (client-certificate auth), set ``client_cert_file`` and
        ``client_key_file`` together (both PEM)."""
        ...

class MySQL:
    """MySQL source connection descriptor (e.g. AWS RDS for MySQL).

    Parameters
    ----------
    dsn:
        MySQL connection string, e.g. ``mysql://user:pw@host:3306/db``.
        Without ``require_tls``, ``ca_cert_file`` or a client certificate, TLS
        is what the DSN asks for: none, unless it has ``?require_ssl=true``,
        and then ``verify_ca=false`` in it turns certificate verification off.
    statement_timeout_secs:
        Per-connection statement timeout in seconds (0 = server default).
    ca_cert_file:
        Path to a PEM file with extra trusted CA certificate(s), trusted in
        addition to the public CA store. Needed when the server's certificate
        doesn't chain to a public CA — e.g. AWS RDS's regional CA bundle.
        Setting it turns TLS on, as ``require_tls`` does.
    require_tls:
        Require TLS for the connection. MySQL has no `sslmode`-style DSN
        parameter convention, so this is explicit (unlike ``Postgres``). With
        it, ``ca_cert_file`` or a client certificate set, quickhouse replaces
        the DSN's own TLS settings, so the server's certificate is verified in
        full, host name included, whatever ``verify_ca`` or
        ``verify_identity`` the DSN carries.
    utc_session:
        Run every connection in UTC (``SET time_zone = '+00:00'``), so a
        ``TIMESTAMP`` column reads as the instant it stores. MySQL renders a
        ``TIMESTAMP`` in the session's time zone and quickhouse stores the
        wall-clock time it receives as UTC, so with this off, a server whose
        zone isn't UTC lands every ``TIMESTAMP`` value shifted by its offset
        (reported as a ``"shifted_timestamp"`` warning). Off by default because
        turning it on moves those values, and a cursor saved from a
        ``TIMESTAMP`` watermark, by the same offset: see the type-mapping guide
        before switching an existing pipeline. It also changes what ``NOW()``
        and ``CURDATE()`` return in a ``source_query``. ``DATETIME`` columns
        read the same either way.

        .. versionadded:: 0.20.5
    read_only:
        Make every connection's session read-only (``SET SESSION
        transaction_read_only = ON``, in the same statement as the timeout and
        time zone): the setup connection, each partition's, a chunked or
        windowed read's, a retried attempt's and ``reconcile_keys``'. MySQL
        then refuses any statement that would write, with error 1792 — a
        ``source_query`` that calls a function which inserts, or a ``SELECT
        ... FOR UPDATE`` — whatever the user's grants allow. A second guard on
        top of a read-only user, not a replacement for one. Needs MySQL
        5.7.20 or later: a server that doesn't know the variable fails the
        connection rather than reading without it. Off by default.

        .. versionadded:: 0.20.9
    """

    def __init__(
        self,
        dsn: Optional[str] = None,
        *,
        host: Optional[str] = None,
        port: Optional[int] = None,
        user: Optional[str] = None,
        password: Optional[str] = None,
        database: Optional[str] = None,
        statement_timeout_secs: int = 0,
        ca_cert_file: Optional[str] = None,
        require_tls: bool = False,
        client_cert_file: Optional[str] = None,
        client_key_file: Optional[str] = None,
        utc_session: bool = False,
        read_only: bool = False,
    ) -> None:
        """Pass either ``dsn`` or discrete ``host``/``port``/``user``/
        ``password``/``database`` fields (not both). The discrete fields are
        percent-encoded and assembled into a DSN. For mTLS (client-certificate
        auth), set ``client_cert_file`` and ``client_key_file`` together (DER or
        PEM)."""
        ...

class BigQuery:
    """Google BigQuery connection descriptor — usable as either a ``source``
    or a ``target`` for :func:`sync`.

    Parameters
    ----------
    project_id:
        GCP project ID. If omitted, resolved from the credentials (both ADC
        and service-account key files normally embed/resolve a project ID).
    credentials_file:
        Path to a service-account JSON key file. If omitted, falls back to
        Application Default Credentials (``GOOGLE_APPLICATION_CREDENTIALS``,
        ``GOOGLE_APPLICATION_CREDENTIALS_JSON``, the GCE/GKE metadata server,
        or the ``gcloud`` CLI's well-known ADC file).
    dataset_id:
        Destination dataset (BigQuery's equivalent of ClickHouse's
        ``database``) — **required** when this is used as ``target=``;
        unused as a ``source=`` (``source_table``/``source_query`` already
        carry the dataset there).
    write_method:
        How rows are written when this is a ``target=`` (ignored as a
        ``source=``). ``"storage_write"`` (default) uses the BigQuery Storage
        Write API (gRPC + protobuf — free up to 2 TiB/month, then $0.025/GB,
        and higher-throughput). ``"insert_all"`` uses the legacy
        ``tabledata.insertAll`` (JSON over REST), which bills $0.01 per 200 MiB
        — roughly double — and is slower; it remains available for
        compatibility. Both share the same atomic swap / MERGE flow; only the
        row-insert transport differs.

        .. versionchanged:: 0.14.0
           The default changed from ``"insert_all"`` to ``"storage_write"``.

    Notes
    -----
    As a source: ``source_table`` should be ``"dataset.table"`` or
    ``"project.dataset.table"``. Reads use the BigQuery Storage Read API;
    ``parallelism`` is passed through as BigQuery's own stream-count hint,
    but rows are still consumed on a single connection here (BigQuery does
    the parallel work server-side rather than via multiple local
    connections, unlike the Postgres/MySQL sources).

    As a destination: rows are written via ``write_method`` (see above); the
    full-refresh atomic swap is one transaction, ``BEGIN TRANSACTION;
    TRUNCATE TABLE dest; INSERT INTO dest SELECT ... FROM staging; COMMIT
    TRANSACTION``, billed as a query over the staged rows (BigQuery has
    no `EXCHANGE TABLES` equivalent). ``partition_by`` must be a bare
    ``DATE``/``DATETIME``/``TIMESTAMP`` column name (not a SQL expression like
    ClickHouse's); ``order_by``/``key`` become clustering columns (at most 4
    total). ``order_by`` comes first, except in incremental mode, where
    ``key`` leads so that the ``MERGE``'s key bound can prune; this applies
    only to tables quickhouse creates, and an existing table keeps its
    clustering. Incremental mode has no engine-level dedup here (unlike
    ClickHouse's `ReplacingMergeTree`), so it upserts via a ``MERGE``
    statement matched on ``key`` instead — making ``key`` **required** for
    incremental syncs into BigQuery specifically.
    """

    def __init__(
        self,
        project_id: Optional[str] = None,
        *,
        credentials_file: Optional[str] = None,
        credentials_json: Optional[str] = None,
        dataset_id: Optional[str] = None,
        write_method: str = "storage_write",
        archive: Optional[Union[S3Archive, GcsArchive]] = None,
    ) -> None:
        """``credentials_json`` holds inline service-account JSON key contents
        (e.g. loaded from a secrets manager) as an alternative to
        ``credentials_file``; it takes precedence when both are set."""
        ...

class S3Archive:
    """Optional S3 (or S3-compatible, e.g. MinIO) data-lake archive attached
    to a :class:`ClickHouse` or :class:`BigQuery` destination via its
    ``archive=`` parameter.

    Every batch synced into the destination is also written as Parquet — one
    streamed file per parallel partition (per chunk, with ``chunk_rows``),
    never fully buffered in memory — to
    ``s3://{bucket}/{prefix}/{dest_table}/dt=<date>/run=<id>/
    part-<partition>.parquet``. A secondary, best-effort-free backup/
    historical side channel: omitting ``archive`` entirely disables this and
    has zero effect on the destination write path. A persistent S3 failure
    fails the whole ``sync()`` call (matching how the destination write path
    itself already behaves), so the archive never silently falls behind.

    Parameters
    ----------
    bucket:
        Target S3 bucket (required).
    prefix:
        Key prefix within the bucket; empty (default) writes at the bucket
        root.
    region, access_key_id, secret_access_key:
        Left as ``None`` (default), these resolve the standard AWS
        credential chain (env vars, IAM role). Set explicitly to override.
    endpoint:
        Custom endpoint for an S3-compatible service (e.g.
        ``"http://localhost:9000"`` for MinIO). Plain HTTP is allowed
        automatically whenever this is set; real AWS S3 always uses HTTPS.
    compression:
        Parquet's own internal compression: ``"zstd"`` (default),
        ``"snappy"``, or ``"uncompressed"`` — distinct from ClickHouse's own
        HTTP transport compression, which is unaffected. Any other value
        raises ``RuntimeError`` here, not at ``sync()``.

    Note
    ----
    S3 storage and request costs are billed by AWS as usual (free on a
    self-hosted MinIO).
    """

    def __init__(
        self,
        bucket: str,
        *,
        prefix: str = "",
        region: Optional[str] = None,
        access_key_id: Optional[str] = None,
        secret_access_key: Optional[str] = None,
        endpoint: Optional[str] = None,
        compression: str = "zstd",
    ) -> None: ...

class GcsArchive:
    """Optional Google Cloud Storage data-lake archive attached to a
    :class:`ClickHouse` or :class:`BigQuery` destination via its ``archive=``
    parameter — the GCS counterpart of :class:`S3Archive`.

    Every batch synced is also written as Parquet — one streamed file per
    parallel partition (per chunk, with ``chunk_rows``), never fully buffered
    in memory — to ``gs://{bucket}/{prefix}/{dest_table}/dt=<date>/run=<id>/
    part-<partition>.parquet``, the same Hive-style layout the S3 archive
    writes, directly queryable by BigQuery external tables, Spark or DuckDB.
    A persistent GCS failure fails the whole ``sync()`` call, matching how
    the destination write path itself behaves, so the archive never silently
    falls behind.

    Parameters
    ----------
    bucket:
        Target GCS bucket (required).
    prefix:
        Object-name prefix within the bucket; empty (default) writes at the
        bucket root.
    credentials_file:
        Path to a service-account JSON key file.
    credentials_json:
        Inline service-account JSON key contents, e.g. loaded from a secrets
        manager. Takes precedence over ``credentials_file``.
    endpoint:
        Alternate GCS base URL — a proxy or a private endpoint. Setting it
        bypasses credentials entirely (the request is made unauthenticated),
        so leave it unset for ordinary GCS. Note it does **not** make
        fake-gcs-server usable: quickhouse writes GCS objects through the XML
        API, which that emulator does not implement. Unlike S3 there is no
        ``region``.
    compression:
        Parquet's own internal compression: ``"zstd"`` (default),
        ``"snappy"``, or ``"uncompressed"``. Any other value raises
        ``RuntimeError`` here, not at ``sync()``.

    Note
    ----
    With neither ``credentials_file`` nor ``credentials_json`` set,
    credentials resolve from the environment (``SERVICE_ACCOUNT``,
    ``GOOGLE_SERVICE_ACCOUNT``) and Application Default Credentials, the same
    chain :class:`BigQuery` uses. GCS storage and request costs are billed by
    Google as usual.

    .. versionadded:: 0.19.0

    """

    def __init__(
        self,
        bucket: str,
        *,
        prefix: str = "",
        credentials_file: Optional[str] = None,
        credentials_json: Optional[str] = None,
        endpoint: Optional[str] = None,
        compression: str = "zstd",
    ) -> None: ...

class CleverTap:
    """CleverTap Data Export API source (events). Writes to BigQuery or ClickHouse.

    API responses have no catalog, so you *declare* the output schema via
    ``columns`` (a list of ``(name, bq_type)`` / ``(name, bq_type, path)``
    tuples, or a ``{name: bq_type}`` dict). ``path`` (or ``paths={name: "a.b"}``)
    extracts a value from the nested event JSON by dotted path (e.g.
    ``"profile.email"``, ``"event_props.amount"``); default is ``name`` at the
    top level. ``bq_type`` is a BigQuery type name (STRING/INTEGER/FLOAT/
    BOOLEAN/TIMESTAMP/DATETIME/DATE/TIME/NUMERIC/BIGNUMERIC/BYTES/JSON); NUMERIC
    is delivered exactly (declare NUMERIC only for values sent as JSON strings
    or integers), as BigQuery NUMERIC or ClickHouse ``Decimal(38, 9)`` (an
    existing ClickHouse column that is already ``Float64`` keeps its type),
    BIGNUMERIC is lossy (Float64). Nested RECORD/STRUCT types can't
    be declared — point a JSON (or STRING) column at a nested object/array via
    ``path`` and it lands as compact JSON text. The top-level ``ts`` is a packed
    ``yyyyMMddHHmmSS`` integer in several regions (e.g. ``sg1``), **not** epoch
    seconds — declare it as TIMESTAMP/DATETIME (or DATE) and it is parsed as UTC
    civil time; 10-digit epoch seconds and 13-digit epoch milliseconds are also
    accepted. A date or timestamp outside 1900-2299 becomes NULL with a
    ``coerced_date`` warning. ``region`` selects the
    API host (default ``sg1`` ->
    ``https://sg1.api.clevertap.com``). ``[from_date, to_date]`` (``"YYYY-MM-DD"``)
    is the full-refresh window; in incremental mode ``from_date`` is only the
    first-run floor (thereafter the persisted watermark drives ``from``) and
    ``key`` is required (BigQuery MERGE dedup of the re-pulled boundary day).
    ``lookback_days`` re-pulls a rolling window on each resume to catch late or
    restated events past the boundary day.
    """

    def __init__(
        self,
        account_id: str,
        passcode: str,
        event_name: str,
        columns: _ApiColumns,
        *,
        region: str = "sg1",
        batch_size: int = 5000,
        from_date: Optional[str] = None,
        to_date: Optional[str] = None,
        lookback_days: int = 0,
        paths: Optional[Mapping[str, str]] = None,
        base_url: Optional[str] = None,
    ) -> None: ...

class AppsFlyer:
    """AppsFlyer raw-data Pull API source (CSV report). Writes to BigQuery or
    ClickHouse.

    Declare the output schema via ``columns`` (same forms as ``CleverTap``);
    each column reads the CSV header equal to its ``path`` (or ``name``). Auth
    is the V2.0 ``api_token``. ``report_type`` is e.g. ``installs_report`` /
    ``in_app_events_report`` / ``organic_installs_report``. The Pull API has
    **hard daily-call and row caps** — for high volume use AppsFlyer Data Locker
    instead. Times are in the account's timezone unless
    ``extra_params={"timezone": "UTC"}`` — declare DATETIME for wall-clock, or
    TIMESTAMP with a UTC timezone param. ``[from_date, to_date]`` as for
    ``CleverTap``. ``lookback_days`` re-pulls a rolling window on each resume
    (both APIs restate history — e.g. AppsFlyer attribution updates for days).
    """

    def __init__(
        self,
        api_token: str,
        app_id: str,
        report_type: str,
        columns: _ApiColumns,
        *,
        from_date: Optional[str] = None,
        to_date: Optional[str] = None,
        lookback_days: int = 0,
        paths: Optional[Mapping[str, str]] = None,
        extra_params: Optional[Mapping[str, str]] = None,
        base_url: str = "https://hq1.appsflyer.com",
    ) -> None: ...

class HttpApi:
    """Generic HTTP/REST or CSV API source. Writes to BigQuery or ClickHouse.

    The config-driven escape hatch for arbitrary endpoints (the ``CleverTap`` /
    ``AppsFlyer`` classes are purpose-built). Issues a ``GET``/``POST`` to
    ``url`` with ``headers`` (put auth here — they're never logged or echoed in
    ``repr``), then parses the response as JSON or CSV.

    Parameters
    ----------
    url:
        Endpoint. ``{from}`` / ``{to}`` are replaced with the window's date
        bounds (also substituted in ``body``).
    columns:
        Declared output schema — same forms as :class:`CleverTap` (``(name,
        bq_type[, path])`` tuples or a ``{name: bq_type}`` dict; ``paths=`` maps
        column → dotted path into each record).
    method:
        ``"GET"`` (default) or ``"POST"``.
    headers:
        Request headers, e.g. ``{"Authorization": "Bearer …"}``. They are never
        sent to another server: a redirect is followed only on the same scheme,
        host and port (or from ``http`` to ``https`` on the same host), and any
        other fails the run. Put secrets here, not in ``url``: errors name only
        the server, and ``repr()`` and the saved state hide a login and query
        values, but a secret in the *path* looks like any other path there.
    body:
        Request body for ``POST`` (``{from}``/``{to}`` substituted).
    format:
        ``"json"`` (default) or ``"csv"``. For JSON, ``records_path`` is a dotted
        path to the array of record objects (``None`` = the body itself is the
        array, or a lone object is one record). CSV is parsed as a header row +
        data rows.
    records_path:
        JSON only — dotted path to the records array (e.g. ``"data.rows"``).
    next_cursor_path / cursor_param:
        Cursor pagination (JSON only): the dotted path to the next cursor in the
        response, and the query-param name to send it back as. Set both to
        paginate until the cursor is absent; leave both unset for a single
        request. A cursor that repeats one already sent stops paging with an
        ``"incomplete_export"`` warning, and a page identical to an earlier one
        isn't added twice.
    allow_missing_records_path:
        JSON only. A response with nothing at ``records_path`` fails the run by
        default, quoting the start of the body: it is how many APIs answer
        ``200`` with an error, and reading it as an empty page would move an
        incremental watermark past the window. ``True`` reads such a page as
        empty and raises an ``"incomplete_export"`` warning instead, for an API
        that leaves the key out when it has nothing to return. A path holding
        ``[]`` or ``null`` is an empty page either way. New in 0.23.1.
    page / offset:
        Pagination driven by the request: a :class:`PageParams` (page numbers)
        or an :class:`OffsetParams` (row offsets). Not with
        ``next_cursor_path``, and JSON only. New in 0.24.0.
    fan_out:
        A :class:`FanOut`: request the endpoint once per id, with ``{id}`` in
        ``url`` (or ``body``) replaced by each one, encoded so that it stays
        one value. New in 0.24.0.
    window_days:
        Split the run's ``[from, to]`` into requests of at most this many days,
        both ends inclusive, for an endpoint that caps the range one request may
        cover, or fails past a result size. ``None`` (the default) makes one
        request for the whole window. New in 0.24.0.
    max_requests_per_second:
        A cap on the request rate, shared by every worker of the transfer, for
        an endpoint behind a rate firewall. New in 0.24.0.
    retry:
        A :class:`RetryPolicy`. The default retries ``429`` and ``5xx``, four
        attempts in all, honouring ``Retry-After``. New in 0.24.0.
    auth:
        A callable computing headers for each request:
        ``auth(method, path_and_query, date) -> dict``. ``path_and_query`` is the
        request target as sent (``/v2/x?from=...&page=2``), and ``date`` is the
        value of the ``Date`` header the request carries, which quickhouse adds
        unless the returned headers include one. Covers HMAC request signing,
        and refreshing an OAuth token. It runs on quickhouse's worker threads,
        taking the GIL for each call; an exception fails the transfer. The
        returned headers aren't logged. New in 0.24.0.
    state_id:
        Stable identity for the incremental cursor state. Defaults to ``url``.
        One with a login or query values other than the placeholders is saved
        with those masked, and a hash of the whole url to tell two apart, so a
        changed token starts a new cursor: set ``state_id`` to keep it.
    from_date / to_date / lookback_days:
        As for :class:`CleverTap`.

    Every request of a run is one *request chain*: a window (all of
    ``[from, to]``, or each ``window_days`` slice of it) for one id (under
    ``fan_out``), followed through its pages. A chain's records are written
    only once all its pages are read, so a chain that fails leaves nothing
    behind.

    Example, an attendance endpoint per employee, paged, signed and capped::

        qh.HttpApi(
            "https://api.example.com/v2/attendance/{id}/history?start={from}&end={to}",
            [("user_id", "STRING"), ("date", "DATE"), ("check_in", "TIMESTAMP")],
            records_path="data.attendance",
            fan_out=qh.FanOut(
                ids_query="SELECT DISTINCT toString(user_id) FROM staff",
                as_column="user_id",
                max_workers=8,
            ),
            page=qh.PageParams(page="page", size="limit", size_value=100),
            window_days=31,
            max_requests_per_second=3,
            retry=qh.RetryPolicy(statuses=[422, 429, 500, 502, 503, 504],
                                 block_page=qh.BlockPage()),
            auth=sign_request,
        )
    """

    def __init__(
        self,
        url: str,
        columns: _ApiColumns,
        *,
        method: str = "GET",
        headers: Optional[Mapping[str, str]] = None,
        body: Optional[str] = None,
        format: str = "json",
        records_path: Optional[str] = None,
        next_cursor_path: Optional[str] = None,
        cursor_param: Optional[str] = None,
        allow_missing_records_path: bool = False,
        page: Optional[PageParams] = None,
        offset: Optional[OffsetParams] = None,
        fan_out: Optional[FanOut] = None,
        window_days: Optional[int] = None,
        max_requests_per_second: Optional[float] = None,
        retry: Optional[RetryPolicy] = None,
        auth: Optional[Callable[[str, str, str], Mapping[str, str]]] = None,
        state_id: Optional[str] = None,
        from_date: Optional[str] = None,
        to_date: Optional[str] = None,
        lookback_days: int = 0,
        paths: Optional[Mapping[str, str]] = None,
    ) -> None: ...

class FanOut:
    """Request an :class:`HttpApi` endpoint once per id. New in 0.24.0.

    Parameters
    ----------
    ids:
        The ids. Exactly one of ``ids`` and ``ids_query``. Give them as they
        are, not encoded: in the ``url`` and in a form body quickhouse
        percent-encodes them (``a/b`` is sent as ``a%2Fb``), and in a JSON body
        it escapes them. The ids ``.`` and ``..`` are refused in a ``url``.
    ids_query:
        A query run against the destination, whose first column is the ids,
        for when they live in a table there (``SELECT DISTINCT toString(user_id)
        FROM staff WHERE active``). On BigQuery, cast the column to ``STRING``.
        Blank and repeated ids are dropped.
    as_column:
        A declared column that gets each record's id, since these APIs often
        leave it out of the body. It replaces a value the record already has
        there.
    max_workers:
        Request chains in flight at once. ``max_requests_per_second`` caps them
        all together.
    retry_failed:
        A chain that fails, after its own retries, fails the transfer and
        names its id and window (the default). ``True`` instead retries the
        failed chains once more after the others, one at a time, and reports
        any still failing as one ``"incomplete_export"`` warning, so
        ``fail_on_warnings`` can still stop the cursor.
    """

    def __init__(
        self,
        *,
        ids: Optional[Sequence[str]] = None,
        ids_query: Optional[str] = None,
        as_column: Optional[str] = None,
        max_workers: int = 4,
        retry_failed: bool = False,
    ) -> None: ...

class PageParams:
    """Page-number pagination for :class:`HttpApi`. New in 0.24.0.

    Sends ``?{page}=start``, then ``start + 1`` and on, with
    ``?{size}=size_value`` on each (left out when ``size`` is ``None``). Stops
    on an empty page or one shorter than ``size_value``, never on a ``total``
    field, which some APIs report wrong. A page identical to an earlier one
    stops paging with an ``"incomplete_export"`` warning.
    """

    def __init__(
        self,
        *,
        page: str = "page",
        size: Optional[str] = "limit",
        size_value: int = 100,
        start: int = 1,
    ) -> None: ...

class OffsetParams:
    """Offset pagination for :class:`HttpApi`. New in 0.24.0.

    Sends ``?{offset}=0``, then ``size_value``, ``2 * size_value`` and on, with
    ``?{size}=size_value`` on each (left out when ``size`` is ``None``). Stops
    like :class:`PageParams`.
    """

    def __init__(
        self,
        *,
        offset: str = "offset",
        size: Optional[str] = "limit",
        size_value: int = 100,
    ) -> None: ...

class BlockPage:
    """A response that means "you're blocked for a while". New in 0.24.0.

    Matched on ``status`` and a ``Content-Type`` that starts with
    ``content_type`` (case ignored): a firewall's HTML ``403``, say, where a
    JSON ``403`` is a real answer. Every request of the transfer then pauses
    for ``pause_secs``, without using up any request's attempts, and the
    transfer fails, quoting the page, once its pauses would pass
    ``pause_budget_secs``.
    """

    def __init__(
        self,
        *,
        status: int = 403,
        content_type: str = "text/html",
        pause_secs: int = 120,
        pause_budget_secs: int = 1200,
    ) -> None: ...

class RetryPolicy:
    """Which :class:`HttpApi` responses are retried. New in 0.24.0.

    Parameters
    ----------
    attempts:
        Attempts per request, the first included.
    statuses:
        The statuses retried, in place of the default ``429`` and every
        ``5xx``.
    body_contains:
        ``{status: [text, ...]}``: a response with that status whose body
        contains one of the texts is retried too. ``200`` works, for an API
        that answers a transient error with a ``200``.
    block_page:
        A :class:`BlockPage` that pauses the whole transfer.

    Retries back off exponentially from 250 ms, or wait ``Retry-After``
    seconds when the response gives them.
    """

    def __init__(
        self,
        *,
        attempts: int = 4,
        statuses: Optional[Sequence[int]] = None,
        body_contains: Optional[Mapping[int, Sequence[str]]] = None,
        block_page: Optional[BlockPage] = None,
    ) -> None: ...

class ClickHouse:
    """ClickHouse connection descriptor — usable as either a source or a target.

    As a **source**, reads go over the same HTTP interface in ClickHouse's own
    ``FORMAT ArrowStream``, with the full partition / incremental / chunk-resume
    machinery behind them. That makes ClickHouse → ClickHouse (a cross-cluster
    or cross-database copy) and ClickHouse → BigQuery (publishing a mart into a
    warehouse) ordinary transfers::

        src = qh.ClickHouse("http://ch-a:8123", database="raw")
        dst = qh.ClickHouse("http://ch-b:8123", database="analytics")
        qh.sync(src, dst, dest_table="orders", source_table="orders",
                mode="incremental", watermark="updated_at", key=["id"])

    ``url``, ``database``, ``user``, ``password`` and ``settings`` apply in both
    roles. ``compression``, ``archive`` and ``insert_dedup_token`` are write-path
    only and are ignored as a ``source=``; ``statement_timeout_secs`` and
    ``final`` are read-path only and are ignored as a ``target=``.

    A ``source_table`` whose engine merges rows (a ``ReplacingMergeTree``, as
    every table quickhouse creates for an incremental sync is) is read with
    ``FINAL``, so old versions of a row that background merges haven't removed
    yet aren't copied: see ``final``.

    Types read from a ClickHouse source keep their declared type at the
    destination where one exists — ``UUID``, ``IPv4``/``IPv6``, ``Enum8``/
    ``Enum16``, ``FixedString`` and ``LowCardinality(...)`` all survive a
    ClickHouse → ClickHouse copy rather than flattening to ``String``.
    ``Array``/``Map``/``Tuple``/``JSON``, 256-bit integers and ``Decimal256``
    are not readable yet; cast them to ``String`` in a ``source_query``, or
    ``exclude`` them.

    Parameters
    ----------
    url:
        Base HTTP(S) URL, e.g. ``http://host:8123``.
    database, user, password:
        Database and credentials (the source database, or the target one).
    statement_timeout_secs:
        *Source only.* Server-side ``max_execution_time`` (seconds) applied to
        every request this source makes; ``0`` (default) leaves the server
        default alone. Like the other sources' statement timeouts this is a
        ceiling on the **whole transfer**, not on the query — the SELECT stays
        open from the first row read to the last one written, so a slow
        destination can trip it. Size it for the transfer and use
        ``read_idle_timeout_secs`` to fail on a stalled source. Equivalent to
        ``settings={"max_execution_time": "..."}``, which still wins if both
        are set.

        .. versionadded:: 0.16.0
    compression:
        HTTP insert body compression: ``"zstd"`` (default), ``"lz4"``,
        ``"none"``, or ``"gzip"``. zstd suits a constrained link (WAN,
        ClickHouse Cloud); ``"lz4"`` or ``"none"`` suit a fast network where
        CPU, not bandwidth, is the bottleneck. ``"gzip"`` is accepted but not
        recommended: at roughly 22 MB/s per core it caps every insert near
        that rate, and a transfer that uses it logs a warning.

        .. versionchanged:: 0.20.1
           Added ``"lz4"``.
    archive:
        Optional :class:`S3Archive` or :class:`GcsArchive` (or the result of
        :func:`~quickhouse.backup`) — also write every synced batch as
        Parquet to cloud object storage for backup/historical analysis.
        ``None`` (default) disables this entirely. Write-path only: set on
        the descriptor passed as ``target``, since one passed as ``source``
        archives nothing and raises an ``"ignored_source_archive"`` warning.

        .. versionchanged:: 0.19.0
           Accepts :class:`GcsArchive` as well as :class:`S3Archive`.
    settings:
        Arbitrary ClickHouse settings, sent as URL query parameters on **every**
        request this descriptor makes (as a target: DDL, inserts, reads, swaps;
        as a source: ``DESCRIBE``, the bounds probes and the bulk read) — the
        HTTP interface's own per-request settings mechanism. Names are passed
        through verbatim; ClickHouse itself rejects an unknown one. Avoid
        ``database``, which is already sent. As a source these are applied last,
        so an explicit value always wins over one quickhouse picked for the
        Arrow read path.

        This reaches server-side behaviour no client-side knob can, e.g.
        ``{"select_sequential_consistency": "1"}`` to stop the post-swap
        row-count guard reading a lagging ClickHouse Cloud replica and failing a
        run that actually succeeded, or ``{"async_insert": "1"}`` /
        ``{"max_execution_time": "300"}``.

        .. versionadded:: 0.14.0
    insert_dedup_token:
        Attach a generated ``insert_deduplication_token`` to every insert, so a
        retry whose original attempt the server had already committed is
        discarded instead of duplicating rows. ``False`` (default).

        **Opt-in deliberately.** ClickHouse deduplicates per *block*, not per
        request; a single insert large enough to be split server-side shares one
        token across its blocks, and if that makes later blocks look like
        duplicates of the first they are dropped silently. Verify against your
        own ClickHouse version — on a ``Replicated*MergeTree``, with a large
        insert, comparing row counts — before enabling it in production. It is
        also a no-op on engines without replicated dedup.

        .. versionadded:: 0.14.0
    final:
        *Source only.* Whether quickhouse's reads of ``source_table`` add
        ``FINAL``, which makes ClickHouse merge a row's versions as it reads.

        - ``None`` (default): add it when the table's engine merges rows that
          share a sorting key: ``ReplacingMergeTree``, ``CollapsingMergeTree``,
          ``VersionedCollapsingMergeTree``, ``SummingMergeTree`` and
          ``AggregatingMergeTree``, and their ``Replicated*`` and ``Shared*``
          forms. The engine is read from ``system.tables``, and the run logs
          it when ``FINAL`` is added. Only the table's own engine counts, so a
          ``Distributed`` table or a materialized view over such a table is
          read as stored unless you pass ``True``.
        - ``True``: always add it. ClickHouse refuses ``FINAL`` on an engine
          that doesn't merge rows (a plain ``MergeTree``, ``Memory``, ``Log``:
          ``ILLEGAL_FINAL``), so the run fails before anything is written. A
          ``Distributed`` table or a materialized view passes it on to the
          table it reads; a plain ``VIEW`` accepts it and ignores it (24.8), so
          write ``FINAL`` inside the view instead.
        - ``False``: never add it: every stored row is read, as before 0.20.12.

        It applies to the rows read (one stream, each parallel range, each
        ``chunk_rows`` chunk, an incremental read), the ``MAX(watermark)``
        probe that sets the cursor, the count of NULL watermarks, and
        ``reconcile_keys``/``reconcile_values`` reads of ``source_table``. It
        never changes a ``source_query``, which is sent as written: put
        ``FINAL`` in the query yourself.

        ``FINAL`` costs a merge at read time: more CPU and memory, and a
        longer read. A filter on a column outside the sorting key (a
        ``watermark``, a ``chunk_rows`` key) is applied after the merge, so it
        doesn't narrow what is merged; the primary key and partition pruning
        still do. A parallel range read splits on a sorting-key column: when
        the range column (``partition_column``, else the first ``key``) is
        outside the sorting key, the read splits on the sorting key's first
        column instead, or runs in one stream when that one isn't an integer,
        and logs which.

        .. versionadded:: 0.20.12
    """

    def __init__(
        self,
        url: str,
        *,
        database: str = "default",
        user: str = "default",
        password: str = "",
        compression: str = "zstd",
        archive: Optional[Union[S3Archive, GcsArchive]] = None,
        settings: Optional[Mapping[str, str]] = None,
        insert_dedup_token: bool = False,
        statement_timeout_secs: int = 0,
        final: Optional[bool] = None,
    ) -> None: ...

class Csv:
    """CSV files on a local path, as a ``target`` for :func:`sync` (new in
    0.21.0). A destination only: it can't be a ``source``.

    Each table is a folder under ``path``, written whole by a full refresh and
    added to by an append::

        <path>/
          _quickhouse_state.json             append cursors
          orders/
            _quickhouse_manifest.json        columns, format, rows per part
            part-<run_id>-00000.csv          one or more parts per run
            part-<run_id>-00001.csv

    ``run_id`` is the run's start in nanoseconds, so the parts sort in the
    order the runs wrote them. Every part has its own header row, so each
    reads alone, and ``glob("<path>/orders/part-*")`` reads the table::

        dst = qh.Csv("/data/exports")
        qh.sync(src, dst, dest_table="orders", source_table="orders", mode="full")

        import pandas as pd, glob
        df = pd.concat(pd.read_csv(f, keep_default_na=False, na_values=[""])
                       for f in sorted(glob.glob("/data/exports/orders/part-*.csv")))

    Parameters
    ----------
    path:
        The root folder (a ``str`` or :class:`os.PathLike`), created on the
        first write. Local paths only.
    delimiter:
        The field delimiter: one ASCII character other than ``"``, CR or LF.
        ``"\\t"`` writes tab-separated files.
    header:
        Write the column names as the first row of every part. With
        ``False`` a part holds data rows only; the manifest still names the
        columns.
    compression:
        ``None`` (default) for ``.csv`` parts, or ``"gzip"`` for ``.csv.gz``
        (one gzip member per part).
    max_rows_per_file:
        A part closes and the next one opens after this many rows, so a large
        table never becomes one huge file. Parallel reads write a part each
        while they write, so a run writes at least one part per partition that
        returns rows.

    Notes
    -----
    **Format.** UTF-8 and RFC 4180 quoting: a field is quoted when it holds
    the delimiter, a double quote, CR or LF, each double quote doubled. A NULL
    is an empty field, and an empty string is written quoted (``""``), so the
    two read apart. Rows end with ``\\n``. Dates are ``YYYY-MM-DD``; timestamps
    are ISO 8601 with as many fractional digits as their unit holds (6 for the
    microseconds every source decodes to): a timezone-aware one in UTC with a
    ``Z`` (``2024-01-02T03:04:05.000000Z``), a naive one with no offset.
    Decimals are their exact text at their scale, booleans ``true``/``false``,
    floats the shortest text that reads back as the same value (``NaN``,
    ``inf``), and binary base64 (standard alphabet, padded). In a one-column
    table a NULL row is an empty line, which some readers skip (pandas: pass
    ``skip_blank_lines=False``).

    **Modes.** ``mode="full"`` writes the new parts into a staging folder
    beside the table's, then swaps it into place and deletes the old folder:
    one ``renameat2(RENAME_EXCHANGE)`` on Linux, so a reader sees the old
    table or the new one and never a mix; two renames elsewhere, where the
    path is missing for an instant. ``mode="append"`` stages its parts the
    same way and moves them into the folder once every row is read, then adds
    them to the manifest. Either way a run that fails leaves nothing behind
    and the table as it was. ``mode="incremental"`` is refused: CSV can't
    update rows. ``mode="append"`` with ``watermark=`` reads only the rows past
    a saved cursor, from a database source too; the cursor is kept in
    ``<path>/<state_table_name>.json``, keyed by ``state_key`` and
    ``dest_table``, and listed by :func:`state_keys`. Nothing is
    deduplicated, so an append never re-reads a margin (``lookback_seconds``
    is refused) and leaves out a row whose watermark is NULL
    (``null_watermark``), which no cursor can hold.

    **Columns.** An append's columns (names and order), delimiter, header and
    compression must match the folder's manifest, or the run is refused before
    anything is read, naming the difference; ``evolve_schema`` isn't
    supported. A full refresh writes whatever columns this run reads. Every
    column can be empty, so nothing is NOT NULL: a NULL ``key`` is written as
    an empty field, not left out. ``key`` is allowed and only picks the column
    a parallel read splits on (when ``partition_column`` is unset); nothing is
    deduplicated. The full-refresh shrink guard counts rows from the manifest.

    **Refused options.** ``engine``, ``order_by``, ``partition_by``,
    ``primary_key``, ``not_null``, the ``merge_prune_*`` options,
    ``delete_stale_in_window``, ``type_overrides``, ``evolve_schema`` and
    ``validate`` don't apply to CSV files, so a run that sets one is refused
    rather than having it ignored. ``numeric_as_decimal`` applies: it writes an
    unconstrained ``numeric`` as exact decimal text instead of a float.
    ``Csv`` takes no ``archive=``: it is files already. :func:`reconcile_keys`
    and :func:`reconcile_values` don't support it; :func:`state_keys` and
    :func:`compact_state` (a no-op: one entry per cursor) do.

    **Safety.** quickhouse replaces or adds to a folder only when it holds a
    ``_quickhouse_manifest.json`` or nothing at all, so a ``dest_table`` that
    names a folder of other files is refused, not deleted. Writes to the state
    file and the manifests are serialized per ``path``: by a lock in the
    process and, on Unix, an ``flock`` on the folder across processes.

    .. versionadded:: 0.21.0
    """

    def __init__(
        self,
        path: Union[str, os.PathLike[str]],
        *,
        delimiter: str = ",",
        header: bool = True,
        compression: Optional[str] = None,
        max_rows_per_file: int = 1_000_000,
    ) -> None: ...

class Progress:
    """Live progress snapshot passed to ``on_progress``."""

    rows_read: int
    rows_written: int
    bytes_written: int
    elapsed_secs: float
    rows_per_sec: float

class StagedInfo:
    """Context passed to a ``sync(validate=...)`` callback: the fully-loaded
    per-run staging table that is about to be promoted, and where it lives. The
    batteries-included ``quickhouse.Validation`` consumes this; a custom
    ``validate`` callable receives the same object."""

    staging_table: str
    database: str
    dest_kind: str  # "clickhouse" | "bigquery" | "csv"
    rows_written: int

class TransferWarning:
    """One structured warning from a transfer (new in 0.15.0).

    A condition quickhouse detected, recovered from, and kept going past — but
    which changed what the destination now holds. These used to reach a caller
    only as log text, so an orchestrator could not act on one: a run that
    flattened a column to a boolean, or excluded every NULL-watermark row
    forever, reported success and the damage surfaced weeks later.

    By default nothing is raised: these are values on :class:`TransferResult`.
    To fail a pipeline on some of them, name the kinds in ``fail_on_warnings``,
    which stops the run inside the transfer, before the step that would make
    anything permanent (0.20.7)::

        quickhouse.sync(..., fail_on_warnings={"collapsed_bool", "null_watermark",
                                               "coerced_decimal"})

    Raising on ``result.warnings`` after :func:`sync` returns can't do that: by
    then the rows are written and the cursor is saved, so an orchestrator's
    retry starts past the rows the warning was about, and goes green.

    Named ``TransferWarning`` rather than ``Warning`` because ``Warning`` is a
    Python builtin exception class.
    """

    kind: str
    """Stable machine-readable kind. Match on this, never on ``message``.

    - ``"collapsed_bool"`` — a MySQL ``tinyint(1)`` value outside ``{0, 1}``
      was flattened to a boolean, losing e.g. the difference between 2 and 3.
      See ``tinyint1_as_bool``.
    - ``"coerced_date"`` — a date/datetime became NULL (a zero-date, or a year
      outside ClickHouse's representable 1900-2299 window). In a column the
      destination can't hold NULL in, the message says what happened instead:
      the row was left out (``"null_key"``, ``"null_watermark"``, 0.20.12), or
      the column type's default was written (``"null_defaulted"``, which
      counts it too, 0.20.13).
    - ``"coerced_decimal"`` — a decimal became NULL (it exceeded the declared
      ``Decimal(P,S)``, or was NaN/Infinity). In a column the destination
      can't hold NULL in, as for ``"coerced_date"``.
    - ``"coerced_scalar"`` — an API source's scalar failed to parse and became
      NULL. In a column the destination can't hold NULL in, as for
      ``"coerced_date"``.
    - ``"null_watermark"`` — the watermark column is nullable and rows hold a
      NULL there, so they are excluded from this and every future incremental
      run. The most dangerous of these. Also raised, with ``count`` the rows
      read, when an incremental read returns rows of which none has a
      watermark: there is no cursor to save, so every run reads them all
      again. That is caught from the read itself, even when the NULL-count
      probe was skipped as too costly (0.20.7), except into a destination
      that can't hold a NULL watermark, such as a ClickHouse
      ``ReplacingMergeTree`` whose version column is the watermark: a first
      read leaves those rows out unread, so only the count reports them
      (0.20.8). Into such a destination it is also raised, with ``count`` the
      rows, for rows the run read and left out because their watermark was
      NULL: from a source with no read filter (an API, a DataFrame), or a
      value quickhouse couldn't read (with its ``"coerced_date"``). Those
      used to land with ``1970-01-01`` and lose to the row already stored
      (0.20.12).
    - ``"null_key"`` — rows were left out because a ``key`` column was NULL in
      them. No destination can hold a NULL key: ClickHouse sorts and replaces
      rows by it, and a NULL never matches in a BigQuery ``MERGE``, so the row
      would be added again on every run. ``column`` is the key column and
      ``count`` the rows left out; a row with several NULL keys counts once.
      A value quickhouse couldn't read there counts too, beside its
      ``"coerced_*"`` warning. ``rows_read`` includes these rows and
      ``rows_written`` doesn't, and an incremental cursor still moves past
      them. Every source: a database source used to fail the write with an
      Arrow error, and an API source stored ``''`` or ``0``, so such rows
      collapsed into one. Counted while reading, so ``fail_on_warnings``
      stops a full refresh before its swap and an incremental run before its
      ``MERGE`` or cursor. New in 0.20.12.
    - ``"null_defaulted"`` — a column the plan makes NOT NULL, other than a
      ``key`` or the version watermark, was NULL in rows the run read, and the
      column type's default was written in its place: ``''``, ``0``,
      ``false``, ``1970-01-01``, an ``Enum``'s lowest value, the zero
      ``UUID``. Such a column is one ``order_by``, ``primary_key`` or
      ``not_null`` names, or a ClickHouse engine's sign or version column (a
      REQUIRED column on BigQuery, which quickhouse creates from the same
      plan). ``column`` is the destination column and ``count`` the rows; the
      message says which option made it NOT NULL. A value quickhouse couldn't
      read there counts too, beside its ``"coerced_*"`` warning. The rows are
      written, so ``rows_written`` includes them, and an archive holds the
      default as written. Counted while reading, so ``fail_on_warnings``
      acts on it as on ``"null_key"``. Every source: a database source or a
      DataFrame used to fail the write with an Arrow error, and an API source
      stored the default without a word. New in 0.20.13.
    - ``"full_refresh_shrink"`` — a full refresh left the destination smaller,
      permitted by ``allow_full_refresh_shrink``.
    - ``"unclustered_merge_target"`` — a BigQuery ``MERGE`` ran against a
      destination not clustered by the merge key, so the key bound pruned
      nothing and the statement scanned the whole table. A cost problem, not a
      data one.
    - ``"ignored_source_archive"`` — an ``archive=`` was set on the descriptor
      passed as the ``source``, where it does nothing: archiving is read from
      the destination only, so no backup was written for that run. New in
      0.19.0.
    - ``"unindexed_watermark"`` — the planner priced the ``MAX(watermark)``
      probe as too costly to run (see ``probe_max_cost``), meaning
      ``WHERE watermark > x`` has no index to use and scans the whole table
      every run. The message quotes the estimate. quickhouse then skips the
      probe, takes the cursor from the read when it can, and sweeps the read in
      key windows. The durable fix is an index on the watermark column. A
      skipped NULL-watermark count is reported as ``"null_check_skipped"``.
    - ``"incomplete_export"`` — an API export finished in a state that means the
      destination holds fewer records than the source has, and the run still
      succeeded. Raised for a CleverTap paging chain that ended on a repeated
      cursor, one that ended after a single page while returning records, or a
      page carrying a ``"partial"`` status the vendor is not documented to send;
      and for an ``HttpApi`` read whose pagination stopped advancing, whose
      response had nothing at ``records_path`` under
      ``allow_missing_records_path=True``, or whose ``FanOut(retry_failed=True)``
      left request chains failing.
      None of these can be told apart from a genuinely quiet day by the run
      itself, which is why it is reported rather than logged: a defect of this
      family was once measured reading 4,991 of 146,852 records (3.40%) and
      reporting the run clean. ``count`` is the number of records actually read.
    - ``"decimal_mapping_mixed"`` — the destination already holds exact
      ``Decimal`` columns beside ``Float64`` ones, all fed by source columns
      that declare a precision. ClickHouse has no arithmetic between the two
      and no common type for them in ``if``/``coalesce``/``UNION ALL``. Usually
      left by 0.20.1's ``evolve_schema``, which added a new ``DECIMAL(P, S)``
      column as ``Decimal`` to a table of floats. ``column`` is ``None``; the
      message names both sets. New in 0.20.2.
    - ``"watermark_not_advanced"`` — the ``MAX(watermark)`` probe found a
      value past this run's lower bound, yet the read returned 0 rows. The row
      holding that MAX matches the filter, so the cursor and the predicate
      disagree, and the cursor may never advance again. ``sample`` is the
      cursor. Only raised when the probe ran. New in 0.20.2.
    - ``"watermark_ahead_of_source"`` — the saved cursor (or
      ``seed_watermark``) is past the source's ``MAX(watermark)``: shifted by a
      time-zone conversion, seeded from another table, or the source's newest
      rows were deleted. ``sample`` is the cursor. Raised whenever the run
      reads that MAX: every incremental run but a resumed ``chunk_rows`` read
      and one whose cursor comes from the rows it reads. New in 0.20.2. With a
      ``source_query``, whose filter can leave its MAX below a correct cursor,
      the cursor is checked against ``source_table``'s unfiltered MAX when
      that is set, and nothing is raised unless it is ahead of that too;
      without it, the message names the filter as a possible cause (0.20.7).
      Either way the cursor goes back to the MAX. For a timestamp that costs a
      re-read at most. For an integer watermark the source's id generator is
      asked first (0.22.0): past the cursor, the newest rows were deleted
      and the move is a re-read; at or below it the run fails with
      ``"source_key_reset"`` instead; when it can't be read (no
      ``AUTO_INCREMENT`` or sequence, no ``source_table``, a ClickHouse or
      BigQuery source, no privilege on the sequence), the cursor still goes
      back, and the message says that a recreated table's rows up to the MAX
      are skipped: name the kind in ``fail_on_warnings`` to stop such a run.
    - ``"shifted_timestamp"`` — a MySQL ``TIMESTAMP`` column is read in a
      session whose time zone isn't UTC. MySQL renders each value in that zone
      and quickhouse stores the wall-clock time as UTC, so every value lands
      shifted by the offset. Raised once per column at setup; ``sample`` is the
      offset, e.g. ``"UTC+07:00"``. Pass ``utc_session=True`` to
      :class:`MySQL`, or override the column to a naive type to keep the
      wall-clock time on purpose (such a column is not reported). New in
      0.20.5.
    - ``"window_bounds_unavailable"`` — the read should have been swept in key
      windows, but the key-bounds probe that windowing needs failed (after
      retries, for a transient error), so it ran in one pass: the long scan a
      hot standby tends to cancel. ``column`` is the window key. New in 0.20.7.
    - ``"null_check_skipped"`` — the nullable watermark's completeness count
      was too costly to run (see ``probe_max_cost``), so the run can't say
      whether rows hold a NULL watermark. Reported as ``unindexed_watermark``
      before 0.20.7, which it isn't: an indexed watermark with many NULLs
      prices the count high too. New in 0.20.7.
    - ``"retried_after_partial_write"`` — ``retry_max_attempts`` re-ran the
      transfer after an attempt that had already written ``count`` rows into
      the destination, and the retry writes them again. A
      ``ReplacingMergeTree`` collapses the copies at its next merge; an engine
      that keeps duplicates keeps them. Table-level. New in 0.20.7.
    - ``"storage_write_count_mismatch"`` — a BigQuery Storage Write stream
      finalized with a row count other than the rows appended to it, so a
      retried append was duplicated or one was lost. ``count`` is the
      difference and ``sample`` the table. It fails the run before the
      ``MERGE`` or swap that would promote that staging table, and before a
      ``chunk_rows`` chunk is committed, whether or not ``fail_on_warnings``
      names it; an append, whose rows are in the destination already, reports
      it. Use ``write_method="insert_all"`` if it recurs. New in 0.20.7.
    - ``"unsourced_destination_column"`` — the existing destination has a
      column that no source column feeds (after ``rename``/``include``/
      ``exclude``) and that it doesn't fill itself: no ``DEFAULT``, nor on
      ClickHouse a ``MATERIALIZED``, ``ALIAS`` or ``EPHEMERAL`` expression.
      The rows this run writes carry no value there. On ClickHouse each lands
      with the type's default (NULL when ``Nullable``), and in a
      ``ReplacingMergeTree`` it replaces the stored row, so a value already
      there is lost. On BigQuery the ``MERGE`` keeps the column on rows it
      updates and leaves it NULL on rows it inserts. A full refresh rebuilds
      every row without it, on either. Raised at setup, once per column, with
      ``count`` ``0``; ``column`` is the destination column. Name it in
      ``fail_on_warnings`` to stop the run before anything is written. New in
      0.20.9.
    - ``"abandoned_resume_marker"`` — the state key held the resume marker of
      an unfinished ``chunk_rows`` read of a different query, so the run
      didn't resume it. Resuming another query's marker read only where the
      two ranges overlap, often nothing, and reported success: two backfill
      ranges on one ``state_key`` were both left unfinished that way. The run
      reads from the saved cursor instead, so nothing it selects is skipped.
      The other query's rows past its marker stay unread until it runs again,
      which matters with ``advance_watermark=False``. ``sample`` is the
      marker's cursor. Raised at setup, before anything is written. New in
      0.20.9.
    - ``"dropped_source_column"`` — a source column (after ``rename``/
      ``include``/``exclude``) has no column in the existing ClickHouse
      destination, and ``evolve_schema`` is off, so every row the run writes
      leaves it out. Turning ``evolve_schema`` on later adds the column but
      leaves it NULL on those rows, which the cursor has already passed. Not
      raised for BigQuery, which refuses such a write, nor for a ClickHouse
      incremental run that stages (for ``validate=``, a retried
      ``MergeTree`` or ``delete_stale_in_window``), whose insert-select fails
      on the column instead. Raised at setup, once per column, with ``count``
      ``0``; ``column`` is the source column. Pass ``evolve_schema=True``, or
      ``exclude`` the column. New in 0.20.10.
    - ``"recreated_destination"`` — the destination didn't exist, so the run
      created it, but its state key still held a saved cursor or a
      ``chunk_rows`` resume marker: the position of the table it replaces,
      typically dropped to change an ``engine`` or ``order_by`` that only
      applies when a table is created. Reading past it would have filled the
      new table with only the rows after it, so the run starts over as a first
      run does (``seed_watermark``/``skip_to_max`` apply) and clears the old
      cursor, unless ``advance_watermark=False``. ``sample`` is the old
      cursor; pass it as ``seed_watermark`` to start past it on purpose.
      Raised at setup, before anything is written. Table-level. New in
      0.20.10.
    - ``"non_replacing_incremental_target"`` — an incremental run with a
      ``key`` writes into an existing ClickHouse table whose engine keeps
      every row it is sent, such as the plain ``MergeTree`` that
      ``mode="full"`` creates, instead of replacing a row with a newer one of
      the same key the way a ``ReplacingMergeTree`` does. Each changed row is
      written again and the table keeps both copies; a run with nothing to
      start from (no saved cursor, ``seed_watermark`` or ``skip_to_max``)
      writes the whole source again, and only then does the message say so.
      Not raised when ``engine=`` names such an engine, which says the copies
      are wanted, nor for a table the run creates. ``sample`` is the engine.
      Raised at setup, before anything is written. Table-level. New in
      0.20.10.
    - ``"ignored_type_override"`` — a ``type_overrides`` entry names a column
      the existing destination already has, as another type. An override
      only applies when quickhouse creates the table (or adds the column with
      ``evolve_schema``), so the column keeps its type and this run's values
      are converted to it. The same type spelled another way isn't reported:
      ``Decimal(12,2)`` for ``Nullable(Decimal(12, 2))``, ``numeric(12, 2)``,
      ``FLOAT64`` for BigQuery's ``FLOAT``. ``column`` is the
      ``type_overrides`` key and ``sample`` the column's existing type.
      ALTER the column, or drop the table so the next run creates it with
      the override. Both destinations, every source. Raised at setup, before
      anything is written. New in 0.20.12. Since 0.20.13 it is also raised
      for a column ``numeric_as_decimal`` would type, when that setting is
      passed and the existing column has another type; ``column`` is then
      the destination column.
    - ``"source_key_reset"`` — an integer watermark's saved cursor is past the
      source's ``MAX``, and the source's id generator (MySQL's
      ``AUTO_INCREMENT``, the PostgreSQL sequence behind a ``serial`` or
      identity column) has handed out ids only up to the cursor or below it:
      the table was recreated, or its ids reset, so ids the destination
      already holds are handed out again. Keeping the cursor would skip every
      new row up to it, and moving it back would skip the rows up to the MAX,
      so the run fails before anything is read or written, with the cursor
      left as it was, whatever ``fail_on_warnings`` says. Also raised for a
      table recreated empty, which holds no rows yet. ``sample`` is the
      cursor. Reload the
      destination: drop it so the next run starts over, or run
      ``mode="full"``. New in 0.22.0.
    - ``"parallelism_inert"`` — ``parallelism`` above 1 was asked for, but
      the read runs single-stream: a ``source_query`` hides the key column
      range partitioning needs, and no ``partition_source_expr`` names the raw
      key the query projects. ``sample`` is the ``parallelism`` asked for.
      Project the key under a second name (``id AS id_raw``) and set
      ``partition_source_expr="id_raw"``, or set ``parallelism=1``. Not
      raised for a chunked or windowed read, which is single-stream by
      design, nor for the default ``parallelism=0``, whose host-derived
      fan-out wasn't asked for (it only logs). PostgreSQL, MySQL and ClickHouse sources; raised at setup,
      before anything is read. New in 0.23.1.
    """

    column: Optional[str]
    """The source column responsible, or ``None`` for a table-level condition.
    For ``"unsourced_destination_column"``, the destination column; for
    ``"dropped_source_column"``, the source column's name before ``rename``;
    for ``"ignored_type_override"``, the ``type_overrides`` key, or the
    destination column for one ``numeric_as_decimal`` would type."""

    count: int
    """How many values/rows tripped it. Aggregated per ``(kind, column)`` across
    the whole run, so a badly-legacy table yields one entry with a large count
    rather than millions of entries. ``0`` for a warning about the destination
    or the run's setup rather than about rows, such as those raised before
    anything is written: ``"unsourced_destination_column"``,
    ``"dropped_source_column"``, ``"recreated_destination"``,
    ``"non_replacing_incremental_target"`` and ``"ignored_type_override"``.
    A ``fail_on_warnings`` error leaves a count of ``0`` out."""

    sample: Optional[str]
    """A representative offending value where one was free to capture at the
    point of detection. ``None`` otherwise — an absent sample never means the
    count is uncertain."""

    message: str
    """Human-facing text, the same sentence written to the log. Not stable;
    match on ``kind``."""

class TransferResult:
    """Summary returned by :func:`sync`."""

    rows_read: int
    rows_written: int
    bytes_written: int
    rows_deleted: int
    """Destination rows deleted by this run: the window-scoped delete of
    ``delete_stale_in_window`` on a ClickHouse destination. ``0`` everywhere
    else — including for a *BigQuery* ``delete_stale_in_window``, which performs
    its delete inside the ``MERGE`` and reports only one combined affected-row
    count for the whole statement, leaving no way to attribute the delete
    portion. New in 0.15.0."""

    duration_secs: float
    read_secs: float
    """Cumulative time the source readers spent waiting on source rows — the
    awaits on the source stream itself, excluding decode, insert and
    backpressure. Summed across parallel readers, so with ``parallelism > 1``
    it can legitimately exceed ``stage_secs``; compare
    ``read_secs / parallelism`` against ``stage_secs`` to judge whether the
    source or the write path is the bottleneck.

    ``0.0`` for an HTTP API source (CleverTap/AppsFlyer/HttpApi): the timer
    instruments the PostgreSQL/MySQL/BigQuery/ClickHouse source streams, and API paging is
    bounded by per-request HTTP timeouts instead, so ``stage_secs`` covers the
    whole fetch-decode-insert loop there. New in 0.15.0."""

    stage_secs: float
    """Wall time of the streaming phase: reading, decoding and writing every row
    into the destination (or this run's staging table). New in 0.15.0."""

    promote_secs: float
    """Wall time of the promotion after streaming — the full-refresh swap, the
    incremental ``MERGE`` or insert-select, the window-scoped delete, and the
    watermark persist. On a BigQuery destination this is usually most of the
    run. New in 0.15.0."""

    new_watermark: Optional[str]
    warnings: List[TransferWarning]
    """Structured warnings, aggregated per ``(kind, column)`` and ordered
    most-affected first. Empty on a clean run. New in 0.15.0."""

    rows_written_failed_attempts: int
    """Rows that attempts which then failed had already written into the
    destination, before ``retry_max_attempts`` ran the transfer again.
    ``rows_written`` counts the successful attempt only. ``0`` when no retry
    followed a partial write. New in 0.20.7."""

class StateKey:
    """One incremental cursor in the state table, as :func:`state_keys` lists
    it. New in 0.20.7."""

    state_key: str
    """``state_key=``, or the ``source_table`` / ``source_query`` text it
    defaults to (stored in the table's ``source_table`` column)."""

    dest_table: str
    last_watermark: str
    """The cursor a sync reads: the newest row's."""

    last_run: str
    """When the newest row was written (UTC, as the destination renders it)."""

    state_rows: int
    """How many rows the key holds. :func:`compact_state` leaves one."""

class ReconcileResult:
    """What a :func:`reconcile_keys` diff found, and what it did about it."""

    source_keys: int
    """Distinct keys the source holds in the window."""

    dest_keys: int
    """Distinct keys the destination holds in the window."""

    orphan_keys: int
    """Keys the destination holds that the source no longer has — the drift."""

    missing_keys: int
    """Keys the source holds that the destination does not. Usually ordinary
    sync lag; a large number means the load itself is incomplete, which is a
    different problem from the one this repairs."""

    rows_deleted: int
    """Destination rows actually deleted. ``0`` unless ``delete=True``. Can
    exceed ``orphan_keys`` where the destination holds more than one row per key
    (an un-merged ``ReplacingMergeTree``, for one)."""

    orphan_sample: List[str]
    missing_sample: List[str]
    duration_secs: float

class ColumnDrift:
    """One column's drift, as :func:`reconcile_values` measured it (new in 0.20.9)."""

    column: str

    compared: int
    """Keys whose value in this column was compared: every compared key."""

    mismatched: int
    """Keys whose value differs. Includes the two NULL counts below."""

    null_in_dest_only: int
    """NULL in the destination where the source holds a value: what a sync
    leaves when it writes a column its source query doesn't carry. In a
    destination column that can't hold NULL, the value a NULL is stored as there
    counts as NULL: the column's ``DEFAULT``, else its type's default (``0``,
    ``''``, ``1970-01-01``)."""

    null_in_source_only: int
    """NULL in the source where the destination holds a value."""

    sample: List[str]
    """Up to ``sample_limit`` keys whose value differs, as text."""

class ValueReconcileResult:
    """What a :func:`reconcile_values` comparison found (new in 0.20.9)."""

    source_rows: int
    """Rows the source returned in the window."""

    dest_rows: int
    """Rows the destination returned in the window, after ``FINAL``."""

    compared_keys: int
    """Keys present exactly once on each side: the ones whose values were
    compared. Check it is not ``0`` before reading clean columns as a pass."""

    missing_keys: int
    """Keys in the source that the destination doesn't have."""

    orphan_keys: int
    """Keys in the destination that the source doesn't have."""

    duplicate_keys: int
    """Keys that appear more than once on either side. Their rows are left out
    of the comparison, since there is no telling which one is current."""

    columns: List[ColumnDrift]
    """One entry per compared column, in source column order."""

    skipped_columns: List[Tuple[str, str]]
    """``(column, reason)`` for each column on both sides that wasn't compared:
    a side's type can't be read, or the two types have no common one to compare
    in. Only when ``columns`` was left out; a named column like that raises."""

    duration_secs: float

def sync(
    # `bytes` is accepted privately: it is how quickhouse.from_pandas() hands an
    # already-serialized Arrow IPC stream to the engine. Not part of the public
    # API — use from_pandas() rather than building the bytes yourself.
    source: Union[Postgres, MySQL, BigQuery, ClickHouse, CleverTap, AppsFlyer, HttpApi, bytes],
    target: Union[ClickHouse, BigQuery, Csv],
    dest_table: str,
    *,
    source_table: Optional[str] = None,
    source_query: Optional[str] = None,
    state_key: Optional[str] = None,
    mode: str,
    watermark: Optional[str] = None,
    watermark_source_expr: Optional[str] = None,
    lookback_seconds: int = 0,
    lookback_ids: int = 0,
    seed_watermark: Optional[str] = None,
    skip_to_max: bool = False,
    advance_watermark: bool = True,
    key: Optional[Sequence[str]] = None,
    create_if_missing: bool = True,
    engine: Optional[str] = None,
    order_by: Optional[Sequence[str]] = None,
    partition_by: Optional[str] = None,
    primary_key: Optional[Sequence[str]] = None,
    merge_prune_partition_by: Optional[str] = None,
    merge_prune_key_range: bool = True,
    merge_prune_key_list_max: int = 0,
    delete_stale_in_window: bool = False,
    allow_full_refresh_shrink: bool = False,
    parallelism: int = 0,
    batch_rows: int = 100_000,
    batch_bytes: int = 4_194_304,
    insert_bytes: int = 33_554_432,
    max_memory_bytes: int = 536_870_912,
    max_memory_fraction: float = 0.0,
    partition_column: Optional[str] = None,
    partition_source_expr: Optional[str] = None,
    read_max_rows_per_sec: Optional[int] = None,
    read_idle_timeout_secs: int = 0,
    chunk_rows: Optional[int] = None,
    keyset_not_null: bool = False,
    retry_max_attempts: int = 1,
    fail_on_warnings: Optional[Union[Iterable[str], str]] = None,
    probe_max_cost: float = 50_000.0,
    read_window_rows: Optional[int] = None,
    window_target_secs: Optional[float] = None,
    windowed: bool = False,
    window_bounds: Optional[Tuple[int, int]] = None,
    column_transforms: Optional[Mapping[str, str]] = None,
    column_transform_types: Optional[Mapping[str, str]] = None,
    evolve_schema: bool = False,
    state_table_name: str = "_quickhouse_state",
    staging_suffix: str = "_quickhouse_tmp",
    application_name: str = "quickhouse",
    type_overrides: Optional[Mapping[str, str]] = None,
    rename: Optional[Mapping[str, str]] = None,
    include: Optional[Sequence[str]] = None,
    exclude: Optional[Sequence[str]] = None,
    not_null: Optional[Sequence[str]] = None,
    tinyint1_as_bool: bool = True,
    numeric_as_decimal: Optional[str] = None,
    on_progress: Optional[Callable[[Progress], None]] = None,
    validate: Optional[Callable[[StagedInfo], None]] = None,
) -> TransferResult:
    """Transfer one table from PostgreSQL, MySQL, BigQuery or ClickHouse into
    ClickHouse, BigQuery or CSV files.

    ``source`` may be a ``Postgres``, ``MySQL``, ``BigQuery`` or ``ClickHouse``
    connection descriptor; ``target`` may be a ``ClickHouse``, ``BigQuery`` or
    ``Csv`` one (the same ``BigQuery`` and ``ClickHouse`` classes work for
    either role — see their doc comments; ``Csv``, new in 0.21.0, is a
    destination only).
    Everything else about the call is identical regardless of which engines
    are used. Either ``source_table`` or ``source_query`` must be provided.
    For ``mode="incremental"``, ``watermark`` is required and only rows newer
    than the last recorded watermark are copied. In ``mode="full"`` the
    watermark is unused and ignored (cleared to ``None``), and the returned
    ``new_watermark`` is ``None``. ``mode="append"`` (HTTP API and DataFrame
    sources, and any source into a ``Csv`` destination) inserts each window's
    rows straight into the destination with NO merge/swap and no dedup — a
    bronze-landing write for when you run your own consolidation downstream;
    ``watermark`` drives the resume window and ``key`` is not required. A
    ``Csv`` destination stages an append and moves its parts in once every row
    is read, and refuses ``mode="incremental"``: see :class:`Csv`.

    If ``watermark`` allows NULL and any current row has one, a
    ``WHERE watermark > x`` predicate never matches it — that row is silently
    excluded from every incremental run, forever, even though the transfer
    still reports success. A PostgreSQL/MySQL/ClickHouse source logs a warning
    (with the row count) when this is detected; consider a non-nullable
    watermark, or a separate backfill of the ``NULL`` rows.

    ``watermark_source_expr`` (PostgreSQL/MySQL/ClickHouse sources only) is a raw SQL
    expression substituted for ``watermark`` when building the incremental
    filter and the boundary-max probe — the projected ``watermark`` output is
    left untouched. Needed when ``source_query`` computes ``watermark`` from
    an expression (a cast, a timezone shift, ...) rather than a bare
    pass-through of an indexed base-table column: the generated read is
    ``SELECT ... FROM (<source_query>) AS _src WHERE watermark > $1``, and
    that predicate binds to whatever ``source_query`` projects as
    ``watermark`` — if it's computed, no index on the underlying column can
    serve it, so every incremental run does a full scan regardless of table
    size. Have ``source_query`` additionally project the raw, indexed column
    under a second name (e.g. ``write_date AS write_date_raw``) and set
    ``watermark_source_expr="write_date_raw"``. It needs the ``MAX`` probe to
    run: when the probe is skipped as too costly (see ``probe_max_cost``), the
    cursor would be taken from the projected ``watermark`` values, a different
    domain from the filter, so the run is refused instead.

    ``partition_source_expr`` (new in 0.14.0; PostgreSQL/MySQL/ClickHouse sources only) is
    the same idea applied to parallel reads, and it is what makes
    ``parallelism`` mean anything for a custom query. Range partitioning needs a
    key column it can probe ``MIN``/``MAX`` on and bound with an indexable
    predicate; ``source_query`` hides that column behind its own projection, so
    such a transfer silently ran single-stream however large it was — and since
    a ``CAST`` can only live in ``source_query``, that covered most non-trivial
    tables. Have ``source_query`` project the raw, indexed key column under a
    second name (e.g. ``id AS id_raw``) and set
    ``partition_source_expr="id_raw"`` to fan out. ``None`` (default) keeps the
    old single-stream behaviour; with an explicit ``parallelism`` above 1 it raises a
    ``"parallelism_inert"`` warning (since 0.23.1; a log line before).

    Two costs: the ``MIN``/``MAX`` probe runs against the wrapped query rather
    than a base table (a single-table query flattens and still uses the index; a
    query with joins pays for one extra evaluation per run), and an expression
    that is missing or non-integer is a hard error rather than a silent
    fallback — an explicitly requested fan-out that quietly collapses to one
    stream is the bug this fixes.

    ``mode`` is **required** (changed in 0.15.0; it used to default to
    ``"full"``). ``"full"`` REPLACES the destination table wholesale, ``"incremental"``
    upserts on ``key=`` or ``watermark=``, and ``"append"`` inserts without
    deduplicating. The old default handed the most destructive of the three to
    anyone who did not think about the argument.

    ``allow_full_refresh_shrink`` (new in 0.15.0, full mode only) permits a swap
    that would leave the destination with FEWER rows than it had. A full refresh
    replaces the table wholesale — ClickHouse ``EXCHANGE TABLES``, BigQuery
    ``TRUNCATE`` + ``INSERT ... SELECT`` — and **neither is partition-aware**, so
    a run covering one partition destroys every other partition, atomically and
    with a success exit. ``False`` (default) makes that a hard error before the
    swap. Set ``True`` only when the source genuinely did lose rows; to add rather
    than replace, use ``mode="incremental"`` with ``key=`` or ``mode="append"``.

    **Experimental features** (may change without a major-version bump, and carry
    sharper edges — read their notes before relying on them):
    ``chunk_rows`` (keyset resumable reads; incremental only, and requires a
    unique NOT-NULL integer keyset column),
    ``BigQuery(write_method="storage_write")``, ``merge_prune_partition_by`` and
    ``delete_stale_in_window`` (both can insert duplicate keys or delete history
    if pointed at the wrong column), and ``column_transforms`` (injects raw SQL
    into the source ``SELECT``).

    ``validate`` is a data-quality gate: a ``callable(StagedInfo) -> None`` fired
    once after the per-run staging table is fully loaded but *before* it is
    promoted (swap / ``MERGE`` / insert). Raising from it aborts the promotion,
    drops staging, and fails the transfer — so rejected data never reaches the
    destination. ``sync()`` then raises the gate's own exception, unchanged (a
    :class:`quickhouse.ValidationFailed` keeps its ``.result``), with a note
    naming the transfer. Pass a :class:`quickhouse.Validation` to run a Great
    Expectations suite (``pip install quickhouse[quality]``), or any callable
    that raises to reject. Works in full-refresh and incremental mode into
    either destination —
    a ClickHouse incremental sync (which normally inserts directly) is
    transparently routed through a staging table when a gate is attached, then
    promoted via ``INSERT … SELECT``. Append mode and ``chunk_rows`` commit
    directly with no single staging table to gate, so they raise a clear error.

    ``lookback_seconds`` widens the tracked watermark's lower bound by this
    many seconds before filtering, so a run re-includes a trailing window of
    already-synced rows — catches late-arriving or edited rows that don't
    monotonically bump the watermark (e.g. a daily sync run with
    ``lookback_seconds=3 * 86400`` to safely reprocess the last 3 days).
    Requires ``key`` or ``order_by`` to be set (the destination's
    upsert/dedup replaces the re-synced overlap instead of duplicating it —
    see the dedup note below) and ``watermark`` to resolve to a date or
    timestamp column. For a BigQuery source, ``DATE``-typed watermarks have
    no sub-day granularity, so a sub-day ``lookback_seconds`` rounds *up* to
    a whole day. Default ``0`` disables lookback entirely (byte-identical to
    the plain watermark filter). When the cursor is taken from the rows read
    (see ``probe_max_cost``), a read of several statements that outlasts the
    lookback moves it back by the difference; for a ``DATE`` watermark, the
    day of a change, the lookback counts a day less (0.20.8).

    ``lookback_ids`` is the same overlap for an integer watermark (an
    auto-increment id, a sequence): the lower bound becomes ``cursor -
    lookback_ids`` (saturating at the column type's minimum), so each run
    re-reads the ids handed out up to that many below the cursor. An id is
    assigned at insert but visible only at commit, so a row whose transaction
    commits after a run has read past its id is otherwise skipped for good.
    Size it to at least the ids handed out during the longest write
    transaction; the overlap costs re-reading that many rows per run. Same
    requirements as ``lookback_seconds`` (incremental mode, ``key`` or
    ``order_by``), but ``watermark`` must resolve to an integer column, and the
    two are mutually exclusive. With a cursor taken from the rows read (see
    ``probe_max_cost``), a read of several statements moves it back by
    ``lookback_ids`` too. Default ``0`` disables it. New in 0.23.0.

    Incremental cursor control (all incremental-mode only):

    - ``state_key`` pins the identity of the persisted cursor in the internal
      ``_quickhouse_state`` table. By default the cursor is keyed by
      ``source_table`` (or the ``source_query`` text) + ``dest_table``. Set
      ``state_key`` to (a) keep the cursor stable when you edit a
      ``source_query``'s WHERE/SELECT — whose changed text would otherwise
      derive a new key and silently trigger a fresh full pull — and (b) give
      two syncs that share a ``dest_table`` but track different ``watermark``
      columns *distinct* cursors (they otherwise collide on one state row and
      clobber each other). Default ``None`` reproduces the pre-existing key
      exactly, so existing state is never orphaned.
    - ``seed_watermark`` / ``skip_to_max`` seed the cursor on the **first** run
      only (when no cursor is persisted yet), then self-retire. ``seed_watermark``
      is an explicit floor — the first run reads only rows past it.
      ``skip_to_max=True`` seeds to the source's current ``MAX(watermark)``,
      reading (almost) nothing — for when the destination already holds
      complete data from a prior/legacy pipeline and a full first pull would be
      a doomed waste. The two are mutually exclusive. Once a real watermark is
      persisted both are ignored, so they are safe to leave set.
    - ``advance_watermark=False`` reads and merges a window WITHOUT persisting
      (advancing) the cursor — the primitive a bounded backfill needs so it
      doesn't rewind the regular schedule. The computed watermark is still
      returned in ``TransferResult.new_watermark`` for observability but is not
      written to ``_quickhouse_state``.
    - ``chunk_rows`` reads the source in keyset-ordered chunks of this many rows,
      committing the cursor per chunk so a mid-read failure resumes instead of
      restarting — for very large tables on a source that cancels long queries
      (e.g. a hot-standby replica). **Incremental mode only**, and the keyset
      column (``partition_column`` else the first ``key``) must be a **unique,
      NOT NULL integer** (ties or NULLs would silently skip rows). Chunked mode
      is single-stream (``parallelism`` is ignored). ``None`` (default) = one
      read, as before. Not combinable with ``validate=`` or
      ``delete_stale_in_window``. A chunked read is never swept in key
      windows. A run that resumes reads up to the bound its interrupted run
      recorded with its last chunk, and saves that as the cursor, so a row in
      a chunk read before the interruption that changed since is read again
      by the next run. Past a marker that records none (written by 0.20.6,
      say) it keeps the committed cursor; a first run, which has none to
      keep, takes one from what it reads, as an uninterrupted read would
      (0.20.7).

      With ``source_query``, the keyset column's NOT NULL can't be read from a
      table constraint. On PostgreSQL it is accepted when the column is a
      plain reference to a NOT NULL table column and the query's plan has no
      outer join or grouping sets; on MySQL the query's result metadata says
      so directly. Anything else (a view, a keyset from the nullable side of a
      join) is refused unless you pass ``keyset_not_null=True``.
    - ``keyset_not_null=True`` asserts that ``chunk_rows``' keyset column
      never holds NULL, for a ``source_query`` quickhouse can't prove it for.
      A NULL key is silently skipped by the cursor, so a wrong assertion loses
      those rows. Only with ``chunk_rows`` and ``source_query``. New in 0.20.3.

      On a BigQuery destination each chunk is staged in its own table and
      merged into the destination before its cursor is committed, so a
      run is one ``MERGE`` per chunk. On a destination clustered by ``key``
      each ``MERGE`` scans about its own key range and the total stays close
      to one large ``MERGE``; on an unclustered one every ``MERGE`` scans the
      whole table, so cost grows with the number of chunks (the
      ``unclustered_merge_target`` warning says when). New in 0.20.2.

    Robustness & schema:

    - ``probe_max_cost`` (default ``50_000.0``, ``0`` disables) skips a
      setup-phase watermark probe when the query planner estimates it would
      cost more than this. An incremental run probes the watermark column
      before any data moves — ``MAX(watermark)`` for the snapshot bound, and on
      a nullable column ``count(*) WHERE watermark IS NULL`` for the
      completeness check. Served by an index both are trivial; unserved both
      are full sequential scans of the whole table, on *every* run. Measured on
      a 14.9 GB table with no index on the watermark: 56.65s and 57.19s, versus
      planner costs of 2.07 and 0.65 for the same probes on an indexed column.
      quickhouse asks with ``EXPLAIN`` (never ``ANALYZE`` — nothing is
      executed), which unlike an index lookup sees straight through a
      ``source_query``. When the ``MAX`` probe is skipped the cursor is taken
      from the rows actually read instead, which requires
      ``lookback_seconds > 0`` (``lookback_ids > 0`` for an integer watermark). Cost units are each engine's own and mean
      nothing absolute; the default separates the two measured populations.
      A skipped ``MAX`` is reported as ``"unindexed_watermark"``, and a
      skipped count as ``"null_check_skipped"``. With both ``source_table``
      and ``source_query`` set, a ``MAX`` too costly through the query is
      probed on the table instead: it bounds the read, and the cursor is the
      largest watermark the read returned (0.20.7).
    - ``read_window_rows`` (default ``None``) caps the width of a **windowed
      read** (a runaway guard, not the governor \u2014 see ``window_target_secs``): when
      the watermark column has no usable index, the read is swept in bounded
      key ranges (``key > lo AND key <= hi``) instead of attempted in one pass.
      On a hot standby a read longer than ``max_standby_streaming_delay`` is
      cancelled with ``SQLSTATE 40001``, and retrying cannot converge because
      every attempt restarts the same scan against the same window \u2014 measured
      on a real replica, reads of this shape took 75-162s and several never
      completed in three attempts. A window bounds the *key range examined*,
      not the rows returned, so with an index on the key its duration is
      predictable whatever the rest of the WHERE selects; a window cancelled
      anyway is retried at half the width. One cancelled in under a quarter
      of ``window_target_secs`` wasn't too wide (a standby replaying a
      conflicting WAL record cancels every statement, however short), so it
      is retried at the same width; every retry waits first (0.5s, doubling
      per cancel in a row, up to 5s), and a window at the narrowest width is
      retried 5 times before the transfer fails. This activates automatically from
      the same planner-cost probe as ``probe_max_cost``, or on request (see
      ``windowed``); the setting only sizes it. Note the whole key space is
      still swept, so the total work is unchanged \u2014 the gain is that the
      run *completes*.
    - ``window_target_secs`` (default ``5.0``) is what one window should take;
      the sweep re-sizes itself after every window to converge on it. Keep it
      well under the standby's ``max_standby_streaming_delay``. Raising it buys
      little \u2014 the scan work is fixed \u2014 while shifting the whole duration
      distribution, tail included, toward the cancellation limit. What costs
      time is a cancelled window, whose work is thrown away and redone:
      measured, 21 cancellations accounted for ~420s of a 2603s sweep. Measured on one table: p50 3.2s, p90 9.6s,
      max 82s, all at the same target.
    - ``windowed=True`` sweeps the read in key windows whatever the probes
      cost. On its own the sweep switches on only when ``MAX(watermark)`` is
      too costly, and a read can be long for other reasons: a bounded backfill
      on an indexed primary key (``watermark="id"``,
      ``advance_watermark=False``) has a cheap probe, so it was read in one
      pass, which a hot standby cancels on every retry once it outlives
      ``max_standby_streaming_delay``. The window key is ``partition_column``,
      else the first ``key``: an integer column the transfer reads
      untransformed, or the run is refused rather than read in one pass. Its
      ``MIN``/``MAX`` are probed, on ``source_table`` when it is set, unless
      ``window_bounds`` gives them. Incremental mode, PostgreSQL and MySQL
      sources only. The sweep is single-stream, so ``chunk_rows``,
      ``partition_source_expr`` and a ``parallelism`` above 1 are refused.
      Within one ``sync()`` call, a retry (``retry_max_attempts``) resumes the
      sweep after the last window whose rows landed, at that width and under
      the same upper bound, except with ``archive=`` or into a CSV
      destination. A new call doesn't resume: a run that fails reads its range
      again from the start, where ``chunk_rows`` resumes after its last chunk
      (but reads every chunk at the same size, and each cancelled one costs a
      whole-transfer retry out of ``retry_max_attempts``). New in 0.20.9.
    - ``window_bounds=(lo, hi)`` sweeps the keys from ``lo`` to ``hi``,
      inclusive, instead of probing for them, and implies ``windowed=True``.
      New in 0.20.9.
      They are the range the run reads: a row whose key is outside them, or
      ``NULL``, isn't read. So they need ``advance_watermark=False`` (the
      cursor a run computes is the source's ``MAX(watermark)``, past rows
      outside the range it never read) and can't be combined with
      ``delete_stale_in_window``. A bounded backfill, with a ``state_key`` of
      its own so the schedule's cursor isn't its lower bound::

          quickhouse.sync(src, dst, dest_table="orders", source_table="orders",
                          mode="incremental", watermark="id", key=["id"],
                          advance_watermark=False, state_key="orders:backfill",
                          window_bounds=(1, 50_000_000))
    - ``retry_max_attempts`` (default ``1`` = no retry) re-runs the whole
      transfer on a *transient source* error — PostgreSQL hot-standby recovery
      conflict / statement cancel, MySQL server-gone-away / lock-wait / deadlock /
      interrupted query / ``MAX_EXECUTION_TIME``. Each retry starts clean
      (fresh staging; cursor advances only on success), except a windowed
      read's (see ``read_window_rows``): its retry resumes the sweep after the
      last window whose rows landed, keeping the failed attempt's staging
      table and upper watermark bound, unless the retry's read differs (its
      filter, upper bound, columns or target) or the transfer archives
      (``archive=``) or writes CSV, which start clean.
      Sink/write blips are retried separately and always. What a failed
      attempt already inserted is inserted again, so for a ClickHouse
      incremental into an engine that keeps duplicates (a ``MergeTree`` other
      than ``ReplacingMergeTree``) each attempt is staged and moved into the
      destination at the end; elsewhere a retry after a partial write raises
      ``"retried_after_partial_write"`` and counts the rows in
      ``rows_written_failed_attempts`` (0.20.7).
    - ``fail_on_warnings={"collapsed_bool", ...}`` fails the run on those
      :class:`TransferWarning` kinds, checked before each step that makes
      anything permanent: before a full refresh's swap, before an incremental
      ``MERGE`` or insert-select, before the cursor is saved, and before each
      ``chunk_rows`` chunk is committed. Stopped before its ``MERGE`` or swap
      the destination is untouched; an incremental that inserts straight into
      ClickHouse has written its rows, but the cursor isn't saved, so the next
      run reads the same range again. The error names the kind, the column, the
      count and what was left in place. An unknown kind is an error. New in
      0.20.7. A kind counted while reading, such as ``"null_key"`` or
      ``"null_defaulted"``, is checked
      at the first of those steps after the read; an append, which writes as
      it reads and saves its cursor first, is checked after both.
    - ``column_transforms={col: "<SQL expr>"}`` applies a per-column SQL value
      transform in the source SELECT (e.g. ``{"amt": "ROUND(amt, 9)"}``,
      ``{"ts": "ts AT TIME ZONE 'UTC'"}``) over ``source_table=`` — so range
      partitioning is preserved (unlike ``source_query=``). It changes the
      value, not the resolved decode type or the declared destination type on
      its own — pairing it with ``type_overrides`` changes the *declared
      destination* type string but still not what this crate decodes the
      wire bytes as. If the transform changes the actual type (e.g. casting a
      boolean to text), also set ``column_transform_types={col: "<Arrow
      type>"}`` — one of ``"Boolean"``, ``"Int16"``, ``"Int32"``, ``"Int64"``,
      ``"UInt32"``, ``"Float32"``, ``"Float64"``, ``"Utf8"``, ``"Binary"``,
      ``"Date32"`` — so decoding follows the transform instead of the
      source's own type (a config error if set without a matching
      ``column_transforms`` entry). A datetime or decimal type change should
      still go through ``type_overrides`` alone (see below), which already
      carries the extra timezone/precision info those need. Not supported for
      a BigQuery source.
    - ``evolve_schema=True`` adds a column to the existing destination (as
      Nullable) when the source has one the destination lacks. ADD-only —
      never drops or retypes a column. Without it a ClickHouse destination
      leaves such a column out of every row and raises
      ``"dropped_source_column"`` (0.20.10), and a BigQuery one fails the
      write. Also needed
      for ``mode="full"`` against an *existing* destination to pick up a
      genuinely new source column: full-refresh staging now mirrors the
      destination's actual DDL (see the note under ``engine``/``order_by``
      below) rather than silently rebuilding it, so a new column is evolved
      in rather than included for free.
    - ``not_null=[...]`` forces these destination (post-``rename``) columns
      ``NOT NULL`` in DDL generated from scratch, regardless of the source's
      own resolved nullability. A ``key``/``order_by``/``primary_key`` column
      is already forced non-nullable (ClickHouse rejects a nullable sort key
      outright); this covers a column used *only* in ``partition_by``'s
      expression (e.g. ``toYYYYMM(create_date)``), which isn't otherwise
      covered — if the source reports it nullable (every BigQuery column not
      explicitly ``REQUIRED``), the generated ``Nullable(...)`` partition key
      is then rejected by ClickHouse. Only affects DDL generated *before* a
      destination table exists — see the ``engine``/``order_by`` note below
      for how an existing table's nullability is otherwise handled. A NULL
      read in such a column, or in an ``order_by``/``primary_key`` one that
      isn't a ``key``, is written as the column type's default and counted as
      ``"null_defaulted"`` (0.20.13; before, a database source failed the
      write).
    - A decimal column that declares its precision (PostgreSQL
      ``numeric(P, S)``, MySQL ``DECIMAL(P, S)``, ``P <= 38``) lands as the
      exact ``Decimal(P, S)`` by default, for a table or column created fresh
      and for a column that is already a decimal. A column the destination
      already holds as ``Float64`` keeps that type, and on BigQuery a type past
      ``NUMERIC``'s 9 fractional or 29 integer digits stays ``FLOAT64``. An
      unconstrained PostgreSQL ``numeric`` and a BigQuery ``NUMERIC`` stay
      ``Float64``.
    - ``numeric_as_decimal="Decimal(38, 9)"`` decodes **every**
      arbitrary-precision decimal source column (PostgreSQL ``numeric``, MySQL
      ``DECIMAL``, BigQuery ``NUMERIC``) exactly, unconstrained ones included,
      instead of through the lossy ``Float64`` round-trip that turns a stored
      ``32.9`` into ``32.89999999999999``. Equivalent to writing
      ``type_overrides={col: "Decimal(38, 9)"}`` for each of them. A per-column
      ``type_overrides`` entry still wins. It changes the destination column
      type, so against an already-created ``Float64`` column you'd be writing a
      decimal into a float. Pick the scale for the column's real range: a value
      that doesn't fit is coerced to ``NULL`` (counted and warned about).
      ``P > 38`` needs ``Decimal256``, which isn't supported yet.
      ``numeric_as_decimal="Float64"`` restores the old mapping for every
      decimal column, declared precision or not.

      .. versionchanged:: 0.20.1
         Declared-precision decimals map to ``Decimal(P, S)`` by default.
    - ``tinyint1_as_bool=False`` (MySQL sources) reads a ``tinyint(1)`` column
      as the integer it is (``Int8``, or ``UInt8`` when UNSIGNED) rather than as
      a boolean. MySQL's ``BOOL`` is an alias for ``tinyint(1)``, so display
      width is the only signal available, and the default follows that
      convention — but schemas that don't (Odoo, for one) store genuine small
      integers there, and every non-zero value then lands as ``1``. Left at
      ``True``, any value outside ``{0, 1}`` is now counted and warned about at
      the end of the read. ``type_overrides`` cannot fix this after the fact:
      the value is flattened by the boolean decoder before the destination type
      matters.

    ``engine``/``order_by``/``partition_by``/``primary_key``/``key`` are
    interpreted per destination: for ClickHouse they drive `MergeTree`-family
    DDL as before; for BigQuery, ``engine`` is ignored, ``partition_by`` must
    be a bare date/timestamp column name, and ``order_by``/``key`` become
    clustering columns (at most 4 total — see ``BigQuery``'s doc comment).
    They only take effect building DDL *from scratch* (the destination table
    doesn't exist yet). Against an *already-existing* destination, staging
    (in ``mode="full"``, and in ``mode="incremental"`` for a BigQuery
    destination, which stages for its ``MERGE``) clones that table's actual
    engine/``ORDER BY``/``PARTITION BY``/nullability rather than recomputing
    them from these arguments — so omitting (or disagreeing with) them no
    longer silently changes an existing table's structure, or drifts staging
    away from types the table was actually created with. To deliberately
    change an existing table's DDL, drop it first (or run a manual migration)
    so quickhouse creates it fresh from these arguments.

    Incremental-mode dedup of an updated row (same key, newer watermark)
    differs by destination: ClickHouse dedupes lazily via
    ``ReplacingMergeTree`` at merge time; BigQuery has no engine-level
    equivalent, so writes are staged then upserted via a ``MERGE`` statement
    matched on ``key`` — which is therefore **required** for BigQuery when
    ``mode="incremental"`` (unlike everywhere else it's optional). This bills
    for bytes scanned in both tables (unlike the free ``insertAll`` path used
    for full-refresh), but is naturally idempotent: a crashed/retried
    incremental run re-applies the same key-matched rows rather than
    duplicating them.

    By default that ``MERGE`` full-scans the destination table every run (it
    joins on ``key`` only), which on a large partitioned table bills the whole
    table to upsert a few delta rows. ``merge_prune_partition_by="<col>"``
    bounds the destination to the staging batch's range on ``<col>`` so
    BigQuery reads only the touched partitions. **Only safe when ``<col>`` is
    immutable per ``key``** (its value never changes across updates to a row)
    and it is the table's partition column — e.g. a ``created_at``/inserted-at
    column. Do **not** use a ``updated_at``/updated-at column: an updated row's
    new value points at a different partition than the existing row, so pruning
    would miss it and INSERT A DUPLICATE KEY instead of updating (the classic
    merge-filter dup bug). quickhouse can't detect mutability — this is a
    deliberate per-table opt-in. Default ``None`` keeps the safe full scan.

    ``merge_prune_key_range`` (new in 0.14.0, default ``True``) additionally
    bounds that scan to the staging batch's ``[MIN, MAX]`` on the merge ``key``
    itself. Unlike the knob above this needs no immutability contract and is on
    by default, because it is a tautology rather than an assumption: a
    destination row can only match by holding a staging row's exact key value,
    which is inside that batch's own range by construction, so no configuration
    exists in which it changes which rows merge. It pays off when the table is
    clustered by the merge key — what quickhouse's own generated DDL does — and
    otherwise costs one small query against the staging table to resolve the
    bounds. Ignored when ``delete_stale_in_window`` is set, where narrowing the
    ``ON`` clause would quietly reduce "replace this window" to "replace this
    key range". Set ``False`` to restore the unbounded join.

    .. versionchanged:: 0.14.1
       Both prunes now paste the resolved ``[MIN, MAX]`` into the statement as
       literals. 0.14.0 emitted them as subqueries over the staging table, which
       BigQuery rejects inside a join predicate (``Unsupported subquery with
       table in join predicate``) when it analyses the query — so every
       BigQuery ``MERGE`` failed, whatever the data. If you worked around it
       with ``merge_prune_key_range=False``, the override is no longer needed.

    ``merge_prune_key_list_max`` (new in 0.15.0, default ``0`` = off) is the
    tighter form of the same tautology. When the staging batch holds at most
    this many distinct merge-key values, the bound becomes that exact key *list*
    (``T.k IN (v1, v2, ...)``) instead of a ``[MIN, MAX]`` range. Both are safe
    for the same reason and neither can change which rows merge; they differ in
    how well they *bind*. A range prunes in proportion to how tightly the
    changed keys cluster — narrow on an append-only table, useless on one whose
    rows are updated after insert (a user profile, an order status, a voucher
    redemption), where the delta is scattered across the whole key space and
    ``[MIN, MAX]`` covers nearly everything. A key list does not degrade that
    way. Costs one extra small query per merge; if the batch turns out to hold
    more distinct keys than the limit the list is abandoned and the range bound
    is used, so the ceiling really is a ceiling on statement size. Single-column
    ``key`` only, and ignored under ``delete_stale_in_window`` for the same
    reason the range bound is.

    quickhouse also **warns** (as a ``TransferWarning`` with kind
    ``"unclustered_merge_target"``, new in 0.15.0) when it MERGEs into a
    destination that is not clustered by the merge key — there the key bound
    cannot prune anything and every run scans the whole table, which is
    invisible from the caller's side until it shows up on a bill.

    ``delete_stale_in_window=True`` (incremental only) additionally DELETEs
    destination rows inside the merged window that are absent from the source
    pull — "replace this window", and a NULL merge key nets to a replace instead
    of duplicating. **This is the only way an ordinary sync converges with a
    source that hard-deletes rows**; without it a deleted row has no watermark
    to move, so it never reaches the destination again and stays there forever.
    It **requires** ``merge_prune_partition_by`` (the DELETE is scoped to that
    column's staging ``[MIN, MAX]`` range); without a window bound it would
    delete the entire destination history outside the batch, so it is a hard
    config error.

    It also **requires** ``watermark`` to be the ``merge_prune_partition_by``
    column, and refuses a ``watermark_source_expr``; both are config errors.
    The DELETE takes every row in the window the batch doesn't hold, so the
    batch must hold every source row in the window. A read on the window
    column does: it returns every row past ``cursor - lookback_seconds`` there.
    A read on an update watermark such as ``write_date`` holds only the rows
    that changed, and the DELETE would take the unchanged rows between them,
    which the source still has. The safe set-up is ``watermark`` set to the
    window column, a ``lookback_seconds`` that covers how long a row can still
    change or be deleted, and a ``state_key`` of its own. A DataFrame source is
    exempt, since nothing filters its read: the frame must hold the whole
    window itself.

    .. versionchanged:: 0.15.0
       Supported for a **ClickHouse** destination as well as BigQuery. BigQuery
       expresses it as a ``WHEN NOT MATCHED BY SOURCE`` clause inside the same
       ``MERGE``, so it is atomic with the upsert but reports no separate
       deleted-row count. ClickHouse runs a lightweight ``DELETE FROM dest
       WHERE <window> AND key NOT IN (SELECT key FROM staging)`` just before the
       staged rows are promoted — which forces the run to stage (ClickHouse
       incremental otherwise inserts directly), is *not* atomic with the insert,
       and reports the exact count on ``TransferResult.rows_deleted``.

    To *measure* drift against a source without repairing it — including outside
    any sync, on its own schedule — see :func:`reconcile_keys`.

    Internal names (defaults preserve prior behavior): ``state_table_name``
    (default ``_quickhouse_state``) is quickhouse's watermark/chunk-cursor
    bookkeeping table, created inside the destination — override it for
    table-naming policies (a cursor persisted under the old name isn't found
    after a rename, so treat a change as a first run). ``staging_suffix``
    (default ``_quickhouse_tmp``) names the per-run staging table. And
    ``application_name`` (default ``quickhouse``) is the PostgreSQL
    ``application_name`` announced to the source, visible in
    ``pg_stat_activity``.

    Memory vs. batch sizing:

    - ``batch_rows`` / ``batch_bytes`` control how big each individual Arrow
      batch is — the *decode* granularity.
    - ``insert_bytes`` (new in 0.14.0, default 32 MiB) controls how much is sent
      per insert: decoded batches accumulate until they reach it, then go out as
      one request. Previously every batch was its own insert, so ``batch_bytes``
      silently set both — at its 4 MiB default a 19.4M-row table meant 900+
      round-trips and 900+ new ClickHouse parts, against ClickHouse's own
      guidance of fewer, larger inserts (part count drives background merge
      work, which on Cloud competes with query memory). ``0`` restores
      one-insert-per-batch.
    - ``max_memory_bytes`` is the hard ceiling on *total* in-flight batch
      memory across all partitions and all uploads currently in flight,
      measured against each batch's real Arrow allocation. Decoding overlaps
      with concurrent uploads and blocks (backpressure) when this ceiling is
      reached, so batch memory stays bounded regardless of ``parallelism`` or
      row width. Each stream also has working memory outside the ceiling
      (decode buffers, the insert being serialized), so process RSS still
      grows with ``parallelism``. Default 512 MiB; ``0`` disables the ceiling
      (unbounded). Raising
      ``insert_bytes`` does not raise this: batches still hold reservations while
      they accumulate, and the destination serializes its payload incrementally
      rather than buffering it whole.
    - ``max_memory_fraction`` (new in 0.14.0) sets that ceiling as a fraction of
      the memory this process is actually allowed — read from the cgroup limit
      where there is one, so four containers sharing a VM each size against
      their own 4 GiB rather than the host's 16. ``0.0`` (default) uses
      ``max_memory_bytes`` verbatim. If the host won't report a limit (notably
      off Linux), ``max_memory_bytes`` is kept as configured rather than
      silently becoming unbounded.
    - ``parallelism`` now defaults to ``0``, meaning "derive from the host"
      (CPUs available to this process, container quota included), instead of a
      fixed ``4``.

    Being gentle to a small source database:

    - ``read_max_rows_per_sec`` caps how many source rows are pulled per
      second, summed across *all* parallel partitions (a global limiter, not
      per-connection). After each batch is read the reader pauses to hold the
      aggregate rate at this ceiling; because ``COPY``/streaming results only
      produce as fast as the client consumes, that pause pushes back on the
      server-side scan itself, so the source does proportionally less work —
      not just quickhouse. ``None`` (default) reads as fast as possible.
      Applies to the PostgreSQL, MySQL and ClickHouse sources; ignored for a
      BigQuery source (its read path is a separately-metered managed API). For the lightest
      possible footprint on a small instance, combine a modest
      ``read_max_rows_per_sec`` with ``parallelism=1`` (one connection, one
      scan), ``mode="incremental"`` (reads only new rows, not the whole
      table), and a ``statement_timeout_secs`` on the ``Postgres``/``MySQL``
      connection. The Postgres connection also reports itself as
      ``application_name = 'quickhouse'`` so the export is visible (and
      killable) in ``pg_stat_activity``.

    Timeouts — which knob means what:

    - ``statement_timeout_secs`` (on the ``Postgres``/``MySQL`` descriptor) is a
      **server-side ceiling on the whole transfer**, despite its name. quickhouse
      streams the source result set straight into the destination, so the
      statement producing it stays open from the first row read to the last one
      written, and the server counts read + decode + destination write +
      backpressure against it. A sub-second source scan can be cancelled here
      purely because the *destination* was slow, and it is reported as a source
      error (``57014 canceling statement due to statement timeout``), which
      sends an operator hunting for a slow query and a missing index that do not
      exist. Retries cannot rescue it either: every attempt restarts from zero
      against the same ceiling, so a table that crosses the line fails every
      attempt.
    - ``read_idle_timeout_secs`` (new in 0.15.0, default ``0`` = off) is the
      thing the name above suggests: fail when **no source rows arrive** for
      that long. The timer wraps the awaits on the source stream and nothing
      else, the wait for a statement's first row included (a stall before it,
      on a lock or in a slow function, counts as idle time and toward
      ``read_secs``), so time spent decoding, inserting, or blocked on the
      memory budget does not count toward it — a slow destination cannot trip
      it, which is what makes it safe to set tightly. A genuinely hung source
      does trip it, and the resulting error is classified transient so
      ``retry_max_attempts`` retries the whole transfer. Applies to the
      PostgreSQL, MySQL, BigQuery and ClickHouse source reads; API sources are
      paced by their own per-request HTTP timeouts. (For a ClickHouse source
      it measures the gap between response chunks rather than between rows —
      the same thing at any
      meaningful scale, since a block is flushed as it is produced.) Setting this lets ``statement_timeout_secs`` go back to being
      sized for the source database — a guard against a runaway scan — rather
      than for the destination's worst day.

    Datetime/timezone handling:

    - MySQL ``DATETIME``/``TIMESTAMP`` map to a UTC-aware timestamp — BigQuery
      ``TIMESTAMP``, ClickHouse ``DateTime64(6, 'UTC')`` — reading the
      wall-clock value as UTC (the same instant the legacy pandas/``to_gbq``
      path stored, and what an existing BigQuery ``TIMESTAMP`` column expects).
      To land a column as a naive BigQuery ``DATETIME`` (or ClickHouse
      ``DateTime64(6)``) instead, opt out per-column with
      ``type_overrides={"col": "DATETIME"}``; this flips the actual wire
      encoding, not just the declared destination type, so it works on the
      Storage Write path too. PostgreSQL keeps the distinction from the source
      type: ``timestamptz`` → UTC-aware, ``timestamp`` → naive.
    """
    ...

def _read(
    source: Union[Postgres, MySQL, BigQuery, ClickHouse, CleverTap, AppsFlyer, HttpApi],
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
    on_progress: Optional[Callable[[Progress], None]] = None,
) -> Tuple[List[bytes], TransferResult]:
    """Private: the engine behind :func:`quickhouse.read` (new in 0.23.0).

    Returns the table read as Arrow IPC streams, one batch each (one holding
    only the schema when no rows matched), and the transfer's result. Use
    :func:`quickhouse.read`, which opens them into one ``pyarrow.Table``.
    """
    ...

def compact_state(
    target: Union[ClickHouse, BigQuery, Csv],
    *,
    state_table_name: str = "_quickhouse_state",
) -> int:
    """Delete every state-table row that isn't the newest for its
    ``(state_key, dest_table)``, and return how many were deleted. New in
    0.20.7.

    Every incremental run appends a cursor row and nothing removes old ones.
    On ClickHouse the table is a ``ReplacingMergeTree`` that merges them away
    in the background (this runs ``OPTIMIZE ... FINAL``); on BigQuery it only
    grows, one row per run, per chunk with ``chunk_rows``, so every cursor
    read scans more. The cursor each sync reads is the newest row's, so it is
    the same afterwards, and a sync that writes during the compaction only
    adds a newer row: safe to run between syncs.

    A :class:`Csv` destination's state file holds one entry per cursor, so
    there is nothing to compact and this returns ``0`` (0.21.0).
    """
    ...

def state_keys(
    target: Union[ClickHouse, BigQuery, Csv],
    *,
    state_table_name: str = "_quickhouse_state",
    idle_days: Optional[int] = None,
) -> List[StateKey]:
    """Every key in the state table with its newest cursor and when it was
    written, oldest first. With ``idle_days``, only the keys no sync has
    written in that many days: a renamed ``state_key`` leaves its old rows
    behind for good, which is what these usually are. New in 0.20.7.

    For a :class:`Csv` destination it lists the entries of
    ``<path>/<state_table_name>.json``, each with ``state_rows`` 1 (0.21.0).
    """
    ...

def reconcile_keys(
    source: Union[Postgres, MySQL, ClickHouse],
    target: Union[ClickHouse, BigQuery],
    dest_table: str,
    *,
    key: str,
    source_table: Optional[str] = None,
    source_query: Optional[str] = None,
    window: Optional[str] = None,
    dest_window: Optional[str] = None,
    delete: bool = False,
    max_delete_keys: int = 0,
    sample_limit: int = 10,
) -> ReconcileResult:
    """Diff a source table's keyset against a destination's, and optionally
    delete the rows the source no longer has. New in 0.15.0.

    An incremental sync is insert-and-update only. It finds rows whose watermark
    moved and upserts them; a row the source *deleted* has no watermark to move,
    so nothing about it ever reaches the destination again and it stays there
    forever. For any source that hard-deletes as a matter of routine — an ERP
    cancelling a reservation, a queue draining, a "soft delete" that is really a
    ``DELETE`` — the destination drifts, one-directionally, without bound.

    The drift also hides well. It is lopsided: a measured production table
    carried +1.30% phantom rows against +0.0168% on a quantity sum, so every
    COUNT-based model over-reported materially while every SUM-based one looked
    fine. Row counts alone will not tell you your exposure.

    ``delete_stale_in_window`` on :func:`sync` prevents the drift going forward,
    inside a sync, for the window that sync touched. This is the other half: it
    answers "how far apart are these two right now?" for an arbitrary window, on
    its own schedule, and repairs the difference only when asked. Measuring is
    the part worth running continuously; deleting is the part worth approving.

    ::

        r = quickhouse.reconcile_keys(
            src, dst, dest_table="stock_move_line_fki",
            source_table="stock_move_line",
            key="id",
            window="create_date >= '2026-07-01' AND create_date < '2026-08-01'",
        )
        print(r.orphan_keys, r.missing_keys)   # measure
        if r.orphan_keys and r.orphan_keys < 50_000:
            quickhouse.reconcile_keys(..., delete=True, max_delete_keys=50_000)

    :param key: The identifying column, present on both sides under the same
        name. **Single column, and realistically an integer or string.** Both
        sides render their keys as text so the diff can be a set comparison, and
        the two renderings only agree for types with one obvious text form. An
        integer id round-trips exactly; a timestamp does not (PostgreSQL writes
        ``2026-08-30 12:00:00+00``, ClickHouse writes ``2026-08-30 12:00:00``)
        and every key would read as drift in both directions. That
        total-mismatch shape is detected and refused rather than acted on, but
        pick a sane key and it never arises.
    :param window: SQL predicate bounding the source read, in the source's
        dialect. ``None`` reads the whole table — fine for measuring a small one,
        but both keysets are held in memory, so bound anything large.
    :param dest_window: The same bound for the destination, in the
        *destination's* dialect. Defaults to ``window``, which is right whenever
        the destination mirrors the source's column names.
    :param delete: Delete the orphans. Default ``False`` — measure only.
        Requires a window: an unbounded delete would remove every destination
        key the source does not hold at this instant, which is a full refresh
        with a race in it, not a reconcile.
    :param max_delete_keys: Refuse to delete when the orphan count exceeds this
        (``0`` = no ceiling). A reconcile is only as good as its window; this is
        the blunt guard against a predicate that means something different on
        each side. Set it to a few times the drift you actually expect.
    :param sample_limit: How many orphan/missing keys to carry back as samples.
        The counts are exact regardless.

    Sources: PostgreSQL, MySQL and ClickHouse. A BigQuery source is rejected (it
    is normally itself a mirror rather than the system of record), as is an HTTP
    API source (no keyset query to diff against). Destinations: both ClickHouse
    and BigQuery; a :class:`Csv` destination raises (not supported).
    """
    ...

def reconcile_values(
    source: Union[Postgres, MySQL, ClickHouse],
    target: ClickHouse,
    dest_table: str,
    *,
    key: str,
    window: str,
    source_table: Optional[str] = None,
    source_query: Optional[str] = None,
    dest_window: Optional[str] = None,
    columns: Optional[List[str]] = None,
    tolerance: Union[float, Mapping[str, float], None] = None,
    sample_limit: int = 10,
) -> ValueReconcileResult:
    """Compare the values a destination holds with its source's, column by
    column, over a key window. Measures only.

    :func:`reconcile_keys` sees rows the source deleted. It can't see value
    drift, where the same keys exist on both sides but a column differs, and
    that leaves every count-based check green: counts match while values rot.
    In one production case a ``source_query`` missing columns the destination
    already had made every incremental run write them as NULL, for two months,
    on 26 tables. A per-column ``null_in_dest_only`` count flags that directly.

    ::

        r = quickhouse.reconcile_values(
            src, dst, "account_move",
            source_table="account_move",
            key="id",
            window="id > 41000000",
            tolerance={"amount_total": 0.01},
        )
        for c in r.columns:
            if c.mismatched:
                print(c.column, c.mismatched, c.null_in_dest_only, c.sample)

    Both sides are read through quickhouse's own readers, the decoders a sync
    uses, and compared as typed values, never as text:

    - **Integers and decimals** compare exactly, across widths and scales.
      Anything with a **float** on either side compares as a double: equal when
      both are the same double, or within ``tolerance``. ClickHouse truncates a
      float written into a ``Decimal`` column (0.29 lands in ``Decimal(15, 2)``
      as 0.28), so such a column reports every truncated value unless its
      tolerance covers one step (``0.01`` there).
    - **Datetimes** compare as instants, whatever timezone either side's type
      names, at the destination column's precision: a ``DateTime`` holds whole
      seconds, so a source's microseconds aren't drift there.
    - A ``Bool`` destination compares a source integer by its truth, so MySQL's
      ``tinyint(1)`` matches a ``Bool`` column that way and a ``UInt8`` one by
      value. ``LowCardinality(T)`` and ``Nullable(T)`` compare as the ``T`` they
      wrap.
    - A destination column that can't hold NULL stores a NULL as its
      ``DEFAULT``, or its type's default (``0``, ``''``): that matches a source
      NULL, and over a source value it counts as ``null_in_dest_only``.
    - The destination is read with ``FINAL`` where its engine merges rows (a
      ``ReplacingMergeTree`` holds several rows per key until it merges). A
      ClickHouse ``source_table`` is read as a sync reads it, by the source
      descriptor's ``final``. A key that still appears more than once, on
      either side, is counted in ``duplicate_keys`` and left out.

    :param key: The identifying column, present on both sides under the same
        name. Matched by typed value, so an ``int4`` key matches an ``Int64``
        one. A float key is refused.
    :param window: SQL predicate bounding the source read, in the source's
        dialect, e.g. ``"id > 41000000"`` for the newest keys. Required: both
        sides' rows are held in memory.
    :param dest_window: The same bound in ClickHouse's dialect. Defaults to
        ``window``.
    :param columns: Columns to compare, present on both sides under the same
        name. Default: every column the two share, by exact name. A shared
        column whose types can't be compared is then skipped and listed in
        ``skipped_columns``; one named here raises instead.
    :param tolerance: Absolute tolerance for numeric columns: one number for all
        of them, or ``{column: number}`` for the ones named. Default exact.
    :param sample_limit: How many keys to keep per column as samples. The
        counts are exact regardless.

    Sources: PostgreSQL, MySQL and ClickHouse. Destination: ClickHouse; a
    BigQuery destination raises (not supported yet), and so does a
    :class:`Csv` one. Comparing per window by
    hashing, to make a whole-table check cheap enough to schedule, and
    ``repair=True``, which re-syncs only the keys that differ, come next.

    .. versionadded:: 0.20.9
    """
    ...

def version() -> str: ...
