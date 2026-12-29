# ClickHouse

A ClickHouse destination writes through the HTTP interface with streaming
compressed inserts. The DDL knobs it accepts are on the
[Destinations index](index.md#destination-ddl).

The same class is also a [source](../sources/databases.md#clickhouse-as-a-source);
`compression`, `archive` and `insert_dedup_token` below are write-path only and
are ignored in that role — an `archive` set there raises an
`ignored_source_archive` warning rather than writing anything. The other way
round, `final` is read-path only and does nothing on a destination.

## Insert compression

`compression=` picks how each insert body is compressed on the way to the
server. Choose it by what limits the link, since compression trades CPU for
bytes:

| `compression` | When | Measured, one thread |
| --- | --- | --- |
| `"zstd"` (default) | A constrained link: WAN, ClickHouse Cloud | ~120 MB/s, 4.9× smaller |
| `"lz4"` | A fast network where CPU is the limit | ~480 MB/s, 2.7× smaller |
| `"none"` | Same host or a fast LAN | no CPU cost |
| `"gzip"` | Not recommended | ~30 MB/s, 4.9× smaller |

These are medians over Arrow bodies like those quickhouse sends: TPC-H
`lineitem`, about 35 MiB each. They were measured on a busy 2-vCPU cloud VM
(Xeon, 2.8 GHz), so expect higher speeds on an idle machine, and compare the
rows with each other rather than with figures from elsewhere.

gzip compresses about four times slower than zstd and no smaller, and each
insert can go no faster than its body compresses. A transfer that sets
it logs a warning. It stays accepted for compatibility.

```python
qh.ClickHouse("http://clickhouse.internal:8123", compression="lz4")
```

## Cloud backup (Parquet archive)

A destination can also archive every synced batch to Google Cloud Storage or S3
as a data lake — a secondary, best-effort-free backup independent of
ClickHouse's own retention. This is not ClickHouse-specific: a
[BigQuery destination](bigquery.md#cloud-backup-parquet-archive) takes the same
`archive=`, and every source shape is archived, including HTTP API and
DataFrame sources.

```python
qh.ClickHouse(
    "http://host:8123", database="analytics",
    archive=qh.backup(destination="gcs", format="parquet",
                      bucket="my-data-lake", prefix="quickhouse"),
)
```

`backup()` is a factory over the two descriptors, which you can also name
directly — `qh.GcsArchive(bucket=...)` / `qh.S3Archive(bucket=...)`. Parquet is
the only supported `format`; any other value is rejected at the call.

This streams Parquet — one file per parallel partition, never fully buffered in
memory — to a Hive-style layout directly queryable by BigQuery external tables,
Athena, Spark, or DuckDB:

```
gs://{bucket}/{prefix}/{dest_table}/dt=<date>/run=<id>/part-<partition>.parquet
s3://{bucket}/{prefix}/{dest_table}/dt=<date>/run=<id>/part-<partition>.parquet
```

A `chunk_rows` read writes one file per chunk instead —
`part-keyset-00000.parquet`, `part-keyset-00001.parquet`, … — and finishes each
before that chunk's cursor is committed. A run that fails part-way and resumes
keeps every chunk it committed in the archive, under the failed attempt's
`run=` directory, and the resumed run writes the rest under its own. Read the
table's whole prefix, not a single `run=` directory.

GCS credentials fall back to Application Default Credentials and the standard
`SERVICE_ACCOUNT` / `GOOGLE_SERVICE_ACCOUNT` environment, exactly as for the
`BigQuery` descriptor; pass `credentials_file=` or `credentials_json=` to
override. S3 credentials fall back to the standard AWS chain (env vars, IAM
role); pass `endpoint=` for an S3-compatible service like MinIO.

A persistent upload failure fails the whole `sync()` call, same as a ClickHouse
insert failure — the archive never silently falls behind. Storage and request
costs are billed by Google/AWS as usual (free on a self-hosted MinIO).

A failed run aborts every upload it hadn't finished, so it leaves no partial
file and no multipart upload behind. It can leave finished files: a
partition's file is complete once its rows are read, and a chunk's once its
rows have landed, so a run that fails after that — on its last insert, or
while promoting a staging table — has archived those rows already, and its
retry archives them again under a new `run=`. Deduplicate on the key when you
read the archive back. A process that is killed outright can't abort
anything, so give the bucket a lifecycle rule that aborts incomplete multipart
uploads after a day (`AbortIncompleteMultipartUpload` on both GCS and S3).
