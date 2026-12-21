"""LakeReader: tenant-scoped Parquet and Iceberg reads on S3 (moto), for every engine."""

from __future__ import annotations

import datetime as dt
import re
import tempfile
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from datalake_medallion_sdk import (
    BronzeIngestionClient,
    ConfigurationError,
    LakeReader,
    TableRef,
    TenantProfile,
    TenantRegistry,
    TenantViolationError,
)

from .conftest import CONTRACT

pa = pytest.importorskip("pyarrow")
pytest.importorskip("polars")
pytest.importorskip("duckdb")
pytest.importorskip("pyiceberg")

MakeClient = Callable[..., BronzeIngestionClient]
EVENTS = TableRef.bronze("login_event")
# Every engine, reading S3 directly and through the object cache.
ENGINES = ["polars", "duckdb", "polars+cache", "duckdb+cache"]


@pytest.fixture
def tenants(bucket: str) -> TenantRegistry:
    return TenantRegistry(
        [TenantProfile.for_bucket(t, bucket) for t in ("acme-001", "tenant-a", "tenant-b")]
    )


@pytest.fixture(params=ENGINES)
def make_reader(
    request: pytest.FixtureRequest, s3_endpoint: str, tenants: TenantRegistry
) -> Iterator[Callable[..., LakeReader]]:
    readers: list[LakeReader] = []

    engine, _, cache = request.param.partition("+")

    def make(**kwargs: Any) -> LakeReader:
        kwargs.setdefault("tenants", tenants)
        kwargs.setdefault("cache_mb", 64 if cache else 0)
        reader = LakeReader(
            engine=engine,
            aws_region="us-east-1",
            aws_endpoint_url=s3_endpoint,
            aws_access_key_id="test",
            aws_secret_access_key="test",
            **kwargs,
        )
        readers.append(reader)
        return reader

    yield make
    for r in readers:
        r.close()


async def ingest(client: BronzeIngestionClient, tenant: str, n: int, start: int = 0) -> None:
    rows = [{"event_id": f"{tenant}-{i:03d}", "attempts": i} for i in range(start, start + n)]
    await client.ingest(rows, tenant=tenant, contract=CONTRACT)


async def test_bronze_reads_only_the_tenant(
    make_client: MakeClient, make_reader: Callable[..., LakeReader]
) -> None:
    client = make_client()
    await ingest(client, "acme-001", 5)
    await ingest(client, "acme-001", 5, start=5)
    await ingest(client, "tenant-a", 7)
    reader = make_reader()

    everything = reader.read("acme-001", EVENTS)
    assert everything.num_rows == 10
    assert set(everything.column("tenant_id").to_pylist()) == {"acme-001"}
    assert set(everything.column("_dl_tenant_id").to_pylist()) == {"acme-001"}
    assert all("/tenant_id=acme-001/" in f for f in reader.files("acme-001", EVENTS))
    assert reader.read("tenant-a", EVENTS).num_rows == 7
    assert reader.read("tenant-b", EVENTS).num_rows == 0


async def test_projection_filters_order_and_keyset_pages(
    make_client: MakeClient, make_reader: Callable[..., LakeReader]
) -> None:
    await ingest(make_client(), "acme-001", 20)
    reader = make_reader()
    page = reader.read(
        "acme-001",
        EVENTS,
        columns=["event_id", "attempts"],
        where=[("attempts", ">=", 5), ("attempts", "not in", [6, 7])],
        order_by=[("attempts", "desc")],
        limit=3,
    )
    assert page.column_names == ["event_id", "attempts"]
    assert page.column("attempts").to_pylist() == [19, 18, 17]

    pages, cursor = [], -1
    while True:
        batch = reader.read(
            "acme-001",
            EVENTS,
            columns=["attempts"],
            where=[("attempts", ">", cursor)],
            order_by=["attempts"],
            limit=8,
        )
        if batch.num_rows == 0:
            break
        pages.append(batch.column("attempts").to_pylist())
        cursor = pages[-1][-1]
    assert [len(p) for p in pages] == [8, 8, 4]
    assert [v for p in pages for v in p] == list(range(20))

    ids = ["acme-001-003", "acme-001-011", "missing"]
    point = reader.read("acme-001", EVENTS, columns=["event_id"], where=[("event_id", "in", ids)])
    assert sorted(point.column("event_id").to_pylist()) == ids[:2]


async def test_scan_runs_aggregations_in_the_engine(
    make_client: MakeClient, make_reader: Callable[..., LakeReader]
) -> None:
    client = make_client()
    await ingest(client, "acme-001", 10)
    await ingest(client, "tenant-a", 4)
    reader = make_reader()
    scan = reader.scan("acme-001", EVENTS)
    if reader.engine == "polars":
        import polars as pl

        total = scan.select(pl.len(), pl.col("attempts").sum()).collect().row(0)
    else:
        # DuckDB 2 relations have no fetchone(); fetchall() works on 1.x and 2.x.
        total = scan.aggregate("count(*), sum(attempts)").fetchall()[0]
    assert tuple(total) == (10, 45)


async def test_tenant_guard_and_validation(
    make_client: MakeClient, make_reader: Callable[..., LakeReader]
) -> None:
    await ingest(make_client(), "acme-001", 2)
    reader = make_reader()
    with pytest.raises(TenantViolationError):
        reader.read("acme-001", EVENTS, where=[("tenant_id", "==", "tenant-a")])
    with pytest.raises(TenantViolationError):
        reader.read("not-a-tenant", EVENTS)
    for bad in (
        {"columns": ["event_id; DROP TABLE x"]},
        {"where": [("attempts", "LIKE", 1)]},
        {"where": [("attempts", "in", "12")]},
        {"order_by": [("attempts", "sideways")]},
        {"limit": -1},
    ):
        with pytest.raises(ConfigurationError):
            reader.read("acme-001", EVENTS, **bad)
    no_gold = TenantProfile("acme-001", bronze="s3://lake-a/b", quarantine="s3://lake-a/q")
    with pytest.raises(ConfigurationError, match="no gold location"):
        reader.read(no_gold, TableRef.parquet("gold", "summary"))


async def test_listings_are_cached_until_stale_or_refreshed(
    make_client: MakeClient, make_reader: Callable[..., LakeReader]
) -> None:
    client = make_client()
    await ingest(client, "acme-001", 3)
    cached = make_reader(max_staleness=600)
    fresh = make_reader(max_staleness=0)
    assert cached.read("acme-001", EVENTS).num_rows == 3
    await ingest(client, "acme-001", 2, start=3)
    assert cached.read("acme-001", EVENTS).num_rows == 3
    assert fresh.read("acme-001", EVENTS).num_rows == 5
    cached.refresh("acme-001")
    assert cached.read("acme-001", EVENTS).num_rows == 5


def test_reader_settings_are_validated(tenants: TenantRegistry) -> None:
    with pytest.raises(ConfigurationError, match="engine"):
        LakeReader(tenants, engine="athena")  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError, match="max_staleness"):
        LakeReader(tenants, max_staleness=-1)
    with pytest.raises(ConfigurationError, match="go together"):
        LakeReader(tenants, aws_access_key_id="k")
    with pytest.raises(ConfigurationError):
        TableRef("bronze", "x", "iceberg")
    with pytest.raises(ConfigurationError):
        TableRef.iceberg("gold", "x", location="/local/path")
    with pytest.raises(ConfigurationError):
        TableRef.iceberg("gold", "x", identifier="g.x", location="s3://b/x")


@pytest.fixture
def iceberg_catalog(s3_endpoint: str, bucket: str) -> Iterator[Any]:
    from pyiceberg.catalog.sql import SqlCatalog

    workdir = tempfile.mkdtemp()
    catalog = SqlCatalog(
        "lake",
        uri=f"sqlite:///{Path(workdir, 'catalog.db').as_posix()}",
        warehouse=f"s3://{bucket}/warehouse",
        **{
            "s3.endpoint": s3_endpoint,
            "s3.region": "us-east-1",
            "s3.access-key-id": "test",
            "s3.secret-access-key": "test",
        },
    )
    catalog.create_namespace("gold")
    yield catalog
    catalog.engine.dispose()


def summary_rows(tenant: str, n: int) -> Any:
    return pa.table(
        {
            "tenant_id": [tenant] * n,
            "framework": [f"fw-{i % 3}" for i in range(n)],
            "total": list(range(n)),
        }
    )


def test_iceberg_shared_table_is_filtered_to_the_tenant(
    make_reader: Callable[..., LakeReader], iceberg_catalog: Any, bucket: str
) -> None:
    location = f"s3://{bucket}/shared/gold/compliance_summary"
    table = iceberg_catalog.create_table(
        "gold.compliance_summary", schema=summary_rows("x", 1).schema, location=location
    )
    with table.update_spec() as spec:
        spec.add_identity("tenant_id")
    table.append(summary_rows("acme-001", 6))
    table.append(summary_rows("tenant-a", 4))
    table.append(summary_rows("acme-001", 3))

    by_location = TableRef.iceberg("gold", "compliance_summary", location=location)
    by_identifier = TableRef.iceberg(
        "gold", "compliance_summary", identifier="gold.compliance_summary"
    )
    reader = make_reader(catalog=iceberg_catalog)
    for ref in (by_location, by_identifier):
        rows = reader.read("acme-001", ref, order_by=["total"])
        assert rows.num_rows == 9, ref
        assert set(rows.column("tenant_id").to_pylist()) == {"acme-001"}
        assert reader.files("acme-001", ref) == [
            iceberg_catalog.load_table("gold.compliance_summary").metadata_location
        ]
    summed = reader.read(
        "tenant-a", by_location, columns=["total"], where=[("framework", "==", "fw-0")]
    )
    assert sorted(summed.column("total").to_pylist()) == [0, 3]


def test_iceberg_table_in_the_tenant_location(
    make_reader: Callable[..., LakeReader], iceberg_catalog: Any, tenants: TenantRegistry
) -> None:
    location = tenants.get("acme-001").table_uri("gold", "scores")
    assert location is not None
    schema = pa.schema([("score", pa.int64())])
    table = iceberg_catalog.create_table(
        "gold.scores", schema=schema, location=location.rstrip("/")
    )
    table.append(pa.table({"score": [1, 2, 3]}, schema=schema))
    reader = make_reader()
    ref = TableRef.iceberg("gold", "scores")
    assert reader.read("acme-001", ref).column("score").to_pylist() == [1, 2, 3]
    assert reader.read("tenant-a", ref).num_rows == 0, "another tenant has no such table"


def test_shared_iceberg_table_needs_a_tenant_column(
    make_reader: Callable[..., LakeReader], iceberg_catalog: Any, bucket: str
) -> None:
    location = f"s3://{bucket}/shared/gold/no_tenant"
    schema = pa.schema([("score", pa.int64())])
    table = iceberg_catalog.create_table("gold.no_tenant", schema=schema, location=location)
    table.append(pa.table({"score": [1]}, schema=schema))
    with pytest.raises(TenantViolationError, match="tenant_id column"):
        make_reader().read("acme-001", TableRef.iceberg("gold", "no_tenant", location=location))


async def test_object_cache_fetches_only_new_objects(
    make_client: MakeClient, s3_endpoint: str, tenants: TenantRegistry
) -> None:
    client = make_client()
    await ingest(client, "acme-001", 4)
    reader = LakeReader(
        tenants,
        aws_region="us-east-1",
        aws_endpoint_url=s3_endpoint,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        cache_mb=16,
        max_staleness=0,
    )
    loads: list[str] = []
    objects = reader._objects
    assert objects is not None
    original = objects._load
    objects._load = lambda path: loads.append(path) or original(path)  # type: ignore[method-assign]

    assert reader.read("acme-001", EVENTS).num_rows == 4
    assert len(loads) == 1
    await ingest(client, "acme-001", 3, start=4)
    rows = reader.read("acme-001", EVENTS, order_by=["attempts"])
    assert rows.column("attempts").to_pylist() == list(range(7))
    assert len(loads) == 2, "the first object came from the cache"
    assert rows.column("year").type == pa.int64() and rows.column("tenant_id").type in (
        pa.string(),
        pa.large_string(),
        pa.string_view(),
    )
    reader.close()


async def test_table_larger_than_the_cache_is_read_from_s3(
    make_client: MakeClient, s3_endpoint: str, tenants: TenantRegistry
) -> None:
    await ingest(make_client(), "acme-001", 5)
    reader = LakeReader(
        tenants,
        aws_region="us-east-1",
        aws_endpoint_url=s3_endpoint,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        cache_mb=1,
    )
    assert reader._objects is not None
    reader._objects._capacity = 10  # bytes: nothing fits
    assert reader.read("acme-001", EVENTS).num_rows == 5
    assert reader._objects._size == 0
    with pytest.raises(ConfigurationError, match="cache_mb"):
        LakeReader(tenants, cache_mb=-1)
    reader.close()


async def test_pages_sort_nulls_last_with_every_engine(
    make_client: MakeClient, make_reader: Callable[..., LakeReader]
) -> None:
    rows = [{"event_id": f"n{i}"} for i in range(3)]  # no attempts: null
    rows += [{"event_id": f"v{i}", "attempts": 10 - i} for i in range(6)]
    await make_client().ingest(rows, tenant="acme-001", contract=CONTRACT)
    reader = make_reader()
    for direction, expected in (("asc", [5, 6, 7, 8]), ("desc", [10, 9, 8, 7])):
        page = reader.read(
            "acme-001",
            EVENTS,
            columns=["attempts"],
            order_by=[("attempts", direction), "event_id"],
            limit=4,
        )
        assert page.column("attempts").to_pylist() == expected, direction
    tail = reader.read("acme-001", EVENTS, columns=["attempts"], order_by=["attempts"], limit=9)
    assert tail.column("attempts").to_pylist()[-3:] == [None, None, None]


# Date-time filters: the literal follows the column's type (with or without a
# zone), whatever the engine, the table format or the process time zone.
T0 = dt.datetime(2026, 10, 27, 13, 19, 23)


def _temporal_rows(tenant: str) -> Any:
    times = [T0, T0 + dt.timedelta(days=40), T0 - dt.timedelta(days=40)]
    return pa.table(
        {
            "tenant_id": pa.array([tenant] * 3),
            "id": pa.array([1, 2, 3], pa.int64()),
            "ts": pa.array(times, pa.timestamp("us")),
            "tstz": pa.array(times, pa.timestamp("us", "UTC")),
        }
    )


def _same_instants() -> list[Any]:
    """T0 written every way a caller might: all the same instant (UTC)."""
    plus_two = dt.timezone(dt.timedelta(hours=2))
    return [
        T0,
        T0.replace(tzinfo=dt.UTC),
        T0.replace(tzinfo=dt.UTC).astimezone(plus_two),
        T0.isoformat(),
        T0.isoformat() + "Z",
        T0.replace(tzinfo=dt.UTC).astimezone(plus_two).isoformat(),
    ]


def _assert_filters_match(reader: LakeReader, ref: TableRef, columns: list[str]) -> None:
    for column in columns:
        for value in _same_instants():
            for where in (
                [(column, "==", value)],
                [(column, ">=", value), (column, "<", "2026-10-28")],
                [(column, "in", [value])],
            ):
                got = reader.read("acme-001", ref, columns=["id"], where=where)
                assert got.column("id").to_pylist() == [1], (column, value, where)
        by_day = reader.read(
            "acme-001",
            ref,
            columns=["id"],
            where=[(column, ">=", dt.date(2026, 10, 27)), (column, "<", dt.date(2026, 10, 28))],
        )
        assert by_day.column("id").to_pylist() == [1], (column, "date")


def test_timestamp_filters_on_iceberg_with_and_without_zone(
    make_reader: Callable[..., LakeReader], iceberg_catalog: Any, bucket: str
) -> None:
    from pyiceberg.transforms import MonthTransform

    location = f"s3://{bucket}/shared/gold/events_tz"
    table = iceberg_catalog.create_table(
        "gold.events_tz", schema=_temporal_rows("x").schema, location=location
    )
    with table.update_spec() as spec:
        spec.add_field("ts", MonthTransform(), "ts_month")
    table.append(_temporal_rows("acme-001"))
    table.append(_temporal_rows("tenant-a"))
    ref = TableRef.iceberg("gold", "events_tz", location=location)
    # A process outside UTC must not change which rows match (DuckDB used to
    # compare a TIMESTAMP column in the session time zone and return none).
    reader = make_reader(duckdb_config={"TimeZone": "America/New_York"})
    _assert_filters_match(reader, ref, ["ts", "tstz"])
    assert make_reader().read("acme-001", ref).schema.field("tstz").type.tz == "UTC"


def test_timestamp_filters_on_parquet_with_any_zone(
    make_reader: Callable[..., LakeReader], tenants: TenantRegistry
) -> None:
    import pyarrow.compute as pc
    import pyarrow.fs as pafs
    import pyarrow.parquet as pq

    rows = _temporal_rows("acme-001")
    madrid = pc.cast(rows.column("tstz"), pa.timestamp("ns", "Europe/Madrid"))
    rows = rows.append_column("ts_madrid", madrid)
    prefix = tenants.get("acme-001").table_uri("gold", "events_tz")
    assert prefix is not None
    reader = make_reader()
    pq.write_table(
        rows,
        prefix.removeprefix("s3://").rstrip("/") + "/part-0.parquet",
        filesystem=reader._s3.filesystem(),
    )
    assert isinstance(reader._s3.filesystem(), pafs.S3FileSystem)
    _assert_filters_match(
        reader, TableRef.parquet("gold", "events_tz"), ["ts", "tstz", "ts_madrid"]
    )


def test_missing_iceberg_metadata_is_never_silent(
    make_reader: Callable[..., LakeReader], bucket: str, caplog: pytest.LogCaptureFixture
) -> None:
    reader = make_reader(max_staleness=0)
    elsewhere = TableRef.iceberg("gold", "athena_table", location=f"s3://{bucket}/athena/t")
    with pytest.raises(ConfigurationError, match="identifier="):
        reader.read("acme-001", elsewhere)

    # A tenant without its own table yet reads as empty, with one warning.
    own = TableRef.iceberg("gold", "not_written_yet")
    with caplog.at_level("WARNING", logger="datalake_medallion_sdk.reader"):
        assert reader.read("acme-001", own).num_rows == 0
        assert reader.read("acme-001", own).num_rows == 0
        assert reader.read("acme-001", TableRef.parquet("gold", "not_written_yet")).num_rows == 0
    warnings = [r for r in caplog.records if "identifier=" in r.getMessage()]
    assert len(warnings) == 1, [r.getMessage() for r in caplog.records]


def test_refresh_takes_a_tenant_id_without_a_registry(
    make_reader: Callable[..., LakeReader], tenants: TenantRegistry
) -> None:
    reader = make_reader(tenants=None, max_staleness=600)
    profile = tenants.get("acme-001")
    assert reader.read(profile, EVENTS).num_rows == 0
    reader.refresh("acme-001")
    reader.refresh("never-seen")
    assert not any(key[0] == "acme-001" for key in reader._cache)
    with pytest.raises(TypeError):
        reader.refresh(42)  # type: ignore[arg-type]


async def test_default_is_a_valid_tenant(
    make_client: MakeClient, make_reader: Callable[..., LakeReader], bucket: str
) -> None:
    registry = TenantRegistry([TenantProfile.for_bucket("default", bucket)])
    await ingest(make_client(tenants=registry), "default", 3)
    rows = make_reader(tenants=registry).read("default", EVENTS)
    assert set(rows.column("tenant_id").to_pylist()) == {"default"}
    assert rows.num_rows == 3


def test_iceberg_scans_are_planned_by_the_polars_plugin(
    s3_endpoint: str, iceberg_catalog: Any, bucket: str
) -> None:
    """With the [read] extra on Polars 2.1+, no fallback to PyIceberg planning."""
    import importlib.metadata
    import warnings

    import polars as pl
    import polars._plr as plr

    requires = importlib.metadata.requires("datalake-medallion-sdk") or []
    in_read = re.compile(r"extra\s*==\s*['\"]read['\"]")
    assert any(r.startswith("polars-iceberg") and in_read.search(r) for r in requires)
    if not hasattr(plr, "_iceberg_plugin_scan"):
        pytest.skip(f"polars {pl.__version__} has no Iceberg planning plugin")
    location = f"s3://{bucket}/shared/gold/planned"
    table = iceberg_catalog.create_table(
        "gold.planned", schema=_temporal_rows("x").schema, location=location
    )
    table.append(_temporal_rows("acme-001"))
    reader = LakeReader(
        aws_region="us-east-1",
        aws_endpoint_url=s3_endpoint,
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )
    profile = TenantProfile.for_bucket("acme-001", bucket)
    with warnings.catch_warnings():
        warnings.simplefilter("error", pl.exceptions.PerformanceWarning)
        got = reader.read(profile, TableRef.iceberg("gold", "planned", location=location))
    assert got.num_rows == 3
    reader.close()


class _RecordingConnection:
    """A DuckDB connection that keeps the SQL it runs (DuckDB redacts secrets)."""

    def __init__(self, con: Any) -> None:
        self._con = con
        self.sql: list[str] = []

    def execute(self, sql: str, *args: Any, **kwargs: Any) -> Any:
        self.sql.append(sql)
        return self._con.execute(sql, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._con, name)


def _reader_secret_sql(monkeypatch: pytest.MonkeyPatch, **kwargs: Any) -> str:
    import duckdb

    connect = duckdb.connect
    recorded: list[_RecordingConnection] = []

    def recording_connect(*args: Any, **kw: Any) -> _RecordingConnection:
        con = _RecordingConnection(connect(*args, **kw))
        recorded.append(con)
        return con

    monkeypatch.setattr(duckdb, "connect", recording_connect)
    reader = LakeReader(engine="duckdb", aws_region="us-east-1", **kwargs)
    try:
        return next(
            sql
            for con in recorded
            for sql in con.sql
            if sql.startswith("CREATE OR REPLACE SECRET datalake_reader")
        )
    finally:
        reader.close()


def test_duckdb_credential_chain_renews_expired_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Role credentials are temporary: the secret must take new ones when they
    # expire, not keep those resolved when the reader was built. No keys are
    # passed to the reader; the chain finds these (DuckDB refuses a chain that
    # resolves to nothing, as on a CI runner without credentials).
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "test")
    sql = _reader_secret_sql(monkeypatch)
    assert "PROVIDER credential_chain" in sql and "REFRESH auto" in sql


def test_duckdb_explicit_keys_are_kept_as_given(
    monkeypatch: pytest.MonkeyPatch, s3_endpoint: str
) -> None:
    sql = _reader_secret_sql(
        monkeypatch,
        aws_endpoint_url=s3_endpoint,
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )
    assert "credential_chain" not in sql and "REFRESH" not in sql
