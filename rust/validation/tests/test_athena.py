# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

import json

import adbc_driver_manager
import adbc_driver_manager.dbapi
import pyarrow
import pytest
from adbc_drivers_validation import model

from . import athena


def pytest_generate_tests(metafunc) -> None:
    quirks = athena.get_quirks(metafunc.config.getoption("vendor_version"))
    metafunc.parametrize(
        "driver",
        [f"{quirks.name}:{quirks.short_version}"],
        scope="module",
        indirect=["driver"],
    )


# ---------------------------------------------------------------------------
# athena.output_location
# ---------------------------------------------------------------------------


def test_output_location_database(driver: model.DriverQuirks, driver_path: str) -> None:
    """athena.output_location set on the database should be retrievable."""
    location = "s3://example-bucket/prefix/"
    params = {
        **driver.setup.database,
        "athena.output_location": location,
    }
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
        got = db.get_option("athena.output_location")
        assert got == location


def test_output_location_connection(
    driver: model.DriverQuirks, driver_path: str
) -> None:
    """athena.output_location set on the connection should be retrievable."""
    location = "s3://example-bucket/connection-prefix/"
    with adbc_driver_manager.AdbcDatabase(
        driver=driver_path, **driver.setup.database
    ) as db:
        with adbc_driver_manager.AdbcConnection(db) as conn:
            conn.set_options(**{"athena.output_location": location})
            got = conn.get_option("athena.output_location")
            assert got == location


def test_output_location_statement(
    driver: model.DriverQuirks, driver_path: str
) -> None:
    """athena.output_location set on a statement should be retrievable."""
    location = "s3://example-bucket/statement-prefix/"
    with adbc_driver_manager.AdbcDatabase(
        driver=driver_path, **driver.setup.database
    ) as db:
        with adbc_driver_manager.AdbcConnection(db) as conn:
            with adbc_driver_manager.AdbcStatement(conn) as stmt:
                stmt.set_options(**{"athena.output_location": location})
                got = stmt.get_option("athena.output_location")
                assert got == location


def test_output_location_validation(
    driver: model.DriverQuirks, driver_path: str
) -> None:
    """Setting athena.output_location to a non-s3:// value should fail."""
    params = {
        k: v for k, v in driver.setup.database.items() if k != "athena.output_location"
    }
    params["athena.output_location"] = "not-s3://bucket/"
    with pytest.raises(adbc_driver_manager.ProgrammingError, match="s3://"):
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **params)


@pytest.mark.parametrize(
    "level,location",
    [
        ("database", "s3://example-bucket/ingest-db/"),
        ("connection", "s3://example-bucket/ingest-conn/"),
        ("statement", "s3://example-bucket/ingest-stmt/"),
    ],
)
def test_ingest_location(
    driver: model.DriverQuirks, driver_path: str, level: str, location: str
) -> None:
    """athena.ingest.location should be settable and retrievable at all levels."""
    option = "athena.ingest.location"
    if level == "database":
        params = {**driver.setup.database, option: location}
        with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
            assert db.get_option(option) == location
    elif level == "connection":
        with adbc_driver_manager.AdbcDatabase(
            driver=driver_path, **driver.setup.database
        ) as db:
            with adbc_driver_manager.AdbcConnection(db) as conn:
                conn.set_options(**{option: location})
                assert conn.get_option(option) == location
    else:
        with adbc_driver_manager.AdbcDatabase(
            driver=driver_path, **driver.setup.database
        ) as db:
            with adbc_driver_manager.AdbcConnection(db) as conn:
                with adbc_driver_manager.AdbcStatement(conn) as stmt:
                    stmt.set_options(**{option: location})
                    assert stmt.get_option(option) == location


def test_ingest_location_validation(
    driver: model.DriverQuirks, driver_path: str
) -> None:
    """Setting athena.ingest.location to a non-s3:// value should fail."""
    with pytest.raises(adbc_driver_manager.ProgrammingError, match="s3://"):
        adbc_driver_manager.AdbcDatabase(
            driver=driver_path,
            **driver.setup.database,
            **{"athena.ingest.location": "not-s3://bucket/"},
        )


@pytest.mark.parametrize(
    "level,location",
    [
        ("database", "s3://example-bucket/staging-db/"),
        ("connection", "s3://example-bucket/staging-conn/"),
        ("statement", "s3://example-bucket/staging-stmt/"),
    ],
)
def test_ingest_staging_location(
    driver: model.DriverQuirks, driver_path: str, level: str, location: str
) -> None:
    """athena.ingest.staging_location should be settable and retrievable at all levels."""
    option = "athena.ingest.staging_location"
    if level == "database":
        params = {**driver.setup.database, option: location}
        with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
            assert db.get_option(option) == location
    elif level == "connection":
        with adbc_driver_manager.AdbcDatabase(
            driver=driver_path, **driver.setup.database
        ) as db:
            with adbc_driver_manager.AdbcConnection(db) as conn:
                conn.set_options(**{option: location})
                assert conn.get_option(option) == location
    else:
        with adbc_driver_manager.AdbcDatabase(
            driver=driver_path, **driver.setup.database
        ) as db:
            with adbc_driver_manager.AdbcConnection(db) as conn:
                with adbc_driver_manager.AdbcStatement(conn) as stmt:
                    stmt.set_options(**{option: location})
                    assert stmt.get_option(option) == location


def test_ingest_staging_location_validation(
    driver: model.DriverQuirks, driver_path: str
) -> None:
    """Setting athena.ingest.staging_location to a non-s3:// value should fail."""
    with pytest.raises(adbc_driver_manager.ProgrammingError, match="s3://"):
        adbc_driver_manager.AdbcDatabase(
            driver=driver_path,
            **driver.setup.database,
            **{"athena.ingest.staging_location": "not-s3://bucket/"},
        )


@pytest.mark.parametrize(
    "level,mode",
    [
        ("database", "getqueryresults"),
        ("database", "unload_parquet"),
        ("connection", "getqueryresults"),
        ("connection", "unload_parquet"),
        ("statement", "getqueryresults"),
        ("statement", "unload_parquet"),
    ],
)
def test_execution_mode(
    driver: model.DriverQuirks, driver_path: str, level: str, mode: str
) -> None:
    """athena.statement.execution_mode should be settable and retrievable at all levels."""
    option = "athena.statement.execution_mode"
    if level == "database":
        params = {**driver.setup.database, option: mode}
        with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
            assert db.get_option(option) == mode
    elif level == "connection":
        with adbc_driver_manager.AdbcDatabase(
            driver=driver_path, **driver.setup.database
        ) as db:
            with adbc_driver_manager.AdbcConnection(db) as conn:
                conn.set_options(**{option: mode})
                assert conn.get_option(option) == mode
    else:
        with adbc_driver_manager.AdbcDatabase(
            driver=driver_path, **driver.setup.database
        ) as db:
            with adbc_driver_manager.AdbcConnection(db) as conn:
                with adbc_driver_manager.AdbcStatement(conn) as stmt:
                    stmt.set_options(**{option: mode})
                    assert stmt.get_option(option) == mode


@pytest.mark.parametrize(
    "mode", ["GETQUERYRESULTS", "UNLOAD_PARQUET", "GetQueryResults"]
)
def test_execution_mode_case_insensitive(
    driver: model.DriverQuirks, driver_path: str, mode: str
) -> None:
    """athena.statement.execution_mode values should be accepted case-insensitively."""
    option = "athena.statement.execution_mode"
    with adbc_driver_manager.AdbcDatabase(
        driver=driver_path, **driver.setup.database
    ) as db:
        with adbc_driver_manager.AdbcConnection(db) as conn:
            with adbc_driver_manager.AdbcStatement(conn) as stmt:
                stmt.set_options(**{option: mode})
                got = stmt.get_option(option)
                assert got == mode.lower()


def test_execution_mode_invalid(driver: model.DriverQuirks, driver_path: str) -> None:
    """Setting athena.statement.execution_mode to an unknown value should fail."""
    with adbc_driver_manager.AdbcDatabase(
        driver=driver_path, **driver.setup.database
    ) as db:
        with adbc_driver_manager.AdbcConnection(db) as conn:
            with adbc_driver_manager.AdbcStatement(conn) as stmt:
                with pytest.raises(adbc_driver_manager.ProgrammingError):
                    stmt.set_options(**{"athena.statement.execution_mode": "true"})


def test_execution_mode_default(driver: model.DriverQuirks, driver_path: str) -> None:
    """The default athena.statement.execution_mode should be unload_parquet."""
    option = "athena.statement.execution_mode"
    with adbc_driver_manager.AdbcDatabase(
        driver=driver_path, **driver.setup.database
    ) as db:
        with adbc_driver_manager.AdbcConnection(db) as conn:
            with adbc_driver_manager.AdbcStatement(conn) as stmt:
                assert stmt.get_option(option) == "unload_parquet"


# ---------------------------------------------------------------------------
# athena.workgroup
# ---------------------------------------------------------------------------


def test_workgroup_default(driver: model.DriverQuirks, driver_path: str) -> None:
    """The default athena.workgroup should be 'primary'."""
    with adbc_driver_manager.AdbcDatabase(
        driver=driver_path, **driver.setup.database
    ) as db:
        assert db.get_option("athena.workgroup") == "primary"


def test_workgroup_set_on_database(
    driver: model.DriverQuirks, driver_path: str
) -> None:
    """athena.workgroup set on the database should be readable from db and connection."""
    workgroup = "gha-integration-athena"
    params = {**driver.setup.database, "athena.workgroup": workgroup}
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
        assert db.get_option("athena.workgroup") == workgroup
        with adbc_driver_manager.AdbcConnection(db) as conn:
            assert conn.get_option("athena.workgroup") == workgroup


def test_workgroup_not_settable(driver: model.DriverQuirks, driver_path: str) -> None:
    """athena.workgroup must not be settable on a connection or statement."""
    with adbc_driver_manager.AdbcDatabase(
        driver=driver_path, **driver.setup.database
    ) as db:
        with adbc_driver_manager.AdbcConnection(db) as conn:
            with pytest.raises(adbc_driver_manager.NotSupportedError):
                conn.set_options(**{"athena.workgroup": "primary"})
            with adbc_driver_manager.AdbcStatement(conn) as stmt:
                with pytest.raises(adbc_driver_manager.NotSupportedError):
                    stmt.set_options(**{"athena.workgroup": "primary"})


def test_workgroup_set_via_uri(driver: model.DriverQuirks, driver_path: str) -> None:
    """Setting the URI to athena://workgroup should set athena.workgroup."""
    workgroup = "gha-integration-athena"
    params = {**driver.setup.database, "uri": f"athena://{workgroup}"}
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
        assert db.get_option("athena.workgroup") == workgroup


def test_workgroup_option_overrides_uri(
    driver: model.DriverQuirks, driver_path: str
) -> None:
    """An explicit athena.workgroup option should take precedence over the URI."""
    workgroup = "gha-integration-athena"
    params = {
        **driver.setup.database,
        "uri": "athena://some-other-workgroup",
        "athena.workgroup": workgroup,
    }
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
        assert db.get_option("athena.workgroup") == workgroup


def test_unknown_workgroup(driver: model.DriverQuirks, driver_path: str) -> None:
    with pytest.raises(
        adbc_driver_manager.ProgrammingError, match="could not validate workgroup"
    ):
        with adbc_driver_manager.AdbcDatabase(
            driver=driver_path,
            **driver.setup.database,
            **{"athena.workgroup": "nonexistent"},
        ) as db:
            with adbc_driver_manager.AdbcConnection(db):
                pass


def test_read_batch_rows_default(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
) -> None:
    with conn.cursor() as cur:
        assert (
            cur.adbc_statement.get_option("athena.statement.read_batch_rows") == "16384"
        )


def test_read_batch_rows_set(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
) -> None:
    with conn.cursor() as cur:
        cur.adbc_statement.set_options(**{"athena.statement.read_batch_rows": "500"})
        assert (
            cur.adbc_statement.get_option("athena.statement.read_batch_rows") == "500"
        )


def test_read_batch_rows_invalid(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
) -> None:
    with conn.cursor() as cur:
        with pytest.raises(adbc_driver_manager.ProgrammingError):
            cur.adbc_statement.set_options(
                **{"athena.statement.read_batch_rows": "not_a_number"}
            )


def test_unload_reader_parallelism_default(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
) -> None:
    with conn.cursor() as cur:
        assert (
            cur.adbc_statement.get_option(
                "athena.statement.unload_reader.datafusion.target_partitions"
            )
            == "16"
        )


def test_unload_reader_parallelism_set(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
) -> None:
    with conn.cursor() as cur:
        cur.adbc_statement.set_options(
            **{"athena.statement.unload_reader.datafusion.target_partitions": "4"}
        )
        assert (
            cur.adbc_statement.get_option(
                "athena.statement.unload_reader.datafusion.target_partitions"
            )
            == "4"
        )


def test_unload_reader_parallelism_invalid(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
) -> None:
    with conn.cursor() as cur:
        with pytest.raises(adbc_driver_manager.ProgrammingError):
            cur.adbc_statement.set_options(
                **{
                    "athena.statement.unload_reader.datafusion.target_partitions": "not_a_number"
                }
            )


# ---------------------------------------------------------------------------
# execute_partitions / read_partition
# ---------------------------------------------------------------------------


def test_execute_partitions_csv(driver: model.DriverQuirks, driver_path: str) -> None:
    """execute_partitions in GetQueryResults mode returns one CSV partition."""
    with adbc_driver_manager.AdbcDatabase(
        driver=driver_path, **driver.setup.database
    ) as db:
        with adbc_driver_manager.AdbcConnection(db) as conn:
            with adbc_driver_manager.AdbcStatement(conn) as stmt:
                stmt.set_sql_query("SELECT 1 AS n")
                partitions, schema, rows_affected = stmt.execute_partitions()

                assert len(partitions) == 1
                desc = json.loads(partitions[0])
                assert desc["file_type"] == "csv"
                assert desc["location"].startswith("s3://")
                assert "query_id" in desc
                assert rows_affected == -1

                reader = conn.read_partition(partitions[0])
                table = pyarrow.RecordBatchReader.from_stream(reader).read_all()
                assert table.num_rows == 1
                assert table.column("n")[0].as_py() == 1


def test_execute_partitions_unload(
    driver: model.DriverQuirks, driver_path: str
) -> None:
    """execute_partitions in UNLOAD mode returns one Parquet partition per file."""
    db_kwargs = {
        **driver.setup.database,
        "athena.statement.execution_mode": "unload_parquet",
    }
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db:
        with adbc_driver_manager.AdbcConnection(db) as conn:
            with adbc_driver_manager.AdbcStatement(conn) as stmt:
                stmt.set_sql_query("SELECT 1 AS n")
                partitions, schema, rows_affected = stmt.execute_partitions()

                assert len(partitions) >= 1
                for raw in partitions:
                    desc = json.loads(raw)
                    assert desc["file_type"] == "parquet"
                    assert desc["location"].startswith("s3://")
                    assert "query_id" in desc
                assert rows_affected == -1

                tables = []
                for raw in partitions:
                    reader = conn.read_partition(raw)
                    tables.append(
                        pyarrow.RecordBatchReader.from_stream(reader).read_all()
                    )
                combined = pyarrow.concat_tables(tables)
                assert combined.num_rows == 1
                assert combined.column("n")[0].as_py() == 1
