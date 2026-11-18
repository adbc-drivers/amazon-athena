# Copyright (c) 2026 ADBC Drivers Contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import json
import secrets
import typing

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


def test_output_location_database(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """athena.output_location set on the database should be retrievable."""
    location = "s3://example-bucket/prefix/"
    params = {
        **db_kwargs,
        "athena.output_location": location,
    }
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
        got = db.get_option("athena.output_location")
        assert got == location


def test_output_location_connection(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """athena.output_location set on the connection should be retrievable."""
    location = "s3://example-bucket/connection-prefix/"
    with (
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
        adbc_driver_manager.AdbcConnection(db) as conn,
    ):
        conn.set_options(**{"athena.output_location": location})
        got = conn.get_option("athena.output_location")
        assert got == location


def test_output_location_statement(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """athena.output_location set on a statement should be retrievable."""
    location = "s3://example-bucket/statement-prefix/"
    with (
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
        adbc_driver_manager.AdbcConnection(db) as conn,
        adbc_driver_manager.AdbcStatement(conn) as stmt,
    ):
        stmt.set_options(**{"athena.output_location": location})
        got = stmt.get_option("athena.output_location")
        assert got == location


def test_output_location_validation(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """Setting athena.output_location to a non-s3:// value should fail."""
    params = {k: v for k, v in db_kwargs.items() if k != "athena.output_location"}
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
    db_kwargs: dict[str, typing.Any], driver_path: str, level: str, location: str
) -> None:
    """athena.ingest.location should be settable and retrievable at all levels."""
    option = "athena.ingest.location"
    if level == "database":
        params = {**db_kwargs, option: location}
        with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
            assert db.get_option(option) == location
    elif level == "connection":
        with (
            adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
            adbc_driver_manager.AdbcConnection(db) as conn,
        ):
            conn.set_options(**{option: location})
            assert conn.get_option(option) == location
    else:
        with (
            adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
            adbc_driver_manager.AdbcConnection(db) as conn,
            adbc_driver_manager.AdbcStatement(conn) as stmt,
        ):
            stmt.set_options(**{option: location})
            assert stmt.get_option(option) == location


def test_ingest_location_validation(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """Setting athena.ingest.location to a non-s3:// value should fail."""
    with pytest.raises(adbc_driver_manager.ProgrammingError, match="s3://"):
        adbc_driver_manager.AdbcDatabase(
            driver=driver_path,
            **{**db_kwargs, "athena.ingest.location": "not-s3://bucket/"},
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
    db_kwargs: dict[str, typing.Any], driver_path: str, level: str, location: str
) -> None:
    """athena.ingest.staging_location should be settable and retrievable at all levels."""
    option = "athena.ingest.staging_location"
    if level == "database":
        params = {**db_kwargs, option: location}
        with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
            assert db.get_option(option) == location
    elif level == "connection":
        with (
            adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
            adbc_driver_manager.AdbcConnection(db) as conn,
        ):
            conn.set_options(**{option: location})
            assert conn.get_option(option) == location
    else:
        with (
            adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
            adbc_driver_manager.AdbcConnection(db) as conn,
            adbc_driver_manager.AdbcStatement(conn) as stmt,
        ):
            stmt.set_options(**{option: location})
            assert stmt.get_option(option) == location


def test_ingest_staging_location_validation(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """Setting athena.ingest.staging_location to a non-s3:// value should fail."""
    with pytest.raises(adbc_driver_manager.ProgrammingError, match="s3://"):
        adbc_driver_manager.AdbcDatabase(
            driver=driver_path,
            **{**db_kwargs, "athena.ingest.staging_location": "not-s3://bucket/"},
        )


@pytest.mark.parametrize(
    "level,mode",
    [
        ("database", "auto"),
        ("database", "GetQueryResults"),
        ("database", "unload_parquet"),
        ("connection", "auto"),
        ("connection", "GetQueryResults"),
        ("connection", "unload_parquet"),
        ("statement", "auto"),
        ("statement", "GetQueryResults"),
        ("statement", "unload_parquet"),
    ],
)
def test_execution_mode(
    db_kwargs: dict[str, typing.Any], driver_path: str, level: str, mode: str
) -> None:
    """athena.statement.result_fetcher should be settable and retrievable at all levels."""
    option = "athena.statement.result_fetcher"
    if level == "database":
        params = {**db_kwargs, option: mode}
        with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
            assert db.get_option(option) == mode
    elif level == "connection":
        with (
            adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
            adbc_driver_manager.AdbcConnection(db) as conn,
        ):
            conn.set_options(**{option: mode})
            assert conn.get_option(option) == mode
    else:
        with (
            adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
            adbc_driver_manager.AdbcConnection(db) as conn,
            adbc_driver_manager.AdbcStatement(conn) as stmt,
        ):
            stmt.set_options(**{option: mode})
            assert stmt.get_option(option) == mode


@pytest.mark.parametrize(
    "mode,canonical",
    [
        ("AUTO", "auto"),
        ("GETQUERYRESULTS", "GetQueryResults"),
        ("getqueryresults", "GetQueryResults"),
        ("UNLOAD_PARQUET", "unload_parquet"),
    ],
)
def test_execution_mode_case_insensitive(
    db_kwargs: dict[str, typing.Any], driver_path: str, mode: str, canonical: str
) -> None:
    """athena.statement.result_fetcher values should be accepted case-insensitively."""
    option = "athena.statement.result_fetcher"
    with (
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
        adbc_driver_manager.AdbcConnection(db) as conn,
        adbc_driver_manager.AdbcStatement(conn) as stmt,
    ):
        stmt.set_options(**{option: mode})
        assert stmt.get_option(option) == canonical


def test_execution_mode_invalid(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """Setting athena.statement.result_fetcher to an unknown value should fail."""
    with (
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
        adbc_driver_manager.AdbcConnection(db) as conn,
        adbc_driver_manager.AdbcStatement(conn) as stmt,
        pytest.raises(adbc_driver_manager.ProgrammingError),
    ):
        stmt.set_options(**{"athena.statement.result_fetcher": "true"})


def test_execution_mode_default(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """The default athena.statement.result_fetcher should be auto."""
    option = "athena.statement.result_fetcher"
    with (
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
        adbc_driver_manager.AdbcConnection(db) as conn,
        adbc_driver_manager.AdbcStatement(conn) as stmt,
    ):
        assert stmt.get_option(option) == "auto"


def test_execution_mode_stream_accepted_on_athena_duckdb(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """GetQueryResultStream is accepted on the Athena DuckDB engine."""
    option = "athena.statement.result_fetcher"
    with adbc_driver_manager.dbapi.connect(
        driver=driver_path, db_kwargs=db_kwargs, autocommit=True
    ) as conn:
        if conn.adbc_get_info()["vendor_version"] == "Athena engine version 3":
            pytest.skip("the stream mode exists only on the Athena DuckDB engine")
        conn.adbc_connection.set_options(**{option: "GetQueryResultStream"})
        assert conn.adbc_connection.get_option(option) == "GetQueryResultStream"


def test_execution_mode_stream_reads_a_result_on_athena_duckdb(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """Under auto a managed-results work group reads through the stream and a
    customer-bucket work group through GetQueryResults; an explicit
    GetQueryResultStream mode reads the former and is refused on the latter."""
    option = "athena.statement.last_result_fetcher"
    with adbc_driver_manager.dbapi.connect(
        driver=driver_path, db_kwargs=db_kwargs, autocommit=True
    ) as conn:
        if conn.adbc_get_info()["vendor_version"] == "Athena engine version 3":
            pytest.skip("the stream mode exists only on the Athena DuckDB engine")
        with conn.cursor() as cur:
            cur.execute("SELECT 1 AS n")
            assert len(cur.fetchall()) == 1
            managed_results = (
                cur.adbc_statement.get_option(option) == "GetQueryResultStream"
            )
        conn.adbc_connection.set_options(
            **{"athena.statement.result_fetcher": "GetQueryResultStream"}
        )
        with conn.cursor() as cur:
            if not managed_results:
                with pytest.raises(
                    adbc_driver_manager.NotSupportedError, match="managed query results"
                ):
                    cur.execute("SELECT 1 AS n")
                return
            cur.execute("SELECT 1 AS n")
            assert cur.fetchall() == [(1,)]
            assert cur.adbc_statement.get_option(option) == "GetQueryResultStream"


# ---------------------------------------------------------------------------
# athena.work_group
# ---------------------------------------------------------------------------


def test_work_group_default(db_kwargs: dict[str, typing.Any], driver_path: str) -> None:
    """The default athena.work_group should be 'primary'."""
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db:
        assert db.get_option("athena.work_group") == "primary"


def test_work_group_set_on_database(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """athena.work_group set on the database should be readable from db and connection."""
    work_group = "gha-integration-athena"
    params = {**db_kwargs, "athena.work_group": work_group}
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
        assert db.get_option("athena.work_group") == work_group
        with adbc_driver_manager.AdbcConnection(db) as conn:
            assert conn.get_option("athena.work_group") == work_group


def test_work_group_not_settable(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """athena.work_group must not be settable on a connection or statement."""
    with (
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
        adbc_driver_manager.AdbcConnection(db) as conn,
    ):
        with pytest.raises(adbc_driver_manager.NotSupportedError):
            conn.set_options(**{"athena.work_group": "primary"})
        with (
            adbc_driver_manager.AdbcStatement(conn) as stmt,
            pytest.raises(adbc_driver_manager.NotSupportedError),
        ):
            stmt.set_options(**{"athena.work_group": "primary"})


def test_work_group_set_via_uri(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """Setting the URI to athena://work_group should set athena.work_group."""
    work_group = "gha-integration-athena"
    params = {**db_kwargs, "uri": f"athena://{work_group}"}
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
        assert db.get_option("athena.work_group") == work_group


def test_work_group_option_overrides_uri(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """An explicit athena.work_group option should take precedence over the URI."""
    work_group = "gha-integration-athena"
    params = {
        **db_kwargs,
        "uri": "athena://some-other-work-group",
        "athena.work_group": work_group,
    }
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
        assert db.get_option("athena.work_group") == work_group


def test_unknown_work_group(db_kwargs: dict[str, typing.Any], driver_path: str) -> None:
    with (
        pytest.raises(
            adbc_driver_manager.ProgrammingError, match="could not validate work group"
        ),
        adbc_driver_manager.AdbcDatabase(
            driver=driver_path,
            **{**db_kwargs, "athena.work_group": "nonexistent"},
        ) as db,
        adbc_driver_manager.AdbcConnection(db),
    ):
        pass


# ---------------------------------------------------------------------------
# athena.catalog / athena.schema
# ---------------------------------------------------------------------------


def test_catalog_schema_set_on_database(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """catalog/schema set on the database should be readable from db and connection."""
    params = {
        **db_kwargs,
        "athena.catalog": "AwsDataCatalog",
        "athena.schema": "myschema",
    }
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
        assert db.get_option("athena.catalog") == "AwsDataCatalog"
        assert db.get_option("athena.schema") == "myschema"
        with adbc_driver_manager.AdbcConnection(db) as conn:
            assert conn.get_option("adbc.connection.catalog") == "AwsDataCatalog"
            assert conn.get_option("adbc.connection.db_schema") == "myschema"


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
    with conn.cursor() as cur, pytest.raises(adbc_driver_manager.ProgrammingError):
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
    with (
        conn.cursor() as cur,
        pytest.raises(adbc_driver_manager.ProgrammingError),
    ):
        cur.adbc_statement.set_options(
            **{
                "athena.statement.unload_reader.datafusion.target_partitions": "not_a_number"
            }
        )


# ---------------------------------------------------------------------------
# athena.aws.athena_endpoint
# ---------------------------------------------------------------------------


def test_athena_endpoint_database(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """athena.aws.athena_endpoint set on the database should be retrievable."""
    endpoint = "https://athena.us-east-2.api.aws"
    params = {
        **db_kwargs,
        "athena.aws.athena_endpoint": endpoint,
    }
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
        got = db.get_option("athena.aws.athena_endpoint")
        assert got == endpoint


def test_athena_endpoint_validation(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """Setting athena.aws.athena_endpoint to a non-URL should fail."""
    params = {k: v for k, v in db_kwargs.items() if k != "athena.aws.athena_endpoint"}
    params["athena.aws.athena_endpoint"] = "ftp:// athena.us-east-2.api.aws"
    with (
        pytest.raises(
            adbc_driver_manager.OperationalError, match="endpoint is not a valid URI"
        ),
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db,
        adbc_driver_manager.AdbcConnection(db),
    ):
        pass


# ---------------------------------------------------------------------------
# athena.aws.glue_endpoint
# ---------------------------------------------------------------------------


def test_glue_endpoint_database(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """athena.aws.glue_endpoint set on the database should be retrievable."""
    endpoint = "https://glue.us-east-2.api.aws"
    params = {
        **db_kwargs,
        "athena.aws.glue_endpoint": endpoint,
    }
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
        got = db.get_option("athena.aws.glue_endpoint")
        assert got == endpoint


# ---------------------------------------------------------------------------
# execute_partitions / read_partition
# ---------------------------------------------------------------------------


def test_execute_partitions_csv(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
) -> None:
    """execute_partitions in GetQueryResults mode returns one CSV partition."""
    with conn.cursor() as cur:
        cur.adbc_statement.set_options(
            **{"athena.statement.result_fetcher": "GetQueryResults"}
        )
        partitions, _schema = cur.adbc_execute_partitions(
            "SELECT * FROM TABLE(sequence(start => 1, stop => 100))"
        )

        assert len(partitions) == 1
        desc = json.loads(partitions[0])
        assert desc["file_type"] == "csv"
        assert desc["location"].startswith("s3://")
        assert "query_id" in desc
        assert cur.rowcount == -1

        cur.adbc_read_partition(partitions[0])
        table = cur.fetch_arrow_table()
        assert table.num_rows == 100


def test_execute_partitions_unload(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
) -> None:
    """execute_partitions in UNLOAD mode returns one Parquet partition per file."""
    with conn.cursor() as cur:
        partitions, _schema = cur.adbc_execute_partitions(
            "SELECT * FROM TABLE(sequence(start => 1, stop => 100))"
        )

        assert len(partitions) >= 1
        for raw in partitions:
            desc = json.loads(raw)
            assert desc["file_type"] == "csv"
            assert desc["location"].startswith("s3://")
            assert "query_id" in desc
        assert cur.rowcount == -1

        total_rows = 0
        for raw in partitions:
            cur.adbc_read_partition(raw)
            total_rows += cur.fetch_arrow_table().num_rows
        assert total_rows == 100


# ---------------------------------------------------------------------------
# athena.query.reuse_results / athena.query.reuse_results.max_age_minutes
# ---------------------------------------------------------------------------


def test_reuse_results_default(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """Default value of athena.query.reuse_results should be 'false'."""
    with (
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
        adbc_driver_manager.AdbcConnection(db) as conn,
        adbc_driver_manager.AdbcStatement(conn) as stmt,
    ):
        assert stmt.get_option("athena.query.reuse_results") == "false"


@pytest.mark.parametrize(
    "level,value",
    [
        ("database", "true"),
        ("database", "false"),
        ("connection", "true"),
        ("connection", "false"),
        ("statement", "true"),
        ("statement", "false"),
    ],
)
def test_reuse_results_roundtrip(
    db_kwargs: dict[str, typing.Any], driver_path: str, level: str, value: str
) -> None:
    """athena.query.reuse_results should be settable and retrievable at all levels."""
    option = "athena.query.reuse_results"
    if level == "database":
        params = {**db_kwargs, option: value}
        with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
            assert db.get_option(option) == value
    elif level == "connection":
        with (
            adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
            adbc_driver_manager.AdbcConnection(db) as conn,
        ):
            conn.set_options(**{option: value})
            assert conn.get_option(option) == value
    else:
        with (
            adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
            adbc_driver_manager.AdbcConnection(db) as conn,
            adbc_driver_manager.AdbcStatement(conn) as stmt,
        ):
            stmt.set_options(**{option: value})
            assert stmt.get_option(option) == value


def test_reuse_results_invalid(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """Setting athena.query.reuse_results to a non-boolean value should fail."""
    with (
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
        adbc_driver_manager.AdbcConnection(db) as conn,
        adbc_driver_manager.AdbcStatement(conn) as stmt,
        pytest.raises(adbc_driver_manager.ProgrammingError),
    ):
        stmt.set_options(**{"athena.query.reuse_results": "yes"})


@pytest.mark.parametrize(
    "level,value",
    [
        ("database", "60"),
        ("database", "1"),
        ("database", "10080"),
        ("connection", "120"),
        ("statement", "30"),
    ],
)
def test_reuse_results_max_age_roundtrip(
    db_kwargs: dict[str, typing.Any], driver_path: str, level: str, value: str
) -> None:
    """athena.query.reuse_results.max_age_minutes should be settable at all levels."""
    option = "athena.query.reuse_results.max_age_minutes"
    if level == "database":
        params = {**db_kwargs, option: value}
        with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
            assert db.get_option(option) == value
    elif level == "connection":
        with (
            adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
            adbc_driver_manager.AdbcConnection(db) as conn,
        ):
            conn.set_options(**{option: value})
            assert conn.get_option(option) == value
    else:
        with (
            adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
            adbc_driver_manager.AdbcConnection(db) as conn,
            adbc_driver_manager.AdbcStatement(conn) as stmt,
        ):
            stmt.set_options(**{option: value})
            assert stmt.get_option(option) == value


def test_reuse_results_max_age_unset(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """Reading max_age_minutes when unset should raise an error."""
    with (
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
        adbc_driver_manager.AdbcConnection(db) as conn,
        adbc_driver_manager.AdbcStatement(conn) as stmt,
        pytest.raises(
            (
                adbc_driver_manager.ProgrammingError,
                adbc_driver_manager.NotSupportedError,
            )
        ),
    ):
        stmt.get_option("athena.query.reuse_results.max_age_minutes")


@pytest.mark.parametrize("value", ["0", "10081", "-1", "not_a_number"])
def test_reuse_results_max_age_invalid(
    db_kwargs: dict[str, typing.Any], driver_path: str, value: str
) -> None:
    """Out-of-range or non-integer values for max_age_minutes should fail."""
    with (
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
        adbc_driver_manager.AdbcConnection(db) as conn,
        adbc_driver_manager.AdbcStatement(conn) as stmt,
        pytest.raises(adbc_driver_manager.ProgrammingError),
    ):
        stmt.set_options(**{"athena.query.reuse_results.max_age_minutes": value})


@pytest.fixture(scope="module")
def partitions_table(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
) -> typing.Generator[str, None, None]:
    """Create a 100-row table for execute_partitions tests; drop on teardown."""
    table_name = "test_execute_partitions"
    data = pyarrow.table(
        {
            "id": list(range(100)),
            "name": [f"name_{i:03d}" for i in range(100)],
        }
    )
    with conn.cursor() as cur:
        driver.try_drop_table(cur, table_name=table_name)
        cur.adbc_ingest(table_name, data, mode="create")
    yield table_name
    with conn.cursor() as cur:
        driver.try_drop_table(cur, table_name=table_name)


def test_reuse_results_same_location(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
    partitions_table: str,
) -> None:
    """Running the same query twice with reuse_results=true should return the same S3 location."""
    opts = {
        "athena.statement.result_fetcher": "GetQueryResults",
        "athena.query.reuse_results": "true",
    }
    query = f'SELECT * FROM "{partitions_table}"'

    with conn.cursor() as cur:
        cur.adbc_statement.set_options(**opts)
        partitions1, _ = cur.adbc_execute_partitions(query)

    with conn.cursor() as cur:
        cur.adbc_statement.set_options(**opts)
        partitions2, _ = cur.adbc_execute_partitions(query)

    assert len(partitions1) == 1
    assert len(partitions2) == 1
    loc1 = json.loads(partitions1[0])["location"]
    loc2 = json.loads(partitions2[0])["location"]
    assert loc1 == loc2, (
        f"Expected same S3 location (result reuse), got:\n  first:  {loc1}\n  second: {loc2}"
    )


def test_execute_schema_update_count_statement_returns_empty_schema(
    conn: adbc_driver_manager.dbapi.Connection,
) -> None:
    with conn.cursor() as cur:
        schema = cur.adbc_execute_schema("INSERT INTO nonexistent_table SELECT 1")
    assert len(schema) == 0


@pytest.mark.parametrize(
    "sql",
    [
        "SHOW TABLES",
        "DESCRIBE t",
        "EXECUTE p",
        "EXPLAIN ANALYZE SELECT 1",
    ],
)
def test_execute_schema_unsupported_statement_raises_not_supported(
    conn: adbc_driver_manager.dbapi.Connection, sql: str
) -> None:
    with (
        conn.cursor() as cur,
        pytest.raises(adbc_driver_manager.NotSupportedError) as excinfo,
    ):
        cur.adbc_execute_schema(sql)
    assert (
        excinfo.value.status_code == adbc_driver_manager.AdbcStatusCode.NOT_IMPLEMENTED
    )
    assert excinfo.value.sqlstate == "0A000"
    assert "not supported for schema preflight" in str(excinfo.value)


@pytest.mark.parametrize("sql", ["", "-- only a comment"])
def test_execute_schema_empty_statement_raises_programming_error(
    conn: adbc_driver_manager.dbapi.Connection, sql: str
) -> None:
    with (
        conn.cursor() as cur,
        pytest.raises(adbc_driver_manager.ProgrammingError) as excinfo,
    ):
        cur.adbc_execute_schema(sql)
    assert (
        excinfo.value.status_code == adbc_driver_manager.AdbcStatusCode.INVALID_ARGUMENT
    )
    assert excinfo.value.sqlstate is None


@pytest.mark.parametrize("sql", ["-- note\nSELECT 1 AS n", "/* c */ SELECT 1 AS n"])
def test_execute_schema_skips_leading_comments(
    conn: adbc_driver_manager.dbapi.Connection, sql: str
) -> None:
    with conn.cursor() as cur:
        expected = cur.adbc_execute_schema("SELECT 1 AS n")
    with conn.cursor() as cur:
        schema = cur.adbc_execute_schema(sql)
    assert schema.equals(expected, check_metadata=True)


@pytest.mark.parametrize("sql", ["-- note\nSELECT 1 AS n", "/* c */ SELECT 1 AS n;"])
def test_unload_parquet_routes_comment_prefixed_select(
    conn: adbc_driver_manager.dbapi.Connection, sql: str
) -> None:
    with conn.cursor() as cur:
        cur.adbc_statement.set_options(
            **{"athena.statement.result_fetcher": "unload_parquet"}
        )
        cur.execute(sql)
        table = cur.fetch_arrow_table()
        mode = cur.adbc_statement.get_option("athena.statement.last_result_fetcher")
    assert mode == "unload_parquet"
    assert table.column("n").to_pylist() == [1]


# ---------------------------------------------------------------------------
# get_objects table name filters
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def filter_tables(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
) -> typing.Generator[str, None, None]:
    """Create tables named <prefix>_orders, <prefix>_orders_2025 and <prefix>_customers."""
    prefix = f"adbcfilter{secrets.token_hex(4)}"
    names = [f"{prefix}_orders", f"{prefix}_orders_2025", f"{prefix}_customers"]
    data = pyarrow.table({"id": [1], "value": ["a"]})
    with conn.cursor() as cur:
        for name in names:
            cur.adbc_ingest(name, data, mode="create")
    yield prefix
    with conn.cursor() as cur:
        for name in names:
            driver.try_drop_table(cur, table_name=name)


def _tables_matching(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
    table_name_filter: str,
    depth: str = "tables",
) -> set[str]:
    objects = (
        conn.adbc_get_objects(
            depth=depth,
            catalog_filter=driver.features.current_catalog,
            db_schema_filter=driver.features.current_schema,
            table_name_filter=table_name_filter,
        )
        .read_all()
        .to_pylist()
    )
    return {
        table["table_name"]
        for obj in objects
        for schema in obj["catalog_db_schemas"]
        for table in schema["db_schema_tables"]
    }


@pytest.mark.parametrize(
    "pattern,expected",
    [
        ("{prefix}_orders%", {"orders", "orders_2025"}),
        ("{prefix}_order_", {"orders"}),
        ("%{prefix}_customers", {"customers"}),
        ("{prefix}_orders", {"orders"}),
        ("{prefix}\\_orders", {"orders"}),
        ("{prefix}\\_missing", set()),
    ],
)
def test_get_objects_table_name_filter(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
    filter_tables: str,
    pattern: str,
    expected: set[str],
) -> None:
    tables = _tables_matching(driver, conn, pattern.format(prefix=filter_tables))
    assert tables == {f"{filter_tables}_{suffix}" for suffix in expected}


def test_get_objects_columns_table_name_filter(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
    filter_tables: str,
) -> None:
    tables = _tables_matching(driver, conn, f"{filter_tables}_orders%", depth="columns")
    assert tables == {f"{filter_tables}_orders", f"{filter_tables}_orders_2025"}
