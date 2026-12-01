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
# athena.statement.output_location
# ---------------------------------------------------------------------------


def test_output_location_database(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """athena.statement.output_location set on the database should be retrievable."""
    location = "s3://example-bucket/prefix/"
    params = {
        **db_kwargs,
        "athena.statement.output_location": location,
    }
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
        got = db.get_option("athena.statement.output_location")
        assert got == location


def test_output_location_connection(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """athena.statement.output_location set on the connection should be retrievable."""
    location = "s3://example-bucket/connection-prefix/"
    with (
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
        adbc_driver_manager.AdbcConnection(db) as conn,
    ):
        conn.set_options(**{"athena.statement.output_location": location})
        got = conn.get_option("athena.statement.output_location")
        assert got == location


def test_output_location_statement(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """athena.statement.output_location set on a statement should be retrievable."""
    location = "s3://example-bucket/statement-prefix/"
    with (
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
        adbc_driver_manager.AdbcConnection(db) as conn,
        adbc_driver_manager.AdbcStatement(conn) as stmt,
    ):
        stmt.set_options(**{"athena.statement.output_location": location})
        got = stmt.get_option("athena.statement.output_location")
        assert got == location


def test_output_location_validation(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """Setting athena.statement.output_location to a non-s3:// value should fail."""
    params = {
        k: v for k, v in db_kwargs.items() if k != "athena.statement.output_location"
    }
    params["athena.statement.output_location"] = "not-s3://bucket/"
    with pytest.raises(adbc_driver_manager.ProgrammingError, match="s3://"):
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **params)


@pytest.mark.parametrize(
    "level,mode",
    [
        ("database", "auto"),
        ("database", "GetQueryResults"),
        ("connection", "auto"),
        ("connection", "GetQueryResults"),
        ("statement", "auto"),
        ("statement", "GetQueryResults"),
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


@pytest.mark.parametrize("mode", ["true", "unload_parquet"])
def test_execution_mode_invalid(
    db_kwargs: dict[str, typing.Any], driver_path: str, mode: str
) -> None:
    """Setting athena.statement.result_fetcher to an unknown value should fail."""
    with (
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
        adbc_driver_manager.AdbcConnection(db) as conn,
        adbc_driver_manager.AdbcStatement(conn) as stmt,
        pytest.raises(adbc_driver_manager.ProgrammingError),
    ):
        stmt.set_options(**{"athena.statement.result_fetcher": mode})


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


@pytest.mark.affected_by("engine", "storage")
def test_execution_mode_stream_accepted_on_athena_duckdb(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """GetQueryResultStream is accepted on the DuckDB engine."""
    option = "athena.statement.result_fetcher"
    with adbc_driver_manager.dbapi.connect(
        driver=driver_path, db_kwargs=db_kwargs, autocommit=True
    ) as conn:
        if conn.adbc_get_info()["vendor_version"] == "Athena engine version 3":
            pytest.skip("the stream mode exists only on the DuckDB engine")
        conn.adbc_connection.set_options(**{option: "GetQueryResultStream"})
        assert conn.adbc_connection.get_option(option) == "GetQueryResultStream"


@pytest.mark.affected_by("engine", "storage")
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
            pytest.skip("the stream mode exists only on the DuckDB engine")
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
# athena.engine_version
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "value", ["Athena engine version 4", "Athena DuckDB", "AUTO", "duckdb"]
)
def test_engine_version_invalid(
    db_kwargs: dict[str, typing.Any], driver_path: str, value: str
) -> None:
    """Setting athena.engine_version to anything but an engine's exact name fails."""
    params = {**db_kwargs, "athena.engine_version": value}
    with pytest.raises(
        adbc_driver_manager.ProgrammingError,
        match='value must be one of "Athena engine version 3", "DuckDB"',
    ):
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **params)


@pytest.mark.affected_by("engine", "enforced")
def test_engine_version_set_on_database(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """athena.engine_version naming the connection's own engine is accepted by
    the service and readable from the database and the connection."""
    with adbc_driver_manager.dbapi.connect(
        driver=driver_path, db_kwargs=db_kwargs, autocommit=True
    ) as conn:
        engine_version = conn.adbc_get_info()["vendor_version"]
    params = {**db_kwargs, "athena.engine_version": engine_version}
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
        assert db.get_option("athena.engine_version") == engine_version
        with adbc_driver_manager.AdbcConnection(db) as conn:
            assert conn.get_option("athena.engine_version") == engine_version
    with adbc_driver_manager.dbapi.connect(
        driver=driver_path, db_kwargs=params, autocommit=True
    ) as conn:
        assert conn.adbc_get_info()["vendor_version"] == engine_version
        with conn.cursor() as cur:
            cur.execute("SELECT 1 AS n")
            assert cur.fetchall() == [(1,)]


@pytest.mark.affected_by("enforced")
def test_engine_version_of_another_engine_fails_on_an_enforced_work_group(
    driver: model.DriverQuirks, db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """A work group that enforces its configuration allows only its own engine."""
    if not driver.target.enforced:
        pytest.skip("the work group does not enforce its configuration")
    other = "Athena engine version 3" if driver.target.engine == "duckdb" else "DuckDB"
    params = {**db_kwargs, "athena.engine_version": other}
    with (
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db,
        pytest.raises(
            adbc_driver_manager.ProgrammingError,
            match="has EnforceWorkGroupConfiguration enabled",
        ),
    ):
        adbc_driver_manager.AdbcConnection(db)


def test_engine_version_not_settable(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """athena.engine_version must not be settable on a connection or statement."""
    with (
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
        adbc_driver_manager.AdbcConnection(db) as conn,
    ):
        with pytest.raises(adbc_driver_manager.NotSupportedError):
            conn.set_options(**{"athena.engine_version": "DuckDB"})
        with (
            adbc_driver_manager.AdbcStatement(conn) as stmt,
            pytest.raises(adbc_driver_manager.NotSupportedError),
        ):
            stmt.set_options(**{"athena.engine_version": "DuckDB"})


# ---------------------------------------------------------------------------
# athena.work_group
# ---------------------------------------------------------------------------


def test_work_group_default(db_kwargs: dict[str, typing.Any], driver_path: str) -> None:
    """The default athena.work_group should be 'primary'."""
    params = {k: v for k, v in db_kwargs.items() if k != "athena.work_group"}
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
        assert db.get_option("athena.work_group") == "primary"


def test_work_group_set_on_database(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """athena.work_group set on the database should be readable from db and connection."""
    work_group = db_kwargs["athena.work_group"]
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
    """Setting the URI to athena:///work_group should set athena.work_group."""
    work_group = db_kwargs["athena.work_group"]
    params = {k: v for k, v in db_kwargs.items() if k != "athena.work_group"}
    params["uri"] = f"athena:///{work_group}"
    with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
        assert db.get_option("athena.work_group") == work_group


def test_work_group_option_overrides_uri(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """An explicit athena.work_group option should take precedence over the URI."""
    work_group = db_kwargs["athena.work_group"]
    params = {
        **db_kwargs,
        "uri": "athena:///some-other-work-group",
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


@pytest.mark.affected_by("storage")
def test_execute_partitions(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
) -> None:
    """execute_partitions returns one descriptor naming the Athena query, and is
    not supported with managed query results."""
    with conn.cursor() as cur:
        cur.adbc_statement.set_options(
            **{"athena.statement.result_fetcher": "GetQueryResults"}
        )
        if driver.target.storage == "managed":
            with pytest.raises(
                adbc_driver_manager.NotSupportedError, match="managed query results"
            ):
                cur.adbc_execute_partitions("SELECT 1 AS n")
            return
        partitions, _schema = cur.adbc_execute_partitions(driver.numbers_query(100))

        assert len(partitions) == 1
        desc = json.loads(partitions[0])
        assert set(desc) == {"location", "query_id"}
        assert desc["location"].startswith("s3://")
        assert cur.rowcount == -1

        cur.adbc_read_partition(partitions[0])
        table = cur.fetch_arrow_table()
        assert table.num_rows == 100


# ---------------------------------------------------------------------------
# athena.statement.result_reuse_by_age.enabled / athena.statement.result_reuse_by_age.max_age_in_minutes
# ---------------------------------------------------------------------------


def test_reuse_results_default(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """Default value of athena.statement.result_reuse_by_age.enabled should be 'false'."""
    with (
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
        adbc_driver_manager.AdbcConnection(db) as conn,
        adbc_driver_manager.AdbcStatement(conn) as stmt,
    ):
        assert (
            stmt.get_option("athena.statement.result_reuse_by_age.enabled") == "false"
        )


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
    """athena.statement.result_reuse_by_age.enabled should be settable and retrievable at all levels."""
    option = "athena.statement.result_reuse_by_age.enabled"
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
    """Setting athena.statement.result_reuse_by_age.enabled to a non-boolean value should fail."""
    with (
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **db_kwargs) as db,
        adbc_driver_manager.AdbcConnection(db) as conn,
        adbc_driver_manager.AdbcStatement(conn) as stmt,
        pytest.raises(adbc_driver_manager.ProgrammingError),
    ):
        stmt.set_options(**{"athena.statement.result_reuse_by_age.enabled": "yes"})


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
    """athena.statement.result_reuse_by_age.max_age_in_minutes should be settable at all levels."""
    option = "athena.statement.result_reuse_by_age.max_age_in_minutes"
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
        stmt.get_option("athena.statement.result_reuse_by_age.max_age_in_minutes")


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
        stmt.set_options(
            **{"athena.statement.result_reuse_by_age.max_age_in_minutes": value}
        )


@pytest.fixture(scope="module")
def partitions_table(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
) -> typing.Generator[str, None, None]:
    """Create a 100-row table for execute_partitions tests; drop on teardown."""
    if driver.target.engine == "duckdb":
        pytest.skip("Athena does not support query result reuse on the DuckDB engine")
    if driver.target.storage == "managed":
        pytest.skip(
            "result locations are read through execute_partitions, which needs a bucket"
        )
    table_name = "test_execute_partitions"
    with conn.cursor() as cur:
        driver.try_drop_table(cur, table_name=table_name)
        cur.execute(
            driver.create_table_as(
                table_name,
                "SELECT CAST(n AS INTEGER) AS id, CAST(n AS VARCHAR) AS name "
                f"FROM ({driver.numbers_query(100)}) AS numbers",
            )
        )
    yield table_name
    with conn.cursor() as cur:
        driver.try_drop_table(cur, table_name=table_name)


@pytest.mark.affected_by("storage", "enforced")
def test_reuse_results_same_location(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
    partitions_table: str,
) -> None:
    """Running the same query twice with result reuse enabled should return the same S3 location."""
    opts = {
        "athena.statement.result_fetcher": "GetQueryResults",
        "athena.statement.result_reuse_by_age.enabled": "true",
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


@pytest.mark.affected_by("engine", "storage")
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
@pytest.mark.affected_by("engine")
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
@pytest.mark.affected_by("engine", "storage")
def test_execute_schema_skips_leading_comments(
    conn: adbc_driver_manager.dbapi.Connection, sql: str
) -> None:
    with conn.cursor() as cur:
        expected = cur.adbc_execute_schema("SELECT 1 AS n")
    with conn.cursor() as cur:
        schema = cur.adbc_execute_schema(sql)
    assert schema.equals(expected, check_metadata=True)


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
    with conn.cursor() as cur:
        for name in names:
            cur.execute(driver.create_table_as(name, "SELECT 1 AS id, 'a' AS value"))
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
