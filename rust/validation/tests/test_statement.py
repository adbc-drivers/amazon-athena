# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

import adbc_driver_manager
import adbc_drivers_validation.tests.statement as statement_tests
import pytest
from adbc_drivers_validation import model

from . import athena


def pytest_generate_tests(metafunc) -> None:
    quirks = athena.get_quirks(metafunc.config.getoption("vendor_version"))
    if metafunc.definition.name == "test_last_execution_mode":
        metafunc.parametrize(
            "driver",
            [f"{quirks.name}:{quirks.short_version}"],
            scope="module",
            indirect=["driver"],
        )
    else:
        return statement_tests.generate_tests([quirks], metafunc)


class TestStatement(statement_tests.TestStatement):
    @pytest.mark.parametrize(
        "mode,q,expected",
        [
            ("getqueryresults", "SELECT 1", "getqueryresults"),
            (
                "unload_parquet",
                "WITH cte AS (SELECT 1 AS n) SELECT n FROM cte",
                "unload_parquet",
            ),
        ],
    )
    def test_last_execution_mode(
        self,
        driver: model.DriverQuirks,
        driver_path: str,
        mode: str,
        q: str,
        expected: str,
    ) -> None:
        """last_execution_mode reflects the actual execution path taken."""
        with adbc_driver_manager.AdbcDatabase(
            driver=driver_path, **driver.setup.database
        ) as db:
            with adbc_driver_manager.AdbcConnection(db) as conn:
                with adbc_driver_manager.AdbcStatement(conn) as stmt:
                    stmt.set_options(**{"athena.statement.execution_mode": mode})
                    stmt.set_sql_query(q)
                    reader, _ = stmt.execute_query()
                    reader.release()
                    assert (
                        stmt.get_option("athena.statement.last_execution_mode")
                        == expected
                    )
