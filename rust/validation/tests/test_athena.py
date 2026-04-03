# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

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
