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


@pytest.mark.feature(group="Authentication", name="Use explicit region")
def test_region(driver: model.DriverQuirks, driver_path: str) -> None:
    """Specifying a wrong region should fail with an endpoint or auth error."""
    params = {
        **driver.setup.database,
        # Use a region where there are no data catalogs for this account
        "athena.aws.region": "ap-east-1",
    }
    with pytest.raises(adbc_driver_manager.ProgrammingError):
        with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
            with adbc_driver_manager.AdbcConnection(db):
                pass


@pytest.mark.feature(group="Authentication", name="Use access key+secret key")
def test_access_key(driver: model.DriverQuirks, driver_path: str) -> None:
    """Specifying invalid credentials should fail to connect."""
    params = {
        **driver.setup.database,
        "athena.aws.access_key_id": "invalid_access_key",
        "athena.aws.secret_access_key": "invalid_secret_key",
        "athena.aws.region": "us-east-1",
    }
    with pytest.raises(
        adbc_driver_manager.ProgrammingError,
        match="UnrecognizedClientException|InvalidClientTokenId",
    ):
        with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
            with adbc_driver_manager.AdbcConnection(db):
                pass


@pytest.mark.feature(group="Authentication", name="Use explicit profile name")
def test_profile_name(driver: model.DriverQuirks, driver_path: str) -> None:
    """Specifying an invalid profile name should fail to connect."""
    params = {
        **driver.setup.database,
        "athena.aws.profile": "invalid_profile_name",
    }
    with pytest.raises(
        adbc_driver_manager.ProgrammingError,
        match="profile",
    ):
        with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
            with adbc_driver_manager.AdbcConnection(db) as conn:
                with adbc_driver_manager.AdbcStatement(conn) as stmt:
                    stmt.set_sql_query("SELECT 1")
                    handle, _ = stmt.execute_query()
                    with handle:
                        pass
