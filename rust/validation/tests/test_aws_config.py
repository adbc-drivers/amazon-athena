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
        "athena.region": "ap-east-1",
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
        "athena.auth_type": "access_key",
        "athena.aws.access_key_id": "invalid_access_key",
        "athena.aws.secret_access_key": "invalid_secret_key",
        "athena.region": "us-east-1",
    }
    with pytest.raises(
        adbc_driver_manager.ProgrammingError,
        match="UnrecognizedClientException|InvalidClientTokenId",
    ) as excinfo:
        with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
            with adbc_driver_manager.AdbcConnection(db):
                pass
    assert "request ID" in repr(excinfo.value)


@pytest.mark.feature(group="Authentication", name="Reject unknown auth type")
def test_auth_type_invalid(driver: model.DriverQuirks, driver_path: str) -> None:
    """An unknown athena.auth_type value should be rejected."""
    params = {
        **driver.setup.database,
        "athena.auth_type": "not_a_real_auth_type",
    }
    with pytest.raises(adbc_driver_manager.ProgrammingError):
        with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params):
            pass


@pytest.mark.feature(
    group="Authentication", name="access_key auth requires credentials"
)
def test_auth_type_access_key_missing_credentials(
    driver: model.DriverQuirks, driver_path: str
) -> None:
    """access_key auth without access_key_id/secret_access_key should error."""
    params = {
        **driver.setup.database,
        "athena.auth_type": "access_key",
    }
    with pytest.raises(adbc_driver_manager.ProgrammingError, match="access_key_id"):
        with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
            with adbc_driver_manager.AdbcConnection(db):
                pass


@pytest.mark.feature(group="Authentication", name="profile auth requires profile")
def test_auth_type_profile_missing_profile(
    driver: model.DriverQuirks, driver_path: str
) -> None:
    """profile auth without athena.aws.profile should error."""
    params = {
        **driver.setup.database,
        "athena.auth_type": "profile",
    }
    with pytest.raises(adbc_driver_manager.ProgrammingError, match="profile"):
        with adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db:
            with adbc_driver_manager.AdbcConnection(db):
                pass
