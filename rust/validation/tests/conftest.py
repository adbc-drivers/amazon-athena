# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

import sys
from pathlib import Path

import adbc_drivers_validation.model
import adbc_drivers_validation.tests.conftest
import pytest
from adbc_drivers_validation.tests.conftest import (  # noqa: F401
    conn,
    conn_factory,
    db_kwargs,
    manual_test,
)
from adbc_drivers_validation.tests.conftest import (
    pytest_collection_modifyitems as _base_pytest_collection_modifyitems,
)

from . import athena


def pytest_collection_modifyitems(
    session: pytest.Session, config: pytest.Config, items: list[pytest.Item]
) -> None:
    _base_pytest_collection_modifyitems(session, config, items)
    for item in items:
        # Athena does not support CREATE TABLE ... (id INT) without a LOCATION
        # or Iceberg/managed table format. test_rows_affected uses this pattern
        # and is fundamentally incompatible with Athena.
        if "test_rows_affected" in item.nodeid:
            item.add_marker(
                pytest.mark.xfail(
                    reason="Athena does not support CREATE TABLE without LOCATION or Iceberg format",
                    strict=False,
                )
            )


def pytest_addoption(parser):
    adbc_drivers_validation.tests.conftest.pytest_addoption(parser)
    parser.addoption("--vendor-version", action="store", default="unknown")


@pytest.fixture(scope="session")
def driver(request, pytestconfig) -> adbc_drivers_validation.model.DriverQuirks:
    driver = request.param
    assert driver.startswith("athena")
    return athena.get_quirks(pytestconfig.getoption("vendor_version"))


@pytest.fixture(scope="session")
def driver_path(driver: adbc_drivers_validation.model.DriverQuirks) -> str:
    ext = {
        "win32": "dll",
        "darwin": "dylib",
    }.get(sys.platform, "so")
    return str(
        Path(__file__).parent.parent.parent
        / f"build/libadbc_driver_{driver.name}.{ext}"
    )
