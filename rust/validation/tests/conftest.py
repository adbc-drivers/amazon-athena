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
        query = getattr(item, "callspec", None) and item.callspec.params.get("query")
        if (
            "test_execute_schema[" in item.nodeid
            and query is not None
            and query.name.endswith("_unload_parquet")
            and query.metadata().tags.broken_vendor
        ):
            item.add_marker(
                pytest.mark.skip(
                    reason="UNLOAD rejects this type but the GetQueryResults schema "
                    "probe succeeds, so the strict broken-vendor xfail would XPASS"
                )
            )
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
