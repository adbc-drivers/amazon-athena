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

import secrets
import typing

import adbc_driver_manager.dbapi
import adbc_drivers_validation.tests.connection as connection_tests
import pytest
from adbc_drivers_validation import model

from . import athena


def pytest_generate_tests(metafunc) -> None:
    quirks = [athena.get_quirks(metafunc.config.getoption("vendor_version"))]
    return connection_tests.generate_tests(quirks, metafunc)


class TestConnection(connection_tests.TestConnection):
    @pytest.fixture(scope="class")
    @classmethod
    def get_objects_table(
        cls,
        driver: model.DriverQuirks,
        conn: adbc_driver_manager.dbapi.Connection,
    ) -> typing.Generator[tuple[str | None, str | None, str], None, None]:
        table_name = f"getobjects{secrets.token_hex(8)}"
        table_id = (
            driver.features.current_catalog,
            driver.features.current_schema,
            table_name,
        )
        with conn.cursor() as cursor:
            driver.try_drop_table(cursor, table_name=table_name)
            cursor.execute(
                athena.create_table_as(
                    table_name,
                    "SELECT * FROM (VALUES (1, CAST(NULL AS VARCHAR)),"
                    " (CAST(NULL AS INTEGER), 'foo'), (42, 'spam')) AS t(ints, strs)",
                )
            )
        yield table_id
        with conn.cursor() as cursor:
            driver.try_drop_table(cursor, table_name=table_name)
