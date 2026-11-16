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

import adbc_drivers_validation.tests.statement as statement_tests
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
    def test_last_execution_mode(
        self,
        subtests,
        driver: model.DriverQuirks,
        conn,
    ) -> None:
        """last_execution_mode reflects the actual execution path taken."""
        with conn.cursor() as cursor:
            cursor.adbc_statement.set_options(
                **{"athena.statement.execution_mode": "unload_parquet"}
            )

            for query, mode in (
                ("DROP TABLE IF EXISTS test_last_execution_mode", "GetQueryResults"),
                ("WITH cte AS (SELECT 1 AS n) SELECT n FROM cte", "unload_parquet"),
            ):
                with subtests.test(query=query, expected_mode=mode):
                    cursor.adbc_statement.set_sql_query(query)
                    reader, _ = cursor.adbc_statement.execute_query()
                    reader.release()
                    actual = cursor.adbc_statement.get_option(
                        "athena.statement.last_execution_mode"
                    )
                    assert actual == mode
