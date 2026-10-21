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

import functools
import os
import re
import uuid
from pathlib import Path

from adbc_drivers_validation import model

# Path on s3 where Athena tables are stored, e.g. s3://my-test-bucket/athena-tables
ATHENA_TABLES_LOCATION_ENV_VAR = "ATHENA_TABLES_LOCATION"


def _athena_tables() -> str:
    path = os.environ.get(ATHENA_TABLES_LOCATION_ENV_VAR)
    if not path:
        raise RuntimeError(
            f"Environment variable {ATHENA_TABLES_LOCATION_ENV_VAR} must be set to an S3 path "
            "for Athena tables (e.g. s3://my-test-bucket/athena-tables)"
        )
    return path


class AthenaQuirks(model.DriverQuirks):
    name = "athena"
    driver = "adbc_driver_athena"
    driver_name = "ADBC Driver Foundry Driver for Amazon Athena"
    vendor_name = "Amazon Athena"
    vendor_version = "Athena engine version 3"
    short_version = "3"
    features = model.DriverFeatures(
        get_objects=True,
        statement_bulk_ingest=True,
        current_catalog="AwsDataCatalog",
        current_schema="default",
        connection_set_current_catalog=True,
        connection_set_current_schema=True,
        connection_get_table_schema=True,
        secondary_catalog="s3tablescatalog/columnar-test-ghatestcatalog",
        secondary_schema="myschema",
        metadata_type_name=True,
        statement_execute_schema=True,
    )
    setup = model.DriverSetup(
        database={
            "athena.output_location": model.FromEnv(
                "ATHENA_OUTPUT_LOCATION", optional=True
            ),
            "athena.work_group": model.FromEnv("ATHENA_WORK_GROUP", optional=True),
        },
        connection={},
        statement={
            # TODO(lidavidm): set this via setup_statement hook instead
            "athena.ingest.location": model.FromEnv(
                ATHENA_TABLES_LOCATION_ENV_VAR, template="{}/ingest-location/"
            ),
            "athena.ingest.staging_location": model.FromEnv(
                ATHENA_TABLES_LOCATION_ENV_VAR, template="{}/ingest-staging-location/"
            ),
        },
    )

    def is_table_not_found(self, table_name: str, error: Exception) -> bool:
        return f"Table {table_name} not found" in str(error)

    @property
    def queries_paths(self) -> tuple[Path]:
        return (Path(__file__).parent.parent / "queries",)

    @functools.cached_property
    def query_set(self) -> model.QuerySet:
        queries = super().query_set.queries.copy()

        new_queries = {}
        for name, query in queries.items():
            if not name.startswith("type/select/"):
                continue
            if name.endswith("_unload_parquet"):
                continue
            statement = query.metadata().setup.statement
            if statement and "athena.statement.execution_mode" in statement.options:
                continue

            new_name = f"{name}_unload_parquet"
            if new_name in queries:
                # A hand-written override for this variant exists (e.g. to xfail
                # a type UNLOAD can't handle); don't clobber it with a generated
                # one.
                continue
            metadata = [
                {
                    "setup": {
                        "statement": {
                            "options": {
                                "athena.statement.execution_mode": {
                                    "apply": "unload_parquet",
                                    "revert": "getqueryresults",
                                }
                            }
                        }
                    },
                    "tags": {
                        "variant": "UnloadParquet",
                    },
                }
            ]
            metadata.extend(query.metadata_paths or [])
            new_queries[new_name] = model.Query(
                name=new_name,
                query=query.query,
                metadata_paths=metadata,
            )

        queries.update(new_queries)
        return model.QuerySet(queries=queries)

    def query_override(self, context: str, default: str) -> str:
        if context == "TestIngest.test_many_columns":
            return default.replace("COUNT(*)", "COUNT(*) AS count")
        if context == "TestStatement.sample_table":
            return (
                "CREATE EXTERNAL TABLE `sample_table` (id INT, value VARCHAR(100)) "
                f"LOCATION '{_athena_tables()}/sample_table/'"
            )
        if context == "TestConnection.test_get_table_schema_schema":
            # The base query is a Trino DML `CREATE TABLE "myschema"."..." (...)`,
            # which Athena rejects: a managed CREATE TABLE requires CTAS, and
            # bare VARCHAR is invalid in Hive DDL. Rewrite as a Hive external
            # table (backtick-quoted, sized VARCHAR, explicit LOCATION).
            return (
                "CREATE EXTERNAL TABLE "
                "`myschema`.`test_get_table_schema_schema` "
                "(spam INT, eggs VARCHAR(100)) "
                f"LOCATION '{_athena_tables()}/"
                "test_get_table_schema_schema/'"
            )
        return super().query_override(context, default)

    # Athena has two SQL parsers with different quoting rules:
    #   - DDL (Hive SQL): CREATE EXTERNAL TABLE, DROP TABLE → backtick-quoted
    #   - DML (Trino SQL): SELECT, INSERT INTO, CTAS        → double-quoted (ANSI)
    # Using the wrong quote style in either context produces MALFORMED_QUERY.
    # quote_one_identifier is used for DML (verification SELECTs, etc.),
    # while drop_table is overridden below to emit Hive-style DDL with backticks.
    # See DESIGN.md §5 for the full explanation.

    def quote_one_identifier(self, identifier: str) -> str:
        # Double-quotes for DML (Trino SQL engine).
        identifier = identifier.replace('"', '""')
        return f'"{identifier}"'

    def drop_table(
        self,
        *,
        table_name: str,
        schema_name: str | None = None,
        catalog_name: str | None = None,
        if_exists: bool = True,
        temporary: bool = False,
    ) -> str:
        # Backticks for DDL (Hive SQL parser). The base class uses
        # quote_one_identifier here, which would produce double-quotes that
        # Athena's DDL parser rejects.
        if temporary:
            raise NotImplementedError

        def quote(ident: str) -> str:
            return "`" + ident.replace("`", "``") + "`"

        name = ".".join(
            quote(part) for part in (catalog_name, schema_name, table_name) if part
        )
        if if_exists:
            return f"DROP TABLE IF EXISTS {name}"
        return f"DROP TABLE {name}"

    def split_statement(self, statement: str) -> list[str]:
        """
        Split a SQL statement into individual statements.
        Athena can't handle multiple queries in a single statement.
        """
        # Can't use quirks.split_statement; sqlglot appears to mangle '' escapes
        run_id = uuid.uuid4().hex
        parts = re.split(r";(?=(?:[^']*'[^']*')*[^']*$)", statement)
        statements = []
        for p in parts:
            s = p.strip().replace("{uuid}", run_id)
            if "{athena_tables}" in s:
                s = s.replace("{athena_tables}", _athena_tables())
            if s:
                statements.append(s)
        return statements


@functools.cache
def get_quirks(version: str) -> AthenaQuirks:
    return AthenaQuirks()
