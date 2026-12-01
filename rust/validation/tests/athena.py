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

import dataclasses
import functools
import os
import re
import uuid
from pathlib import Path

from adbc_drivers_validation import model

# The dimensions a target can differ in from the default target. See the
# Validation Tests section of docs/DESIGN.md.
DIMENSIONS = ("engine", "storage", "enforced")


@dataclasses.dataclass(frozen=True)
class Target:
    """A work group setup the validation suite runs against."""

    name: str
    engine: str  # "duckdb" or "v3"
    storage: str  # "managed" (managed query results) or "bucket"
    enforced: bool  # EnforceWorkGroupConfiguration

    @property
    def work_group(self) -> str:
        return f"adbc-ci-{self.name}"

    @property
    def engine_version(self) -> str:
        return "DuckDB" if self.engine == "duckdb" else "Athena engine version 3"

    @property
    def auto_result_fetcher(self) -> str:
        """The fetcher the auto result fetcher selects on this target."""
        if self.engine == "duckdb" and self.storage == "managed":
            return "GetQueryResultStream"
        return "GetQueryResults"

    def differs_in(self) -> set[str]:
        """The dimensions in which this target differs from the default."""
        return {
            dimension
            for dimension in DIMENSIONS
            if getattr(self, dimension) != getattr(DEFAULT_TARGET, dimension)
        }


DEFAULT_TARGET = Target("duckdb", "duckdb", "managed", False)

TARGETS = {
    target.name: target
    for target in (
        DEFAULT_TARGET,
        Target("duckdb-bucket", "duckdb", "bucket", False),
        Target("duckdb-managed-enforced", "duckdb", "managed", True),
        Target("duckdb-bucket-enforced", "duckdb", "bucket", True),
        Target("v3", "v3", "bucket", False),
        Target("v3-managed", "v3", "managed", False),
    )
}


def get_target(version: str) -> Target:
    """The target named by --vendor-version; the default when none is given."""
    if version in ("unknown", "latest"):
        return DEFAULT_TARGET
    try:
        return TARGETS[version]
    except KeyError:
        raise ValueError(
            f"unknown --vendor-version {version!r}; expected one of {sorted(TARGETS)}"
        ) from None


# Path on s3 where Athena tables are stored, e.g. s3://my-test-bucket/athena-tables
ATHENA_TABLES_LOCATION_ENV_VAR = "ATHENA_TABLES_LOCATION"


# A query case's `CREATE TABLE <name> (<columns>) WITH (type = 'hive',
# location = '<path>')` setup statement (DuckDB engine), which split_statement
# rewrites to Hive DDL for engine version 3.
_HIVE_TABLE = re.compile(
    r"^CREATE\s+TABLE\s+(?P<table>.*?\))\s*WITH\s*\(\s*type\s*=\s*'hive'\s*,"
    r"\s*location\s*=\s*(?P<location>'[^']*')\s*\)$",
    re.DOTALL | re.IGNORECASE,
)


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
    features = model.DriverFeatures(
        get_objects=True,
        current_catalog="AwsDataCatalog",
        current_schema="default",
        connection_set_current_catalog=True,
        connection_set_current_schema=True,
        connection_get_table_schema=True,
        secondary_catalog="s3tablescatalog/columnar-test-ghatestcatalog",
        secondary_schema="myschema",
        metadata_type_name=True,
        statement_bind=True,
        statement_execute_schema=True,
        statement_get_parameter_schema=True,
        statement_prepare=True,
    )

    def __init__(self, target: Target) -> None:
        self.target = target
        self.vendor_version = target.engine_version
        self.short_version = target.name
        database: dict[str, str | model.FromEnv] = {
            # ATHENA_WORK_GROUP overrides the target's work group, for running
            # a target in another account.
            "athena.work_group": os.environ.get("ATHENA_WORK_GROUP", target.work_group),
            "athena.engine_version": model.FromEnv(
                "ATHENA_ENGINE_VERSION", optional=True
            ),
        }
        # A work group with managed query results rejects an output location.
        if target.storage == "bucket":
            database["athena.statement.output_location"] = model.FromEnv(
                "ATHENA_OUTPUT_LOCATION", optional=True
            )
        self.setup = model.DriverSetup(database=database, connection={}, statement={})

    def is_table_not_found(self, table_name: str, error: Exception) -> bool:
        return f"Table {table_name} not found" in str(error)

    @property
    def queries_paths(self) -> tuple[Path, ...]:
        root = Path(__file__).parent.parent
        if self.on_v3:
            # The cases are written for the DuckDB engine; those whose SQL or
            # results differ on engine version 3 are overridden here.
            return (root / "queries", root / "queries-v3")
        if self.target.storage == "bucket":
            # GetQueryResults decodes DuckDB booleans to Arrow booleans, where
            # the stream serves a literal as arrow.bool8.
            return (root / "queries", root / "queries-duckdb-bucket")
        return (root / "queries",)

    @property
    def on_duckdb(self) -> bool:
        return self.target.engine == "duckdb"

    @property
    def on_v3(self) -> bool:
        return self.target.engine == "v3"

    def quote_ddl_identifier(self, identifier: str) -> str:
        """Quote an identifier for DDL: double quotes on the DuckDB engine
        (which parses all SQL as DuckDB), backticks on engine version 3 (Hive
        DDL)."""
        if self.on_v3:
            return "`" + identifier.replace("`", "``") + "`"
        return self.quote_one_identifier(identifier)

    def create_table(self, name: str, columns: str, location: str) -> str:
        """DDL for a table with the given columns whose data is at location."""
        if self.on_v3:
            return f"CREATE EXTERNAL TABLE {name} ({columns}) LOCATION '{location}'"
        return f"CREATE TABLE {name} ({columns}) WITH (type = 'hive', location = '{location}')"

    def create_table_as(self, table_name: str, select: str) -> str:
        """DDL for a table filled from select, stored under ATHENA_TABLES_LOCATION."""
        location = f"{_athena_tables()}/{table_name}_{uuid.uuid4().hex}/"
        if self.on_v3:
            return (
                f'CREATE TABLE "{table_name}" WITH '
                f"(external_location = '{location}') AS {select}"
            )
        return (
            f'CREATE TABLE "{table_name}" WITH '
            f"(type = 'hive', location = '{location}') AS {select}"
        )

    def numbers_query(self, count: int) -> str:
        """A query returning the integers 0 to count - 1 in a column n."""
        if self.on_v3:
            return f"SELECT n FROM UNNEST(sequence(0, {count - 1})) AS t(n)"
        return f"SELECT range AS n FROM range({count})"

    def query_override(self, context: str, default: str) -> str:
        if context == "TestStatement.sample_table":
            return self.create_table(
                self.quote_ddl_identifier("sample_table"),
                "id INT, value VARCHAR(100)",
                f"{_athena_tables()}/sample_table_{uuid.uuid4().hex}/",
            )
        if context == "TestConnection.test_get_table_schema_schema":
            # The base query is a Trino DML `CREATE TABLE "myschema"."..." (...)`,
            # which Athena rejects: a managed CREATE TABLE requires CTAS, and
            # bare VARCHAR is invalid in Hive DDL. Rewrite as a table with an
            # explicit location and a sized VARCHAR.
            name = ".".join(
                self.quote_ddl_identifier(part)
                for part in ("myschema", "test_get_table_schema_schema")
            )
            return self.create_table(
                name,
                "spam INT, eggs VARCHAR(100)",
                f"{_athena_tables()}/test_get_table_schema_schema/",
            )
        return super().query_override(context, default)

    # Engine version 3 has two SQL parsers with different quoting rules:
    #   - DDL (Hive SQL): CREATE EXTERNAL TABLE, DROP TABLE → backtick-quoted
    #   - DML (Trino SQL): SELECT, INSERT INTO, CTAS        → double-quoted (ANSI)
    # Using the wrong quote style in either context produces MALFORMED_QUERY.
    # The DuckDB engine parses all SQL as DuckDB and takes double quotes
    # everywhere. quote_one_identifier is used for DML (verification SELECTs,
    # etc.); quote_ddl_identifier for DDL, including drop_table below.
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
        # The base class uses quote_one_identifier here, which would produce
        # double-quotes that engine version 3's DDL parser rejects.
        if temporary:
            raise NotImplementedError

        name = ".".join(
            self.quote_ddl_identifier(part)
            for part in (catalog_name, schema_name, table_name)
            if part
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
            if self.on_v3 and (hive := _HIVE_TABLE.match(s)):
                s = f"CREATE EXTERNAL TABLE {hive['table']} LOCATION {hive['location']}"
            if s:
                statements.append(s)
        return statements


@functools.cache
def get_quirks(version: str) -> AthenaQuirks:
    return AthenaQuirks(get_target(version))
