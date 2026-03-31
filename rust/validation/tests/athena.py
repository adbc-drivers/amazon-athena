# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

import functools
import re
import uuid
from pathlib import Path

from adbc_drivers_validation import model


class AthenaQuirks(model.DriverQuirks):
    name = "athena"
    driver = "adbc_driver_athena"
    driver_name = "Columnar ADBC Driver for Amazon Athena"
    vendor_name = "Amazon Athena"
    vendor_version = "Athena engine version 3"
    short_version = "3"
    features = model.DriverFeatures(
        get_objects=True,
        statement_bulk_ingest=True,
        current_catalog="AwsDataCatalog",
        current_schema="default",
    )
    setup = model.DriverSetup(
        database={
            "athena.output_location": "s3://columnar-lidavidm-redshift-test/athena-results/"
        },
        connection={},
        statement={
            "athena.ingest.location": "s3://columnar-lidavidm-redshift-test/athena-tables/ingest_53ab4153547448849b6a1607fbef1f0d/",
            "athena.ingest.staging_location": "s3://columnar-lidavidm-redshift-test/athena-tables/staging_aad591d4bb4d4d27aa8d2e8ab912767e/",
        },
    )

    def try_drop_table(self, cursor, table_name: str) -> None:
        cursor.execute(f"DROP TABLE IF EXISTS `{table_name}`")

    def is_table_not_found(self, table_name: str, error: Exception) -> bool:
        return f"Table {table_name} not found" in str(error)

    @property
    def queries_paths(self) -> tuple[Path]:
        return (Path(__file__).parent.parent / "queries",)

    def quote_one_identifier(self, identifier: str) -> str:
        return f'"{identifier}"'

    def split_statement(self, statement: str) -> list[str]:
        """
        Split a SQL statement into individual statements.
        Athena can't handle multiple queries in a single statement.
        """
        run_id = uuid.uuid4().hex
        parts = re.split(r";(?=(?:[^']*'[^']*')*[^']*$)", statement)
        statements = []
        for p in parts:
            s = p.strip().replace("{uuid}", run_id)
            if s:
                statements.append(s)
        return statements


@functools.cache
def get_quirks(version: str) -> AthenaQuirks:
    return AthenaQuirks()
