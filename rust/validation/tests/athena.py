# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

import functools
import uuid
from pathlib import Path

from adbc_drivers_validation import model


class AthenaQuirks(model.DriverQuirks):
    name = "athena"
    driver = "adbc_driver_athena"
    driver_name = "ADBC Driver Foundry Driver for Athena"
    vendor_name = "Athena"
    vendor_version = "unknown"
    short_version = "unknown"
    features = model.DriverFeatures(
        statement_bulk_ingest=True,
    )
    setup = model.DriverSetup(
        database={
            "athena.output_location": "s3://columnar-lidavidm-redshift-test/athena-results/"
        },
        connection={},
        statement={
            "athena.ingest.location": "s3://columnar-lidavidm-redshift-test/athena-tables/ingest_cad2c508d43749699922e320c9dafad0/"
        },
    )

    def try_drop_table(self, cursor, table_name: str) -> None:
        cursor.execute(f"DROP TABLE IF EXISTS `{table_name}`")

    def is_table_not_found(self, table_name: str, error: Exception) -> bool:
        raise error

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
        import re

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
