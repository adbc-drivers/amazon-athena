# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

import functools
from pathlib import Path

from adbc_drivers_validation import model


class AthenaQuirks(model.DriverQuirks):
    name = "athena"
    driver = "adbc_driver_athena"
    driver_name = "ADBC Driver Foundry Driver for Athena"
    vendor_name = "Athena"
    vendor_version = "unknown"
    short_version = "unknown"
    features = model.DriverFeatures()
    setup = model.DriverSetup(
        database={
            "athena.output_location": "s3://columnar-lidavidm-redshift-test/athena-results/"
        },
        connection={},
        statement={},
    )

    def is_table_not_found(self, table_name: str, error: Exception) -> bool:
        raise error

    @property
    def queries_paths(self) -> tuple[Path]:
        return (Path(__file__).parent.parent / "queries",)

    def quote_one_identifier(self, identifier: str) -> str:
        return f'"{identifier}"'


@functools.cache
def get_quirks(version: str) -> AthenaQuirks:
    return AthenaQuirks()
