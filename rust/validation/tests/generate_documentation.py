# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.
import argparse
from pathlib import Path

import adbc_drivers_validation.generate_documentation as generate_documentation

from . import athena

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    template = Path(__file__).parent.parent.parent / "docs/athena.md"
    template = template.resolve()

    reports = [report.resolve() for report in Path(".").glob("validation-report*.xml")]
    generate_documentation.generate(
        "athena",
        lambda version, vendor: athena.get_quirks(version),
        [
            ("athena", "Amazon Athena"),
        ],
        reports,
        template,
        args.output.resolve(),
    )
