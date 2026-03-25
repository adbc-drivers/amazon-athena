# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

import adbc_drivers_validation.tests.ingest

from . import athena


def pytest_generate_tests(metafunc) -> None:
    quirks = [athena.get_quirks(metafunc.config.getoption("vendor_version"))]
    return adbc_drivers_validation.tests.ingest.generate_tests(quirks, metafunc)


class TestIngest(adbc_drivers_validation.tests.ingest.TestIngest):
    pass
