# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

import adbc_drivers_validation.tests.statement as statement_tests

from . import athena


def pytest_generate_tests(metafunc) -> None:
    quirks = [athena.get_quirks(metafunc.config.getoption("vendor_version"))]
    return statement_tests.generate_tests(quirks, metafunc)


class TestStatement(statement_tests.TestStatement):
    pass
