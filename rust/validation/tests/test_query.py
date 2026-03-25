# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

import adbc_drivers_validation.tests.query as query_tests

from . import athena


def pytest_generate_tests(metafunc) -> None:
    quirks = [athena.get_quirks(metafunc.config.getoption("vendor_version"))]
    return query_tests.generate_tests(quirks, metafunc)


class TestQuery(query_tests.TestQuery):
    pass
