# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

import adbc_driver_manager.dbapi
import pytest


def test_package() -> None:
    # Just ensure the driver itself loads
    with (
        pytest.raises(
            adbc_driver_manager.dbapi.Error, match="could not validate credentials"
        ),
        adbc_driver_manager.dbapi.connect(driver="athena"),
    ):
        pass
