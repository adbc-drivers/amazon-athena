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

import typing

import adbc_driver_manager
import adbc_driver_manager.dbapi
import pytest

from . import athena


def pytest_generate_tests(metafunc) -> None:
    quirks = athena.get_quirks(metafunc.config.getoption("vendor_version"))
    metafunc.parametrize(
        "driver",
        [f"{quirks.name}:{quirks.short_version}"],
        scope="module",
        indirect=["driver"],
    )


@pytest.mark.feature(group="Authentication", name="Use explicit region")
def test_region(db_kwargs: dict[str, typing.Any], driver_path: str) -> None:
    """Specifying a wrong region should fail with an endpoint or auth error."""
    params = {
        **db_kwargs,
        # Use a region where there are no data catalogs for this account
        "athena.aws.region": "ap-east-1",
    }
    with (
        pytest.raises(adbc_driver_manager.ProgrammingError),
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db,
        adbc_driver_manager.AdbcConnection(db),
    ):
        pass


@pytest.mark.feature(group="Authentication", name="Use access key+secret key")
def test_access_key(db_kwargs: dict[str, typing.Any], driver_path: str) -> None:
    """Specifying invalid credentials should fail to connect."""
    params = {
        **db_kwargs,
        "athena.auth.type": "access_key",
        "athena.auth.access_key.access_key_id": "invalid_access_key",
        "athena.auth.access_key.secret_access_key": "invalid_secret_key",
        "athena.aws.region": "us-east-1",
    }
    with (
        pytest.raises(
            adbc_driver_manager.ProgrammingError,
            match="UnrecognizedClientException|InvalidClientTokenId",
        ) as excinfo,
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db,
        adbc_driver_manager.AdbcConnection(db),
    ):
        pass
    assert "request ID" in repr(excinfo.value)


@pytest.mark.feature(group="Authentication", name="Reject unknown auth type")
def test_auth_type_invalid(db_kwargs: dict[str, typing.Any], driver_path: str) -> None:
    """An unknown athena.auth.type value should be rejected."""
    params = {
        **db_kwargs,
        "athena.auth.type": "not_a_real_auth_type",
    }
    with (
        pytest.raises(
            adbc_driver_manager.ProgrammingError,
            match=r"athena\.auth\.type: value must be one of",
        ),
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **params),
    ):
        pass


@pytest.mark.feature(
    group="Authentication", name="access_key auth requires credentials"
)
def test_auth_type_access_key_missing_credentials(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """access_key auth without access_key_id/secret_access_key should error."""
    params = {
        **db_kwargs,
        "athena.auth.type": "access_key",
    }
    with (
        pytest.raises(adbc_driver_manager.ProgrammingError, match="access_key_id"),
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db,
        adbc_driver_manager.AdbcConnection(db),
    ):
        pass


@pytest.mark.feature(group="Authentication", name="profile auth requires profile")
def test_auth_type_profile_missing_profile(
    db_kwargs: dict[str, typing.Any], driver_path: str
) -> None:
    """profile auth without athena.auth.profile.profile_name should error."""
    params = {
        **db_kwargs,
        "athena.auth.type": "profile",
    }
    with (
        pytest.raises(
            adbc_driver_manager.ProgrammingError,
            match=r"athena\.auth\.profile\.profile_name",
        ),
        adbc_driver_manager.AdbcDatabase(driver=driver_path, **params) as db,
        adbc_driver_manager.AdbcConnection(db),
    ):
        pass
