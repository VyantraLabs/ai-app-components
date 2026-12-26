import pytest

from aiplane.core import telemetry


@pytest.fixture(autouse=True)
def no_installed_emitter():
    telemetry.install(None)
    yield
    telemetry.install(None)
