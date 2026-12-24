"""Fixtures shared by every component suite. The config comes from `python -m aiplane.certify` (--certify-config).

A run without it (plain `pytest tests`) skips every check: a skip is "not certified", never a pass.
"""
import pytest

from aiplane.certify.config import CertifyConfig
from aiplane.certify.hooks import ModelDelay, Upgrade, make_chaos


@pytest.fixture(scope="session")
def cfg(request) -> CertifyConfig:
    path = request.config.getoption("--certify-config", default=None)
    if not path:
        pytest.skip("no certification config: run through python -m aiplane.certify")  # plugin-free runs skip too
    with open(path) as f:
        return CertifyConfig.model_validate_json(f.read())


@pytest.fixture(scope="session")
def chaos(cfg):
    return make_chaos(cfg)


@pytest.fixture(scope="session")
def upgrade(cfg):
    return Upgrade(cfg.upgrade)


@pytest.fixture(scope="session")
def model_delay(cfg):
    return ModelDelay(cfg.model_delay)
