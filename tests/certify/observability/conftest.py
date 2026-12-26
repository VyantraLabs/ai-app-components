"""Observability suite fixtures. Options (`options:` of the config):

  nats_url      the deployment's NATS, as the suite reaches it: audit bus checks. A URL with credentials goes in `options.secrets` too.
  otlp_listen   "host:port" the suite listens on as an OTLP/HTTP collector; the deployment's OTEL_EXPORTER_OTLP_ENDPOINT points at it.
  otlp_wait_s   how long to wait for an export (default 90; set OTEL_METRIC_EXPORT_INTERVAL low on the deployment)
  log_target    chaos target whose pod logs are read (default "chat")
  bus_target    chaos target that is the NATS server (default "nats")
Tenants and sessions come from `chat:` (the chat API is the API under test: `urls.observability`).
"""
import pytest
from obs_kit import Api, OtlpReceiver

from aiplane.certify import NotCertifiable

COMPONENT = "observability"


@pytest.fixture(scope="session")
def api(cfg) -> Api:
    if COMPONENT not in cfg.urls:
        raise NotCertifiable("no chat API URL configured (urls.observability)")
    return Api(cfg.urls[COMPONENT].rstrip("/"))


def _token(cfg, name: str) -> str:
    token = getattr(cfg.tokens, name)
    if not token:
        raise NotCertifiable(f"no {name} token configured")
    return token


@pytest.fixture(scope="session")
def alice(cfg) -> str:
    return _token(cfg, "authorised")


@pytest.fixture(scope="session")
def carol(cfg) -> str:
    return _token(cfg, "other_tenant")


@pytest.fixture(scope="session")
def nats_url(cfg) -> str:
    if not cfg.options.get("nats_url"):
        raise NotCertifiable("options.nats_url is not configured: the audit bus cannot be observed")
    return cfg.options["nats_url"]


@pytest.fixture(scope="session")
def otlp(cfg):
    listen = cfg.options.get("otlp_listen")
    if not listen:
        raise NotCertifiable("options.otlp_listen is not configured: there is no collector for the deployment to export to")
    receiver = OtlpReceiver(listen).start()
    yield receiver.data
    receiver.stop()


@pytest.fixture(scope="session")
def otlp_wait_s(cfg) -> float:
    return float(cfg.options.get("otlp_wait_s", 90))


@pytest.fixture(scope="session")
def denied_session(cfg) -> str:
    """A session alice is not a member of: the empty one, else the other tenant's."""
    return cfg.chat.empty_session or cfg.chat.other_tenant_session


@pytest.fixture(scope="session")
def hooked(cfg) -> None:
    """Request it first in a check that needs the chaos hook: nothing is sent to the deployment when there is none."""
    if cfg.chaos.kind == "none":
        raise NotCertifiable("no chaos hook configured (chaos.kind is none)")
