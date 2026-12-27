"""Real-time suite fixtures. Public surface only: the Centrifugo WebSocket (cfg.urls["realtime"]), the NATS subject the bridge
consumes and the cache record the job API writes (cfg.options nats_url, cache_url), and the token secret a host signs with."""
import pytest
import realtime_kit as kit
from realtime_kit import Ids, Producer, Wire, run

from aiplane.certify import NotCertifiable, ensure


@pytest.fixture(scope="session")
def wire(cfg) -> Wire:
    if "realtime" not in cfg.urls:
        raise NotCertifiable("no Centrifugo WebSocket URL configured (--url, urls.realtime)")
    for key in ("nats_url", "cache_url", "token_secret"):
        if not cfg.options.get(key):
            raise NotCertifiable(f"no options.{key} configured: shape C has no public token or event endpoint, the suite plays the host")
    return Wire(cfg.urls["realtime"], cfg.options["nats_url"], cfg.options["cache_url"], cfg.options["token_secret"], cfg.options.get("pg_url", ""))


@pytest.fixture(autouse=True, scope="session")
def live(wire):
    """The bridge must deliver at all: without it every 'finds nothing' check below would pass for the wrong reason."""
    ids = Ids()

    async def go():
        tenant, user, job = ids.new("t"), ids.new("u"), ids.new("j")
        async with Producer(wire) as prod:
            await prod.watch(tenant, job, user)
            client = kit.Client(wire, user)
            await client.listen(tenant)
            await prod.emit(tenant, job, "progress", 1, seq=1)
            await client.take(1, 20)
            await client.close()

    try:
        run(go())
    except Exception as exc:  # noqa: BLE001 - any failure here means the deployment does not deliver; report the type only
        ensure(False, f"the deployment does not deliver a job event end to end ({type(exc).__name__}): bridge, NATS, cache, Centrifugo or the options are wrong")


@pytest.fixture
def ids() -> Ids:
    return Ids()
