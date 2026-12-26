"""The audit pipeline is best effort: a bus outage never fails a request, and the loss is counted."""
import pytest
from obs_kit import new_ids

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("resilience")


def test_requests_succeed_with_the_bus_down_and_the_loss_is_counted(hooked, cfg, api, alice, chaos, otlp, otlp_wait_s, denied_session):
    bus = cfg.options.get("bus_target", "nats")

    def lost() -> float:
        return otlp.total("aiplane.audit.dropped") + otlp.total("aiplane.audit.sink_failures")

    # Counters export their running total: take the baseline after one export has carried every instrument.
    ensure(api.turn(alice, "zq-baseline", denied_session, new_ids()[2]).status_code == 403, "the baseline turn did not answer 403")
    ensure(otlp.wait(lambda: otlp.named("http.server.request.duration"), otlp_wait_s), "no metric export arrived (OTEL_EXPORTER_OTLP_ENDPOINT set?)")
    before = lost()
    chaos.scale(bus, 0)   # NotCertifiable without a hook
    try:
        for _ in range(5):
            r = api.turn(alice, "zq-outage", denied_session, new_ids()[2])
            ensure(r.status_code == 403, f"with the bus down a denied turn answered {r.status_code}, expected 403 (audit must not fail requests)")
        ensure(api.call("GET", "/healthz").status_code == 200, "liveness failed with the bus down")
    finally:
        chaos.scale(bus, 1)
    ensure(otlp.wait(lambda: lost() > before, otlp_wait_s), "neither aiplane.audit.dropped nor aiplane.audit.sink_failures increased after the outage")
