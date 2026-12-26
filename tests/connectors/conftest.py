import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

from aiplane.core import telemetry


class Capture:
    def __init__(self):
        self.sunk: list[telemetry.AuditEvent] = []
        self.emitter = telemetry.AuditEmitter([self])
        self.reader = InMemoryMetricReader()
        self.provider = MeterProvider(metric_readers=[self.reader])

    async def record(self, event):
        self.sunk.append(event)

    async def events(self, action=None):
        await self.emitter.aclose()
        return [e for e in self.sunk if action in (None, e.action)]

    def points(self, name):
        data = self.reader.get_metrics_data()
        return [
            p for rm in (data.resource_metrics if data else []) for sm in rm.scope_metrics for m in sm.metrics if m.name == name
            for p in m.data.data_points
        ]


@pytest.fixture
def telem(monkeypatch):
    cap = Capture()
    monkeypatch.setattr(telemetry, "meter", lambda: cap.provider.get_meter("aiplane"))
    monkeypatch.setattr(telemetry, "_instruments", {})
    telemetry.install(cap.emitter, service="test")
    yield cap
    telemetry.install(None)


@pytest.fixture(autouse=True)
def no_emitter():
    telemetry.install(None)
