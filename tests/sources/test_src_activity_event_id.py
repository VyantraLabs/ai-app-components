from temporalio.testing import ActivityEnvironment

from aiplane.core import telemetry
from aiplane.retrieval.sources.service import _activity_event_id


def test_random_outside_an_activity_and_stable_inside_one():
    assert _activity_event_id("source.synced") is None
    got = ActivityEnvironment().run(lambda: _activity_event_id("source.synced"))
    info = ActivityEnvironment().info
    assert got == telemetry.deterministic_event_id(info.workflow_id, info.activity_id, "source.synced")
