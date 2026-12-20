"""Where the meetings pack's job types run."""
from __future__ import annotations

import pytest

from aiplane.genflow.policies import PARSE_QUEUE, QUEUES
from aiplane.genflow.recipes import job_routes


def test_job_routes_and_queues(config):
    routes = job_routes(config)
    assert routes["agenda"][1] == "aiplane-interactive"
    assert routes["pack_ingest"][1] == "aiplane-ingest"
    assert {routes[t][1] for t in ("insights", "translation", "minutes")} == {"aiplane-bulk"}
    assert set(QUEUES.values()) == {q for _, q in routes.values()}
    assert PARSE_QUEUE not in QUEUES.values()
    with pytest.raises(KeyError):
        routes["nope"]
