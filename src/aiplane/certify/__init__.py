"""Certification framework: black-box suites (tests/certify/<component>) run against a deployed component.

Why: an adopter proves a deployment with the same checks we ran, from a URL and tokens. A check that cannot run is
"not certified" with the reason, never a pass; a failure is never turned into a skip.
"""
from __future__ import annotations


class NotCertifiable(Exception):
    """The check cannot run here (missing hook, config or capability). The plugin reports it as 'not certified'."""


def ensure(condition: object, message: str) -> None:
    """assert without pytest's value introspection, so a failure never prints a response body or a token."""
    if not condition:
        raise AssertionError(message)
