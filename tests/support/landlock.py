"""Landlock tests skip on a kernel without it. CI sets AIPLANE_REQUIRE_LANDLOCK=1 (the GitHub runner
has it) so such a skip cannot hide: the tests run, and `test_the_required_landlock_is_present` fails
if the kernel lost it."""
from __future__ import annotations

import os

REQUIRED = os.environ.get("AIPLANE_REQUIRE_LANDLOCK") == "1"


def skip_without(no_landlock: bool) -> bool:
    """The `skipif` condition for a test that needs Landlock: never true when CI requires it."""
    return no_landlock and not REQUIRED
