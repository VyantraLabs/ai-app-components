"""A workflow started directly cannot smuggle a log line in as a correlation id."""
import pytest
from pydantic import ValidationError

from aiplane.genflow.types import TranslateInput


@pytest.mark.parametrize("bad", ["x\nFAKE LOG LINE", "x\n", "a b"])
def test_workflow_input_refuses_a_malformed_correlation_id(bad):
    with pytest.raises(ValidationError) as err:
        TranslateInput(correlation_id=bad)
    assert any(e["loc"] == ("correlation_id",) for e in err.value.errors())
