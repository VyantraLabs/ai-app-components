"""The in-memory secret store never shows a value when printed or logged (CodeQL alerts 19 and 20 rely on this)."""
from aiplane.connectors.secrets import InMemorySecretStore


def test_repr_and_str_hide_values_and_refs():
    store = InMemorySecretStore({"wiki/key": "s3cr3t-value"})
    for text in (repr(store), str(store), f"{store}"):
        assert "s3cr3t-value" not in text and "wiki/key" not in text
    assert repr(store) == "InMemorySecretStore(<1 entries>)"
