import pytest

from dara.config import Settings


def test_api_key_is_required(monkeypatch):
    monkeypatch.delenv("ANTHROPIC_API_KEY")
    with pytest.raises(KeyError, match="ANTHROPIC_API_KEY"):
        Settings()
