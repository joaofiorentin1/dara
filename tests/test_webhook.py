import hashlib
import hmac
import json

import pytest
from fastapi.testclient import TestClient

from dara import webhook

URL = "/airflow/failure"


@pytest.fixture
def started(monkeypatch):
    calls = []
    monkeypatch.setattr(webhook, "run_investigation", lambda **kwargs: calls.append(kwargs))
    return calls


@pytest.fixture
def client(monkeypatch, started):
    monkeypatch.setattr(webhook.settings, "webhook_secret", "")
    return TestClient(webhook.create_app())


@pytest.fixture
def secret(monkeypatch, client):
    monkeypatch.setattr(webhook.settings, "webhook_secret", "s3cret")
    return b"s3cret"


def test_health_endpoint(client):
    assert client.get("/health").json() == {"status": "ok"}
