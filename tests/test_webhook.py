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


def test_missing_dag_id_is_rejected(client, started):
    response = client.post(URL, json={"task_id": "load"})
    assert response.status_code == 400
    assert started == []


def test_callback_is_acknowledged(client):
    response = client.post(URL, json={"dag_id": "sales"})
    assert response.json() == {"status": "investigation_started", "dag_id": "sales"}


def test_callback_forwards_payload_to_investigation(client, started):
    payload = {"dag_id": "sales", "task_id": "load", "run_id": "r1", "context": "late"}
    client.post(URL, json=payload)
    assert started == [{**payload, "output_format": "markdown"}]


def test_unsigned_callback_is_rejected(client, secret, started):
    assert client.post(URL, json={"dag_id": "sales"}).status_code == 401
    assert started == []


def test_signature_of_another_body_is_rejected(client, secret, started):
    signature = hmac.new(secret, b"other", hashlib.sha256).hexdigest()
    headers = {"X-Dara-Signature": signature}
    assert client.post(URL, json={"dag_id": "sales"}, headers=headers).status_code == 401
    assert started == []


def test_valid_signature_is_accepted(client, secret, started):
    body = json.dumps({"dag_id": "sales"}).encode()
    signature = hmac.new(secret, body, hashlib.sha256).hexdigest()
    response = client.post(URL, content=body, headers={"X-Dara-Signature": signature})
    assert response.status_code == 200
    assert started[0]["dag_id"] == "sales"
