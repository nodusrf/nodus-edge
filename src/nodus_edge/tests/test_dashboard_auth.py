"""Dashboard writes are loopback-only unless a bearer token is configured."""

import nodus_edge.dashboard.server as dash
import pytest
from fastapi.testclient import TestClient

from nodus_edge.dashboard.server import create_app

LOOPBACK_MSG = "Dashboard writes are restricted to loopback clients"
TOKEN_MSG = "Dashboard writes are protected by a token"

GUARDED = (
    ("put", "/api/env"),
    ("post", "/api/restart"),
    ("post", "/api/squelch"),
    ("post", "/api/support/start"),
    ("post", "/api/support/stop"),
    ("post", "/api/support/escalate"),
    ("post", "/api/support/apply-fix"),
    ("post", "/api/synapse/toggle"),
    ("post", "/api/debug/push-logs"),
)


@pytest.fixture(autouse=True)
def _reset_token():
    previous = dash._dashboard_token
    dash._dashboard_token = ""
    yield
    dash._dashboard_token = previous


def _client(host: str) -> TestClient:
    return TestClient(create_app(), client=(host, 50000))


def _env(tmp_path, monkeypatch):
    path = tmp_path / ".env"
    path.write_text("NODUS_EDGE_NODE_ID=node-a\n")
    monkeypatch.setattr(dash, "_env_path", path)
    return path


def test_no_token_non_loopback_is_forbidden_and_does_not_mutate(tmp_path, monkeypatch):
    path = _env(tmp_path, monkeypatch)
    calls = []
    monkeypatch.setattr(dash, "restart_host_service", lambda argv: calls.append(argv) or 0)
    client = _client("10.1.2.3")
    resp = client.put("/api/env", json={"fields": {"NODUS_EDGE_NODE_ID": "pwned"}})
    assert resp.status_code == 403
    assert path.read_text() == "NODUS_EDGE_NODE_ID=node-a\n"
    denied = client.post("/api/restart")
    assert denied.status_code == 403
    assert calls == []


@pytest.mark.parametrize("method,path", GUARDED)
def test_no_token_non_loopback_rejects_every_guarded_route(method, path):
    client = _client("192.0.2.10")
    resp = getattr(client, method)(path, json={})
    assert resp.status_code == 403


@pytest.mark.parametrize("host", ["127.0.0.1", "::1"])
def test_no_token_loopback_writes_without_authorization(tmp_path, monkeypatch, host):
    path = _env(tmp_path, monkeypatch)
    client = _client(host)
    resp = client.put(
        "/api/env",
        json={"fields": {"NODUS_EDGE_NODE_ID": "local"}},
    )
    assert resp.status_code == 200
    assert "NODUS_EDGE_NODE_ID=local" in path.read_text()
    assert "authorization" not in {k.lower() for k in resp.request.headers}


def test_token_missing_bearer_is_unauthorized(monkeypatch):
    monkeypatch.setattr(dash, "_dashboard_token", "s3cret")
    client = _client("127.0.0.1")
    resp = client.put("/api/env", json={"fields": {"NODUS_EDGE_NODE_ID": "x"}})
    assert resp.status_code == 401


def test_token_valid_bearer_reaches_handler(tmp_path, monkeypatch):
    path = _env(tmp_path, monkeypatch)
    monkeypatch.setattr(dash, "_dashboard_token", "s3cret")
    client = _client("203.0.113.8")
    resp = client.put(
        "/api/env",
        json={"fields": {"NODUS_EDGE_NODE_ID": "ok"}},
        headers={"Authorization": "Bearer s3cret"},
    )
    assert resp.status_code == 200
    assert "NODUS_EDGE_NODE_ID=ok" in path.read_text()


def test_get_env_stays_open_without_a_token(tmp_path, monkeypatch):
    _env(tmp_path, monkeypatch)
    resp = _client("198.51.100.4").get("/api/env")
    assert resp.status_code == 200


def test_settings_says_loopback_when_no_token():
    html = _client("127.0.0.1").get("/").text
    assert LOOPBACK_MSG in html
    assert TOKEN_MSG not in html


def test_settings_says_token_when_configured(monkeypatch):
    monkeypatch.setattr(dash, "_dashboard_token", "s3cret")
    html = _client("127.0.0.1").get("/").text
    assert TOKEN_MSG in html
    assert LOOPBACK_MSG not in html
