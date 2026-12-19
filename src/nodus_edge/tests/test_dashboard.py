"""Dashboard copy and restart follow the runtime serving the page."""


import pytest
from fastapi.testclient import TestClient

from nodus_edge.dashboard.server import create_app


def _client(monkeypatch, runtime: str) -> TestClient:
    monkeypatch.setenv("NODUS_EDGE_RUNTIME", runtime)
    # No dashboard token: mutative routes accept loopback clients only.
    return TestClient(create_app(), client=("127.0.0.1", 50000))


def test_host_settings_restart_copy_and_restarts_host_service(monkeypatch, tmp_path):
    calls = []
    signal = tmp_path / ".restart-signal"

    def fake_systemctl(argv):
        calls.append(argv)
        return 0

    monkeypatch.setattr(
        "nodus_edge.dashboard.server.restart_host_service", fake_systemctl
    )
    monkeypatch.setattr(
        "nodus_edge.dashboard.server.container_restart_signal", lambda: signal
    )
    client = _client(monkeypatch, "host")
    html = client.get("/").text
    assert "Restart receiver" in html
    assert "Restart Container" not in html
    assert "receiver restart interrupts scanning" in html
    assert 'id="restart-btn"' in html
    # Button still posts the existing restart URL.
    js = client.get("/static/app.js").text
    assert "/api/restart" in js

    resp = client.post("/api/restart")
    assert resp.status_code == 200
    assert calls == [["systemctl", "restart", "nodus-edge.service"]]
    assert not signal.exists()
    body = resp.json()
    assert body.get("target") == "host"


def test_container_settings_restart_copy_and_restarts_container(monkeypatch, tmp_path):
    signal = tmp_path / ".restart-signal"
    monkeypatch.setattr(
        "nodus_edge.dashboard.server.container_restart_signal", lambda: signal
    )
    client = _client(monkeypatch, "container")
    html = client.get("/").text
    assert "Restart container" in html
    assert "container restart interrupts scanning" in html
    resp = client.post("/api/restart")
    assert resp.status_code == 200
    assert signal.read_text() == "restart requested from dashboard"
    assert resp.json().get("target") == "container"


@pytest.mark.parametrize("runtime", ["host", "container"])
def test_debug_log_panel_title_is_receiver_log(monkeypatch, runtime):
    client = _client(monkeypatch, runtime)
    html = client.get("/").text
    assert "Receiver log" in html
    assert "Container Logs" not in html


def test_host_help_matches_host_install(monkeypatch):
    html = _client(monkeypatch, "host").get("/").text
    assert "/var/lib/nodus-edge/captures" in html
    assert "MP3s are kept" in html
    assert "Restart receiver" in html
    assert "deleted after conversion" not in html
    assert "/data/captures/" not in html


def test_container_help_matches_container_install(monkeypatch):
    html = _client(monkeypatch, "container").get("/").text
    assert "/data/captures/" in html
    assert "inside the container" in html
    assert "deleted after conversion" in html
    assert "Restart container" in html
    assert "/var/lib/nodus-edge/captures" not in html
