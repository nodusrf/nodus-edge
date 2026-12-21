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


def _sse_lines(client, count, timeout=8):
    """Read `count` SSE data events from /events/logs, then close."""
    import json
    import threading

    found = []
    errors = []

    def _read():
        try:
            with client.stream("GET", "/events/logs") as resp:
                assert resp.status_code == 200
                for line in resp.iter_lines():
                    if not line or not line.startswith("data: "):
                        continue
                    found.append(json.loads(line[len("data: "):])["line"])
                    if len(found) >= count:
                        return
        except Exception as exc:  # noqa: BLE001 — surfaced to the assertion
            errors.append(exc)

    thread = threading.Thread(target=_read)
    thread.start()
    thread.join(timeout)
    assert not errors, errors[0]
    return list(found)


def test_log_stream_opens_with_last_200_lines_before_new_ones(monkeypatch, tmp_path):
    """More than 200 lines already written: connect yields those 200, in order, first.

    A line written after that backlog is appended on the same stream.
    """
    import json
    import threading

    log = tmp_path / "receiver.log"
    existing = [f"existing-{i:04d}" for i in range(250)]
    log.write_text("\n".join(existing) + "\n")
    monkeypatch.setenv("NODUS_EDGE_LOG_PATH", str(log))
    client = _client(monkeypatch, "host")

    found = []
    backlog_ready = threading.Event()
    errors = []

    def _read():
        try:
            with client.stream("GET", "/events/logs") as resp:
                assert resp.status_code == 200
                for line in resp.iter_lines():
                    if not line or not line.startswith("data: "):
                        continue
                    found.append(json.loads(line[len("data: "):])["line"])
                    if len(found) == 200:
                        backlog_ready.set()
                    if len(found) >= 201:
                        return
        except Exception as exc:  # noqa: BLE001 — surfaced to the assertion
            errors.append(exc)
            backlog_ready.set()

    thread = threading.Thread(target=_read)
    thread.start()
    assert backlog_ready.wait(8)
    assert not errors, errors[0]
    assert found[:200] == existing[-200:]

    with log.open("a") as handle:
        handle.write("after-connect\n")
    thread.join(8)
    assert not errors, errors[0]
    assert not thread.is_alive()
    assert found[:200] == existing[-200:]
    assert found[200] == "after-connect"


def test_log_stream_shows_every_line_when_fewer_than_200(monkeypatch, tmp_path):
    log = tmp_path / "receiver.log"
    existing = ["startup", "bandwidth warning", "ready"]
    log.write_text("\n".join(existing) + "\n")
    monkeypatch.setenv("NODUS_EDGE_LOG_PATH", str(log))
    client = _client(monkeypatch, "host")
    # A line written after connect proves the panel is not waiting on new output
    # for the lines that already existed. Read the three backlog lines only.
    opened = _sse_lines(client, 3)
    assert opened == existing


def test_log_panel_stays_put_when_operator_scrolled_up(monkeypatch):
    """Viewport follows the latest line only while it is already at the bottom."""
    js = _client(monkeypatch, "host").get("/static/app.js").text
    assert "terminal.scrollHeight - terminal.scrollTop - terminal.clientHeight < 20" in js
    assert "_logAutoScroll = atBottom" in js
    follow_branch = js.split("if (_logAutoScroll)", 1)[1].split("}", 1)[0]
    assert "scrollTop = terminal.scrollHeight" in follow_branch
