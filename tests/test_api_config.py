"""Dashboard config timezone and header-clock zone abbreviation."""

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from nodus_edge.dashboard import server as dashboard_server

APP_JS = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "nodus_edge"
    / "dashboard"
    / "static"
    / "app.js"
)

HOST_ZONE = "America/Chicago"
CONFIGURED_ZONE = "America/Denver"


def _client(monkeypatch, configured: str, host: str = HOST_ZONE):
    monkeypatch.setattr(dashboard_server, "_timezone", configured)
    monkeypatch.setattr(dashboard_server, "_host_iana_zone", lambda: host)
    return TestClient(dashboard_server.create_app())


def test_empty_timezone_uses_host_iana_zone(monkeypatch):
    client = _client(monkeypatch, configured="")
    body = client.get("/api/config").json()
    assert body["timezone"] == HOST_ZONE
    assert body["timezone"] != ""


def test_configured_timezone_is_not_replaced_by_host(monkeypatch):
    client = _client(monkeypatch, configured=CONFIGURED_ZONE, host=HOST_ZONE)
    body = client.get("/api/config").json()
    assert body["timezone"] == CONFIGURED_ZONE
    assert body["timezone"] != HOST_ZONE


def test_header_clock_includes_zone_abbreviation():
    source = APP_JS.read_text()
    start = source.index("function formatNtpTime")
    end = source.index("setInterval(function ()", start)
    body = source[start:end]
    assert "timeZoneName" in body
    assert "short" in body
