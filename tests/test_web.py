"""Kiosk route contract."""

from fastapi.testclient import TestClient

from nodus_edge.dashboard.server import create_app


def _client() -> TestClient:
    return TestClient(create_app())


def test_kiosk_page_has_map_feed_network_and_insight():
    response = _client().get("/kiosk")

    assert response.status_code == 200
    for region in ("kiosk-map", "kiosk-feed", "kiosk-network", "kiosk-insight"):
        assert f'id="{region}"' in response.text


def test_kiosk_page_has_no_radio_controls():
    response = _client().get("/kiosk")

    assert response.status_code == 200
    page = response.text.lower()
    for forbidden in ("squelch", "monitor start", "monitor stop", "log view", "save configuration"):
        assert forbidden not in page
