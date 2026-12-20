"""Status strip on Live Feed, Frequencies, Traffic, and Spectrum."""

from datetime import datetime, timedelta, timezone

from fastapi.testclient import TestClient

from nodus_edge.dashboard.server import build_status_strip, create_app

TABS = ("feed", "frequencies", "traffic", "spectrum")


def _client(monkeypatch):
    monkeypatch.setenv("NODUS_EDGE_RUNTIME", "host")
    return TestClient(create_app(), client=("127.0.0.1", 50000))


def _tab_html(html: str, tab: str) -> str:
    marker = f'id="tab-{tab}"'
    start = html.index(marker)
    rest = html[start:]
    nxt = rest.find('class="tab-content"', len(marker))
    return rest if nxt < 0 else rest[:nxt]


def test_status_strip_markup_is_on_the_four_tabs(monkeypatch):
    html = _client(monkeypatch).get("/").text
    for tab in TABS:
        chunk = _tab_html(html, tab)
        assert 'data-status-strip' in chunk
        assert 'data-strip="alive"' in chunk
        assert 'data-strip="gain"' in chunk
        assert 'data-strip="squelch"' in chunk
        assert "dB SNR" in chunk
        assert 'data-strip="opened"' in chunk
        assert 'data-strip="kept"' in chunk
        assert 'data-strip="dropped"' in chunk


def _iso(when: datetime) -> str:
    return when.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _entries(now: datetime):
    recent = now - timedelta(minutes=10)
    old = now - timedelta(hours=3)
    return [
        {"timestamp": _iso(recent), "passed": True},
        {"timestamp": _iso(recent), "passed": False},
        {"timestamp": _iso(recent), "passed": False},
        {"timestamp": _iso(old), "passed": True},
    ]


def test_strip_alive_reports_gain_squelch_snr_and_last_hour_counts():
    now = datetime(2026, 12, 19, 18, 0, tzinfo=timezone.utc)
    strip = build_status_strip(
        {
            "scanner": {
                "running": True,
                "producing_audio": True,
                "gain": 32,
                "squelch_snr_db": 9.7,
            }
        },
        _entries(now),
        now=now.timestamp(),
    )
    assert strip["alive"] is True
    assert strip["gain"] == 32
    assert strip["squelch_snr_db"] == 9.7
    assert strip["opened"] == 3
    assert strip["kept"] == 1
    assert strip["dropped"] == 2


def test_strip_not_alive_still_shows_gain_squelch_and_counts():
    now = datetime(2026, 12, 19, 18, 0, tzinfo=timezone.utc)
    stats = {
        "scanner": {
            "running": False,
            "producing_audio": False,
            "gain": 40,
            "squelch_snr_db": 12.5,
        }
    }
    strip = build_status_strip(stats, _entries(now), now=now.timestamp())
    assert strip["alive"] is False
    assert strip["gain"] == 40
    assert strip["squelch_snr_db"] == 12.5
    assert strip["opened"] == 3
    assert strip["kept"] == 1
    assert strip["dropped"] == 2

    stats["scanner"]["running"] = True
    stats["scanner"]["producing_audio"] = False
    quiet = build_status_strip(stats, _entries(now), now=now.timestamp())
    assert quiet["alive"] is False
    assert quiet["gain"] == 40
    assert quiet["squelch_snr_db"] == 12.5


def test_status_strip_endpoint_serves_the_same_payload(monkeypatch):
    now = datetime(2026, 12, 19, 18, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(
        "nodus_edge.dashboard.server._get_pipeline_stats",
        lambda: {
            "scanner": {
                "running": True,
                "producing_audio": True,
                "gain": 32,
                "squelch_snr_db": 9.7,
            }
        },
    )
    monkeypatch.setattr(
        "nodus_edge.dashboard.server._get_audit_entries",
        lambda: _entries(now),
    )
    monkeypatch.setattr("nodus_edge.dashboard.server.time.time", lambda: now.timestamp())
    body = _client(monkeypatch).get("/api/status-strip").json()
    assert body["alive"] is True
    assert body["gain"] == 32
    assert body["squelch_snr_db"] == 9.7
    assert body["opened"] == 3
    assert body["kept"] == 1
    assert body["dropped"] == 2
