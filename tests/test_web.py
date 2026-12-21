"""Kiosk route contract."""

import json
import re
from pathlib import Path

from fastapi.testclient import TestClient
from py_mini_racer import MiniRacer

from nodus_edge.dashboard import server
from nodus_edge.dashboard.segment_store import SegmentStore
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


STATIC = Path(__file__).resolve().parents[1] / "src" / "nodus_edge" / "dashboard" / "static"


def _segment(timestamp, text, signal_type, callsigns=()):
    return {
        "timestamp": timestamp,
        "rf_channel": {"frequency_hz": 146940000},
        "transcription": {"text": text},
        "detected_callsigns": list(callsigns),
        "signal_type": signal_type,
    }


def _feed_rows(segments, dropped=(), kiosk_map=None, choose=None, region="feed-content", insight=None):
    """Run the kiosk script against a stub document and return the feed rows.

    V8 here has no async/await, so fetch returns synchronously.
    """
    html = _client().get("/kiosk").text
    script = html.split("<script>")[1].split("</script>")[0]
    script = script.replace("async function", "function").replace("await ", "")
    responses = {
        "/api/segments": {"segments": segments},
        "/api/dropped-opens": {"dropped_opens": list(dropped)},
        "/api/kiosk-map": kiosk_map or {"listener": None, "repeaters": []},
        "/api/kiosk-insight": insight or {},
    }
    ctx = MiniRacer()
    ctx.eval(
        """
        var Promise = {all: function(values) { return values; }};
        function setInterval() {}
        function node(value) {
          return {value: value || '', style: {}, children: [], classList: {remove: function() {}, add: function() {}},
            append: function() { this.children.push.apply(this.children, arguments); },
            replaceChildren: function() { this.children = []; }};
        }
        var elements = {};
        var document = {
          createTextNode: node,
          createElement: function() { return node(); },
          getElementById: function(id) { return elements[id] || (elements[id] = node()); }
        };
        function textOf(n) { return (n.textContent || n.value) + n.children.map(textOf).join(''); }
        """
        + "var responses = " + json.dumps(responses) + ";"
        + "function fetch(url) { var body = responses[url.split('?')[0]];"
        + " return {json: function() { return body; }}; }"
    )
    ctx.eval(script)
    if choose is not None:
        ctx.eval(
            "document.getElementById('map-content').children"
            f".filter(function(n) {{ return textOf(n).indexOf({json.dumps(choose)}) >= 0; }})[0].onclick()"
        )
    return json.loads(ctx.eval(f"JSON.stringify(document.getElementById('{region}').children.map(textOf))"))


def test_kiosk_feed_kept_voice_and_morse_newest_first():
    rows = _feed_rows(
        [
            _segment("2026-12-20T10:00:00Z", "W1ABC checking in", "voice", ["W1ABC"]),
            _segment("2026-12-20T11:00:00Z", "[CW] K0USA", "morse"),
        ],
        dropped=[{"frequency_hz": 147000000, "drop_reason": "hallucination"}],
    )

    assert len(rows) == 2
    assert "[CW] K0USA" in rows[0]
    assert "W1ABC checking in" in rows[1]
    assert all("146.9400 MHz" in row for row in rows)
    assert not any("147.0000" in row for row in rows)


def test_kiosk_feed_type_is_larger_than_maintenance():
    kiosk = (STATIC / "kiosk.html").read_text()
    style = (STATIC / "style.css").read_text()
    feed = re.search(r"#feed-content\s*\{[^}]*font-size:\s*([\d.]+)rem", kiosk)
    maintenance = re.search(r"\.segment-text\s*\{[^}]*font-size:\s*([\d.]+)px", style)

    assert feed and maintenance
    assert float(feed.group(1)) * 16 > float(maintenance.group(1))


class _Directory:
    has_repeaters = True
    has_nets = False

    def get_repeaters(self):
        return [
            # Same frequency far away: the nearer machine must win.
            {"Callsign": "W9FAR", "Frequency": "146.940", "Lat": "30.0", "Long": "-81.0"},
            {"Callsign": "K0AAA", "Frequency": "146.940", "Lat": "41.30", "Long": "-96.00"},
            {"Callsign": "K0BBB", "Frequency": "147.000", "Lat": "41.20", "Long": "-95.90"},
            {"Callsign": "K0NOWHERE", "Frequency": "145.110"},
        ]


def _map_data(monkeypatch):
    store = SegmentStore()
    store.init_channels([145110000, 146940000, 147000000])
    store.add_segment(_segment("2026-12-20T10:00:00Z", "hello", "voice", ["W1ABC"]))
    monkeypatch.setattr(server, "_store", store)
    monkeypatch.setattr(server, "_cache", _Directory())
    monkeypatch.setattr(server, "_latitude", 41.25, raising=False)
    monkeypatch.setattr(server, "_longitude", -95.95, raising=False)
    response = _client().get("/api/kiosk-map")
    assert response.status_code == 200
    return response.json()


def test_kiosk_map_active_and_idle_repeaters(monkeypatch):
    data = _map_data(monkeypatch)
    by_call = {r["callsign"]: r for r in data["repeaters"]}

    assert data["listener"] == {"latitude": 41.25, "longitude": -95.95}
    assert by_call["K0AAA"]["active"] is True and by_call["K0AAA"]["latitude"] == 41.30
    assert by_call["K0BBB"]["active"] is False and by_call["K0BBB"]["latitude"] == 41.20

    markers = _feed_rows([], kiosk_map=data, region="map-content")
    assert len(markers) == 3  # listener and two located repeaters
    assert any("K0AAA" in m and "active" in m for m in markers)
    assert any("K0BBB" in m and "idle" in m for m in markers)
    network = _feed_rows([], kiosk_map=data, region="network-content")
    assert any("K0NOWHERE" in row for row in network)
    assert not any("K0NOWHERE" in m for m in markers)


def test_kiosk_map_links_callsign_to_repeater(monkeypatch):
    data = _map_data(monkeypatch)
    markers = _feed_rows([], kiosk_map=data, region="map-content")

    assert any("K0AAA" in m and "W1ABC" in m for m in markers)
    assert not any("K0BBB" in m and "W1ABC" in m for m in markers)


def test_kiosk_network_lists_callsign_repeater_and_time(monkeypatch):
    data = _map_data(monkeypatch)
    later = _segment("2026-12-20T11:17:00Z", "second", "voice", ["N0XYZ"])
    later["rf_channel"] = {"frequency_hz": 147000000}
    segments = [_segment("2026-12-20T10:05:00Z", "first", "voice", ["W1ABC"]), later]

    rows = _feed_rows(segments, kiosk_map=data, region="heard-content")

    assert len(rows) == 2
    assert all(part in rows[0] for part in ("N0XYZ", "K0BBB", ":17"))
    assert all(part in rows[1] for part in ("W1ABC", "K0AAA", ":05"))
    page = _client().get("/kiosk").text
    network = page.split('id="kiosk-network"')[1].split("</section>")[0]
    assert 'id="heard-content"' in network


def test_kiosk_repeater_choice_filters_feed(monkeypatch):
    data = _map_data(monkeypatch)
    other = _segment("2026-12-20T11:00:00Z", "other machine", "voice")
    other["rf_channel"] = {"frequency_hz": 147000000}
    segments = [_segment("2026-12-20T10:00:00Z", "hello", "voice"), other]

    rows = _feed_rows(segments, kiosk_map=data, choose="K0BBB")

    assert len(rows) == 1 and "other machine" in rows[0]


def test_kiosk_insight_lists_openings_drops_and_missing_beacons(monkeypatch):
    store = SegmentStore()
    store.set_expected_beacons([147000000])
    store.add_segment(_segment("2026-12-20T10:00:00Z", "hello", "voice"))
    store.note_dropped_open(146940000)
    monkeypatch.setattr(server, "_store", store)

    def rows():
        data = _client().get("/api/kiosk-insight").json()
        return _feed_rows([], insight=data, region="insight-content")

    # No warning until a full hour has been listened to.
    assert not any("147.0000" in row for row in rows())

    store._listening_since -= 3600
    shown = rows()
    assert any("146.9400" in row and "1 kept" in row and "1 dropped" in row for row in shown)
    assert any("not heard" in row and "147.0000" in row for row in shown)

    store.note_dropped_open(147000000)
    assert not any("not heard" in row for row in rows())
