"""Kiosk route contract."""

import json
import re
from pathlib import Path

from fastapi.testclient import TestClient
from py_mini_racer import MiniRacer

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


def _feed_rows(segments, dropped=()):
    """Run the kiosk script against a stub document and return the feed rows.

    V8 here has no async/await, so fetch returns synchronously.
    """
    html = _client().get("/kiosk").text
    script = html.split("<script>")[1].split("</script>")[0]
    script = script.replace("async function", "function").replace("await ", "")
    responses = {
        "/api/segments": {"segments": segments},
        "/api/dropped-opens": {"dropped_opens": list(dropped)},
        "/api/frequencies": {"frequencies": {}},
        "/api/traffic": {},
    }
    ctx = MiniRacer()
    ctx.eval(
        """
        var Promise = {all: function(values) { return values; }};
        function setInterval() {}
        function node(value) {
          return {value: value || '', children: [], classList: {remove: function() {}, add: function() {}},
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
    return json.loads(ctx.eval("JSON.stringify(document.getElementById('feed-content').children.map(textOf))"))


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
