"""Warnings banner lights for rtl_airband channels outside the SDR window.

The banner stays hidden when /api/warnings is empty. recent_stderr on
/api/sdr-config can still name frequencies outside the operating bandwidth.
Those lines must surface on the banner, including intentional edge channels.
"""

from pathlib import Path

from py_mini_racer import MiniRacer

ROOT = Path(__file__).resolve().parents[2]
APP_JS = ROOT / "src" / "nodus_edge" / "dashboard" / "static" / "app.js"
INDEX = ROOT / "src" / "nodus_edge" / "dashboard" / "static" / "index.html"

FREQS = ["145.115", "145.130", "145.145", "145.175", "147.540"]

STDERR_LINES = [
    "Warning: channel 145.115 MHz is outside of SDR operating bandwidth 145.175-147.479 MHz",
    "Warning: channel 145.130 MHz is outside of SDR operating bandwidth 145.175-147.479 MHz",
    "Warning: channel 145.145 MHz is outside of SDR operating bandwidth 145.175-147.479 MHz",
    "Warning: channel 145.175 MHz is outside of SDR operating bandwidth 145.175-147.479 MHz",
    "Warning: channel 147.540 MHz is outside of SDR operating bandwidth 145.175-147.479 MHz",
]

EMPTY_WARNINGS = {"startup": [], "segment_issues": {}, "alerts": []}
SDR = {"running": True, "recent_stderr": STDERR_LINES}


def _section() -> str:
    app = APP_JS.read_text()
    start = app.find("// ========== Validation Warnings ==========")
    end = app.find("// ========== Support Tab ==========")
    assert start >= 0 and end > start
    return app[start:end]


def _run_banner(warnings, sdr, dismiss=False):
    """Run refreshWarnings against a stub document.

    V8 here has no async/await, so the two awaits in refreshWarnings are
    rewritten to direct calls and fetch returns synchronously. Every other
    statement in the warnings section runs unchanged.
    """
    section = _section()
    section = section.replace("async function refreshWarnings", "function refreshWarnings")
    section = section.replace("await fetch(", "fetch(")
    section = section.replace("await resp.json()", "resp.json()")
    ctx = MiniRacer()
    ctx.eval(
        r"""
        var __fetches = [];
        function __Element(id) {
          this.id = id;
          this.style = {display: id === 'warnings-banner' ? 'none' : ''};
          this.innerHTML = '';
          this._click = null;
        }
        __Element.prototype.addEventListener = function(type, fn) {
          if (type === 'click') this._click = fn;
        };
        __Element.prototype.click = function() {
          if (this._click) this._click();
        };
        var __elements = {
          'warnings-banner': new __Element('warnings-banner'),
          'warnings-list': new __Element('warnings-list'),
          'warnings-dismiss-btn': new __Element('warnings-dismiss-btn')
        };
        var document = {
          getElementById: function(id) { return __elements[id] || null; }
        };
        var window = {};
        function fetch(url) {
          __fetches.push(url);
          var body = {};
          var ok = false;
          if (url === '/api/warnings') { body = __warnings; ok = true; }
          else if (url === '/api/sdr-config') { body = __sdr; ok = true; }
          return {ok: ok, json: function() { return body; }};
        }
        function __decode(text) {
          return String(text)
            .replace(/&amp;/g, '&')
            .replace(/&lt;/g, '<')
            .replace(/&gt;/g, '>')
            .replace(/&quot;/g, '"')
            .replace(/&#39;/g, "'");
        }
        """
    )
    ctx.eval("var __warnings = " + __import__("json").dumps(warnings) + ";")
    ctx.eval("var __sdr = " + __import__("json").dumps(sdr) + ";")
    ctx.eval(section)
    ctx.eval("refreshWarnings();")
    if dismiss:
        missing = ctx.eval(
            "var __btn = document.getElementById('warnings-dismiss-btn');"
            "!(__btn && __btn._click);"
        )
        if missing:
            raise AssertionError("missing dismiss")
        ctx.eval("__btn.click();")
    return {
        "display": ctx.eval("document.getElementById('warnings-banner').style.display"),
        "text": ctx.eval(
            "__decode(String(document.getElementById('warnings-list').innerHTML).replace(/<[^>]+>/g, ''))"
        ),
        "fetchedSdr": bool(ctx.eval("__fetches.indexOf('/api/sdr-config') >= 0")),
    }


def test_banner_markup_starts_hidden():
    html = INDEX.read_text()
    assert 'id="warnings-banner"' in html
    assert 'id="warnings-list"' in html
    assert "display:none" in html


def test_ac1_banner_names_out_of_bandwidth_frequencies_when_warnings_empty():
    shown = _run_banner(EMPTY_WARNINGS, SDR)
    assert shown["fetchedSdr"] is True
    assert shown["display"] != "none"
    for freq in FREQS:
        assert freq in shown["text"]


def test_ac2_banner_says_outside_current_center_and_bandwidth():
    shown = _run_banner(EMPTY_WARNINGS, SDR)
    text = shown["text"].lower()
    assert "outside" in text
    assert "center" in text
    assert "bandwidth" in text


def test_ac3_intentional_edge_channels_still_show():
    """145.175 and 147.540 sit on the window edge and still appear."""
    shown = _run_banner(EMPTY_WARNINGS, SDR)
    assert shown["display"] != "none"
    assert "145.175" in shown["text"]
    assert "147.540" in shown["text"]


def test_ac4_dismiss_hides_banner():
    shown = _run_banner(EMPTY_WARNINGS, SDR, dismiss=True)
    assert shown["display"] == "none"


def test_ac5_cleared_stderr_hides_banner():
    cleared = dict(SDR, recent_stderr=[])
    shown = _run_banner(EMPTY_WARNINGS, cleared)
    assert shown["display"] == "none"
