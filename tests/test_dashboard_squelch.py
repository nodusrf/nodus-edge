"""Dashboard squelch uses the rtl_airband SNR value without UI conversion."""

from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
STATIC = ROOT / "src" / "nodus_edge" / "dashboard" / "static"
SERVER = ROOT / "src" / "nodus_edge" / "dashboard" / "server.py"


def test_squelch_control_uses_snr_range_and_labels():
    html = (STATIC / "index.html").read_text()
    control = html[html.index('id="squelch-control"'):html.index('id="env-editor"')]

    assert 'min="1"' in control
    assert 'max="20"' in control
    assert "dB SNR" in control
    assert "1 dB SNR (sensitive)" in control
    assert "20 dB SNR (quiet)" in control
    assert "dBFS" not in control


def test_squelch_help_uses_snr_without_dbfs_advice():
    html = (STATIC / "index.html").read_text()
    help_section = html[html.index('How do I tune the squelch level?'):html.index('What does "scanner parking" mean?')]

    assert "dB SNR" in help_section
    assert "dBFS" not in help_section
    assert "-30" not in help_section


def test_client_forwards_snr_and_confirms_only_rtl_airband_restarts():
    app_js = (STATIC / "app.js").read_text()

    assert "squelch_snr_db" in app_js
    assert "Squelch set to" in app_js
    assert "dB SNR" in app_js
    assert "rtl_airband only" in app_js
    assert "squelch_db" not in app_js
    assert "dBFS" not in app_js


def test_spectrum_and_proxy_keep_the_snr_value_without_conversion():
    server = SERVER.read_text()

    assert '"squelch_snr_db": _squelch_snr' in server
    assert 'body.get("squelch_snr_db")' in server
    assert 'json={"squelch_snr_db": snr_db}' in server
    assert 'squelch_db = body.get' not in server
    assert '-_squelch_snr * 3' not in server
