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
        lambda limit=100: _entries(now),
    )
    monkeypatch.setattr("nodus_edge.dashboard.server.time.time", lambda: now.timestamp())
    body = _client(monkeypatch).get("/api/status-strip").json()
    assert body["alive"] is True
    assert body["gain"] == 32
    assert body["squelch_snr_db"] == 9.7
    assert body["opened"] == 3
    assert body["kept"] == 1
    assert body["dropped"] == 2


def test_strip_reads_live_scanner_and_audit_log(monkeypatch, tmp_path):
    """Gain, squelch, alive, and last-hour counts come from the real scanner and audit log."""
    from datetime import datetime as _dt

    from nodus_edge.config import settings
    from nodus_edge.dashboard.server import scanner_status_for_strip
    from nodus_edge.fm_pipeline import FMPipeline
    from nodus_edge.ingestion.airband_scanner import AirbandScanner
    from nodus_edge.main import EdgeDaemon
    from nodus_edge.transcription.audit_log import TranscriptionAuditLog

    monkeypatch.setattr(settings, "fm_capture_dir", str(tmp_path / "fm_capture"))
    monkeypatch.setattr(settings, "output_dir", str(tmp_path / "output"))
    monkeypatch.setattr(settings, "fm_gain", "32")
    monkeypatch.setattr(settings, "fm_airband_squelch_snr_db", 9.7)
    fake_binary = tmp_path / "rtl_airband"
    fake_binary.write_text("")
    fake_binary.chmod(0o755)
    monkeypatch.setattr(settings, "fm_airband_binary", str(fake_binary))

    class _LiveProcess:
        def poll(self):
            return None

    class _DeadProcess:
        def poll(self):
            return 1

    scanner = AirbandScanner([146940000], lambda *a, **k: None)
    scanner._running = True
    scanner._process = _LiveProcess()

    pipeline = FMPipeline()
    daemon = EdgeDaemon.__new__(EdgeDaemon)
    daemon.pipeline = pipeline
    daemon.fm_scanner = scanner

    log = TranscriptionAuditLog()
    log.log_transcription(modality="fm", text="kept", outcome="passed")
    log.log_transcription(modality="fm", text="drop", outcome="rejected_quality")
    log.log_transcription(modality="fm", text="old", outcome="passed")
    entries = list(log._entries)
    now = datetime(2026, 12, 19, 18, 0, tzinfo=timezone.utc).timestamp()
    stamp = lambda seconds: _dt.fromtimestamp(seconds, tz=timezone.utc).isoformat()
    entries[0].timestamp = stamp(now - 60)
    entries[1].timestamp = stamp(now - 120)
    entries[2].timestamp = stamp(now - 7200)

    stats = daemon._dashboard_stats()
    assert stats["scanner"] == scanner_status_for_strip(scanner)
    strip = build_status_strip(stats, log.get_recent(limit=500), now=now)
    assert strip["alive"] is True
    assert strip["gain"] == 32
    assert strip["squelch_snr_db"] == 9.7
    assert strip["opened"] == 2
    assert strip["kept"] == 1
    assert strip["dropped"] == 1

    # Capture process died: the receiver is not alive, gain and squelch still show.
    scanner._process = _DeadProcess()
    dead = build_status_strip(daemon._dashboard_stats(), log.get_recent(limit=500), now=now)
    assert dead["alive"] is False
    assert dead["gain"] == 32
    assert dead["squelch_snr_db"] == 9.7
    assert dead["opened"] == 2
    assert dead["kept"] == 1
    assert dead["dropped"] == 1

    # Scanner stopped: not alive either.
    scanner._process = _LiveProcess()
    scanner._running = False
    stopped = build_status_strip(daemon._dashboard_stats(), log.get_recent(limit=500), now=now)
    assert stopped["alive"] is False
    assert stopped["gain"] == 32
    assert stopped["squelch_snr_db"] == 9.7


def test_strip_reads_live_rtl_fm_scanner(monkeypatch, tmp_path):
    """The rtl_fm scanner reports alive only while it runs and audio frames keep arriving."""
    import time as _time

    from nodus_edge.config import settings
    from nodus_edge.dashboard.server import scanner_status_for_strip
    from nodus_edge.ingestion.fm_scanner import FMScanner

    monkeypatch.setattr(settings, "fm_capture_dir", str(tmp_path / "fm_capture"))
    monkeypatch.setattr(settings, "fm_gain", "40")

    scanner = FMScanner([146940000], lambda *a, **k: None)
    scanner._running = True
    scanner._last_data_received_at = _time.monotonic()
    strip = build_status_strip({"scanner": scanner_status_for_strip(scanner)}, [])
    assert strip["alive"] is True
    assert strip["gain"] == 40
    assert strip["squelch_snr_db"] == settings.fm_airband_squelch_snr_db

    scanner._last_data_received_at = _time.monotonic() - scanner._watchdog_timeout_seconds - 1
    quiet = build_status_strip({"scanner": scanner_status_for_strip(scanner)}, [])
    assert quiet["alive"] is False
    assert quiet["gain"] == 40
