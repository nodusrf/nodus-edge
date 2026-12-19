"""Dropped squelch opens are grouped for the dashboard without entering the feed."""

from datetime import datetime, timedelta, timezone
import inspect

from fastapi.testclient import TestClient

from nodus_edge.dashboard import server
from nodus_edge.dashboard.segment_store import SegmentStore
from nodus_edge.fm_pipeline import FMPipeline
from nodus_edge.main import EdgeDaemon


def test_dropped_opens_collapse_by_frequency_and_reason_and_keep_one_example(monkeypatch):
    store = SegmentStore()
    now = datetime.now(timezone.utc)
    store.add_dropped_open({
        "timestamp": (now - timedelta(minutes=15)).isoformat(),
        "frequency_hz": 145_250_000,
        "duration_seconds": 1.0,
        "drop_reason": "rejected_quality",
        "audio_filename": "first.wav",
    })
    store.add_dropped_open({
        "timestamp": (now - timedelta(minutes=5)).isoformat(),
        "frequency_hz": 145_250_000,
        "duration_seconds": 1.2,
        "drop_reason": "rejected_quality",
        "audio_filename": "latest.wav",
    })
    store.add_dropped_open({
        "timestamp": now.isoformat(),
        "frequency_hz": 147_195_000,
        "duration_seconds": 0.8,
        "drop_reason": "no_transcription",
        "audio_filename": "other.wav",
    })
    store.add_segment({
        "timestamp": now.isoformat(),
        "rf_channel": {"frequency_hz": 146_520_000},
        "transcription": {"text": "passed segment"},
    })
    monkeypatch.setattr(server, "_store", store)
    client = TestClient(server.create_app())

    response = client.get("/api/dropped-opens")

    assert response.status_code == 200
    rows = response.json()["dropped_opens"]
    assert len(rows) == 2
    grouped = next(row for row in rows if row["frequency_hz"] == 145_250_000)
    assert grouped == {
        "frequency_hz": 145_250_000,
        "frequency_mhz": 145.25,
        "drop_reason": "rejected_quality",
        "count": 2,
        "typical_duration_seconds": 1.1,
        "last_open": (now - timedelta(minutes=5)).isoformat(),
        "example_audio_filename": "first.wav",
    }
    assert client.get("/api/segments").json()["segments"][0]["transcription"]["text"] == "passed segment"


def test_dropped_open_rows_render_single_playable_example_in_the_opened_lane():
    app_js = (server.STATIC_DIR / "app.js").read_text()
    index = (server.STATIC_DIR / "index.html").read_text()

    assert 'id="dropped-opens-lane"' in index
    assert "function renderDroppedOpens" in app_js
    assert "example_audio_filename" in app_js
    assert "playAudioFile(this, row.example_audio_filename)" in app_js


def test_quality_filter_rejection_is_recorded_in_the_dashboard_store():
    process_source = inspect.getsource(FMPipeline.process_recording)
    daemon_source = inspect.getsource(EdgeDaemon._start_fm_mode)

    assert "self._note_dropped_open(metadata, rejection_reason, recording_path.name)" in process_source
    assert "self.pipeline.register_dropped_open_callback(store.add_dropped_open)" in daemon_source
