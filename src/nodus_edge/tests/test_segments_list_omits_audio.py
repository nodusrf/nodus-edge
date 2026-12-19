"""The dashboard segment list remains a metadata feed."""

from fastapi.testclient import TestClient

from nodus_edge.dashboard import server
from nodus_edge.dashboard.segment_store import SegmentStore


def test_segments_list_omits_embedded_audio_and_playback_uses_filename(monkeypatch):
    store = SegmentStore()
    store.add_segment({
        "timestamp": "2026-12-19T12:00:00+00:00",
        "rf_channel": {"frequency_hz": 146520000},
        "transcription": {"text": "test transmission"},
        "audio": {
            "filename": "clip.mp3",
            "duration_seconds": 2.5,
            "file_size_bytes": 12345,
            "audio_data_base64": "bXAzLWJ5dGVz",
        },
        "drop_reason": "low_signal",
    })
    monkeypatch.setattr(server, "_store", store)
    client = TestClient(server.create_app())

    response = client.get("/api/segments")

    assert response.status_code == 200
    segment = response.json()["segments"][0]
    assert segment["timestamp"] == "2026-12-19T12:00:00+00:00"
    assert segment["rf_channel"]["frequency_hz"] == 146520000
    assert segment["transcription"]["text"] == "test transmission"
    assert segment["audio"]["duration_seconds"] == 2.5
    assert segment["audio"]["file_size_bytes"] == 12345
    assert segment["audio"]["filename"] == "clip.mp3"
    assert segment["drop_reason"] == "low_signal"
    assert "audio_data_base64" not in segment["audio"]

    app_js = client.get("/static/app.js").text
    assert "playAudioFile(this, audio.filename)" in app_js
    assert "new Audio('/api/audio/' + encodeURIComponent(filename))" in app_js
