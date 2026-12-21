"""Spectrum and the frequency list mark not-opened, opening-and-dropped, and kept."""

from nodus_edge.dashboard.segment_store import channel_activity, channel_open_marks


def _channels():
    now = 1_700_000_000
    events = [
        {"freq": 145.250, "kind": "dropped", "ts": now - 60},
        {"freq": 145.250, "kind": "dropped", "ts": now - 120},
        {"freq": 145.265, "kind": "kept", "ts": now - 30},
        {"freq": 147.195, "kind": "kept", "ts": now - 90},
        {"freq": 147.195, "kind": "dropped", "ts": now - 40},
        {"freq": 146.000, "kind": "dropped", "ts": now - 7200},
    ]
    catalog = [145.250, 145.265, 146.520, 147.195]
    activity = channel_activity(events, now=now)
    return {row["freq"]: row for row in channel_open_marks(activity, catalog=catalog)}


def test_spectrum_and_frequency_list_marks_are_distinct():
    """AC6: all-dropped, silent, and kept channels get distinct marks."""
    marks = _channels()

    dropped = marks[145.250]
    silent = marks[146.520]
    kept = marks[145.265]

    assert dropped["opening_dropped"] is True
    assert dropped["not_opened"] is False
    assert dropped["passed"] == 0

    assert silent["not_opened"] is True
    assert silent["opening_dropped"] is False
    assert silent["passed"] == 0

    assert kept["passed"] >= 1
    assert kept["opening_dropped"] is False
    assert kept["not_opened"] is False

    assert dropped["mark"] != silent["mark"]
    assert dropped["mark"] == "opening-dropped"
    assert silent["mark"] == "not-opened"
    assert "passed" in kept["mark"]


def test_mixed_channel_shows_passed_and_opening_dropped():
    """AC7: kept segments and dropped opens both stay visible."""
    mixed = _channels()[147.195]
    assert mixed["passed"] >= 1
    assert mixed["dropped"] >= 1
    assert mixed["opening_dropped"] is True
    assert mixed["not_opened"] is False
    parts = set(mixed["mark"].split("+"))
    assert parts == {"passed", "opening-dropped"}


# --- Regression coverage added while untangling #25 on main ---

from datetime import datetime, timezone
from pathlib import Path

from nodus_edge.dashboard.segment_store import SegmentStore


def _iso_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def test_pipeline_dropped_opens_mark_channels():
    """Drops recorded through add_dropped_open (the #40 pipeline callback) reach the marks."""
    store = SegmentStore()
    silent, dropped_only, kept_only, both = 145_170_000, 145_250_000, 146_520_000, 147_195_000
    store.init_channels([silent, dropped_only, kept_only, both])
    now = _iso_now()
    store.add_dropped_open({"timestamp": now, "frequency_hz": dropped_only,
                            "duration_seconds": 1.0, "drop_reason": "hallucination"})
    store.add_segment({"timestamp": now, "rf_channel": {"frequency_hz": kept_only},
                       "callsigns_mentioned": []})
    store.add_segment({"timestamp": now, "rf_channel": {"frequency_hz": both},
                       "callsigns_mentioned": []})
    store.add_dropped_open({"timestamp": now, "frequency_hz": both,
                            "duration_seconds": 1.0, "drop_reason": "hallucination"})

    spectrum = {row["frequency_hz"]: row["open_mark"] for row in store.get_spectrum_data()}
    assert spectrum[dropped_only] == "opening-dropped"
    assert spectrum[silent] == "not-opened"
    assert spectrum[kept_only] == "passed"
    assert spectrum[both] == "passed+opening-dropped"

    frequencies = {int(k): v["open_mark"] for k, v in store.get_frequency_stats().items()}
    assert frequencies[dropped_only] == "opening-dropped"
    assert frequencies[silent] == "not-opened"
    assert frequencies[kept_only] == "passed"
    assert frequencies[both] == "passed+opening-dropped"


def test_kept_segment_is_stored_and_broadcast():
    """add_segment must not fail (regression from the #42 merge)."""
    store = SegmentStore()
    store.add_segment({"timestamp": _iso_now(), "rf_channel": {"frequency_hz": 146_520_000},
                       "callsigns_mentioned": []})


def test_spectrum_loads_frequency_channels_in_browser():
    """initSpectrumMapFromFrequencies keys channels by f.frequency_hz and keeps open marks."""
    from py_mini_racer import MiniRacer

    app_js = (Path(__file__).resolve().parents[1] / "dashboard" / "static" / "app.js").read_text()
    start = app_js.index("function initSpectrumMapFromFrequencies")
    end = app_js.index("function openMarkClasses")
    ctx = MiniRacer()
    ctx.eval(
        "var _spectrumFreqs = {}; function renderSpectrumMap() {}\n"
        + app_js[start:end]
        + "\nfunction loadSpectrum(d) { initSpectrumMapFromFrequencies(d); return JSON.stringify(_spectrumFreqs); }"
    )
    import json
    loaded = json.loads(ctx.call("loadSpectrum", {"frequencies": {
        "145250000": {"frequency_hz": 145_250_000, "count": 0, "open_mark": "opening-dropped"},
        "146520000": {"frequency_hz": 146_520_000, "count": 2},
    }}))
    assert set(loaded) == {"145250000", "146520000"}
    assert loaded["145250000"]["openMark"] == "opening-dropped"
    assert loaded["146520000"]["openMark"] == "passed"
