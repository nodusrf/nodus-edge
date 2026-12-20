"""Spectrum and the frequency list distinguish not-opened, dropped, and kept."""

from datetime import datetime, timedelta, timezone
from pathlib import Path

from nodus_edge.dashboard.segment_store import SegmentStore


def _seg(freq_hz: int, when: datetime) -> dict:
    return {
        "timestamp": when.isoformat(),
        "rf_channel": {"frequency_hz": freq_hz},
        "callsigns_mentioned": [],
    }


def _dropped(freq_hz: int, when: datetime) -> dict:
    return {
        "timestamp": when.isoformat(),
        "frequency_hz": freq_hz,
        "duration_seconds": 1.0,
        "drop_reason": "hallucination",
    }


def test_spectrum_and_frequency_list_mark_not_opened_dropped_and_kept():
    store = SegmentStore()
    silent = 145_170_000
    dropped_only = 145_250_000
    kept_only = 146_520_000
    both = 147_195_000
    store.set_channels([silent, dropped_only, kept_only, both])

    now = datetime.now(timezone.utc)
    recent = now - timedelta(minutes=10)
    store.add_dropped_open(_dropped(dropped_only, recent))
    store.add_dropped_open(_dropped(dropped_only, recent + timedelta(seconds=30)))
    store.add_segment(_seg(kept_only, recent))
    store.add_segment(_seg(both, recent))
    store.add_dropped_open(_dropped(both, recent + timedelta(seconds=20)))

    spectrum = {row["frequency_hz"]: row for row in store.get_spectrum_data()}
    frequencies = store.get_frequencies()["frequencies"]

    def marks(row):
        return (
            row["not_opened"],
            row["opening_and_dropped"],
            row["passed_activity"],
        )

    for source in (spectrum, {int(k): v for k, v in frequencies.items()}):
        assert marks(source[dropped_only]) == (False, True, False)
        assert marks(source[silent]) == (True, False, False)
        assert marks(source[kept_only]) == (False, False, True)
        assert marks(source[both]) == (False, True, True)
        assert source[kept_only]["passed_activity"] is True
        assert source[both]["passed_activity"] is True

    static = Path(__file__).resolve().parents[1] / "dashboard" / "static"
    app_js = (static / "app.js").read_text()
    style = (static / "style.css").read_text()
    assert "mark-not-opened" in app_js
    assert "mark-opening-dropped" in app_js
    assert ".mark-not-opened" in style
    assert ".mark-opening-dropped" in style
    assert "outline" in style.split(".mark-opening-dropped")[1].split("}")[0]
    assert "outline" not in style.split(".spectrum-tick.mark-not-opened")[1].split("}")[0]
