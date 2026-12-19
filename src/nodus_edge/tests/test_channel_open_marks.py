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
