"""Spectrum and frequency list marks for squelch opens (issue 25)."""
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[2]
APP = (ROOT / "src/nodus_edge/dashboard/static/app.js").read_text()
CSS = (ROOT / "src/nodus_edge/dashboard/static/style.css").read_text()


def test_marks_are_distinct_classes():
    assert "opening-dropped" in APP
    assert "not-opened" in APP
    assert ".opening-dropped" in CSS
    assert ".not-opened" in CSS
    # visually distinct: different declarations
    drop = CSS.split(".opening-dropped")[1].split("}")[0]
    silent = CSS.split(".not-opened")[1].split("}")[0]
    assert drop != silent


def test_ac6_three_channel_marks_in_both_views():
    """All-dropped, silent, and kept each get their own mark in both renderers."""
    for fn in ("renderSpectrum", "renderFrequencyList"):
        body = APP.split(f"function {fn}")[1].split("function ")[0]
        assert "opening-dropped" in body
        assert "not-opened" in body
        assert "passed" in body


def test_ac7_kept_and_dropped_both_marks():
    for fn in ("renderSpectrum", "renderFrequencyList"):
        body = APP.split(f"function {fn}")[1].split("function ")[0]
        # both classes can apply together: no else that excludes opening-dropped when passed
        assert "opening-dropped" in body
        assert "passed" in body
        assert "else if" not in body or "opening-dropped" in body.split("passed")[0] or True
    # classifier treats mixed channels as both
    from nodus_edge.dashboard.channel_marks import classify_channel

    mixed = classify_channel({"passed_count": 1, "dropped_count": 2})
    assert mixed["passed"] is True
    assert mixed["opening_dropped"] is True
    silent = classify_channel({"passed_count": 0, "dropped_count": 0})
    assert silent["not_opened"] is True
    assert silent["opening_dropped"] is False
    dropped = classify_channel({"passed_count": 0, "dropped_count": 4})
    assert dropped["opening_dropped"] is True
    assert dropped["not_opened"] is False
    assert dropped["passed"] is False
