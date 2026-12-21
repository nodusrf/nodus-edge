"""Repeater-cache freshness is separate from whether the cache is still used.

Synced means the repeater cache is newer than the 24-hour freshness line.
An older cache stays in use and reports its age. The bundled list is not a sync.
"""

import json
import os
import time
from pathlib import Path

from py_mini_racer import MiniRacer

from nodus_edge.dashboard.sync_cache import SyncCache

ROOT = Path(__file__).resolve().parents[1]
APP_JS = ROOT / "src" / "nodus_edge" / "dashboard" / "static" / "app.js"

REPEATERS = [{"Callsign": "W1ABC", "frequency_hz": 146940000}]


def _write_cache(cache_dir: Path, age_seconds: float) -> None:
    cache_dir.mkdir(parents=True, exist_ok=True)
    path = cache_dir / "repeaters.json"
    path.write_text(json.dumps(REPEATERS))
    stamped = time.time() - age_seconds
    os.utime(path, (stamped, stamped))


def test_fresh_cache_is_synced_and_still_returned(tmp_path):
    _write_cache(tmp_path, age_seconds=2 * 3600)
    cache = SyncCache(cache_dir=tmp_path)
    status = cache.get_status()
    assert status["synced"] is True
    assert "repeaters_age_hours" in status
    assert status["repeaters_age_hours"] < 24
    assert cache.get_repeaters() == REPEATERS


def test_cache_older_than_freshness_line_is_used_and_not_synced(tmp_path):
    _write_cache(tmp_path, age_seconds=30 * 3600)
    cache = SyncCache(cache_dir=tmp_path)
    status = cache.get_status()
    assert status["synced"] is False
    assert status["repeaters_age_hours"] > 24
    assert cache.get_repeaters() == REPEATERS


def test_bundled_list_only_is_not_synced_and_has_no_age(tmp_path):
    bundled = tmp_path / "bundled.json"
    bundled.write_text(json.dumps(REPEATERS))
    cache = SyncCache(
        cache_dir=tmp_path / "empty",
        bundled_repeaters_path=bundled,
    )
    status = cache.get_status()
    assert status["synced"] is False
    assert "repeaters_age_hours" not in status
    assert cache.get_repeaters() == REPEATERS


def _repeater_db_label(cache_status: dict) -> str:
    app = APP_JS.read_text()
    start = app.find("function repeaterDbLabel")
    end = app.find("function formatUptime")
    assert start >= 0 and end > start, "repeater DB label is not a function the row can call"
    ctx = MiniRacer()
    ctx.eval(app[start:end])
    ctx.eval("var cache = " + json.dumps(cache_status))
    return ctx.eval("repeaterDbLabel(cache)")


def test_stale_status_row_shows_age_without_synced_label():
    label = _repeater_db_label({"synced": False, "repeaters_age_hours": 30})
    assert "synced" not in label.lower()
    assert "30" in label or "1 day" in label
