"""Classify a channel's last-hour opens for Spectrum and the frequency list.

Marks are independent so a channel can show passed activity and an
opening-and-dropped mark at the same time (AC7).
"""


def classify_channel(counts):
    """counts: passed_count, dropped_count (opens in the window)."""
    passed = int(counts.get("passed_count") or 0)
    dropped = int(counts.get("dropped_count") or 0)
    return {
        "passed": passed > 0,
        "opening_dropped": dropped > 0,
        "not_opened": passed == 0 and dropped == 0,
    }
