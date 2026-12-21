"""Positions and activity of the monitored repeaters for the wall kiosk."""

import math
from typing import Any, Dict, List, Optional, Tuple


def _number(record: Dict[str, Any], *keys: str) -> Optional[float]:
    for key in keys:
        try:
            value = float(record[key])
        except (KeyError, TypeError, ValueError):
            continue
        if math.isfinite(value) and value != 0:
            return value
    return None


def _frequency_hz(record: Dict[str, Any]) -> Optional[int]:
    value = _number(record, "frequency_hz", "Frequency")
    if value is None:
        return None
    return round(value * 1_000_000) if value < 1_000_000 else round(value)


def _position(record: Dict[str, Any]) -> Optional[Tuple[float, float]]:
    lat = _number(record, "Lat", "lat", "latitude")
    lon = _number(record, "Long", "lon", "longitude")
    return None if lat is None or lon is None else (lat, lon)


def build_kiosk_map(
    channels: List[Dict[str, Any]],
    freq_stats: Dict[str, Any],
    directory: List[Dict[str, Any]],
    listener: Optional[Tuple[float, float]],
) -> Dict[str, Any]:
    """One row per monitored channel.

    Many repeaters share a frequency, so the one nearest the listener is used.
    Without a listener position, a shared frequency cannot be placed.
    """
    by_frequency: Dict[int, List[Dict[str, Any]]] = {}
    for record in directory:
        freq = _frequency_hz(record)
        if freq:
            by_frequency.setdefault(freq, []).append(record)

    def distance(record):
        lat, lon = _position(record)
        scale = math.cos(math.radians(listener[0]))
        return math.hypot(lat - listener[0], (lon - listener[1]) * scale)

    rows = []
    for channel in channels:
        freq = channel["frequency_hz"]
        matches = by_frequency.get(freq, [])
        located = [r for r in matches if _position(r)]
        if listener and located:
            record = min(located, key=distance)
        else:
            record = matches[0] if len(matches) == 1 else {}
        position = _position(record)
        stats = freq_stats.get(str(freq), {})
        rows.append({
            "frequency_hz": freq,
            "callsign": record.get("Callsign") or record.get("callsign", ""),
            "city": record.get("Nearest City") or record.get("city", ""),
            "latitude": position[0] if position else None,
            "longitude": position[1] if position else None,
            "active": bool(
                stats.get("count") or channel.get("passed") or channel.get("dropped_opens")
            ),
            "stations": stats.get("callsigns", []),
        })

    return {
        "listener": {"latitude": listener[0], "longitude": listener[1]} if listener else None,
        "repeaters": rows,
    }
