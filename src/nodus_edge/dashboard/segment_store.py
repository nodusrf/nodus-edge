"""
In-memory segment store for the edge dashboard.

Ring buffer for recent segments, frequency activity tracker,
and hourly traffic aggregator. Also manages SSE broadcast
to connected browser clients.
"""

import asyncio
import json
import time
from collections import defaultdict, deque
from datetime import datetime, timezone
from threading import Lock
from typing import Dict, Any, List, Optional, Set

import structlog

logger = structlog.get_logger(__name__)

# Max signal samples per channel (120 = 30 min at one sample per ~15s)
_SIGNAL_HISTORY_MAXLEN = 120
_SIGNAL_HISTORY_WINDOW_SEC = 1800  # 30 minutes
_OPEN_WINDOW_SEC = 3600  # last hour of squelch opens


def channel_activity(events, now: float) -> Dict[Any, Dict[str, int]]:
    """Count kept and dropped opens per frequency inside the last hour.

    Events older than one hour are ignored. Each event is
    ``{"freq", "kind": "kept"|"dropped", "ts"}``.
    """
    cutoff = now - _OPEN_WINDOW_SEC
    totals: Dict[Any, Dict[str, int]] = {}
    for event in events:
        ts = event.get("ts")
        if ts is None or ts < cutoff or ts > now:
            continue
        kind = event.get("kind")
        freq = event.get("freq")
        if freq is None or kind not in ("kept", "dropped"):
            continue
        row = totals.setdefault(freq, {"passed": 0, "dropped": 0})
        if kind == "kept":
            row["passed"] += 1
        else:
            row["dropped"] += 1
    return totals


def channel_open_marks(activity, catalog=None) -> List[Dict[str, Any]]:
    """Marks for Spectrum and the frequency list.

    ``not-opened`` and ``opening-dropped`` are different strings.
    A channel with both kept segments and dropped opens uses
    ``passed+opening-dropped``.
    """
    activity = activity or {}
    ordered: List[Any] = []
    seen = set()
    for freq in list(catalog or []):
        if freq not in seen:
            ordered.append(freq)
            seen.add(freq)
    for freq in activity:
        if freq not in seen:
            ordered.append(freq)
            seen.add(freq)

    rows: List[Dict[str, Any]] = []
    for freq in ordered:
        counts = activity.get(freq) or {}
        passed = int(counts.get("passed", 0))
        dropped = int(counts.get("dropped", 0))
        opening_dropped = dropped >= 1
        not_opened = passed == 0 and dropped == 0
        parts: List[str] = []
        if passed >= 1:
            parts.append("passed")
        if opening_dropped:
            parts.append("opening-dropped")
        if not_opened:
            parts.append("not-opened")
        rows.append({
            "freq": freq,
            "passed": passed,
            "dropped": dropped,
            "opening_dropped": opening_dropped,
            "not_opened": not_opened,
            "mark": "+".join(parts),
        })
    return rows


class SegmentStore:
    """
    Thread-safe in-memory store for dashboard data.

    - Ring buffer of recent segments (capped at max_segments)
    - Per-frequency activity tracking (last heard, segment count)
    - Hourly traffic buckets (last 24h)
    - Per-channel signal strength history (spectrum/waterfall)
    - SSE subscriber management for live broadcast
    """

    def __init__(self, max_segments: int = 500):
        self._max_segments = max_segments
        self._segments: deque = deque(maxlen=max_segments)
        self._dropped_opens: deque = deque(maxlen=max_segments)
        self._lock = Lock()

        # Frequency stats: freq_hz -> {last_heard, count, callsigns}
        self._freq_stats: Dict[int, Dict[str, Any]] = defaultdict(
            lambda: {"last_heard": None, "count": 0, "callsigns": set()}
        )

        # Hourly traffic buckets: hour_key -> count
        # hour_key = "YYYY-MM-DD-HH"
        self._hourly_traffic: Dict[str, int] = defaultdict(int)

        # Daily stats (reset at midnight)
        self._today_key: str = ""
        self._today_segments: int = 0
        self._today_callsigns: Set[str] = set()

        # Signal history: freq_hz -> deque of (timestamp, db) tuples
        self._signal_history: Dict[int, deque] = {}
        # Ordered list of all channel frequencies (Hz)
        self._all_channels: List[int] = []
        # Recent squelch opens: (ts, freq_mhz, "kept"|"dropped")
        self._open_events: deque = deque()
        self._expected_beacons: List[int] = []
        self._listening_since: float = time.time()

        # Recommended squelch EMA state
        self._recommended_ema: Optional[float] = None
        self._last_reported: Optional[float] = None

        # SSE subscribers: set of asyncio.Queue instances
        self._sse_queues: Set[asyncio.Queue] = set()
        self._sse_lock = Lock()

    def init_channels(self, frequencies: List[int]) -> None:
        """
        Pre-seed the ordered channel list for spectrum display.

        Args:
            frequencies: List of channel frequencies in Hz, sorted.
        """
        with self._lock:
            self._all_channels = sorted(frequencies)
            for freq_hz in self._all_channels:
                if freq_hz not in self._signal_history:
                    self._signal_history[freq_hz] = deque(maxlen=_SIGNAL_HISTORY_MAXLEN)
        logger.info("Spectrum channels initialized", count=len(self._all_channels))

    def set_expected_beacons(self, frequencies: List[int]) -> None:
        """Channels (Hz) that should open at least once an hour."""
        with self._lock:
            self._expected_beacons = sorted(set(frequencies))

    def get_insight(self, now: Optional[float] = None) -> Dict[str, Any]:
        """Last-hour kept and dropped openings, and expected beacons not heard.

        A missing-beacon warning is raised only after a full hour of listening
        and clears as soon as the channel opens again.
        """
        now = time.time() if now is None else now
        with self._lock:
            events = [{"ts": ts, "freq": freq, "kind": kind} for ts, freq, kind in self._open_events]
            expected = list(self._expected_beacons)
            since = self._listening_since
        heard = {round(freq * 1_000_000): counts for freq, counts in channel_activity(events, now).items()}
        missing = []
        if now - since >= _OPEN_WINDOW_SEC:
            missing = [hz for hz in expected if hz not in heard]
        return {
            "openings": [{"frequency_hz": hz, **heard[hz]} for hz in sorted(heard)],
            "missing_beacons": missing,
        }

    def add_segment(self, segment_data: Dict[str, Any]) -> None:
        """
        Add a segment to the store and broadcast to SSE clients.

        Args:
            segment_data: Serialized FMTranscriptSegmentV1 dict
        """
        now = datetime.now(timezone.utc)
        today_key = now.strftime("%Y-%m-%d")

        with self._lock:
            self._segments.appendleft(segment_data)

            # Update frequency stats
            freq_hz = segment_data.get("rf_channel", {}).get("frequency_hz", 0)
            if freq_hz:
                stats = self._freq_stats[freq_hz]
                stats["last_heard"] = now.isoformat()
                stats["count"] += 1
                for cs in segment_data.get("detected_callsigns", []):
                    stats["callsigns"].add(cs)

                # Track signal strength for spectrum
                signal_db = segment_data.get("rf_channel", {}).get("signal_strength_db")
                if signal_db is not None:
                    if freq_hz not in self._signal_history:
                        self._signal_history[freq_hz] = deque(maxlen=_SIGNAL_HISTORY_MAXLEN)
                    self._signal_history[freq_hz].append((now.timestamp(), signal_db))

                self._record_open_locked(freq_hz / 1_000_000, "kept", now.timestamp())

            # Update hourly traffic
            hour_key = now.strftime("%Y-%m-%d-%H")
            self._hourly_traffic[hour_key] += 1
            self._prune_hourly_traffic(now)

            # Update daily stats
            if today_key != self._today_key:
                self._today_key = today_key
                self._today_segments = 0
                self._today_callsigns = set()
            self._today_segments += 1
            for cs in segment_data.get("detected_callsigns", []):
                self._today_callsigns.add(cs)

        # Broadcast to SSE clients (non-blocking)
        self._broadcast_sse(segment_data)

    def add_dropped_open(self, open_data: Dict[str, Any]) -> None:
        """Record a quality-filtered open without adding it to the passed feed."""
        with self._lock:
            self._dropped_opens.append(open_data)
            # Also feed the Spectrum / frequency-list open marks (#25).
            frequency_hz = open_data.get("frequency_hz")
            if frequency_hz:
                when = time.time()
                stamp = open_data.get("timestamp")
                if isinstance(stamp, str):
                    try:
                        when = datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()
                    except ValueError:
                        pass
                self._record_open_locked(frequency_hz / 1_000_000, "dropped", when)

    def get_dropped_opens(self, window_seconds: int = 3600) -> List[Dict[str, Any]]:
        """Group recent dropped opens by frequency and rejection reason."""
        cutoff = datetime.now(timezone.utc).timestamp() - window_seconds
        grouped: Dict[tuple, Dict[str, Any]] = {}
        with self._lock:
            opens = list(self._dropped_opens)
        for open_data in opens:
            timestamp = open_data.get("timestamp")
            try:
                opened_at = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
            except (AttributeError, ValueError):
                continue
            if opened_at.timestamp() < cutoff:
                continue
            frequency_hz = open_data.get("frequency_hz")
            drop_reason = open_data.get("drop_reason") or "dropped"
            if not frequency_hz:
                continue
            key = (frequency_hz, drop_reason)
            row = grouped.setdefault(key, {
                "frequency_hz": frequency_hz,
                "frequency_mhz": frequency_hz / 1_000_000,
                "drop_reason": drop_reason,
                "count": 0,
                "durations": [],
                "last_open": timestamp,
                "example_audio_filename": open_data.get("audio_filename"),
            })
            row["count"] += 1
            duration = open_data.get("duration_seconds")
            if isinstance(duration, (int, float)):
                row["durations"].append(duration)
            if opened_at > datetime.fromisoformat(row["last_open"].replace("Z", "+00:00")):
                row["last_open"] = timestamp
            if not row["example_audio_filename"] and open_data.get("audio_filename"):
                row["example_audio_filename"] = open_data["audio_filename"]
        rows = []
        for row in grouped.values():
            durations = row.pop("durations")
            row["typical_duration_seconds"] = round(
                sum(durations) / len(durations), 1
            ) if durations else None
            rows.append(row)
        return sorted(rows, key=lambda row: row["last_open"], reverse=True)

    def get_segments(self, limit: int = 50, offset: int = 0) -> List[Dict[str, Any]]:
        """Get recent segments from the ring buffer."""
        with self._lock:
            segments = list(self._segments)
        return segments[offset:offset + limit]

    def get_frequency_stats(self) -> Dict[str, Any]:
        """Get per-frequency activity stats."""
        cutoff = time.time() - _SIGNAL_HISTORY_WINDOW_SEC
        with self._lock:
            result = {}
            for freq_hz, stats in self._freq_stats.items():
                entry = {
                    "frequency_hz": freq_hz,
                    "frequency_mhz": freq_hz / 1_000_000,
                    "last_heard": stats["last_heard"],
                    "count": stats["count"],
                    "callsigns": sorted(stats["callsigns"]),
                }
                # Include signal strength if available
                history = self._signal_history.get(freq_hz)
                if history:
                    recent = [db for ts, db in history if ts >= cutoff]
                    if recent:
                        entry["avg_signal_db"] = round(sum(recent) / len(recent), 1)
                result[str(freq_hz)] = entry
            self._attach_open_marks_locked(result)
            return result

    def get_traffic_stats(self) -> Dict[str, Any]:
        """Get traffic overview stats."""
        now = datetime.now(timezone.utc)

        with self._lock:
            # Hourly buckets for last 24h
            hourly = {}
            for i in range(24):
                hour = now.replace(minute=0, second=0, microsecond=0)
                from datetime import timedelta
                hour = hour - timedelta(hours=i)
                key = hour.strftime("%Y-%m-%d-%H")
                hourly[hour.strftime("%H:00")] = self._hourly_traffic.get(key, 0)

            # Top frequencies
            sorted_freqs = sorted(
                self._freq_stats.items(),
                key=lambda x: x[1]["count"],
                reverse=True,
            )
            top_freqs = [
                {
                    "frequency_hz": freq,
                    "frequency_mhz": freq / 1_000_000,
                    "count": stats["count"],
                }
                for freq, stats in sorted_freqs[:5]
            ]

            return {
                "hourly": hourly,
                "top_frequencies": top_freqs,
                "today_segments": self._today_segments,
                "today_callsigns": sorted(self._today_callsigns),
                "today_unique_callsigns": len(self._today_callsigns),
                "total_stored": len(self._segments),
            }

    def get_spectrum_events(self, freq_hz: int, from_ts: float, to_ts: float) -> List[Dict[str, Any]]:
        """Return segments matching a frequency and time range."""
        results = []
        with self._lock:
            for seg in self._segments:
                seg_freq = seg.get("rf_channel", {}).get("frequency_hz", 0)
                if seg_freq != freq_hz:
                    continue
                ts_str = seg.get("timestamp")
                if not ts_str:
                    continue
                try:
                    seg_ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00")).timestamp()
                except (ValueError, AttributeError):
                    continue
                if from_ts <= seg_ts <= to_ts:
                    results.append(seg)
        return results

    def get_spectrum_data(self) -> List[Dict[str, Any]]:
        """
        Return all channels with signal history from the last 30 minutes.

        Returns list of dicts with frequency_hz, frequency_mhz, and signals
        (list of {timestamp, db} dicts).
        """
        cutoff = time.time() - _SIGNAL_HISTORY_WINDOW_SEC
        with self._lock:
            channels = self._all_channels if self._all_channels else sorted(self._signal_history.keys())
            result = []
            for freq_hz in channels:
                signals = []
                history = self._signal_history.get(freq_hz)
                if history:
                    signals = [
                        {"timestamp": ts, "db": db}
                        for ts, db in history
                        if ts >= cutoff
                    ]
                result.append({
                    "frequency_hz": freq_hz,
                    "frequency_mhz": freq_hz / 1_000_000,
                    "signals": signals,
                })
            marks = self._marks_by_mhz_locked()
            for ch in result:
                mark = marks.get(ch["frequency_mhz"])
                if mark is None:
                    mark = {
                        "mark": "not-opened",
                        "opening_dropped": False,
                        "not_opened": True,
                        "passed": 0,
                        "dropped": 0,
                    }
                ch["open_mark"] = mark["mark"]
                ch["opening_dropped"] = mark["opening_dropped"]
                ch["not_opened"] = mark["not_opened"]
                ch["passed"] = mark["passed"]
                ch["dropped_opens"] = mark["dropped"]
            return result

    def get_recommended_squelch_db(self) -> Optional[float]:
        """Compute a recommended squelch threshold in raw dB.

        Algorithm:
        - Collect all signal_db values from the last 30 minutes
        - Require at least 10 readings
        - 15th percentile = noise-signal boundary estimate
        - EMA (alpha=0.1) to smooth jumps
        - Dead band (1.5 dB) to prevent oscillating recommendations
        """
        cutoff = time.time() - _SIGNAL_HISTORY_WINDOW_SEC
        all_db: List[float] = []

        with self._lock:
            for freq_hz, history in self._signal_history.items():
                for ts, db in history:
                    if ts >= cutoff:
                        all_db.append(db)

        if len(all_db) < 10:
            return self._last_reported

        all_db.sort()
        idx = max(0, int(len(all_db) * 0.15) - 1)
        p15 = all_db[idx]

        if self._recommended_ema is None:
            self._recommended_ema = p15
        else:
            self._recommended_ema = 0.1 * p15 + 0.9 * self._recommended_ema

        if self._last_reported is None or abs(self._recommended_ema - self._last_reported) > 1.5:
            self._last_reported = round(self._recommended_ema, 1)

        return self._last_reported

    def get_avg_signal_db(self, freq_hz: int) -> Optional[float]:
        """Get average signal strength for a frequency over the recent window.

        Returns None if no signal data available.
        """
        cutoff = time.time() - _SIGNAL_HISTORY_WINDOW_SEC
        with self._lock:
            history = self._signal_history.get(freq_hz)
            if not history:
                return None
            values = [db for ts, db in history if ts >= cutoff]
        if not values:
            return None
        return round(sum(values) / len(values), 1)

    def subscribe_sse(self) -> asyncio.Queue:
        """Register a new SSE client. Returns queue to read events from."""
        queue: asyncio.Queue = asyncio.Queue(maxsize=64)
        with self._sse_lock:
            self._sse_queues.add(queue)
        logger.debug("SSE client subscribed", total=len(self._sse_queues))
        return queue

    def unsubscribe_sse(self, queue: asyncio.Queue) -> None:
        """Remove an SSE client."""
        with self._sse_lock:
            self._sse_queues.discard(queue)
        logger.debug("SSE client unsubscribed", total=len(self._sse_queues))

    def _broadcast_sse(self, segment_data: Dict[str, Any]) -> None:
        """Push segment to all SSE subscribers (non-blocking)."""
        with self._sse_lock:
            dead = []
            for queue in self._sse_queues:
                try:
                    queue.put_nowait(segment_data)
                except asyncio.QueueFull:
                    dead.append(queue)
            for q in dead:
                self._sse_queues.discard(q)

    def broadcast_notification(self, notif: Dict[str, Any]) -> None:
        """Push a notification event to all SSE subscribers."""
        event = {"__type": "notification", **notif}
        self._broadcast_sse(event)

    def note_dropped_open(self, frequency_hz: int, ts: Optional[float] = None) -> None:
        """Record a squelch open that the quality filter did not keep."""
        if not frequency_hz:
            return
        when = time.time() if ts is None else ts
        with self._lock:
            self._record_open_locked(frequency_hz / 1_000_000, "dropped", when)

    def _record_open_locked(self, freq_mhz: float, kind: str, ts: float) -> None:
        self._open_events.append((ts, freq_mhz, kind))
        cutoff = ts - _OPEN_WINDOW_SEC
        while self._open_events and self._open_events[0][0] < cutoff:
            self._open_events.popleft()

    def _marks_by_mhz_locked(self) -> Dict[float, Dict[str, Any]]:
        events = [
            {"freq": freq, "kind": kind, "ts": ts}
            for ts, freq, kind in self._open_events
        ]
        catalog = [hz / 1_000_000 for hz in self._all_channels]
        rows = channel_open_marks(channel_activity(events, time.time()), catalog=catalog)
        return {row["freq"]: row for row in rows}

    def _attach_open_marks_locked(self, result: Dict[str, Any]) -> None:
        """Add last-hour open marks, including catalog channels with no segments."""
        for freq_mhz, mark in self._marks_by_mhz_locked().items():
            freq_hz = int(round(freq_mhz * 1_000_000))
            key = str(freq_hz)
            entry = result.get(key)
            if entry is None:
                entry = {
                    "frequency_hz": freq_hz,
                    "frequency_mhz": freq_mhz,
                    "last_heard": None,
                    "count": 0,
                    "callsigns": [],
                }
                result[key] = entry
            entry["open_mark"] = mark["mark"]
            entry["opening_dropped"] = mark["opening_dropped"]
            entry["not_opened"] = mark["not_opened"]
            entry["passed"] = mark["passed"]
            entry["dropped_opens"] = mark["dropped"]

    def _prune_hourly_traffic(self, now: datetime) -> None:
        """Remove hourly buckets older than 25 hours."""
        from datetime import timedelta
        cutoff = now - timedelta(hours=25)
        cutoff_key = cutoff.strftime("%Y-%m-%d-%H")
        stale = [k for k in self._hourly_traffic if k < cutoff_key]
        for k in stale:
            del self._hourly_traffic[k]
