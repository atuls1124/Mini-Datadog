"""TCP stream framing and JSON log packet parser.

TCP is a byte stream rather than message-framed, so a single socket read can
contain half a log line or multiple concatenated lines. TCPStreamFramer buffers
partial bytes per connection and extracts newline-delimited frames safely.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass

from src.models import LogEvent

VALID_LEVELS = {"DEBUG", "INFO", "WARN", "WARNING", "ERROR", "CRITICAL"}


@dataclass(slots=True)
class ParseResult:
    """Result of parsing a batch of raw socket bytes."""

    events: list[LogEvent]
    parse_errors: int = 0
    oversized_dropped: int = 0


def parse_log_payload(raw_line: bytes, protocol: str = "TCP") -> LogEvent | None:
    """Decode and validate a single JSON log line into a LogEvent."""
    if not raw_line.strip():
        return None
    try:
        data = json.loads(raw_line.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None

    if not isinstance(data, dict):
        return None

    service = str(data.get("service") or data.get("service_name") or "unknown").strip()
    if not service:
        service = "unknown"

    level = str(data.get("level", "INFO")).upper()
    if level == "WARNING":
        level = "WARN"
    if level not in VALID_LEVELS:
        level = "INFO"

    try:
        latency_ms = max(0.0, float(data.get("latency_ms", 0.0)))
        status_code = int(data.get("status_code", 200))
        ts_raw = data.get("timestamp")
        timestamp = float(ts_raw) if ts_raw is not None else time.time()
    except (TypeError, ValueError):
        return None

    message = str(data.get("message", ""))[:512]
    return LogEvent(
        service_name=service[:64],
        level=level,
        latency_ms=latency_ms,
        status_code=status_code,
        message=message,
        protocol=protocol,
        timestamp=timestamp,
    )


class TCPStreamFramer:
    """Stateful per-connection framer for newline-delimited log streams."""

    def __init__(self, max_line_bytes: int = 65_536) -> None:
        self._max_line_bytes = max_line_bytes
        self._buffer = bytearray()
        self._discarding_oversized = False

    def feed(self, chunk: bytes) -> ParseResult:
        """Feed arbitrary TCP bytes and return all complete parsed LogEvents."""
        result = ParseResult(events=[])
        if not chunk:
            return result

        self._buffer.extend(chunk)

        while True:
            newline_idx = self._buffer.find(b"\n")
            if newline_idx == -1:
                # No complete line yet: guard against unbounded buffer growth
                if len(self._buffer) > self._max_line_bytes:
                    self._buffer.clear()
                    self._discarding_oversized = True
                    result.oversized_dropped += 1
                break

            line = bytes(self._buffer[:newline_idx])
            del self._buffer[: newline_idx + 1]

            if self._discarding_oversized:
                # Finish discarding remainder of an oversized line
                self._discarding_oversized = False
                continue

            if len(line) > self._max_line_bytes:
                result.oversized_dropped += 1
                continue

            if not line.strip():
                continue

            event = parse_log_payload(line, protocol="TCP")
            if event is None:
                result.parse_errors += 1
            else:
                result.events.append(event)

        return result
