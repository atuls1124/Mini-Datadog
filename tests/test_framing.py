"""Unit tests for TCP stream framing and JSON log parsing."""

from src.framing import TCPStreamFramer, parse_log_payload


def test_partial_and_concatenated_tcp_chunks():
    framer = TCPStreamFramer(max_line_bytes=1024)

    line1 = b'{"service":"auth","level":"INFO","latency_ms":12.5,"status_code":200}\n'
    line2 = b'{"service":"pay","level":"ERROR","latency_ms":420.0,"status_code":502}\n'

    # Split line1 across two reads and glue part of line2 onto the second chunk
    chunk1 = line1[:20]
    chunk2 = line1[20:] + line2[:30]
    chunk3 = line2[30:]

    res1 = framer.feed(chunk1)
    assert res1.events == []

    res2 = framer.feed(chunk2)
    assert len(res2.events) == 1
    assert res2.events[0].service_name == "auth"
    assert res2.events[0].latency_ms == 12.5

    res3 = framer.feed(chunk3)
    assert len(res3.events) == 1
    assert res3.events[0].service_name == "pay"
    assert res3.events[0].is_error is True


def test_oversized_line_protection():
    framer = TCPStreamFramer(max_line_bytes=64)
    huge_chunk = b"x" * 100
    res1 = framer.feed(huge_chunk)
    assert res1.oversized_dropped == 1
    assert res1.events == []

    # Remainder of oversized line + valid next line
    res2 = framer.feed(b'yyyy\n{"service":"ok","latency_ms":5}\n')
    assert len(res2.events) == 1
    assert res2.events[0].service_name == "ok"


def test_invalid_json_counts_as_parse_error():
    framer = TCPStreamFramer()
    res = framer.feed(b"{bad json\n[1,2,3]\n")
    assert res.events == []
    assert res.parse_errors == 2
    assert parse_log_payload(b"   ", protocol="UDP") is None
