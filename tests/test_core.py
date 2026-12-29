"""CLI and discovery checks that do not call Userpilot."""

from __future__ import annotations

from tap_userpilot.tap import TapUserpilot

SAMPLE_CONFIG = {
    "api_key": "test-key",
    "start_date": "2026-01-01",
}


def test_discover_lists_lookup_and_export_streams() -> None:
    tap = TapUserpilot(config=SAMPLE_CONFIG)
    names = [stream.name for stream in tap.discover_streams()]
    assert "segments" in names
    assert "events" in names
    assert "users" in names
    assert "companies" in names
    assert len(names) == 15
