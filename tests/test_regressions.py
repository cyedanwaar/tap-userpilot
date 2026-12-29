"""Regression tests based on failures seen in maintained Singer taps."""

from __future__ import annotations

from datetime import date
from typing import Any
from unittest.mock import Mock, patch

import pytest

from tap_userpilot import client
from tap_userpilot.tap import TapUserpilot
from tests.test_tap import CONFIG, event, run_tap


def test_users_and_companies_are_rebuilt_from_start_date_on_incremental_runs() -> None:
    state = {
        "bookmarks": {
            "events": {
                "replication_key": "inserted_at",
                "replication_key_value": "2026-12-21 14:48:18.429708",
            },
        },
    }
    events = [
        event("1", "2026-01-15 10:00:00", "identify_user", user_id="old-user", company_id="c1"),
        event("2", "2026-01-15 10:00:01", "identify_company", company_id="c1"),
        event("3", "2026-12-22 09:00:00", "page_view", user_id="old-user", company_id="c1"),
    ]
    tap, rows, _messages, exported = run_tap(events, state=state)
    assert exported.call_args.args[:2] == (date(2026, 1, 1), date(2026, 12, 29))
    assert [row["user_id"] for row in rows["users"]] == ["old-user"]
    assert [row["company_id"] for row in rows["companies"]] == ["c1"]
    assert [row["internal_event_id"] for row in rows["events"]] == ["3"]
    assert tap.state["bookmarks"]["events"]["replication_key_value"] == "2026-12-22 09:00:00.000000"


def test_events_only_sync_keeps_the_incremental_export_window() -> None:
    state = {
        "bookmarks": {
            "events": {
                "replication_key": "inserted_at",
                "replication_key_value": "2026-12-21 14:48:18.429708",
            },
        },
    }
    _tap, rows, _messages, exported = run_tap(
        [event("1", "2026-12-20 10:00:00"), event("2", "2026-12-22 10:00:00")],
        state=state,
        selected={"events"},
    )
    assert exported.call_args.args[:2] == (date(2026, 12, 20), date(2026, 12, 29))
    assert [row["internal_event_id"] for row in rows["events"]] == ["1", "2"]
    assert "users" not in rows
    assert "companies" not in rows


def test_primary_keys_are_never_null() -> None:
    events = [
        event("1", "2026-12-21 14:38:00", "identify_company", company_id="c1"),
        event("2", "2026-12-21 14:38:01", "identify_user", user_id="u1", company_id="c1"),
        event("3", "2026-12-21 14:38:02", "page_view"),
    ]
    lookups = {"segments": [{"id": 1, "name": "All users"}]}
    _tap, rows, _messages, _exported = run_tap(events, lookups=lookups)
    assert all(row["internal_event_id"] for row in rows["events"])
    assert all(row["user_id"] for row in rows["users"])
    assert all(row["company_id"] for row in rows["companies"])
    assert all(row["record_key"] for row in rows["segments"])
    schema = TapUserpilot(config=CONFIG).discover_streams()
    event_stream = next(stream for stream in schema if stream.name == "events")
    assert list(event_stream.primary_keys) == ["internal_event_id"]
    assert "internal_event_id" in event_stream.schema["properties"]
    assert "internal_event_id" in event_stream.schema.get("required", [])


def test_custom_attributes_are_available_as_metadata() -> None:
    events = [
        event(
            "1",
            "2026-12-21 14:38:00",
            "identify_user",
            user_id="u1",
            attributes={"plan": "enterprise", "role": "admin"},
        ),
    ]
    _tap, rows, _messages, _exported = run_tap(events)
    assert rows["users"][0]["metadata"] == {"plan": "enterprise", "role": "admin"}
    assert rows["events"][0]["payload"]["attributes"]["plan"] == "enterprise"


def test_lookback_days_accepts_integers_and_rejects_invalid_values() -> None:
    assert client.lookback_days(10) == 10
    assert client.lookback_days("3") == 3
    assert client.overlap_start("2026-12-21 14:48:18.429708", "2026-01-01", 3) == date(2026, 12, 18)
    with pytest.raises(client.UserpilotError, match="lookback_days"):
        client.lookback_days("nope")
    with pytest.raises(client.UserpilotError, match="lookback_days"):
        client.lookback_days(-1)


def test_request_timeout_rejects_invalid_values() -> None:
    with pytest.raises(client.UserpilotError, match="request_timeout"):
        client.Client({**CONFIG, "request_timeout": 0})
    api = client.Client({**CONFIG, "request_timeout": 15})
    assert api.timeout == 15


def test_invalid_json_responses_are_retried() -> None:
    api = client.Client(CONFIG)
    bad = Mock()
    bad.status_code = 200
    bad.headers = {}
    bad.text = "not-json"
    bad.content = b"not-json"
    bad.json.side_effect = ValueError("bad json")
    ok = Mock()
    ok.status_code = 200
    ok.headers = {}
    ok.text = '{"ok": true}'
    ok.content = b'{"ok": true}'
    ok.json.return_value = {"ok": True}
    with (
        patch.object(api.session, "request", side_effect=[bad, ok]),
        patch.object(client.time, "sleep"),
    ):
        assert api.request_json("GET", "/api/v1/analytics/exports/jobs") == {"ok": True}


def test_long_export_ranges_are_split_into_windows() -> None:
    api = client.Client(CONFIG)
    windows: list[tuple[date, date]] = []

    def fake_window(start: date, end: date, app_token: str | None = None) -> list[dict[str, Any]]:
        del app_token
        windows.append((start, end))
        return [event(str(len(windows)), f"{start.isoformat()} 00:00:00")]

    with patch.object(api, "_export_window", side_effect=fake_window):
        rows = api.export_events(date(2026, 1, 1), date(2026, 3, 5))
    assert windows[0] == (date(2026, 1, 1), date(2026, 1, 31))
    assert windows[1] == (date(2026, 2, 1), date(2026, 3, 3))
    assert windows[2] == (date(2026, 3, 4), date(2026, 3, 5))
    assert len(rows) == 3


def test_forbidden_lookup_does_not_fail_the_rest_of_the_sync() -> None:
    tap = TapUserpilot(config=CONFIG)
    messages: list[Any] = []
    tap.write_message = messages.append

    def lookup(path: str) -> list[dict[str, Any]]:
        if path == "surveys":
            msg = "forbidden"
            raise client.UserpilotError(msg, 403)
        if path == "segments":
            return [{"id": 1, "name": "All users"}]
        return []

    with (
        patch.object(client, "utc_today", return_value=date(2026, 12, 29)),
        patch.object(client.Client, "export_events", return_value=[]),
        patch.object(client.Client, "lookup", side_effect=lookup),
    ):
        tap.sync_all()
    rows = [
        message.record
        for message in messages
        if getattr(message, "type", None) in {"RECORD", "record"} and message.stream == "segments"
    ]
    assert rows[0]["name"] == "All users"


def test_app_tokens_are_treated_as_secrets() -> None:
    schema = TapUserpilot(config=CONFIG).config_jsonschema
    assert schema["properties"]["api_key"]["secret"] is True
    assert schema["properties"]["app_token_production"]["secret"] is True
    assert schema["properties"]["app_token_staging"]["secret"] is True
