"""Real-world Userpilot extraction scenarios."""

from __future__ import annotations

import gzip
import json
from datetime import date
from typing import Any
from unittest.mock import Mock, patch

import pytest
import requests

from tap_userpilot import client, streams
from tap_userpilot.tap import TapUserpilot
from tests.test_tap import CONFIG, event, run_tap


def test_simultaneous_events_with_the_same_timestamp_are_all_kept() -> None:
    events = [
        event("16654100901632442422", "2026-12-21 14:48:10.808213", "page_view", user_id="u1"),
        event("3131688208363806854", "2026-12-21 14:48:10.808213", "session_end", user_id="u1"),
        event("9", "2026-12-21 14:48:10.808213", "track", user_id="u1", event_name="Saved"),
    ]
    _tap, rows, _messages, _exported = run_tap(events)
    assert [row["internal_event_id"] for row in rows["events"]] == [
        "9",
        "3131688208363806854",
        "16654100901632442422",
    ]
    assert {row["event_type"] for row in rows["events"]} == {"page_view", "session_end", "track"}


def test_same_timestamp_identify_keeps_the_higher_numeric_id() -> None:
    events = [
        event(
            "10",
            "2026-12-22 11:24:09.769105",
            "identify_user",
            user_id="u1",
            company_id="new",
        ),
        event(
            "9",
            "2026-12-22 11:24:09.769105",
            "identify_user",
            user_id="u1",
            company_id="old",
        ),
    ]
    _tap, rows, _messages, _exported = run_tap(events)
    assert [(row["user_id"], row["company_id"]) for row in rows["users"]] == [("u1", "new")]


def test_later_identify_updates_user_company_and_keeps_history_in_events() -> None:
    events = [
        event("1", "2026-12-21 14:51:55.613325", "identify_user", user_id="u1", company_id="c1"),
        event("2", "2026-12-23 11:25:45.508160", "identify_user", user_id="u1", company_id="c2"),
        event("3", "2026-12-23 11:25:46.000000", "page_view", user_id="u1", company_id="c2"),
    ]
    _tap, rows, _messages, _exported = run_tap(events)
    assert [row["internal_event_id"] for row in rows["events"]] == ["1", "2", "3"]
    assert rows["users"][0]["company_id"] == "c2"
    assert rows["users"][0]["inserted_at"] == "2026-12-23 11:25:45.508160"


def test_anonymous_and_company_only_events_do_not_create_blank_users() -> None:
    events = [
        event("1", "2026-12-21 14:38:00.397548", "identify_company", user_id="", company_id="c1"),
        event("2", "2026-12-21 14:38:01.000000", "page_view", user_id=None, company_id="c1"),
        event("3", "2026-12-21 14:38:02.000000", "identify_user", user_id="u1", company_id="c1"),
    ]
    _tap, rows, _messages, _exported = run_tap(events)
    assert len(rows["events"]) == 3
    assert rows["events"][0]["user_id"] is None
    assert [row["user_id"] for row in rows["users"]] == ["u1"]
    assert [row["company_id"] for row in rows["companies"]] == ["c1"]


def test_rare_event_types_and_missing_ids_are_extracted() -> None:
    events = [
        event(
            "1",
            "2026-12-22 11:25:28.409877",
            "frustration_indicator",
            user_id="u1",
            event_name="rage_click",
        ),
        {
            "inserted_at": "2026-12-22T11:25:29Z",
            "event_type": "track",
            "event_name": "Invited",
            "user_id": "u1",
            "company_id": "c1",
            "app_token": "NX-1",
        },
        event(0, "2026-12-22 11:25:30.000000", "search", user_id="u1"),
    ]
    _tap, rows, _messages, _exported = run_tap(events)
    ids = [row["internal_event_id"] for row in rows["events"]]
    assert "1" in ids
    assert "0" in ids
    assert any(row["event_type"] == "frustration_indicator" for row in rows["events"])
    composite = next(row for row in rows["events"] if row["event_name"] == "Invited")
    assert composite["internal_event_id"] == "NX-1|track|Invited|u1|c1|2026-12-22T11:25:29Z"
    assert composite["inserted_at"] == "2026-12-22 11:25:29.000000"


def test_duplicate_event_ids_keep_the_latest_payload() -> None:
    events = [
        event("7", "2026-12-21 10:00:00", "track", user_id="u1", event_name="Old"),
        event("7", "2026-12-21 11:00:00", "track", user_id="u1", event_name="New"),
    ]
    _tap, rows, _messages, _exported = run_tap(events)
    assert len(rows["events"]) == 1
    assert rows["events"][0]["event_name"] == "New"


def test_attributes_are_copied_into_metadata_and_null_bytes_are_stripped() -> None:
    events = [
        event(
            "1",
            "2026-12-21 14:38:00.397548",
            "identify_user",
            user_id="u1",
            attributes={"plan": "pro\x00", "name": "Maya"},
        ),
    ]
    _tap, rows, _messages, _exported = run_tap(events)
    assert rows["events"][0]["metadata"] == {"plan": "pro", "name": "Maya"}
    assert rows["users"][0]["metadata"]["plan"] == "pro"
    assert "\x00" not in json.dumps(rows["events"][0])


def test_overlap_window_can_emit_events_older_than_the_bookmark() -> None:
    state = {
        "bookmarks": {
            "events": {
                "replication_key": "inserted_at",
                "replication_key_value": "2026-12-21 14:48:18.429708",
            },
        },
    }
    events = [
        event("1", "2026-12-20 10:00:00", "page_view", user_id="u1"),
        event("2", "2026-12-21 14:48:18.429708", "session_end", user_id="u1"),
        event("3", "2026-12-22 09:00:00.000001", "track", user_id="u1"),
    ]
    tap, rows, _messages, exported = run_tap(events, state=state)
    assert exported.call_args.args[:2] == (date(2026, 1, 1), date(2026, 12, 29))
    assert [row["internal_event_id"] for row in rows["events"]] == ["1", "2", "3"]
    assert tap.state["bookmarks"]["events"]["replication_key_value"] == "2026-12-22 09:00:00.000001"


def test_empty_export_does_not_clear_an_existing_bookmark() -> None:
    state = {
        "bookmarks": {
            "events": {
                "replication_key": "inserted_at",
                "replication_key_value": "2026-12-21 14:48:18.429708",
            },
        },
    }
    tap, rows, _messages, _exported = run_tap([], state=state)
    assert "events" not in rows
    assert tap.state["bookmarks"]["events"]["replication_key_value"] == "2026-12-21 14:48:18.429708"


def test_unreadable_inserted_at_is_skipped_without_dropping_valid_events() -> None:
    _tap, rows, _messages, _exported = run_tap(
        [
            event("1", "not-a-timestamp"),
            event("2", "2026-12-21 14:38:00.397548", "page_view", user_id="u1"),
        ],
    )
    assert [row["internal_event_id"] for row in rows["events"]] == ["2"]


def test_export_with_only_unreadable_events_fails_closed() -> None:
    with pytest.raises(client.UserpilotError, match="readable inserted_at"):
        run_tap([event("1", "not-a-timestamp")])


def test_lookup_duplicates_and_blank_rows_are_ignored() -> None:
    lookups = {
        "segments": [
            {"id": 1, "name": "All users"},
            {"id": 1, "name": "Duplicate"},
            {"name": ""},
            {"title": "Named only"},
        ],
        "events_properties": [
            {"key": "plan", "event": {"display_name": "All events"}},
            {"event": {"display_name": "All events"}},
        ],
    }
    _tap, rows, _messages, _exported = run_tap([], lookups=lookups)
    assert [row["record_key"] for row in rows["segments"]] == ["1", "Named only"]
    assert rows["segments"][0]["name"] == "All users"
    assert [row["record_key"] for row in rows["events_properties"]] == ["All events::plan"]


def test_gzip_json_array_and_offset_timestamps_parse() -> None:
    rows = [{"internal_event_id": "1", "inserted_at": "2026-12-21T14:38:00.397548+00:00"}]
    blob = gzip.compress(json.dumps(rows).encode())
    assert client.parse_export_file(blob, "week.json.gz") == rows
    parsed = client.parse_time("2026-12-21T19:38:00.397548+05:00")
    assert parsed is not None
    assert client.stamp(parsed) == "2026-12-21 14:38:00.397548"


def test_corrupt_export_files_raise_userpilot_errors() -> None:
    with pytest.raises(client.UserpilotError, match="could not be decoded"):
        client.parse_export_file(b"\x1f\x8bnot-gzip", "bad.json.gz")
    with pytest.raises(client.UserpilotError, match="not valid JSON"):
        client.parse_export_file(b"{bad\nstill-bad", "bad.json")
    with pytest.raises(client.UserpilotError, match="unexpected shape"):
        client.parse_export_file(json.dumps(["nope"]).encode(), "bad.json")


def test_lookup_follows_three_pages_and_rejects_truncated_results() -> None:
    api = client.Client(CONFIG)
    pages = [
        {"data": [{"id": 1}], "metadata": {"cursor": {"after": "c1"}}},
        {"data": [{"id": 2}], "metadata": {"cursor": {"after": "c2"}}},
        {"data": [{"id": 3}], "metadata": {"cursor": {"after": None}}},
    ]
    with patch.object(api, "request_json", side_effect=pages):
        assert api.lookup("events_properties") == [{"id": 1}, {"id": 2}, {"id": 3}]
    truncated = {"data": [{"id": 1}], "metadata": {"total_count_cap_exceeded": True}}
    with (
        patch.object(api, "request_json", return_value=truncated),
        pytest.raises(client.UserpilotError, match="truncated"),
    ):
        api.lookup("segments")


def test_export_downloads_every_weekly_file() -> None:
    api = client.Client(CONFIG)

    def request(
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        retry: bool = True,
    ) -> Any:
        del body, retry
        if method == "POST":
            return {"job_id": "mine", "app_token": None, "status": "completed"}
        if path.endswith("/jobs"):
            return []
        return {
            "status": "completed",
            "app_token": None,
            "presigned_urls": [
                {"filename": "2026-12-14.json.gz", "url": "https://csvexports.userpilot.io/a"},
                {"filename": "2026-12-21.json.gz", "url": "https://csvexports.userpilot.io/b"},
            ],
        }

    files = {
        "https://csvexports.userpilot.io/a": json.dumps(
            [event("1", "2026-12-14 10:00:00")],
        ).encode(),
        "https://csvexports.userpilot.io/b": json.dumps(
            [event("2", "2026-12-21 10:00:00")],
        ).encode(),
    }
    with (
        patch.object(api, "request_json", side_effect=request),
        patch.object(api, "download", side_effect=lambda url, _filename: files[url]),
    ):
        rows = api.export_events(date(2026, 12, 14), date(2026, 12, 21))
    assert [row["internal_event_id"] for row in rows] == ["1", "2"]


def test_completed_export_with_no_files_returns_no_rows() -> None:
    api = client.Client(CONFIG)

    def request(
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        retry: bool = True,
    ) -> Any:
        del body, retry
        if method == "POST":
            return {"job_id": "mine", "status": "in_progress"}
        if path.endswith("/jobs"):
            return []
        return {"status": "completed", "presigned_urls": []}

    with patch.object(api, "request_json", side_effect=request):
        assert api.export_events(date(2026, 12, 28), date(2026, 12, 29)) == []


def test_unknown_job_status_fails_instead_of_hanging() -> None:
    api = client.Client(CONFIG)
    with (
        patch.object(api, "job", return_value={"status": "success"}),
        pytest.raises(client.UserpilotError, match="unexpected status"),
    ):
        api.wait("job", deadline=10**9)


def test_export_wait_times_out() -> None:
    api = client.Client(CONFIG)
    with (
        patch.object(api, "job", return_value={"status": "in_progress"}),
        patch.object(client.time, "monotonic", side_effect=[0, 10]),
        patch.object(client.time, "sleep"),
        pytest.raises(client.UserpilotError, match="did not finish"),
    ):
        api.wait("job", deadline=5)


def test_request_retries_rate_limits_then_succeeds() -> None:
    api = client.Client(CONFIG)
    limited = Mock()
    limited.status_code = 429
    limited.headers = {"Retry-After": "1"}
    limited.text = "slow down"
    limited.content = b""
    ok = Mock()
    ok.status_code = 200
    ok.headers = {}
    ok.text = '{"ok": true}'
    ok.content = b'{"ok": true}'
    ok.json.return_value = {"ok": True}
    with (
        patch.object(api.session, "request", side_effect=[limited, ok]) as request,
        patch.object(client.time, "sleep") as slept,
    ):
        assert api.request_json("GET", "/api/v1/analytics/exports/jobs") == {"ok": True}
    assert request.call_count == 2
    slept.assert_called()


def test_request_network_errors_are_retried_then_fail() -> None:
    api = client.Client(CONFIG)
    with (
        patch.object(api.session, "request", side_effect=requests.ConnectionError("boom")),
        patch.object(client.time, "sleep"),
        pytest.raises(client.UserpilotError, match="Could not reach Userpilot"),
    ):
        api.request_json("GET", "/api/v1/analytics/exports/jobs")


def test_download_rejects_redirects_to_private_hosts() -> None:
    api = client.Client(CONFIG)
    response = Mock()
    response.status_code = 200
    response.headers = {}
    response.url = "https://127.0.0.1/secret"
    response.content = b"{}"
    with (
        patch.object(api.download_session, "get", return_value=response),
        pytest.raises(client.UserpilotError, match="private"),
    ):
        api.download("https://csvexports.userpilot.io/file.json.gz", "file.json.gz")


def test_download_session_does_not_send_the_api_key() -> None:
    api = client.Client(CONFIG)
    assert "Authorization" in api.session.headers
    assert "Authorization" not in api.download_session.headers


def test_start_date_objects_and_iso_bookmarks_are_accepted() -> None:
    assert client.overlap_start(None, date(2026, 1, 1)) == date(2026, 1, 1)
    assert client.overlap_start("2026-12-21T14:48:18.429708Z", "2026-01-01") == date(2026, 12, 20)


def test_require_export_false_still_syncs_lookups() -> None:
    lookups = {"segments": [{"id": 1, "name": "All users"}]}
    _tap, rows, _messages, _exported = run_tap(
        client.ExportNotAvailable("does not support", 401),
        lookups=lookups,
        config={**CONFIG, "require_export": False},
    )
    assert rows["segments"][0]["name"] == "All users"
    assert "events" not in rows
    assert "users" not in rows
    assert "companies" not in rows


def test_integer_ids_are_stringified() -> None:
    assert streams._text(12) == "12"
    _tap, rows, _messages, _exported = run_tap(
        [],
        lookups={"user_properties": [{"id": 12, "key": "email", "display_name": "Email"}]},
    )
    assert rows["user_properties"][0]["id"] == "12"
    assert rows["user_properties"][0]["record_key"] == "12"


def test_discover_includes_rare_lookup_streams() -> None:
    names = [stream.name for stream in TapUserpilot(config=CONFIG).discover_streams()]
    for name in ("resource_center_modules", "checklists", "features_events"):
        assert name in names
