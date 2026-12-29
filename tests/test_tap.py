"""Offline checks for the Userpilot tap."""

from __future__ import annotations

import gzip
import json
from datetime import date
from typing import Any
from unittest.mock import Mock, patch

import pytest

from tap_userpilot import client, streams
from tap_userpilot.auth import credentials
from tap_userpilot.tap import TapUserpilot

CONFIG = {
    "api_key": "key",
    "environment": "production",
    "start_date": "2026-01-01",
    "require_export": True,
}


def event(
    event_id: str,
    inserted_at: str,
    event_type: str = "page_view",
    **extra: Any,
) -> dict[str, Any]:
    return {
        "internal_event_id": event_id,
        "inserted_at": inserted_at,
        "event_type": event_type,
        **extra,
    }


def run_tap(
    events: list[dict[str, Any]] | Exception,
    state: dict[str, Any] | None = None,
    lookups: dict[str, list[dict[str, Any]]] | None = None,
    config: dict[str, Any] | None = None,
    selected: set[str] | None = None,
) -> tuple[TapUserpilot, dict[str, list[dict[str, Any]]], list[Any], Mock]:
    tap_config = config or CONFIG
    catalog = None
    if selected is not None:
        discovered = TapUserpilot(config=tap_config, state=state).catalog_dict
        for stream in discovered["streams"]:
            stream_selected = stream["tap_stream_id"] in selected
            stream["metadata"] = [{"breadcrumb": [], "metadata": {"selected": stream_selected}}]
        catalog = discovered
    tap = TapUserpilot(config=tap_config, state=state, catalog=catalog)
    messages: list[Any] = []
    tap.write_message = messages.append
    export = (
        patch.object(client.Client, "export_events", side_effect=events)
        if isinstance(events, Exception)
        else patch.object(client.Client, "export_events", return_value=list(events))
    )
    with (
        patch.object(client, "utc_today", return_value=date(2026, 12, 29)),
        export as exported,
        patch.object(
            client.Client,
            "lookup",
            side_effect=lambda path: (lookups or {}).get(path, []),
        ),
    ):
        tap.sync_all()
    rows: dict[str, list[dict[str, Any]]] = {}
    for message in messages:
        if getattr(message, "type", None) in {"RECORD", "record"}:
            rows.setdefault(message.stream, []).append(message.record)
    return tap, rows, messages, exported


def test_overlap_rereads_the_day_before_the_bookmark() -> None:
    assert client.overlap_start("2026-12-21 14:48:18.429708", "2026-01-01") == date(2026, 12, 20)
    assert client.overlap_start(None, "2026-01-01") == date(2026, 1, 1)
    assert client.overlap_start("2026-01-01 10:00:00", "2026-01-01") == date(2026, 1, 1)


def test_credentials_follow_the_environment() -> None:
    config = {
        "environment": "staging",
        "api_key": "prod",
        "api_key_production": "prod",
        "api_key_staging": "stage",
        "app_token_staging": "NX-s",
    }
    assert credentials(config) == ("staging", "stage", "NX-s")
    assert credentials({"api_key": "only"}) == ("production", "only", None)
    with pytest.raises(ValueError, match="No Userpilot API key"):
        credentials({})
    with pytest.raises(ValueError, match="No Userpilot API key"):
        credentials({"api_key": "prod-only", "environment": "staging"})
    with pytest.raises(ValueError, match="environment"):
        credentials({"api_key": "key", "environment": "dev"})


def test_export_files_parse_in_every_json_shape() -> None:
    rows = [{"a": 1}, {"b": "x\u2028y"}]
    lines = "\n".join(json.dumps(row, ensure_ascii=False) for row in rows).encode()
    assert client.parse_export_file(gzip.compress(lines), "f.json.gz") == rows
    assert client.parse_export_file(json.dumps(rows).encode(), "f.json") == rows
    assert client.parse_export_file(json.dumps({"data": rows}).encode(), "f.json") == rows
    assert client.parse_export_file(json.dumps(rows[0]).encode(), "f.json") == rows[:1]
    assert client.parse_export_file(b"", "f.json") == []


def test_lookup_follows_cursors_and_rejects_loops() -> None:
    api = client.Client(CONFIG)
    pages = [
        {"data": [{"id": 1}], "metadata": {"cursor": {"after": "c1"}}},
        {"data": [{"id": 2}], "metadata": {"cursor": {"after": None}}},
    ]
    with patch.object(api, "request_json", side_effect=pages) as request:
        assert api.lookup("segments") == [{"id": 1}, {"id": 2}]
    assert request.call_args.args[1].endswith("segments?after_cursor=c1")
    loop = {"data": [], "metadata": {"cursor": {"after": "same"}}}
    with patch.object(api, "request_json", return_value=loop), pytest.raises(client.UserpilotError):
        api.lookup("segments")


def test_export_waits_for_another_job_and_uses_its_own() -> None:
    api = client.Client(CONFIG)
    calls: list[tuple[str, str]] = []
    statuses = {"other": iter(["running", "completed"]), "mine": iter(["queued", "completed"])}
    listed = iter([[{"job_id": "other", "status": "running"}]])

    def request(
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        retry: bool = True,
    ) -> Any:
        del retry
        calls.append((method, path))
        if method == "POST":
            assert body == {
                "from": "2026-12-20",
                "to": "2026-12-29",
                "format": "json",
                "exclusions": False,
            }
            return {"job_id": "mine", "app_token": "NX-1"}
        if path.endswith("/jobs"):
            return next(listed, [])
        job_id = path.rsplit("/", 1)[1]
        return {
            "status": next(statuses[job_id]),
            "presigned_urls": [
                {
                    "filename": f"{job_id}.json",
                    "url": f"https://csvexports.userpilot.io/{job_id}",
                },
            ],
        }

    with (
        patch.object(api, "request_json", side_effect=request),
        patch.object(client.time, "sleep"),
        patch.object(
            api,
            "download",
            side_effect=lambda url, _filename: json.dumps([{"f": url}]).encode(),
        ),
    ):
        rows = api.export_events(date(2026, 12, 20), date(2026, 12, 29), "NX-1")
    assert rows == [{"f": "https://csvexports.userpilot.io/mine"}]
    assert calls.index(("POST", client.EXPORTS_PATH)) > calls.index(
        ("GET", f"{client.EXPORTS_PATH}/jobs/other"),
    )


def test_export_retries_a_conflict_and_fails_on_a_failed_job() -> None:
    api = client.Client(CONFIG)
    posts = iter([client.UserpilotError("busy", 409), {"job_id": "j"}])

    def request(
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        retry: bool = True,
    ) -> Any:
        del body, retry
        if method == "POST":
            result = next(posts)
            if isinstance(result, Exception):
                raise result
            return result
        return [] if path.endswith("/jobs") else {"status": "failed"}

    with (
        patch.object(api, "request_json", side_effect=request),
        patch.object(client.time, "sleep"),
        pytest.raises(client.UserpilotError, match="failed"),
    ):
        api.export_events(date(2026, 12, 20), date(2026, 12, 29))


def test_events_users_and_companies_come_from_one_export() -> None:
    events = [
        event("2", "2026-12-21 14:00:01", "identify_user", user_id="u1", company_id="c2"),
        event("1", "2026-12-21 14:00:00.5", "identify_user", user_id="u1", company_id="c1"),
        event("3", "2026-12-21 14:00:02", "identify_company", user_id="", company_id="c2"),
        event("3", "2026-12-21 14:00:02", "identify_company", user_id="", company_id="c2"),
    ]
    tap, rows, _messages, exported = run_tap(events)
    assert exported.call_count == 1
    assert [row["internal_event_id"] for row in rows["events"]] == ["1", "2", "3"]
    assert rows["events"][2]["user_id"] is None
    assert [(row["user_id"], row["company_id"]) for row in rows["users"]] == [("u1", "c2")]
    assert [row["company_id"] for row in rows["companies"]] == ["c2"]
    assert tap.state["bookmarks"]["events"]["replication_key_value"] == "2026-12-21 14:00:02.000000"


def test_next_run_uses_the_events_bookmark_and_never_moves_back() -> None:
    state = {
        "bookmarks": {
            "events": {
                "replication_key": "inserted_at",
                "replication_key_value": "2026-12-21 14:48:18.429708",
            },
        },
    }
    tap, rows, _messages, exported = run_tap(
        [event("1", "2026-12-20 10:00:00")],
        state=state,
        selected={"events"},
    )
    assert exported.call_args.args[:2] == (date(2026, 12, 20), date(2026, 12, 29))
    assert tap.state["bookmarks"]["events"]["replication_key_value"] == "2026-12-21 14:48:18.429708"
    assert [row["internal_event_id"] for row in rows["events"]] == ["1"]


def test_missing_export_access_fails_only_when_required() -> None:
    with pytest.raises(client.ExportNotAvailable):
        run_tap(client.ExportNotAvailable("does not support", 401))
    _tap, rows, _messages, _exported = run_tap(
        client.ExportNotAvailable("does not support", 401),
        config={**CONFIG, "require_export": False},
    )
    assert "events" not in rows


def test_null_bytes_are_removed_from_keys_and_values() -> None:
    assert streams._clean({"a\x00": ["b\x00", 1]}) == {"a": ["b", 1]}


def test_lookups_are_snapshots() -> None:
    lookups = {
        "events_properties": [
            {"id": "5", "key": "k", "event": {"id": None, "display_name": "All events"}},
        ],
        "segments": [{"id": 1, "name": "All users"}, {"name": ""}],
    }
    _tap, rows, messages, _exported = run_tap([], lookups=lookups)
    assert rows["events_properties"][0]["record_key"] == "All events:5:k"
    assert [row["id"] for row in rows["segments"]] == ["1"]
    kinds = [
        str(getattr(message.type, "value", message.type))
        for message in messages
        if getattr(message, "stream", None) == "segments"
    ]
    assert kinds[-1] == "ACTIVATE_VERSION"


def test_rejects_non_https_or_non_userpilot_export_base() -> None:
    with pytest.raises(client.UserpilotError, match="export_base"):
        client.normalize_export_base("http://appex.userpilot.io")
    with pytest.raises(client.UserpilotError, match="export_base"):
        client.normalize_export_base("https://evil.example")
    with pytest.raises(client.UserpilotError, match="HTTPS"):
        client.validate_download_url("http://csvexports.userpilot.io/export.json")
    with pytest.raises(client.UserpilotError, match="private"):
        client.validate_download_url("https://127.0.0.1/export.json")
    with pytest.raises(client.UserpilotError, match="private"):
        client.validate_download_url("https://localhost/export.json")
    assert (
        client.normalize_export_base("https://appex.userpilot.io/") == "https://appex.userpilot.io"
    )
    assert client.validate_download_url(
        "https://csvexports.userpilot.io/bucket/file.json.gz",
    ).startswith("https://")


def test_app_token_mismatch_fails_the_export() -> None:
    api = client.Client({**CONFIG, "app_token_production": "NX-1"})

    def request(
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        retry: bool = True,
    ) -> Any:
        del body, retry
        if method == "POST":
            return {"job_id": "mine", "app_token": "NX-other"}
        if path.endswith("/jobs"):
            return []
        return {"status": "completed", "presigned_urls": []}

    with (
        patch.object(api, "request_json", side_effect=request),
        pytest.raises(client.UserpilotError, match="different app token"),
    ):
        api.export_events(date(2026, 12, 20), date(2026, 12, 29))
