"""Userpilot Singer streams.

Lookup streams read catalog metadata that the current API key can access.
Export streams read raw users, companies, and events when the bulk export
addon is enabled. Missing export access leaves those streams empty.
"""

from __future__ import annotations

import sys
from collections.abc import Iterable
from datetime import date, datetime, timezone
from typing import TYPE_CHECKING, Any

from singer_sdk import Stream
from singer_sdk import typing as th

from tap_userpilot import client

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

if TYPE_CHECKING:
    from singer_sdk.helpers.types import Context

EARLIEST = datetime.min.replace(tzinfo=timezone.utc)

LOOKUP_STREAMS = (
    "user_properties",
    "company_properties",
    "segments",
    "features_events",
    "events_properties",
    "flows",
    "banners",
    "embeds",
    "spotlights",
    "surveys",
    "resource_center_modules",
    "checklists",
)
LOOKUP_FIELDS = ("id", "key", "name", "title", "display_name", "data_type", "type", "status")
EVENT_FIELDS = ("app_token", "event_type", "event_name", "user_id", "company_id", "source")


def _object_schema(*properties: th.Property) -> dict[str, Any]:
    return th.PropertiesList(th.Property("environment", th.StringType), *properties).to_dict()


def _object() -> th.ObjectType:
    return th.ObjectType(additional_properties=True)


LOOKUP_SCHEMA = _object_schema(
    th.Property("record_key", th.StringType, required=True),
    *(th.Property(name, th.StringType) for name in LOOKUP_FIELDS),
    th.Property("payload", _object()),
)

EVENT_SCHEMA = _object_schema(
    th.Property("internal_event_id", th.StringType, required=True),
    *(th.Property(name, th.StringType) for name in EVENT_FIELDS),
    th.Property("inserted_at", th.DateTimeType),
    th.Property("metadata", _object()),
    th.Property("payload", _object()),
)

USER_SCHEMA = _object_schema(
    th.Property("user_id", th.StringType, required=True),
    th.Property("company_id", th.StringType),
    th.Property("inserted_at", th.DateTimeType),
    th.Property("metadata", _object()),
    th.Property("payload", _object()),
)

COMPANY_SCHEMA = _object_schema(
    th.Property("company_id", th.StringType, required=True),
    th.Property("inserted_at", th.DateTimeType),
    th.Property("metadata", _object()),
    th.Property("payload", _object()),
)


def _clean(value: Any) -> Any:
    """Remove null bytes that Postgres jsonb cannot store."""
    if isinstance(value, str):
        return value.replace("\x00", "")
    if isinstance(value, dict):
        return {_clean(key): _clean(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_clean(item) for item in value]
    return value


def _text(value: object) -> str | None:
    if value is None or value == "" or isinstance(value, (dict, list)):
        return None
    return str(value)


def _metadata(record: dict[str, Any]) -> dict[str, Any]:
    metadata = record.get("metadata")
    if isinstance(metadata, dict) and metadata:
        return metadata
    attributes = record.get("attributes")
    if isinstance(attributes, dict):
        return attributes
    return metadata if isinstance(metadata, dict) else {}


def _lookup_key(stream_name: str, record: dict[str, Any]) -> str | None:
    record_id = _text(record.get("id"))
    if stream_name == "events_properties":
        event = record.get("event") if isinstance(record.get("event"), dict) else {}
        event_name = _text(event.get("display_name")) or _text(event.get("id")) or "all"
        key = _text(record.get("key"))
        if not record_id and not key:
            return None
        return f"{event_name}:{record_id or ''}:{key or ''}"
    return (
        record_id
        or _text(record.get("key"))
        or _text(record.get("name"))
        or _text(record.get("title"))
    )


def _lookup_row(
    stream_name: str,
    record: dict[str, Any],
    environment: str,
) -> dict[str, Any] | None:
    cleaned = _clean(record)
    if not isinstance(cleaned, dict):
        return None
    record_key = _lookup_key(stream_name, cleaned)
    if not record_key:
        return None
    return {
        "environment": environment,
        "record_key": record_key,
        **{name: _text(cleaned.get(name)) for name in LOOKUP_FIELDS},
        "payload": cleaned,
    }


def _event_id(record: dict[str, Any]) -> str:
    value = record.get("internal_event_id")
    if value is not None and value != "":
        return str(value)
    parts = [
        record.get("app_token") or "",
        record.get("event_type") or "",
        record.get("event_name") or "",
        record.get("user_id") or "",
        record.get("company_id") or "",
        record.get("inserted_at") or "",
    ]
    return "|".join(str(part) for part in parts)


def _event_sort_id(record: dict[str, Any]) -> tuple[int, int, str]:
    event_id = _event_id(record)
    if event_id.isdigit():
        return (0, int(event_id), event_id)
    return (1, 0, event_id)


def _order(record: dict[str, Any]) -> tuple[datetime, tuple[int, int, str]]:
    return client.parse_time(record.get("inserted_at")) or EARLIEST, _event_sort_id(record)


class UserpilotStream(Stream):
    """Shared config access for every Userpilot stream."""

    @property
    def client(self) -> client.Client:
        """Return the tap's shared Userpilot client."""
        return self._tap.client

    @property
    def environment(self) -> str:
        """Return the selected Userpilot environment."""
        return self._tap.environment


class LookupStream(UserpilotStream):
    """One complete Userpilot lookup. Missing rows are marked with a new version."""

    primary_keys = ("record_key",)
    schema = LOOKUP_SCHEMA

    @override
    def sync(self, context: Context | None = None) -> None:
        """Emit a full lookup snapshot and activate a new stream version."""
        self._stream_version = self._initialized_at
        super().sync(context)
        if self.selected:
            self._write_activate_version_message(self._stream_version)

    @override
    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        """Yield one row per lookup record."""
        rows: dict[str, dict[str, Any]] = {}
        try:
            records = self.client.lookup(self.name)
        except client.UserpilotError as exc:
            if exc.status in {403, 404}:
                self.logger.warning(
                    "Skipping Userpilot lookup %s because the API returned %s.",
                    self.name,
                    exc.status,
                )
                return
            raise
        for record in records:
            row = _lookup_row(self.name, record, self.environment)
            if row is not None:
                rows.setdefault(row["record_key"], row)
        yield from rows.values()


class ExportStream(UserpilotStream):
    """Shared export download used by events, users, and companies."""

    def rows(self) -> list[dict[str, Any]]:
        """Return cached export rows, downloading them once per tap run."""
        cache = self._tap.cache
        if "events" not in cache:
            cache["events"] = self._download()
        return cache["events"]

    def _bookmark(self) -> str | None:
        events_state = (self.tap_state.get("bookmarks") or {}).get("events") or {}
        value = events_state.get("replication_key_value")
        return None if value is None else str(value)

    def _lookback(self) -> int:
        return client.lookback_days(self.config.get("lookback_days", 1))

    def _event_start(self) -> date:
        return client.overlap_start(
            self._bookmark(),
            self.config["start_date"],
            self._lookback(),
        )

    def _needs_entity_snapshot(self) -> bool:
        return any(
            stream.selected and stream.name in {"users", "companies"}
            for stream in self._tap.streams.values()
        )

    def _download(self) -> list[dict[str, Any]]:
        bookmark = self._bookmark()
        event_start = self._event_start()
        start_date = client.overlap_start(None, self.config["start_date"])
        start = start_date if self._needs_entity_snapshot() else event_start
        end = max(start, client.utc_today())
        try:
            rows = self.client.export_events(start, end, self._tap.app_token)
        except client.ExportNotAvailable:
            if self.config.get("require_export"):
                raise
            self.logger.warning(
                "Userpilot bulk export is not available on this plan. "
                "Lookup streams still sync. Users, companies, and events stay empty.",
            )
            rows = []
        events: dict[str, dict[str, Any]] = {}
        skipped = 0
        for row in rows:
            payload = _clean(row)
            if not isinstance(payload, dict):
                skipped += 1
                self.logger.warning("Skipping a Userpilot export row that is not an object.")
                continue
            if client.parse_time(payload.get("inserted_at")) is None:
                skipped += 1
                self.logger.warning(
                    "Skipping Userpilot event %s because inserted_at is unreadable.",
                    _event_id(payload),
                )
                continue
            event_id = _event_id(payload)
            current = events.get(event_id)
            if current is None or _order(payload) >= _order(current):
                events[event_id] = payload
        if skipped and not events:
            msg = "Userpilot export contained no events with a readable inserted_at."
            raise client.UserpilotError(msg)
        ordered = sorted(events.values(), key=_order)
        moments = [moment for moment in (client.parse_time(bookmark),) if moment is not None]
        emitted = [payload for payload in ordered if (_order(payload)[0].date() >= event_start)]
        if emitted:
            moments.append(_order(emitted[-1])[0])
        elif ordered:
            moments.append(_order(ordered[-1])[0])
        self._tap.cache["bookmark"] = client.stamp(max(moments)) if moments else None
        self._tap.cache["event_start"] = event_start
        return ordered

    def latest(self, event_type: str, key: str) -> list[dict[str, Any]]:
        """Return the latest identify event for each entity id."""
        latest: dict[str, dict[str, Any]] = {}
        for payload in self.rows():
            identity = _text(payload.get(key))
            if payload.get("event_type") == event_type and identity:
                latest[identity] = payload
        return [latest[identity] for identity in sorted(latest)]


class EventsStream(ExportStream):
    """Incremental Userpilot events from the bulk export API."""

    name = "events"
    primary_keys = ("internal_event_id",)
    replication_key = "inserted_at"
    schema = EVENT_SCHEMA

    @override
    @property
    def is_sorted(self) -> bool:
        """Events are emitted in inserted_at order."""
        return True

    @override
    def get_replication_key_signpost(self, context: Context | None) -> Any:
        """Return the export bookmark so the SDK does not advance past it."""
        self.rows()
        return self._tap.cache.get("bookmark")

    @override
    def _increment_stream_state(
        self,
        latest_record: dict[str, Any],
        *,
        context: Context | None = None,
    ) -> None:
        """Keep the events bookmark at the latest exported timestamp."""
        bookmark = self._tap.cache.get("bookmark")
        if bookmark:
            super()._increment_stream_state({"inserted_at": bookmark}, context=context)

    @override
    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        """Yield cleaned export events in timestamp order."""
        event_start = self._tap.cache.get("event_start") or self._event_start()
        for payload in self.rows():
            if _order(payload)[0].date() < event_start:
                continue
            yield {
                "environment": self.environment,
                "internal_event_id": _event_id(payload),
                **{name: _text(payload.get(name)) for name in EVENT_FIELDS},
                "inserted_at": client.stamp(_order(payload)[0]),
                "metadata": _metadata(payload),
                "payload": payload,
            }


class UsersStream(ExportStream):
    """Latest identify_user record for each Userpilot user."""

    name = "users"
    primary_keys = ("user_id",)
    schema = USER_SCHEMA

    @override
    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        """Yield the latest user identify record for each user id."""
        for payload in self.latest("identify_user", "user_id"):
            yield {
                "environment": self.environment,
                "user_id": _text(payload.get("user_id")),
                "company_id": _text(payload.get("company_id")),
                "inserted_at": client.stamp(_order(payload)[0]),
                "metadata": _metadata(payload),
                "payload": payload,
            }


class CompaniesStream(ExportStream):
    """Latest identify_company record for each Userpilot company."""

    name = "companies"
    primary_keys = ("company_id",)
    schema = COMPANY_SCHEMA

    @override
    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        """Yield the latest company identify record for each company id."""
        for payload in self.latest("identify_company", "company_id"):
            yield {
                "environment": self.environment,
                "company_id": _text(payload.get("company_id")),
                "inserted_at": client.stamp(_order(payload)[0]),
                "metadata": _metadata(payload),
                "payload": payload,
            }


def all_stream_classes() -> list[type[Stream]]:
    """Return every Userpilot stream class in discovery order."""
    lookups = [
        type(f"{name.title().replace('_', '')}Stream", (LookupStream,), {"name": name})
        for name in LOOKUP_STREAMS
    ]
    return [*lookups, EventsStream, UsersStream, CompaniesStream]
