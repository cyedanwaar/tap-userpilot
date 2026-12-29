"""HTTP client for the Userpilot Export and Lookup APIs."""

from __future__ import annotations

import gzip
import ipaddress
import json
import socket
import time
from datetime import date, datetime, timedelta, timezone
from io import BytesIO
from typing import Any
from urllib.parse import quote, urlencode, urlparse

import requests

from tap_userpilot.auth import UserpilotAuthenticator, credentials

USER_AGENT = "tap-userpilot/0.1.0"
EXPORT_BASE = "https://appex.userpilot.io"
EXPORTS_PATH = "/api/v1/analytics/exports"
POLL_SECONDS = 5
POLL_TIMEOUT_SECONDS = 1200
MAX_RETRIES = 5
EXPORT_WINDOW_DAYS = 31
DEFAULT_TIMEOUT_SECONDS = 60
FINISHED = {"completed", "failed", "error", "cancelled", "canceled"}
RUNNING = {"pending", "queued", "running", "in_progress", "processing", "started", "created"}
RETRY_STATUSES = {408, 429, 500, 502, 503, 504}


class UserpilotError(RuntimeError):
    """A Userpilot request failed."""

    def __init__(self, message: str, status: int | None = None) -> None:
        """Store the HTTP status alongside the error message."""
        super().__init__(message)
        self.status = status


class ExportNotAvailable(UserpilotError):
    """The current Userpilot plan does not include bulk export."""


def normalize_export_base(value: str | None) -> str:
    """Return a validated HTTPS Userpilot export base URL.

    Args:
        value: Configured export base, or ``None`` for the default.

    Returns:
        The normalized export base URL.

    Raises:
        UserpilotError: If the URL is not HTTPS on a Userpilot host.
    """
    raw = (value or EXPORT_BASE).strip().rstrip("/")
    parsed = urlparse(raw)
    host = (parsed.hostname or "").lower()
    if (
        parsed.scheme != "https"
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
        or parsed.path not in {"", "/"}
        or not host.endswith(".userpilot.io")
    ):
        msg = "export_base must be an HTTPS Userpilot URL such as https://appex.userpilot.io."
        raise UserpilotError(msg)
    return f"https://{host}"


def _is_blocked_ip(value: str) -> bool:
    try:
        address = ipaddress.ip_address(value)
    except ValueError:
        return False
    return bool(
        address.is_private
        or address.is_loopback
        or address.is_link_local
        or address.is_reserved
        or address.is_multicast
        or address.is_unspecified
    )


def _reject_private_host(host: str) -> None:
    lowered = host.lower().rstrip(".")
    if lowered in {"localhost", "localhost.localdomain"} or lowered.endswith(".localhost"):
        msg = "Userpilot export download URLs must not target private hosts."
        raise UserpilotError(msg)
    if _is_blocked_ip(lowered):
        msg = "Userpilot export download URLs must not target private hosts."
        raise UserpilotError(msg)
    if lowered.endswith(".userpilot.io"):
        return
    try:
        resolved = {item[4][0] for item in socket.getaddrinfo(lowered, None)}
    except socket.gaierror as exc:
        msg = f"Could not resolve Userpilot export download host {lowered}."
        raise UserpilotError(msg) from exc
    if any(_is_blocked_ip(address) for address in resolved):
        msg = "Userpilot export download URLs must not target private hosts."
        raise UserpilotError(msg)


def validate_download_url(url: str) -> str:
    """Reject export download URLs that are not safe HTTPS targets.

    Args:
        url: Presigned download URL from Userpilot.

    Returns:
        The original URL when it is safe to request.

    Raises:
        UserpilotError: If the URL is missing, not HTTPS, or points at a private host.
    """
    parsed = urlparse(url)
    host = parsed.hostname or ""
    if parsed.scheme != "https" or not host or parsed.username or parsed.password:
        msg = "Userpilot export download URLs must use HTTPS."
        raise UserpilotError(msg)
    _reject_private_host(host)
    return url


def _job_app_token(payload: dict[str, Any]) -> str | None:
    token = payload.get("app_token") or payload.get("environment_app_token")
    return None if token in {None, ""} else str(token)


def _timeout_seconds(value: object) -> int:
    if value in {None, ""}:
        return DEFAULT_TIMEOUT_SECONDS
    try:
        timeout = int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError) as exc:
        msg = "request_timeout must be an integer number of seconds."
        raise UserpilotError(msg) from exc
    if timeout <= 0:
        msg = "request_timeout must be greater than 0."
        raise UserpilotError(msg)
    return timeout


def _retry_delay(response: requests.Response | None, attempt: int) -> float:
    raw = response.headers.get("Retry-After") if response is not None else None
    try:
        base = max(1.0, float(raw)) if raw else 2.0
    except ValueError:
        base = 2.0
    return min(120.0, base * (2**attempt))


def parse_export_file(blob: bytes, filename: str) -> list[dict[str, Any]]:
    """Parse a Userpilot export file in JSON, NDJSON, or gzip form.

    Args:
        blob: Raw file bytes.
        filename: File name used in error messages.

    Returns:
        A list of export records.

    Raises:
        UserpilotError: If the file shape is not a list of objects.
    """
    try:
        if blob[:2] == b"\x1f\x8b":
            blob = gzip.GzipFile(fileobj=BytesIO(blob)).read()
        text = blob.decode("utf-8-sig").strip()
    except (OSError, EOFError, UnicodeDecodeError, gzip.BadGzipFile) as exc:
        msg = f"Userpilot export file {filename} could not be decoded."
        raise UserpilotError(msg) from exc
    if not text:
        return []
    try:
        payload: Any = json.loads(text)
    except json.JSONDecodeError:
        try:
            payload = [json.loads(line) for line in text.split("\n") if line.strip()]
        except json.JSONDecodeError as exc:
            msg = f"Userpilot export file {filename} is not valid JSON or NDJSON."
            raise UserpilotError(msg) from exc
    if isinstance(payload, dict):
        for key in ("data", "events", "records"):
            if isinstance(payload.get(key), list):
                payload = payload[key]
                break
        else:
            payload = [payload]
    if not isinstance(payload, list) or not all(isinstance(row, dict) for row in payload):
        msg = f"Userpilot export file {filename} has an unexpected shape."
        raise UserpilotError(msg)
    return payload


def _job_id(payload: Any) -> str:
    job_id = (payload.get("job_id") or payload.get("id")) if isinstance(payload, dict) else None
    if not job_id:
        msg = "Userpilot returned an export job without a job id."
        raise UserpilotError(msg)
    return str(job_id)


def _status(job: dict[str, Any]) -> str:
    return str(job.get("status") or "").strip().lower()


class Client:
    """Authenticated Userpilot Export and Lookup client."""

    def __init__(self, config: dict[str, Any]) -> None:
        """Create a client from tap config.

        Args:
            config: Tap configuration mapping.
        """
        self.environment, self.api_key, self.app_token = credentials(config)
        self.base = normalize_export_base(config.get("export_base"))
        self.timeout = _timeout_seconds(config.get("request_timeout"))
        self.session = requests.Session()
        self.download_session = requests.Session()
        self.authenticator = UserpilotAuthenticator.from_config(config)
        self.session.headers.update(
            {
                "Accept": "application/json",
                "User-Agent": USER_AGENT,
                **self.authenticator.auth_headers,
            },
        )
        self.download_session.headers.update({"User-Agent": USER_AGENT, "Accept": "*/*"})

    def request_json(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        retry: bool = True,
    ) -> Any:
        """Send an authenticated JSON request to the export API.

        Args:
            method: HTTP method.
            path: Path beginning with ``/``.
            body: Optional JSON body.
            retry: Whether to retry transient failures.

        Returns:
            Parsed JSON, or ``None`` for an empty response.

        Raises:
            ExportNotAvailable: If the plan does not include bulk export.
            UserpilotError: If the request fails.
        """
        attempts = MAX_RETRIES if retry else 1
        url = f"{self.base}{path}"
        last_error: Exception | None = None
        for attempt in range(attempts):
            last = attempt == attempts - 1
            try:
                request_kwargs: dict[str, Any] = {"timeout": self.timeout}
                if body is not None:
                    request_kwargs["json"] = body
                    request_kwargs["headers"] = {"Content-Type": "application/json"}
                response = self.session.request(method, url, **request_kwargs)
            except requests.RequestException as exc:
                last_error = exc
                if not last:
                    time.sleep(_retry_delay(None, attempt))
                    continue
                msg = f"Could not reach Userpilot for {path}."
                raise UserpilotError(msg) from exc

            parsed, retry_response = self._parse_api_response(response, path, last=last)
            if retry_response:
                time.sleep(_retry_delay(response, attempt))
                continue
            return parsed

        msg = f"Userpilot request failed for {path}."
        raise UserpilotError(msg) from last_error

    def _parse_api_response(
        self,
        response: requests.Response,
        path: str,
        *,
        last: bool,
    ) -> tuple[Any, bool]:
        """Parse one API response, returning whether the caller should retry."""
        if response.status_code == 401 and "does not support" in response.text:
            raise ExportNotAvailable(response.text[:500], response.status_code)
        if response.status_code in RETRY_STATUSES and not last:
            return None, True
        if response.status_code >= 400:
            detail = response.text[:500]
            msg = f"Userpilot returned {response.status_code} for {path}: {detail}"
            raise UserpilotError(msg, response.status_code)
        if not response.content:
            return None, False
        try:
            return response.json(), False
        except ValueError as exc:
            if not last:
                return None, True
            msg = f"Userpilot returned invalid JSON for {path}."
            raise UserpilotError(msg) from exc

    def lookup(self, path: str) -> list[dict[str, Any]]:
        """Read one lookup endpoint, following cursor pagination when present.

        Args:
            path: Lookup name such as ``segments``.

        Returns:
            Lookup records.

        Raises:
            UserpilotError: If the response shape is invalid or a cursor repeats.
        """
        rows: list[dict[str, Any]] = []
        cursor = None
        seen: set[str] = set()
        while True:
            url = f"{EXPORTS_PATH}/lookups/{path}"
            if cursor:
                url += "?" + urlencode({"after_cursor": cursor})
            payload = self.request_json("GET", url)
            if isinstance(payload, list):
                rows.extend(item for item in payload if isinstance(item, dict))
                return rows
            if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
                msg = f"Userpilot lookup {path} returned an unexpected response."
                raise UserpilotError(msg)
            rows.extend(item for item in payload["data"] if isinstance(item, dict))
            metadata = payload.get("metadata") or {}
            if metadata.get("total_count_cap_exceeded"):
                msg = f"Userpilot lookup {path} was truncated by Userpilot."
                raise UserpilotError(msg)
            cursor = (metadata.get("cursor") or {}).get("after")
            if not cursor:
                return rows
            cursor = str(cursor)
            if cursor in seen:
                msg = f"Userpilot lookup {path} repeated a page cursor."
                raise UserpilotError(msg)
            seen.add(cursor)

    def jobs(self) -> list[dict[str, Any]]:
        """List export jobs for the current API token.

        Returns:
            Export job objects.
        """
        payload = self.request_json("GET", f"{EXPORTS_PATH}/jobs")
        if isinstance(payload, dict):
            payload = payload.get("data")
        if not isinstance(payload, list):
            msg = "Userpilot export jobs returned an unexpected response."
            raise UserpilotError(msg)
        return [job for job in payload if isinstance(job, dict)]

    def job(self, job_id: str) -> dict[str, Any]:
        """Fetch one export job by id.

        Args:
            job_id: Userpilot export job identifier.

        Returns:
            The job status payload.
        """
        payload = self.request_json("GET", f"{EXPORTS_PATH}/jobs/{quote(job_id, safe=':')}")
        if not isinstance(payload, dict):
            msg = "Userpilot export job status was not an object."
            raise UserpilotError(msg)
        return payload

    def wait(self, job_id: str, deadline: float) -> dict[str, Any]:
        """Poll an export job until it finishes or the deadline passes.

        Args:
            job_id: Userpilot export job identifier.
            deadline: ``time.monotonic()`` deadline.

        Returns:
            The finished job payload.
        """
        while True:
            job = self.job(job_id)
            status = _status(job)
            if status in FINISHED:
                return job
            if status and status not in RUNNING:
                msg = f"Userpilot export job {job_id} returned unexpected status {status}."
                raise UserpilotError(msg)
            if time.monotonic() >= deadline:
                msg = f"Userpilot export job {job_id} did not finish in time."
                raise UserpilotError(msg)
            time.sleep(POLL_SECONDS)

    def _wait_for_idle(self, deadline: float) -> None:
        for job in self.jobs():
            if _status(job) in RUNNING:
                self.wait(_job_id(job), deadline)

    def create_job(self, start: date, end: date, deadline: float) -> dict[str, Any]:
        """Create an export job, waiting if another job is already running.

        Args:
            start: Inclusive start date.
            end: Inclusive end date.
            deadline: ``time.monotonic()`` deadline.

        Returns:
            The created job payload.
        """
        body = {
            "from": start.isoformat(),
            "to": end.isoformat(),
            "format": "json",
            "exclusions": False,
        }
        for attempt in range(MAX_RETRIES):
            self._wait_for_idle(deadline)
            try:
                created = self.request_json("POST", EXPORTS_PATH, body, retry=False)
            except ExportNotAvailable:
                raise
            except UserpilotError as exc:
                retryable = exc.status is None or exc.status in {409, *RETRY_STATUSES}
                if not retryable or attempt == MAX_RETRIES - 1 or time.monotonic() >= deadline:
                    raise
                time.sleep(_retry_delay(None, attempt))
                continue
            _job_id(created)
            if not isinstance(created, dict):
                msg = "Userpilot returned an export job that was not an object."
                raise UserpilotError(msg)
            return created
        msg = "Could not create a Userpilot export job."
        raise UserpilotError(msg)

    def download(self, url: str, filename: str) -> bytes:
        """Download one export file over HTTPS.

        Args:
            url: Presigned download URL.
            filename: File name used in error messages.

        Returns:
            Raw file bytes.
        """
        safe_url = validate_download_url(url)
        attempts = MAX_RETRIES
        for attempt in range(attempts):
            last = attempt == attempts - 1
            try:
                response = self.download_session.get(
                    safe_url,
                    timeout=max(300, self.timeout),
                    allow_redirects=True,
                )
            except requests.RequestException as exc:
                if not last:
                    time.sleep(_retry_delay(None, attempt))
                    continue
                msg = f"Could not download Userpilot export file {filename}."
                raise UserpilotError(msg) from exc
            if response.status_code in RETRY_STATUSES and not last:
                time.sleep(_retry_delay(response, attempt))
                continue
            if response.status_code >= 400:
                msg = f"Userpilot returned {response.status_code} for export file {filename}."
                raise UserpilotError(msg, response.status_code)
            validate_download_url(str(response.url))
            return response.content
        msg = f"Could not download Userpilot export file {filename}."
        raise UserpilotError(msg)

    def export_events(
        self,
        start: date,
        end: date,
        app_token: str | None = None,
    ) -> list[dict[str, Any]]:
        """Create export jobs for this date range and download every file.

        Long ranges are split into bounded windows so one job cannot exhaust
        memory on large Userpilot accounts.

        Args:
            start: Inclusive start date.
            end: Inclusive end date.
            app_token: Optional app token that must match the job environment.

        Returns:
            Export records from every returned file.
        """
        rows: list[dict[str, Any]] = []
        window_start = start
        while window_start <= end:
            window_end = min(end, window_start + timedelta(days=EXPORT_WINDOW_DAYS - 1))
            rows.extend(self._export_window(window_start, window_end, app_token))
            window_start = window_end + timedelta(days=1)
        return rows

    def _export_window(
        self,
        start: date,
        end: date,
        app_token: str | None = None,
    ) -> list[dict[str, Any]]:
        """Export one bounded date window and download every returned file."""
        deadline = time.monotonic() + POLL_TIMEOUT_SECONDS
        created = self.create_job(start, end, deadline)
        job_id = _job_id(created)
        expected_token = self.app_token if app_token is None else app_token
        returned_token = _job_app_token(created)
        if expected_token and returned_token and returned_token != expected_token:
            msg = "The Userpilot API key belongs to a different app token than configured."
            raise UserpilotError(msg)
        job = self.wait(job_id, deadline)
        returned_token = _job_app_token(job) or returned_token
        if expected_token and returned_token and returned_token != expected_token:
            msg = "The Userpilot API key belongs to a different app token than configured."
            raise UserpilotError(msg)
        if _status(job) != "completed":
            msg = f"Userpilot export job {job_id} ended with status {_status(job)}."
            raise UserpilotError(msg)
        rows: list[dict[str, Any]] = []
        for item in job.get("presigned_urls") or []:
            if not isinstance(item, dict) or not item.get("url"):
                msg = f"Userpilot export job {job_id} returned a file without a URL."
                raise UserpilotError(msg)
            filename = str(item.get("filename") or "export")
            rows.extend(parse_export_file(self.download(str(item["url"]), filename), filename))
        return rows


def parse_time(value: object) -> datetime | None:
    """Parse a Userpilot timestamp into UTC.

    Args:
        value: Timestamp value from Userpilot.

    Returns:
        An aware UTC datetime, or ``None`` if the value cannot be parsed.
    """
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    cleaned = text.replace("Z", "+00:00")
    if " " in cleaned and "T" not in cleaned:
        cleaned = cleaned.replace(" ", "T", 1)
    try:
        parsed = datetime.fromisoformat(cleaned)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def stamp(moment: datetime) -> str:
    """Return a fixed-width UTC timestamp for bookmark comparisons.

    Args:
        moment: Aware datetime.

    Returns:
        UTC timestamp text.
    """
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")


def utc_today() -> date:
    """Return today's date in UTC."""
    return datetime.now(timezone.utc).date()


def lookback_days(value: object) -> int:
    """Return a non-negative lookback window in days.

    Args:
        value: Configured lookback value.

    Returns:
        The lookback window in days.
    """
    if value in {None, ""}:
        return 1
    try:
        days = int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError) as exc:
        msg = "lookback_days must be an integer."
        raise UserpilotError(msg) from exc
    if days < 0:
        msg = "lookback_days must be 0 or greater."
        raise UserpilotError(msg)
    return days


def overlap_start(bookmark: str | None, start_date: object, lookback: object = 1) -> date:
    """Return the export start date, re-reading the lookback window before the bookmark.

    Args:
        bookmark: Current events bookmark, if any.
        start_date: Configured start date.
        lookback: Days to re-read before the bookmark.

    Returns:
        The date to request from Userpilot.
    """
    start = date.fromisoformat(str(start_date)[:10])
    if not bookmark:
        return start
    marked = parse_time(bookmark)
    if marked is None:
        msg = f"Unreadable Userpilot bookmark {bookmark!r}."
        raise UserpilotError(msg)
    return max(start, marked.date() - timedelta(days=lookback_days(lookback)))
