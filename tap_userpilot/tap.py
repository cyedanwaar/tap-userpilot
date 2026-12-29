"""Singer tap for Userpilot."""

from __future__ import annotations

import sys
from functools import cached_property
from typing import Any

from singer_sdk import Stream, Tap
from singer_sdk import typing as th

from tap_userpilot.auth import credentials
from tap_userpilot.client import EXPORT_BASE, Client
from tap_userpilot.streams import all_stream_classes

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override


class TapUserpilot(Tap):
    """Extract raw Userpilot lookup and export records."""

    name = "tap-userpilot"
    config_jsonschema = th.PropertiesList(
        th.Property(
            "api_key",
            th.StringType,
            secret=True,
            title="API Key",
            description="Userpilot API key. Used when an environment-specific key is not set.",
        ),
        th.Property(
            "api_key_production",
            th.StringType,
            secret=True,
            title="Production API Key",
            description="Userpilot API key for the production environment.",
        ),
        th.Property(
            "api_key_staging",
            th.StringType,
            secret=True,
            title="Staging API Key",
            description="Userpilot API key for the staging environment.",
        ),
        th.Property(
            "app_token_production",
            th.StringType,
            secret=True,
            title="Production App Token",
            description="Optional production app token used to confirm the API key environment.",
        ),
        th.Property(
            "app_token_staging",
            th.StringType,
            secret=True,
            title="Staging App Token",
            description="Optional staging app token used to confirm the API key environment.",
        ),
        th.Property(
            "export_base",
            th.StringType,
            default=EXPORT_BASE,
            title="Export Base URL",
            description="HTTPS Userpilot export host. Defaults to https://appex.userpilot.io.",
        ),
        th.Property(
            "environment",
            th.StringType,
            default="production",
            title="Environment",
            description="Userpilot environment to sync: production or staging.",
        ),
        th.Property(
            "start_date",
            th.DateType,
            required=True,
            title="Start Date",
            description="Earliest export date to request from Userpilot.",
        ),
        th.Property(
            "require_export",
            th.BooleanType,
            default=False,
            title="Require Export",
            description="Fail the sync when bulk export is not on the Userpilot plan.",
        ),
        th.Property(
            "lookback_days",
            th.IntegerType,
            default=1,
            title="Lookback Days",
            description="Days to re-read before the events bookmark for late Userpilot events.",
        ),
        th.Property(
            "request_timeout",
            th.IntegerType,
            default=60,
            title="Request Timeout",
            description="Seconds to wait for a Userpilot API response.",
        ),
    ).to_dict()

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """Initialize tap state and a per-run export cache."""
        self.cache: dict[str, Any] = {}
        super().__init__(*args, **kwargs)

    @cached_property
    def _credentials(self) -> tuple[str, str, str | None]:
        return credentials(self.config)

    @property
    def environment(self) -> str:
        """Return the selected Userpilot environment."""
        return self._credentials[0]

    @property
    def app_token(self) -> str | None:
        """Return the optional app token for the selected environment."""
        return self._credentials[2]

    @cached_property
    def client(self) -> Client:
        """Return the authenticated Userpilot client."""
        return Client(self.config)

    @override
    def discover_streams(self) -> list[Stream]:
        """Return lookup and export streams."""
        return [stream_class(tap=self) for stream_class in all_stream_classes()]


if __name__ == "__main__":
    TapUserpilot.cli()
