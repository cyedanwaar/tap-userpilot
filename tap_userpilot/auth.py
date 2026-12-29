"""Userpilot authentication helpers."""

from __future__ import annotations

from typing import Any

from singer_sdk.authenticators import APIKeyAuthenticator


class UserpilotAuthenticator(APIKeyAuthenticator):
    """Send the Userpilot API key as ``Authorization: Token <key>``."""

    @classmethod
    def from_config(cls, config: dict[str, Any]) -> UserpilotAuthenticator:
        """Build an authenticator for the selected environment.

        Args:
            config: Tap configuration mapping.

        Returns:
            An authenticator that adds the Userpilot token header.
        """
        _environment, api_key, _app_token = credentials(config)
        return cls(key="Authorization", value=f"Token {api_key}", location="header")


def credentials(config: dict[str, Any]) -> tuple[str, str, str | None]:
    """Return the environment, API key, and optional app token.

    Args:
        config: Tap configuration mapping.

    Returns:
        A tuple of environment name, API key, and app token.

    Raises:
        ValueError: If no API key is configured for the selected environment.
    """
    environment = str(config.get("environment") or "production").strip().lower()
    if environment not in {"production", "staging"}:
        msg = "environment must be 'production' or 'staging'."
        raise ValueError(msg)

    api_key = config.get(f"api_key_{environment}")
    if not api_key and environment == "production":
        api_key = config.get("api_key")
    if not api_key:
        msg = f"No Userpilot API key is set for {environment}."
        raise ValueError(msg)

    api_key = str(api_key).strip()
    if not api_key:
        msg = f"No Userpilot API key is set for {environment}."
        raise ValueError(msg)

    app_token = config.get(f"app_token_{environment}") or None
    if app_token is not None:
        app_token = str(app_token).strip() or None
    return environment, api_key, app_token
