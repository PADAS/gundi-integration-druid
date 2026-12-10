import logging
from typing import NamedTuple, Optional
from urllib.parse import urlparse

import pydantic
from gundi_core.schemas.v2 import Integration

from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
    IntegrationError,
    IntegrationRateLimitError,
)
from app.services.utils import find_config_for_action
from . import client
from .client import DruidAuthError, DruidBadResponse, DruidConnectionError, DruidError, DruidRateLimited
from .configurations import DEFAULT_ENDPOINT, AuthenticateConfig
from .core import action_title

logger = logging.getLogger(__name__)


class Credentials(NamedTuple):
    endpoint: str
    username: str
    password: str


def _endpoint(integration: Integration) -> str:
    """The Druid API root: the connection's base URL, or Druid's own host when it has none."""
    endpoint = (integration.base_url or "").strip() or DEFAULT_ENDPOINT
    parsed = urlparse(endpoint)
    # The login sends the password hash and every request the session token, so plain http is refused.
    if parsed.scheme.lower() != "https" or not parsed.netloc:
        raise IntegrationConfigurationError(
            "The Druid API URL must be a full URL starting with https:// (e.g. https://www.ecotopiago.com): "
            "check the connection's base URL, or leave it empty.")
    if parsed.query or parsed.fragment:
        # Endpoint paths are appended to it, so they would land after the query string.
        raise IntegrationConfigurationError(
            "The Druid API URL must be the API root, without a ?query or #fragment: check the connection's base URL.")
    return endpoint


def _get_credentials(integration: Integration, auth_config: Optional[AuthenticateConfig] = None) -> Credentials:
    """The API root, username and password for an integration, from its Authentication settings."""
    if auth_config is None:
        stored = find_config_for_action(configurations=integration.configurations, action_id="auth")
        if not stored:
            raise IntegrationConfigurationError(
                "The connection has no Ecotopia credentials: set the username and password in its "
                "Authentication settings.")
        try:
            auth_config = AuthenticateConfig.parse_obj(stored.data)
        except pydantic.ValidationError as e:
            # Name the fields only: the error text can echo the values, the password included.
            fields = sorted({".".join(str(part) for part in error["loc"]) for error in e.errors()})
            raise IntegrationConfigurationError(
                f"The connection's Authentication settings are invalid ({', '.join(fields)}): "
                "correct them in its Authentication settings.") from None
    return Credentials(endpoint=_endpoint(integration), username=auth_config.username,
                       password=auth_config.password.get_secret_value())


def _as_integration_error(error: DruidError) -> IntegrationError:
    """The template's error type for a Druid client error, so the portal shows the right category."""
    status_code = getattr(error, "status_code", None)
    if isinstance(error, DruidAuthError):
        return IntegrationAuthError(str(error), status_code=status_code)
    if isinstance(error, DruidRateLimited):
        return IntegrationRateLimitError(str(error), status_code=status_code)
    if isinstance(error, DruidConnectionError):
        return IntegrationConnectionError(str(error))
    if isinstance(error, (DruidBadResponse, client.DruidRequestRejected)):
        return IntegrationBadResponseError(str(error), status_code=status_code)
    return IntegrationError(str(error))


@action_title("Authentication")
async def action_auth(integration: Integration, action_config: AuthenticateConfig):
    """Check the Ecotopia credentials by logging in, for the portal's connection test."""
    try:
        credentials = _get_credentials(integration, auth_config=action_config)
    except IntegrationConfigurationError as e:
        return {"valid_credentials": False, "error": e.message}
    try:
        await client.login(credentials.endpoint, credentials.username, credentials.password)
    except DruidAuthError as e:
        return {"valid_credentials": False, "error": str(e)}
    except DruidError as e:
        # Druid could not say either way (unreachable, rate limited, a server error): report the
        # failure rather than call the credentials invalid.
        raise _as_integration_error(e) from e
    return {"valid_credentials": True}
