"""Tests for the Druid settings models and the Authentication action."""
import uuid
from types import SimpleNamespace

import httpx
import pydantic
import pytest
import respx

from app.actions import handlers
from app.actions.configurations import DEFAULT_ENDPOINT, AuthenticateConfig, PullObservationsConfig
from app.services.errors import (
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
    IntegrationRateLimitError,
)

LOGIN_URL = f"{DEFAULT_ENDPOINT}/api/v2/login"
AUTH = {"username": "ranger1", "password": "s3cret"}


def make_integration(base_url=None, auth_data=AUTH):
    configurations = []
    if auth_data is not None:
        configurations.append(SimpleNamespace(action=SimpleNamespace(value="auth"), data=auth_data))
    return SimpleNamespace(id=uuid.uuid4(), base_url=base_url, configurations=configurations)


# Settings models

def test_password_is_a_masked_secret():
    config = AuthenticateConfig.parse_obj(AUTH)
    assert isinstance(config.password, pydantic.SecretStr)
    assert "s3cret" not in repr(config) and "s3cret" not in str(config.dict())
    assert AuthenticateConfig.schema()["properties"]["password"]["format"] == "password"


def test_auth_form_shows_only_username_and_password():
    properties = AuthenticateConfig.schema()["properties"]
    assert {"username", "password"} <= set(properties)
    assert "endpoint" not in properties


@pytest.mark.parametrize("data", [
    {"username": "  ", "password": "s3cret"},
    {"username": "ranger1", "password": ""},
    {"username": "ranger1"},
])
def test_blank_or_missing_credentials_are_invalid(data):
    with pytest.raises(pydantic.ValidationError):
        AuthenticateConfig.parse_obj(data)


def test_username_is_kept_as_typed():
    # The username is part of Druid's password hash: it must reach the login unchanged.
    assert AuthenticateConfig.parse_obj({"username": " Ranger 1", "password": "x"}).username == " Ranger 1"


def test_pull_config_defaults_to_250_past_fixes_like_v1():
    config = PullObservationsConfig()
    assert config.latest_fixes_for_new_devices == 250
    assert config.run_on_schedule is True


@pytest.mark.parametrize("value", [0, 1001])
def test_pull_config_past_fixes_bounds(value):
    with pytest.raises(pydantic.ValidationError):
        PullObservationsConfig(latest_fixes_for_new_devices=value)


# API root

@pytest.mark.parametrize("base_url, expected", [
    (None, DEFAULT_ENDPOINT),
    ("", DEFAULT_ENDPOINT),
    ("   ", DEFAULT_ENDPOINT),
    ("https://api.example.org/druid", "https://api.example.org/druid"),
])
def test_endpoint(base_url, expected):
    assert handlers._endpoint(make_integration(base_url=base_url)) == expected


@pytest.mark.parametrize("base_url", ["http://www.ecotopiago.com", "www.ecotopiago.com",
                                      "https://www.ecotopiago.com?x=1", "https://www.ecotopiago.com#top"])
def test_endpoint_refuses_unsafe_or_unusable_urls(base_url):
    with pytest.raises(IntegrationConfigurationError):
        handlers._endpoint(make_integration(base_url=base_url))


# Stored credentials

def test_credentials_from_stored_auth_settings():
    credentials = handlers._get_credentials(make_integration())
    assert credentials == handlers.Credentials(DEFAULT_ENDPOINT, "ranger1", "s3cret")


def test_missing_auth_settings():
    with pytest.raises(IntegrationConfigurationError, match="no Ecotopia credentials"):
        handlers._get_credentials(make_integration(auth_data=None))


def test_invalid_auth_settings_name_fields_not_values():
    with pytest.raises(IntegrationConfigurationError) as e:
        handlers._get_credentials(make_integration(auth_data={"username": "ranger1", "password": ""}))
    assert "password" in e.value.message
    assert "ranger1" not in e.value.message


# Authentication action

@pytest.mark.asyncio
@respx.mock
async def test_auth_valid():
    respx.post(LOGIN_URL).mock(return_value=httpx.Response(200, headers={"x-druid-authentication": "tok"}))
    result = await handlers.action_auth(make_integration(), AuthenticateConfig.parse_obj(AUTH))
    assert result == {"valid_credentials": True}


@pytest.mark.asyncio
@respx.mock
async def test_auth_uses_the_submitted_settings_not_the_stored_ones():
    route = respx.post(LOGIN_URL).mock(return_value=httpx.Response(200, headers={"x-druid-authentication": "tok"}))
    submitted = AuthenticateConfig.parse_obj({"username": "new-user", "password": "new-pass"})

    await handlers.action_auth(make_integration(), submitted)

    assert b"new-user" in route.calls.last.request.content


@pytest.mark.asyncio
@respx.mock
@pytest.mark.parametrize("response", [httpx.Response(401), httpx.Response(403), httpx.Response(200)])
async def test_auth_invalid_credentials(response):
    respx.post(LOGIN_URL).mock(return_value=response)

    result = await handlers.action_auth(make_integration(), AuthenticateConfig.parse_obj(AUTH))

    assert result["valid_credentials"] is False
    assert "Check the Ecotopia username and password" in result["error"]
    assert "s3cret" not in result["error"]


@pytest.mark.asyncio
async def test_auth_with_unusable_base_url():
    result = await handlers.action_auth(make_integration(base_url="http://www.ecotopiago.com"),
                                        AuthenticateConfig.parse_obj(AUTH))
    assert result["valid_credentials"] is False
    assert "https://" in result["error"]


@pytest.mark.asyncio
@respx.mock
@pytest.mark.parametrize("mock, error", [
    ({"side_effect": httpx.ConnectTimeout("timed out")}, IntegrationConnectionError),
    ({"return_value": httpx.Response(429)}, IntegrationRateLimitError),
    ({"return_value": httpx.Response(500)}, IntegrationBadResponseError),
])
async def test_auth_reports_failures_instead_of_judging_the_credentials(mock, error):
    respx.post(LOGIN_URL).mock(**mock)
    with pytest.raises(error):
        await handlers.action_auth(make_integration(), AuthenticateConfig.parse_obj(AUTH))


def test_actions_are_discovered():
    from app.actions.core import discover_actions
    actions = discover_actions(module_name="app.actions.handlers", prefix="action_")
    assert actions["auth"][1] is AuthenticateConfig
