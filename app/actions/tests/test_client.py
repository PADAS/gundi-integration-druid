"""Tests for the Druid API client.

Expected behaviour comes from the Gundi v1 connector (cdip-integrations/druid) and
cdip-integrations/druid/druid_v2_migration.feature.
"""
import ast
import json

import httpx
import pytest
import respx

from app.actions import client
from app.actions.client import FixKind

ENDPOINT = "https://www.ecotopiago.com"
TOKEN = "tok-123"


# Password hash

@pytest.mark.parametrize("username, password, expected", [
    # Pinned values, computed with the v1 formula: sha256(f"{username} + druid + {password} + heifeng").
    ("ranger1", "s3cret", "8f933dfb1ddb731d497021ce9e96a57255ef0594f0d5c5337c4d16707c181c65"),
    ("Druid.User@example.org", "pä ss+word", "1fb212598f8f141fc56a891972f03be5030e3a5c4651ae188e5dc6d5ecd47469"),
])
def test_hash_password_matches_v1(username, password, expected):
    assert client.hash_password(username, password) == expected


# Placeholders (ported from cdip-integrations/druid/tests/test_druid.py)

class TestStripPlaceholders:
    def test_empty_dict(self):
        assert client.strip_placeholders({}) == {}

    def test_no_placeholders(self):
        d = {"battery_power": 85, "temperature": 23.5, "humidity": 60}
        assert client.strip_placeholders(d) == d

    def test_strips_exact_placeholder(self):
        assert client.strip_placeholders({"battery_power": -99999, "temperature": 23.5}) == {"temperature": 23.5}

    def test_strips_below_placeholder(self):
        assert client.strip_placeholders({"battery_power": -100000, "signal": -999999}) == {}

    def test_keeps_negative_values_above_placeholder(self):
        d = {"temperature": -15.0, "altitude": -50}
        assert client.strip_placeholders(d) == d

    def test_keeps_zero(self):
        d = {"battery_power": 0, "temperature": 0.0}
        assert client.strip_placeholders(d) == d

    def test_keeps_non_numeric_values(self):
        d = {"status": "active", "enabled": True, "notes": None, "tags": ["gps", "argos"]}
        assert client.strip_placeholders(d) == d

    def test_mixed(self):
        d = {"battery_power": -99999, "temperature": 22.0, "humidity": -99999,
             "signal_strength": -80, "label": "sensor-1"}
        assert client.strip_placeholders(d) == {"temperature": 22.0, "signal_strength": -80, "label": "sensor-1"}

    def test_float_placeholder(self):
        assert client.strip_placeholders({"battery_power": -99999.0}) == {}

    def test_boundary_just_above_placeholder(self):
        assert client.strip_placeholders({"value": -99998}) == {"value": -99998}


# Timestamps and devices

@pytest.mark.parametrize("value, expected", [
    ("2026-12-01T10:00:00.000Z", "2026-12-01T10:00:00+00:00"),
    ("2026-12-01T12:00:00+02:00", "2026-12-01T12:00:00+02:00"),
    ("2026-12-01T10:00:00", "2026-12-01T10:00:00+00:00"),  # no offset: read as UTC
])
def test_parse_timestamp(value, expected):
    assert client.parse_timestamp(value).isoformat() == expected


@pytest.mark.parametrize("value", [None, "", "not a time", {"a": 1}])
def test_parse_timestamp_unreadable(value):
    assert client.parse_timestamp(value) is None


@pytest.mark.parametrize("record, mark", [
    ({"id": "61a0c3", "uuid": "2210534"}, "2210534"),
    ({"id": "61a0c3"}, "61a0c3"),
    ({"id": "61a0c3", "uuid": None}, "61a0c3"),
    ({"id": "61a0c3", "uuid": ""}, "61a0c3"),
    ({"id": 42, "uuid": 2210534}, "2210534"),
])
def test_device_mark_is_uuid_falling_back_to_id(record, mark):
    device = client.device_from_record(record)
    assert device.mark == mark
    assert device.id == str(record["id"])
    assert device.record is record


@pytest.mark.parametrize("record", [{"uuid": "2210534"}, {"id": None}, {"id": ""}, "61a0c3", None])
def test_device_without_id_is_unreadable(record):
    assert client.device_from_record(record) is None


# Login

@pytest.mark.asyncio
@respx.mock
async def test_login_sends_hashed_password_and_reads_token_header():
    route = respx.post(f"{ENDPOINT}/api/v2/login").mock(
        return_value=httpx.Response(200, headers={"x-druid-authentication": TOKEN}, json={"ignored": True}))

    token = await client.login(ENDPOINT, "ranger1", "s3cret")

    assert token == TOKEN
    assert json.loads(route.calls.last.request.content) == {
        "username": "ranger1",
        "password": "8f933dfb1ddb731d497021ce9e96a57255ef0594f0d5c5337c4d16707c181c65",
    }


@pytest.mark.asyncio
@respx.mock
async def test_login_tolerates_trailing_slash_on_endpoint():
    respx.post(f"{ENDPOINT}/api/v2/login").mock(
        return_value=httpx.Response(200, headers={"x-druid-authentication": TOKEN}))
    assert await client.login(f"{ENDPOINT}/", "ranger1", "s3cret") == TOKEN


@pytest.mark.asyncio
@respx.mock
@pytest.mark.parametrize("status", [401, 403])
async def test_login_refused(status):
    respx.post(f"{ENDPOINT}/api/v2/login").mock(return_value=httpx.Response(status))

    with pytest.raises(client.DruidAuthError) as e:
        await client.login(ENDPOINT, "ranger1", "wrong")

    assert e.value.status_code == status
    assert "wrong" not in str(e.value)


@pytest.mark.asyncio
@respx.mock
async def test_login_without_token_is_refused():
    respx.post(f"{ENDPOINT}/api/v2/login").mock(return_value=httpx.Response(200, json={}))
    with pytest.raises(client.DruidAuthError, match="no session token"):
        await client.login(ENDPOINT, "ranger1", "s3cret")


@pytest.mark.asyncio
@respx.mock
async def test_login_rate_limited():
    respx.post(f"{ENDPOINT}/api/v2/login").mock(return_value=httpx.Response(429))
    with pytest.raises(client.DruidRateLimited):
        await client.login(ENDPOINT, "ranger1", "s3cret")


@pytest.mark.asyncio
@respx.mock
async def test_login_server_error():
    respx.post(f"{ENDPOINT}/api/v2/login").mock(return_value=httpx.Response(502))
    with pytest.raises(client.DruidRequestRejected) as e:
        await client.login(ENDPOINT, "ranger1", "s3cret")
    assert type(e.value) is client.DruidRequestRejected
    assert e.value.status_code == 502


@pytest.mark.asyncio
@respx.mock
async def test_login_unreachable():
    respx.post(f"{ENDPOINT}/api/v2/login").mock(side_effect=httpx.ConnectTimeout("timed out"))
    with pytest.raises(client.DruidConnectionError) as e:
        await client.login(ENDPOINT, "ranger1", "s3cret")
    assert isinstance(e.value.error, httpx.ConnectTimeout)


# Device list and detail

def assert_headers(request, *, limit, sort):
    assert request.headers["x-druid-authentication"] == TOKEN
    assert request.headers["x-result-limit"] == str(limit)
    assert request.headers["x-result-sort"] == sort


@pytest.mark.asyncio
@respx.mock
async def test_get_devices():
    route = respx.get(f"{ENDPOINT}/api/v2/device/page/").mock(return_value=httpx.Response(200, json=[
        {"id": "a1", "uuid": "1001"}, {"id": "b2"}, {"uuid": "no-id"}, "junk",
    ]))

    devices = await client.get_devices(ENDPOINT, TOKEN)

    assert [(d.id, d.mark) for d in devices] == [("a1", "1001"), ("b2", "b2")]
    assert devices.unreadable == 2
    assert devices.full_page is False
    assert_headers(route.calls.last.request, limit=1000, sort="timestamp")


@pytest.mark.asyncio
@respx.mock
async def test_get_devices_flags_a_full_page():
    respx.get(f"{ENDPOINT}/api/v2/device/page/").mock(
        return_value=httpx.Response(200, json=[{"id": str(i)} for i in range(1000)]))
    devices = await client.get_devices(ENDPOINT, TOKEN)
    assert len(devices) == 1000
    assert devices.full_page is True


@pytest.mark.asyncio
@respx.mock
@pytest.mark.parametrize("body", [b"", b"[]", b"{}", b"null"])
async def test_get_devices_empty(body):
    respx.get(f"{ENDPOINT}/api/v2/device/page/").mock(return_value=httpx.Response(200, content=body))
    assert await client.get_devices(ENDPOINT, TOKEN) == []


@pytest.mark.asyncio
@respx.mock
async def test_get_devices_forbidden_is_raised_not_read_as_empty():
    # v1 read a 403 here as "no devices"; v2 fails the run visibly (agreed 2026-12-10).
    respx.get(f"{ENDPOINT}/api/v2/device/page/").mock(return_value=httpx.Response(403))
    with pytest.raises(client.DruidForbidden):
        await client.get_devices(ENDPOINT, TOKEN)


@pytest.mark.asyncio
@respx.mock
@pytest.mark.parametrize("content, reason", [
    (b"<html>oops</html>", "not JSON"),
    (b'{"devices": []}', "expected a JSON list"),
    (b'"text"', "expected a JSON list"),
])
async def test_get_devices_unreadable(content, reason):
    respx.get(f"{ENDPOINT}/api/v2/device/page/").mock(return_value=httpx.Response(200, content=content))
    with pytest.raises(client.DruidBadResponse, match=reason):
        await client.get_devices(ENDPOINT, TOKEN)


@pytest.mark.asyncio
@respx.mock
async def test_get_device_detail():
    detail = {"status_device": {"signal_strength": -71}, "status_env": {"battery_power": 84},
              "survive": 0, "survive_time": None}
    route = respx.get(f"{ENDPOINT}/api/v2/device/id/a1").mock(return_value=httpx.Response(200, json=detail))

    assert await client.get_device_detail(ENDPOINT, TOKEN, "a1") == detail
    assert_headers(route.calls.last.request, limit=1000, sort="timestamp")


@pytest.mark.asyncio
@respx.mock
async def test_get_device_detail_empty_and_unreadable():
    respx.get(f"{ENDPOINT}/api/v2/device/id/a1").mock(return_value=httpx.Response(200, content=b""))
    respx.get(f"{ENDPOINT}/api/v2/device/id/b2").mock(return_value=httpx.Response(200, json=[1, 2]))

    assert await client.get_device_detail(ENDPOINT, TOKEN, "a1") == {}
    with pytest.raises(client.DruidBadResponse):
        await client.get_device_detail(ENDPOINT, TOKEN, "b2")


# Error statuses on data requests

@pytest.mark.asyncio
@respx.mock
@pytest.mark.parametrize("status, error", [
    (401, client.DruidTokenExpired),
    (403, client.DruidForbidden),
    (429, client.DruidRateLimited),
    (500, client.DruidRequestRejected),
    (503, client.DruidRequestRejected),
])
async def test_data_request_rejections(status, error):
    respx.get(f"{ENDPOINT}/api/v2/device/id/a1").mock(return_value=httpx.Response(status))
    with pytest.raises(error) as e:
        await client.get_device_detail(ENDPOINT, TOKEN, "a1")
    assert type(e.value) is error
    assert e.value.status_code == status
    assert e.value.what == "device detail"


@pytest.mark.asyncio
@respx.mock
@pytest.mark.parametrize("failure", [httpx.ReadTimeout("slow"), httpx.ConnectError("refused"),
                                     httpx.RemoteProtocolError("reset")])
async def test_data_request_unreachable(failure):
    respx.get(f"{ENDPOINT}/api/v2/device/page/").mock(side_effect=failure)
    with pytest.raises(client.DruidConnectionError):
        await client.get_devices(ENDPOINT, TOKEN)


# Fixes

@pytest.mark.asyncio
@respx.mock
@pytest.mark.parametrize("kind, path", [(FixKind.GPS, "gps"), (FixKind.ARGOS, "argos_location")])
async def test_get_latest_fixes(kind, path):
    fixes = [{"timestamp": "2026-12-01T10:00:00.000Z", "latitude": 1, "longitude": 2}]
    route = respx.get(f"{ENDPOINT}/api/v2/{path}/device/a1/page/").mock(
        return_value=httpx.Response(200, json=fixes + ["junk"]))

    assert await client.get_latest_fixes(ENDPOINT, TOKEN, kind, "a1") == fixes
    assert_headers(route.calls.last.request, limit=250, sort="-timestamp")


@pytest.mark.asyncio
@respx.mock
async def test_get_fixes_since_sends_cursor_verbatim_and_returns_newest_cursor():
    cursor = "2026-12-01T10:00:00.000Z"
    fixes = [
        {"timestamp": "2026-12-01T10:05:00.000Z"},
        {"timestamp": "2026-12-01T10:20:00.000Z"},
        {"timestamp": "not a time"},
        {"timestamp": "2026-12-01T10:10:00.000Z"},
    ]
    route = respx.get(f"{ENDPOINT}/api/v2/gps/device/a1/page/{cursor}").mock(
        return_value=httpx.Response(200, json=fixes))

    page = await client.get_fixes_since(ENDPOINT, TOKEN, FixKind.GPS, "a1", cursor)

    assert page.fixes == fixes
    assert page.cursor == "2026-12-01T10:20:00.000Z"
    assert route.calls.last.request.url.path == f"/api/v2/gps/device/a1/page/{cursor}"
    assert_headers(route.calls.last.request, limit=1000, sort="timestamp")


@pytest.mark.asyncio
@respx.mock
async def test_get_fixes_since_without_fixes():
    respx.get(f"{ENDPOINT}/api/v2/gps/device/a1/page/2026-12-01T10:00:00.000Z").mock(
        return_value=httpx.Response(200, json=[]))
    page = await client.get_fixes_since(ENDPOINT, TOKEN, FixKind.GPS, "a1", "2026-12-01T10:00:00.000Z")
    assert page == client.FixPage(fixes=[], cursor=None)


# A shared client

@pytest.mark.asyncio
@respx.mock
async def test_calls_given_a_client_share_it():
    respx.get(f"{ENDPOINT}/api/v2/device/page/").mock(return_value=httpx.Response(200, json=[{"id": "a1"}]))
    respx.get(f"{ENDPOINT}/api/v2/device/id/a1").mock(return_value=httpx.Response(200, json={"survive": 1}))
    async with httpx.AsyncClient() as http:
        sent = []

        async def hook(request):
            sent.append(request.url.path)
        http.event_hooks["request"] = [hook]
        assert [d.id for d in await client.get_devices(ENDPOINT, TOKEN, http=http)] == ["a1"]
        assert await client.get_device_detail(ENDPOINT, TOKEN, "a1", http=http) == {"survive": 1}
    assert sent == ["/api/v2/device/page/", "/api/v2/device/id/a1"]


@pytest.mark.asyncio
@respx.mock
async def test_a_dropped_connection_on_a_shared_client_is_a_connection_error_and_the_client_still_works():
    respx.get(f"{ENDPOINT}/api/v2/device/page/").mock(
        side_effect=[httpx.RemoteProtocolError("Server disconnected"), httpx.Response(200, json=[{"id": "a1"}])])
    async with httpx.AsyncClient() as http:
        with pytest.raises(client.DruidConnectionError):
            await client.get_devices(ENDPOINT, TOKEN, http=http)
        assert [d.id for d in await client.get_devices(ENDPOINT, TOKEN, http=http)] == ["a1"]


def test_client_does_not_import_gundi_or_template_code():
    # Policy: the client is independent of Gundi and of the template (app/services, settings).
    tree = ast.parse(open(client.__file__).read())
    modules = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            modules.add(node.module or "")
    assert not {m for m in modules if m.startswith(("app", "gundi"))}
