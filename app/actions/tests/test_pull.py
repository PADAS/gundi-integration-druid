"""Tests for the Pull Observations action.

Scenarios follow cdip-integrations/druid/druid_v2_migration.feature. A fake Druid API
(below) serves devices, details and fixes the way the v1 connector used the real one.
"""
import json
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import unquote

import httpx
import pytest
import respx
import stamina

from app.actions import client, handlers
from app.actions.configurations import DEFAULT_ENDPOINT, PullObservationsConfig
from app.services.errors import IntegrationAuthError, IntegrationBadResponseError, IntegrationConnectionError

AUTH = {"username": "ranger1", "password": "s3cret"}


# Fakes

class FakeDruid:
    """Druid's API as the v1 connector used it, with failures that tests can switch on."""

    def __init__(self):
        self.devices = []
        self.details = {}
        self.fixes = {"gps": {}, "argos_location": {}}
        self.failures = {}  # path prefix -> statuses, one per request (the last repeats); None answers normally
        self.inclusive_cursor = False
        self.valid_tokens = set()
        self.logins = 0
        self.refuse_login = False
        self.requests = []

    def add_device(self, device_id, uuid_=None, detail=None):
        record = {"id": device_id}
        if uuid_ is not None:
            record["uuid"] = uuid_
        self.devices.append(record)
        self.details[device_id] = detail if detail is not None else {}

    def add_fix(self, kind, device_id, timestamp, lat=-1.29, lon=36.82, **extra):
        self.fixes[kind].setdefault(device_id, []).append(
            {"timestamp": timestamp, "latitude": lat, "longitude": lon, **extra})

    def fail(self, prefix, *statuses):
        self.failures[prefix] = list(statuses)

    def expire_tokens(self):
        self.valid_tokens.clear()

    def _failure(self, path):
        for prefix, statuses in self.failures.items():
            if path.startswith(prefix) and statuses:
                return statuses.pop(0) if len(statuses) > 1 else statuses[0]  # None: answer normally
        return None

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = unquote(request.url.path)
        self.requests.append((request.method, path))
        if (status := self._failure(path)) is not None:
            return httpx.Response(status)
        if path == "/api/v2/login":
            self.logins += 1
            if self.refuse_login:
                return httpx.Response(401)
            token = f"tok-{self.logins}"
            self.valid_tokens.add(token)
            return httpx.Response(200, headers={"x-druid-authentication": token})
        if request.headers.get("x-druid-authentication") not in self.valid_tokens:
            return httpx.Response(401)
        limit = int(request.headers["x-result-limit"])
        if path == "/api/v2/device/page/":
            return httpx.Response(200, json=self.devices[:limit])
        if path.startswith("/api/v2/device/id/"):
            return httpx.Response(200, json=self.details[path.rsplit("/", 1)[1]])
        kind, _, device_id, _, cursor = path.split("/")[3:8]
        fixes = sorted(self.fixes[kind].get(device_id, []), key=lambda f: client.parse_timestamp(f["timestamp"]))
        if not cursor:
            assert request.headers["x-result-sort"] == "-timestamp"
            return httpx.Response(200, json=list(reversed(fixes))[:limit])
        assert request.headers["x-result-sort"] == "timestamp"
        since = client.parse_timestamp(cursor)
        newer = [f for f in fixes if client.parse_timestamp(f["timestamp"]) > since
                 or (self.inclusive_cursor and client.parse_timestamp(f["timestamp"]) == since)]
        return httpx.Response(200, json=newer[:limit])


class InMemoryState:
    def __init__(self):
        self.values = {}

    async def get_state(self, integration_id, action_id, source_id="no-source"):
        return json.loads(json.dumps(self.values.get((integration_id, action_id, source_id), {})))

    async def set_state(self, integration_id, action_id, state, source_id="no-source"):
        self.values[(integration_id, action_id, source_id)] = json.loads(json.dumps(state))

    async def set_if_absent(self, integration_id, action_id, *, ttl_seconds, source_id="no-source"):
        key = (integration_id, action_id, source_id)
        if key in self.values:
            return False
        self.values[key] = {"ttl_seconds": ttl_seconds}
        return True

    async def delete_state(self, integration_id, action_id, source_id="no-source"):
        self.values.pop((integration_id, action_id, source_id), None)

    def cursors(self, integration, mark):
        return self.values.get((str(integration.id), "pull_observations", mark), {})


# Fixtures

@pytest.fixture(autouse=True)
def no_retry_waits():
    stamina.set_testing(True, attempts=3)
    yield
    stamina.set_testing(False)


@pytest.fixture
def druid():
    fake = FakeDruid()
    with respx.mock(base_url=DEFAULT_ENDPOINT, assert_all_called=False) as mock:
        mock.route().mock(side_effect=fake.handle)
        yield fake


@pytest.fixture
def state(mocker):
    store = InMemoryState()
    mocker.patch.object(handlers, "state_manager", store)
    return store


@pytest.fixture
def sent(mocker):
    return mocker.patch.object(handlers, "send_observations_to_gundi", new_callable=AsyncMock, return_value={})


@pytest.fixture
def warnings(mocker):
    return mocker.patch.object(handlers, "log_action_activity", new_callable=AsyncMock)


@pytest.fixture(autouse=True)
def activity(mocker):
    return mocker.patch("app.services.activity_logger.publish_event", new_callable=AsyncMock)


@pytest.fixture
def integration():
    return SimpleNamespace(id=uuid.uuid4(), base_url=None,
                           configurations=[SimpleNamespace(action=SimpleNamespace(value="auth"), data=AUTH)])


async def pull(integration, **config):
    return await handlers.action_pull_observations(integration=integration,
                                                   action_config=PullObservationsConfig(**config))


def observations(sent):
    return [o for call in sent.call_args_list for o in call.kwargs["observations"]]


def times(sent, source=None, kind=None):
    return [o["additional"]["timestamp"] for o in observations(sent)
            if (source is None or o["source"] == source) and (kind is None or o["additional"]["source"] == kind)]


def warning_titles(warnings):
    return [call.kwargs["title"] for call in warnings.call_args_list]


def ts(minute, hour=10):
    return f"2026-12-01T{hour:02d}:{minute:02d}:00.000Z"


# First run and later runs

@pytest.mark.asyncio
async def test_first_run_sends_a_fix_as_v1_shaped_it(druid, state, sent, warnings, integration):
    druid.add_device("61a0c3", "2210534", detail={
        "status_device": {"signal_strength": -71, "firmware": 1005, "charge_state": -99999},
        "status_env": {"battery_power": 84, "temperature": 21.5, "humidity": -99999},
        "survive": 0, "survive_time": None,
    })
    druid.add_fix("gps", "61a0c3", "2026-12-01T10:00:00.000Z", lat=-1.2921, lon=36.8219,
                  hdop=1, vdop=2, battery_voltage=4.1, speed=0.4)

    result = await pull(integration)

    assert observations(sent) == [{
        "source": "2210534",
        "source_name": "2210534",
        "type": "tracking-device",
        "recorded_at": "2026-12-01T10:00:00+00:00",
        "location": {"lat": -1.2921, "lon": 36.8219},
        "additional": {
            "source": "GPS",
            "timestamp": "2026-12-01T10:00:00.000Z",
            "latitude": -1.2921, "longitude": 36.8219,
            "hdop": 1, "vdop": 2, "battery_voltage": 4.1, "speed": 0.4,
            "signal_strength": -71, "firmware": 1005,
            "battery_power": 84, "temperature": 21.5,
            "battery_level": 84,
            "survivor_number": 0,
            "survivor_time": None,
        },
    }]
    assert list(observations(sent)[0]["additional"]) == [
        "source", "timestamp", "latitude", "longitude", "hdop", "vdop", "battery_voltage", "speed",
        "signal_strength", "firmware", "battery_power", "temperature", "battery_level",
        "survivor_number", "survivor_time"]
    assert state.cursors(integration, "2210534") == {"GPS": "2026-12-01T10:00:00.000Z"}
    assert result == {"devices": 1, "observations_sent": 1, "devices_skipped": 0, "devices_left_for_next_run": 0}
    assert warning_titles(warnings) == []


@pytest.mark.asyncio
async def test_status_values_overwrite_fix_values_of_the_same_name(druid, state, sent, warnings, integration):
    druid.add_device("a1", detail={"status_env": {"temperature": 30.0}})
    druid.add_fix("gps", "a1", ts(0), temperature=12.0)
    await pull(integration)
    assert observations(sent)[0]["additional"]["temperature"] == 30.0


@pytest.mark.asyncio
async def test_first_run_takes_the_latest_fixes_of_each_kind(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    for minute in range(10):
        druid.add_fix("gps", "a1", ts(minute))
        druid.add_fix("argos_location", "a1", ts(minute, hour=9))

    await pull(integration, latest_fixes_for_new_devices=3)

    assert sorted(times(sent, kind="GPS")) == [ts(7), ts(8), ts(9)]
    assert sorted(times(sent, kind="ARGOS")) == [ts(7, 9), ts(8, 9), ts(9, 9)]
    assert state.cursors(integration, "a1") == {"GPS": ts(9), "ARGOS": ts(9, 9)}


@pytest.mark.asyncio
async def test_later_runs_send_only_new_fixes_with_a_cursor_per_kind(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0, hour=10))
    druid.add_fix("argos_location", "a1", ts(0, hour=8))
    await pull(integration)
    sent.reset_mock()

    druid.add_fix("gps", "a1", ts(30, hour=10))
    # Came in late: older than the newest GPS fix, newer than the newest ARGOS fix. v1 lost it.
    druid.add_fix("argos_location", "a1", ts(0, hour=9))
    await pull(integration)

    assert times(sent, kind="GPS") == [ts(30, 10)]
    assert times(sent, kind="ARGOS") == [ts(0, 9)]
    assert ("GET", f"/api/v2/gps/device/a1/page/{ts(0, 10)}") in druid.requests
    assert ("GET", f"/api/v2/argos_location/device/a1/page/{ts(0, 8)}") in druid.requests


@pytest.mark.asyncio
async def test_a_device_with_no_new_fixes_keeps_its_cursor(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    await pull(integration)
    sent.reset_mock()

    await pull(integration)

    assert observations(sent) == []
    assert state.cursors(integration, "a1") == {"GPS": ts(0)}


@pytest.mark.asyncio
async def test_a_fix_at_the_cursor_is_not_sent_again_when_druid_includes_it(druid, state, sent, warnings,
                                                                          integration):
    druid.inclusive_cursor = True
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    await pull(integration)
    sent.reset_mock()

    druid.add_fix("gps", "a1", ts(5))
    await pull(integration)

    assert times(sent) == [ts(5)]


@pytest.mark.asyncio
async def test_all_pages_after_the_cursor_are_read(druid, state, sent, warnings, integration, mocker):
    mocker.patch.object(client, "PAGE_SIZE", 3)
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    await pull(integration)
    sent.reset_mock()

    for minute in range(1, 8):
        druid.add_fix("gps", "a1", ts(minute))
    await pull(integration)

    assert times(sent) == [ts(m) for m in range(1, 8)]
    assert state.cursors(integration, "a1")["GPS"] == ts(7)


@pytest.mark.asyncio
async def test_pages_are_capped_per_run_and_continue_next_run(druid, state, sent, warnings, integration, mocker):
    mocker.patch.object(client, "PAGE_SIZE", 2)
    mocker.patch.object(handlers, "MAX_FIX_PAGES", 2)
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    await pull(integration)
    for minute in range(1, 8):
        druid.add_fix("gps", "a1", ts(minute))
    sent.reset_mock()

    await pull(integration)
    assert times(sent) == [ts(1), ts(2), ts(3), ts(4)]

    sent.reset_mock()
    await pull(integration)
    assert times(sent) == [ts(5), ts(6), ts(7)]


# Positions

@pytest.mark.asyncio
@pytest.mark.parametrize("lat, lon, kept", [
    (90.0, 180.0, True), (-90.0, -180.0, True), (0.0, 0.0, True),
    (90.1, 10.0, False), (10.0, 180.1, False), (10.0, 200.0, False),
    (None, 10.0, False), (10.0, None, False), ("10", 10.0, False), (True, 10.0, False),
])
async def test_impossible_or_missing_coordinates_are_skipped(druid, state, sent, warnings, integration,
                                                             lat, lon, kept):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0), lat=lat, lon=lon)
    druid.add_fix("gps", "a1", ts(1))

    await pull(integration)

    assert times(sent) == ([ts(0), ts(1)] if kept else [ts(1)])


@pytest.mark.asyncio
async def test_a_fix_with_impossible_coordinates_still_moves_the_cursor(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    druid.add_fix("gps", "a1", ts(1), lat=None)
    await pull(integration)
    assert state.cursors(integration, "a1")["GPS"] == ts(1)


@pytest.mark.asyncio
async def test_device_mark_falls_back_to_the_device_id(druid, state, sent, warnings, integration):
    druid.add_device("77b1f0")
    druid.add_fix("gps", "77b1f0", ts(0))
    await pull(integration)
    assert observations(sent)[0]["source"] == observations(sent)[0]["source_name"] == "77b1f0"


@pytest.mark.asyncio
async def test_gps_and_argos_fixes_at_the_same_time_are_both_sent(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    druid.add_fix("argos_location", "a1", ts(0))
    await pull(integration)
    assert sorted(o["additional"]["source"] for o in observations(sent)) == ["ARGOS", "GPS"]


@pytest.mark.asyncio
async def test_battery_level_and_temperature_are_null_when_missing_or_placeholders(druid, state, sent, warnings,
                                                                                 integration):
    druid.add_device("a1", detail={"status_env": {"battery_power": -99999}})
    druid.add_fix("gps", "a1", ts(0), battery_voltage=-99999)
    await pull(integration)
    additional = observations(sent)[0]["additional"]
    assert additional["battery_level"] is None
    assert additional["temperature"] is None
    assert additional["battery_voltage"] == -99999  # only the device status is filtered, as in v1


# Partial access and errors

@pytest.mark.asyncio
async def test_a_device_whose_detail_is_forbidden_still_sends_its_fixes(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    druid.fail("/api/v2/device/id/a1", 403)

    await pull(integration)

    additional = observations(sent)[0]["additional"]
    assert [additional[k] for k in ("battery_level", "temperature", "survivor_number", "survivor_time")] == [None] * 4


@pytest.mark.asyncio
async def test_forbidden_fixes_are_skipped_with_a_warning(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_device("b2")
    druid.add_fix("gps", "a1", ts(0))
    druid.add_fix("argos_location", "a1", ts(1))
    druid.add_fix("gps", "b2", ts(2))
    druid.fail("/api/v2/gps/device/a1/", 403)

    await pull(integration)

    assert sorted(times(sent)) == [ts(1), ts(2)]
    assert any("GPS fixes of device a1" in title and "403" in title for title in warning_titles(warnings))
    assert all(call.kwargs["level"].name == "WARNING" for call in warnings.call_args_list)


@pytest.mark.asyncio
async def test_a_failing_device_is_skipped_with_a_warning_and_the_others_are_sent(druid, state, sent, warnings,
                                                                                integration):
    for device_id in ("a1", "b2", "c3"):
        druid.add_device(device_id)
        druid.add_fix("gps", device_id, ts(0))
    druid.fail("/api/v2/device/id/b2", 500)

    result = await pull(integration)

    assert sorted(o["source"] for o in observations(sent)) == ["a1", "c3"]
    assert result["devices_skipped"] == 1
    assert any(title.startswith("Skipped device b2") for title in warning_titles(warnings))
    assert all(call.kwargs["level"].name == "WARNING" for call in warnings.call_args_list)


@pytest.mark.asyncio
async def test_devices_sent_before_a_failing_one_are_not_sent_again(druid, state, sent, warnings, integration):
    for device_id in ("a1", "b2"):
        druid.add_device(device_id)
        druid.add_fix("gps", device_id, ts(0))
    druid.fail("/api/v2/device/id/b2", 500)
    await pull(integration)
    sent.reset_mock()

    await pull(integration)

    assert "a1" not in [o["source"] for o in observations(sent)]


@pytest.mark.asyncio
async def test_a_run_where_every_device_fails_is_an_error(druid, state, sent, warnings, integration):
    for device_id in ("a1", "b2"):
        druid.add_device(device_id)
    druid.fail("/api/v2/device/id/", 500)

    with pytest.raises(IntegrationBadResponseError, match="Every device failed"):
        await pull(integration)


@pytest.mark.asyncio
async def test_server_errors_are_retried(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    druid.fail("/api/v2/device/id/a1", 503, None)
    druid.details["a1"] = {"survive": 1}

    await pull(integration)

    assert observations(sent)[0]["additional"]["survivor_number"] == 1


@pytest.mark.asyncio
async def test_a_device_list_the_account_may_not_read_fails_the_run(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.fail("/api/v2/device/page/", 403)

    with pytest.raises(IntegrationAuthError, match="may not list its devices"):
        await pull(integration)
    sent.assert_not_called()


@pytest.mark.asyncio
async def test_a_full_device_list_is_flagged(druid, state, sent, warnings, integration, mocker):
    mocker.patch.object(client, "PAGE_SIZE", 2)
    for device_id in ("a1", "b2", "c3"):
        druid.add_device(device_id)

    result = await pull(integration)

    assert result["devices"] == 2
    assert any("may have more devices" in title for title in warning_titles(warnings))


@pytest.mark.asyncio
async def test_wrong_credentials_fail_the_run(druid, state, sent, warnings, integration):
    druid.refuse_login = True
    druid.add_device("a1")

    with pytest.raises(IntegrationAuthError) as e:
        await pull(integration)

    assert "s3cret" not in str(e.value)
    sent.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure, error", [
    (httpx.ConnectError("refused"), IntegrationConnectionError),
    (httpx.ConnectTimeout("timed out"), IntegrationConnectionError),
])
async def test_druid_unreachable_stops_the_run(state, sent, warnings, integration, failure, error):
    with respx.mock(base_url=DEFAULT_ENDPOINT) as mock:
        mock.route().mock(side_effect=failure)
        with pytest.raises(error):
            await pull(integration)


@pytest.mark.asyncio
async def test_rate_limiting_stops_the_run(druid, state, sent, warnings, integration):
    for device_id in ("a1", "b2"):
        druid.add_device(device_id)
    druid.fail("/api/v2/device/id/", 429)

    with pytest.raises(handlers.IntegrationRateLimitError):
        await pull(integration)


@pytest.mark.asyncio
async def test_gundi_rejecting_a_batch_leaves_the_cursor_and_fails_the_run(druid, state, sent, warnings,
                                                                          integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    sent.side_effect = httpx.HTTPStatusError("rejected", request=httpx.Request("POST", "https://gundi"),
                                             response=httpx.Response(500))

    with pytest.raises(httpx.HTTPStatusError):
        await pull(integration)

    assert state.cursors(integration, "a1") == {}


# Session token

@pytest.mark.asyncio
async def test_the_token_is_reused_across_runs(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    await pull(integration)
    await pull(integration)
    assert druid.logins == 1


@pytest.mark.asyncio
async def test_an_expired_token_is_renewed_once(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    await pull(integration)
    druid.expire_tokens()
    druid.add_fix("gps", "a1", ts(5))
    sent.reset_mock()

    await pull(integration)

    assert druid.logins == 2
    assert times(sent) == [ts(5)]


@pytest.mark.asyncio
async def test_a_token_is_not_reused_for_other_credentials(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    await pull(integration)
    integration.configurations[0].data = {"username": "ranger1", "password": "changed"}
    await pull(integration)
    assert druid.logins == 2


# Run lock and time budget

@pytest.mark.asyncio
async def test_a_run_is_skipped_while_another_holds_the_lock(druid, state, sent, warnings, integration):
    await state.set_if_absent(str(integration.id), "pull_observations", ttl_seconds=600,
                              source_id=handlers.RUN_LOCK_SOURCE_ID)
    result = await pull(integration)
    assert "skipped" in result
    assert druid.requests == []


@pytest.mark.asyncio
async def test_the_lock_is_released_after_a_run_even_when_it_fails(druid, state, sent, warnings, integration):
    druid.fail("/api/v2/device/page/", 403)
    with pytest.raises(IntegrationAuthError):
        await pull(integration)
    assert (str(integration.id), "pull_observations", handlers.RUN_LOCK_SOURCE_ID) not in state.values


@pytest.mark.asyncio
async def test_devices_left_when_time_runs_out_go_first_next_run(druid, state, sent, warnings, integration, mocker):
    mocker.patch.object(handlers, "DEVICE_CONCURRENCY", 1)
    for device_id in ("a1", "b2", "c3"):
        druid.add_device(device_id)
        druid.add_fix("gps", device_id, ts(0))
    # Lock taken at 0; a1 starts at 0; when the worker looks for the next device, time is up.
    clock = iter([0.0, 0.0, 9999.0, 9999.0, 9999.0])
    mocker.patch.object(handlers, "_clock", side_effect=lambda: next(clock))

    result = await pull(integration)

    assert [o["source"] for o in observations(sent)] == ["a1"]
    assert result["devices_left_for_next_run"] == 2
    assert state.values[(str(integration.id), "pull_observations", handlers.RESUME_SOURCE_ID)] == {"device": "b2"}

    # The clock ran past the lock's lifetime, so the first run left the lock to expire: expire it.
    await state.delete_state(str(integration.id), "pull_observations", source_id=handlers.RUN_LOCK_SOURCE_ID)
    mocker.patch.object(handlers, "_clock", return_value=0.0)
    sent.reset_mock()
    await pull(integration)
    assert [o["source"] for o in observations(sent)] == ["b2", "c3"]


def test_in_resume_order():
    devices = [client.Device(id=m, mark=m, record={}) for m in ("a", "b", "c")]
    assert [d.mark for d in handlers._in_resume_order(devices, "b")] == ["b", "c", "a"]
    assert [d.mark for d in handlers._in_resume_order(devices, None)] == ["a", "b", "c"]
    assert [d.mark for d in handlers._in_resume_order(devices, "gone")] == ["a", "b", "c"]


def test_pull_runs_every_five_minutes():
    from app.services.action_scheduler import CrontabSchedule
    schedule = getattr(handlers.action_pull_observations, "crontab_schedule", None)
    assert isinstance(schedule, CrontabSchedule)
    assert str(schedule.minute) == "*/5"
