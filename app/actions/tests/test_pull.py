"""Tests for the Pull Observations action.

Scenarios follow cdip-integrations/druid/druid_v2_migration.feature. A fake Druid API
(below) serves devices, details and fixes the way the v1 connector used the real one.
"""
import asyncio
import json
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import unquote

import httpx
import pytest
import respx
import stamina
from gundi_client_v2.errors import GundiAPIError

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
        self.ignore_cursor = False  # serve every fix whatever the cursor, so only the handler's own check filters
        self.valid_tokens = set()
        self.logins = 0
        self.refuse_login = False
        self.requests = []
        self.clock = 0.0
        self.time_runs_out_after = None  # a request path: once it is served, the run's time is up
        # Where the clock then jumps to: by default past the deadline for Druid calls but not yet the one
        # for sending to Gundi, as in a run where the last read comes in near the end.
        self.clock_jumps_to = handlers.settings.MAX_ACTION_EXECUTION_TIME - (
            handlers.STOP_STARTING_DEVICES_BEFORE_LIMIT_SECONDS + handlers.STOP_SENDING_BEFORE_LIMIT_SECONDS) / 2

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
        if path == self.time_runs_out_after:
            self.clock = self.clock_jumps_to
        if (status := self._failure(path)) is not None:
            if isinstance(status, Exception):
                raise status  # e.g. a dropped connection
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
        if self.ignore_cursor:
            return httpx.Response(200, json=fixes[:limit])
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

    def device_state(self, integration, device_id):
        return self.values.get((str(integration.id), "pull_observations", f"device:{device_id}"), {})

    def cursors(self, integration, device_id):
        """The cursor of each kind for a device, by its Druid id."""
        return {kind: value["cursor"] for kind, value in self.device_state(integration, device_id).items()
                if value.get("cursor")}


# Fixtures

@pytest.fixture(autouse=True)
def no_retry_waits():
    stamina.set_testing(True, attempts=3)
    yield
    stamina.set_testing(False)


@pytest.fixture
def druid(mocker):
    fake = FakeDruid()
    mocker.patch.object(handlers, "_clock", side_effect=lambda: fake.clock)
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


def before(timestamp):
    """The time a page is asked from to re-read the fixes at a cursor: just before it (Druid's cursor is exclusive)."""
    return handlers._just_before(timestamp)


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
        "subject_type": "birds",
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
            "survive": 0,
            "survive_time": None,
        },
    }]
    assert list(observations(sent)[0]["additional"]) == [
        "source", "timestamp", "latitude", "longitude", "hdop", "vdop", "battery_voltage", "speed",
        "signal_strength", "firmware", "battery_power", "temperature", "battery_level",
        "survive", "survive_time"]
    assert state.cursors(integration, "61a0c3") == {"GPS": "2026-12-01T10:00:00.000Z"}
    assert result == {"devices": 1, "observations_sent": 1, "observations_rejected": 0, "observations_held": 0,
                      "devices_skipped": 0, "devices_left_for_next_run": 0, "devices_partly_read": 0}
    assert warning_titles(warnings) == []


@pytest.mark.parametrize("configured, expected", [(None, None), ("", None), ("   ", None), (" cape_vulture ", "cape_vulture")])
def test_pull_config_subject_type_is_empty_unless_set(configured, expected):
    data = {} if configured is None else {"subject_type": configured}

    assert PullObservationsConfig.parse_obj(data).subject_type == expected


def test_pull_config_schema_allows_empty_subject_type():
    schema = json.loads(PullObservationsConfig.schema_json())

    assert schema["properties"]["subject_type"]["type"] == ["string", "null"]


@pytest.mark.asyncio
async def test_observations_carry_the_configured_subject_type(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    druid.add_fix("argos_location", "a1", ts(1))

    await pull(integration, subject_type="cape_vulture")

    assert [o["subject_type"] for o in observations(sent)] == ["cape_vulture", "cape_vulture"]


def test_type_description_defaults_to_the_portal_text():
    from app import settings

    assert settings.INTEGRATION_TYPE_DESCRIPTION == "Bird and wildlife locations, battery and temperature from Druid tags."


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
    # Asked from just before each cursor, as Druid leaves out fixes at the time asked for.
    assert ("GET", f"/api/v2/gps/device/a1/page/{before(ts(0, 10))}") in druid.requests
    assert ("GET", f"/api/v2/argos_location/device/a1/page/{before(ts(0, 8))}") in druid.requests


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
    mocker.patch.object(client, "PAGE_SIZE", 3)  # each page re-reads the fix at the cursor, then two new
    mocker.patch.object(handlers, "MAX_FIX_PAGES", 2)
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    await pull(integration)
    for minute in range(1, 8):
        druid.add_fix("gps", "a1", ts(minute))
    sent.reset_mock()

    result = await pull(integration)
    assert times(sent) == [ts(1), ts(2), ts(3), ts(4)]
    assert result["devices_partly_read"] == 1  # the page cap left fixes for the next run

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
    assert [additional[k] for k in ("battery_level", "temperature", "survive", "survive_time")] == [None] * 4


def forbidden_key(integration, kind, device_id):
    return (str(integration.id), "pull_observations", f"__forbidden_fixes_reported__:{kind}:{device_id}")


def forget_reported(state):
    """As if REPORT_FORBIDDEN_FIXES_EVERY_SECONDS had passed: the report keys expired."""
    for key in [key for key in state.values if key[2].startswith("__forbidden_fixes_reported__:")]:
        del state.values[key]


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
    assert warning_titles(warnings) == [
        "GPS fixes of 1 of 2 devices checked are not pulled: the Ecotopia account may not read them (HTTP 403)"]
    assert warnings.call_args.kwargs["data"] == {
        "fix_kind": "GPS",
        "status_code": 403,
        "devices_reported": 1,
        "devices_refused_this_run": 1,
        "devices_checked_this_run": 2,
        "devices_on_account": 2,
        "devices": ["a1"],
        "action": "Give the Ecotopia account access to these devices' GPS fixes, or ignore this if GPS isn't used.",
        "reported": "once every 24 h per device, and on the run that first finds it refused",
    }
    assert warnings.call_args.kwargs["level"].name == "WARNING"
    assert state.values[forbidden_key(integration, "GPS", "a1")] == {"ttl_seconds": 24 * 3600}


@pytest.mark.asyncio
async def test_forbidden_fixes_of_many_devices_are_reported_in_one_warning(druid, state, sent, warnings,
                                                                          integration):
    device_ids = [f"d{n:02}" for n in range(20)]
    for device_id in device_ids:
        druid.add_device(device_id)
        druid.add_fix("gps", device_id, ts(0))
        druid.fail(f"/api/v2/argos_location/device/{device_id}/", 403)

    result = await pull(integration)

    assert len(times(sent, kind="GPS")) == 20
    assert result["devices_skipped"] == 0
    assert warning_titles(warnings) == [
        "ARGOS fixes of 20 of 20 devices checked are not pulled: the Ecotopia account may not read them (HTTP 403)"]
    assert warnings.call_args.kwargs["data"]["devices"] == device_ids


@pytest.mark.asyncio
async def test_forbidden_fixes_are_reported_once_a_day_and_new_devices_at_once(druid, state, sent, warnings,
                                                                               integration):
    for device_id in ("a1", "b2"):
        druid.add_device(device_id)
        druid.fail(f"/api/v2/argos_location/device/{device_id}/", 403)

    await pull(integration)
    await pull(integration)

    assert warning_titles(warnings) == [
        "ARGOS fixes of 2 of 2 devices checked are not pulled: the Ecotopia account may not read them (HTTP 403)"]

    warnings.reset_mock()
    druid.add_device("c3")
    druid.fail("/api/v2/argos_location/device/c3/", 403)
    await pull(integration)

    assert warning_titles(warnings) == [
        "ARGOS fixes of 1 of 3 devices checked are not pulled: the Ecotopia account may not read them (HTTP 403); "
        "3 are refused this run, the others reported in the last 24 h"]
    assert warnings.call_args.kwargs["data"]["devices"] == ["c3"]

    warnings.reset_mock()
    forget_reported(state)
    await pull(integration)

    assert warning_titles(warnings) == [
        "ARGOS fixes of 3 of 3 devices checked are not pulled: the Ecotopia account may not read them (HTTP 403)"]


@pytest.mark.asyncio
async def test_each_refused_fix_kind_has_its_own_warning(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_device("b2")
    druid.fail("/api/v2/gps/device/a1/", 403)
    druid.fail("/api/v2/argos_location/device/a1/", 403)
    druid.fail("/api/v2/argos_location/device/b2/", 403)

    await pull(integration)

    assert warning_titles(warnings) == [
        "GPS fixes of 1 of 2 devices checked are not pulled: the Ecotopia account may not read them (HTTP 403)",
        "ARGOS fixes of 2 of 2 devices checked are not pulled: the Ecotopia account may not read them (HTTP 403)"]


def failing_state(state, mocker, method, error):
    """Make a state method fail (raise `error`, or sleep a second if it is None) for the report keys only."""
    original = getattr(state, method)

    async def failing(*args, **kwargs):
        if kwargs.get("source_id", "").startswith("__forbidden_fixes_reported__:"):
            if error is None:
                await asyncio.sleep(1)
            else:
                raise error
        return await original(*args, **kwargs)

    mocker.patch.object(state, method, side_effect=failing)


REFUSED_A1 = "ARGOS fixes of 1 of 1 device checked are not pulled: the Ecotopia account may not read them (HTTP 403)"


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["get_state", "set_if_absent"])
async def test_forbidden_fixes_are_reported_when_redis_fails(druid, state, sent, warnings, integration, mocker,
                                                             caplog, method):
    druid.add_device("a1")
    druid.fail("/api/v2/argos_location/device/a1/", 403)
    failing_state(state, mocker, method, ConnectionError("Redis is down"))

    await pull(integration)
    await pull(integration)

    assert warning_titles(warnings) == [REFUSED_A1] * 2  # reported twice rather than not at all
    # The Redis failure is logged, so the repeated warnings can be traced to it.
    assert "Redis is down" in caplog.text


@pytest.mark.asyncio
async def test_forbidden_fixes_are_reported_when_the_report_check_is_slow(druid, state, sent, warnings, integration,
                                                                          mocker):
    druid.add_device("a1")
    druid.fail("/api/v2/argos_location/device/a1/", 403)
    mocker.patch.object(handlers, "REPORT_STATE_TIMEOUT_SECONDS", 0.01)
    failing_state(state, mocker, "get_state", None)

    await pull(integration)

    assert warning_titles(warnings) == [REFUSED_A1]


@pytest.mark.asyncio
async def test_forbidden_fixes_are_reported_on_the_next_run_when_the_warning_is_not_published(
        druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.fail("/api/v2/argos_location/device/a1/", 403)
    warnings.side_effect = TimeoutError("PubSub publish timed out")

    await pull(integration)

    assert forbidden_key(integration, "ARGOS", "a1") not in state.values
    warnings.reset_mock(side_effect=True)
    await pull(integration)

    assert warning_titles(warnings) == [REFUSED_A1]


@pytest.mark.asyncio
async def test_a_report_that_runs_out_of_time_is_made_on_the_next_run(druid, state, sent, warnings, integration,
                                                                      mocker):
    druid.add_device("a1")
    druid.fail("/api/v2/argos_location/device/a1/", 403)
    mocker.patch.object(handlers, "REPORT_TIMEOUT_SECONDS", 0.01)

    async def slow_publish(**kwargs):
        await asyncio.sleep(1)

    warnings.side_effect = slow_publish

    result = await pull(integration)

    assert result["devices"] == 1  # the run still ends normally
    assert forbidden_key(integration, "ARGOS", "a1") not in state.values
    warnings.reset_mock(side_effect=True)
    await pull(integration)

    assert warning_titles(warnings) == [REFUSED_A1]


@pytest.mark.asyncio
async def test_a_run_cancelled_while_reporting_leaves_the_report_for_the_next_run(druid, state, sent, warnings,
                                                                                  integration):
    druid.add_device("a1")
    druid.fail("/api/v2/argos_location/device/a1/", 403)
    warnings.side_effect = asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        await pull(integration)

    assert forbidden_key(integration, "ARGOS", "a1") not in state.values


@pytest.mark.asyncio
async def test_fixes_that_fail_on_other_errors_are_grouped_in_one_warning_per_run(druid, state, sent, warnings,
                                                                                  integration):
    for device_id in ("a1", "b2", "c3", "d4"):
        druid.add_device(device_id)
    druid.fail("/api/v2/gps/device/b2/", 404)
    druid.fail("/api/v2/gps/device/c3/", 404)
    druid.fail("/api/v2/argos_location/device/c3/", 500)
    druid.fail("/api/v2/argos_location/device/d4/", 403)

    await pull(integration)
    await pull(integration)

    titles = warning_titles(warnings)
    # The 403 once, the other errors on every run they happen in.
    assert titles.count("ARGOS fixes of 1 of 4 devices checked are not pulled: the Ecotopia account may not read "
                        "them (HTTP 403)") == 1
    assert all(call.kwargs["level"].name == "WARNING" for call in warnings.call_args_list)
    failed = [call.kwargs for call in warnings.call_args_list if call.kwargs["title"].startswith("Could not read")]
    assert [call["title"] for call in failed] == [
        "Could not read the GPS fixes of 2 devices and the ARGOS fixes of 1 device this run; they are read "
        "again next run"] * 2
    assert failed[0]["data"] == {"devices": 2, "errors": [
        {"fix_kind": "GPS", "status_code": 404, "error": "Druid rejected the GPS fixes request: HTTP 404",
         "devices": ["b2", "c3"]},
        {"fix_kind": "ARGOS", "status_code": 500, "error": "Druid rejected the ARGOS fixes request: HTTP 500",
         "devices": ["c3"]},
    ]}


@pytest.mark.asyncio
async def test_other_errors_are_reported_before_the_403s_so_a_slow_redis_does_not_lose_them(
        druid, state, sent, warnings, integration, mocker):
    druid.add_device("a1")
    druid.add_device("b2")
    druid.fail("/api/v2/argos_location/device/a1/", 403)
    druid.fail("/api/v2/gps/device/b2/", 500)
    mocker.patch.object(handlers, "REPORT_TIMEOUT_SECONDS", 0.05)
    failing_state(state, mocker, "get_state", None)  # the 403 check outlasts the report's time

    await pull(integration)

    assert warning_titles(warnings) == [
        "Could not read the GPS fixes of 1 device this run; they are read again next run: "
        "Druid rejected the GPS fixes request: HTTP 500"]


@pytest.mark.asyncio
async def test_a_run_in_which_no_device_can_read_any_fixes_fails(druid, state, sent, warnings, integration):
    for device_id in ("a1", "b2"):
        druid.add_device(device_id)
        druid.fail(f"/api/v2/argos_location/device/{device_id}/", 403)
    druid.fail("/api/v2/gps/device/a1/", 403)
    druid.fail("/api/v2/gps/device/b2/", 500)

    with pytest.raises(handlers.IntegrationBadResponseError, match="Every device this run reached failed"):
        await pull(integration)

    # The refused and failed fixes were still reported.
    assert len(warning_titles(warnings)) == 3


@pytest.mark.asyncio
async def test_an_error_without_a_status_is_reported_with_a_null_status_code(druid, state, sent, warnings,
                                                                             integration):
    druid.add_device("a1")
    druid.fail("/api/v2/gps/device/a1/", httpx.ReadTimeout("timed out"))

    await pull(integration)

    [error] = warnings.call_args.kwargs["data"]["errors"]
    assert error["status_code"] is None
    assert error["devices"] == ["a1"]


@pytest.mark.asyncio
async def test_skipped_fixes_are_reported_when_the_run_then_fails(druid, state, sent, warnings, integration,
                                                                  mocker):
    mocker.patch.object(handlers, "DEVICE_CONCURRENCY", 1)
    for device_id in ("a1", "b2"):
        druid.add_device(device_id)
    druid.fail("/api/v2/argos_location/device/a1/", 403)
    druid.fail("/api/v2/device/id/b2", 429)

    with pytest.raises(handlers.IntegrationRateLimitError):
        await pull(integration)

    assert ("ARGOS fixes of 1 of 2 devices checked are not pulled: the Ecotopia account may not read them "
            "(HTTP 403)") in warning_titles(warnings)


@pytest.mark.asyncio
async def test_a_failing_device_is_skipped_with_a_warning_and_the_others_are_sent(druid, state, sent, warnings,
                                                                                integration):
    for device_id in ("a1", "b2", "c3"):
        druid.add_device(device_id)
        druid.add_fix("gps", device_id, ts(0))
    druid.fail("/api/v2/gps/device/b2/", 500)
    druid.fail("/api/v2/argos_location/device/b2/", 500)

    result = await pull(integration)

    assert sorted(o["source"] for o in observations(sent)) == ["a1", "c3"]
    assert result["devices_skipped"] == 1
    assert warning_titles(warnings) == [
        "Could not read the GPS fixes of 1 device and the ARGOS fixes of 1 device this run; they are read "
        "again next run"]
    errors = warnings.call_args.kwargs["data"]["errors"]
    assert [(error["fix_kind"], error["devices"]) for error in errors] == [("GPS", ["b2"]), ("ARGOS", ["b2"])]
    assert all(call.kwargs["level"].name == "WARNING" for call in warnings.call_args_list)


@pytest.mark.asyncio
async def test_devices_sent_before_a_failing_one_are_not_sent_again(druid, state, sent, warnings, integration):
    for device_id in ("a1", "b2"):
        druid.add_device(device_id)
        druid.add_fix("gps", device_id, ts(0))
    druid.fail("/api/v2/gps/device/b2/", 500)
    await pull(integration)
    sent.reset_mock()

    await pull(integration)

    assert "a1" not in [o["source"] for o in observations(sent)]


@pytest.mark.asyncio
async def test_a_run_where_every_device_fails_is_an_error(druid, state, sent, warnings, integration):
    for device_id in ("a1", "b2"):
        druid.add_device(device_id)
    druid.fail("/api/v2/gps/", 500)
    druid.fail("/api/v2/argos_location/", 500)

    with pytest.raises(IntegrationBadResponseError, match="Every device this run reached failed"):
        await pull(integration)


@pytest.mark.asyncio
async def test_server_errors_are_retried(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    druid.fail("/api/v2/device/id/a1", 503, None)
    druid.details["a1"] = {"survive": 1}

    await pull(integration)

    assert observations(sent)[0]["additional"]["survive"] == 1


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

    # Only the start of the device's first window is saved, so the next run sends that window again.
    assert state.cursors(integration, "a1") == {"GPS": before(ts(0))}
    sent.side_effect = None
    sent.reset_mock()
    await pull(integration)
    assert times(sent) == [ts(0)]
    assert state.cursors(integration, "a1") == {"GPS": ts(0)}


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
    druid.time_runs_out_after = "/api/v2/gps/device/a1/page/"

    result = await pull(integration)

    assert [o["source"] for o in observations(sent)] == ["a1"]
    assert result["devices_left_for_next_run"] == 2
    assert result["devices_partly_read"] == 1  # a1's ARGOS fixes wait for the next run
    # a1 was cut off partway (its ARGOS fixes), so the next run starts with it.
    assert state.values[(str(integration.id), "pull_observations", handlers.RESUME_SOURCE_ID)] == {"device": "a1"}

    druid.clock, druid.time_runs_out_after = 0.0, None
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


@pytest.mark.asyncio
async def test_a_slow_device_stops_reading_pages_at_the_deadline_and_resumes_next_run(druid, state, sent, warnings,
                                                                                    integration, mocker):
    mocker.patch.object(client, "PAGE_SIZE", 3)  # each page re-reads the fix at the cursor, then two new
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    await pull(integration)
    for minute in range(1, 6):
        druid.add_fix("gps", "a1", ts(minute))
    sent.reset_mock()
    druid.time_runs_out_after = f"/api/v2/gps/device/a1/page/{before(ts(0))}"

    result = await pull(integration)

    assert times(sent) == [ts(1), ts(2)]
    assert state.cursors(integration, "a1")["GPS"] == ts(2)
    assert result["devices_partly_read"] == 1
    assert ("GET", f"/api/v2/gps/device/a1/page/{before(ts(2))}") not in druid.requests
    assert any("with fixes left to read" in title for title in warning_titles(warnings))

    druid.clock, druid.time_runs_out_after = 0.0, None
    sent.reset_mock()
    await pull(integration)
    assert times(sent) == [ts(3), ts(4), ts(5)]


@pytest.mark.asyncio
async def test_argos_waits_for_the_next_run_when_time_is_up_after_gps(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    druid.add_fix("argos_location", "a1", ts(1))
    druid.time_runs_out_after = "/api/v2/gps/device/a1/page/"

    await pull(integration)

    assert times(sent) == [ts(0)]
    assert state.cursors(integration, "a1") == {"GPS": ts(0)}


@pytest.mark.asyncio
async def test_no_credential_reaches_warnings_or_the_activity_log(druid, state, sent, warnings, integration,
                                                                 activity, caplog):
    for device_id in ("a1", "b2"):
        druid.add_device(device_id)
        druid.add_fix("gps", device_id, ts(0))
    druid.fail("/api/v2/device/id/b2", 500)
    druid.fail("/api/v2/argos_location/device/a1/", 403)
    secrets = ["s3cret", client.hash_password("ranger1", "s3cret"), "tok-1"]

    await pull(integration)

    assert warnings.call_args_list, "expected warnings to inspect"
    logged = " ".join(str(call) for call in warnings.call_args_list + activity.call_args_list) + caplog.text
    assert not [secret for secret in secrets if secret in logged]


@pytest.mark.asyncio
async def test_wrong_credentials_leave_no_password_in_the_activity_log(druid, state, sent, warnings, integration,
                                                                       activity, caplog):
    druid.refuse_login = True
    druid.add_device("a1")

    with pytest.raises(IntegrationAuthError):
        await pull(integration)

    assert activity.call_args_list, "expected the activity logger to report the error"
    logged = " ".join(str(call) for call in activity.call_args_list) + caplog.text
    assert "s3cret" not in logged
    assert client.hash_password("ranger1", "s3cret") not in logged


# Exact feature examples

@pytest.mark.asyncio
async def test_survive_values_are_kept_as_druid_sent_them(druid, state, sent, warnings, integration):
    # Placeholders are filtered from status_device and status_env only, as in v1.
    druid.add_device("a1", detail={"survive": -99999, "survive_time": -99999})
    druid.add_fix("gps", "a1", ts(0))
    await pull(integration)
    additional = observations(sent)[0]["additional"]
    assert additional["survive"] == -99999
    assert additional["survive_time"] == -99999


@pytest.mark.asyncio
@pytest.mark.parametrize("served, is_sent", [
    ({"timestamp": "2026-12-01T09:59:59.000Z", "latitude": 1.0, "longitude": 1.0}, False),  # before the cursor
    ({"timestamp": "2026-12-01T10:00:00.000Z", "latitude": -1.29, "longitude": 36.82}, False),  # the same fix again
    ({"timestamp": "2026-12-01T10:00:00.000Z", "latitude": -1.29, "longitude": 36.82, "hdop": 3},
     False),  # the same fix, with a value Druid filled in later
    ({"timestamp": "2026-12-01T10:00:00.000Z", "latitude": 1.0, "longitude": 1.0}, True),  # another fix at that time
    ({"timestamp": "2026-12-01T10:00:00.001Z", "latitude": 1.0, "longitude": 1.0}, True),  # after the cursor
])
async def test_fixes_at_or_before_the_cursor_are_never_sent_again(druid, state, sent, warnings, integration,
                                                                  served, is_sent):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", "2026-12-01T10:00:00.000Z")
    await pull(integration)
    sent.reset_mock()
    druid.ignore_cursor = True
    druid.fixes["gps"]["a1"] = [served]

    await pull(integration)

    assert times(sent) == ([served["timestamp"]] if is_sent else [])


# Review fixes

@pytest.mark.asyncio
async def test_no_fix_page_is_requested_once_time_is_up(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    druid.time_runs_out_after = "/api/v2/device/id/a1"  # the device's status call takes the last of the time

    result = await pull(integration)

    assert not [path for _, path in druid.requests if "/page/" in path and "device/page" not in path]
    assert result["devices_partly_read"] == 1


@pytest.mark.asyncio
async def test_the_resume_point_is_saved_when_the_run_fails(druid, state, sent, warnings, integration, mocker):
    mocker.patch.object(handlers, "DEVICE_CONCURRENCY", 1)
    for device_id in ("a1", "b2", "c3"):
        druid.add_device(device_id)
    druid.fail("/api/v2/device/id/b2", 429)

    with pytest.raises(handlers.IntegrationRateLimitError):
        await pull(integration)

    # b2 was cut off by the failure, so the next run starts with it rather than after it.
    assert state.values[(str(integration.id), "pull_observations", handlers.RESUME_SOURCE_ID)] == {"device": "b2"}


@pytest.mark.asyncio
@pytest.mark.parametrize("inclusive", [False, True], ids=["druid", "inclusive"])
async def test_fixes_sharing_the_cursor_timestamp_across_pages_are_all_sent_once(druid, state, sent, warnings,
                                                                                integration, mocker, inclusive):
    mocker.patch.object(client, "PAGE_SIZE", 2)
    druid.inclusive_cursor = inclusive  # Druid's own cursor is exclusive
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    await pull(integration)
    druid.add_fix("gps", "a1", ts(1))
    druid.add_fix("gps", "a1", ts(2), lat=1.0)
    druid.add_fix("gps", "a1", ts(2), lat=2.0)  # same time, a different fix
    sent.reset_mock()

    await pull(integration)

    assert sorted((o["additional"]["timestamp"], o["location"]["lat"]) for o in observations(sent)) == [
        (ts(1), -1.29), (ts(2), 1.0), (ts(2), 2.0)]
    sent.reset_mock()
    await pull(integration)
    assert observations(sent) == []


@pytest.mark.asyncio
async def test_a_run_makes_its_druid_calls_on_one_http_client(druid, state, sent, warnings, integration, mocker):
    for device_id in ("a1", "b2", "c3"):
        druid.add_device(device_id)
        druid.add_fix("gps", device_id, ts(0))
    druid.fail("/api/v2/device/id/b2", httpx.RemoteProtocolError("Server disconnected"), None)  # a stale connection
    created = mocker.patch.object(httpx, "AsyncClient", wraps=httpx.AsyncClient)

    result = await pull(integration)

    assert created.call_count == 1  # not one per request
    assert len(druid.requests) == 1 + 1 + 3 * 3 + 1  # login, devices, (detail, GPS, ARGOS) each, b2's retry
    assert result["observations_sent"] == 3  # the dropped connection was retried, not a skipped device
    assert result["devices_skipped"] == 0


@pytest.mark.asyncio
async def test_devices_sharing_a_name_keep_separate_cursors(druid, state, sent, warnings, integration):
    druid.add_device("1", uuid_="X")
    druid.add_device("X")  # no uuid, so also named X
    druid.add_fix("gps", "1", ts(10))
    druid.add_fix("gps", "X", ts(0))
    await pull(integration)
    druid.add_fix("gps", "X", ts(5))
    sent.reset_mock()

    await pull(integration)

    assert times(sent) == [ts(5)]  # not dropped as older than the other device's cursor
    assert state.cursors(integration, "1") == {"GPS": ts(10)}
    assert state.cursors(integration, "X") == {"GPS": ts(5)}
    assert any("2 devices share the name X" in title for title in warning_titles(warnings))


@pytest.mark.asyncio
async def test_observations_sent_counts_pages_sent_before_a_device_fails(druid, state, sent, warnings, integration,
                                                                         mocker):
    mocker.patch.object(client, "PAGE_SIZE", 3)  # each page re-reads the fix at the cursor, then two new
    for device_id in ("a1", "b2"):
        druid.add_device(device_id)
        druid.add_fix("gps", device_id, ts(0))
    await pull(integration)
    for minute in range(1, 6):
        druid.add_fix("gps", "a1", ts(minute))
    druid.fail(f"/api/v2/gps/device/a1/page/{before(ts(2))}", 500)
    druid.fail("/api/v2/argos_location/device/a1/", 500)
    sent.reset_mock()

    result = await pull(integration)

    assert result["devices_skipped"] == 1
    assert result["observations_sent"] == len(observations(sent)) == 2  # a1's first page, sent before the 500


@pytest.mark.asyncio
@pytest.mark.parametrize("inclusive", [False, True], ids=["druid", "inclusive"])
async def test_a_full_page_at_the_cursor_timestamp_is_stepped_past(druid, state, sent, warnings, integration, mocker,
                                                                  inclusive):
    mocker.patch.object(client, "PAGE_SIZE", 2)
    druid.inclusive_cursor = inclusive  # Druid's own cursor is exclusive
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    await pull(integration)
    for lat in (1.0, 2.0, 3.0):
        druid.add_fix("gps", "a1", ts(1), lat=lat)  # more fixes at one time than a page holds
    druid.add_fix("gps", "a1", ts(2))
    sent.reset_mock()

    await pull(integration)

    # The third fix at ts(1) is beyond what Druid's time-based paging can reach; the fix after it is not.
    assert [(o["additional"]["timestamp"], o["location"]["lat"]) for o in observations(sent)] == [
        (ts(1), 1.0), (ts(1), 2.0), (ts(2), -1.29)]
    assert state.cursors(integration, "a1")["GPS"] == ts(2)
    assert any("fixes at 2026-12-01T10:01:00.000Z" in title for title in warning_titles(warnings))

    sent.reset_mock()
    druid.add_fix("gps", "a1", ts(3))
    await pull(integration)
    assert times(sent) == [ts(3)]


@pytest.mark.asyncio
async def test_a_full_page_older_than_the_cursor_leaves_the_device_for_later(druid, state, sent, warnings,
                                                                             integration, mocker):
    mocker.patch.object(client, "PAGE_SIZE", 2)
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(5))
    await pull(integration)
    druid.ignore_cursor = True
    druid.fixes["gps"]["a1"] = [{"timestamp": ts(1), "latitude": 1.0, "longitude": 1.0},
                                {"timestamp": ts(2), "latitude": 1.0, "longitude": 1.0}]
    sent.reset_mock()

    result = await pull(integration)

    assert observations(sent) == []
    assert state.cursors(integration, "a1")["GPS"] == ts(5)
    assert result["devices_partly_read"] == 1
    assert any("Can't read device a1's GPS fixes" in title for title in warning_titles(warnings))


@pytest.mark.parametrize("stamp, after", [
    ("2026-12-01T10:00:00.000Z", "2026-12-01T10:00:00.001Z"),
    ("2026-12-01T10:00:59.999Z", "2026-12-01T10:01:00.000Z"),
    ("2026-12-01T10:00:00Z", "2026-12-01T10:00:00.001Z"),  # never a whole second past fixes inside it
    ("2026-12-01 10:00:00.5", "2026-12-01 10:00:00.501"),
    ("2026-12-01T10:00:00.123456+02:00", "2026-12-01T10:00:00.123457+02:00"),
    ("2026-12-01T10:00:00.123456789Z", None),  # finer than Python can step
    ("1733047200", None),
    (1733047200, None),  # a number, which parses as a time but can't be written back
    ("not a time", None),
])
def test_just_after_steps_a_druid_timestamp_by_a_millisecond_or_finer(stamp, after):
    assert handlers._just_after(stamp) == after


@pytest.mark.asyncio
async def test_no_batch_is_sent_past_the_send_deadline_and_the_rest_follow_next_run(druid, state, sent, warnings,
                                                                                    integration, mocker):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 2)
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    await pull(integration)
    for minute in range(1, 6):
        druid.add_fix("gps", "a1", ts(minute))
    sent.reset_mock()

    async def first_send_takes_the_rest_of_the_time(**kwargs):
        druid.clock = 1e9
        return {}
    sent.side_effect = first_send_takes_the_rest_of_the_time

    result = await pull(integration)

    assert times(sent) == [ts(1), ts(2)]
    assert state.cursors(integration, "a1")["GPS"] == ts(2)  # saved after the batch Gundi accepted
    assert result["devices_partly_read"] == 1

    await state.delete_state(str(integration.id), "pull_observations", source_id=handlers.RUN_LOCK_SOURCE_ID)
    druid.clock, sent.side_effect = 0.0, None
    sent.reset_mock()
    await pull(integration)
    assert times(sent) == [ts(3), ts(4), ts(5)]


@pytest.mark.asyncio
async def test_a_cursor_saved_under_the_device_name_is_moved_to_its_id(druid, state, sent, warnings, integration):
    druid.inclusive_cursor = True
    druid.add_device("61a0c3", uuid_="2210534")
    for minute in range(3):
        druid.add_fix("gps", "61a0c3", ts(minute))
    old_key = (str(integration.id), "pull_observations", "2210534")
    state.values[old_key] = {"GPS": ts(1)}  # as the first version of the action saved it

    await pull(integration)

    assert times(sent) == [ts(2)]  # the fix at the old cursor counts as read, as it did then
    assert state.cursors(integration, "61a0c3") == {"GPS": ts(2)}
    assert old_key not in state.values


@pytest.mark.asyncio
async def test_a_cursor_saved_under_a_shared_name_is_not_taken(druid, state, sent, warnings, integration):
    for device_id in ("a1", "b2"):
        druid.add_device(device_id, uuid_="X")
        druid.add_fix("gps", device_id, ts(0))
    old_key = (str(integration.id), "pull_observations", "X")
    state.values[old_key] = {"GPS": ts(1)}

    await pull(integration)

    # Both start as new devices: the shared cursor could be past fixes of either that were never read.
    assert times(sent) == [ts(0), ts(0)]
    assert state.cursors(integration, "a1") == state.cursors(integration, "b2") == {"GPS": ts(0)}
    assert old_key not in state.values


@pytest.mark.asyncio
async def test_a_token_refused_past_the_deadline_is_not_renewed(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    path = "/api/v2/gps/device/a1/page/"
    druid.time_runs_out_after = path
    druid.fail(path, 401)

    result = await pull(integration)

    assert druid.logins == 1  # the run's own login, and no renewal
    assert [p for _, p in druid.requests].count(path) == 1
    assert result["devices_partly_read"] == 1
    assert result["devices_skipped"] == 0


def test_deadlines_keep_the_full_margins_under_the_default_limit():
    limit = handlers.settings.MAX_ACTION_EXECUTION_TIME
    assert handlers._deadlines(100.0) == (100.0 + limit - handlers.STOP_STARTING_DEVICES_BEFORE_LIMIT_SECONDS,
                                          100.0 + limit - handlers.STOP_SENDING_BEFORE_LIMIT_SECONDS)


def test_deadlines_fit_in_a_short_limit(mocker):
    mocker.patch.object(handlers.settings, "MAX_ACTION_EXECUTION_TIME", 120)
    stop_reading, stop_sending = handlers._deadlines(0.0)
    assert stop_reading == 60.0  # half the limit left for pulling
    assert stop_reading < stop_sending < 120


@pytest.mark.asyncio
async def test_a_short_limit_still_pulls(druid, state, sent, warnings, integration, mocker):
    mocker.patch.object(handlers.settings, "MAX_ACTION_EXECUTION_TIME", 120)
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))

    result = await pull(integration)

    assert times(sent) == [ts(0)]
    assert result["devices_left_for_next_run"] == 0


def test_batches_are_cut_only_where_the_timestamp_changes(mocker):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 2)
    items = [(t, f"fp{i}", {}) for i, t in enumerate([1, 2, 2, 2, 3, 4])]
    assert [[t for t, _, _ in batch] for batch in handlers._batches(items)] == [[1, 2, 2, 2], [3, 4]]


@pytest.mark.asyncio
async def test_a_fix_repeated_on_one_page_is_sent_once(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    await pull(integration)
    druid.add_fix("gps", "a1", ts(1))
    druid.add_fix("gps", "a1", ts(1))  # Druid returns the same fix twice
    sent.reset_mock()

    result = await pull(integration)

    assert times(sent) == [ts(1)]
    assert result["observations_sent"] == 1


def _rejects_where(rejected, status):
    async def send(observations, **kwargs):
        if any(rejected(o) for o in observations):
            raise GundiAPIError(status, "rejected")
        return {}
    return send


def _rejects(source, status):
    return _rejects_where(lambda o: o["source"] == source, status)


@pytest.mark.asyncio
async def test_a_batch_gundi_rejects_whole_is_held_then_skipped_after_a_day(druid, state, sent, warnings, integration,
                                                                           mocker):
    mocker.patch.object(handlers, "DEVICE_CONCURRENCY", 1)
    for device_id in ("a1", "b2"):
        druid.add_device(device_id)
        druid.add_fix("gps", device_id, ts(0))
    druid.add_fix("argos_location", "a1", ts(0))
    sent.side_effect = _rejects_where(lambda o: o["source"] == "a1" and o["additional"]["source"] == "GPS", 422)

    result = await pull(integration)

    # Gundi took a1's ARGOS fix and b2's GPS fix, but nothing of a1's GPS batch: it is held, not dropped.
    assert result["observations_held"] == 1
    assert result["observations_rejected"] == 0
    assert result["observations_sent"] == 2
    assert state.cursors(integration, "a1") == {"GPS": before(ts(0)), "ARGOS": ts(0)}  # GPS: its window start
    assert any(title.startswith("Gundi rejected 1 of 1 new GPS observations of device a1")
               for title in warning_titles(warnings))

    sent.reset_mock()
    with pytest.raises(GundiAPIError):  # only a1's held batch is new, and Gundi accepts nothing: the run fails
        await pull(integration)
    assert [o["source"] for o in observations(sent)] == ["a1"]  # sent again, rejected again

    state.device_state(integration, "a1")["GPS"]["held_since"] -= handlers.SKIP_HELD_BATCH_AFTER_SECONDS
    sent.reset_mock()
    result = await pull(integration)

    assert result["observations_rejected"] == 1
    assert state.cursors(integration, "a1") == {"GPS": ts(0), "ARGOS": ts(0)}
    assert any("skipped, as rejected for 24 h" in title for title in warning_titles(warnings))
    sent.reset_mock()
    await pull(integration)
    assert observations(sent) == []


@pytest.mark.asyncio
async def test_a_held_first_window_is_sent_again_with_the_fixes_that_came_in_meanwhile(druid, state, sent, warnings,
                                                                                      integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    sent.side_effect = _rejects_where(lambda o: True, 422)
    with pytest.raises(GundiAPIError):
        await pull(integration, latest_fixes_for_new_devices=1)
    druid.add_fix("gps", "a1", ts(1))  # a newer fix would push the held one out of a fresh latest window
    sent.side_effect = None
    sent.reset_mock()

    await pull(integration, latest_fixes_for_new_devices=1)

    assert times(sent) == [ts(0), ts(1)]  # the held fix is retried, not skipped, well inside the hold
    assert state.cursors(integration, "a1") == {"GPS": ts(1)}


@pytest.mark.asyncio
async def test_no_gundi_request_starts_after_send_by(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    for minute in range(200):
        druid.add_fix("gps", "a1", ts(minute % 60, hour=10 + minute // 60))
    started_at = []

    async def send(observations, **kwargs):
        started_at.append(druid.clock)
        if len(started_at) == 1:
            raise GundiAPIError(422, "rejected")  # the whole batch: it is split in two
        if len(started_at) == 2:
            druid.clock = handlers.settings.MAX_ACTION_EXECUTION_TIME  # the first half takes the time left
        return {}
    sent.side_effect = send
    _, send_by = handlers._deadlines(0.0)

    result = await pull(integration, latest_fixes_for_new_devices=200)

    assert [at for at in started_at if at >= send_by] == []  # the second half waits for the next run
    assert result["devices_partly_read"] == 1
    assert state.cursors(integration, "a1") == {"GPS": before(ts(0))}  # the batch is sent whole next run
    druid.clock = 0.0
    sent.side_effect = None
    sent.reset_mock()
    await pull(integration, latest_fixes_for_new_devices=200)
    assert len(observations(sent)) == 200


@pytest.mark.asyncio
async def test_a_kind_gundi_refuses_is_held_while_the_other_is_accepted(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    druid.add_fix("argos_location", "a1", ts(0))
    sent.side_effect = _rejects_where(lambda o: o["additional"]["source"] == "ARGOS", 422)

    result = await pull(integration)

    # Gundi accepting GPS says nothing about ARGOS data, so the ARGOS fixes are not dropped.
    assert result["observations_sent"] == 1
    assert result["observations_held"] == 1
    assert state.cursors(integration, "a1") == {"GPS": ts(0), "ARGOS": before(ts(0))}  # ARGOS: its window start


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [413, 422])
async def test_a_rejected_request_is_split_down_to_the_observations_gundi_refuses(druid, state, sent, warnings,
                                                                                  integration, mocker, status):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 2)
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    await pull(integration)
    for lat in (1.0, 2.0, 3.0, 4.0, 5.0):
        druid.add_fix("gps", "a1", ts(1), lat=lat)  # one timestamp, so one batch
    sent.reset_mock()
    sent.side_effect = _rejects_where(lambda o: o["location"]["lat"] == 3.0, status)

    result = await pull(integration)

    # [3.0, 4.0] is rejected, so it is split; only the observation still rejected on its own is skipped,
    # at once, as the rest of its batch was accepted.
    assert [len(call.kwargs["observations"]) for call in sent.call_args_list] == [2, 2, 1, 1, 1]
    assert result["observations_sent"] == 4
    assert result["observations_rejected"] == 1
    assert state.cursors(integration, "a1") == {"GPS": ts(1)}


@pytest.mark.asyncio
async def test_a_run_in_which_gundi_rejects_everything_fails_with_gundis_error(druid, state, sent, warnings,
                                                                              integration):
    for device_id in ("a1", "b2"):
        druid.add_device(device_id)
        druid.add_fix("gps", device_id, ts(0))
    await pull(integration)
    for device_id in ("a1", "b2"):
        druid.add_fix("gps", device_id, ts(1))
    sent.side_effect = _rejects_where(lambda o: True, 400)

    with pytest.raises(GundiAPIError, match="HTTP 400"):
        await pull(integration)

    # Nothing was skipped: the fault may be Gundi's, so the fixes are sent once Gundi takes them again.
    assert state.cursors(integration, "a1") == state.cursors(integration, "b2") == {"GPS": ts(0)}

    await state.delete_state(str(integration.id), "pull_observations", source_id=handlers.RUN_LOCK_SOURCE_ID)
    sent.reset_mock()
    sent.side_effect = None
    await pull(integration)
    assert times(sent) == [ts(1), ts(1)]


@pytest.mark.asyncio
async def test_a_warning_that_cant_be_published_does_not_fail_the_run(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    druid.fail("/api/v2/device/id/a1", 500)  # leads to a warning
    warnings.side_effect = TimeoutError("PubSub publish timed out")

    result = await pull(integration)

    assert times(sent) == [ts(0)]
    assert result["devices_skipped"] == 0
    assert warnings.called


@pytest.mark.asyncio
async def test_old_state_without_a_readable_cursor_is_deleted(druid, state, sent, warnings, integration):
    druid.add_device("a1", uuid_="2210534")
    druid.add_fix("gps", "a1", ts(0))
    old_key = (str(integration.id), "pull_observations", "2210534")
    state.values[old_key] = {"GPS": None}

    await pull(integration)

    assert times(sent) == [ts(0)]  # a new device
    assert old_key not in state.values


@pytest.mark.asyncio
async def test_gundi_refusing_the_integration_still_fails_the_run(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    sent.side_effect = _rejects("a1", 401)

    with pytest.raises(GundiAPIError):
        await pull(integration)


@pytest.mark.asyncio
async def test_one_kind_failing_does_not_hold_back_the_other(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("argos_location", "a1", ts(0))
    druid.fail("/api/v2/gps/device/a1/", 404)

    result = await pull(integration)

    assert times(sent, kind="ARGOS") == [ts(0)]
    assert result["devices_skipped"] == 0
    assert warning_titles(warnings) == [
        "Could not read the GPS fixes of 1 device this run; they are read again next run: "
        "Druid rejected the GPS fixes request: HTTP 404"]


@pytest.mark.asyncio
async def test_fixes_are_sent_without_status_when_the_device_detail_fails(druid, state, sent, warnings, integration):
    druid.add_device("a1", detail={"status_env": {"battery_power": 84}})
    druid.add_fix("gps", "a1", ts(0))
    druid.fail("/api/v2/device/id/a1", 500)

    result = await pull(integration)

    assert times(sent) == [ts(0)]
    assert "battery_power" not in observations(sent)[0]["additional"]
    assert result["devices_skipped"] == 0
    assert any(title.startswith("Sending device a1's fixes without its status") for title in warning_titles(warnings))


@pytest.mark.asyncio
async def test_a_run_whose_reached_devices_all_fail_is_an_error_even_with_devices_left(druid, state, sent, warnings,
                                                                                       integration, mocker):
    mocker.patch.object(handlers, "DEVICE_CONCURRENCY", 1)
    for device_id in ("a1", "b2", "c3"):
        druid.add_device(device_id)
    druid.fail("/api/v2/gps/device/a1/", 500)
    druid.fail("/api/v2/argos_location/device/a1/", 500)
    druid.time_runs_out_after = "/api/v2/argos_location/device/a1/page/"

    with pytest.raises(IntegrationBadResponseError, match=r"Every device this run reached failed \(1 of 3\)"):
        await pull(integration)


@pytest.mark.asyncio
async def test_cancelled_workers_unwind_before_the_resume_point_is_saved(druid, state, sent, warnings, integration,
                                                                         mocker):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    order, sending = [], asyncio.Event()

    async def hang(**kwargs):
        sending.set()
        try:
            await asyncio.sleep(3600)
        finally:
            await asyncio.sleep(0)  # unwinding takes a moment
            order.append("worker unwound")
    sent.side_effect = hang
    save = handlers._ObservationsPuller._save_resume_point

    async def recording_save(self, *args):
        order.append("resume point saved")
        await save(self, *args)
    mocker.patch.object(handlers._ObservationsPuller, "_save_resume_point", recording_save)

    run = asyncio.ensure_future(pull(integration))
    await sending.wait()
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run

    assert order == ["worker unwound", "resume point saved"]


def test_the_short_limit_warning_is_logged_once(mocker, caplog):
    mocker.patch.object(handlers.settings, "MAX_ACTION_EXECUTION_TIME", 97)
    handlers._warn_short_limit.cache_clear()
    for _ in range(3):
        handlers._deadlines(0.0)
    assert sum("is short for a pull" in record.message for record in caplog.records) == 1


@pytest.mark.asyncio
async def test_requests_too_large_are_split_until_gundi_takes_them(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    await pull(integration)
    for minute in range(1, 5):
        druid.add_fix("gps", "a1", ts(minute))
    sent.reset_mock()

    async def one_at_a_time(observations, **kwargs):
        if len(observations) > 1:
            raise GundiAPIError(413, "too large")
        return {}
    sent.side_effect = one_at_a_time

    result = await pull(integration)

    accepted = [call.kwargs["observations"] for call in sent.call_args_list if len(call.kwargs["observations"]) == 1]
    assert [o["additional"]["timestamp"] for (o,) in accepted] == [ts(m) for m in range(1, 5)]
    assert [len(call.kwargs["observations"]) for call in sent.call_args_list] == [4, 2, 1, 1, 2, 1, 1]
    assert result["observations_sent"] == 4
    assert result["observations_rejected"] == 0


@pytest.mark.asyncio
async def test_a_kept_token_older_than_its_lifetime_is_not_used(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    await pull(integration)
    (key,) = [key for key in state.values if key[1] == handlers.TOKEN_ACTION_ID]
    state.values[key]["issued_at"] -= handlers.TOKEN_MAX_AGE_SECONDS + 60

    await pull(integration)

    assert druid.logins == 2
    assert state.values[key]["token"] == "tok-2"


@pytest.mark.asyncio
async def test_a_kept_token_without_an_issue_time_is_not_used(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    await pull(integration)
    (key,) = [key for key in state.values if key[1] == handlers.TOKEN_ACTION_ID]
    state.values[key] = {"token": "tok-1"}  # as kept before tokens had an age

    await pull(integration)

    assert druid.logins == 2


@pytest.mark.asyncio
async def test_splitting_rejected_requests_is_capped_per_run(druid, state, sent, warnings, integration, mocker):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 4)
    mocker.patch.object(handlers, "GUNDI_SPLIT_REQUESTS_PER_RUN", 2)
    druid.add_device("a1")
    for minute in range(4):
        druid.add_fix("gps", "a1", ts(minute))
    sent.side_effect = _rejects_where(lambda o: True, 400)

    with pytest.raises(GundiAPIError):
        await pull(integration)

    # One split (two requests) and no more: the halves are rejected whole.
    assert [len(call.kwargs["observations"]) for call in sent.call_args_list] == [4, 2, 2]


@pytest.mark.asyncio
async def test_an_unreadable_saved_cursor_is_reported_not_a_crash(druid, state, sent, warnings, integration, mocker):
    mocker.patch.object(client, "PAGE_SIZE", 2)
    druid.add_device("a1")
    druid.ignore_cursor = True
    druid.add_fix("gps", "a1", ts(0))
    druid.add_fix("gps", "a1", ts(1))
    state.values[(str(integration.id), "pull_observations", "device:a1")] = {
        "GPS": {"cursor": "not a time", "at_cursor": []}}

    result = await pull(integration)

    assert result["devices_partly_read"] == 1
    assert any("the saved cursor is not a time" in title for title in warning_titles(warnings))


@pytest.mark.asyncio
async def test_a_moved_cursor_keeps_druids_format(druid, state, sent, warnings, integration):
    druid.add_device("a1", uuid_="X1")
    druid.add_fix("gps", "a1", "2026-12-01T10:00:00Z")
    state.values[(str(integration.id), "pull_observations", "X1")] = {"GPS": "2026-12-01T10:00:00Z"}

    await pull(integration)

    # Asked from the cursor as Druid wrote it, and the fix at it is not sent again.
    assert ("GET", "/api/v2/gps/device/a1/page/2026-12-01T10:00:00Z") in druid.requests
    assert observations(sent) == []


@pytest.mark.asyncio
async def test_a_device_left_partly_read_for_good_does_not_pin_where_runs_start(druid, state, sent, warnings,
                                                                                integration, mocker):
    mocker.patch.object(handlers, "DEVICE_CONCURRENCY", 1)
    for device_id in ("a1", "b2", "c3"):
        druid.add_device(device_id)
    state.values[(str(integration.id), "pull_observations", "device:b2")] = {
        "GPS": {"cursor": "not a time", "at_cursor": []}}  # stuck on every run
    druid.time_runs_out_after = "/api/v2/argos_location/device/b2/page/"

    result = await pull(integration)

    assert result["devices_left_for_next_run"] == 1
    # b2 finished its run, stuck or not; starting the next run with it every time would starve c3.
    assert state.values[(str(integration.id), "pull_observations", handlers.RESUME_SOURCE_ID)] == {"device": "c3"}


@pytest.mark.asyncio
async def test_a_request_left_unsplit_by_the_budget_holds_its_batch(druid, state, sent, warnings, integration,
                                                                    mocker):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 4)
    mocker.patch.object(handlers, "GUNDI_SPLIT_REQUESTS_PER_RUN", 2)
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    await pull(integration)
    for minute, lat in enumerate((1.0, 2.0, 3.0, 4.0), start=1):
        druid.add_fix("gps", "a1", ts(minute), lat=lat)
    sent.reset_mock()
    sent.side_effect = _rejects_where(lambda o: o["location"]["lat"] == 1.0, 422)

    result = await pull(integration)

    # [1.0, 2.0] couldn't be split further, so 2.0 (good) isn't dropped with 1.0: the batch is held.
    assert result["observations_rejected"] == 0
    assert result["observations_held"] == 2
    assert state.cursors(integration, "a1") == {"GPS": ts(0)}


@pytest.mark.asyncio
async def test_splitting_stops_at_the_send_deadline(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(0))
    await pull(integration)
    druid.add_fix("gps", "a1", ts(1))
    druid.add_fix("gps", "a1", ts(2))
    sent.reset_mock()

    async def rejected_at_the_deadline(observations, **kwargs):
        druid.clock = 1e9
        raise GundiAPIError(422, "rejected")
    sent.side_effect = rejected_at_the_deadline

    result = await pull(integration)

    assert sent.call_count == 1  # no split request past send-by
    assert result["devices_partly_read"] == 1
    assert result["observations_held"] == 0
    assert state.cursors(integration, "a1") == {"GPS": ts(0)}


@pytest.mark.asyncio
async def test_an_old_numeric_cursor_is_moved_too(druid, state, sent, warnings, integration):
    druid.add_device("a1", uuid_="X1")
    state.values[(str(integration.id), "pull_observations", "X1")] = {"GPS": 1764583200}  # as the first version kept it

    await pull(integration)

    assert ("GET", "/api/v2/gps/device/a1/page/1764583200") in druid.requests
    assert ("GET", "/api/v2/gps/device/a1/page/") not in druid.requests  # not treated as a new device


@pytest.mark.asyncio
async def test_a_held_since_that_is_not_a_time_is_replaced(druid, state, sent, warnings, integration):
    druid.add_device("a1")
    druid.add_fix("gps", "a1", ts(1))
    key = (str(integration.id), "pull_observations", "device:a1")
    state.values[key] = {"GPS": {"cursor": ts(0), "at_cursor": [], "held_since": "2026-12-10"}}
    sent.side_effect = _rejects_where(lambda o: True, 422)

    with pytest.raises(GundiAPIError):
        await pull(integration)

    assert isinstance(state.values[key]["GPS"]["held_since"], float)


@pytest.mark.parametrize("configured", [[], {}])
def test_pull_config_rejects_a_subject_type_that_is_not_text(configured):
    import pydantic

    with pytest.raises(pydantic.ValidationError):
        PullObservationsConfig.parse_obj({"subject_type": configured})
