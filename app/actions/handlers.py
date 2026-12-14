import asyncio
import functools
import hashlib
import json
import logging
import re
import time
from collections import deque
from datetime import datetime, timedelta
from typing import Any, Dict, List, NamedTuple, Optional, Tuple
from urllib.parse import urlparse

import httpx
import pydantic
import stamina
from gundi_core.events import LogLevel
from gundi_core.schemas.v2 import Integration

from app import settings
from app.services.action_scheduler import crontab_schedule
from app.services.activity_logger import activity_logger, log_action_activity
from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
    IntegrationError,
    IntegrationRateLimitError,
    source_status_code,
)
from app.services.gundi import GUNDI_API_RETRY, send_observations_to_gundi
from app.services.state import IntegrationStateManager
from app.services.utils import find_config_for_action
from . import client
from .client import (
    Device,
    DruidAuthError,
    DruidBadResponse,
    DruidConnectionError,
    DruidError,
    DruidForbidden,
    DruidRateLimited,
    DruidRequestRejected,
    DruidTokenExpired,
    FixKind,
)
from .configurations import DEFAULT_ENDPOINT, AuthenticateConfig, PullObservationsConfig
from .core import action_title

logger = logging.getLogger(__name__)

state_manager = IntegrationStateManager()

PULL_OBSERVATIONS_ACTION_ID = "pull_observations"
# State kept under the pull action, each under its own source_id:
#   "device:<Druid id>"  per kind (GPS, ARGOS): {"cursor": <Druid timestamp of the newest fix read>,
#                        "at_cursor": [fingerprints of the fixes read at that exact timestamp]}, and
#                        while Gundi rejects the next batch whole, "held_since": <epoch seconds>; a cursor
#                        moved from the first version also has "all_read_at_cursor": true. Both go once it moves.
#                        Keyed by Druid's internal id, which is unique: two devices may share a name.
#   "<device name>"      {"GPS": <timestamp>, ...}, as the first version saved it: moved to "device:<id>" when read
#   RUN_LOCK_SOURCE_ID   held while a pull runs, so a slow run is never overlapped by the next one
#   RESUME_SOURCE_ID     {"device": <Druid id>}: the first device a run didn't start, for the next run to start with
RUN_LOCK_SOURCE_ID = "__pull_observations_run_lock__"
RESUME_SOURCE_ID = "__pull_observations_resume__"
# "<prefix>:<kind>:<Druid id>", set for REPORT_FORBIDDEN_FIXES_EVERY_SECONDS when a device's refused fixes
# of that kind are reported: an account that may not read a kind gets a 403 for every device on every run.
FORBIDDEN_REPORTED_SOURCE_ID = "__forbidden_fixes_reported__"
REPORT_FORBIDDEN_FIXES_EVERY_SECONDS = 24 * 3600
# The skipped fixes are reported at the end of a run, which may be close to its limit by then: the report
# gets this long in all (kept in hand by STOP_SENDING_BEFORE_LIMIT_SECONDS), and Redis this long for each
# check of those keys.
REPORT_TIMEOUT_SECONDS = 20
REPORT_STATE_TIMEOUT_SECONDS = 5
# Druid session tokens, kept between runs as v1 did (v1 kept them 48 hours in Redis).
TOKEN_ACTION_ID = "druid_session"
# A kept token older than this is not used. The template's state manager can't give it a TTL, so the
# entry itself stays in Redis until the next login for the same credentials overwrites it.
TOKEN_MAX_AGE_SECONDS = 48 * 3600

# Retries within a run, for failures that may pass: Druid unreachable, throttling, server errors.
RETRY_ATTEMPTS = 3
RETRY_WAIT = dict(wait_initial=1.0, wait_max=10.0)
RETRY_BUDGET_SECONDS = RETRY_ATTEMPTS * (client.DEFAULT_TIMEOUT.read + client.DEFAULT_TIMEOUT.connect) + 30

# Devices read at once.
DEVICE_CONCURRENCY = 4
# Fix pages read per device and kind in one run; the rest are read on the next runs.
MAX_FIX_PAGES = 10
OBSERVATIONS_BATCH_SIZE = 200
# No batch is sent to Gundi later than this before the runner's limit (MAX_ACTION_EXECUTION_TIME):
# room for the Gundi retry loop (its timeout plus its longest wait; see app/services/gundi.py), the
# end-of-run report of skipped fixes, and the cursor and resume-point saves. A send that hangs on its
# request timeouts can still outlast this, but the cursor is saved after each batch, so a run cut off
# by the runner sends at most that one batch again (see _batches).
STOP_SENDING_BEFORE_LIMIT_SECONDS = (int(GUNDI_API_RETRY["timeout"] + GUNDI_API_RETRY["wait_max"])
                                     + REPORT_TIMEOUT_SECONDS + 30)
# No Druid call is started later than this before the runner's limit. A call in flight then ends
# within one retry budget, as a token renewal checks the deadline before its login and again before
# the call is repeated, so well before the limit. Reading stops before sending does, so a page read
# just before its deadline is still sent; one that comes in past send-by is read again next run.
STOP_STARTING_DEVICES_BEFORE_LIMIT_SECONDS = STOP_SENDING_BEFORE_LIMIT_SECONDS + 30
# The lock outlives the runner's limit, after which the runner cancels the run, so a live run's
# lock never expires and a run never releases a lock a later run has taken.
RUN_LOCK_TTL_MARGIN_SECONDS = 60
# Time left for releasing the lock: the Redis retries of the delete wait about 30 s in all.
RUN_LOCK_RELEASE_SECONDS = 45

# Connection failures that mean Druid itself can't be reached, as opposed to one slow response.
UNREACHABLE = (httpx.ConnectError, httpx.ConnectTimeout)


def _clock() -> float:
    return time.monotonic()


@functools.lru_cache(maxsize=None)
def _warn_short_limit(limit: float, kept: float):
    """Logged once per process for each limit, not on every run: the limit only changes per deployment."""
    logger.warning("MAX_ACTION_EXECUTION_TIME (%s s) is short for a pull, which keeps %s s in hand for slow "
                   "calls; keeping %.0f s instead.", limit, STOP_STARTING_DEVICES_BEFORE_LIMIT_SECONDS, kept)


def _deadlines(started_at: float) -> Tuple[float, float]:
    """When a run stops starting Druid calls, and when it stops sending to Gundi.

    MAX_ACTION_EXECUTION_TIME is set per deployment. When it is under twice the time a run keeps in
    hand, both margins shrink to fit in half of it, so the run still pulls devices; a slow Druid or
    Gundi may then outlast the limit.
    """
    limit = settings.MAX_ACTION_EXECUTION_TIME
    scale = min(1.0, limit / 2 / STOP_STARTING_DEVICES_BEFORE_LIMIT_SECONDS)
    if scale < 1:
        _warn_short_limit(limit, STOP_STARTING_DEVICES_BEFORE_LIMIT_SECONDS * scale)
    return (started_at + limit - STOP_STARTING_DEVICES_BEFORE_LIMIT_SECONDS * scale,
            started_at + limit - STOP_SENDING_BEFORE_LIMIT_SECONDS * scale)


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


# Pull observations

def _is_retryable(error: Exception) -> bool:
    if isinstance(error, (DruidConnectionError, DruidRateLimited)):
        return True
    return type(error) is DruidRequestRejected and error.status_code >= 500


def _is_systemic(error: DruidError) -> bool:
    """Whether a failure affects every device, so the run stops rather than skipping one device."""
    if isinstance(error, (DruidAuthError, DruidRateLimited)):
        return True
    return isinstance(error, DruidConnectionError) and isinstance(error.error, UNREACHABLE)


async def _with_retries(func, *args, **kwargs):
    async for attempt in stamina.retry_context(on=_is_retryable, attempts=RETRY_ATTEMPTS,
                                               timeout=RETRY_BUDGET_SECONDS, **RETRY_WAIT):
        with attempt:
            return await func(*args, **kwargs)


# Gundi statuses that reject the observations sent rather than the integration. A rejected request
# is split in halves and sent again, so only the observations Gundi refuses are rejected. Then, for
# one batch (one device, one kind):
#   - some of it accepted: Gundi takes that device's and kind's data, so the rejected observations
#     are bad data. They are skipped with a warning; sending them again would be rejected again.
#   - all of it rejected: that may be Gundi's fault or the integration's rather than the data's. The
#     batch is held: nothing is saved past it, and the kind stops for the run. It is sent again each
#     run, and skipped once it has been rejected for SKIP_HELD_BATCH_AFTER_SECONDS, so one bad batch
#     can't hold back a device's fixes for good. A run in which Gundi accepted nothing fails with
#     Gundi's error.
# Any other Gundi failure (its 401, 403 or 404 for the integration, a 5xx after retries) is the same
# for every device, so it ends the run at once.
GUNDI_REJECTED_DATA_STATUSES = frozenset({400, 413, 422})
GUNDI_TOO_LARGE_STATUS = 413
# Extra requests a run may make splitting rejected requests, so a run doesn't make one request per
# observation if Gundi refuses everything. Only observations rejected one by one count as bad data: a
# request still rejected whole when the budget runs out leaves its batch held, not skipped. Splitting
# also stops at send-by, leaving the batch to the next run.
GUNDI_SPLIT_REQUESTS_PER_RUN = 50
SKIP_HELD_BATCH_AFTER_SECONDS = 24 * 3600


class _SendTimeUp(Exception):
    """Splitting a rejected request reached send-by: the batch is left for the next run."""


class _OutOfTime(Exception):
    """A Druid call was given up on because the run's time for Druid calls is up."""


class _Session:
    """Druid calls with a session token: kept between runs, renewed once when Druid refuses it."""

    def __init__(self, integration_id: str, credentials: Credentials, http: Optional[httpx.AsyncClient] = None):
        self.integration_id = integration_id
        self.credentials = credentials
        # One client for the run, so Druid calls reuse its connections rather than opening one each.
        self.http = http
        # The cache key changes with the account, password or API root, so a token is never used
        # for other credentials than the ones it was issued for.
        identity = "|".join([credentials.endpoint, credentials.username,
                             client.hash_password(credentials.username, credentials.password)])
        self.cache_key = hashlib.sha256(identity.encode()).hexdigest()[:32]
        self._token: Optional[str] = None
        self._login_lock = asyncio.Lock()
        # Past this, a refused token is not renewed and the call not repeated (_OutOfTime instead).
        self.deadline: Optional[float] = None

    def _time_is_up(self) -> bool:
        return self.deadline is not None and _clock() >= self.deadline

    async def _get_token(self) -> str:
        if self._token:
            return self._token
        async with self._login_lock:
            if not self._token:
                cached = await state_manager.get_state(self.integration_id, TOKEN_ACTION_ID, source_id=self.cache_key)
                issued_at = cached.get("issued_at")
                fresh = isinstance(issued_at, (int, float)) and 0 <= time.time() - issued_at < TOKEN_MAX_AGE_SECONDS
                self._token = (cached.get("token") if fresh else None) or await self._login()
        return self._token

    async def _login(self) -> str:
        token = await _with_retries(client.login, self.credentials.endpoint, self.credentials.username,
                                    self.credentials.password, http=self.http)
        await state_manager.set_state(self.integration_id, TOKEN_ACTION_ID, {"token": token, "issued_at": time.time()},
                                      source_id=self.cache_key)
        return token

    async def _renew(self, refused: str) -> str:
        async with self._login_lock:
            if self._token == refused:  # not already renewed by a call running alongside
                self._token = await self._login()
        return self._token

    async def call(self, func, *args, **kwargs):
        kwargs.setdefault("http", self.http)
        token = await self._get_token()
        try:
            return await _with_retries(func, self.credentials.endpoint, token, *args, **kwargs)
        except DruidTokenExpired:
            if self._time_is_up():
                raise _OutOfTime() from None
            token = await self._renew(token)
        if self._time_is_up():
            raise _OutOfTime()
        try:
            return await _with_retries(func, self.credentials.endpoint, token, *args, **kwargs)
        except DruidTokenExpired as e:
            raise DruidAuthError(status_code=e.status_code, reason="a new session token was refused too") from e


# Every device on an Ecotopia account tracks a bird; EarthRanger creates the subjects with this type.
SUBJECT_TYPE = "birds"


def _coordinate(value: Any) -> Optional[float]:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _observation(device: Device, kind: FixKind, fix: Dict[str, Any], status: Dict[str, Any],
                 recorded_at: datetime, subject_type: Optional[str] = None) -> Optional[dict]:
    """A fix as a Gundi observation, or None when its position is missing or impossible (as v1 skipped)."""
    lat, lon = _coordinate(fix.get("latitude")), _coordinate(fix.get("longitude"))
    if lat is None or lon is None or not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
        return None
    observation = {
        "source": device.mark,
        "source_name": device.mark,
        "type": "tracking-device",
        "subject_type": SUBJECT_TYPE,
        "recorded_at": recorded_at.isoformat(),
        "location": {"lat": lat, "lon": lon},
        # Built in v1's order, later keys overwriting earlier ones: a status value with the same
        # name as a fix value (e.g. "temperature") wins. The survival values keep Druid's own names,
        # "survive" and "survive_time" (v1 sent them as "survivor_number" and "survivor_time").
        "additional": {"source": kind.label, **fix, **status["device"], **status["env"],
                       "battery_level": status["env"].get("battery_power"),
                       "temperature": status["env"].get("temperature"),
                       "survive": status["survive"],
                       "survive_time": status["survive_time"]},
    }
    if subject_type:
        observation["subject_type"] = subject_type
    return observation


def _fingerprint(fix: Dict[str, Any]) -> str:
    """What tells a fix apart from others at the same timestamp: its position.

    Only compared between fixes at one timestamp. Not the whole record: Druid may fill in or change
    other values after a fix was first read, and the same fix must not then be sent again. Druid's
    fix records carry no known id, so two fixes at one time and place count as one.
    """
    position = [_coordinate(fix.get("latitude")), _coordinate(fix.get("longitude"))]
    return hashlib.sha256(json.dumps(position).encode()).hexdigest()[:16]


_DRUID_TIMESTAMP = re.compile(r"^\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(?:\.(\d{1,6}))?(Z|[+-]\d\d:?\d\d)?$")


def _step(stamp: str, direction: int) -> Optional[str]:
    """A Druid timestamp moved by 1 ms, or one unit of its own precision when that is finer.

    Never by more than 1 ms, so a timestamp written to whole seconds doesn't step past fixes inside
    that second whose timestamps carry a fraction. Written as Druid writes them, with at least
    milliseconds. None when the timestamp has a shape this can't write back.
    """
    if not isinstance(stamp, str):
        return None  # e.g. a number: Druid's timestamps parse from one, but it can't be written back
    match = _DRUID_TIMESTAMP.match(stamp)
    parsed = client.parse_timestamp(stamp)
    if not match or parsed is None:
        return None
    fraction, offset = match.groups()
    digits = max(len(fraction or ""), 3)
    moved = parsed + direction * timedelta(microseconds=10 ** (6 - digits))
    written = (moved.strftime(f"%Y-%m-%d{stamp[10]}%H:%M:%S") + "." + f"{moved.microsecond:06d}"[:digits]
               + (offset or ""))
    return written if client.parse_timestamp(written) == moved else None


def _just_after(stamp: str) -> Optional[str]:
    return _step(stamp, 1)


def _just_before(stamp: str) -> Optional[str]:
    return _step(stamp, -1)


def _batches(new: list):
    """The new fixes, oldest first, in batches of about OBSERVATIONS_BATCH_SIZE, cut only where the timestamp changes.

    A run that stops between two batches then leaves no timestamp partly sent. A batch runs past the
    size to finish its last timestamp; it is still posted to Gundi in requests of OBSERVATIONS_BATCH_SIZE
    at most.
    """
    batch: list = []
    for item in new:
        if len(batch) >= OBSERVATIONS_BATCH_SIZE and item[0] != batch[-1][0]:
            yield batch
            batch = []
        batch.append(item)
    if batch:
        yield batch


def _device_state_id(device: Device) -> str:
    return f"device:{device.id}"


def _reported_source_id(kind: FixKind, device: Device) -> str:
    return f"{FORBIDDEN_REPORTED_SOURCE_ID}:{kind.name}:{device.id}"


def _request_from(state: dict) -> str:
    """Where to ask Druid for fixes from, given a saved cursor.

    Druid returns only fixes strictly after the time asked for. When some fixes at the cursor's own
    timestamp were read (`at_cursor`), the page may have ended partway through them, so ask from just
    before it: _send_fixes drops the ones already read. A cursor with none read at it (stepped past a
    full page, or just before a new device's first window) is asked for as it is.
    """
    cursor = state["cursor"]
    if state.get("at_cursor") and not state.get("all_read_at_cursor"):
        return _just_before(cursor) or cursor
    return cursor


class _Read(NamedTuple):
    """What one batch of fixes moved the cursor to."""
    cursor: Optional[str]           # the newest new fix's Druid timestamp, or None if nothing new was read
    at_cursor: List[str]            # fingerprints of every fix read at that timestamp


# What _send_fixes did with the new fixes.
SENT, OUT_OF_TIME, HELD = "sent", "out of time", "held"


def _plural(count: int, noun: str) -> str:
    return f"{count} {noun}{'s' * (count != 1)}"


def _device_label(device: Device, shared_marks: set) -> str:
    """A device's name, with its Druid id when other devices have the same name."""
    return f"{device.mark} (Druid id {device.id})" if device.mark in shared_marks else device.mark


def _forbidden_fixes_report(kind: FixKind, reported: List[Device], refused: int, checked: int, devices: int,
                            shared_marks: set) -> Tuple[str, dict]:
    """The title and details of the warning for the devices whose fixes of a kind the account may not read.

    `reported` are the devices due a report (see REPORT_FORBIDDEN_FIXES_EVERY_SECONDS), `refused` how many
    the run found refused in all, `checked` how many devices the run reached, and `devices` how many the
    account has: a run may not reach them all.
    """
    count = len(reported)
    title = (f"{kind.label} fixes of {count} of {_plural(checked, 'device')} checked are not pulled: the "
             "Ecotopia account may not read them (HTTP 403)")
    if count != refused:
        title += f"; {refused} are refused this run, the others reported in the last " \
                 f"{REPORT_FORBIDDEN_FIXES_EVERY_SECONDS // 3600} h"
    data = {
        "fix_kind": kind.label,
        "status_code": 403,
        "devices_reported": count,
        "devices_refused_this_run": refused,
        "devices_checked_this_run": checked,
        "devices_on_account": devices,
        "devices": sorted(_device_label(device, shared_marks) for device in reported),
        "action": f"Give the Ecotopia account access to these devices' {kind.label} fixes, "
                  f"or ignore this if {kind.label} isn't used.",
        "reported": f"once every {REPORT_FORBIDDEN_FIXES_EVERY_SECONDS // 3600} h per device, and on the run "
                    "that first finds it refused",
    }
    return title, data


def _failed_fixes_report(failed: Dict[Tuple[FixKind, str, Optional[int]], List[Device]],
                         shared_marks: set) -> Tuple[str, dict]:
    """The title and details of the one warning for a run's fixes that failed on other Ecotopia errors.

    Grouped by fix kind and error: Druid's error messages name the kind and status, not the device. The
    status code is None when Ecotopia gave none (it couldn't be reached, or its answer couldn't be read).
    """
    groups = sorted(failed.items(), key=lambda item: (list(FixKind).index(item[0][0]), item[0][1]))
    per_kind: Dict[FixKind, set] = {}
    for (kind, _, _), group in groups:
        per_kind.setdefault(kind, set()).update(device.id for device in group)
    title = ("Could not read the " + " and the ".join(f"{kind.label} fixes of {_plural(len(ids), 'device')}"
                                                     for kind, ids in per_kind.items())
             + " this run; they are read again next run")
    if len(groups) == 1:
        title += f": {groups[0][0][1]}"
    data = {
        "devices": len(set().union(*per_kind.values())),
        "errors": [{"fix_kind": kind.label, "status_code": status_code, "error": error,
                    "devices": sorted(_device_label(device, shared_marks) for device in group)}
                   for (kind, error, status_code), group in groups],
    }
    return title, data


class _ObservationsPuller:
    def __init__(self, integration_id: str, session: _Session, config: PullObservationsConfig, deadline: float,
                 send_by: float):
        self.integration_id = integration_id
        self.session = session
        self.config = config
        # After this, no further Druid call is made; the rest waits for the next run.
        self.deadline = deadline
        # After this, no further batch is sent to Gundi; the fixes not sent are read again next run.
        self.send_by = send_by
        self.shared_marks: set = set()  # device names (marks) more than one device has
        self.sent = 0
        self.rejected = 0  # observations Gundi rejected that were skipped
        self.held = 0  # observations in batches Gundi rejected whole, held to send again
        self.last_held_error: Optional[Exception] = None
        self.split_requests_left = GUNDI_SPLIT_REQUESTS_PER_RUN
        self.skipped: Dict[str, str] = {}  # Druid id -> why it was skipped
        # Fixes of one kind of a device that were skipped, reported at the end of the run in a few
        # warnings rather than one each (see _report_skipped_fixes).
        self.forbidden_fixes: Dict[FixKind, Dict[str, Device]] = {}  # kind -> Druid id -> device
        self.failed_fixes: Dict[Tuple[FixKind, str, Optional[int]], List[Device]] = {}  # (kind, error, status)
        self.cut_short: set = set()  # Druid ids of devices with fixes left to read on later runs
        self.timed_out: set = set()  # those of them cut off by the run's time, pulled first next run

    def _time_is_up(self) -> bool:
        return _clock() >= self.deadline

    def _cut_for_time(self, device: Device):
        self.cut_short.add(device.id)
        self.timed_out.add(device.id)

    async def _warn(self, title: str, **data) -> bool:
        """Log a warning and publish it to the activity log; whether it was published."""
        logger.warning("%s (integration %s)", title, self.integration_id)
        try:
            await log_action_activity(integration_id=self.integration_id, action_id=PULL_OBSERVATIONS_ACTION_ID,
                                      title=title, level=LogLevel.WARNING, data=data or None)
        except Exception:
            # The warning is in the log above; failing to publish it must not fail the device or the run.
            logger.exception("Could not publish a warning to the activity log (integration %s)", self.integration_id)
            return False
        return True

    async def _post(self, observations: List[dict]) -> Tuple[List[List[dict]], Optional[Exception]]:
        """Post observations to Gundi in requests of OBSERVATIONS_BATCH_SIZE at most.

        Returns the requests Gundi rejected, each as small as splitting got it (see
        GUNDI_REJECTED_DATA_STATUSES), and its last error. Raises _SendTimeUp if send-by comes before a
        request: a batch cut off that way is sent again next run, its accepted requests included.
        """
        rejected: List[List[dict]] = []
        error: Optional[Exception] = None
        for start in range(0, len(observations), OBSERVATIONS_BATCH_SIZE):
            chunk_rejected, chunk_error = await self._post_chunk(observations[start:start + OBSERVATIONS_BATCH_SIZE])
            rejected += chunk_rejected
            error = chunk_error or error
        return rejected, error

    async def _post_chunk(self, chunk: List[dict]) -> Tuple[List[List[dict]], Optional[Exception]]:
        # Checked before every request, each chunk of a batch and each half of a split one included:
        # STOP_SENDING_BEFORE_LIMIT_SECONDS leaves room for one request only.
        if _clock() >= self.send_by:
            raise _SendTimeUp()
        try:
            await send_observations_to_gundi(observations=chunk, integration_id=self.integration_id)
        except Exception as e:
            status = source_status_code(e)
            if status not in GUNDI_REJECTED_DATA_STATUSES:
                raise
            if len(chunk) > 1 and self.split_requests_left >= 2:
                self.split_requests_left -= 2
                half = len(chunk) // 2
                first, first_error = await self._post_chunk(chunk[:half])
                second, second_error = await self._post_chunk(chunk[half:])
                return first + second, second_error or first_error
            return [chunk], e
        self.sent += len(chunk)
        return [], None

    async def _status(self, device: Device) -> dict:
        try:
            detail = await self.session.call(client.get_device_detail, device.id)
        except DruidForbidden:
            detail = {}  # as v1: the fixes are still sent, without the device's status values
        except DruidError as e:
            if _is_systemic(e):
                raise
            # The fixes don't depend on it: they are sent without the status values, as on a 403.
            await self._warn(f"Sending device {device.mark}'s fixes without its status this run: {e}",
                             device=device.mark, error=str(e))
            detail = {}
        status_device, status_env = detail.get("status_device"), detail.get("status_env")
        return {
            "device": client.strip_placeholders(status_device if isinstance(status_device, dict) else {}),
            "env": client.strip_placeholders(status_env if isinstance(status_env, dict) else {}),
            "survive": detail.get("survive"),
            "survive_time": detail.get("survive_time"),
        }

    async def _send_fixes(self, device: Device, kind: FixKind, fixes: List[dict], status: dict,
                          state: dict, cursors: dict) -> Tuple[_Read, str]:
        """Send the fixes not read before, saving the cursor after each batch Gundi accepts.

        Read before: older than the cursor, or at its exact timestamp and already among the fixes read
        there. Fixes at the cursor's timestamp aren't simply dropped, as a page can end partway through
        several fixes that share it.

        Returns where the cursor got to (cursor None if nothing was new), and SENT, OUT_OF_TIME if the send
        stopped for time with fixes left to send, or HELD if Gundi rejected a whole batch (see
        GUNDI_REJECTED_DATA_STATUSES): nothing is saved past it.
        """
        after = client.parse_timestamp(state.get("cursor"))
        seen = set(state.get("at_cursor") or [])
        # Cursors moved from the first version: it took every fix at its cursor as read.
        all_read_at_cursor = bool(state.get("all_read_at_cursor"))
        new, taken = [], set()
        for fix in fixes:
            recorded_at = client.parse_timestamp(fix.get("timestamp"))
            if recorded_at is None or (after is not None and recorded_at < after):
                continue
            fingerprint = _fingerprint(fix)
            if (after is not None and recorded_at == after and (all_read_at_cursor or fingerprint in seen)) \
                    or (recorded_at, fingerprint) in taken:  # read before, or twice on this page
                continue
            taken.add((recorded_at, fingerprint))
            new.append((recorded_at, fingerprint, fix))
        # Oldest first, whichever order Druid sent them in (newest first for a device's first run).
        new.sort(key=lambda item: item[0])
        read = _Read(cursor=None, at_cursor=[])
        cursor_at, at_cursor = after, set(seen)
        for batch in _batches(new):
            if _clock() >= self.send_by:
                return read, OUT_OF_TIME
            observations = [observation for observation in (
                _observation(device, kind, fix, status, recorded_at, self.config.subject_type)
                for recorded_at, _, fix in batch) if observation]
            try:
                rejected, error = await self._post(observations)
            except _SendTimeUp:
                return read, OUT_OF_TIME
            for recorded_at, fingerprint, _ in batch:
                if recorded_at != cursor_at:
                    cursor_at, at_cursor = recorded_at, set()
                at_cursor.add(fingerprint)
            past = _Read(cursor=batch[-1][2]["timestamp"], at_cursor=sorted(at_cursor))
            if rejected and not await self._skip_rejected(device, kind, cursors, observations, rejected, error):
                return read, HELD
            read = past
            await self._save(device, cursors, kind, read)
        return read, SENT

    async def _skip_rejected(self, device: Device, kind: FixKind, cursors: dict, observations: List[dict],
                             rejected_requests: List[List[dict]], error: Exception) -> bool:
        """Whether to skip the observations of a batch Gundi rejected, or hold the batch (False).

        See GUNDI_REJECTED_DATA_STATUSES.
        """
        rejected = [observation for request in rejected_requests for observation in request]
        # Bad data only if Gundi took the rest of the batch and refused each of these on its own.
        bad_data = len(rejected) < len(observations) and all(len(request) == 1 for request in rejected_requests)
        first, last = rejected[0]["recorded_at"], rejected[-1]["recorded_at"]
        data = dict(device=device.mark, kind=kind.label, error=str(error), first=first, last=last)
        state = cursors.get(kind.name) or {}
        held_since = state.get("held_since")
        valid_since = isinstance(held_since, (int, float)) and not isinstance(held_since, bool)
        held_for = time.time() - held_since if valid_since else 0.0
        if bad_data or held_for >= SKIP_HELD_BATCH_AFTER_SECONDS:
            why = "the rest of its batch was accepted" if bad_data else f"rejected for {held_for / 3600:.0f} h"
            self.rejected += len(rejected)
            await self._warn(f"Gundi rejected {len(rejected)} {kind.label} observations of device {device.mark} "
                             f"({first} to {last}); skipped, as {why}: {error}", **data)
            return True
        self.held += len(rejected)
        self.last_held_error = error
        if not valid_since:
            cursors[kind.name] = {**state, "held_since": time.time()}
            await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, cursors,
                                          source_id=_device_state_id(device))
        await self._warn(f"Gundi rejected {len(rejected)} of {len(observations)} new {kind.label} observations of "
                         f"device {device.mark} ({first} to {last}); the batch is sent again next run, and skipped "
                         f"if still rejected after {SKIP_HELD_BATCH_AFTER_SECONDS // 3600} h: {error}", **data)
        return False

    async def _save(self, device: Device, cursors: dict, kind: FixKind, read: _Read):
        # Only after Gundi has accepted the fixes, so a failure re-reads them rather than losing them.
        cursors[kind.name] = {"cursor": read.cursor, "at_cursor": read.at_cursor}
        await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, cursors,
                                      source_id=_device_state_id(device))

    async def _pull_kind(self, device: Device, kind: FixKind, status: dict, cursors: dict):
        state = cursors.get(kind.name) or {}
        if not state.get("cursor"):
            fixes = await self.session.call(client.get_latest_fixes, kind, device.id,
                                            limit=self.config.latest_fixes_for_new_devices)
            await self._save_window_start(device, kind, fixes, cursors)
            _, outcome = await self._send_fixes(device, kind, fixes, status, {}, cursors)
            if outcome == OUT_OF_TIME:
                self._cut_for_time(device)
            elif outcome == HELD:
                self.cut_short.add(device.id)
            return
        for _ in range(MAX_FIX_PAGES):
            if self._time_is_up():
                # The next run carries on from the saved cursor.
                self._cut_for_time(device)
                return
            asked_from = client.parse_timestamp(state["cursor"])
            if asked_from is None:
                await self._stuck(device, kind, state["cursor"], "the saved cursor is not a time")
                return
            page = await self.session.call(client.get_fixes_since, kind, device.id, _request_from(state),
                                           limit=client.PAGE_SIZE)
            read, outcome = await self._send_fixes(device, kind, page.fixes, status, state, cursors)
            if outcome != SENT:
                self._cut_for_time(device) if outcome == OUT_OF_TIME else self.cut_short.add(device.id)
                return
            if read.cursor is not None:
                state = {"cursor": read.cursor, "at_cursor": read.at_cursor}
            if len(page.fixes) < client.PAGE_SIZE:
                return  # a short page is the last one
            # A full page that gets no further than the cursor's timestamp would come back the same on
            # every later call, and the fixes after it would never be read.
            newest = client.parse_timestamp(page.cursor)
            if newest is None or newest < asked_from:
                await self._stuck(device, kind, state["cursor"],
                                  "Ecotopia returned a full page of fixes none newer than it")
                return
            if newest == asked_from:
                if not await self._skip_past_cursor(device, cursors, kind, state):
                    return
                state = cursors[kind.name]
        self.cut_short.add(device.id)  # MAX_FIX_PAGES read and still a full page: more next run

    async def _save_window_start(self, device: Device, kind: FixKind, fixes: List[dict], cursors: dict):
        """Save a cursor just before a new device's first window of fixes, before any of it is sent.

        Until a batch is accepted the window's own cursor isn't saved, so without this a run that is held
        by Gundi, runs out of time or fails would take a fresh latest window next run: fixes that arrived
        meanwhile push the oldest out of it, and those would never be sent. From this cursor the next run
        reads on from the window's oldest fix instead. Replaced as soon as a batch is accepted.
        """
        stamps = [(parsed, fix["timestamp"]) for fix in fixes
                  if (parsed := client.parse_timestamp(fix.get("timestamp"))) is not None]
        start = _just_before(min(stamps)[1]) if stamps else None
        if start is None:
            return  # nothing to send, or a timestamp this can't step back from: as before, a fresh window
        cursors[kind.name] = {**(cursors.get(kind.name) or {}), "cursor": start, "at_cursor": []}
        await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, cursors,
                                      source_id=_device_state_id(device))

    async def _stuck(self, device: Device, kind: FixKind, cursor: str, why: str):
        self.cut_short.add(device.id)
        await self._warn(f"Can't read device {device.mark}'s {kind.label} fixes after {cursor}: {why}",
                         device=device.mark, kind=kind.label, cursor=cursor)

    async def _skip_past_cursor(self, device: Device, cursors: dict, kind: FixKind, state: dict) -> bool:
        """Move the cursor just past its timestamp; False, with the device left for later runs, if it can't be.

        Reached when Druid returned a full page of fixes at the cursor's own timestamp: it includes the
        fix at the cursor, so the cursor one step later still returns every fix after that timestamp.
        Fixes at that timestamp beyond the page Druid returned can't be paged to, as Druid pages by time.
        """
        cursor = state["cursor"]
        after = _just_after(cursor)
        if after is None:
            await self._stuck(device, kind, cursor, "Ecotopia returned a full page of fixes all at that time, "
                                                    "and the time can't be stepped past")
            return False
        await self._save(device, cursors, kind, _Read(cursor=after, at_cursor=[]))
        await self._warn(f"Device {device.mark} has {client.PAGE_SIZE} or more {kind.label} fixes at {cursor}; "
                         f"those past the first {client.PAGE_SIZE} Ecotopia returned were skipped",
                         device=device.mark, kind=kind.label, cursor=cursor)
        return True

    async def _cursors_saved_by_name(self, device: Device) -> dict:
        """Cursors the first version of this action saved under the device's name, moved to its own key.

        That version kept {"GPS": "<Druid timestamp>", "ARGOS": ...} under source_id=<mark>.
        Not taken for a name several devices have: they shared that one cursor, so it may be past
        fixes of either that were never read; those devices start as new ones.
        """
        old = await state_manager.get_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                            source_id=device.mark)
        if not old:
            return {}
        cursors = {}
        for kind in FixKind:
            stamp = old.get(kind.name)
            if device.mark not in self.shared_marks and stamp is not None and not isinstance(stamp, bool) \
                    and client.parse_timestamp(stamp) is not None:
                # Kept as Druid wrote it; that version took every fix at its cursor as read.
                cursors[kind.name] = {"cursor": stamp, "at_cursor": [], "all_read_at_cursor": True}
        if cursors:
            await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, cursors,
                                          source_id=_device_state_id(device))
        # Taken or not (a shared name, no readable cursor), it isn't read again.
        await state_manager.delete_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=device.mark)
        return cursors

    async def pull_device(self, device: Device):
        try:
            if self._time_is_up():
                self._cut_for_time(device)
                return
            status = await self._status(device)
            cursors = await state_manager.get_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                                    source_id=_device_state_id(device))
            if not cursors:
                cursors = await self._cursors_saved_by_name(device)
            failures = []
            for kind in FixKind:
                if self._time_is_up():
                    self._cut_for_time(device)
                    return
                try:
                    await self._pull_kind(device, kind, status, cursors)
                except DruidForbidden as e:
                    logger.info("Skipped the %s fixes of device %s: the Ecotopia account may not read them "
                                "(HTTP 403) (integration %s)", kind.label, device.mark, self.integration_id)
                    self.forbidden_fixes.setdefault(kind, {})[device.id] = device
                    # A device none of whose kinds can be read counts as skipped, so a run in which the
                    # account can read nothing fails rather than reporting success once a day.
                    failures.append(str(e))
                except DruidError as e:
                    if _is_systemic(e):
                        raise
                    # One kind's failure doesn't hold back the other's fixes.
                    failures.append(str(e))
                    logger.warning("Skipped the %s fixes of device %s this run: %s (integration %s)",
                                   kind.label, device.mark, e, self.integration_id)
                    self.failed_fixes.setdefault((kind, str(e), getattr(e, "status_code", None)), []).append(device)
            if len(failures) == len(FixKind):
                self.skipped[device.id] = failures[0]
        except _OutOfTime:
            self._cut_for_time(device)  # the next run carries on from the saved cursors
        except DruidError as e:
            if _is_systemic(e):
                raise
            self.skipped[device.id] = str(e)
            await self._warn(f"Skipped device {device.mark} this run: {e}", device=device.mark, error=str(e))

    async def _report_skipped_fixes(self, checked: int, devices: int):
        """One warning per fix kind the account may not read, and one for the fixes that failed otherwise.

        A 403 stays until someone changes the account in Ecotopia, so each refused device is reported once
        every REPORT_FORBIDDEN_FIXES_EVERY_SECONDS, and on the run that first finds it refused; the warning
        lists the devices due. A device is marked reported only once its warning is published, so a warning
        that fails or is cut off is published again next run. Other errors usually pass and their fixes are
        read again next run, so they are reported on every run they happen in; first, as they need no Redis
        and, unlike the 403s, are not reported again if the report runs out of time.
        """
        if self.failed_fixes:
            title, data = _failed_fixes_report(self.failed_fixes, self.shared_marks)
            await self._warn(title, **data)
        for kind in FixKind:
            refused = list((self.forbidden_fixes.get(kind) or {}).values())
            due = await self._not_reported(kind, refused)
            if due:
                title, data = _forbidden_fixes_report(kind, due, len(refused), checked, devices, self.shared_marks)
                if await self._warn(title, **data):
                    await self._mark_reported(kind, due)

    async def _not_reported(self, kind: FixKind, refused: List[Device]) -> List[Device]:
        """The refused devices not reported for this kind within REPORT_FORBIDDEN_FIXES_EVERY_SECONDS.

        Should Redis fail or be slow, all of them: reported twice rather than not at all.
        """
        async def reported(device: Device) -> bool:
            try:
                return bool(await state_manager.get_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                                          source_id=_reported_source_id(kind, device)))
            except Exception:
                logger.exception("Could not check when device %s's refused %s fixes were last reported "
                                 "(integration %s); reporting them.", device.mark, kind.label, self.integration_id)
                return False

        try:
            flags = await asyncio.wait_for(asyncio.gather(*(reported(device) for device in refused)),
                                           REPORT_STATE_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            logger.warning("Timed out checking when the refused %s fixes were last reported (integration %s); "
                           "reporting all of them.", kind.label, self.integration_id)
            return refused
        return [device for device, flag in zip(refused, flags) if not flag]

    async def _mark_reported(self, kind: FixKind, devices: List[Device]):
        """Mark devices reported for REPORT_FORBIDDEN_FIXES_EVERY_SECONDS; any not marked are reported next run."""
        try:
            results = await asyncio.wait_for(asyncio.gather(
                *(state_manager.set_if_absent(self.integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                              ttl_seconds=REPORT_FORBIDDEN_FIXES_EVERY_SECONDS,
                                              source_id=_reported_source_id(kind, device)) for device in devices),
                return_exceptions=True), REPORT_STATE_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            logger.warning("Timed out marking the refused %s fixes reported (integration %s); they are reported "
                           "again next run.", kind.label, self.integration_id)
            return
        for device, result in zip(devices, results):
            if isinstance(result, Exception):
                logger.error("Could not mark device %s's refused %s fixes reported (integration %s); they are "
                             "reported again next run.", device.mark, kind.label, self.integration_id,
                             exc_info=result)

    async def _save_resume_point(self, devices: List[Device], finished: set):
        """Record the first device not finished, so the next run starts with it; kept even when the run fails.

        Not the first not started: a device cut off partway by the run's time or a failure is pulled
        first next run. One left partly read for another reason (stuck, a held batch, more fixes than one
        run reads) counts as finished: it could be so on every run, and would then always be first while
        the devices the run never reaches went without updates.
        """
        resume = next((device.id for device in devices if device.id not in finished), None)
        try:
            await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, {"device": resume},
                                          source_id=RESUME_SOURCE_ID)
        except Exception:
            logger.exception("Could not save where integration %s's pull stopped; the next run starts from the top.",
                             self.integration_id)

    async def run(self, devices: List[Device]) -> dict:
        queue = deque(devices)
        started: set = set()
        finished: set = set()

        async def worker():
            while queue and not self._time_is_up():
                device = queue.popleft()
                started.add(device.id)
                await self.pull_device(device)
                if device.id not in self.timed_out:
                    finished.add(device.id)

        try:
            tasks = [asyncio.ensure_future(worker()) for _ in range(min(DEVICE_CONCURRENCY, len(devices)) or 1)]
            try:
                done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
            except asyncio.CancelledError:
                for task in tasks:
                    task.cancel()
                # Let them unwind before the resume point is saved and the lock released.
                await asyncio.gather(*tasks, return_exceptions=True)
                raise
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            # Every failed worker's error is read, so asyncio doesn't report the others as never retrieved.
            errors = [task.exception() for task in done if not task.cancelled() and task.exception()]
            # Reported even when the run then fails, as those fixes were skipped all the same.
            try:
                await asyncio.wait_for(self._report_skipped_fixes(len(started), len(devices)),
                                       REPORT_TIMEOUT_SECONDS)
            except asyncio.TimeoutError:
                logger.warning("Ran out of time reporting the skipped fixes (integration %s); 403s not yet "
                               "reported are reported on a later run, other errors only in this log.",
                               self.integration_id)
            if errors:
                raise errors[0]
        finally:
            await self._save_resume_point(devices, finished)

        not_started = len(devices) - len(started)
        if not_started or self.cut_short:
            await self._warn(f"{not_started} devices not started and {len(self.cut_short)} with fixes left to "
                             "read; the next runs carry on with them.",
                             devices_left=not_started, devices_partly_read=len(self.cut_short))
        if self.held and not self.sent:
            # Gundi took nothing this run: the fault may be Gundi's or the integration's, so it fails visibly.
            raise self.last_held_error
        if started and len(self.skipped) == len(started):
            raise IntegrationBadResponseError(
                f"Every device this run reached failed ({len(started)} of {len(devices)}). First error: "
                f"{next(iter(self.skipped.values()))}")
        return {"devices": len(devices), "observations_sent": self.sent,
                "observations_rejected": self.rejected, "observations_held": self.held,
                "devices_skipped": len(self.skipped), "devices_left_for_next_run": not_started,
                "devices_partly_read": len(self.cut_short)}


def _in_resume_order(devices: List[Device], resume: Optional[str]) -> List[Device]:
    """The devices, starting with the one an earlier run didn't start."""
    ids = [device.id for device in devices]
    if resume not in ids:
        return list(devices)
    start = ids.index(resume)
    return devices[start:] + devices[:start]


def _shared_names(devices: List[Device]) -> Dict[str, List[str]]:
    """Device names (marks) used by more than one device, with those devices' Druid ids."""
    by_mark: Dict[str, List[str]] = {}
    for device in devices:
        by_mark.setdefault(device.mark, []).append(device.id)
    return {mark: ids for mark, ids in by_mark.items() if len(ids) > 1}


async def _pull_observations(integration_id: str, credentials: Credentials, config: PullObservationsConfig,
                             deadline: float, send_by: float) -> dict:
    # A stale pooled connection fails as DruidConnectionError, which is retried on a fresh one.
    async with httpx.AsyncClient(timeout=client.DEFAULT_TIMEOUT) as http:
        return await _pull_with(_Session(integration_id, credentials, http), integration_id, config, deadline,
                                send_by)


async def _pull_with(session: _Session, integration_id: str, config: PullObservationsConfig,
                     deadline: float, send_by: float) -> dict:
    puller = _ObservationsPuller(integration_id, session, config, deadline, send_by)
    try:
        try:
            devices = await session.call(client.get_devices)
        except DruidForbidden as e:
            # v1 read this as "no devices" and reported success; v2 fails visibly (agreed 2026-12-10).
            raise IntegrationAuthError(
                "The Ecotopia account may not list its devices (HTTP 403): check the account's access in "
                "Ecotopia.", status_code=e.status_code) from e
        if devices.full_page:
            await puller._warn(f"Druid listed {len(devices)} devices, its page size: the account may have more "
                               "devices that are not pulled.", devices=len(devices))
        if devices.unreadable:
            await puller._warn(f"Skipped {devices.unreadable} device records without an id.",
                               unreadable=devices.unreadable)
        shared = _shared_names(list(devices))
        puller.shared_marks = set(shared)
        for mark, ids in shared.items():
            # Pulled separately, but their observations share one source, so one EarthRanger subject.
            await puller._warn(f"{len(ids)} devices share the name {mark}: their positions go to one "
                               "EarthRanger subject.", device=mark, druid_ids=ids)
        resume = (await state_manager.get_state(integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                                source_id=RESUME_SOURCE_ID)).get("device")
        # From here, not for the device list: past the deadline, a device's call ends rather than the run.
        session.deadline = deadline
        return await puller.run(_in_resume_order(list(devices), resume))
    except DruidError as e:
        raise _as_integration_error(e) from e


@action_title("Pull Observations")
@crontab_schedule("*/5 * * * *")
@activity_logger()
async def action_pull_observations(integration: Integration, action_config: PullObservationsConfig):
    """Pull the GPS and ARGOS fixes of every device on the Ecotopia account into Gundi."""
    credentials = _get_credentials(integration)
    integration_id = str(integration.id)
    locked_at = _clock()
    if not await state_manager.set_if_absent(
            integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=RUN_LOCK_SOURCE_ID,
            ttl_seconds=settings.MAX_ACTION_EXECUTION_TIME + RUN_LOCK_TTL_MARGIN_SECONDS):
        logger.info("A previous pull for integration %s is still running; skipping this run.", integration_id)
        return {"skipped": "A previous pull for this integration is still running."}
    try:
        deadline, send_by = _deadlines(locked_at)
        return await _pull_observations(integration_id, credentials, action_config, deadline, send_by)
    finally:
        try:
            # Only release the lock while it can't expire before the delete is done; past that, a
            # later run may hold it, and deleting it would let a third run overlap that one.
            release_by = settings.MAX_ACTION_EXECUTION_TIME + RUN_LOCK_TTL_MARGIN_SECONDS - RUN_LOCK_RELEASE_SECONDS
            if _clock() - locked_at < release_by:
                await state_manager.delete_state(integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                                 source_id=RUN_LOCK_SOURCE_ID)
        except Exception:
            logger.exception("Could not release the pull lock for integration %s; it expires on its own.",
                             integration_id)
