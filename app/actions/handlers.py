import asyncio
import hashlib
import logging
import time
from datetime import datetime
from typing import Any, Dict, List, NamedTuple, Optional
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
)
from app.services.gundi import send_observations_to_gundi
from app.services.state import IntegrationStateManager
from app.services.utils import find_config_for_action, generate_batches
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
#   <device mark>        {"GPS": <Druid timestamp>, "ARGOS": <Druid timestamp>}: the newest fix sent, per kind
#   RUN_LOCK_SOURCE_ID   held while a pull runs, so a slow run is never overlapped by the next one
#   RESUME_SOURCE_ID     {"device": <mark>}: where a run that ran out of time stopped, for the next run to start
RUN_LOCK_SOURCE_ID = "__pull_observations_run_lock__"
RESUME_SOURCE_ID = "__pull_observations_resume__"
# Druid session tokens, kept between runs as v1 did (v1 kept them 48 hours in Redis).
TOKEN_ACTION_ID = "druid_session"

# Retries within a run, for failures that may pass: Druid unreachable, throttling, server errors.
RETRY_ATTEMPTS = 3
RETRY_WAIT = dict(wait_initial=1.0, wait_max=10.0)
RETRY_BUDGET_SECONDS = RETRY_ATTEMPTS * (client.DEFAULT_TIMEOUT.read + client.DEFAULT_TIMEOUT.connect) + 30

# Devices read at once.
DEVICE_CONCURRENCY = 4
# Fix pages read per device and kind in one run; the rest are read on the next runs.
MAX_FIX_PAGES = 10
OBSERVATIONS_BATCH_SIZE = 200
# No device is started later than this into a run, leaving time to finish the ones started before
# the runner's limit (MAX_ACTION_EXECUTION_TIME).
STOP_STARTING_DEVICES_BEFORE_LIMIT_SECONDS = 120
# The lock outlives the runner's limit, after which the runner cancels the run, so a live run's
# lock never expires and a run never releases a lock a later run has taken.
RUN_LOCK_TTL_MARGIN_SECONDS = 60
# Time left for releasing the lock: the Redis retries of the delete wait about 30 s in all.
RUN_LOCK_RELEASE_SECONDS = 45

# Connection failures that mean Druid itself can't be reached, as opposed to one slow response.
UNREACHABLE = (httpx.ConnectError, httpx.ConnectTimeout)


def _clock() -> float:
    return time.monotonic()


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


class _Session:
    """Druid calls with a session token: kept between runs, renewed once when Druid refuses it."""

    def __init__(self, integration_id: str, credentials: Credentials):
        self.integration_id = integration_id
        self.credentials = credentials
        # The cache key changes with the account, password or API root, so a token is never used
        # for other credentials than the ones it was issued for.
        identity = "|".join([credentials.endpoint, credentials.username,
                             client.hash_password(credentials.username, credentials.password)])
        self.cache_key = hashlib.sha256(identity.encode()).hexdigest()[:32]
        self._token: Optional[str] = None
        self._login_lock = asyncio.Lock()

    async def _get_token(self) -> str:
        if self._token:
            return self._token
        async with self._login_lock:
            if not self._token:
                cached = await state_manager.get_state(self.integration_id, TOKEN_ACTION_ID, source_id=self.cache_key)
                self._token = cached.get("token") or await self._login()
        return self._token

    async def _login(self) -> str:
        token = await _with_retries(client.login, self.credentials.endpoint, self.credentials.username,
                                    self.credentials.password)
        await state_manager.set_state(self.integration_id, TOKEN_ACTION_ID, {"token": token},
                                      source_id=self.cache_key)
        return token

    async def _renew(self, refused: str) -> str:
        async with self._login_lock:
            if self._token == refused:  # not already renewed by a call running alongside
                self._token = await self._login()
        return self._token

    async def call(self, func, *args, **kwargs):
        token = await self._get_token()
        try:
            return await _with_retries(func, self.credentials.endpoint, token, *args, **kwargs)
        except DruidTokenExpired:
            token = await self._renew(token)
        try:
            return await _with_retries(func, self.credentials.endpoint, token, *args, **kwargs)
        except DruidTokenExpired as e:
            raise DruidAuthError(status_code=e.status_code, reason="a new session token was refused too") from e


def _coordinate(value: Any) -> Optional[float]:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _observation(device: Device, kind: FixKind, fix: Dict[str, Any], status: Dict[str, Any],
                 recorded_at: datetime) -> Optional[dict]:
    """A fix as a Gundi observation, or None when its position is missing or impossible (as v1 skipped)."""
    lat, lon = _coordinate(fix.get("latitude")), _coordinate(fix.get("longitude"))
    if lat is None or lon is None or not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
        return None
    return {
        "source": device.mark,
        "source_name": device.mark,
        "type": "tracking-device",
        "recorded_at": recorded_at.isoformat(),
        "location": {"lat": lat, "lon": lon},
        # Built in v1's order, later keys overwriting earlier ones: a status value with the same
        # name as a fix value (e.g. "temperature") wins.
        "additional": {"source": kind.label, **fix, **status["device"], **status["env"],
                       "battery_level": status["env"].get("battery_power"),
                       "temperature": status["env"].get("temperature"),
                       "survivor_number": status["survive"],
                       "survivor_time": status["survive_time"]},
    }


class _ObservationsPuller:
    def __init__(self, integration_id: str, session: _Session, config: PullObservationsConfig):
        self.integration_id = integration_id
        self.session = session
        self.config = config
        self.sent = 0
        self.skipped: Dict[str, str] = {}  # device mark -> why it was skipped

    async def _warn(self, title: str, **data):
        logger.warning("%s (integration %s)", title, self.integration_id)
        await log_action_activity(integration_id=self.integration_id, action_id=PULL_OBSERVATIONS_ACTION_ID,
                                  title=title, level=LogLevel.WARNING, data=data or None)

    async def _send(self, observations: List[dict]):
        for batch in generate_batches(observations, OBSERVATIONS_BATCH_SIZE):
            await send_observations_to_gundi(observations=batch, integration_id=self.integration_id)

    async def _status(self, device: Device) -> dict:
        try:
            detail = await self.session.call(client.get_device_detail, device.id)
        except DruidForbidden:
            detail = {}  # as v1: the fixes are still sent, without the device's status values
        status_device, status_env = detail.get("status_device"), detail.get("status_env")
        return {
            "device": client.strip_placeholders(status_device if isinstance(status_device, dict) else {}),
            "env": client.strip_placeholders(status_env if isinstance(status_env, dict) else {}),
            "survive": detail.get("survive"),
            "survive_time": detail.get("survive_time"),
        }

    async def _send_fixes(self, device: Device, kind: FixKind, fixes: List[dict], status: dict,
                          after: Optional[datetime]) -> tuple:
        """Send the fixes newer than `after`; return how many were sent and the newest timestamp read."""
        observations, newest = [], None
        readable = [(client.parse_timestamp(fix.get("timestamp")), fix) for fix in fixes]
        # Oldest first, whichever order Druid sent them in (newest first for a device's first run).
        for recorded_at, fix in sorted((pair for pair in readable if pair[0]), key=lambda pair: pair[0]):
            if after is not None and recorded_at <= after:
                continue
            if newest is None or recorded_at > newest[0]:
                newest = (recorded_at, fix["timestamp"])
            observation = _observation(device, kind, fix, status, recorded_at)
            if observation:
                observations.append(observation)
        await self._send(observations)
        return len(observations), newest

    async def _pull_kind(self, device: Device, kind: FixKind, status: dict, cursors: dict) -> int:
        cursor = cursors.get(kind.name)
        if not cursor:
            fixes = await self.session.call(client.get_latest_fixes, kind, device.id,
                                            limit=self.config.latest_fixes_for_new_devices)
            sent, newest = await self._send_fixes(device, kind, fixes, status, after=None)
            if newest:
                await self._save_cursor(device, cursors, kind, newest[1])
            return sent
        sent, after = 0, client.parse_timestamp(cursor)
        for _ in range(MAX_FIX_PAGES):
            page = await self.session.call(client.get_fixes_since, kind, device.id, cursor,
                                           limit=client.PAGE_SIZE)
            page_sent, newest = await self._send_fixes(device, kind, page.fixes, status, after=after)
            sent += page_sent
            if newest is None:
                return sent  # nothing newer than the cursor: Druid has no more
            # Saved once Gundi has accepted the page, so a failure re-reads it rather than losing it.
            cursor, after = newest[1], newest[0]
            await self._save_cursor(device, cursors, kind, cursor)
            if len(page.fixes) < client.PAGE_SIZE:
                return sent
        return sent

    async def _save_cursor(self, device: Device, cursors: dict, kind: FixKind, cursor: str):
        cursors[kind.name] = cursor
        await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, cursors,
                                      source_id=device.mark)

    async def pull_device(self, device: Device):
        try:
            status = await self._status(device)
            cursors = await state_manager.get_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                                    source_id=device.mark)
            for kind in FixKind:
                try:
                    self.sent += await self._pull_kind(device, kind, status, cursors)
                except DruidForbidden:
                    await self._warn(f"Skipped the {kind.label} fixes of device {device.mark}: the Ecotopia "
                                     "account may not read them (HTTP 403)",
                                     device=device.mark, kind=kind.label)
        except DruidError as e:
            if _is_systemic(e):
                raise
            self.skipped[device.mark] = str(e)
            await self._warn(f"Skipped device {device.mark} this run: {e}", device=device.mark, error=str(e))

    async def run(self, devices: List[Device], deadline: float) -> dict:
        queue = list(devices)
        not_started: List[Device] = []

        async def worker():
            while queue:
                if _clock() >= deadline:
                    not_started.extend(queue)
                    queue.clear()
                    return
                await self.pull_device(queue.pop(0))

        tasks = [asyncio.ensure_future(worker()) for _ in range(min(DEVICE_CONCURRENCY, len(devices)) or 1)]
        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        for task in done:
            if task.exception():
                raise task.exception()

        order = {device.mark: i for i, device in enumerate(devices)}
        not_started.sort(key=lambda device: order[device.mark])
        resume = not_started[0].mark if not_started else None
        await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, {"device": resume},
                                      source_id=RESUME_SOURCE_ID)
        if not_started:
            await self._warn(f"Ran out of time with {len(not_started)} devices left; the next run starts with them.",
                             devices_left=len(not_started))
        if devices and len(self.skipped) == len(devices):
            raise IntegrationBadResponseError(
                f"Every device failed this run ({len(devices)}). First error: {next(iter(self.skipped.values()))}")
        return {"devices": len(devices), "observations_sent": self.sent,
                "devices_skipped": len(self.skipped), "devices_left_for_next_run": len(not_started)}


def _in_resume_order(devices: List[Device], resume: Optional[str]) -> List[Device]:
    """The devices, starting with the one an earlier run ran out of time before."""
    marks = [device.mark for device in devices]
    if resume not in marks:
        return list(devices)
    start = marks.index(resume)
    return devices[start:] + devices[:start]


async def _pull_observations(integration_id: str, credentials: Credentials, config: PullObservationsConfig,
                             deadline: float) -> dict:
    session = _Session(integration_id, credentials)
    puller = _ObservationsPuller(integration_id, session, config)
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
        resume = (await state_manager.get_state(integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                                source_id=RESUME_SOURCE_ID)).get("device")
        return await puller.run(_in_resume_order(list(devices), resume), deadline)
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
        deadline = locked_at + settings.MAX_ACTION_EXECUTION_TIME - STOP_STARTING_DEVICES_BEFORE_LIMIT_SECONDS
        return await _pull_observations(integration_id, credentials, action_config, deadline)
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
