"""Client for the Druid Technology (Ecotopia) API.

Druid publishes no API documentation. Everything here follows the Gundi v1
connector (cdip-integrations/druid), which ran against the live API for years:

- Log in with `POST /api/v2/login`. The password is sent as a salted SHA-256
  hash (see `hash_password`), and the session token comes back in the
  `x-druid-authentication` response header.
- Every other request sends that token in the same header, plus
  `x-result-limit` (records per response) and `x-result-sort` (`timestamp`
  for oldest first, `-timestamp` for newest first).
- Fix endpoints (`gps`, `argos_location`) take a cursor in the path:
  `/page/{timestamp}` returns the fixes after that Druid timestamp, and an
  empty cursor returns the most recent ones.
- Druid reports "no reading" in a device's status as -99999 (see
  `strip_placeholders`).

This module is independent of Gundi: functions take plain values, return plain
values, and raise the exceptions below. Retries, re-login and time budgets are
the caller's concern.
"""
import enum
import hashlib
from datetime import datetime, timezone
from typing import Any, Dict, List, NamedTuple, Optional

import httpx
import pydantic

DEFAULT_TIMEOUT = httpx.Timeout(20.0, connect=3.1)  # as in the v1 connector

TOKEN_HEADER = "x-druid-authentication"
LIMIT_HEADER = "x-result-limit"
SORT_HEADER = "x-result-sort"
OLDEST_FIRST = "timestamp"
NEWEST_FIRST = "-timestamp"

# Records per response: v1 sent 1000 unless it was fetching a device's latest fixes.
PAGE_SIZE = 1000
LATEST_FIXES_LIMIT = 250

# Druid's value for "no reading" in a device's status. Anything at or below it is dropped.
PLACEHOLDER = -99999


class FixKind(enum.Enum):
    """The two kinds of position fix a Druid tag reports."""
    GPS = ("gps", "GPS")
    ARGOS = ("argos_location", "ARGOS")

    def __init__(self, path: str, label: str):
        self.path = path
        # Written to each observation's `additional.source`, as v1 did.
        self.label = label


# Errors

class DruidError(Exception):
    """Base class for Druid client errors."""


class DruidConnectionError(DruidError):
    """Druid could not be reached, or the connection broke before a full answer arrived."""

    def __init__(self, *, what: str, error: Exception):
        self.what = what
        self.error = error
        super().__init__(f"Could not reach Druid for the {what} request: {type(error).__name__}")


class DruidBadResponse(DruidError):
    """Druid answered with a success status but a body that can't be read."""

    def __init__(self, *, what: str, reason: str):
        self.what = what
        self.reason = reason
        super().__init__(f"Druid returned an unreadable {what} response: {reason}")


class DruidRequestRejected(DruidError):
    """Druid answered with an error status."""

    def __init__(self, *, what: str, status_code: int, message: str = ""):
        self.what = what
        self.status_code = status_code
        super().__init__(message or f"Druid rejected the {what} request: HTTP {status_code}")


class DruidAuthError(DruidRequestRejected):
    """The login was refused: the username or password is wrong, or the account may not use the API."""

    def __init__(self, *, status_code: int, reason: str = ""):
        detail = f" ({reason})" if reason else ""
        super().__init__(
            what="login", status_code=status_code,
            message=f"Druid refused the login: HTTP {status_code}{detail}. "
                    "Check the Ecotopia username and password.")


class DruidTokenExpired(DruidRequestRejected):
    """A data request was refused with HTTP 401: the session token is no longer valid. Log in again."""


class DruidForbidden(DruidRequestRejected):
    """A data request was refused with HTTP 403: the account may not read this resource."""


class DruidRateLimited(DruidRequestRejected):
    """Druid refused a request with HTTP 429."""


_REJECTIONS = {401: DruidTokenExpired, 403: DruidForbidden, 429: DruidRateLimited}


# Values

class Device(NamedTuple):
    id: str
    # The device's name in observations and EarthRanger: its uuid, or its id when it has none.
    mark: str
    record: Dict[str, Any]


class DeviceList(list):
    """The devices of an account, and what of the response could not be used."""

    def __init__(self, devices=(), *, unreadable: int = 0, full_page: bool = False):
        super().__init__(devices)
        # Records without an id, which can't be fetched.
        self.unreadable = unreadable
        # The response held PAGE_SIZE records, so the account may have more devices than were listed.
        self.full_page = full_page


class FixPage(NamedTuple):
    fixes: List[Dict[str, Any]]
    # The Druid timestamp of the page's newest fix, as Druid wrote it: the cursor for the next page.
    cursor: Optional[str]


# Pure helpers

def hash_password(username: str, password: str) -> str:
    """The password as Druid's login expects it.

    The salt string includes the literal " + " separators. It must stay byte for byte as v1 built it,
    or every existing set of credentials stops working.
    """
    salted = f"{username} + druid + {password} + heifeng"
    return hashlib.sha256(salted.encode()).hexdigest()


def strip_placeholders(status: Dict[str, Any]) -> Dict[str, Any]:
    """A device status without Druid's "no reading" values (numbers at or below -99999).

    Ported from v1 unchanged: only numbers are dropped, and booleans count as numbers but are
    never low enough to be dropped.
    """
    return {key: value for key, value in status.items()
            if not (isinstance(value, (int, float)) and value <= PLACEHOLDER)}


def parse_timestamp(value: Any) -> Optional[datetime]:
    """A Druid timestamp as an aware datetime (UTC when Druid gives no offset), or None if unreadable."""
    if value in (None, ""):
        return None
    try:
        parsed = pydantic.parse_obj_as(datetime, value)
    except pydantic.ValidationError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def device_from_record(record: Any) -> Optional[Device]:
    """A device-list record as a Device, or None if it has no id."""
    if not isinstance(record, dict):
        return None
    device_id = record.get("id")
    if device_id in (None, ""):
        return None
    uuid = record.get("uuid")
    # v1 used record.get("uuid", record.get("id")), which gave None for a uuid of null. A blank uuid
    # falls back to the id here instead, so no observation is ever sent without a source.
    mark = uuid if uuid not in (None, "") else device_id
    return Device(id=str(device_id), mark=str(mark), record=record)


# Requests

def _url(endpoint: str, path: str) -> str:
    return f"{endpoint.rstrip('/')}/{path.lstrip('/')}"


async def _send(method: str, url: str, *, what: str, timeout: httpx.Timeout,
                http: Optional[httpx.AsyncClient] = None, **kwargs) -> httpx.Response:
    """One request, on `http` when given so a run's requests share its connections, else on a client of its own."""
    try:
        if http is not None:
            return await http.request(method, url, timeout=timeout, **kwargs)
        async with httpx.AsyncClient(timeout=timeout) as client:
            return await client.request(method, url, **kwargs)
    except (httpx.TransportError, httpx.DecodingError) as e:
        raise DruidConnectionError(what=what, error=e) from e


async def login(endpoint: str, username: str, password: str, *,
                timeout: httpx.Timeout = DEFAULT_TIMEOUT, http: Optional[httpx.AsyncClient] = None) -> str:
    """Log in and return the session token."""
    response = await _send(
        "POST", _url(endpoint, "/api/v2/login"), what="login", timeout=timeout, http=http,
        json={"username": username, "password": hash_password(username, password)})
    if response.status_code in (401, 403):
        raise DruidAuthError(status_code=response.status_code)
    if response.status_code == 429:
        raise DruidRateLimited(what="login", status_code=429)
    if not 200 <= response.status_code < 300:
        raise DruidRequestRejected(what="login", status_code=response.status_code)
    token = response.headers.get(TOKEN_HEADER, "").strip()
    if not token:
        # v1 would carry on with no token and fail on the next request. Druid's answer to wrong
        # credentials is undocumented, so a login that gives no token is reported as refused.
        raise DruidAuthError(status_code=response.status_code, reason="no session token in the response")
    return token


async def _get_json(endpoint: str, path: str, *, token: str, what: str, limit: int, sort: str,
                    timeout: httpx.Timeout, http: Optional[httpx.AsyncClient] = None) -> Any:
    headers = {TOKEN_HEADER: token, LIMIT_HEADER: str(limit), SORT_HEADER: sort}
    response = await _send("GET", _url(endpoint, path), what=what, timeout=timeout, http=http, headers=headers)
    if not 200 <= response.status_code < 300:
        rejection = _REJECTIONS.get(response.status_code, DruidRequestRejected)
        raise rejection(what=what, status_code=response.status_code)
    if not response.content.strip():
        return None
    try:
        return response.json()
    except ValueError as e:
        raise DruidBadResponse(what=what, reason="not JSON") from e


def _as_list(body: Any, what: str) -> list:
    if body is None or body == {} or body == []:
        return []
    if not isinstance(body, list):
        raise DruidBadResponse(what=what, reason="expected a JSON list")
    return body


async def get_devices(endpoint: str, token: str, *, timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                      http: Optional[httpx.AsyncClient] = None) -> DeviceList:
    """The account's devices.

    Read as one page of PAGE_SIZE, as v1 did: how Druid pages the device list is unknown, so a full
    page is flagged (`full_page`) rather than guessed past.
    """
    body = await _get_json(endpoint, "/api/v2/device/page/", token=token, what="device list",
                           limit=PAGE_SIZE, sort=OLDEST_FIRST, timeout=timeout, http=http)
    records = _as_list(body, "device list")
    devices = [device for device in map(device_from_record, records) if device]
    return DeviceList(devices, unreadable=len(records) - len(devices), full_page=len(records) >= PAGE_SIZE)


async def get_device_detail(endpoint: str, token: str, device_id: str, *,
                            timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                            http: Optional[httpx.AsyncClient] = None) -> Dict[str, Any]:
    """A device's detail: `status_device`, `status_env`, `survive` and `survive_time` among others."""
    body = await _get_json(endpoint, f"/api/v2/device/id/{device_id}", token=token, what="device detail",
                           limit=PAGE_SIZE, sort=OLDEST_FIRST, timeout=timeout, http=http)
    if body is None:
        return {}
    if not isinstance(body, dict):
        raise DruidBadResponse(what="device detail", reason="expected a JSON object")
    return body


def _fixes_path(kind: FixKind, device_id: str, cursor: Optional[str]) -> str:
    # The cursor goes in as Druid wrote it, without reformatting, as v1 sent it.
    return f"/api/v2/{kind.path}/device/{device_id}/page/{cursor or ''}"


def _fixes(body: Any, what: str) -> List[Dict[str, Any]]:
    return [record for record in _as_list(body, what) if isinstance(record, dict)]


async def get_latest_fixes(endpoint: str, token: str, kind: FixKind, device_id: str, *,
                           limit: int = LATEST_FIXES_LIMIT,
                           timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                           http: Optional[httpx.AsyncClient] = None) -> List[Dict[str, Any]]:
    """A device's most recent fixes of one kind, newest first: for a device seen for the first time."""
    what = f"{kind.label} fixes"
    body = await _get_json(endpoint, _fixes_path(kind, device_id, None), token=token, what=what,
                           limit=limit, sort=NEWEST_FIRST, timeout=timeout, http=http)
    return _fixes(body, what)


async def get_fixes_since(endpoint: str, token: str, kind: FixKind, device_id: str, cursor: str, *,
                          limit: int = PAGE_SIZE,
                          timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                          http: Optional[httpx.AsyncClient] = None) -> FixPage:
    """One page of a device's fixes of one kind after `cursor` (a Druid timestamp), oldest first.

    Druid returns only fixes strictly after `cursor` (checked against the live API, 2026-12-10), so a
    caller that needs fixes at a timestamp asks from just before it and drops what it already read.
    Callers still drop fixes at or before the cursor rather than rely on that. The returned cursor is
    the page's newest timestamp, or None when the page has no fix with a readable timestamp.
    """
    what = f"{kind.label} fixes"
    body = await _get_json(endpoint, _fixes_path(kind, device_id, cursor), token=token, what=what,
                           limit=limit, sort=OLDEST_FIRST, timeout=timeout, http=http)
    fixes = _fixes(body, what)
    newest = None
    for fix in fixes:
        stamp = parse_timestamp(fix.get("timestamp"))
        if stamp and (newest is None or stamp >= newest[0]):
            newest = (stamp, fix["timestamp"])
    return FixPage(fixes=fixes, cursor=newest[1] if newest else None)
