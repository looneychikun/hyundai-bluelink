"""Read-only Hyundai USA Bluelink client using async httpx and Workers KV.

Endpoints, headers, and payload shapes mirror ``HyundaiBlueLinkApiUSA.py`` from
``Hyundai-Kia-Connect/hyundai_kia_connect_api``. Every request sends
``refresh: "false"`` so the vehicle is never woken up.
"""

from __future__ import annotations

from datetime import UTC, datetime
import json
import logging
import sys
import time
from typing import Any
from zoneinfo import ZoneInfo

import httpx

logger = logging.getLogger(__name__)


class _WorkersFetchTransport(httpx.AsyncBaseTransport):
    """httpx AsyncBaseTransport backed by Cloudflare Workers JS ``fetch()``."""

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        import js
        from pyodide.ffi import to_js

        headers = {
            k: v
            for k, v in request.headers.items()
            if k.lower()
            not in {"host", "content-length", "connection", "accept-encoding"}
        }
        init: dict[str, Any] = {
            "method": request.method,
            "headers": headers,
        }
        body = request.read()
        if body and request.method.upper() not in ("GET", "HEAD"):
            init["body"] = body.decode("utf-8")

        js_resp = await js.fetch(
            str(request.url),
            to_js(init, dict_converter=js.Object.fromEntries),
        )
        array_buf = await js_resp.arrayBuffer()
        content = bytes(array_buf.to_bytes())
        resp_headers = [(k, v) for k, v in js_resp.headers.entries()]
        return httpx.Response(
            status_code=int(js_resp.status),
            headers=resp_headers,
            content=content,
            request=request,
        )


def make_async_client(*, timeout: float = 20.0) -> httpx.AsyncClient:
    """Return an ``httpx.AsyncClient`` compatible with both Workers and CPython."""
    if sys.platform == "emscripten":
        return httpx.AsyncClient(transport=_WorkersFetchTransport(), timeout=timeout)
    return httpx.AsyncClient(timeout=timeout)

BASE_HOST = "api.telematics.hyundaiusa.com"
ORIGIN = f"https://{BASE_HOST}"
LOGIN_URL = f"{ORIGIN}/v2/ac/oauth/token"
API_BASE = f"{ORIGIN}/ac/v2"

# Public MyHyundai SPA client credentials from HyundaiBlueLinkApiUSA.py
CLIENT_ID = "m66129Bb-em93-SPAHYN-bZ91-am4540zp19920"
CLIENT_SECRET = "v558o935-6nne-423i-baa8"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/75.0.3770.142 Safari/537.36"
)

LA_TZ = ZoneInfo("America/Los_Angeles")
DEFAULT_VEHICLE_NAME = "Starlight"

# KV keys and limits
TOKEN_KV_KEY = "bluelink:token"
SNAPSHOT_KV_KEY = "bluelink:latest_snapshot"
HISTORY_KV_KEY = "mileage_history"

SNAPSHOT_TTL_SECONDS = 3600  # 1 hour
TOKEN_KV_TTL_SECONDS = 3600  # 1 hour KV TTL; proactive refresh uses expires_at
TOKEN_REFRESH_MARGIN_SECONDS = 60
MAX_HISTORY_ENTRIES = 104  # ~2 years of weekly logs

DISTANCE_UNITS: dict[int | None, str | None] = {
    None: None,
    0: None,
    1: "km",
    2: "mi",
    3: "mi",
}


class BluelinkError(RuntimeError):
    """Base error for Bluelink API failures."""


class BluelinkAuthError(BluelinkError):
    """Raised when Bluelink authentication fails or a token is rejected."""


def get_env_var(env: Any, name: str, default: str | None = None) -> str | None:
    """Safely read a string binding/secret from a Cloudflare Workers ``env``."""
    if env is None:
        return default
    value = getattr(env, name, None)
    if value is None:
        return default
    text = str(value).strip()
    return text if text else default


def _require_env_var(env: Any, name: str) -> str:
    value = get_env_var(env, name)
    if not value:
        raise BluelinkError(f"Missing required environment secret: {name}")
    return value


def _get_kv(env: Any) -> Any | None:
    if env is None:
        return None
    return getattr(env, "BLUELINK_KV", None)


async def _kv_get_json(kv: Any, key: str) -> Any | None:
    if kv is None:
        return None
    raw = await kv.get(key)
    if not raw:
        return None
    try:
        return json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        logger.warning("Ignoring corrupt JSON stored in KV key %s", key)
        return None


async def _kv_put_json(
    kv: Any, key: str, value: Any, *, ttl_seconds: int | None = None
) -> None:
    if kv is None:
        return
    serialized = json.dumps(value)
    if ttl_seconds is not None:
        await kv.put(key, serialized, expirationTtl=max(60, int(ttl_seconds)))
    else:
        await kv.put(key, serialized)


def _current_la_offset_hours() -> int:
    offset = datetime.now(LA_TZ).utcoffset()
    if offset is None:
        return -8
    return int(offset.total_seconds() // 3600)


def _base_headers() -> dict[str, str]:
    """Headers matching HyundaiBlueLinkApiUSA.API_HEADERS (always read-only)."""
    return {
        "content-type": "application/json;charset=UTF-8",
        "accept": "application/json, text/plain, */*",
        "accept-language": "en-US,en;q=0.9",
        "user-agent": USER_AGENT,
        "origin": ORIGIN,
        "referer": f"{ORIGIN}/login",
        "from": "SPA",
        "to": "ISS",
        "language": "0",
        "offset": str(_current_la_offset_hours()),
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "refresh": "false",
        "encryptFlag": "false",
        "brandIndicator": "H",
        "client_id": CLIENT_ID,
        "clientSecret": CLIENT_SECRET,
    }


def _authenticated_headers(
    username: str, access_token: str, pin: str
) -> dict[str, str]:
    headers = _base_headers()
    headers["username"] = username
    headers["accessToken"] = access_token
    headers["blueLinkServicePin"] = pin
    return headers


def _vehicle_headers(
    username: str,
    access_token: str,
    pin: str,
    *,
    reg_id: str,
    generation: str,
    vin: str,
) -> dict[str, str]:
    headers = _authenticated_headers(username, access_token, pin)
    headers["registrationId"] = reg_id
    headers["gen"] = str(generation)
    headers["vin"] = vin
    # Explicitly guarantee read-only cached status (never wake the vehicle).
    headers["refresh"] = "false"
    return headers


def _check_bluelink_errors(payload: dict[str, Any]) -> None:
    if "errorCode" not in payload:
        return
    code = str(payload.get("errorCode", ""))
    system = str(payload.get("systemName", ""))
    function = str(payload.get("functionName", ""))
    message = str(payload.get("errorMessage", "Unknown Bluelink API error"))
    suffix = f" [{system}/{function}]" if system or function else ""
    detail = f"Bluelink API Error {code}{suffix}: {message}"

    if code in {"401", "403"} or system == "IDM" or "token" in message.lower():
        raise BluelinkAuthError(detail)
    raise BluelinkError(detail)


def _get_nested(data: Any, *keys: str | int) -> Any:
    current = data
    for key in keys:
        if isinstance(key, int):
            if isinstance(current, list) and 0 <= key < len(current):
                current = current[key]
            else:
                return None
        elif isinstance(current, dict):
            current = current.get(key)
        else:
            return None
        if current is None:
            return None
    return current


def _float_or_none(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _parse_sync_timestamp(raw_dt: str | None) -> str | None:
    """Normalize Hyundai's ``dateTime`` string to an ISO-8601 UTC timestamp."""
    if not raw_dt:
        return None
    text = str(raw_dt).strip()
    if not text:
        return None
    compact = (
        text.replace("-", "")
        .replace("T", "")
        .replace(":", "")
        .replace("Z", "")
    )
    try:
        parsed = datetime.strptime(compact[:14], "%Y%m%d%H%M%S").replace(tzinfo=UTC)
        return parsed.isoformat().replace("+00:00", "Z")
    except ValueError:
        return text


async def _login(
    client: httpx.AsyncClient, username: str, password: str
) -> dict[str, Any]:
    response = await client.post(
        LOGIN_URL,
        json={"username": username, "password": password},
        headers=_base_headers(),
    )
    if response.status_code in (401, 403):
        raise BluelinkAuthError(
            f"Bluelink login rejected (HTTP {response.status_code})"
        )
    response.raise_for_status()
    payload = response.json()
    _check_bluelink_errors(payload)
    access_token = payload.get("access_token")
    if not access_token:
        raise BluelinkAuthError("Bluelink login response missing access_token")

    expires_in = _float_or_none(payload.get("expires_in")) or 1800.0
    now = time.time()
    return {
        "access_token": str(access_token),
        "refresh_token": payload.get("refresh_token"),
        "expires_at": now + expires_in,
        "obtained_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
    }


async def _refresh_or_login(
    client: httpx.AsyncClient,
    username: str,
    password: str,
    cached_token: dict[str, Any] | None,
) -> dict[str, Any]:
    """Use Hyundai USA's refresh flow when possible, falling back to full login."""
    refresh_token = cached_token.get("refresh_token") if cached_token else None
    if refresh_token:
        try:
            # Hyundai USA's /v2/ac/oauth/token requires username & password
            # alongside grant_type=refresh_token & refresh_token.
            response = await client.post(
                LOGIN_URL,
                json={
                    "username": username,
                    "password": password,
                    "grant_type": "refresh_token",
                    "refresh_token": refresh_token,
                },
                headers=_base_headers(),
            )
            if response.status_code == 200:
                payload = response.json()
                _check_bluelink_errors(payload)
                if payload.get("access_token"):
                    expires_in = _float_or_none(payload.get("expires_in")) or 1800.0
                    return {
                        "access_token": str(payload["access_token"]),
                        "refresh_token": payload.get("refresh_token") or refresh_token,
                        "expires_at": time.time() + expires_in,
                        "obtained_at": datetime.now(UTC)
                        .isoformat()
                        .replace("+00:00", "Z"),
                    }
        except Exception as exc:
            logger.warning("Bluelink token refresh failed; falling back to login: %s", exc)

    return await _login(client, username, password)


async def _get_access_token(
    client: httpx.AsyncClient,
    kv: Any,
    username: str,
    password: str,
    *,
    force_relogin: bool = False,
) -> str:
    cached = None if force_relogin else await _kv_get_json(kv, TOKEN_KV_KEY)
    now = time.time()

    if (
        isinstance(cached, dict)
        and cached.get("access_token")
        and _float_or_none(cached.get("expires_at")) is not None
        and float(cached["expires_at"]) > now + TOKEN_REFRESH_MARGIN_SECONDS
    ):
        return str(cached["access_token"])

    token_data = (
        await _login(client, username, password)
        if force_relogin
        else await _refresh_or_login(client, username, password, cached)
    )
    await _kv_put_json(kv, TOKEN_KV_KEY, token_data, ttl_seconds=TOKEN_KV_TTL_SECONDS)
    return str(token_data["access_token"])


def _select_vehicle(
    enrolled: list[dict[str, Any]],
    *,
    target_vin: str | None,
    target_name: str,
) -> dict[str, Any]:
    details_list: list[dict[str, Any]] = [
        entry["vehicleDetails"]
        for entry in enrolled
        if isinstance(entry, dict) and isinstance(entry.get("vehicleDetails"), dict)
    ]
    if not details_list:
        raise BluelinkError("No enrolled vehicles returned by Hyundai Bluelink")

    if target_vin:
        want_vin = target_vin.upper()
        for vehicle in details_list:
            if str(vehicle.get("vin", "")).upper() == want_vin:
                return vehicle
        raise BluelinkError(f"Configured BLUELINK_VIN '{target_vin}' not found on account")

    want_name = target_name.strip().lower()
    for vehicle in details_list:
        if str(vehicle.get("nickName", "")).strip().lower() == want_name:
            return vehicle

    for vehicle in details_list:
        if vehicle.get("enrollmentStatus") != "CANCELLED":
            return vehicle

    return details_list[0]


def _extract_snapshot(
    vehicle_details: dict[str, Any],
    vehicle_status: dict[str, Any],
    *,
    default_vehicle_name: str,
) -> dict[str, Any]:
    # HyundaiBlueLinkApiUSA takes the max of vehicleDetails.odometer and vehicleStatus.odometer.
    odometer_candidates = [
        value
        for value in (
            _float_or_none(vehicle_details.get("odometer")),
            _float_or_none(vehicle_status.get("odometer")),
        )
        if value is not None
    ]
    odometer_raw = max(odometer_candidates) if odometer_candidates else None
    odometer_miles = int(round(odometer_raw)) if odometer_raw is not None else None

    # Driving range: check EV/PHEV/HEV totalAvailableRange first, then ICE dte, then gasModeRange.
    range_value = _float_or_none(
        _get_nested(
            vehicle_status,
            "evStatus",
            "drvDistance",
            0,
            "rangeByFuel",
            "totalAvailableRange",
            "value",
        )
    )
    range_unit_code = _get_nested(
        vehicle_status,
        "evStatus",
        "drvDistance",
        0,
        "rangeByFuel",
        "totalAvailableRange",
        "unit",
    )

    if range_value is None:
        range_value = _float_or_none(_get_nested(vehicle_status, "dte", "value"))
        range_unit_code = _get_nested(vehicle_status, "dte", "unit")

    if range_value is None:
        range_value = _float_or_none(
            _get_nested(
                vehicle_status,
                "evStatus",
                "drvDistance",
                0,
                "rangeByFuel",
                "gasModeRange",
                "value",
            )
        )
        range_unit_code = _get_nested(
            vehicle_status,
            "evStatus",
            "drvDistance",
            0,
            "rangeByFuel",
            "gasModeRange",
            "unit",
        )

    range_unit = (
        DISTANCE_UNITS.get(int(range_unit_code))
        if isinstance(range_unit_code, (int, float))
        else None
    )

    fuel_percent = _float_or_none(vehicle_status.get("fuelLevel"))
    ev_battery_percent = _float_or_none(
        _get_nested(vehicle_status, "evStatus", "batteryStatus")
    )
    synced_at = _parse_sync_timestamp(vehicle_status.get("dateTime"))
    fetched_at = datetime.now(UTC).isoformat().replace("+00:00", "Z")

    nickname = str(vehicle_details.get("nickName") or default_vehicle_name).strip()

    snapshot: dict[str, Any] = {
        "vehicle": nickname or default_vehicle_name,
        "vin": vehicle_details.get("vin"),
        "model": vehicle_details.get("modelCode"),
        "odometer_miles": odometer_miles,
        "odometer_raw": odometer_raw,
        "range": range_value,
        "range_unit": range_unit or ("mi" if range_value is not None else None),
        "fuel_percent": fuel_percent,
        "low_fuel_warning": vehicle_status.get("lowFuelLight"),
        "synced_at": synced_at,
        "fetched_at": fetched_at,
        "cached": False,
    }
    if ev_battery_percent is not None:
        snapshot["ev_battery_percent"] = ev_battery_percent
    return snapshot


async def _fetch_status_once(
    client: httpx.AsyncClient,
    *,
    username: str,
    pin: str,
    access_token: str,
    target_vin: str | None,
    target_name: str,
) -> dict[str, Any]:
    enrollment_url = f"{API_BASE}/enrollment/details/{username}"
    enrollment_resp = await client.get(
        enrollment_url,
        headers=_authenticated_headers(username, access_token, pin),
    )
    if enrollment_resp.status_code in (401, 403):
        raise BluelinkAuthError(
            f"Bluelink enrollment lookup rejected (HTTP {enrollment_resp.status_code})"
        )
    enrollment_resp.raise_for_status()
    enrollment_json = enrollment_resp.json()
    _check_bluelink_errors(enrollment_json)

    enrolled = enrollment_json.get("enrolledVehicleDetails")
    if not isinstance(enrolled, list):
        raise BluelinkAuthError("Missing enrolledVehicleDetails in Bluelink response")

    vehicle_details = _select_vehicle(
        enrolled, target_vin=target_vin, target_name=target_name
    )

    reg_id = str(vehicle_details["regid"])
    vin = str(vehicle_details["vin"])
    generation = str(vehicle_details.get("vehicleGeneration", "2"))

    status_url = f"{API_BASE}/rcs/rvs/vehicleStatus"
    status_resp = await client.get(
        status_url,
        headers=_vehicle_headers(
            username,
            access_token,
            pin,
            reg_id=reg_id,
            generation=generation,
            vin=vin,
        ),
    )
    if status_resp.status_code in (401, 403):
        raise BluelinkAuthError(
            f"Bluelink vehicleStatus rejected (HTTP {status_resp.status_code})"
        )
    status_resp.raise_for_status()
    status_json = status_resp.json()
    _check_bluelink_errors(status_json)

    vehicle_status = status_json.get("vehicleStatus")
    if not isinstance(vehicle_status, dict):
        raise BluelinkError("Missing vehicleStatus in Bluelink response")

    return _extract_snapshot(
        vehicle_details, vehicle_status, default_vehicle_name=target_name
    )


async def fetch_cached_vehicle_status(
    env: Any,
    *,
    bypass_snapshot_cache: bool = False,
) -> dict[str, Any]:
    """Return read-only Hyundai USA vehicle status (never wakes the vehicle).

    Serves from the 1-hour KV snapshot cache unless ``bypass_snapshot_cache`` is
    True (used by the weekly scheduled job) or the cache is empty/expired.
    """
    kv = _get_kv(env)

    if not bypass_snapshot_cache:
        cached_snapshot = await _kv_get_json(kv, SNAPSHOT_KV_KEY)
        if isinstance(cached_snapshot, dict) and cached_snapshot.get("odometer_miles") is not None:
            result = dict(cached_snapshot)
            result["cached"] = True
            return result

    username = _require_env_var(env, "BLUELINK_USERNAME")
    password = _require_env_var(env, "BLUELINK_PASSWORD")
    pin = get_env_var(env, "BLUELINK_PIN", "") or ""
    target_vin = get_env_var(env, "BLUELINK_VIN")
    target_name = get_env_var(env, "BLUELINK_VEHICLE_NAME", DEFAULT_VEHICLE_NAME) or DEFAULT_VEHICLE_NAME

    async with make_async_client(timeout=20.0) as client:
        access_token = await _get_access_token(client, kv, username, password)
        try:
            snapshot = await _fetch_status_once(
                client,
                username=username,
                pin=pin,
                access_token=access_token,
                target_vin=target_vin,
                target_name=target_name,
            )
        except BluelinkAuthError:
            # Cached token may have been invalidated server-side; re-login once.
            access_token = await _get_access_token(
                client, kv, username, password, force_relogin=True
            )
            snapshot = await _fetch_status_once(
                client,
                username=username,
                pin=pin,
                access_token=access_token,
                target_vin=target_vin,
                target_name=target_name,
            )

    await _kv_put_json(kv, SNAPSHOT_KV_KEY, snapshot, ttl_seconds=SNAPSHOT_TTL_SECONDS)
    return snapshot


async def get_recent_mileage_logs(
    env: Any, *, limit: int = 8
) -> list[dict[str, Any]]:
    """Return up to ``limit`` most recent entries from KV ``mileage_history``."""
    kv = _get_kv(env)
    clamped_limit = max(1, min(int(limit), MAX_HISTORY_ENTRIES))
    history = await _kv_get_json(kv, HISTORY_KV_KEY)
    if not isinstance(history, list):
        return []
    recent = history[-clamped_limit:]
    recent.reverse()
    return recent


async def append_mileage_history(
    env: Any, entry: dict[str, Any]
) -> list[dict[str, Any]]:
    """Append an entry to KV ``mileage_history``, retaining the last 104 entries."""
    kv = _get_kv(env)
    history = await _kv_get_json(kv, HISTORY_KV_KEY)
    if not isinstance(history, list):
        history = []
    history.append(entry)
    trimmed = history[-MAX_HISTORY_ENTRIES:]
    await _kv_put_json(kv, HISTORY_KV_KEY, trimmed)
    return trimmed
