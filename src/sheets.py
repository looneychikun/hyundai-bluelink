"""Google Sheets v4 REST API client for appending weekly Starlight mileage rows."""

from __future__ import annotations

from datetime import UTC, datetime
import json
import logging
import time
from typing import Any
from urllib.parse import quote
from zoneinfo import ZoneInfo

import httpx

from bluelink import make_async_client

logger = logging.getLogger(__name__)

GOOGLE_TOKEN_URL = "https://oauth2.googleapis.com/token"
SHEETS_API_BASE = "https://sheets.googleapis.com/v4/spreadsheets"

SHEET_NAME = "Mileage"
DEFAULT_VEHICLE_NAME = "Starlight"
LA_TZ = ZoneInfo("America/Los_Angeles")
GOOGLE_TOKEN_KV_KEY = "google:access_token"
TOKEN_REFRESH_MARGIN_SECONDS = 60


class SheetsError(RuntimeError):
    """Raised when Google OAuth or Google Sheets API calls fail."""


def _get_env_var(env: Any, name: str, default: str | None = None) -> str | None:
    if env is None:
        return default
    value = getattr(env, name, None)
    if value is None:
        return default
    text = str(value).strip()
    return text if text else default


def _require_env_var(env: Any, name: str) -> str:
    value = _get_env_var(env, name)
    if not value:
        raise SheetsError(f"Missing required environment secret: {name}")
    return value


def format_la_date(now_utc: datetime | None = None) -> str:
    """Format a timestamp as ``M/D/YYYY`` in ``America/Los_Angeles``."""
    moment = now_utc or datetime.now(UTC)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    local_dt = moment.astimezone(LA_TZ)
    return f"{local_dt.month}/{local_dt.day}/{local_dt.year}"


def _parse_int_mileage(raw: Any) -> int | None:
    if raw is None:
        return None
    if isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        return int(round(raw))
    text = str(raw).strip().replace(",", "")
    if not text:
        return None
    try:
        return int(round(float(text)))
    except ValueError:
        return None


async def _get_google_access_token(
    env: Any,
    client: httpx.AsyncClient,
    *,
    force_refresh: bool = False,
) -> str:
    kv = getattr(env, "BLUELINK_KV", None) if env is not None else None
    now = time.time()

    if kv is not None and not force_refresh:
        raw = await kv.get(GOOGLE_TOKEN_KV_KEY)
        if raw:
            try:
                cached = json.loads(raw)
                if (
                    isinstance(cached, dict)
                    and cached.get("access_token")
                    and float(cached.get("expires_at", 0))
                    > now + TOKEN_REFRESH_MARGIN_SECONDS
                ):
                    return str(cached["access_token"])
            except (TypeError, ValueError, json.JSONDecodeError):
                pass

    client_id = _require_env_var(env, "GOOGLE_CLIENT_ID")
    client_secret = _require_env_var(env, "GOOGLE_CLIENT_SECRET")
    refresh_token = _require_env_var(env, "GOOGLE_REFRESH_TOKEN")

    resp = await client.post(
        GOOGLE_TOKEN_URL,
        data={
            "client_id": client_id,
            "client_secret": client_secret,
            "refresh_token": refresh_token,
            "grant_type": "refresh_token",
        },
        headers={"content-type": "application/x-www-form-urlencoded"},
    )
    if resp.status_code != 200:
        raise SheetsError(
            f"Google OAuth token refresh failed (HTTP {resp.status_code}): {resp.text[:300]}"
        )

    payload = resp.json()
    access_token = payload.get("access_token")
    if not access_token:
        raise SheetsError("Google OAuth token response missing access_token")

    expires_in = int(payload.get("expires_in", 3600))
    if kv is not None:
        ttl = max(60, expires_in - TOKEN_REFRESH_MARGIN_SECONDS)
        await kv.put(
            GOOGLE_TOKEN_KV_KEY,
            json.dumps(
                {
                    "access_token": str(access_token),
                    "expires_at": now + expires_in,
                }
            ),
            expirationTtl=ttl,
        )

    return str(access_token)


async def _get_last_vehicle_mileage(
    client: httpx.AsyncClient,
    *,
    access_token: str,
    sheet_id: str,
    vehicle_name: str = DEFAULT_VEHICLE_NAME,
) -> int | None:
    """Read ``Mileage!B:C`` and return the latest mileage for ``vehicle_name``.

    Interleaved rows belonging to other vehicles are ignored.
    """
    range_ref = quote(f"{SHEET_NAME}!B:C", safe="!:")
    url = f"{SHEETS_API_BASE}/{quote(sheet_id, safe='')}/values/{range_ref}"
    resp = await client.get(
        url,
        params={"valueRenderOption": "UNFORMATTED_VALUE"},
        headers={"authorization": f"Bearer {access_token}"},
    )
    if resp.status_code != 200:
        raise SheetsError(
            f"Failed reading {SHEET_NAME}!B:C (HTTP {resp.status_code}): {resp.text[:300]}"
        )

    values = resp.json().get("values") or []
    target = vehicle_name.strip().lower()

    for row in reversed(values):
        if not isinstance(row, list) or len(row) < 2:
            continue
        row_vehicle = str(row[0]).strip().lower()
        if row_vehicle != target:
            continue
        parsed = _parse_int_mileage(row[1])
        if parsed is not None:
            return parsed

    return None


async def append_mileage_row(
    env: Any,
    *,
    odometer_miles: int,
    vehicle_name: str = DEFAULT_VEHICLE_NAME,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Append a ``Mileage!A:E`` row matching ``[Date, Vehicle, Mileage, Diff, Notes]``."""
    sheet_id = _require_env_var(env, "GOOGLE_SHEET_ID")
    date_str = format_la_date(now_utc)
    mileage_int = int(odometer_miles)

    async with make_async_client(timeout=20.0) as client:
        access_token = await _get_google_access_token(env, client)

        try:
            previous_mileage = await _get_last_vehicle_mileage(
                client,
                access_token=access_token,
                sheet_id=sheet_id,
                vehicle_name=vehicle_name,
            )
        except SheetsError as exc:
            if "HTTP 401" not in str(exc):
                raise
            access_token = await _get_google_access_token(
                env, client, force_refresh=True
            )
            previous_mileage = await _get_last_vehicle_mileage(
                client,
                access_token=access_token,
                sheet_id=sheet_id,
                vehicle_name=vehicle_name,
            )

        diff_int = (
            mileage_int - previous_mileage if previous_mileage is not None else 0
        )
        row = [date_str, vehicle_name, mileage_int, diff_int, ""]

        range_ref = quote(f"{SHEET_NAME}!A:E", safe="!:")
        append_url = (
            f"{SHEETS_API_BASE}/{quote(sheet_id, safe='')}/values/{range_ref}:append"
        )
        append_resp = await client.post(
            append_url,
            params={
                "valueInputOption": "USER_ENTERED",
                "insertDataOption": "INSERT_ROWS",
            },
            json={
                "majorDimension": "ROWS",
                "values": [row],
            },
            headers={
                "authorization": f"Bearer {access_token}",
                "content-type": "application/json",
            },
        )
        if append_resp.status_code != 200:
            raise SheetsError(
                f"Failed appending row to {SHEET_NAME}!A:E "
                f"(HTTP {append_resp.status_code}): {append_resp.text[:300]}"
            )

        body = append_resp.json()
        updated_range = (body.get("updates") or {}).get("updatedRange")

    return {
        "date": date_str,
        "vehicle": vehicle_name,
        "mileage": mileage_int,
        "diff": diff_int,
        "notes": "",
        "previous_mileage": previous_mileage,
        "updated_range": updated_range,
    }
