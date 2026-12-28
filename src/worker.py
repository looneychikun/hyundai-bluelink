"""Cloudflare Python Worker entrypoint for bluelink-mcp-worker.

Responsibilities:
1. Read-only stateless Streamable HTTP MCP server mounted at ``/mcp`` (via
   FastAPI + ``workers.asgi.fetch``), protected with constant-time Bearer auth,
   plus ``/health``.
2. Weekly cron handler (``0 16 * * 6``) that fetches cached Hyundai USA
   Bluelink vehicle status (never waking the vehicle), caches token + snapshot
   in ``BLUELINK_KV``, maintains a 104-entry rolling ``mileage_history``, and
   appends a row to Google Sheets ``Mileage!A:E``.
"""

from contextlib import AsyncExitStack, asynccontextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
import hmac
import json
import logging
from typing import Any

from workers import WorkerEntrypoint, asgi

from bluelink import (
    DEFAULT_VEHICLE_NAME,
    append_mileage_history,
    fetch_cached_vehicle_status,
    get_env_var,
    get_recent_mileage_logs as load_recent_mileage_logs,
)
from sheets import append_mileage_row

logger = logging.getLogger(__name__)

_current_env: ContextVar[Any] = ContextVar("worker_env", default=None)


def _is_valid_bearer_token(auth_header: str | None, expected_token: str | None) -> bool:
    """Constant-time Bearer token check."""
    if not auth_header or not expected_token:
        return False
    scheme, _, provided = auth_header.partition(" ")
    if scheme.lower() != "bearer" or not provided:
        return False
    return hmac.compare_digest(
        provided.encode("utf-8"), expected_token.encode("utf-8")
    )


def _get_header(scope: dict[str, Any], name: bytes) -> str | None:
    target = name.lower()
    for key, value in scope.get("headers") or ():
        if key.lower() == target:
            return value.decode("latin-1")
    return None


async def _send_json_response(
    send: Any,
    status_code: int,
    payload: dict[str, Any],
    *,
    extra_headers: list[tuple[bytes, bytes]] | None = None,
) -> None:
    body = json.dumps(payload).encode("utf-8")
    headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    if extra_headers:
        headers.extend(extra_headers)
    await send(
        {
            "type": "http.response.start",
            "status": status_code,
            "headers": headers,
        }
    )
    await send(
        {
            "type": "http.response.body",
            "body": body,
            "more_body": False,
        }
    )


class McpAuthAndEnvMiddleware:
    """Pure ASGI middleware that binds Worker env and protects ``/mcp``."""

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        env = scope.get("env") or _current_env.get()
        token = _current_env.set(env)
        try:
            path = scope.get("path", "")
            if path == "/mcp" or path.startswith("/mcp/"):
                expected_token = get_env_var(env, "MCP_AUTH_TOKEN")
                if not expected_token:
                    await _send_json_response(
                        send,
                        503,
                        {"error": "MCP_AUTH_TOKEN is not configured"},
                    )
                    return

                auth_header = _get_header(scope, b"authorization")
                if not _is_valid_bearer_token(auth_header, expected_token):
                    await _send_json_response(
                        send,
                        401,
                        {"error": "Unauthorized"},
                        extra_headers=[(b"www-authenticate", b"Bearer")],
                    )
                    return

                # Avoid a 307 redirect when clients POST directly to /mcp.
                if path == "/mcp":
                    scope = {**scope, "path": "/mcp/"}

            await self.app(scope, receive, send)
        finally:
            _current_env.reset(token)


def create_mcp_server() -> Any:
    """Build a fresh stateless Streamable HTTP FastMCP server instance."""
    from mcp.server.fastmcp import FastMCP
    from mcp.server.transport_security import TransportSecuritySettings

    mcp = FastMCP(
        "bluelink-mcp-worker",
        instructions=(
            "Read-only Hyundai Bluelink mileage and vehicle status server "
            "for Starlight. Never wakes the vehicle."
        ),
        stateless_http=True,
        json_response=True,
        streamable_http_path="/",
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=False
        ),
    )

    @mcp.tool()
    async def get_vehicle_mileage() -> dict[str, Any]:
        """Return cached odometer reading, driving range, fuel percentage, and sync timestamp."""
        env = _current_env.get()
        snapshot = await fetch_cached_vehicle_status(env)
        result: dict[str, Any] = {
            "vehicle": snapshot.get("vehicle", DEFAULT_VEHICLE_NAME),
            "odometer_miles": snapshot.get("odometer_miles"),
            "range": snapshot.get("range"),
            "range_unit": snapshot.get("range_unit"),
            "fuel_percent": snapshot.get("fuel_percent"),
            "low_fuel_warning": snapshot.get("low_fuel_warning"),
            "synced_at": snapshot.get("synced_at"),
            "fetched_at": snapshot.get("fetched_at"),
            "cached": snapshot.get("cached", False),
        }
        if "ev_battery_percent" in snapshot:
            result["ev_battery_percent"] = snapshot["ev_battery_percent"]
        return result

    @mcp.tool()
    async def get_recent_mileage_logs(limit: int = 8) -> dict[str, Any]:
        """Return recent weekly mileage logs stored in Workers KV (newest first)."""
        env = _current_env.get()
        logs = await load_recent_mileage_logs(env, limit=limit)
        return {
            "vehicle": DEFAULT_VEHICLE_NAME,
            "count": len(logs),
            "limit": max(1, min(int(limit), 104)),
            "logs": logs,
        }

    return mcp


def create_app() -> Any:
    """Build the FastAPI app with the MCP server mounted at ``/mcp``.

    Importing FastAPI/FastMCP lazily avoids Cloudflare Workers' startup
    entropy restriction (e.g. OpenTelemetry calling ``uuid4()`` on import),
    and building a lightweight app per request keeps every ASGI lifespan
    cycle isolated (``StreamableHTTPSessionManager.run()`` can only run once
    per instance).
    """
    from fastapi import FastAPI

    mcp = create_mcp_server()
    mcp_http_app = mcp.streamable_http_app()

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        async with AsyncExitStack() as stack:
            await stack.enter_async_context(mcp.session_manager.run())
            yield

    app = FastAPI(
        title="bluelink-mcp-worker",
        lifespan=lifespan,
    )
    app.add_middleware(McpAuthAndEnvMiddleware)

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok", "service": "bluelink-mcp-worker"}

    app.mount("/mcp", mcp_http_app)
    return app


async def run_weekly_mileage_logger(env: Any) -> dict[str, Any]:
    """Fetch cached Hyundai status, append to Google Sheets, and record in KV."""
    snapshot = await fetch_cached_vehicle_status(env, bypass_snapshot_cache=True)
    odometer_miles = snapshot.get("odometer_miles")
    if odometer_miles is None:
        raise RuntimeError("Bluelink status response did not contain an odometer reading")

    sheet_row = await append_mileage_row(
        env,
        odometer_miles=int(odometer_miles),
        vehicle_name=DEFAULT_VEHICLE_NAME,
    )

    history_entry: dict[str, Any] = {
        "date": sheet_row["date"],
        "vehicle": sheet_row["vehicle"],
        "mileage": sheet_row["mileage"],
        "diff": sheet_row["diff"],
        "notes": sheet_row["notes"],
        "range": snapshot.get("range"),
        "range_unit": snapshot.get("range_unit"),
        "fuel_percent": snapshot.get("fuel_percent"),
        "synced_at": snapshot.get("synced_at"),
        "logged_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
    }
    await append_mileage_history(env, history_entry)
    logger.info(
        "Logged weekly mileage for %s: %s mi (diff %+d) on %s",
        sheet_row["vehicle"],
        sheet_row["mileage"],
        sheet_row["diff"],
        sheet_row["date"],
    )
    return history_entry


class Default(WorkerEntrypoint):
    """Cloudflare Python Worker entrypoint for HTTP (MCP) and Cron triggers."""

    async def fetch(self, request: Any) -> Any:
        token = _current_env.set(self.env)
        try:
            app = create_app()
            return await asgi.fetch(app, request, self.env, self.ctx)
        finally:
            _current_env.reset(token)

    async def scheduled(
        self, controller: Any, env: Any = None, ctx: Any = None
    ) -> None:
        runtime_env = env or self.env
        await run_weekly_mileage_logger(runtime_env)
