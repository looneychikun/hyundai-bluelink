# bluelink-mcp-worker

A Cloudflare Python Worker (`pywrangler`) that provides:

1. **Read-only MCP endpoint (`/mcp`)** — Stateless Streamable HTTP MCP server (`FastMCP(..., stateless_http=True, json_response=True)`) mounted on FastAPI via `workers.asgi.fetch`, protected by a constant-time Bearer token (`MCP_AUTH_TOKEN`), plus a `/health` endpoint.
   - `get_vehicle_mileage()` — Cached odometer, driving range, fuel %, and sync timestamp (1-hour KV cache; never wakes the vehicle).
   - `get_recent_mileage_logs(limit=8)` — Recent weekly mileage entries from Workers KV (`mileage_history`).
2. **Weekly mileage logger (`scheduled` cron `0 16 * * 6`)** — Runs Saturdays at 8 AM PST / 9 AM PDT, fetches cached Hyundai USA Bluelink status (strictly read-only, `refresh: "false"`), caches the token and snapshot in `BLUELINK_KV`, maintains a 104-entry rolling `mileage_history` in KV, and appends a row to Google Sheets (`Mileage!A:E`) matching `[Date (M/D/YYYY America/Los_Angeles), Starlight, Mileage, Diff, ""]`.

## Setup

1. Install dependencies:
   ```bash
   uv sync
   ```
2. Copy `.dev.vars.example` to `.dev.vars` and fill in your secrets:
   ```bash
   cp .dev.vars.example .dev.vars
   ```
3. Create a Cloudflare KV namespace and put its ID in `wrangler.jsonc`:
   ```bash
   uv run pywrangler kv namespace create BLUELINK_KV
   ```
4. Run locally:
   ```bash
   uv run pywrangler dev
   ```
5. Deploy and upload secrets:
   ```bash
   uv run pywrangler secret put MCP_AUTH_TOKEN
   uv run pywrangler secret put BLUELINK_USERNAME
   uv run pywrangler secret put BLUELINK_PASSWORD
   uv run pywrangler secret put BLUELINK_PIN
   uv run pywrangler secret put GOOGLE_SHEET_ID
   uv run pywrangler secret put GOOGLE_CLIENT_ID
   uv run pywrangler secret put GOOGLE_CLIENT_SECRET
   uv run pywrangler secret put GOOGLE_REFRESH_TOKEN
   uv run pywrangler deploy
   ```
