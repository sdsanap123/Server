# PulseDeck Options API Server

FastAPI backend for the **PulseDeck** Android app: market scanner daemon, Telegram alerts, Google Sheets + local SQLite recommendations store, live Upstox option suggestions, and paper trading with automatic exits.

## Quick Start (Local)

```powershell
cd F:\Android\Option\Server
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env   # fill in your keys
uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```

Interactive API docs: `http://localhost:8000/docs`

### Required `.env` Keys (no spaces around `=`, no quotes)

```env
UPSTOX_API_KEY=your_api_key
UPSTOX_API_SECRET=your_api_secret
UPSTOX_REDIRECT_URI=https://your-server.onrender.com/auth/upstox/callback
GSHEET_WEBHOOK_URL=https://script.google.com/macros/s/.../exec
TELEGRAM_BOT_TOKEN=your_bot_token
TELEGRAM_CHAT_ID=your_chat_id
API_KEY=                         # optional; if set, Android sends X-API-Key
```

## Deploy on Render

1. Push this folder (excluding `.env` and `.venv`) to GitHub.
2. On [render.com](https://render.com) → **New + → Web Service**, connect the repo (Docker is auto-detected from `Dockerfile`).
3. Add the environment variables above in **Environment → Save Changes**.
4. Set the exact same `UPSTOX_REDIRECT_URI` in your **Upstox Developer Console**.
5. Keep awake during market hours using **cron-job.org**:
   - **URL:** `https://<your-service>.onrender.com/health`
   - **Schedule:** Every 10 min, Mon–Fri, `09:00–15:50 IST` (`Asia/Kolkata`)

## Key Endpoints

| Method | Path | Purpose |
|--------|------|---------|
| `GET` | `/health` | Server health, IST time, market hours, Upstox status |
| `GET` | `/status` | Background scanner & Telegram alert status |
| `GET` | `/auth/upstox/login?redirect=true` | Start daily Upstox OAuth login |
| `GET` | `/auth/upstox/callback` | Exchange OAuth code & return to Android app |
| `POST` | `/scan` | Trigger a manual Nifty 50 scan |
| `POST` | `/settings/telegram?enabled=true\|false` | Globally enable/disable Telegram alerts |
| `GET` | `/recommendations` | Filtered saved recommendations |
| `GET` | `/recommendations/recent?minutes=60` | Signals generated in the last N minutes |
| `GET` | `/recommendations/export` | Download filtered recommendations as CSV |
| `POST` | `/recommendations/sync` | Force-pull all rows from Google Sheets into SQLite |
| `GET` | `/options/suggest` | Closest ATM & ITM option contracts with `lot_size` & LTP |
| `GET` | `/paper-funds` | Available paper wallet balance |
| `POST` | `/paper-funds/add` | Add paper money (`{"amount": 50000}`) |
| `GET` | `/paper-trades` | List open/closed paper trades (refreshes LTP & auto-exits) |
| `POST` | `/paper-trades` | Buy an option paper trade (uses real `lot_size`) |
| `POST` | `/paper-trades/{id}/close` | Manually close an open paper trade |

> **Note:** Upstox is used **read-only** for market data, option contracts, and live LTP quotes. No real orders are ever placed.
