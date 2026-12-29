# Options Signal API Server

FastAPI backend for the Android client (created without modifying `f:\PC apps\Options`).

## Quick Start (Local)

```powershell
cd F:\Android\Option\Server
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env   # fill in your tokens
uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```

Interactive API docs: `http://localhost:8000/docs`

## Endpoints

| Method | Path | Purpose |
|--------|------|---------|
| `GET` | `/health` | Health check, IST time, market hours, Upstox status |
| `GET` | `/recommendations` | Filtered recommendations (`start_date`, `end_date`, `symbol`, `direction`, `min_ai_score`, `validity_days`) |
| `GET` | `/recommendations/export` | Download filtered recommendations as CSV |
| `GET` | `/recommendations/dates` | Available trading dates |
| `GET` | `/recommendations/stats` | Summary metrics |
| `POST` | `/backtest` | Run backtest on a list of signals (auto-fills 1.5R target when `target <= 0`) |

If `API_KEY` is set in `.env`, send header `X-API-Key: <value>` from your Android app on all endpoints except `/health`.

## Docker Deployment

```bash
docker build -t options-server .
docker run -d --env-file .env -p 8000:8000 options-server
```
