"""FastAPI backend for the Options Signal Scanner & Backtester (Android / cloud client)."""

import asyncio
import io
import json
import os
import sqlite3
import time
from datetime import datetime, timedelta
from typing import Optional

import pandas as pd
import pytz
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, File, Form, Header, HTTPException, Query, UploadFile

load_dotenv()
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, RedirectResponse, StreamingResponse
from pydantic import BaseModel

from utils.database import (
    get_available_dates,
    get_db_stats,
    get_recommendations,
    sync_from_remote,
)
from utils.upstox_client import (
    _candles_to_df,
    _get_session,
    exchange_code_for_token,
    fetch_intraday_upstox,
    get_instrument_key,
    get_login_url,
    is_configured,
)
from scanner import (
    WORKER_STATUS,
    is_market_session,
    run_scan_cycle,
    start_background_scanner,
    subscribe_signals,
    unsubscribe_signals,
)
from utils.state_store import init_state_store

_OPT_CONTRACTS_CACHE: dict[str, list[dict]] = {}
_OI_CACHE: dict[str, dict] = {}


def _fetch_upstox_oi(symbol: str) -> dict:
    """Fetch Upstox Option Chain OI summary (PCR, Max Call OI, Max Put OI)."""
    now = time.time()
    cached = _OI_CACHE.get(symbol)
    if cached and (now - cached["ts"]) < 600 and cached["data"]:
        return cached["data"]
    ikey = get_instrument_key(symbol)
    token = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()
    if not ikey or not token:
        return {}
    try:
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        s = _get_session()
        c_resp = s.get("https://api.upstox.com/v2/option/contract", params={"instrument_key": ikey}, headers=headers, timeout=8)
        contracts = c_resp.json().get("data", []) if c_resp.status_code == 200 else []
        expiries = sorted({c.get("expiry") for c in contracts if c.get("expiry")})
        if not expiries:
            return {}
        oc_resp = s.get(
            "https://api.upstox.com/v2/option/chain",
            params={"instrument_key": ikey, "expiry_date": expiries[0]},
            headers=headers,
            timeout=8,
        )
        if oc_resp.status_code != 200:
            return {}
        ce_oi, pe_oi = {}, {}
        for rec in oc_resp.json().get("data", []):
            strike = rec.get("strike_price")
            ce = (rec.get("call_options") or {}).get("market_data") or {}
            pe = (rec.get("put_options") or {}).get("market_data") or {}
            if ce.get("oi"):
                ce_oi[strike] = ce_oi.get(strike, 0) + ce["oi"]
            if pe.get("oi"):
                pe_oi[strike] = pe_oi.get(strike, 0) + pe["oi"]
        tot_ce, tot_pe = sum(ce_oi.values()), sum(pe_oi.values())
        data = {
            "pcr": round(tot_pe / tot_ce, 2) if tot_ce else None,
            "max_ce_strike": max(ce_oi, key=ce_oi.get) if ce_oi else None,
            "max_pe_strike": max(pe_oi, key=pe_oi.get) if pe_oi else None,
        }
        if data["pcr"] is not None:
            _OI_CACHE[symbol] = {"ts": now, "data": data}
        return data
    except Exception:
        return {}


def _find_option_contract(symbol: str, signal_date, entry_price: float, direction: str, moneyness: str = "ATM") -> dict:
    """Pick nearest unexpired CE/PE contract (expiry >= signal_date) at ATM or 1-step ITM."""
    token = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()
    ikey = get_instrument_key(symbol)
    if not token or not ikey:
        return {}
    try:
        if ikey not in _OPT_CONTRACTS_CACHE:
            headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
            r = _get_session().get(
                "https://api.upstox.com/v2/option/contract",
                params={"instrument_key": ikey},
                headers=headers,
                timeout=8,
            )
            _OPT_CONTRACTS_CACHE[ikey] = r.json().get("data", []) if r.status_code == 200 else []
        contracts = _OPT_CONTRACTS_CACHE[ikey]
        opt_type = "CE" if direction.upper() == "LONG" else "PE"
        sig_str = pd.to_datetime(signal_date).strftime("%Y-%m-%d")
        expiries = sorted({c.get("expiry") for c in contracts if c.get("expiry") and c["expiry"] >= sig_str})
        if not expiries:
            return {}
        expiry = expiries[0]
        cands = [
            c for c in contracts
            if c.get("expiry") == expiry and c.get("instrument_type") == opt_type and c.get("strike_price") is not None
        ]
        if not cands:
            return {}
        if moneyness.upper() == "ITM":
            pool = [c for c in cands if (c["strike_price"] <= entry_price if opt_type == "CE" else c["strike_price"] >= entry_price)]
            chosen = (
                max(pool, key=lambda c: c["strike_price"]) if (pool and opt_type == "CE")
                else (min(pool, key=lambda c: c["strike_price"]) if pool else min(cands, key=lambda c: abs(c["strike_price"] - entry_price)))
            )
        else:
            chosen = min(cands, key=lambda c: abs(c["strike_price"] - entry_price))
        return {
            "instrument_key": chosen.get("instrument_key"),
            "trading_symbol": chosen.get("trading_symbol"),
            "strike": chosen.get("strike_price"),
            "expiry": expiry,
            "lot_size": int(chosen.get("lot_size") or 1),
        }
    except Exception:
        return {}


def _fetch_option_ohlc(instrument_key: str, interval: str = "1m", period: str = "10d") -> pd.DataFrame:
    token = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()
    if not token or not instrument_key:
        return pd.DataFrame()
    headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
    api_interval = "30minute" if interval == "30m" else "1minute"
    days = int(period.replace("d", "")) if period.endswith("d") and period[:-1].isdigit() else 10
    to_date = datetime.now().strftime("%Y-%m-%d")
    from_date = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
    frames = []
    session = _get_session()
    try:
        r_hist = session.get(
            f"https://api.upstox.com/v2/historical-candle/{instrument_key}/{api_interval}/{to_date}/{from_date}",
            headers=headers,
            timeout=10,
        )
        if r_hist.status_code == 200:
            c = r_hist.json().get("data", {}).get("candles", [])
            if c:
                frames.append(_candles_to_df(c))
        r_intra = session.get(
            f"https://api.upstox.com/v2/historical-candle/intraday/{instrument_key}/{api_interval}",
            headers=headers,
            timeout=10,
        )
        if r_intra.status_code == 200:
            c = r_intra.json().get("data", {}).get("candles", [])
            if c:
                frames.append(_candles_to_df(c))
        if not frames:
            return pd.DataFrame()
        df = pd.concat(frames)
        df = df[~df.index.duplicated(keep="last")].sort_index()
        rule = {"5m": "5min", "15m": "15min", "1h": "1h", "1d": "1D"}.get(interval)
        if rule:
            df = df.resample(rule).agg({"Open": "first", "High": "max", "Low": "min", "Close": "last", "Volume": "sum"}).dropna()
        return df
    except Exception:
        return pd.DataFrame()

_IST = pytz.timezone("Asia/Kolkata")
API_KEY = os.getenv("API_KEY", "").strip()

app = FastAPI(title="Options Signal API", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def _get_ist_now() -> datetime:
    return datetime.now(_IST)


def _is_market_hours() -> bool:
    now_ist = _get_ist_now()
    if now_ist.weekday() >= 5:
        return False
    open_t = now_ist.replace(hour=8, minute=45, second=0, microsecond=0)
    close_t = now_ist.replace(hour=15, minute=45, second=0, microsecond=0)
    return open_t <= now_ist <= close_t


def _to_ist_naive(values):
    dt = pd.to_datetime(values, errors="coerce")
    if isinstance(dt, pd.DatetimeIndex):
        return dt.tz_convert("Asia/Kolkata").tz_localize(None) if dt.tz is not None else dt
    if isinstance(dt, pd.Series):
        return dt.dt.tz_convert("Asia/Kolkata").dt.tz_localize(None) if dt.dt.tz is not None else dt
    if pd.notna(dt) and getattr(dt, "tzinfo", None) is not None:
        return dt.tz_convert("Asia/Kolkata").tz_localize(None)
    return dt


def require_api_key(x_api_key: Optional[str] = Header(default=None)):
    """Optional API key guard: enforced only when API_KEY env var is set."""
    if API_KEY and x_api_key != API_KEY:
        raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key header")


@app.on_event("startup")
def _startup():
    init_state_store()
    if os.getenv("DISABLE_BACKGROUND_SCANNER", "").lower() not in ("1", "true", "yes"):
        start_background_scanner()


@app.get("/health")
def health():
    now_ist = _get_ist_now()
    return {
        "status": "ok",
        "time_ist": now_ist.strftime("%Y-%m-%d %H:%M:%S"),
        "is_market_hours": _is_market_hours(),
        "is_market_session": is_market_session(now_ist),
        "upstox_configured": is_configured(),
    }


@app.get("/auth/upstox/login")
def upstox_login(redirect: bool = Query(default=False)):
    api_key = os.getenv("UPSTOX_API_KEY", "").strip()
    redirect_uri = os.getenv("UPSTOX_REDIRECT_URI", "http://localhost:8000/auth/upstox/callback").strip()
    if not api_key:
        raise HTTPException(status_code=503, detail="UPSTOX_API_KEY is not configured on server")
    url = get_login_url(api_key, redirect_uri)
    if redirect:
        return RedirectResponse(url=url)
    return {"login_url": url}


@app.get("/auth/upstox/callback")
def upstox_callback(code: str = Query(...)):
    api_key = os.getenv("UPSTOX_API_KEY", "").strip()
    api_secret = os.getenv("UPSTOX_API_SECRET", "").strip()
    redirect_uri = os.getenv("UPSTOX_REDIRECT_URI", "http://localhost:8000/auth/upstox/callback").strip()
    if not api_key or not api_secret:
        raise HTTPException(status_code=503, detail="UPSTOX_API_KEY / UPSTOX_API_SECRET not configured")
    token = exchange_code_for_token(code, api_key, api_secret, redirect_uri)
    if not token:
        raise HTTPException(status_code=400, detail="Failed to exchange code for Upstox access token")
    os.environ["UPSTOX_ACCESS_TOKEN"] = token
    return HTMLResponse(
        content="""<!DOCTYPE html><html><body style="background:#1E0F10;color:#F9DCDC;font-family:sans-serif;text-align:center;padding:48px 20px;">
        <h2>Upstox Connected</h2>
        <p>Token saved on server.</p>
        <a href="pulsedeck://auth?status=ok" style="display:inline-block;margin-top:20px;padding:14px 28px;border-radius:999px;background:#FFB2B7;color:#67001B;text-decoration:none;font-weight:600;">Open PulseDeck</a>
        </body></html>"""
    )


@app.get("/status", dependencies=[Depends(require_api_key)])
def scanner_status():
    return {**WORKER_STATUS, "upstox_configured": is_configured(), "is_market_session": is_market_session()}


@app.post("/settings/telegram", dependencies=[Depends(require_api_key)])
def set_telegram_enabled(enabled: bool = Query(...)):
    WORKER_STATUS["telegram_enabled"] = enabled
    return {"telegram_enabled": enabled}


class ScanRequest(BaseModel):
    tickers: Optional[list[str]] = None
    interval: str = "5m"
    period: str = "5d"
    min_vol_ratio: float = 1.5
    save_to_db: bool = True
    notify_telegram: bool = True
    source: str = "BACKGROUND SCANNER: SETUP DETECTED"


@app.post("/scan", dependencies=[Depends(require_api_key)])
def trigger_scan(req: ScanRequest = ScanRequest()):
    res = run_scan_cycle(
        tickers=req.tickers,
        interval=req.interval,
        period=req.period,
        min_vol_ratio=req.min_vol_ratio,
        save_to_db=req.save_to_db,
        notify_telegram=req.notify_telegram,
        respect_market_hours_for_tg=True,
        tg_header=req.source,
    )
    return json.loads(json.dumps(res, default=lambda o: o.item() if hasattr(o, "item") else str(o)))


@app.get("/recommendations", dependencies=[Depends(require_api_key)])
def list_recommendations(
    start_date: Optional[str] = Query(default=None, description="YYYY-MM-DD (inclusive)"),
    end_date: Optional[str] = Query(default=None, description="YYYY-MM-DD (inclusive)"),
    symbol: Optional[str] = Query(default=None, description="Substring match"),
    direction: Optional[str] = Query(default="ALL", description="ALL | LONG | SHORT"),
    min_ai_score: float = Query(default=0, ge=0, le=100),
    validity_days: int = Query(default=7, ge=1, le=90),
):
    rows = get_recommendations(
        start_date=start_date,
        end_date=end_date,
        symbol=symbol,
        direction=direction,
        min_ai_score=min_ai_score,
        validity_days=validity_days,
    )
    return {"count": len(rows), "recommendations": rows}


@app.get("/recommendations/export", dependencies=[Depends(require_api_key)])
def export_recommendations(
    start_date: Optional[str] = Query(default=None),
    end_date: Optional[str] = Query(default=None),
    symbol: Optional[str] = Query(default=None),
    direction: Optional[str] = Query(default="ALL"),
    min_ai_score: float = Query(default=0, ge=0, le=100),
    validity_days: int = Query(default=7, ge=1, le=90),
):
    rows = get_recommendations(
        start_date=start_date,
        end_date=end_date,
        symbol=symbol,
        direction=direction,
        min_ai_score=min_ai_score,
        validity_days=validity_days,
    )
    buf = io.StringIO()
    pd.DataFrame(rows).to_csv(buf, index=False)
    buf.seek(0)
    filename = f"options_recommendations_{_get_ist_now().strftime('%Y%m%d_%H%M%S')}.csv"
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.get("/recommendations/dates", dependencies=[Depends(require_api_key)])
def list_dates(validity_days: int = Query(default=7, ge=1, le=90)):
    return {"dates": get_available_dates(validity_days=validity_days)}


@app.get("/recommendations/stats", dependencies=[Depends(require_api_key)])
def stats(validity_days: int = Query(default=7, ge=1, le=90)):
    return get_db_stats(validity_days=validity_days)


@app.get("/recommendations/recent", dependencies=[Depends(require_api_key)])
def recent_recommendations(minutes: int = Query(default=60, ge=5, le=1440)):
    cutoff = _to_ist_naive(_get_ist_now() - timedelta(minutes=minutes))
    rows = get_recommendations(validity_days=2)
    recent = []
    for r in rows:
        ts = _to_ist_naive(r.get("timestamp_ist"))
        if pd.notna(ts) and ts >= cutoff:
            recent.append(r)
    recent.sort(key=lambda r: str(r.get("timestamp_ist", "")), reverse=True)
    return {"count": len(recent), "recommendations": recent}


@app.get("/recommendations/stream", dependencies=[Depends(require_api_key)])
async def stream_recommendations():
    """Server-Sent Events stream that pushes immediately when new signals are generated."""
    sub = subscribe_signals()
    _, queue = sub

    async def event_gen():
        try:
            yield ": connected\n\n"
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=25.0)
                    yield f"data: {json.dumps(event)}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            unsubscribe_signals(sub)

    return StreamingResponse(
        event_gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
    )


@app.post("/recommendations/sync", dependencies=[Depends(require_api_key)])
def sync_recommendations():
    count = sync_from_remote()
    return {"synced": count}


# ── Paper Trading & Option Suggestions ─────────────────────────────────────────
_PAPER_DB_PATH = os.getenv("PAPER_DB_PATH", "paper_trades.db")


def _paper_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(_PAPER_DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute(
        """CREATE TABLE IF NOT EXISTS paper_trades (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol TEXT NOT NULL,
            direction TEXT NOT NULL,
            option_symbol TEXT NOT NULL,
            instrument_key TEXT NOT NULL,
            strike REAL NOT NULL,
            expiry TEXT NOT NULL,
            moneyness TEXT NOT NULL,
            qty INTEGER NOT NULL DEFAULT 1,
            buy_price REAL NOT NULL,
            current_price REAL NOT NULL,
            exit_price REAL,
            status TEXT NOT NULL DEFAULT 'OPEN',
            opened_at TEXT NOT NULL,
            closed_at TEXT
        )"""
    )
    # Safe migrations for exit strategy columns
    existing = {r[1] for r in conn.execute("PRAGMA table_info(paper_trades)").fetchall()}
    migrations = [
        ("exit_mode", "TEXT NOT NULL DEFAULT 'PARTIAL_EMA9'"),
        ("morning_boost", "INTEGER NOT NULL DEFAULT 1"),
        ("target_price", "REAL NOT NULL DEFAULT 0.0"),
        ("stop_loss", "REAL NOT NULL DEFAULT 0.0"),
        ("remaining_qty", "REAL NOT NULL DEFAULT 1.0"),
        ("partial_booked", "INTEGER NOT NULL DEFAULT 0"),
        ("realized_pnl", "REAL NOT NULL DEFAULT 0.0"),
        ("ema9_stop", "REAL"),
        ("exit_reason", "TEXT"),
        ("boost_applied", "INTEGER NOT NULL DEFAULT 0"),
        ("pending_sell_price", "REAL"),
        ("spot_stop_loss", "REAL NOT NULL DEFAULT 0.0"),
    ]
    for col, col_def in migrations:
        if col not in existing:
            conn.execute(f"ALTER TABLE paper_trades ADD COLUMN {col} {col_def}")
    conn.execute(
        """CREATE TABLE IF NOT EXISTS paper_wallet (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            cash REAL NOT NULL DEFAULT 100000.0
        )"""
    )
    conn.execute("INSERT OR IGNORE INTO paper_wallet (id, cash) VALUES (1, 100000.0)")
    return conn


def _fetch_option_ema9(instrument_key: str) -> Optional[float]:
    try:
        df = _fetch_option_ohlc(instrument_key, interval="1m", period="3d")
        if df is not None and not df.empty and len(df) >= 9:
            return float(df["Close"].ewm(span=9, adjust=False).mean().iloc[-1])
    except Exception:
        pass
    return None


def _is_morning_boost(vol_ratio: float, signal_time_ist: str) -> bool:
    if vol_ratio < 2.8:
        return False
    try:
        ts = _to_ist_naive(signal_time_ist)
        if pd.notna(ts):
            return (ts.hour * 60 + ts.minute) < (11 * 60 + 30)
    except Exception:
        pass
    return False


def _fetch_option_ltp(instrument_key: str) -> Optional[float]:
    """Fetch live LTP for an Upstox option instrument_key, falling back to latest 1m close."""
    token = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()
    if not token or not instrument_key:
        return None
    headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
    try:
        r = _get_session().get(
            "https://api.upstox.com/v2/market-quote/ltp",
            params={"instrument_key": instrument_key},
            headers=headers,
            timeout=6,
        )
        if r.status_code == 200:
            data = r.json().get("data", {})
            for val in data.values():
                ltp = val.get("last_price")
                if ltp is not None:
                    return float(ltp)
    except Exception:
        pass
    try:
        df = _fetch_option_ohlc(instrument_key, interval="1m", period="3d")
        if not df.empty:
            return float(df["Close"].iloc[-1])
    except Exception:
        pass
    return None


@app.get("/options/suggest", dependencies=[Depends(require_api_key)])
def suggest_options(
    symbol: str = Query(...),
    entry: float = Query(...),
    direction: str = Query(...),
):
    today_str = _get_ist_now().strftime("%Y-%m-%d")
    suggestions = []
    for moneyness in ("ATM", "ITM"):
        c = _find_option_contract(symbol, today_str, entry, direction, moneyness)
        if c.get("instrument_key"):
            ltp = _fetch_option_ltp(c["instrument_key"])
            suggestions.append({
                "moneyness": moneyness,
                "option_symbol": c.get("trading_symbol", ""),
                "instrument_key": c["instrument_key"],
                "strike": float(c.get("strike") or 0.0),
                "expiry": str(c.get("expiry") or ""),
                "lot_size": int(c.get("lot_size") or 1),
                "ltp": round(ltp, 2) if ltp is not None else 0.0,
            })
    return {"symbol": symbol, "direction": direction.upper(), "options": suggestions}


def _fetch_option_depth_raw(instrument_key: str) -> dict:
    """Fetch Level 2 Market Depth (top 5 bid/ask) from Upstox full quote API."""
    token = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()
    if not token or not instrument_key:
        return {}
    headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
    try:
        r = _get_session().get(
            "https://api.upstox.com/v2/market-quote/quotes",
            params={"instrument_key": instrument_key},
            headers=headers,
            timeout=6,
        )
        if r.status_code != 200:
            return {}
        data = r.json().get("data", {})
        quote = next(iter(data.values()), {}) if isinstance(data, dict) else {}
        depth = quote.get("depth") or {}
        buy = [
            {
                "price": float(lv.get("price") or 0.0),
                "quantity": int(lv.get("quantity") or 0),
                "orders": int(lv.get("orders") or 0),
            }
            for lv in (depth.get("buy") or [])[:5]
        ]
        sell = [
            {
                "price": float(lv.get("price") or 0.0),
                "quantity": int(lv.get("quantity") or 0),
                "orders": int(lv.get("orders") or 0),
            }
            for lv in (depth.get("sell") or [])[:5]
        ]
        ltp = float(quote.get("last_price") or 0.0)
        best_bid = next((x["price"] for x in buy if x["price"] > 0), 0.0)
        best_ask = next((x["price"] for x in sell if x["price"] > 0), 0.0)
        return {
            "instrument_key": instrument_key,
            "ltp": round(ltp, 2),
            "best_bid": round(best_bid, 2),
            "best_ask": round(best_ask, 2),
            "buy": buy,
            "sell": sell,
        }
    except Exception:
        return {}


@app.get("/options/depth", dependencies=[Depends(require_api_key)])
def get_option_depth(instrument_key: str = Query(...)):
    """Fetch Level 2 Market Depth (top 5 bid/ask levels) from Upstox full quote API."""
    if not is_configured():
        raise HTTPException(status_code=503, detail="Upstox token not configured")
    res = _fetch_option_depth_raw(instrument_key)
    if not res:
        raise HTTPException(status_code=502, detail="Could not fetch option depth from Upstox")
    return res


class PaperTradeCreate(BaseModel):
    symbol: str
    direction: str
    option_symbol: str
    instrument_key: str
    strike: float
    expiry: str
    moneyness: str
    qty: int = 1
    buy_price: float = 0.0
    exit_mode: str = "PARTIAL_EMA9"
    morning_boost: bool = True
    vol_ratio: float = 0.0
    signal_time_ist: str = ""
    spot_stop_loss: float = 0.0


class PaperTradeClose(BaseModel):
    exit_price: float = 0.0


class PaperFundsAdd(BaseModel):
    amount: float


@app.get("/paper-funds", dependencies=[Depends(require_api_key)])
def get_paper_funds():
    with _paper_conn() as conn:
        cash = float(conn.execute("SELECT cash FROM paper_wallet WHERE id = 1").fetchone()[0])
    return {"available_cash": round(cash, 2)}


@app.post("/paper-funds/add", dependencies=[Depends(require_api_key)])
def add_paper_funds(req: PaperFundsAdd):
    if req.amount <= 0:
        raise HTTPException(status_code=400, detail="Amount must be positive")
    with _paper_conn() as conn:
        conn.execute("UPDATE paper_wallet SET cash = cash + ? WHERE id = 1", (req.amount,))
        conn.commit()
        cash = float(conn.execute("SELECT cash FROM paper_wallet WHERE id = 1").fetchone()[0])
    return {"available_cash": round(cash, 2)}


@app.post("/paper-trades", dependencies=[Depends(require_api_key)])
def create_paper_trade(req: PaperTradeCreate):
    depth = _fetch_option_depth_raw(req.instrument_key)
    avail_ask = float(depth.get("best_ask") or depth.get("ltp") or 0.0)
    limit_price = req.buy_price
    if limit_price <= 0:
        limit_price = avail_ask
    if limit_price <= 0:
        raise HTTPException(status_code=400, detail="Could not determine live option price")

    # Limit order check: if market best_ask is available at or below limit_price, fill immediately at best_ask
    if avail_ask > 0 and avail_ask > limit_price:
        status = "PENDING_BUY"
        fill_price = limit_price
        exit_reason = f"Waiting for Buy Limit ≤ ₹{limit_price:.2f} (Ask ₹{avail_ask:.2f})"
    else:
        status = "OPEN"
        fill_price = avail_ask if avail_ask > 0 else limit_price
        exit_reason = None

    now_str = _get_ist_now().strftime("%Y-%m-%d %H:%M:%S")
    boost = req.morning_boost and _is_morning_boost(req.vol_ratio, req.signal_time_ist or now_str)
    r_mult = 2.0 if boost else 1.5
    risk_unit = fill_price * 0.08
    stop_loss = round(fill_price - risk_unit, 2)
    target_price = round(fill_price + risk_unit * r_mult, 2)
    qty = max(1, req.qty)
    cost = round(fill_price * qty, 2)
    exit_mode = req.exit_mode.upper() if req.exit_mode.upper() in ("PARTIAL_EMA9", "FIXED_R") else "PARTIAL_EMA9"
    with _paper_conn() as conn:
        if status == "OPEN":
            cash = float(conn.execute("SELECT cash FROM paper_wallet WHERE id = 1").fetchone()[0])
            if cash < cost:
                raise HTTPException(status_code=400, detail=f"Insufficient paper funds (need ₹{cost:.2f}, have ₹{cash:.2f})")
            conn.execute("UPDATE paper_wallet SET cash = cash - ? WHERE id = 1", (cost,))
        cur = conn.execute(
            """INSERT INTO paper_trades
               (symbol, direction, option_symbol, instrument_key, strike, expiry, moneyness, qty,
                buy_price, current_price, status, opened_at, exit_mode, morning_boost, target_price,
                stop_loss, remaining_qty, partial_booked, realized_pnl, boost_applied, exit_reason,
                spot_stop_loss)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0.0, ?, ?, ?)""",
            (
                req.symbol,
                req.direction.upper(),
                req.option_symbol,
                req.instrument_key,
                req.strike,
                req.expiry,
                req.moneyness.upper(),
                qty,
                fill_price,
                avail_ask if avail_ask > 0 else fill_price,
                status,
                now_str,
                exit_mode,
                1 if req.morning_boost else 0,
                target_price,
                stop_loss,
                float(qty),
                1 if boost else 0,
                exit_reason,
                round(float(req.spot_stop_loss or 0.0), 2),
            ),
        )
        conn.commit()
        row = dict(conn.execute("SELECT * FROM paper_trades WHERE id = ?", (cur.lastrowid,)).fetchone())
    row["pnl"] = 0.0
    row["pnl_pct"] = 0.0
    return row


@app.get("/paper-trades", dependencies=[Depends(require_api_key)])
def list_paper_trades():
    with _paper_conn() as conn:
        rows = [dict(r) for r in conn.execute("SELECT * FROM paper_trades ORDER BY id DESC").fetchall()]
        cash = float(conn.execute("SELECT cash FROM paper_wallet WHERE id = 1").fetchone()[0])

    now_ist = _get_ist_now()
    is_eod = now_ist.weekday() < 5 and (now_ist.hour * 60 + now_ist.minute) >= (15 * 60 + 25)
    realized_total = 0.0
    unrealized_total = 0.0
    open_count = 0
    for row in rows:
        qty = float(row.get("qty") or 1)
        rem_qty = float(row.get("remaining_qty") if row.get("remaining_qty") is not None else qty)
        buy = float(row.get("buy_price") or 0.0)
        partial_booked = int(row.get("partial_booked") or 0)
        realized_so_far = float(row.get("realized_pnl") or 0.0)
        target_p = float(row.get("target_price") or 0.0)
        sl_p = float(row.get("stop_loss") or 0.0)
        exit_mode = str(row.get("exit_mode") or "PARTIAL_EMA9").upper()

        if row["status"] == "PENDING_BUY":
            depth = _fetch_option_depth_raw(row["instrument_key"])
            avail_ask = float(depth.get("best_ask") or depth.get("ltp") or 0.0)
            limit_p = float(row.get("buy_price") or 0.0)
            if avail_ask > 0:
                row["current_price"] = round(avail_ask, 2)
                if avail_ask <= limit_p:
                    cost = round(avail_ask * qty, 2)
                    if cash >= cost:
                        boost = int(row.get("boost_applied") or 0) == 1
                        r_mult = 2.0 if boost else 1.5
                        risk_unit = avail_ask * 0.08
                        sl_new = round(avail_ask - risk_unit, 2)
                        tgt_new = round(avail_ask + risk_unit * r_mult, 2)
                        with _paper_conn() as conn:
                            conn.execute("UPDATE paper_wallet SET cash = cash - ? WHERE id = 1", (cost,))
                            conn.execute(
                                """UPDATE paper_trades
                                   SET status='OPEN', buy_price=?, current_price=?, stop_loss=?, target_price=?,
                                       exit_reason=?
                                   WHERE id=?""",
                                (avail_ask, avail_ask, sl_new, tgt_new, "Limit Buy Filled", row["id"]),
                            )
                            conn.commit()
                        cash -= cost
                        row["status"] = "OPEN"
                        row["buy_price"] = avail_ask
                        row["stop_loss"] = sl_new
                        row["target_price"] = tgt_new
                        row["exit_reason"] = "Limit Buy Filled"
                        open_count += 1
                    else:
                        row["exit_reason"] = f"Insufficient funds for fill @ ₹{avail_ask:.2f}"
                else:
                    row["exit_reason"] = f"Waiting for Buy Limit ≤ ₹{limit_p:.2f} (Ask ₹{avail_ask:.2f})"
            row["pnl"] = 0.0
            row["pnl_pct"] = 0.0
            continue

        if row["status"] == "PENDING_SELL":
            depth = _fetch_option_depth_raw(row["instrument_key"])
            avail_bid = float(depth.get("best_bid") or depth.get("ltp") or 0.0)
            limit_sell = float(row.get("pending_sell_price") or row.get("current_price") or buy)
            if avail_bid > 0:
                row["current_price"] = round(avail_bid, 2)
                if avail_bid >= limit_sell:
                    realized_so_far += (avail_bid - buy) * rem_qty
                    proceeds = round(avail_bid * rem_qty, 2)
                    now_str = now_ist.strftime("%Y-%m-%d %H:%M:%S")
                    with _paper_conn() as conn:
                        conn.execute("UPDATE paper_wallet SET cash = cash + ? WHERE id = 1", (proceeds,))
                        conn.execute(
                            """UPDATE paper_trades
                               SET status='CLOSED', exit_price=?, current_price=?, closed_at=?,
                                   remaining_qty=0.0, realized_pnl=?, exit_reason='Limit Sell Filled'
                               WHERE id=?""",
                            (avail_bid, avail_bid, now_str, round(realized_so_far, 2), row["id"]),
                        )
                        conn.commit()
                    cash += proceeds
                    row["status"] = "CLOSED"
                    row["exit_price"] = avail_bid
                    row["realized_pnl"] = round(realized_so_far, 2)
                    row["exit_reason"] = "Limit Sell Filled"
                    pnl = round(realized_so_far, 2)
                    row["pnl"] = pnl
                    row["pnl_pct"] = round((pnl / (buy * qty) * 100), 2) if buy * qty > 0 else 0.0
                    realized_total += pnl
                    continue
                else:
                    row["exit_reason"] = f"Waiting for Sell Limit ≥ ₹{limit_sell:.2f} (Bid ₹{avail_bid:.2f})"
            open_count += 1
            curr = float(row.get("current_price") or buy)
            unreal = (curr - buy) * rem_qty
            pnl = round(realized_so_far + unreal, 2)
            row["pnl"] = pnl
            row["pnl_pct"] = round((pnl / (buy * qty) * 100), 2) if buy * qty > 0 else 0.0
            unrealized_total += unreal
            realized_total += realized_so_far
            continue

        if row["status"] == "OPEN":
            ltp = _fetch_option_ltp(row["instrument_key"])
            curr = round(ltp, 2) if ltp is not None else float(row.get("current_price") or buy)
            closed_now = False
            exit_reason = row.get("exit_reason")
            ema9_stop = row.get("ema9_stop")

            if ltp is not None:
                spot_sl = float(row.get("spot_stop_loss") or 0.0)
                spot_sl_hit = False
                if spot_sl > 0:
                    spot_ikey = get_instrument_key(row["symbol"])
                    spot_ltp = _fetch_option_ltp(spot_ikey) if spot_ikey else None
                    if spot_ltp is not None:
                        if str(row.get("direction", "")).upper() == "LONG":
                            spot_sl_hit = spot_ltp <= spot_sl
                        else:
                            spot_sl_hit = spot_ltp >= spot_sl
                else:
                    spot_sl_hit = bool(sl_p > 0 and curr <= sl_p)

                sl_label = "Spot SL Hit" if spot_sl > 0 else "SL Hit"

                if exit_mode == "PARTIAL_EMA9":
                    if not partial_booked:
                        if target_p > 0 and curr >= target_p:
                            book_qty = rem_qty * 0.5
                            realized_so_far += (curr - buy) * book_qty
                            rem_qty = rem_qty - book_qty
                            partial_booked = 1
                            sl_p = buy  # Move stop to breakeven
                            ema9 = _fetch_option_ema9(row["instrument_key"])
                            ema9_stop = round(max(buy, ema9), 2) if ema9 is not None else buy
                            exit_reason = "50% Target Booked · Trailing 9-EMA"
                        elif spot_sl_hit:
                            realized_so_far += (curr - buy) * rem_qty
                            rem_qty = 0.0
                            closed_now = True
                            exit_reason = sl_label
                    else:
                        ema9 = _fetch_option_ema9(row["instrument_key"])
                        if ema9 is not None:
                            ema9_stop = round(max(buy, ema9), 2)
                        trail_stop = float(ema9_stop if ema9_stop is not None else buy)
                        if curr <= trail_stop or is_eod:
                            realized_so_far += (curr - buy) * rem_qty
                            rem_qty = 0.0
                            closed_now = True
                            exit_reason = "9-EMA Trail Exit" if curr <= trail_stop else "EOD Exit"
                else:  # FIXED_R
                    if target_p > 0 and curr >= target_p:
                        realized_so_far += (curr - buy) * rem_qty
                        rem_qty = 0.0
                        closed_now = True
                        exit_reason = "Target Hit"
                    elif spot_sl_hit:
                        realized_so_far += (curr - buy) * rem_qty
                        rem_qty = 0.0
                        closed_now = True
                        exit_reason = sl_label

                with _paper_conn() as conn:
                    if closed_now:
                        now_str = now_ist.strftime("%Y-%m-%d %H:%M:%S")
                        proceeds = round(curr * float(row.get("remaining_qty") if row.get("remaining_qty") is not None else qty), 2)
                        conn.execute("UPDATE paper_wallet SET cash = cash + ? WHERE id = 1", (proceeds,))
                        cash += proceeds
                        conn.execute(
                            """UPDATE paper_trades
                               SET status='CLOSED', current_price=?, exit_price=?, closed_at=?,
                                   remaining_qty=0.0, partial_booked=?, realized_pnl=?, stop_loss=?,
                                   ema9_stop=?, exit_reason=?
                               WHERE id=?""",
                            (curr, curr, now_str, partial_booked, round(realized_so_far, 2), sl_p, ema9_stop, exit_reason, row["id"]),
                        )
                    else:
                        if partial_booked and not int(row.get("partial_booked") or 0):
                            prev_rem = float(row.get("remaining_qty") if row.get("remaining_qty") is not None else qty)
                            booked_qty = prev_rem - rem_qty
                            proceeds = round(curr * booked_qty, 2)
                            conn.execute("UPDATE paper_wallet SET cash = cash + ? WHERE id = 1", (proceeds,))
                            cash += proceeds
                        conn.execute(
                            """UPDATE paper_trades
                               SET current_price=?, remaining_qty=?, partial_booked=?, realized_pnl=?,
                                   stop_loss=?, ema9_stop=?, exit_reason=?
                               WHERE id=?""",
                            (curr, rem_qty, partial_booked, round(realized_so_far, 2), sl_p, ema9_stop, exit_reason, row["id"]),
                        )
                    conn.commit()

            row["current_price"] = curr
            row["remaining_qty"] = rem_qty
            row["partial_booked"] = partial_booked
            row["realized_pnl"] = round(realized_so_far, 2)
            row["stop_loss"] = sl_p
            row["ema9_stop"] = ema9_stop
            row["exit_reason"] = exit_reason

            if closed_now:
                row["status"] = "CLOSED"
                row["exit_price"] = curr
                pnl = round(realized_so_far, 2)
                realized_total += pnl
            else:
                open_count += 1
                unreal = (curr - buy) * rem_qty
                pnl = round(realized_so_far + unreal, 2)
                unrealized_total += unreal
                realized_total += realized_so_far

            row["pnl"] = pnl
            row["pnl_pct"] = round((pnl / (buy * qty) * 100), 2) if buy * qty > 0 else 0.0
        else:
            exit_p = float(row.get("exit_price") or row.get("current_price") or buy)
            pnl = round(realized_so_far if realized_so_far != 0 else (exit_p - buy) * qty, 2)
            row["pnl"] = pnl
            row["pnl_pct"] = round((pnl / (buy * qty) * 100), 2) if buy * qty > 0 else 0.0
            realized_total += pnl

    return {
        "summary": {
            "open_count": open_count,
            "realized_pnl": round(realized_total, 2),
            "unrealized_pnl": round(unrealized_total, 2),
            "total_pnl": round(realized_total + unrealized_total, 2),
            "available_cash": round(cash, 2),
        },
        "trades": rows,
    }


@app.post("/paper-trades/{trade_id}/close", dependencies=[Depends(require_api_key)])
def close_paper_trade(trade_id: int, req: PaperTradeClose = PaperTradeClose()):
    with _paper_conn() as conn:
        row = conn.execute("SELECT * FROM paper_trades WHERE id = ?", (trade_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Paper trade not found")
        row = dict(row)
        if row["status"] == "CLOSED":
            return row
        if row["status"] == "PENDING_BUY":
            now_str = _get_ist_now().strftime("%Y-%m-%d %H:%M:%S")
            conn.execute(
                "UPDATE paper_trades SET status='CLOSED', closed_at=?, exit_reason='Buy Limit Cancelled' WHERE id=?",
                (now_str, trade_id),
            )
            conn.commit()
            updated = dict(conn.execute("SELECT * FROM paper_trades WHERE id = ?", (trade_id,)).fetchone())
            updated["pnl"] = 0.0
            updated["pnl_pct"] = 0.0
            return updated

        depth = _fetch_option_depth_raw(row["instrument_key"])
        avail_bid = float(depth.get("best_bid") or depth.get("ltp") or row.get("current_price") or row["buy_price"])
        limit_sell = req.exit_price
        if limit_sell <= 0:
            limit_sell = avail_bid

        # Limit sell check: if available best_bid is below limit_sell, keep pending
        if avail_bid > 0 and avail_bid < limit_sell:
            reason = f"Waiting for Sell Limit ≥ ₹{limit_sell:.2f} (Bid ₹{avail_bid:.2f})"
            conn.execute(
                "UPDATE paper_trades SET status='PENDING_SELL', pending_sell_price=?, current_price=?, exit_reason=? WHERE id=?",
                (limit_sell, avail_bid, reason, trade_id),
            )
            conn.commit()
            updated = dict(conn.execute("SELECT * FROM paper_trades WHERE id = ?", (trade_id,)).fetchone())
            buy = float(updated["buy_price"])
            qty = float(updated["qty"])
            rem = float(updated.get("remaining_qty") if updated.get("remaining_qty") is not None else qty)
            realized_so_far = float(updated.get("realized_pnl") or 0.0)
            updated["pnl"] = round(realized_so_far + (avail_bid - buy) * rem, 2)
            updated["pnl_pct"] = round((updated["pnl"] / (buy * qty) * 100), 2) if buy * qty > 0 else 0.0
            return updated

        exit_p = avail_bid if avail_bid > 0 else limit_sell
        now_str = _get_ist_now().strftime("%Y-%m-%d %H:%M:%S")
        rem_qty = float(row.get("remaining_qty") if row.get("remaining_qty") is not None else row["qty"])
        buy = float(row["buy_price"])
        qty = float(row["qty"])
        realized_so_far = float(row.get("realized_pnl") or 0.0) + (exit_p - buy) * rem_qty
        proceeds = round(exit_p * rem_qty, 2)
        conn.execute("UPDATE paper_wallet SET cash = cash + ? WHERE id = 1", (proceeds,))
        conn.execute(
            """UPDATE paper_trades
               SET status='CLOSED', exit_price=?, current_price=?, closed_at=?,
                   remaining_qty=0.0, realized_pnl=?, pending_sell_price=NULL, exit_reason='Sold'
               WHERE id=?""",
            (exit_p, exit_p, now_str, round(realized_so_far, 2), trade_id),
        )
        conn.commit()
        updated = dict(conn.execute("SELECT * FROM paper_trades WHERE id = ?", (trade_id,)).fetchone())
    updated["pnl"] = round(realized_so_far, 2)
    updated["pnl_pct"] = round((updated["pnl"] / (buy * qty) * 100), 2) if buy * qty > 0 else 0.0
    return updated


class BacktestSignal(BaseModel):
    timestamp: str
    symbol: str
    direction: str
    entry: float
    sl: float
    target: float = 0.0
    vol_ratio: Optional[float] = None
    ai_score: Optional[float] = None


class BacktestRequest(BaseModel):
    signals: list[BacktestSignal]
    interval: str = "5m"
    lookahead_days: int = 1
    check_next_day_10am: bool = True
    run_options: bool = False
    opt_moneyness: str = "ATM"
    fetch_oi: bool = False
    require_short_oi: bool = False


@app.post("/backtest", dependencies=[Depends(require_api_key)])
def run_backtest(req: BacktestRequest):
    if not req.signals:
        raise HTTPException(status_code=400, detail="signals list cannot be empty")
    if not is_configured():
        raise HTTPException(status_code=503, detail="Upstox token not configured on server")

    df = pd.DataFrame([s.model_dump() for s in req.signals])
    df["timestamp"] = _to_ist_naive(df["timestamp"])
    missing_target = df["target"].isna() | (df["target"] <= 0)
    if missing_target.any():
        risk = (df["entry"] - df["sl"]).abs()
        sign = (df["direction"].str.upper() == "LONG").map({True: 1, False: -1})
        df.loc[missing_target, "target"] = df.loc[missing_target, "entry"] + (
            risk[missing_target] * 1.5 * sign[missing_target]
        )

    days_span = max(10, (datetime.now() - df["timestamp"].min()).days + req.lookahead_days + 2)
    results = []
    for _, row in df.iterrows():
        ts = row["timestamp"]
        ohlc = fetch_intraday_upstox(row["symbol"], interval=req.interval, period=f"{days_span}d")
        outcome, exit_price, pnl_pct, r_mult = "NO_DATA", None, 0.0, 0.0
        sl_ts, end_ts = None, ts + timedelta(days=req.lookahead_days)
        if ohlc is not None and not ohlc.empty:
            ohlc.index = _to_ist_naive(ohlc.index)
            if req.check_next_day_10am and ts.hour >= 14 and (ts.hour > 14 or ts.minute >= 30):
                end_ts = (ts + timedelta(days=1)).replace(hour=10, minute=0, second=0)
            bars = ohlc[(ohlc.index >= ts) & (ohlc.index <= end_ts)]
            if bars.empty:
                bars = ohlc[ohlc.index >= ts]
            entry, sl, target = float(row["entry"]), float(row["sl"]), float(row["target"])
            risk = abs(entry - sl) or (entry * 0.005)
            if not bars.empty:
                is_long = str(row["direction"]).upper() == "LONG"
                sign = 1 if is_long else -1
                outcome = "OPEN"
                for bar_ts, bar in bars.iterrows():
                    hi, lo = float(bar["High"]), float(bar["Low"])
                    if is_long:
                        if lo <= sl:
                            outcome, exit_price, sl_ts = "LOSS", sl, bar_ts
                            break
                        if hi >= target:
                            outcome = "WIN"
                            break
                    else:
                        if hi >= sl:
                            outcome, exit_price, sl_ts = "LOSS", sl, bar_ts
                            break
                        if lo <= target:
                            outcome = "WIN"
                            break
                if outcome != "LOSS":
                    exit_price = float(bars["High"].max()) if is_long else float(bars["Low"].min())
                    if outcome == "OPEN":
                        outcome = "WIN" if sign * (exit_price - entry) > 0 else "LOSS"
                pnl_pct = round(sign * (exit_price - entry) / entry * 100, 2)
                r_mult = round(sign * (exit_price - entry) / risk, 2)

        rec = {
            "timestamp": str(ts),
            "symbol": row["symbol"],
            "direction": row["direction"],
            "entry": float(row["entry"]),
            "sl": float(row["sl"]),
            "target": float(row["target"]),
            "outcome": outcome,
            "exit_price": exit_price,
            "pnl_pct": pnl_pct,
            "r_mult": r_mult,
        }
        if req.run_options:
            opt_sym = opt_strike = opt_expiry = opt_entry = opt_target = opt_exit = opt_pnl_pct = opt_target_hit = opt_entry_time = opt_duration = None
            if outcome != "NO_DATA":
                c = _find_option_contract(row["symbol"], ts, float(row["entry"]), str(row["direction"]), req.opt_moneyness)
                if c.get("instrument_key"):
                    opt_sym, opt_strike, opt_expiry = c["trading_symbol"], c["strike"], c["expiry"]
                    opt_df = _fetch_option_ohlc(c["instrument_key"], interval="1m", period=f"{days_span}d")
                    if not opt_df.empty:
                        opt_df.index = _to_ist_naive(opt_df.index)
                        ob = opt_df[(opt_df.index > ts) & (opt_df.index <= end_ts)]
                        if not ob.empty:
                            opt_entry_time = ob.index[0].strftime("%Y-%m-%d %H:%M")
                            opt_entry = float(ob.iloc[0]["Open"]) or float(ob.iloc[0]["Close"])
                            if opt_entry > 0:
                                opt_target = round(opt_entry * 1.08, 2)
                                after_entry = ob.iloc[1:] if len(ob) > 1 else ob
                                opt_max_high = float(after_entry["High"].max())
                                opt_target_hit = opt_max_high >= opt_target
                                if opt_target_hit:
                                    hit_bars = after_entry[after_entry["High"] >= opt_target]
                                    opt_exit_ts = hit_bars.index[0] if not hit_bars.empty else after_entry.index[-1]
                                    opt_exit = float(after_entry.loc[opt_exit_ts, "High"])
                                elif outcome == "LOSS" and sl_ts is not None:
                                    at_sl = after_entry[after_entry.index >= sl_ts]
                                    opt_exit = float(at_sl.iloc[0]["Close"]) if not at_sl.empty else float(after_entry.iloc[-1]["Close"])
                                    opt_exit_ts = at_sl.index[0] if not at_sl.empty else after_entry.index[-1]
                                else:
                                    opt_exit = opt_max_high
                                    opt_exit_ts = after_entry.index[-1]
                                opt_pnl_pct = round((opt_exit - opt_entry) / opt_entry * 100, 2)
                                mins = max(0, int((opt_exit_ts - ob.index[0]).total_seconds() // 60))
                                d_cnt, rem = divmod(mins, 1440)
                                h_cnt, m_cnt = divmod(rem, 60)
                                parts = []
                                if d_cnt:
                                    parts.append(f"{d_cnt}d")
                                if h_cnt:
                                    parts.append(f"{h_cnt}h")
                                parts.append(f"{m_cnt}m")
                                opt_duration = " ".join(parts)
            rec.update({
                "opt_symbol": opt_sym,
                "opt_strike": opt_strike,
                "opt_expiry": opt_expiry,
                "opt_entry": opt_entry,
                "opt_target": opt_target,
                "opt_exit": opt_exit,
                "opt_pnl_pct": opt_pnl_pct,
                "opt_target_hit": opt_target_hit,
                "opt_entry_time": opt_entry_time,
                "opt_duration": opt_duration,
            })
        results.append(rec)

    if req.fetch_oi or req.require_short_oi:
        oi_map = {sym: _fetch_upstox_oi(sym) for sym in {r["symbol"] for r in results}}
        for r in results:
            oi = oi_map.get(r["symbol"], {})
            r["pcr"] = oi.get("pcr")
            r["max_ce_oi"] = oi.get("max_ce_strike")
            r["max_pe_oi"] = oi.get("max_pe_strike")
        if req.require_short_oi:
            results = [
                r for r in results
                if str(r["direction"]).upper() != "SHORT" or (r.get("pcr") is not None and r["pcr"] <= 1.0)
            ]

    valid = [r for r in results if r["outcome"] in ("WIN", "LOSS", "OPEN")]
    wins = sum(1 for r in valid if r["outcome"] == "WIN")
    losses = sum(1 for r in valid if r["outcome"] == "LOSS")
    summary = {
        "total_signals": len(results),
        "trades_evaluated": len(valid),
        "wins": wins,
        "losses": losses,
        "win_rate": round(wins / (wins + losses) * 100, 1) if (wins + losses) else 0.0,
        "total_r": round(sum(r["r_mult"] for r in valid), 2),
        "avg_pnl_pct": round(sum(r["pnl_pct"] for r in valid) / len(valid), 2) if valid else 0.0,
    }
    if req.run_options:
        opt_valid = [r for r in results if r.get("opt_pnl_pct") is not None]
        summary["options_evaluated"] = len(opt_valid)
        summary["avg_opt_pnl_pct"] = round(sum(r["opt_pnl_pct"] for r in opt_valid) / len(opt_valid), 2) if opt_valid else 0.0
        summary["opt_wins"] = sum(1 for r in opt_valid if r["opt_pnl_pct"] >= 8)
        summary["opt_losses"] = sum(1 for r in opt_valid if r["opt_pnl_pct"] < 8)
    return {"summary": summary, "results": results}


@app.post("/backtest/upload", dependencies=[Depends(require_api_key)])
async def upload_backtest(
    file: UploadFile = File(...),
    interval: str = Form(default="5m"),
    lookahead_days: int = Form(default=1),
    check_next_day_10am: bool = Form(default=True),
    run_options: bool = Form(default=False),
    opt_moneyness: str = Form(default="ATM"),
    fetch_oi: bool = Form(default=False),
    require_short_oi: bool = Form(default=False),
):
    raw = await file.read()
    name = (file.filename or "").lower()
    if name.endswith(".json"):
        data = json.loads(raw.decode("utf-8"))
        items = data.get("messages", data) if isinstance(data, dict) else data
        df = pd.DataFrame(items)
    elif name.endswith(".csv"):
        df = pd.read_csv(io.BytesIO(raw))
    else:
        raise HTTPException(status_code=400, detail="Only .csv and .json files are supported")

    if "symbol" not in df.columns or "direction" not in df.columns:
        raise HTTPException(status_code=400, detail="File must contain 'symbol' and 'direction' columns")

    ts_col = next((c for c in ("timestamp", "timestamp_ist", "date", "created_at") if c in df.columns), None)
    entry_col = next((c for c in ("entry", "current_price") if c in df.columns), None)
    sl_col = next((c for c in ("sl", "stop_loss") if c in df.columns), None)
    vol_col = next((c for c in ("vol_ratio", "volume_ratio") if c in df.columns), None)

    signals = []
    for _, r in df.iterrows():
        entry = pd.to_numeric(r.get(entry_col), errors="coerce") if entry_col else 0.0
        sl = pd.to_numeric(r.get(sl_col), errors="coerce") if sl_col else 0.0
        if pd.isna(entry) or pd.isna(sl):
            continue
        tgt = pd.to_numeric(r.get("target"), errors="coerce") if "target" in df.columns else 0.0
        vr = pd.to_numeric(r.get(vol_col), errors="coerce") if vol_col else None
        ai = pd.to_numeric(r.get("ai_score"), errors="coerce") if "ai_score" in df.columns else None
        signals.append(BacktestSignal(
            timestamp=str(r.get(ts_col, "")) if ts_col else "",
            symbol=str(r["symbol"]),
            direction=str(r["direction"]),
            entry=float(entry),
            sl=float(sl),
            target=0.0 if pd.isna(tgt) else float(tgt),
            vol_ratio=None if pd.isna(vr) else float(vr),
            ai_score=None if pd.isna(ai) else float(ai),
        ))

    return run_backtest(BacktestRequest(
        signals=signals,
        interval=interval,
        lookahead_days=lookahead_days,
        check_next_day_10am=check_next_day_10am,
        run_options=run_options,
        opt_moneyness=opt_moneyness,
        fetch_oi=fetch_oi,
        require_short_oi=require_short_oi,
    ))
