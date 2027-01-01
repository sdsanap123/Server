"""Background market scanner, cooldown filter, and Telegram alerts for the FastAPI server."""

import asyncio
import logging
import os
import threading
import time
from datetime import datetime

import pytz
import requests

from utils.data_fetcher import analyze_orb_vwap_index, analyze_ticker, fetch_batch_intraday_data
from utils.database import get_ist_now, save_recommendations_batch
from utils.gating import gate_signals
from utils.state_store import advance_state, log_cycle_funnel, log_event
from utils.tickers import ALL_CATEGORIES

logger = logging.getLogger("options_server.scanner")
_IST = pytz.timezone("Asia/Kolkata")

COOLDOWN_SECONDS = 3600
_SIGNAL_COOLDOWN: dict[tuple[str, str], float] = {}
_COOLDOWN_LOCK = threading.Lock()

_SSE_SUBSCRIBERS: list[tuple[asyncio.AbstractEventLoop, asyncio.Queue]] = []
_SSE_LOCK = threading.Lock()


def subscribe_signals() -> tuple[asyncio.AbstractEventLoop, asyncio.Queue]:
    """Register an asyncio queue to receive real-time notifications of new signals."""
    loop = asyncio.get_running_loop()
    q: asyncio.Queue = asyncio.Queue(maxsize=32)
    with _SSE_LOCK:
        _SSE_SUBSCRIBERS.append((loop, q))
    return loop, q


def unsubscribe_signals(entry: tuple[asyncio.AbstractEventLoop, asyncio.Queue]) -> None:
    with _SSE_LOCK:
        try:
            _SSE_SUBSCRIBERS.remove(entry)
        except ValueError:
            pass


def publish_new_signals(count: int) -> None:
    """Wake all connected SSE clients immediately when new signals are generated."""
    payload = {"type": "new_signals", "count": count}
    with _SSE_LOCK:
        subs = list(_SSE_SUBSCRIBERS)
    for loop, q in subs:
        try:
            loop.call_soon_threadsafe(lambda qq=q: qq.put_nowait(payload) if not qq.full() else None)
        except RuntimeError:
            pass

WORKER_STATUS = {
    "is_running": False,
    "last_scan_time": None,
    "last_found_count": 0,
    "last_error": None,
    "telegram_enabled": os.getenv("TELEGRAM_ENABLED", "true").lower() not in ("0", "false", "no"),
}


def is_market_session(now_ist: datetime | None = None) -> bool:
    """True during active NSE hours: Mon-Fri, 09:15-15:30 IST."""
    now_ist = now_ist or get_ist_now()
    if now_ist.weekday() >= 5:
        return False
    open_t = now_ist.replace(hour=9, minute=15, second=0, microsecond=0)
    close_t = now_ist.replace(hour=15, minute=30, second=0, microsecond=0)
    return open_t <= now_ist <= close_t


def send_telegram_notification(
    bot_token: str, chat_id: str, message: str, html_mode: bool = True
) -> tuple[bool, str]:
    if not WORKER_STATUS.get("telegram_enabled", True):
        return False, "Telegram alerts disabled"
    token = (bot_token or "").strip()
    cid = (chat_id or "").strip()
    if not token or not cid:
        return False, "Missing Telegram bot token or chat ID"
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {"chat_id": cid, "text": message, "disable_web_page_preview": True}
    if html_mode:
        payload["parse_mode"] = "HTML"
    try:
        r = requests.post(url, json=payload, timeout=8)
        if r.status_code == 200:
            return True, "Sent"
        return False, f"HTTP {r.status_code}: {r.text[:200]}"
    except requests.Timeout:
        return False, "Network timeout reaching Telegram API"
    except Exception as e:
        return False, str(e)


def filter_cooldown_signals(signals: list[dict], cooldown_seconds: int = COOLDOWN_SECONDS) -> list[dict]:
    """Return only signals whose (symbol, direction) has not triggered within cooldown_seconds."""
    now = time.time()
    fresh = []
    with _COOLDOWN_LOCK:
        for sig in signals:
            key = (sig["symbol"], sig["direction"])
            last_ts = _SIGNAL_COOLDOWN.get(key)
            if last_ts is None or (now - last_ts) >= cooldown_seconds:
                _SIGNAL_COOLDOWN[key] = now
                fresh.append(sig)
    return fresh


def _get_market_direction() -> tuple[str, float]:
    try:
        data, err = fetch_batch_intraday_data(["^NSEI"], interval="5m", period="5d")
        df = data.get("^NSEI") if not err and data else None
        if df is not None and len(df) >= 12:
            c_now = float(df["Close"].iloc[-1])
            c_prev = float(df["Close"].iloc[-12])
            pct = (c_now - c_prev) / c_prev * 100 if c_prev else 0.0
            if pct >= 0.25:
                return "UP", pct
            if pct <= -0.25:
                return "DOWN", pct
            return "FLAT", pct
    except Exception:
        pass
    return "FLAT", 0.0


def _format_telegram_signals(signals: list[dict], header: str = "INTRADAY BREAKOUT SETUP DETECTED") -> str:
    lines = [f"⚡ <b>{header} ({len(signals)})</b>\n"]
    for sig in signals[:10]:
        sym = sig["symbol"].replace(".NS", "")
        d = sig["direction"]
        p = sig["current_price"]
        sl = sig["stop_loss"]
        t = sig.get("target_custom") or sig.get("target_2_0", p)
        vr = sig.get("volume_ratio", 0.0)
        rvol_str = f"🔥 <b>{vr:.2f}x</b>" if vr >= 2.0 else f"{vr:.2f}x"
        ai_str = f" | AI: {sig['ai_score']['score']}/100" if isinstance(sig.get("ai_score"), dict) else ""
        emoji = "🟢" if d == "LONG" else "🔴"
        ct_tag = " ⚡ <b>COUNTER-TREND</b>" if sig.get("strong_counter_trend") else ""
        lines.append(
            f"{emoji} <b>{sym}</b> ({d}){ct_tag}\n"
            f"• Price: ₹{p:.2f} | SL: ₹{sl:.2f} | Target: ₹{t:.2f}\n"
            f"• Vol Ratio: {rvol_str}{ai_str}\n"
        )
    return "\n".join(lines) + f"⏱️ <b>Time:</b> {get_ist_now().strftime('%H:%M:%S IST')}"


def run_scan_cycle(
    tickers: list[str] | None = None,
    interval: str = "5m",
    period: str = "5d",
    st_period: int = 10,
    st_multiplier: float = 1.2,
    min_vol_ratio: float = 1.5,
    save_to_db: bool = True,
    notify_telegram: bool = True,
    respect_market_hours_for_tg: bool = True,
    tg_header: str = "BACKGROUND SCANNER: SETUP DETECTED",
) -> dict:
    """Run one scan cycle across tickers, gate signals, optionally save and alert."""
    scan_tickers = tickers or ALL_CATEGORIES["Nifty 50"]
    batch_data, err_msg = fetch_batch_intraday_data(scan_tickers, interval=interval, period=period)
    scanned = len(batch_data) if batch_data else 0
    if err_msg or scanned == 0:
        WORKER_STATUS["last_error"] = err_msg or "No data returned (scanned=0)"
        log_cycle_funnel(scanned=scanned, errors=1)
        tg_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
        tg_chat = os.getenv("TELEGRAM_CHAT_ID", "").strip()
        if notify_telegram and tg_token and tg_chat:
            if not respect_market_hours_for_tg or is_market_session():
                src_label = tg_header.split(":")[0].strip() if ":" in tg_header else tg_header.strip()
                send_telegram_notification(
                    tg_token,
                    tg_chat,
                    f"⚠️ <b>{src_label} — OPS ALERT:</b> Scanner aborted cycle ({WORKER_STATUS['last_error']}).",
                )
        return {"scanned": scanned, "signals": [], "error": WORKER_STATUS["last_error"]}

    regime_pass = 0
    armed_count = 0
    triggered_candidates = []
    for ticker in scan_tickers:
        pre_fetched = batch_data.get(ticker)
        if pre_fetched is None:
            continue
        if ticker in ("^NSEI", "^BSESN"):
            res = analyze_orb_vwap_index(ticker, interval=interval, period=period, pre_fetched_df=pre_fetched)
        else:
            res = analyze_ticker(
                ticker,
                interval=interval,
                period=period,
                pre_fetched_df=pre_fetched,
                st_period=st_period,
                st_multiplier=st_multiplier,
                min_vol_ratio=min_vol_ratio,
            )
        if not res:
            continue
        if res.get("regime") in (1, -1):
            regime_pass += 1
        direction = res.get("direction")
        is_trig = bool(res.get("setup_triggered"))
        if direction in ("LONG", "SHORT"):
            st_res = advance_state(
                ticker,
                direction,
                regime=int(res.get("regime", 1 if direction == "LONG" else -1)),
                armed=bool(res.get("armed", is_trig)),
                triggered=is_trig,
                setup_bar_ts=res.get("setup_bar_ts"),
                live_bar_ts=res.get("bar_ts") or res.get("timestamp"),
                live_price=res.get("current_price"),
                entry_ref=res.get("entry_ref"),
                sl_ref=res.get("sl_ref"),
                setup_type=res.get("setup_type"),
            )
            if st_res["transition"] == "IDLE->ARMED":
                armed_count += 1
                log_event(ticker, direction, "ARMED", bar_ts=res.get("setup_bar_ts"), rvol_tod=res.get("rvol_tod"), payload=res)
            if st_res["emit_trigger"]:
                triggered_candidates.append(res)
            elif is_trig and st_res["blocked_by"]:
                log_event(
                    ticker,
                    direction,
                    "BLOCKED",
                    blocked_by=st_res["blocked_by"],
                    bar_ts=res.get("bar_ts") or res.get("timestamp"),
                    rvol_tod=res.get("rvol_tod"),
                    payload=res,
                )

    market_dir, _ = _get_market_direction()
    found_signals, ai_called = gate_signals(
        triggered_candidates,
        market_dir=market_dir,
        det_threshold=55.0,
        top_k=5,
        ai_enabled=bool(os.getenv("GROQ_API_KEY")),
        min_ai_score=50,
        block_negative_news=True,
    )
    found_signals = filter_cooldown_signals(found_signals)

    log_cycle_funnel(
        scanned=scanned,
        regime_pass=regime_pass,
        armed=armed_count,
        triggered=len(triggered_candidates),
        ai_called=ai_called,
        sent=len(found_signals),
        errors=0,
    )

    WORKER_STATUS["last_scan_time"] = get_ist_now().strftime("%H:%M:%S IST")
    WORKER_STATUS["last_found_count"] = len(found_signals)
    WORKER_STATUS["last_error"] = None

    saved_count = 0
    if found_signals and save_to_db:
        saved_count = save_recommendations_batch(found_signals, validity_days=7)

    if found_signals:
        publish_new_signals(len(found_signals))

    tg_sent = False
    tg_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    tg_chat = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if found_signals and notify_telegram and tg_token and tg_chat:
        if not respect_market_hours_for_tg or is_market_session():
            tg_sent, _ = send_telegram_notification(
                tg_token,
                tg_chat,
                _format_telegram_signals(found_signals, header=tg_header),
            )

    return {
        "scanned": scanned,
        "regime_pass": regime_pass,
        "armed": armed_count,
        "triggered": len(triggered_candidates),
        "found": len(found_signals),
        "saved": saved_count,
        "telegram_sent": tg_sent,
        "signals": found_signals,
        "error": None,
    }


def start_background_scanner():
    """Start the background scanner daemon thread (runs Mon-Fri, 09:15-15:30 IST)."""
    if WORKER_STATUS["is_running"]:
        return

    def _worker_loop():
        WORKER_STATUS["is_running"] = True
        logger.info("Background scanner daemon started.")
        while True:
            try:
                if not is_market_session():
                    time.sleep(60)
                    continue
                run_scan_cycle(save_to_db=True, notify_telegram=True, respect_market_hours_for_tg=True)
                time.sleep(120)
            except Exception as e:
                WORKER_STATUS["last_error"] = str(e)
                time.sleep(180)

    threading.Thread(target=_worker_loop, daemon=True).start()
