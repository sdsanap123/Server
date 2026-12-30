"""Local SQLite-first backend for saving & reading signals, with Google Sheets sync/backup."""

import os
import sqlite3
from datetime import datetime, timedelta

import pytz
import requests

_IST = pytz.timezone("Asia/Kolkata")
_DB_PATH = os.getenv("RECS_DB_PATH", "recommendations_cache.db")
_HYDRATED = False


def get_ist_now() -> datetime:
    return datetime.now(_IST)


def _get_webhook_url() -> str:
    url = os.getenv("GSHEET_WEBHOOK_URL", "").strip()
    if not url:
        try:
            import streamlit as st
            url = str(st.secrets.get("GSHEET_WEBHOOK_URL", "")).strip()
        except Exception:
            pass
    return url


def _conn() -> sqlite3.Connection:
    conn = sqlite3.connect(_DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute(
        """CREATE TABLE IF NOT EXISTS recommendations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp_ist TEXT,
            symbol TEXT,
            direction TEXT,
            current_price REAL DEFAULT 0.0,
            stop_loss REAL DEFAULT 0.0,
            target REAL DEFAULT 0.0,
            volume_ratio REAL DEFAULT 0.0,
            candle_type TEXT DEFAULT 'N/A',
            ai_score TEXT DEFAULT '',
            ai_grade TEXT DEFAULT '',
            pcr TEXT DEFAULT '',
            max_ce_oi TEXT DEFAULT '',
            max_pe_oi TEXT DEFAULT '',
            created_date TEXT DEFAULT ''
        )"""
    )
    return conn


def _fetch_all_rows_remote() -> list[dict]:
    url = _get_webhook_url()
    if not url:
        return []
    try:
        r = requests.get(url, timeout=10)
        if r.status_code == 200:
            data = r.json()
            return data if isinstance(data, list) else []
    except Exception:
        pass
    return []


def _insert_rows_local(rows: list[dict]) -> None:
    if not rows:
        return
    with _conn() as conn:
        for s in rows:
            ai = s.get("ai_score") if isinstance(s.get("ai_score"), dict) else {}
            ts = str(s.get("timestamp_ist") or get_ist_now().strftime("%Y-%m-%d %H:%M:%S"))
            created_date = str(s.get("created_date") or ts[:10])
            def _f(v):
                try:
                    return float(v or 0.0)
                except (TypeError, ValueError):
                    return 0.0
            conn.execute(
                """INSERT INTO recommendations
                   (timestamp_ist, symbol, direction, current_price, stop_loss, target,
                    volume_ratio, candle_type, ai_score, ai_grade, pcr, max_ce_oi, max_pe_oi, created_date)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    ts,
                    str(s.get("symbol", "")),
                    str(s.get("direction", "")),
                    _f(s.get("current_price")),
                    _f(s.get("stop_loss")),
                    _f(s.get("target_custom") or s.get("target")),
                    _f(s.get("volume_ratio")),
                    str(s.get("candle_type") or "N/A"),
                    str(ai.get("score", s.get("ai_score", ""))),
                    str(ai.get("grade", s.get("ai_grade", ""))),
                    str(s.get("pcr", "")),
                    str(s.get("max_ce_oi", "")),
                    str(s.get("max_pe_oi", "")),
                    created_date,
                ),
            )
        conn.commit()


def _ensure_hydrated() -> None:
    """Load from Google Sheets into local SQLite once when the local DB is empty."""
    global _HYDRATED
    if _HYDRATED:
        return
    with _conn() as conn:
        count = conn.execute("SELECT COUNT(*) FROM recommendations").fetchone()[0]
    if count > 0:
        _HYDRATED = True
        return
    remote = _fetch_all_rows_remote()
    if remote:
        _insert_rows_local(remote)
        _HYDRATED = True


def sync_from_remote() -> int:
    """Force-pull all rows from Google Sheets into local SQLite."""
    global _HYDRATED
    remote = _fetch_all_rows_remote()
    if not remote:
        return 0
    with _conn() as conn:
        conn.execute("DELETE FROM recommendations")
        conn.commit()
    _insert_rows_local(remote)
    _HYDRATED = True
    return len(remote)


def _fetch_all_rows() -> list[dict]:
    _ensure_hydrated()
    with _conn() as conn:
        return [dict(r) for r in conn.execute("SELECT * FROM recommendations ORDER BY id ASC").fetchall()]


def init_db():
    with _conn():
        pass


def save_recommendations_batch(signals, validity_days: int = 7) -> int:
    if not signals:
        return 0
    _insert_rows_local(signals)
    url = _get_webhook_url()
    if url:
        now_ist = datetime.now(_IST).strftime("%Y-%m-%d %H:%M:%S")
        payload = []
        for s in signals:
            ai = s.get("ai_score") if isinstance(s.get("ai_score"), dict) else {}
            payload.append({
                "timestamp_ist": s.get("timestamp_ist") or now_ist,
                "symbol": s.get("symbol", ""),
                "direction": s.get("direction", ""),
                "current_price": s.get("current_price", ""),
                "stop_loss": s.get("stop_loss", ""),
                "target": s.get("target_custom") or s.get("target", ""),
                "volume_ratio": s.get("volume_ratio", ""),
                "candle_type": s.get("candle_type", ""),
                "ai_score": ai.get("score", s.get("ai_score", "")),
                "ai_grade": ai.get("grade", s.get("ai_grade", "")),
                "pcr": s.get("pcr", ""),
                "max_ce_oi": s.get("max_ce_oi", ""),
                "max_pe_oi": s.get("max_pe_oi", ""),
            })
        try:
            requests.post(url, json=payload, timeout=10)
        except Exception:
            pass
    return len(signals)


def get_recommendations(
    date_filter: str = None,
    symbol_filter: str = None,
    validity_days: int = 7,
    start_date: str = None,
    end_date: str = None,
    symbol: str = None,
    direction: str = None,
    min_ai_score: float = 0,
    **kwargs,
) -> list[dict]:
    rows = _fetch_all_rows()
    for i, r in enumerate(rows):
        r.setdefault("id", i + 1)
        r.setdefault("created_date", str(r.get("timestamp_ist", ""))[:10])
        r.setdefault("days_remaining", validity_days)
        for k in ("current_price", "stop_loss", "target", "volume_ratio", "vwap", "ema_9", "supertrend", "risk"):
            try:
                r[k] = float(r.get(k) or 0.0)
            except (TypeError, ValueError):
                r[k] = 0.0
        for k in ("candle_type", "sl_source", "ai_reasoning", "ai_trade_advice", "news_sentiment", "news_summary"):
            r.setdefault(k, "N/A")
    if date_filter and date_filter != "All":
        rows = [r for r in rows if str(r.get("timestamp_ist", "")).startswith(date_filter)]
    if start_date:
        rows = [r for r in rows if str(r.get("timestamp_ist", ""))[:10] >= start_date]
    if end_date:
        rows = [r for r in rows if str(r.get("timestamp_ist", ""))[:10] <= end_date]
    if symbol_filter and symbol_filter != "All":
        rows = [r for r in rows if str(r.get("symbol", "")).upper() == symbol_filter.upper()]
    if symbol:
        sym_q = symbol.strip().upper()
        rows = [r for r in rows if sym_q in str(r.get("symbol", "")).upper()]
    if direction and direction.upper() != "ALL":
        rows = [r for r in rows if str(r.get("direction", "")).upper() == direction.upper()]
    if min_ai_score and min_ai_score > 0:
        filtered = []
        for r in rows:
            try:
                if float(r.get("ai_score")) >= min_ai_score:
                    filtered.append(r)
            except (TypeError, ValueError):
                pass
        rows = filtered
    return rows


def get_recommendations_by_date(date_str: str, validity_days: int = 7) -> list[dict]:
    return [r for r in _fetch_all_rows() if str(r.get("timestamp_ist", "")).startswith(date_str)]


def get_available_dates(validity_days: int = 7) -> list[str]:
    cutoff = (datetime.now(_IST) - timedelta(days=validity_days)).strftime("%Y-%m-%d")
    dates = sorted(
        {str(r.get("timestamp_ist", ""))[:10] for r in _fetch_all_rows() if len(str(r.get("timestamp_ist", ""))) >= 10},
        reverse=True,
    )
    return [d for d in dates if d >= cutoff]


def get_db_stats(validity_days: int = 7) -> dict:
    rows = _fetch_all_rows()
    dates = {str(r.get("timestamp_ist", ""))[:10] for r in rows if len(str(r.get("timestamp_ist", ""))) >= 10}
    longs = sum(1 for r in rows if str(r.get("direction", "")).upper() == "LONG")
    shorts = sum(1 for r in rows if str(r.get("direction", "")).upper() == "SHORT")
    scores = [float(r["ai_score"]) for r in rows if str(r.get("ai_score", "")).replace(".", "", 1).isdigit()]
    avg_ai = round(sum(scores) / len(scores), 1) if scores else 0
    return {
        "backend": "SQLite (local-first) + Google Sheets",
        "total": len(rows),
        "long_count": longs,
        "short_count": shorts,
        "avg_ai_score": avg_ai,
        "distinct_dates_count": len(dates),
    }


def auto_cleanup_old_recommendations(days: int = 7, **kwargs) -> int:
    return 0


def delete_recommendation(rec_id: int):
    with _conn() as conn:
        conn.execute("DELETE FROM recommendations WHERE id = ?", (rec_id,))
        conn.commit()


def clear_all_recommendations():
    with _conn() as conn:
        conn.execute("DELETE FROM recommendations")
        conn.commit()
