"""Persisted SQLite state machine & shadow logging for signal generation (WAL mode)."""

from __future__ import annotations

import json
import os
import sqlite3
import time
from datetime import datetime
from typing import Any, Optional

DEFAULT_DB_PATH = os.path.join(os.path.dirname(os.path.dirname(__file__)), "signal_state.db")
COOLDOWN_SECONDS = 3600
MAX_ARMED_BARS = 6


def _connect(db_path: str = DEFAULT_DB_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=10.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_state_store(db_path: str = DEFAULT_DB_PATH) -> None:
    """Create state_store tables if they do not exist."""
    with _connect(db_path) as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS signal_state (
                symbol TEXT NOT NULL,
                direction TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'IDLE',
                armed_bar_ts TEXT,
                last_alert_ts REAL,
                last_regime INTEGER,
                entry_ref REAL,
                sl_ref REAL,
                cooldown_until REAL,
                PRIMARY KEY (symbol, direction)
            );

            CREATE TABLE IF NOT EXISTS signal_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts TEXT NOT NULL,
                symbol TEXT NOT NULL,
                direction TEXT NOT NULL,
                stage TEXT NOT NULL,
                blocked_by TEXT,
                bar_ts TEXT,
                det_score REAL,
                ai_score REAL,
                rvol_tod REAL,
                payload_json TEXT
            );

            CREATE TABLE IF NOT EXISTS cycle_funnel (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                cycle_ts TEXT NOT NULL,
                scanned INTEGER NOT NULL DEFAULT 0,
                regime_pass INTEGER NOT NULL DEFAULT 0,
                armed INTEGER NOT NULL DEFAULT 0,
                triggered INTEGER NOT NULL DEFAULT 0,
                ai_called INTEGER NOT NULL DEFAULT 0,
                sent INTEGER NOT NULL DEFAULT 0,
                errors INTEGER NOT NULL DEFAULT 0
            );
            """
        )


def log_event(
    symbol: str,
    direction: str,
    stage: str,
    *,
    blocked_by: Optional[str] = None,
    bar_ts: Optional[str] = None,
    det_score: Optional[float] = None,
    ai_score: Optional[float] = None,
    rvol_tod: Optional[float] = None,
    payload: Optional[dict[str, Any]] = None,
    db_path: str = DEFAULT_DB_PATH,
) -> None:
    """Append an audit row to signal_events."""
    ts = datetime.utcnow().isoformat(timespec="seconds") + "Z"
    payload_json = json.dumps(payload, default=str) if payload is not None else None
    with _connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO signal_events
                (ts, symbol, direction, stage, blocked_by, bar_ts, det_score, ai_score, rvol_tod, payload_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (ts, symbol, direction, stage, blocked_by, bar_ts, det_score, ai_score, rvol_tod, payload_json),
        )


def log_cycle_funnel(
    scanned: int = 0,
    regime_pass: int = 0,
    armed: int = 0,
    triggered: int = 0,
    ai_called: int = 0,
    sent: int = 0,
    errors: int = 0,
    cycle_ts: Optional[str] = None,
    db_path: str = DEFAULT_DB_PATH,
) -> None:
    """Insert one heartbeat row per daemon tick."""
    ts = cycle_ts or (datetime.utcnow().isoformat(timespec="seconds") + "Z")
    with _connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO cycle_funnel
                (cycle_ts, scanned, regime_pass, armed, triggered, ai_called, sent, errors)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (ts, scanned, regime_pass, armed, triggered, ai_called, sent, errors),
        )


def _is_duplicate_trigger(
    conn: sqlite3.Connection,
    symbol: str,
    direction: str,
    bar_ts: Optional[str],
    setup_type: Optional[str],
) -> bool:
    if not bar_ts:
        return False
    row = conn.execute(
        """
        SELECT 1 FROM signal_events
        WHERE symbol = ? AND direction = ? AND stage = 'TRIGGERED' AND bar_ts = ?
          AND COALESCE(json_extract(payload_json, '$.setup_type'), '') = COALESCE(?, '')
        LIMIT 1
        """,
        (symbol, direction, bar_ts, setup_type or ""),
    ).fetchone()
    return row is not None


def _get_state(conn: sqlite3.Connection, symbol: str, direction: str) -> dict[str, Any]:
    row = conn.execute(
        "SELECT * FROM signal_state WHERE symbol = ? AND direction = ?",
        (symbol, direction),
    ).fetchone()
    if row is not None:
        return dict(row)
    return {
        "symbol": symbol,
        "direction": direction,
        "state": "IDLE",
        "armed_bar_ts": None,
        "last_alert_ts": None,
        "last_regime": None,
        "entry_ref": None,
        "sl_ref": None,
        "cooldown_until": None,
    }


def _upsert_state(conn: sqlite3.Connection, row: dict[str, Any]) -> None:
    conn.execute(
        """
        INSERT INTO signal_state
            (symbol, direction, state, armed_bar_ts, last_alert_ts, last_regime, entry_ref, sl_ref, cooldown_until)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(symbol, direction) DO UPDATE SET
            state = excluded.state,
            armed_bar_ts = excluded.armed_bar_ts,
            last_alert_ts = excluded.last_alert_ts,
            last_regime = excluded.last_regime,
            entry_ref = excluded.entry_ref,
            sl_ref = excluded.sl_ref,
            cooldown_until = excluded.cooldown_until
        """,
        (
            row["symbol"],
            row["direction"],
            row["state"],
            row["armed_bar_ts"],
            row["last_alert_ts"],
            row["last_regime"],
            row["entry_ref"],
            row["sl_ref"],
            row["cooldown_until"],
        ),
    )


def advance_state(
    symbol: str,
    direction: str,
    *,
    regime: int,
    armed: bool,
    triggered: bool,
    setup_bar_ts: Optional[str] = None,
    live_bar_ts: Optional[str] = None,
    live_price: Optional[float] = None,
    entry_ref: Optional[float] = None,
    sl_ref: Optional[float] = None,
    setup_type: Optional[str] = None,
    bars_since_armed: int = 0,
    now_ts: Optional[float] = None,
    cooldown_seconds: int = COOLDOWN_SECONDS,
    max_armed_bars: int = MAX_ARMED_BARS,
    db_path: str = DEFAULT_DB_PATH,
) -> dict[str, Any]:
    """
    Advance the persisted state machine for (symbol, direction).

    Returns dict with keys: state, emit_trigger (bool), transition (str), blocked_by (Optional[str]).
    """
    now = time.time() if now_ts is None else now_ts
    opposite = "SHORT" if direction == "LONG" else "LONG"
    expected_regime = 1 if direction == "LONG" else -1

    with _connect(db_path) as conn:
        # If Supertrend flipped to this direction, clear opposite direction's cooldown
        opp_row = _get_state(conn, symbol, opposite)
        if opp_row["state"] == "COOLDOWN" and opp_row["last_regime"] in (1, -1) and opp_row["last_regime"] != regime:
            opp_row["state"] = "IDLE"
            opp_row["cooldown_until"] = None
            opp_row["armed_bar_ts"] = None
            opp_row["last_regime"] = regime
            _upsert_state(conn, opp_row)

        row = _get_state(conn, symbol, direction)
        state = row["state"]
        transition = "NONE"
        emit_trigger = False
        blocked_by: Optional[str] = None

        # Clear expired cooldown
        if state == "COOLDOWN":
            if row["cooldown_until"] is None or now >= row["cooldown_until"]:
                state = "IDLE"
                row["cooldown_until"] = None
                transition = "COOLDOWN->IDLE"
            elif regime == -expected_regime:
                state = "IDLE"
                row["cooldown_until"] = None
                transition = "COOLDOWN->IDLE(flip)"

        # ARMED invalidation checks
        if state == "ARMED":
            sl_pierced = False
            if live_price is not None and row["sl_ref"] is not None:
                sl_pierced = (live_price <= row["sl_ref"]) if direction == "LONG" else (live_price >= row["sl_ref"])
            if regime != expected_regime:
                state = "IDLE"
                row["armed_bar_ts"] = None
                transition = "ARMED->IDLE(regime_flip)"
            elif bars_since_armed > max_armed_bars:
                state = "IDLE"
                row["armed_bar_ts"] = None
                transition = "ARMED->IDLE(expired)"
            elif sl_pierced:
                state = "IDLE"
                row["armed_bar_ts"] = None
                transition = "ARMED->IDLE(sl_pierced)"

        # IDLE -> ARMED
        if state == "IDLE" and armed and regime == expected_regime:
            state = "ARMED"
            row["armed_bar_ts"] = setup_bar_ts
            row["last_regime"] = regime
            row["entry_ref"] = entry_ref
            row["sl_ref"] = sl_ref
            transition = "IDLE->ARMED"

        # ARMED -> TRIGGERED -> COOLDOWN
        if state == "ARMED" and triggered:
            if _is_duplicate_trigger(conn, symbol, direction, live_bar_ts, setup_type):
                blocked_by = "duplicate_bar"
            else:
                emit_trigger = True
                row["last_alert_ts"] = now
                row["last_regime"] = regime
                row["cooldown_until"] = now + cooldown_seconds
                row["armed_bar_ts"] = None
                state = "COOLDOWN"
                transition = "ARMED->TRIGGERED->COOLDOWN"
        elif state == "COOLDOWN" and triggered:
            blocked_by = "cooldown"

        row["state"] = state
        row["last_regime"] = regime
        _upsert_state(conn, row)

    return {
        "state": state,
        "emit_trigger": emit_trigger,
        "transition": transition,
        "blocked_by": blocked_by,
    }
