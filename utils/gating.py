"""Deterministic 5-factor scoring and budgeted AI/RSS gating."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Callable, Optional

import pytz

from utils.ai_analyzer import get_news_sentiment, score_signal
from utils.state_store import log_event


def compute_deterministic_score(signal: dict[str, Any], now_ist: Optional[datetime] = None) -> float:
    """
    Compute the 0–100 local 5-factor confidence score mirroring ai_analyzer weights:
      1. Volume strength (25%)
      2. VWAP distance (20%)
      3. EMA 9 alignment (20%)
      4. Supertrend distance (20%)
      5. Time of day (15%)
    """
    close = float(signal.get("current_price") or 0.0)
    vwap = float(signal.get("vwap") or 0.0)
    ema_9 = float(signal.get("ema_9") or 0.0)
    st_line = float(signal.get("supertrend") or 0.0)
    vol_ratio = float(signal.get("rvol_tod") or signal.get("volume_ratio") or 0.0)

    # 1. Volume strength (0–25)
    if vol_ratio >= 3.0:
        vol_pts = 25.0
    elif vol_ratio >= 2.0:
        vol_pts = 18.0 + 7.0 * (vol_ratio - 2.0)
    elif vol_ratio >= 1.5:
        vol_pts = 12.0 + 6.0 * ((vol_ratio - 1.5) / 0.5)
    else:
        vol_pts = max(0.0, 12.0 * (vol_ratio / 1.5))

    # 2. VWAP distance (0–20): ideal 0.3%–1.5%
    vwap_dist = abs((close - vwap) / vwap * 100.0) if vwap else 0.0
    if 0.3 <= vwap_dist <= 1.5:
        vwap_pts = 20.0
    elif vwap_dist < 0.3:
        vwap_pts = 14.0 + 6.0 * (vwap_dist / 0.3)
    else:
        vwap_pts = max(0.0, 20.0 - (vwap_dist - 1.5) * 8.0)

    # 3. EMA 9 alignment (0–20): closer is cleaner
    ema_dist = abs((close - ema_9) / ema_9 * 100.0) if ema_9 else 0.0
    ema_pts = max(0.0, 20.0 - ema_dist * 10.0)

    # 4. Supertrend distance (0–20): tighter is better
    st_dist = abs((close - st_line) / st_line * 100.0) if st_line else 0.0
    st_pts = max(0.0, 20.0 - st_dist * 8.0)

    # 5. Time of day (0–15): 09:20–10:30 IST prime window
    if now_ist is None:
        now_ist = datetime.now(pytz.timezone("Asia/Kolkata"))
    hm = (now_ist.hour, now_ist.minute)
    if (9, 20) <= hm <= (10, 30):
        time_pts = 15.0
    elif (10, 30) < hm <= (14, 30):
        time_pts = 10.0
    else:
        time_pts = 5.0

    return round(min(100.0, max(0.0, vol_pts + vwap_pts + ema_pts + st_pts + time_pts)), 1)


def gate_signals(
    candidates: list[dict[str, Any]],
    *,
    market_dir: str = "FLAT",
    det_threshold: float = 55.0,
    top_k: int = 5,
    ai_enabled: bool = True,
    min_ai_score: int = 50,
    block_negative_news: bool = True,
    soft_penalty: float = 5.0,
    scorer: Callable[[dict[str, Any]], dict[str, Any]] = score_signal,
    news_fn: Callable[[str], dict[str, Any]] = get_news_sentiment,
) -> tuple[list[dict[str, Any]], int]:
    """
    Tag market direction, score deterministically, call LLM/RSS only for top-K triggered
    candidates above det_threshold, log every outcome to signal_events.

    Returns (passed_signals, ai_called_count).
    """
    for sig in candidates:
        d = sig.get("direction")
        sig["strong_counter_trend"] = bool(
            (market_dir == "UP" and d == "SHORT") or (market_dir == "DOWN" and d == "LONG")
        )
        sig["det_score"] = compute_deterministic_score(sig)

    candidates.sort(key=lambda s: (s.get("strong_counter_trend", False), -s.get("det_score", 0.0)))

    eligible_for_ai = [s for s in candidates if s["det_score"] >= det_threshold][:top_k]
    ai_ids = {id(s) for s in eligible_for_ai}

    passed: list[dict[str, Any]] = []
    ai_called = 0

    for sig in candidates:
        sym = sig["symbol"]
        direction = sig.get("direction", "N/A")
        bar_ts = sig.get("bar_ts") or sig.get("timestamp")
        det_score = sig["det_score"]
        rvol_tod = sig.get("rvol_tod") or sig.get("volume_ratio")

        if det_score < det_threshold:
            log_event(
                sym, direction, "BLOCKED",
                blocked_by="det_score", bar_ts=bar_ts,
                det_score=det_score, rvol_tod=rvol_tod, payload=sig,
            )
            continue

        ai_score_val: Optional[float] = None
        if ai_enabled and id(sig) in ai_ids:
            ai_called += 1
            try:
                news = news_fn(sym)
                sig["ai_news"] = news
            except Exception:
                news = None
                sig["ai_news"] = None

            if (
                block_negative_news
                and news
                and (not news.get("should_trade", True) or news.get("risk_flag", "None") not in ("None", "", None))
                and news.get("sentiment") == "Negative"
            ):
                log_event(
                    sym, direction, "BLOCKED",
                    blocked_by="news", bar_ts=bar_ts,
                    det_score=det_score, rvol_tod=rvol_tod, payload=sig,
                )
                continue

            try:
                ai_res = scorer(sig)
                sig["ai_score"] = ai_res
                ai_score_val = ai_res.get("score") if ai_res.get("reasoning") != "AI unavailable." else None
            except Exception:
                sig["ai_score"] = None
                ai_score_val = None

            if ai_score_val is None:
                # Soft penalty when Groq is unavailable/times out; keep the signal
                sig["effective_score"] = max(0.0, det_score - soft_penalty)
            elif ai_score_val < min_ai_score:
                log_event(
                    sym, direction, "BLOCKED",
                    blocked_by="ai_score", bar_ts=bar_ts,
                    det_score=det_score, ai_score=ai_score_val, rvol_tod=rvol_tod, payload=sig,
                )
                continue
            else:
                sig["effective_score"] = ai_score_val
        else:
            sig.setdefault("ai_news", None)
            sig.setdefault("ai_score", None)
            sig["effective_score"] = det_score

        log_event(
            sym, direction, "TRIGGERED",
            blocked_by=None, bar_ts=bar_ts,
            det_score=det_score, ai_score=ai_score_val, rvol_tod=rvol_tod, payload=sig,
        )
        passed.append(sig)

    passed.sort(key=lambda s: (s.get("strong_counter_trend", False), -s.get("effective_score", 0.0)))
    return passed, ai_called
