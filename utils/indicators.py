import numpy as np
import pandas as pd

def calculate_ema(df: pd.DataFrame, period: int = 9, column: str = 'Close') -> pd.Series:
    """Calculate Exponential Moving Average."""
    return df[column].ewm(span=period, adjust=False).mean()

def calculate_atr(df: pd.DataFrame, period: int = 14) -> pd.Series:
    """Calculate Average True Range (Wilder's EMA)."""
    high, low, close = df['High'], df['Low'], df['Close']
    tr = pd.concat([
        high - low,
        (high - close.shift(1)).abs(),
        (low - close.shift(1)).abs(),
    ], axis=1).max(axis=1)
    return tr.ewm(alpha=1 / period, adjust=False).mean()

def add_compression_signals(df: pd.DataFrame) -> pd.DataFrame:
    """Add inside_bar and NR7 (narrowest range of last 7 candles) flags."""
    df = df.copy()
    candle_range = df['High'] - df['Low']
    df['inside_bar'] = (df['High'] < df['High'].shift(1)) & (df['Low'] > df['Low'].shift(1))
    df['NR7'] = candle_range == candle_range.rolling(7).min()
    return df

def calculate_vwap_slope_norm(df: pd.DataFrame, shift: int = 3) -> pd.Series:
    """ATR-normalized VWAP slope: (VWAP - VWAP.shift(shift)) / ATR_14."""
    atr = df['ATR_14'] if 'ATR_14' in df.columns else calculate_atr(df, period=14)
    vwap = df['VWAP'] if 'VWAP' in df.columns else calculate_vwap(df)
    return (vwap - vwap.shift(shift)) / atr.replace(0, np.nan)

def calculate_rvol_tod(df: pd.DataFrame, min_samples: int = 3) -> tuple[float, bool]:
    """
    Compute time-of-day baseline volume for the last bar's HH:MM bucket in Asia/Kolkata
    using prior sessions only (excluding the live bar).

    Returns (baseline_volume, used_tod_bucket). Falls back to Vol_SMA20 when fewer than
    min_samples prior observations exist for that HH:MM slot.
    """
    if len(df) < 2:
        return 0.0, False
    idx = df.index
    if isinstance(idx, pd.DatetimeIndex):
        ts_idx = idx.tz_convert('Asia/Kolkata') if idx.tz is not None else idx.tz_localize('Asia/Kolkata')
        live_hm = ts_idx[-1].strftime('%H:%M')
        prior = df.iloc[:-1]
        prior_hm = ts_idx[:-1].strftime('%H:%M')
        bucket = prior.loc[prior_hm == live_hm, 'Volume'].dropna()
        if len(bucket) >= min_samples:
            med = float(bucket.median())
            if med > 0:
                return med, True
    if 'Vol_SMA20' in df.columns and pd.notna(df['Vol_SMA20'].iloc[-1]) and float(df['Vol_SMA20'].iloc[-1]) > 0:
        return float(df['Vol_SMA20'].iloc[-1]), False
    sma = df['Volume'].rolling(20).mean().iloc[-1]
    return (float(sma) if pd.notna(sma) and float(sma) > 0 else 0.0), False

def calculate_vwap(df: pd.DataFrame) -> pd.Series:
    """
    Calculate intraday Volume Weighted Average Price (VWAP).
    VWAP reset is applied daily.
    """
    # Make a copy to avoid modifications
    df = df.copy()
    
    # Calculate Typical Price
    typical_price = (df['High'] + df['Low'] + df['Close']) / 3.0
    typical_price_volume = typical_price * df['Volume']
    
    # Check if df has a datetime index to group by date
    if isinstance(df.index, pd.DatetimeIndex):
        dates = df.index.date
    else:
        # Fallback if index is not datetime
        return (typical_price * df['Volume']).cumsum() / df['Volume'].cumsum()
        
    # Group by date and calculate cumulative sum
    df['TP_Vol'] = typical_price_volume
    df['Vol_cum'] = df.groupby(dates)['Volume'].cumsum()
    df['TP_Vol_cum'] = df.groupby(dates)['TP_Vol'].cumsum()
    
    # Avoid division by zero
    vwap = df['TP_Vol_cum'] / df['Vol_cum'].replace(0, np.nan)
    # Fill any NaN with close price
    vwap = vwap.ffill().bfill()
    return vwap

def calculate_supertrend(df: pd.DataFrame, period: int = 10, multiplier: float = 1.2) -> pd.DataFrame:
    """
    Calculate Supertrend (period, multiplier).
    Returns a DataFrame with columns:
      - 'ST_Line': The Supertrend line value
      - 'ST_Direction': 1 for green/bullish, -1 for red/bearish
      - 'ST_Buy_Trigger': True if flipped to bullish on this candle
      - 'ST_Sell_Trigger': True if flipped to bearish on this candle
    """
    df = df.copy()
    
    # Calculate ATR (Average True Range)
    high = df['High']
    low = df['Low']
    close = df['Close']
    
    # True Range
    tr1 = high - low
    tr2 = (high - close.shift(1)).abs()
    tr3 = (low - close.shift(1)).abs()
    
    tr = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1/period, adjust=False).mean() # standard ATR calculation (Wilder's EMA)
    
    # Basic Bands
    hl2 = (high + low) / 2
    basic_upper = hl2 + (multiplier * atr)
    basic_lower = hl2 - (multiplier * atr)
    
    # Final Bands
    final_upper = pd.Series(0.0, index=df.index)
    final_lower = pd.Series(0.0, index=df.index)
    st_line = pd.Series(0.0, index=df.index)
    direction = pd.Series(1, index=df.index) # 1: Bullish, -1: Bearish
    
    # Initialize first values
    if len(df) > 0:
        final_upper.iloc[0] = basic_upper.iloc[0]
        final_lower.iloc[0] = basic_lower.iloc[0]
        st_line.iloc[0] = basic_lower.iloc[0]
        direction.iloc[0] = 1
        
    for i in range(1, len(df)):
        # Upper band calculation
        if basic_upper.iloc[i] < final_upper.iloc[i-1] or close.iloc[i-1] > final_upper.iloc[i-1]:
            final_upper.iloc[i] = basic_upper.iloc[i]
        else:
            final_upper.iloc[i] = final_upper.iloc[i-1]
            
        # Lower band calculation
        if basic_lower.iloc[i] > final_lower.iloc[i-1] or close.iloc[i-1] < final_lower.iloc[i-1]:
            final_lower.iloc[i] = basic_lower.iloc[i]
        else:
            final_lower.iloc[i] = final_lower.iloc[i-1]
            
        # Direction calculation
        if close.iloc[i] > final_upper.iloc[i]:
            direction.iloc[i] = 1
        elif close.iloc[i] < final_lower.iloc[i]:
            direction.iloc[i] = -1
        else:
            direction.iloc[i] = direction.iloc[i-1]
            
        # Supertrend line
        if direction.iloc[i] == 1:
            st_line.iloc[i] = final_lower.iloc[i]
        else:
            st_line.iloc[i] = final_upper.iloc[i]
            
    # Trigger conditions (flip)
    st_buy_trigger = (direction == 1) & (direction.shift(1) == -1)
    st_sell_trigger = (direction == -1) & (direction.shift(1) == 1)
    
    result = pd.DataFrame({
        'ST_Line': st_line,
        'ST_Direction': direction,
        'ST_Buy_Trigger': st_buy_trigger,
        'ST_Sell_Trigger': st_sell_trigger
    }, index=df.index)
    
    return result
