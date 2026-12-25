import os
import json
import time
import csv
import math
import shutil
from datetime import datetime, timezone, timedelta
import requests
import ccxt
import pandas as pd
import numpy as np

SYMBOLS = [s.strip().upper() for s in os.getenv(
    "SYMBOLS",
    "MNTUSDT,RIVERUSDT,ZROUSDT,ARBUSDT,WLFIUSDT,ZECUSDT"
).split(",") if s.strip()]

TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN")
TG_CHAT_ID = os.getenv("TG_CHAT_ID")
LLM_API_KEY = os.getenv("LLM_API_KEY")
LLM_URL = os.getenv("LLM_URL", "https://api.deepseek.com/chat/completions")
LLM_MODEL = os.getenv("LLM_MODEL", "deepseek-chat")

COOLDOWN_MIN = int(os.getenv("COOLDOWN_MIN", "240"))
MIN_SCORE = int(os.getenv("MIN_SCORE", "70"))
MIN_RR = float(os.getenv("MIN_RR", "2.0"))
MIN_STOP_PCT = float(os.getenv("MIN_STOP_PCT", "1.2"))

MAX_SIGNALS_PER_RUN = int(os.getenv("MAX_SIGNALS_PER_RUN", "2"))
MAX_SIGNALS_PER_DAY = int(os.getenv("MAX_SIGNALS_PER_DAY", "5"))
BLOCK_WEEKENDS = os.getenv("BLOCK_WEEKENDS", "false").lower() == "true"
QUIET_HOURS_UTC = [int(x.strip()) for x in os.getenv("QUIET_HOURS_UTC", "22,23,0,1,2,3").split(",") if x.strip().isdigit()]
NEWS_BLACKOUT_UTC = [x.strip() for x in os.getenv("NEWS_BLACKOUT_UTC", "").split(",") if x.strip()]
NEWS_BEFORE_MIN = int(os.getenv("NEWS_BEFORE_MIN", "90"))
NEWS_AFTER_MIN = int(os.getenv("NEWS_AFTER_MIN", "30"))
MAX_CANDIDATE_CORR = float(os.getenv("MAX_CANDIDATE_CORR", "0.85"))

ACCOUNT_SIZE = float(os.getenv("ACCOUNT_SIZE", "500"))
RISK_PER_TRADE_PCT = float(os.getenv("RISK_PER_TRADE_PCT", "0.5"))
LEVERAGE = int(os.getenv("LEVERAGE", "3"))
TIME_STOP_HOURS = int(os.getenv("TIME_STOP_HOURS", "48"))
HEARTBEAT_HOUR_UTC = int(os.getenv("HEARTBEAT_HOUR_UTC", "20"))
NEAR_ALERT_MIN_GAP = int(os.getenv("NEAR_ALERT_MIN_GAP", "120"))
NEAR_ALERT_MARGIN = int(os.getenv("NEAR_ALERT_MARGIN", "5"))

STATE_PATH = "/root/state.json"
LOG_CSV = "/root/signals_log.csv"
RESULTS_CSV = "/root/results_log.csv"
BACKUP_DIR = "/root/backups"

LOG_FIELDS = [
    "ts_utc", "symbol", "status", "strategy", "action",
    "entry", "stop", "tp1", "tp2", "rr", "score", "stop_pct",
    "regime", "session", "1M", "1W", "1D", "12H", "6H", "4H", "1H",
    "smc_bull", "smc_bear", "funding", "oi_change_30m", "fib_near", "reason"
]

RESULT_FIELDS = [
    "ts_sent", "ts_closed", "symbol", "strategy", "action",
    "entry", "stop", "tp1", "tp2", "score",
    "result", "tp1_hit", "hours_to_result", "mfe_pct", "mae_pct"
]

EX = ccxt.mexc({"options": {"defaultType": "swap"}, "enableRateLimit": True, "timeout": 15000})

# ---------- БАЗОВЫЕ УТИЛИТЫ ----------

def send_tg(text):
    for attempt in range(2):
        try:
            requests.post(
                f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage",
                json={"chat_id": TG_CHAT_ID, "text": text},
                timeout=20,
            )
            return
        except Exception as e:
            print("send_tg error:", e)
            time.sleep(2)

def send_tg_pair(short_msg, full_msg):
    send_tg(short_msg)
    time.sleep(1.5)
    send_tg(full_msg)

def default_state():
    return {
        "last_signals": {},
        "daily_counts": {},
        "oi_history": {},
        "funding_history": {},
        "open_signals": {},
        "stats": {
            "total_signals": 0, "closed_total": 0,
            "wins": 0, "losses": 0, "timeouts": 0,
            "tp1_hits": 0, "tp2_hits": 0,
            "by_strategy": {}
        },
        "paused": False,
        "tg_offset": None,
        "last_backup_date": None,
        "last_heartbeat_date": None,
        "last_near_alert": {},
        "near_misses": {},
        "consecutive_failures": 0,
        "last_run_utc": None
    }

def load_state():
    if not os.path.exists(STATE_PATH):
        return default_state()
    try:
        with open(STATE_PATH, "r", encoding="utf-8") as f:
            s = json.load(f)
        base = default_state()
        for k, v in base.items():
            if k not in s:
                s[k] = v
        for k in ("stats", "stats"):
            pass
        st = s.get("stats", {})
        for k, v in base["stats"].items():
            if k not in st:
                st[k] = v
        s["stats"] = st
        return s
    except Exception as e:
        print("load_state error:", e)
        return default_state()

def save_state(state):
    try:
        with open(STATE_PATH, "w", encoding="utf-8") as f:
            json.dump(state, f)
    except Exception as e:
        print("save_state error:", e)

def write_csv(path, fields, row):
    try:
        exists = os.path.exists(path) and os.path.getsize(path) > 0
        with open(path, "a", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
            if not exists:
                w.writeheader()
            w.writerow(row)
    except Exception as e:
        print("write_csv error:", e)

def write_log_row(row):
    write_csv(LOG_CSV, LOG_FIELDS, row)

def write_result_row(row):
    write_csv(RESULTS_CSV, RESULT_FIELDS, row)

# ---------- РЕТРАИ И ДАННЫЕ ----------

def retry(fn, *args, retries=2, delay=2, **kwargs):
    last_err = None
    for attempt in range(retries + 1):
        try:
            return fn(*args, **kwargs)
        except Exception as e:
            last_err = e
            if attempt < retries:
                time.sleep(delay + attempt * 2)
    raise last_err

def fetch(symbol, tf, limit=200):
    def _call():
        raw = EX.fetch_ohlcv(symbol, timeframe=tf, limit=limit)
        return pd.DataFrame(raw, columns=["ts", "open", "high", "low", "close", "volume"])
    return retry(_call, retries=2)

def resample_ohlcv(df, rule):
    df = df.copy()
    df["dt"] = pd.to_datetime(df["ts"], unit="ms", utc=True)
    df = df.set_index("dt")
    funcs = {"ts": "first", "open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
    try:
        agg = df.resample(rule).agg(funcs).dropna()
    except Exception:
        alt = {"M": "ME", "ME": "M"}.get(rule)
        agg = df.resample(alt).agg(funcs).dropna() if alt else df.resample(rule).agg(funcs).dropna()
    return agg.reset_index(drop=True)

def fetch_tf(symbol, tf, limit=200):
    try:
        if tf == "6h":
            base = fetch(symbol, "1h", min(limit * 6 + 24, 1000))
            return resample_ohlcv(base, "6h").tail(limit).reset_index(drop=True)
        if tf == "12h":
            base = fetch(symbol, "4h", min(limit * 3 + 12, 1000))
            return resample_ohlcv(base, "12h").tail(limit).reset_index(drop=True)
        return fetch(symbol, tf, limit)
    except Exception:
        if tf == "1w":
            base = fetch(symbol, "1d", min(limit * 7 + 14, 1000))
            return resample_ohlcv(base, "W").tail(limit).reset_index(drop=True)
        if tf == "1M":
            base = fetch(symbol, "1d", min(limit * 30 + 30, 1000))
            return resample_ohlcv(base, "M").tail(limit).reset_index(drop=True)
        raise

# ---------- СВИНГИ / ТРЕНД ----------

def swings(df, left=3, right=3):
    h, l = df["high"].values, df["low"].values
    highs, lows = [], []
    for i in range(left, len(df) - right):
        if h[i] == max(h[i-left:i+right+1]):
            highs.append(h[i])
        if l[i] == min(l[i-left:i+right+1]):
            lows.append(l[i])
    return highs[-3:], lows[-3:]

def all_swings(df, left=3, right=3, lookback=80):
    sub = df.tail(lookback).reset_index(drop=True)
    h, l = sub["high"].values, sub["low"].values
    highs, lows = [], []
    for i in range(left, len(sub) - right):
        if h[i] == max(h[i-left:i+right+1]):
            highs.append((i, float(h[i])))
        if l[i] == min(l[i-left:i+right+1]):
            lows.append((i, float(l[i])))
    return highs, lows

def get_bias(df, left=3, right=3):
    if df is None or len(df) < (left + right + 2):
        return "neutral"
    highs, lows = swings(df, left, right)
    if len(highs) < 2 or len(lows) < 2:
        return "neutral"
    if highs[-1] > highs[-2] and lows[-1] > lows[-2]:
        return "bullish"
    if highs[-1] < highs[-2] and lows[-1] < lows[-2]:
        return "bearish"
    return "neutral"

# ---------- SMC ДЕТЕКТОРЫ ----------

def detect_sweep(df, left=3, right=2):
    h, l, c = df["high"].values, df["low"].values, df["close"].values
    n = len(df)
    sh, sl = [], []
    for i in range(left, n - right):
        if h[i] == max(h[i-left:i+right+1]):
            sh.append((i, float(h[i])))
        if l[i] == min(l[i-left:i+right+1]):
            sl.append((i, float(l[i])))
    prior_highs = [x for x in sh if x[0] < n - 3]
    prior_lows = [x for x in sl if x[0] < n - 3]
    recent_start = max(0, n - 6)
    bull = None
    bear = None
    if prior_lows:
        lvl = prior_lows[-1][1]
        for j in range(recent_start, n):
            if l[j] < lvl and c[j] > lvl:
                bull = {"level": round(lvl, 8), "candle": j, "low": round(float(l[j]), 8)}
    if prior_highs:
        lvl = prior_highs[-1][1]
        for j in range(recent_start, n):
            if h[j] > lvl and c[j] < lvl:
                bear = {"level": round(lvl, 8), "candle": j, "high": round(float(h[j]), 8)}
    return {"bull": bull, "bear": bear}

def detect_bos(df, left=3, right=2):
    h, l, c = df["high"].values, df["low"].values, df["close"].values
    n = len(df)
    sh, sl = [], []
    for i in range(left, n - right):
        if h[i] == max(h[i-left:i+right+1]):
            sh.append((i, float(h[i])))
        if l[i] == min(l[i-left:i+right+1]):
            sl.append((i, float(l[i])))
    ph = [x for x in sh if x[0] < n - 2]
    pl = [x for x in sl if x[0] < n - 2]
    prev_trend = "neutral"
    if len(ph) >= 2 and len(pl) >= 2:
        if ph[-1][1] > ph[-2][1] and pl[-1][1] > pl[-2][1]:
            prev_trend = "bullish"
        elif ph[-1][1] < ph[-2][1] and pl[-1][1] < pl[-2][1]:
            prev_trend = "bearish"
    close = float(c[-1])
    bull = None
    bear = None
    if ph:
        lvl = ph[-1][1]
        if close > lvl:
            bull = {"type": "BOS" if prev_trend == "bullish" else "CHoCH", "level": round(lvl, 8), "close": round(close, 8)}
    if pl:
        lvl = pl[-1][1]
        if close < lvl:
            bear = {"type": "BOS" if prev_trend == "bearish" else "CHoCH", "level": round(lvl, 8), "close": round(close, 8)}
    return {"bull": bull, "bear": bear, "prev_trend": prev_trend}

def find_fvg(df, lookback=40):
    h, l = df["high"].values, df["low"].values
    n = len(df)
    out = []
    start = max(2, n - lookback)
    for i in range(start, n):
        if l[i] > h[i-2]:
            gl, gh = float(h[i-2]), float(l[i])
            if i + 1 < n:
                min_after = float(np.min(l[i+1:]))
                if min_after <= gl:
                    continue
                filled = max(0.0, min(1.0, (gh - min_after) / (gh - gl))) if gh > gl else 0.0
            else:
                filled = 0.0
            out.append({"type": "bull", "low": round(gl, 8), "high": round(gh, 8), "idx": i, "filled_pct": round(filled, 2)})
        if h[i] < l[i-2]:
            gl, gh = float(h[i]), float(l[i-2])
            if i + 1 < n:
                max_after = float(np.max(h[i+1:]))
                if max_after >= gh:
                    continue
                filled = max(0.0, min(1.0, (max_after - gl) / (gh - gl))) if gh > gl else 0.0
            else:
                filled = 0.0
            out.append({"type": "bear", "low": round(gl, 8), "high": round(gh, 8), "idx": i, "filled_pct": round(filled, 2)})
    return out[-6:]

def fvg_near_price(fvgs, price, atr_val):
    for z in fvgs:
        if z["filled_pct"] >= 0.9:
            continue
        mid = (z["low"] + z["high"]) / 2
        if z["low"] <= price <= z["high"] or abs(price - mid) <= max(2 * atr_val, price * 0.015):
            return z
    return None

def detect_order_blocks(df, lookback=80):
    sub = df.tail(lookback).reset_index(drop=True)
    n = len(sub)
    if n < 15:
        return {"bull": [], "bear": []}
    atr_val = atr_series(sub, 14).iloc[-1]
    if pd.isna(atr_val) or atr_val <= 0:
        atr_val = float(sub["close"].iloc[-1]) * 0.01
    bull_obs, bear_obs = [], []
    for i in range(2, n - 3):
        o = float(sub.loc[i, "open"]); c = float(sub.loc[i, "close"])
        h = float(sub.loc[i, "high"]); l = float(sub.loc[i, "low"])
        if c < o:
            max_next = float(sub.loc[i+1:i+3, "high"].max())
            if max_next > h + 0.5 * atr_val:
                bull_obs.append({"low": round(l, 8), "high": round(max(o, c), 8), "idx": i})
        if c > o:
            min_next = float(sub.loc[i+1:i+3, "low"].min())
            if min_next < l - 0.5 * atr_val:
                bear_obs.append({"low": round(min(o, c), 8), "high": round(h, 8), "idx": i})
    return {"bull": bull_obs[-6:], "bear": bear_obs[-6:]}

def zone_near_price(zones, price, atr_val):
    for z in reversed(zones):
        pad = max(0.5 * atr_val, price * 0.003)
        if z["low"] - pad <= price <= z["high"] + pad:
            return z
    return None

def detect_eqh_eql(df, lookback=80, tol_pct=0.3):
    highs, lows = all_swings(df, 3, 3, lookback)
    def cluster(levels):
        pools = []
        used = [False] * len(levels)
        for i in range(len(levels)):
            if used[i]:
                continue
            idxs = [i]
            for j in range(i + 1, len(levels)):
                if levels[i][1] > 0 and abs(levels[j][1] - levels[i][1]) / levels[i][1] * 100 <= tol_pct:
                    idxs.append(j)
                    used[j] = True
            used[i] = True
            if len(idxs) >= 2:
                vals = [levels[k][1] for k in idxs]
                pools.append({"level": round(float(np.mean(vals)), 8), "count": len(vals)})
        return pools
    eqh = cluster(highs)
    eql = cluster(lows)
    recent = df.tail(6)
    eqh_swept = False
    eql_swept = False
    if eqh:
        lvl = eqh[-1]["level"]
        if (recent["high"] > lvl).any() and float(recent["close"].iloc[-1]) < lvl:
            eqh_swept = True
    if eql:
        lvl = eql[-1]["level"]
        if (recent["low"] < lvl).any() and float(recent["close"].iloc[-1]) > lvl:
            eql_swept = True
    return {"eqh": eqh[-3:], "eql": eql[-3:], "eqh_swept": eqh_swept, "eql_swept": eql_swept}

# ---------- ИНДИКАТОРЫ ----------

def atr_series(df, n=14):
    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - df["close"].shift()).abs(),
        (df["low"] - df["close"].shift()).abs(),
    ], axis=1).max(axis=1)
    return tr.rolling(n).mean()

def ema(df, n):
    return round(float(df["close"].ewm(span=n, adjust=False).mean().iloc[-1]), 8)

def rsi_series(df, n=14):
    delta = df["close"].diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1/n, min_periods=n).mean()
    avg_loss = loss.ewm(alpha=1/n, min_periods=n).mean()
    rs = avg_gain / avg_loss.replace(0, np.nan)
    return (100 - (100 / (1 + rs))).fillna(50.0)

def macd(df):
    e12 = df["close"].ewm(span=12, adjust=False).mean()
    e26 = df["close"].ewm(span=26, adjust=False).mean()
    line = e12 - e26
    sig = line.ewm(span=9, adjust=False).mean()
    hist = line - sig
    return {"macd": round(float(line.iloc[-1]), 8), "signal": round(float(sig.iloc[-1]), 8), "hist": round(float(hist.iloc[-1]), 8)}

def adx_value(df, n=14):
    if len(df) < n + 5:
        return 0.0
    high, low, close = df["high"], df["low"], df["close"]
    up = high.diff()
    down = -low.diff()
    plus_dm = np.where((up > down) & (up > 0), up, 0.0)
    minus_dm = np.where((down > up) & (down > 0), down, 0.0)
    tr = pd.concat([
        high - low,
        (high - close.shift()).abs(),
        (low - close.shift()).abs()
    ], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1/n, adjust=False).mean()
    plus_di = 100 * pd.Series(plus_dm, index=df.index).ewm(alpha=1/n, adjust=False).mean() / atr.replace(0, np.nan)
    minus_di = 100 * pd.Series(minus_dm, index=df.index).ewm(alpha=1/n, adjust=False).mean() / atr.replace(0, np.nan)
    dx = (100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, np.nan)).fillna(0)
    adx_s = dx.ewm(alpha=1/n, adjust=False).mean()
    val = adx_s.iloc[-1]
    return round(float(val), 2) if not pd.isna(val) else 0.0

def bb_width(df, n=20, k=2):
    ma = df["close"].rolling(n).mean()
    std = df["close"].rolling(n).std()
    upper = ma + k * std
    lower = ma - k * std
    width = (upper - lower) / ma.replace(0, np.nan)
    last_w = float(width.iloc[-1]) if len(width) and not pd.isna(width.iloc[-1]) else 0.0
    avg_w = float(width.tail(50).mean()) if len(width) >= 50 else last_w
    ratio = last_w / avg_w if avg_w > 0 else 1.0
    return {"width": round(last_w, 4), "ratio": round(ratio, 2), "squeeze": ratio < 0.75}

def rolling_vwap(df, n=96):
    tp = (df["high"] + df["low"] + df["close"]) / 3
    pv = tp * df["volume"]
    vol_sum = df["volume"].rolling(n).sum().iloc[-1]
    if vol_sum == 0:
        return round(float(df["close"].iloc[-1]), 8)
    return round(float(pv.rolling(n).sum().iloc[-1] / vol_sum), 8)

def avg_volume(df, n=20):
    return float(df["volume"].tail(n).mean())

def detect_rsi_divergence(df, rsi_s, lookback=60, piv=3):
    sub = df.tail(lookback).reset_index(drop=True)
    r = rsi_s.tail(lookback).reset_index(drop=True)
    if len(sub) < 20:
        return "none"
    highs, lows = [], []
    for i in range(piv, len(sub) - piv):
        if sub["high"].iloc[i] == sub["high"].iloc[i-piv:i+piv+1].max():
            highs.append((i, float(sub["high"].iloc[i]), float(r.iloc[i])))
        if sub["low"].iloc[i] == sub["low"].iloc[i-piv:i+piv+1].min():
            lows.append((i, float(sub["low"].iloc[i]), float(r.iloc[i])))
    if len(lows) >= 2:
        l1, l2 = lows[-2], lows[-1]
        if l2[0] - l1[0] >= 5 and l2[1] < l1[1] * 0.999 and l2[2] > l1[2] + 2:
            return "bullish"
    if len(highs) >= 2:
        h1, h2 = highs[-2], highs[-1]
        if h2[0] - h1[0] >= 5 and h2[1] > h1[1] * 1.001 and h2[2] < h1[2] - 2:
            return "bearish"
    return "none"

def fib_levels(df):
    sub = df.tail(80)
    high = float(sub["high"].max())
    low = float(sub["low"].min())
    rng = high - low
    if rng <= 0:
        return None
    return {
        "low": round(low, 8),
        "high": round(high, 8),
        "bull_zone": [round(high - 0.786 * rng, 8), round(high - 0.618 * rng, 8)],
        "bear_zone": [round(low + 0.618 * rng, 8), round(low + 0.786 * rng, 8)],
    }

# ---------- НОВЫЕ ИНДИКАТОРЫ (п.6) ----------

def volume_profile(df, bins=24):
    sub = df.tail(200).copy()
    if len(sub) < 50:
        return None
    tp = (sub["high"] + sub["low"] + sub["close"]) / 3
    lo, hi = float(sub["low"].min()), float(sub["high"].max())
    if hi <= lo:
        return None
    bins_arr = np.linspace(lo, hi, bins + 1)
    idx = np.clip(np.digitize(tp.values, bins_arr) - 1, 0, bins - 1)
    vol = sub["volume"].values
    hist = np.zeros(bins)
    for i, v in zip(idx, vol):
        hist[i] += v
    if hist.sum() <= 0:
        return None
    poc_idx = int(np.argmax(hist))
    poc = round(float((bins_arr[poc_idx] + bins_arr[poc_idx + 1]) / 2), 8)
    total = hist.sum()
    included = {poc_idx}
    cur = hist[poc_idx]
    left, right = poc_idx - 1, poc_idx + 1
    while cur < 0.7 * total and (left >= 0 or right < bins):
        lv = hist[left] if left >= 0 else -1
        rv = hist[right] if right < bins else -1
        if lv >= rv and left >= 0:
            included.add(left); cur += lv; left -= 1
        elif right < bins:
            included.add(right); cur += rv; right += 1
        else:
            break
    vah_idx = max(included); val_idx = min(included)
    vah = round(float(bins_arr[vah_idx + 1]), 8)
    val = round(float(bins_arr[val_idx]), 8)
    price = float(sub["close"].iloc[-1])
    if price > vah:
        pos = "above_vah"
    elif price < val:
        pos = "below_val"
    else:
        pos = "in_va"
    return {"poc": poc, "vah": vah, "val": val, "position": pos}

def anchored_vwap(df, since_ts_ms):
    sub = df[df["ts"] >= since_ts_ms]
    if len(sub) == 0:
        return None
    tp = (sub["high"] + sub["low"] + sub["close"]) / 3
    pv = float((tp * sub["volume"]).sum())
    v = float(sub["volume"].sum())
    if v <= 0:
        return None
    return round(pv / v, 8)

def session_hl(df15, now_utc):
    day_start = now_utc.replace(hour=0, minute=0, second=0, microsecond=0)
    start_ms = int(day_start.timestamp() * 1000)
    sub = df15[df15["ts"] >= start_ms]
    if len(sub) == 0:
        return {}
    def window(df, h1, h2):
        dts = pd.to_datetime(df["ts"], unit="ms", utc=True)
        mask = (dts.dt.hour >= h1) & (dts.dt.hour < h2)
        s = df[mask]
        if len(s) == 0:
            return None
        return {"high": round(float(s["high"].max()), 8), "low": round(float(s["low"].min()), 8)}
    out = {"asia": window(sub, 0, 8), "london": window(sub, 8, 16), "ny": window(sub, 16, 24)}
    recent = df15.tail(8)
    if out.get("asia"):
        out["asia_high_swept"] = bool((recent["high"] > out["asia"]["high"]).any())
        out["asia_low_swept"] = bool((recent["low"] < out["asia"]["low"]).any())
    if out.get("london"):
        out["london_high_swept"] = bool((recent["high"] > out["london"]["high"]).any())
        out["london_low_swept"] = bool((recent["low"] < out["london"]["low"]).any())
    return out

def breakout_retest(df15, atr_val):
    bos = detect_bos(df15)
    res = {"bull": False, "bear": False, "level_bull": None, "level_bear": None}
    h, l, c = df15["high"].values, df15["low"].values, df15["close"].values
    n = len(df15)
    if bos["bull"]:
        lvl = bos["bull"]["level"]
        res["level_bull"] = lvl
        for j in range(max(0, n - 12), n):
            if c[j] > lvl and j + 1 < n:
                if np.min(l[j+1:]) <= lvl + 0.5 * atr_val and c[-1] > lvl:
                    res["bull"] = True
                    break
    if bos["bear"]:
        lvl = bos["bear"]["level"]
        res["level_bear"] = lvl
        for j in range(max(0, n - 12), n):
            if c[j] < lvl and j + 1 < n:
                if np.max(h[j+1:]) >= lvl - 0.5 * atr_val and c[-1] < lvl:
                    res["bear"] = True
                    break
    return res

def calc_position(entry, stop, account_size, risk_pct, leverage):
    risk_usd = account_size * risk_pct / 100.0
    dist = abs(entry - stop)
    if dist <= 0:
        return None
    qty = risk_usd / dist
    notional = qty * entry
    margin = notional / max(1, leverage)
    return {
        "qty": round(qty, 6),
        "notional": round(notional, 2),
        "margin": round(margin, 2),
        "risk_usd": round(risk_usd, 2),
    }

# ---------- ДЕРИВАТИВЫ / ВНЕШНИЕ ДАННЫЕ ----------

def get_funding(symbol):
    try:
        fr = EX.fetch_funding_rate(symbol)
        return round(float(fr.get("fundingRate", 0)), 6)
    except Exception:
        return None

def get_oi(symbol):
    try:
        o = EX.fetch_open_interest(symbol)
        v = o.get("openInterestAmount")
        if v is None:
            v = o.get("openInterestValue")
        return round(float(v), 2) if v is not None else None
    except Exception:
        return None

def update_oi(state, symbol, cur_oi):
    if cur_oi is None:
        return None, None
    hist = list(state["oi_history"].get(symbol, []))
    now_ts = int(time.time())
    oi_change_30m = None
    oi_change_1h = None
    if hist:
        prev_30 = min(hist, key=lambda x: abs(x["ts"] - (now_ts - 1800)))
        if prev_30["oi"] > 0 and abs(prev_30["ts"] - (now_ts - 1800)) < 3600:
            oi_change_30m = round((cur_oi - prev_30["oi"]) / prev_30["oi"] * 100, 2)
        prev_60 = min(hist, key=lambda x: abs(x["ts"] - (now_ts - 3600)))
        if prev_60["oi"] > 0 and abs(prev_60["ts"] - (now_ts - 3600)) < 5400:
            oi_change_1h = round((cur_oi - prev_60["oi"]) / prev_60["oi"] * 100, 2)
    hist.append({"ts": now_ts, "oi": cur_oi})
    state["oi_history"][symbol] = hist[-24:]
    return oi_change_30m, oi_change_1h

def update_funding(state, symbol, cur_funding):
    hist = list(state["funding_history"].get(symbol, []))
    try:
        fh = EX.fetch_funding_rate_history(symbol, limit=50)
        rates = [float(x.get("fundingRate", 0)) for x in fh if x.get("fundingRate") is not None]
        if rates:
            hist = rates[-80:]
    except Exception:
        pass
    percentile = None
    if cur_funding is not None:
        base = hist if hist else [cur_funding]
        arr = np.array(base)
        percentile = round(float(np.mean(arr <= cur_funding) * 100), 1)
        hist.append(float(cur_funding))
        hist = hist[-100:]
    state["funding_history"][symbol] = hist
    return percentile

def get_fear_greed():
    try:
        r = requests.get("https://api.alternative.me/fng/?limit=1", timeout=10)
        d = r.json()["data"][0]
        return {"value": int(d["value"]), "classification": d.get("value_classification")}
    except Exception:
        return None

def get_btc_dominance():
    try:
        r = requests.get("https://api.coingecko.com/api/v3/global", timeout=10)
        d = r.json()["data"]
        return round(float(d["market_cap_percentage"]["btc"]), 2)
    except Exception:
        return None

def get_btc_regime():
    try:
        d1 = fetch("BTCUSDT", "1d", 100)
        h4 = fetch("BTCUSDT", "4h", 100)
        b1 = get_bias(d1, 3, 3)
        b4 = get_bias(h4, 3, 3)
        if b1 == "bearish" and b4 == "bearish":
            return "bearish"
        if b1 == "bullish" and b4 == "bullish":
            return "bullish"
        return "neutral"
    except Exception:
        return "neutral"

# ---------- СЕССИИ / НОВОСТИ ----------

def session_info(now_utc):
    h = now_utc.hour
    wd = now_utc.weekday()
    if wd >= 5:
        sess = "weekend"
    elif 12 <= h < 16:
        sess = "prime"
    elif 8 <= h < 12:
        sess = "london"
    elif 16 <= h < 22:
        sess = "ny"
    elif 0 <= h < 8:
        sess = "asia"
    else:
        sess = "late"
    quiet = h in QUIET_HOURS_UTC
    weekend_blocked = BLOCK_WEEKENDS and wd >= 5
    return sess, quiet, weekend_blocked

def in_news_blackout(now_utc):
    for tok in NEWS_BLACKOUT_UTC:
        try:
            if "T" in tok:
                dt = datetime.fromisoformat(tok).replace(tzinfo=timezone.utc)
            else:
                hh, mm = [int(x) for x in tok.split(":")]
                dt = now_utc.replace(hour=hh, minute=mm, second=0, microsecond=0)
            if dt - timedelta(minutes=NEWS_BEFORE_MIN) <= now_utc <= dt + timedelta(minutes=NEWS_AFTER_MIN):
                return True, tok
        except Exception:
            continue
    return False, None

# ---------- TELEGRAM КОМАНДЫ ----------

def poll_telegram(state):
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        return
    try:
        offset = state.get("tg_offset")
        url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/getUpdates"
        if offset is None:
            r = requests.get(url, params={"offset": -1}, timeout=10)
            data = r.json()
            res = data.get("result", [])
            if res:
                state["tg_offset"] = res[-1]["update_id"] + 1
            return
        r = requests.get(url, params={"offset": offset, "timeout": 0}, timeout=15)
        data = r.json()
        if not data.get("ok"):
            return
        for upd in data.get("result", []):
            state["tg_offset"] = upd["update_id"] + 1
            msg = upd.get("message") or upd.get("edited_message")
            if not msg:
                continue
            chat_id = str(msg.get("chat", {}).get("id"))
            if chat_id != str(TG_CHAT_ID):
                continue
            text = (msg.get("text") or "").strip().lower()
            if text.startswith("/status"):
                send_tg(status_text(state))
            elif text.startswith("/stats"):
                send_tg(stats_text(state))
            elif text.startswith("/pause"):
                state["paused"] = True
                send_tg("⏸ Пауза включена. Напиши /resume, чтобы возобновить.")
            elif text.startswith("/resume"):
                state["paused"] = False
                send_tg("▶️ Работа возобновлена.")
            elif text.startswith("/start"):
                send_tg("Бот SMC активен. Команды: /status /stats /pause /resume")
    except Exception as e:
        print("poll_telegram error:", e)

def status_text(state):
    last = state.get("last_run_utc") or "—"
    paused = state.get("paused", False)
    opens = list(state.get("open_signals", {}).keys())
    lines = [
        "🔎 Статус",
        f"Последний запуск: {last}",
        f"Пауза: {'да' if paused else 'нет'}",
        f"Лимиты: {MAX_SIGNALS_PER_RUN}/запуск, {MAX_SIGNALS_PER_DAY}/день, MIN_SCORE {MIN_SCORE}, MIN_RR {MIN_RR}",
        f"Открытые: {', '.join(opens) if opens else 'нет'}",
        f"Ошибок подряд: {state.get('consecutive_failures', 0)}",
    ]
    return "\n".join(lines)

def stats_text(state):
    st = state.get("stats", {})
    closed = st.get("closed_total", 0)
    wins = st.get("wins", 0)
    wr = round(wins / closed * 100, 1) if closed else 0.0
    lines = [
        "📊 Статистика сигналов",
        f"Отправлено всего: {st.get('total_signals', 0)}",
        f"Закрыто: {closed} | Wins: {wins} | Losses: {st.get('losses', 0)} | Timeouts: {st.get('timeouts', 0)}",
        f"Винрейт: {wr}% | TP1: {st.get('tp1_hits', 0)} | TP2: {st.get('tp2_hits', 0)}",
        f"Открытых сейчас: {len(state.get('open_signals', {}))}",
    ]
    by = st.get("by_strategy", {})
    for k, v in by.items():
        lines.append(f"• {k}: W{v.get('wins',0)}/L{v.get('losses',0)}/T{v.get('timeouts',0)} (TP1 {v.get('tp1',0)}, TP2 {v.get('tp2',0)})")
    return "\n".join(lines)

def daily_summary_text(state, now_utc):
    today = now_utc.strftime("%Y-%m-%d")
    sent_today = state.get("daily_counts", {}).get(today, 0)
    st = state.get("stats", {})
    closed = st.get("closed_total", 0)
    wins = st.get("wins", 0)
    wr = round(wins / closed * 100, 1) if closed else 0.0
    lines = [
        f"🗓 Сводка за {today}",
        f"Сегодня сигналов: {sent_today}/{MAX_SIGNALS_PER_DAY}",
        f"Всего закрыто: {closed}, винрейт {wr}%",
        f"Открытых сделок: {len(state.get('open_signals', {}))}",
    ]
    near = state.get("near_misses", {})
    if near:
        top = sorted(near.items(), key=lambda kv: kv[1].get("score", 0), reverse=True)[:3]
        lines.append("Близко к порогу:")
        for sym, info in top:
            lines.append(f"• {sym}: score {info.get('score')}")
    return "\n".join(lines)

# ---------- ОБНОВЛЕНИЕ ОТКРЫТЫХ СИГНАЛОВ (п.1) ----------

def update_open_signals(state, now_utc):
    for sym in list(state.get("open_signals", {}).keys()):
        sig = state["open_signals"][sym]
        try:
            df = fetch(sym, "15m", 500)
        except Exception as e:
            print(f"{sym} open-signal fetch error:", e)
            continue
        ts_sent_ms = int(sig["ts_sent"]) * 1000
        sub = df[df["ts"] >= ts_sent_ms]
        if len(sub) == 0:
            continue

        action = sig["action"]
        entry = sig["entry"]; stop = sig["stop"]
        tp1 = sig["tp1"]; tp2 = sig.get("tp2") or tp1
        highs = sub["high"].values
        lows = sub["low"].values
        tss = sub["ts"].values

        tp1_hit = bool(sig.get("tp1_hit", False))
        result = None
        result_idx = None

        for i in range(len(sub)):
            hi = float(highs[i]); lo = float(lows[i])
            if action == "buy":
                if lo <= stop:
                    result = "STOP" if not tp1_hit else "STOP_AFTER_TP1"
                    result_idx = i
                    break
                if hi >= tp2:
                    if not tp1_hit:
                        tp1_hit = True
                        sig["tp1_hit"] = True
                        sig["tp1_hit_ts"] = int(tss[i] // 1000)
                        state["stats"]["tp1_hits"] = state["stats"].get("tp1_hits", 0) + 1
                        send_tg(f"🎯 {sym}: TP1 {tp1} достигнут (частично фиксируем)")
                    result = "TP2"
                    result_idx = i
                    break
                if hi >= tp1 and not tp1_hit:
                    tp1_hit = True
                    sig["tp1_hit"] = True
                    sig["tp1_hit_ts"] = int(tss[i] // 1000)
                    state["stats"]["tp1_hits"] = state["stats"].get("tp1_hits", 0) + 1
                    send_tg(f"🎯 {sym}: TP1 {tp1} достигнут (частично фиксируем)")
            else:
                if hi >= stop:
                    result = "STOP" if not tp1_hit else "STOP_AFTER_TP1"
                    result_idx = i
                    break
                if lo <= tp2:
                    if not tp1_hit:
                        tp1_hit = True
                        sig["tp1_hit"] = True
                        sig["tp1_hit_ts"] = int(tss[i] // 1000)
                        state["stats"]["tp1_hits"] = state["stats"].get("tp1_hits", 0) + 1
                        send_tg(f"🎯 {sym}: TP1 {tp1} достигнут (частично фиксируем)")
                    result = "TP2"
                    result_idx = i
                    break
                if lo <= tp1 and not tp1_hit:
                    tp1_hit = True
                    sig["tp1_hit"] = True
                    sig["tp1_hit_ts"] = int(tss[i] // 1000)
                    state["stats"]["tp1_hits"] = state["stats"].get("tp1_hits", 0) + 1
                    send_tg(f"🎯 {sym}: TP1 {tp1} достигнут (частично фиксируем)")

        if action == "buy":
            max_fav = (float(sub["high"].max()) - entry) / entry * 100
            max_adv = (entry - float(sub["low"].min())) / entry * 100
        else:
            max_fav = (entry - float(sub["low"].min())) / entry * 100
            max_adv = (float(sub["high"].max()) - entry) / entry * 100

        sig["mfe_pct"] = round(max(float(sig.get("mfe_pct", 0.0)), float(max_fav)), 2)
        sig["mae_pct"] = round(max(float(sig.get("mae_pct", 0.0)), float(max_adv)), 2)

        age_hours = (now_utc.timestamp() - sig["ts_sent"]) / 3600.0
        if result is None and age_hours >= TIME_STOP_HOURS:
            result = "TIMEOUT"
            result_idx = len(sub) - 1

        if result:
            ts_closed = int(tss[result_idx] // 1000) if result_idx is not None and result_idx < len(tss) else int(now_utc.timestamp())
            hours_to_res = round((ts_closed - sig["ts_sent"]) / 3600.0, 2)

            row = {
                "ts_sent": sig.get("ts_sent_iso"),
                "ts_closed": datetime.fromtimestamp(ts_closed, tz=timezone.utc).isoformat(),
                "symbol": sym,
                "strategy": sig.get("strategy"),
                "action": action,
                "entry": entry,
                "stop": stop,
                "tp1": tp1,
                "tp2": tp2,
                "score": sig.get("score"),
                "result": result,
                "tp1_hit": tp1_hit,
                "hours_to_result": hours_to_res,
                "mfe_pct": sig["mfe_pct"],
                "mae_pct": sig["mae_pct"],
            }
            write_result_row(row)

            st = state["stats"]
            st["closed_total"] = st.get("closed_total", 0) + 1
            if tp1_hit:
                st["wins"] = st.get("wins", 0) + 1
            elif result == "STOP":
                st["losses"] = st.get("losses", 0) + 1
            else:
                st["timeouts"] = st.get("timeouts", 0) + 1
            if result == "TP2":
                st["tp2_hits"] = st.get("tp2_hits", 0) + 1

            by = st.setdefault("by_strategy", {})
            bs = by.setdefault(sig.get("strategy", "Unknown"), {"wins": 0, "losses": 0, "timeouts": 0, "tp1": 0, "tp2": 0})
            if tp1_hit:
                bs["wins"] += 1
                bs["tp1"] += 1
            elif result == "STOP":
                bs["losses"] += 1
            else:
                bs["timeouts"] += 1
            if result == "TP2":
                bs["tp2"] += 1

            send_tg(
                f"📌 Результат: {sym} {action} → {result} "
                f"({hours_to_res}ч, MFE {sig['mfe_pct']}%, MAE {sig['mae_pct']}%)"
            )
            del state["open_signals"][sym]

# ---------- БЭКАПЫ / HEARTBEAT ----------

def backup_if_needed(state, now_utc):
    today = now_utc.strftime("%Y-%m-%d")
    if state.get("last_backup_date") == today:
        return
    try:
        os.makedirs(BACKUP_DIR, exist_ok=True)
        for fname in ("state.json", "signals_log.csv", "results_log.csv"):
            src = os.path.join("/root", fname)
            if os.path.exists(src):
                dst = os.path.join(BACKUP_DIR, f"{fname}.{today}")
                try:
                    shutil.copy2(src, dst)
                except Exception as e:
                    print("backup copy error:", e)
        cutoff = time.time() - 7 * 24 * 3600
        for f in os.listdir(BACKUP_DIR):
            p = os.path.join(BACKUP_DIR, f)
            try:
                if os.path.getmtime(p) < cutoff:
                    os.remove(p)
            except Exception:
                pass
        state["last_backup_date"] = today
    except Exception as e:
        print("backup error:", e)

# ---------- MAIN ----------

def main():
    now_utc = datetime.now(timezone.utc)
    now_ts = int(now_utc.timestamp())
    today_key = now_utc.strftime("%Y-%m-%d")

    state = load_state()

    # 1. Команды Telegram (даже в паузе/тихие часы)
    poll_telegram(state)

    if state.get("paused"):
        print("PAUSED")
        save_state(state)
        return

    # 2. Бэкапы раз в сутки
    backup_if_needed(state, now_utc)

    sess, quiet_now, weekend_blocked = session_info(now_utc)
    news_block, news_tok = in_news_blackout(now_utc)
    if quiet_now or weekend_blocked or news_block:
        print(f"SKIP RUN: quiet={quiet_now}, weekend={weekend_blocked}, news={news_tok}")
        save_state(state)
        return

    # 3. Heartbeat / дневная сводка
    if state.get("last_heartbeat_date") != today_key and now_utc.hour >= HEARTBEAT_HOUR_UTC:
        send_tg(daily_summary_text(state, now_utc))
        state["last_heartbeat_date"] = today_key

    # 4. Обновление открытых сигналов
    update_open_signals(state, now_utc)

    # 5. Рыночные фильтры (один раз на запуск)
    btc_regime = get_btc_regime()
    fear_greed = get_fear_greed()
    btc_dom = get_btc_dominance()

    try:
        df_btc = fetch("BTCUSDT", "15m", 80)
        btc_ret = df_btc["close"].pct_change().dropna().tail(30).values
    except Exception:
        btc_ret = None

    monday = (now_utc - timedelta(days=now_utc.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    monday_ms = int(monday.timestamp() * 1000)

    candidates = []
    errors_count = 0
    near_alert_sent_this_run = False

    for SYMBOL in SYMBOLS:
        try:
            df1M = fetch_tf(SYMBOL, "1M", 60)
            df1w = fetch_tf(SYMBOL, "1w", 100)
            df1d = fetch_tf(SYMBOL, "1d", 120)
            df12h = fetch_tf(SYMBOL, "12h", 60)
            df6h = fetch_tf(SYMBOL, "6h", 60)
            df4h = fetch_tf(SYMBOL, "4h", 150)
            df1h = fetch_tf(SYMBOL, "1h", 200)
            df15 = fetch_tf(SYMBOL, "15m", 150)

            bias_1M = get_bias(df1M, 2, 2)
            bias_1w = get_bias(df1w, 2, 2)
            bias_1d = get_bias(df1d, 3, 3)
            bias_12h = get_bias(df12h, 2, 2)
            bias_6h = get_bias(df6h, 2, 2)
            bias_4h = get_bias(df4h, 3, 3)
            bias_1h = get_bias(df1h, 3, 3)

            bias_list = [bias_1M, bias_1w, bias_1d, bias_12h, bias_6h, bias_4h, bias_1h]
            bull_count = sum(1 for b in bias_list if b == "bullish")
            bear_count = sum(1 for b in bias_list if b == "bearish")

            price = float(df15["close"].iloc[-1])
            atr15_s = atr_series(df15, 14)
            atr15 = float(atr15_s.iloc[-1])
            atr_mean = float(atr15_s.tail(50).mean())
            vol_ratio = (atr15 / atr_mean) if atr_mean > 0 else 1.0
            vol_state = "low" if vol_ratio < 0.6 else ("high" if vol_ratio > 2.5 else "normal")
            min_stop_dist = max(1.5 * atr15, price * MIN_STOP_PCT / 100.0)

            adx15 = adx_value(df15, 14)
            bbw = bb_width(df15, 20, 2)
            ema50_15 = ema(df15, 50)
            if vol_state == "high":
                regime = "high_volatility"
            elif adx15 >= 22 and price > ema50_15:
                regime = "trending_up"
            elif adx15 >= 22 and price < ema50_15:
                regime = "trending_down"
            elif bbw["squeeze"]:
                regime = "squeeze"
            else:
                regime = "ranging"

            sweep15 = detect_sweep(df15)
            bos15 = detect_bos(df15)
            fvg15 = find_fvg(df15, 40)
            sweep1h = detect_sweep(df1h)
            bos1h = detect_bos(df1h)
            fvg1h = find_fvg(df1h, 40)

            ob15 = detect_order_blocks(df15, 80)
            ob1h = detect_order_blocks(df1h, 80)
            eq15 = detect_eqh_eql(df15, 80, 0.3)
            eq1h = detect_eqh_eql(df1h, 80, 0.3)
            eqh_swept = bool(eq15["eqh_swept"] or eq1h["eqh_swept"])
            eql_swept = bool(eq15["eql_swept"] or eq1h["eql_swept"])

            bull_sweep = bool(sweep15["bull"] or sweep1h["bull"] or eql_swept)
            bear_sweep = bool(sweep15["bear"] or sweep1h["bear"] or eqh_swept)
            bull_bos = bool(bos15["bull"] or bos1h["bull"])
            bear_bos = bool(bos15["bear"] or bos1h["bear"])

            bull_fvg_zone = fvg_near_price([z for z in fvg15 + fvg1h if z["type"] == "bull"], price, atr15)
            bear_fvg_zone = fvg_near_price([z for z in fvg15 + fvg1h if z["type"] == "bear"], price, atr15)
            bull_ob_zone = zone_near_price(ob15["bull"][-4:] + ob1h["bull"][-4:], price, atr15)
            bear_ob_zone = zone_near_price(ob15["bear"][-4:] + ob1h["bear"][-4:], price, atr15)
            bull_fvg = bull_fvg_zone is not None
            bear_fvg = bear_fvg_zone is not None
            bull_ob = bull_ob_zone is not None
            bear_ob = bear_ob_zone is not None
            smc_bull_ready = bull_sweep and bull_bos and (bull_fvg or bull_ob)
            smc_bear_ready = bear_sweep and bear_bos and (bear_fvg or bear_ob)

            vol15 = float(df15["volume"].iloc[-1])
            avg_vol15 = avg_volume(df15, 20)
            rsi15_s = rsi_series(df15, 14)
            rsi15 = round(float(rsi15_s.iloc[-1]), 2)
            rsi1h_s = rsi_series(df1h, 14)
            rsi1h = round(float(rsi1h_s.iloc[-1]), 2)
            rsi4h_s = rsi_series(df4h, 14)
            div1h = detect_rsi_divergence(df1h, rsi1h_s, 60, 3)
            div4h = detect_rsi_divergence(df4h, rsi4h_s, 60, 3)

            vwap15 = rolling_vwap(df15, 96)
            weekly_vwap = anchored_vwap(df1h, monday_ms)

            funding = get_funding(SYMBOL)
            oi_cur = get_oi(SYMBOL)
            oi_chg_30m, oi_chg_1h = update_oi(state, SYMBOL, oi_cur)
            funding_pctl = update_funding(state, SYMBOL, funding)
            funding_extreme = bool(
                funding is not None and (
                    abs(funding) >= 0.0005 or
                    (funding_pctl is not None and (funding_pctl >= 95 or funding_pctl <= 5))
                )
            )

            daily_open = round(float(df1d["open"].iloc[-1]), 8) if len(df1d) else None
            weekly_open = round(float(df1w["open"].iloc[-1]), 8) if len(df1w) else None
            near_daily_open = bool(daily_open is not None and abs(price - daily_open) <= max(1.5 * atr15, price * 0.015))
            near_weekly_open = bool(weekly_open is not None and abs(price - weekly_open) <= max(2.0 * atr15, price * 0.02))

            fib = fib_levels(df1h)
            fib_zone = None
            if fib:
                if bias_1h == "bullish":
                    fib_zone = fib["bull_zone"]
                elif bias_1h == "bearish":
                    fib_zone = fib["bear_zone"]
            fib_near = bool(fib_zone and fib_zone[0] - atr15 <= price <= fib_zone[1] + atr15)

            vp = volume_profile(df1h, 24)
            session_hl = session_hl(df15, now_utc)
            retest = breakout_retest(df15, atr15)

            corr = None
            ret15 = None
            if len(df15) > 35:
                ret15 = df15["close"].pct_change().dropna().tail(30).values.tolist()
            if btc_ret is not None and ret15 is not None and len(btc_ret) == len(ret15):
                if SYMBOL == "BTCUSDT":
                    corr = 1.0
                else:
                    try:
                        cval = float(np.corrcoef(np.array(ret15), np.array(btc_ret))[0, 1])
                        corr = round(cval, 2) if not math.isnan(cval) else None
                    except Exception:
                        corr = None

            h15, l15 = swings(df15, 3, 3)
            context = {
                "symbol": SYMBOL,
                "price": price,
                "bias_1M": bias_1M, "bias_1w": bias_1w, "bias_1d": bias_1d,
                "bias_12h": bias_12h, "bias_6h": bias_6h, "bias_4h": bias_4h, "bias_1h": bias_1h,
                "confluence": {"bull_count": bull_count, "bear_count": bear_count},
                "regime": regime,
                "adx_15m": adx15,
                "bb_width_ratio": bbw["ratio"],
                "bb_squeeze": bbw["squeeze"],
                "atr_15m": round(atr15, 8),
                "min_stop_pct": MIN_STOP_PCT,
                "min_stop_dist": round(min_stop_dist, 8),
                "volatility_state": vol_state,
                "vol_ratio_15m": round(vol15 / avg_vol15, 2) if avg_vol15 > 0 else 0,
                "vwap_15m_24h": vwap15,
                "weekly_vwap": weekly_vwap,
                "ema20_15m": ema(df15, 20),
                "ema50_15m": ema50_15,
                "rsi_15m": rsi15, "rsi_1h": rsi1h,
                "rsi_div_1h": div1h, "rsi_div_4h": div4h,
                "macd_15m": macd(df15), "macd_1h": macd(df1h),
                "ema20_1h": ema(df1h, 20), "ema50_1h": ema(df1h, 50),
                "funding_rate": funding,
                "funding_percentile": funding_pctl,
                "funding_extreme": funding_extreme,
                "open_interest": oi_cur,
                "oi_change_30m_pct": oi_chg_30m,
                "oi_change_1h_pct": oi_chg_1h,
                "btc_corr_15m": corr,
                "btc_regime": btc_regime,
                "fear_greed": fear_greed,
                "btc_dominance": btc_dom,
                "session": sess,
                "is_prime_session": sess == "prime",
                "daily_open": daily_open,
                "weekly_open": weekly_open,
                "near_daily_open": near_daily_open,
                "near_weekly_open": near_weekly_open,
                "fib_zone_1h": fib_zone,
                "fib_near": fib_near,
                "volume_profile_1h": vp,
                "session_hl": session_hl,
                "breakout_retest": retest,
                "smc_flags": {
                    "bull_sweep": bull_sweep, "bear_sweep": bear_sweep,
                    "bull_bos_choch": bull_bos, "bear_bos_choch": bear_bos,
                    "bull_fvg_near": bull_fvg, "bear_fvg_near": bear_fvg,
                    "bull_ob_near": bull_ob, "bear_ob_near": bear_ob,
                    "eqh_swept": eqh_swept, "eql_swept": eql_swept,
                    "smc_bull_ready": smc_bull_ready, "smc_bear_ready": smc_bear_ready,
                },
                "smc_15m": {
                    "sweep": sweep15, "bos": bos15, "fvg": fvg15[-4:],
                    "ob_bull": ob15["bull"][-4:], "ob_bear": ob15["bear"][-4:],
                    "eqh": eq15["eqh"][-2:], "eql": eq15["eql"][-2:],
                },
                "smc_1h": {
                    "sweep": sweep1h, "bos": bos1h, "fvg": fvg1h[-4:],
                    "ob_bull": ob1h["bull"][-4:], "ob_bear": ob1h["bear"][-4:],
                    "eqh": eq1h["eqh"][-2:], "eql": eq1h["eql"][-2:],
                },
                "swings_15m": {
                    "highs": [round(float(x), 8) for x in h15[-3:]],
                    "lows": [round(float(x), 8) for x in l15[-3:]],
                },
                "last_candles_15m": df15[["open", "high", "low", "close", "volume"]].tail(15).to_dict(orient="records"),
            }

            prompt = f"""
Ты swing/intraday аналитик. СКАЛЬПИНГ ЗАПРЕЩЁН. Горизонт: от 1 часа до нескольких дней.

СТРАТЕГИИ:
1) SMC — строго требует Liquidity Sweep (включая sweep EQH/EQL) + BOS/CHoCH + FVG или Order Block рядом с ценой.
   Для buy: smc_flags.smc_bull_ready=true; для sell: smc_flags.smc_bear_ready=true.
2) TrendPullback — тренд 1D/4H + откат на 1H/15m к EMA20/50 + разворотная структура. В ranging не входить.
3) Breakout — пробой swing high/low 1H/15m + объём > 1.5x + удержание. Предпочтительно breakout_retest.bull/bear = true. В ranging запрещён.

ФИЛЬТРЫ:
- 1D/4H тренд против → запрет (код блокирует).
- 1M+1W оба против и score<85 → wait.
- Confluence: если bull_count>=5, не шорти; если bear_count>=5, не лонгуй (score<85 → блок).
- BTC regime: btc_regime=bearish → не покупай альты (score<85); bullish → не шорти.
- Fear&Greed: >=80 → осторожно с buy; <=20 → осторожно с sell (score<85).
- Funding extreme / OI резкий рост → осторожно.
- Volume Profile: вход у POC/VAH/VAL даёт конфлюэнс; weekly_vwap и сессионные H/L — тоже.
- Fib 0.618-0.786, Daily/Weekly Open, EMA20/50, VWAP — конфлюэнс повышает score.
- Session prime (12-16 UTC) — приоритет.
- Стоп за экстремум и не ближе min_stop_dist (= max(1.5*atr_15m, {MIN_STOP_PCT}% цены)).
- R:R до TP1 минимум {MIN_RR}. TP2 — следующий уровень или 2×TP1.
- score 0-100; если < {MIN_SCORE} — wait.

Верни ТОЛЬКО JSON без markdown:
{{"action":"buy|sell|wait","strategy":"SMC|TrendPullback|Breakout|wait","entry":0,"stop":0,"tp1":0,"tp2":0,"score":0,"reason":""}}

Данные: {json.dumps(context)}
"""

            r = requests.post(
                LLM_URL,
                headers={"Authorization": f"Bearer {LLM_API_KEY}", "Content-Type": "application/json"},
                json={
                    "model": LLM_MODEL,
                    "messages": [{"role": "user", "content": prompt}],
                    "temperature": 0.1,
                },
                timeout=60,
            )
            text = r.json()["choices"][0]["message"]["content"]
            text = text.replace("```json", "").replace("```", "").strip()
            sig = json.loads(text)

            action = sig.get("action")
            strategy = sig.get("strategy", "wait")
            score = int(sig.get("score", 0))

            # near-miss tracking
            if action not in ("buy", "sell") and score >= MIN_SCORE - 10:
                state.setdefault("near_misses", {})[SYMBOL] = {
                    "score": score, "ts": now_ts, "regime": regime
                }
                if (
                    not near_alert_sent_this_run
                    and score >= MIN_SCORE - NEAR_ALERT_MARGIN
                    and now_ts - int(state.get("last_near_alert", {}).get(SYMBOL, 0)) >= NEAR_ALERT_MIN_GAP * 60
                ):
                    send_tg(
                        f"⏳ {SYMBOL}: score {score} (порог {MIN_SCORE}) — почти готов, режим {regime}"
                    )
                    state.setdefault("last_near_alert", {})[SYMBOL] = now_ts
                    near_alert_sent_this_run = True

            if action in ("buy", "sell") and score >= MIN_SCORE:
                try:
                    entry = float(sig["entry"])
                    stop = float(sig["stop"])
                    tp1 = float(sig["tp1"])
                    tp2 = float(sig.get("tp2", tp1) or tp1)
                except Exception:
                    print(f"{SYMBOL}: bad levels")
                    continue

                stop_pct = abs(entry - stop) / entry * 100 if entry > 0 else 0
                rr = abs(tp1 - entry) / abs(entry - stop) if abs(entry - stop) > 0 else 0

                base_row = {
                    "ts_utc": now_utc.isoformat(),
                    "symbol": SYMBOL,
                    "status": "",
                    "strategy": strategy,
                    "action": action,
                    "entry": entry,
                    "stop": stop,
                    "tp1": tp1,
                    "tp2": tp2,
                    "rr": round(rr, 2),
                    "score": score,
                    "stop_pct": round(stop_pct, 2),
                    "regime": regime,
                    "session": sess,
                    "1M": bias_1M, "1W": bias_1w, "1D": bias_1d,
                    "12H": bias_12h, "6H": bias_6h, "4H": bias_4h, "1H": bias_1h,
                    "smc_bull": smc_bull_ready,
                    "smc_bear": smc_bear_ready,
                    "funding": funding,
                    "oi_change_30m": oi_chg_30m,
                    "fib_near": fib_near,
                    "reason": str(sig.get("reason", ""))[:300],
                }

                def reject(code):
                    row = dict(base_row)
                    row["status"] = code
                    write_log_row(row)
                    print(f"{SYMBOL}: blocked {code}")

                if SYMBOL in state.get("open_signals", {}):
                    reject("BLOCKED_OPEN_POSITION")
                    continue
                if abs(entry - price) / price > 0.03:
                    reject("BLOCKED_ENTRY_FAR")
                    continue
                if (bias_1d == "bullish" and action == "sell") or (bias_1d == "bearish" and action == "buy"):
                    reject("BLOCKED_1D")
                    continue
                if (bias_4h == "bullish" and action == "sell") or (bias_4h == "bearish" and action == "buy"):
                    reject("BLOCKED_4H")
                    continue

                macro_oppose = (
                    (bias_1M == "bullish" and bias_1w == "bullish" and action == "sell") or
                    (bias_1M == "bearish" and bias_1w == "bearish" and action == "buy")
                )
                if macro_oppose and score < 85:
                    reject("BLOCKED_MACRO_1M_1W")
                    continue

                if (action == "buy" and bull_count >= 5 and bear_count >= 5):
                    pass
                if action == "buy" and bear_count >= 5 and score < 85:
                    reject("BLOCKED_CONFLUENCE_BEAR")
                    continue
                if action == "sell" and bull_count >= 5 and score < 85:
                    reject("BLOCKED_CONFLUENCE_BULL")
                    continue

                if btc_regime == "bearish" and action == "buy" and score < 85:
                    reject("BLOCKED_BTC_BEARISH")
                    continue
                if btc_regime == "bullish" and action == "sell" and score < 85:
                    reject("BLOCKED_BTC_BULLISH")
                    continue

                if fear_greed:
                    fg = fear_greed.get("value", 50)
                    if fg >= 80 and action == "buy" and score < 85:
                        reject("BLOCKED_FEAR_GREED_HIGH")
                        continue
                    if fg <= 20 and action == "sell" and score < 85:
                        reject("BLOCKED_FEAR_GREED_LOW")
                        continue

                if (action == "buy" and div4h == "bearish") or (action == "sell" and div4h == "bullish"):
                    if score < 85:
                        reject("BLOCKED_DIV_4H")
                        continue

                if strategy == "SMC":
                    if action == "buy" and not smc_bull_ready:
                        reject("BLOCKED_SMC_MISSING_BULL")
                        continue
                    if action == "sell" and not smc_bear_ready:
                        reject("BLOCKED_SMC_MISSING_BEAR")
                        continue

                if strategy == "Breakout" and regime == "ranging":
                    reject("BLOCKED_BREAKOUT_RANGING")
                    continue
                if strategy == "Breakout" and not (retest.get("bull") if action == "buy" else retest.get("bear")) and score < 80:
                    reject("BLOCKED_BREAKOUT_NO_RETEST")
                    continue
                if strategy == "TrendPullback" and regime == "ranging" and score < 80:
                    reject("BLOCKED_PULLBACK_RANGING")
                    continue

                if funding_extreme:
                    if (action == "buy" and funding is not None and funding > 0) or (action == "sell" and funding is not None and funding < 0):
                        if score < 85:
                            reject("BLOCKED_FUNDING_EXTREME")
                            continue

                if abs(entry - stop) < min_stop_dist:
                    reject("BLOCKED_STOP_TOO_TIGHT")
                    continue
                if action == "buy" and not (stop < entry < tp1):
                    reject("BLOCKED_INVALID_LEVELS_BUY")
                    continue
                if action == "sell" and not (stop > entry > tp1):
                    reject("BLOCKED_INVALID_LEVELS_SELL")
                    continue
                if rr < MIN_RR:
                    reject(f"BLOCKED_RR_LOW_{round(rr, 2)}")
                    continue

                last_ts = int(state["last_signals"].get(SYMBOL, 0))
                if now_ts - last_ts < COOLDOWN_MIN * 60:
                    reject("BLOCKED_COOLDOWN")
                    continue

                pos = calc_position(entry, stop, ACCOUNT_SIZE, RISK_PER_TRADE_PCT, LEVERAGE)

                candidates.append({
                    "symbol": SYMBOL,
                    "score": score,
                    "strategy": strategy,
                    "action": action,
                    "entry": entry,
                    "stop": stop,
                    "tp1": tp1,
                    "tp2": tp2,
                    "rr": rr,
                    "stop_pct": stop_pct,
                    "base_row": base_row,
                    "ret15": ret15,
                    "pos": pos,
                    "context_brief": {
                        "regime": regime, "adx": adx15, "bbx": bbw["ratio"],
                        "sess": sess, "bias_1M": bias_1M, "bias_1w": bias_1w,
                        "bias_1d": bias_1d, "bias_12h": bias_12h, "bias_6h": bias_6h,
                        "bias_4h": bias_4h, "bias_1h": bias_1h,
                        "bull_sweep": bull_sweep, "bear_sweep": bear_sweep,
                        "bull_bos": bull_bos, "bear_bos": bear_bos,
                        "bull_fvg": bull_fvg, "bear_fvg": bear_fvg,
                        "bull_ob": bull_ob, "bear_ob": bear_ob,
                        "eqh_swept": eqh_swept, "eql_swept": eql_swept,
                        "vwap15": vwap15, "weekly_vwap": weekly_vwap,
                        "rsi15": rsi15, "div1h": div1h, "div4h": div4h,
                        "atr15": atr15, "min_stop_dist": min_stop_dist, "vol_state": vol_state,
                        "funding": funding, "funding_pctl": funding_pctl, "funding_extreme": funding_extreme,
                        "oi_chg_30m": oi_chg_30m, "oi_chg_1h": oi_chg_1h,
                        "daily_open": daily_open, "weekly_open": weekly_open, "fib_near": fib_near,
                        "vp": vp, "session_hl": session_hl, "retest": retest,
                        "btc_regime": btc_regime, "fear_greed": fear_greed, "btc_dom": btc_dom,
                        "corr": corr, "bull_count": bull_count, "bear_count": bear_count,
                    },
                    "reason": sig.get("reason", "")
                })
                print(f"{SYMBOL}: CANDIDATE [{strategy}] {action} score={score} rr={rr:.2f} stop={stop_pct:.2f}%")
            else:
                print(f"{SYMBOL}: No trade (action={action}, strategy={strategy}, score={score}, regime={regime})")

        except Exception as e:
            errors_count += 1
            print(f"{SYMBOL} error:", e)

    # 6. Портфельные лимиты + отправка
    try:
        if candidates:
            candidates.sort(key=lambda c: c["score"], reverse=True)
            sent_today = int(state.get("daily_counts", {}).get(today_key, 0))
            remaining_daily = max(0, MAX_SIGNALS_PER_DAY - sent_today)
            selected = []

            for cand in candidates:
                row = cand["base_row"]
                if len(selected) >= MAX_SIGNALS_PER_RUN:
                    row["status"] = "BLOCKED_MAX_PER_RUN"
                    write_log_row(row)
                    print(f"{cand['symbol']}: blocked MAX_PER_RUN")
                    continue
                if remaining_daily <= 0:
                    row["status"] = "BLOCKED_DAILY_LIMIT"
                    write_log_row(row)
                    print(f"{cand['symbol']}: blocked DAILY_LIMIT")
                    continue

                last_ts = int(state["last_signals"].get(cand["symbol"], 0))
                if now_ts - last_ts < COOLDOWN_MIN * 60:
                    row["status"] = "BLOCKED_COOLDOWN"
                    write_log_row(row)
                    print(f"{cand['symbol']}: blocked COOLDOWN")
                    continue

                if cand["symbol"] in state.get("open_signals", {}):
                    row["status"] = "BLOCKED_OPEN_POSITION"
                    write_log_row(row)
                    print(f"{cand['symbol']}: blocked OPEN_POSITION")
                    continue

                corr_block = None
                if cand.get("ret15") and selected:
                    for sel in selected:
                        if sel.get("ret15") and len(sel["ret15"]) == len(cand["ret15"]):
                            try:
                                cval = float(np.corrcoef(np.array(cand["ret15"]), np.array(sel["ret15"]))[0, 1])
                                if not math.isnan(cval) and abs(cval) > MAX_CANDIDATE_CORR:
                                    corr_block = f"BLOCKED_CORR_{sel['symbol']}_{round(cval, 2)}"
                                    break
                            except Exception:
                                pass
                if corr_block:
                    row["status"] = corr_block
                    write_log_row(row)
                    print(f"{cand['symbol']}: blocked {corr_block}")
                    continue

                # Сообщения
                cb = cand["context_brief"]
                pos = cand["pos"]
                action = cand["action"]
                emoji = "🟢" if action == "buy" else "🔴"
                short_msg = (
                    f"{emoji} {cand['symbol']} {action.upper()} [{cand['strategy']}] score {cand['score']}\n"
                    f"Entry {cand['entry']} | Stop {cand['stop']} (-{cand['stop_pct']:.2f}%) | "
                    f"TP1 {cand['tp1']} | TP2 {cand['tp2']} | RR {cand['rr']:.2f}"
                )
                if pos:
                    short_msg += (
                        f"\nPos ≈ {pos['qty']} монет (${pos['notional']}) | "
                        f"Risk ${pos['risk_usd']} ({RISK_PER_TRADE_PCT}%) | Margin @{LEVERAGE}x ${pos['margin']}"
                    )

                bull_side = action == "buy"
                vp = cb.get("vp") or {}
                shl = cb.get("session_hl") or {}
                retest = cb.get("retest") or {}
                full_msg = (
                    f"{cand['symbol']}\n"
                    f"Strategy: {cand['strategy']}\n"
                    f"Action: {action}\n"
                    f"Entry: {cand['entry']}\n"
                    f"Stop: {cand['stop']} ({cand['stop_pct']:.2f}%)\n"
                    f"TP1: {cand['tp1']}\n"
                    f"TP2: {cand['tp2']}\n"
                    f"RR: {cand['rr']:.2f} | Score: {cand['score']}\n"
                    f"1M: {cb['bias_1M']} | 1W: {cb['bias_1w']} | 1D: {cb['bias_1d']}\n"
                    f"12H: {cb['bias_12h']} | 6H: {cb['bias_6h']} | 4H: {cb['bias_4h']} | 1H: {cb['bias_1h']}\n"
                    f"Confluence: bull {cb['bull_count']} / bear {cb['bear_count']}\n"
                    f"Regime: {cb['regime']} (ADX {cb['adx']}, BBx {cb['bbx']}) | Session: {cb['sess']}\n"
                    f"SMC: sweep={cb['bull_sweep'] if bull_side else cb['bear_sweep']}, "
                    f"BOS={cb['bull_bos'] if bull_side else cb['bear_bos']}, "
                    f"FVG={cb['bull_fvg'] if bull_side else cb['bear_fvg']}, "
                    f"OB={cb['bull_ob'] if bull_side else cb['bear_ob']}, "
                    f"EQHsweep={cb['eqh_swept']}, EQLsweep={cb['eql_swept']}\n"
                    f"Retest: bull={retest.get('bull')}, bear={retest.get('bear')}\n"
                    f"VWAP15: {cb['vwap15']} | WeeklyVWAP: {cb['weekly_vwap']} | RSI15: {cb['rsi15']} | Div1H: {cb['div1h']} | Div4H: {cb['div4h']}\n"
                    f"VP: POC {vp.get('poc')} VAH {vp.get('vah')} VAL {vp.get('val')} pos {vp.get('position')}\n"
                    f"Session H/L: asia {shl.get('asia')} london {shl.get('london')}\n"
                    f"ATR15: {cb['atr15']:.6f} | MinStop: {cb['min_stop_dist']:.6f} | Vol: {cb['vol_state']}\n"
                    f"Funding: {cb['funding']} (pctl {cb['funding_pctl']}%, extreme={cb['funding_extreme']}) | "
                    f"OI30m: {cb['oi_chg_30m']}% | OI1h: {cb['oi_chg_1h']}%\n"
                    f"BTC: {cb['btc_regime']} | F&G: {cb['fear_greed']} | Dom: {cb['btc_dom']} | Corr: {cb['corr']}\n"
                    f"DailyOpen: {cb['daily_open']} | WeeklyOpen: {cb['weekly_open']} | FibNear: {cb['fib_near']}\n"
                    f"Reason: {cand['reason']}\n"
                    f"Plan: 50% at TP1 -> SL to BE; rest to TP2/trailing EMA20 1H; time-stop {TIME_STOP_HOURS}h."
                )

                send_tg_pair(short_msg, full_msg)

                row["status"] = "SENT"
                write_log_row(row)
                state["last_signals"][cand["symbol"]] = now_ts
                state["daily_counts"][today_key] = int(state["daily_counts"].get(today_key, 0)) + 1
                remaining_daily -= 1
                selected.append(cand)

                # open_signals
                state["open_signals"][cand["symbol"]] = {
                    "action": action,
                    "entry": cand["entry"],
                    "stop": cand["stop"],
                    "tp1": cand["tp1"],
                    "tp2": cand["tp2"],
                    "strategy": cand["strategy"],
                    "score": cand["score"],
                    "ts_sent": now_ts,
                    "ts_sent_iso": now_utc.isoformat(),
                    "mfe_pct": 0.0,
                    "mae_pct": 0.0,
                    "tp1_hit": False,
                }
                state["stats"]["total_signals"] = state["stats"].get("total_signals", 0) + 1

                print(f"{cand['symbol']}: SENT score={cand['score']} strategy={cand['strategy']}")

        # чистка старых near_misses
        nm = state.get("near_misses", {})
        state["near_misses"] = {k: v for k, v in nm.items() if now_ts - int(v.get("ts", 0)) < 24 * 3600}

        # ошибки подряд
        if errors_count >= len(SYMBOLS) and len(SYMBOLS) > 0:
            state["consecutive_failures"] = state.get("consecutive_failures", 0) + 1
            if state["consecutive_failures"] >= 3:
                send_tg(f"⚠️ Бот: 3 запуска подряд с ошибками по всем монетам. Проверь лог.")
                state["consecutive_failures"] = 0
        else:
            state["consecutive_failures"] = 0

        cutoff = (now_utc - timedelta(days=7)).strftime("%Y-%m-%d")
        state["daily_counts"] = {k: v for k, v in state["daily_counts"].items() if k >= cutoff}

        state["last_run_utc"] = now_utc.isoformat()
        save_state(state)
    except Exception as e:
        print("portfolio error:", e)
        save_state(state)

if __name__ == "__main__":
    main()