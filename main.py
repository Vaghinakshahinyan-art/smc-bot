#!/usr/bin/env python3
"""Сигналы Bybit USDT perpetual. Без ордеров. По умолчанию автономная демонстрация."""

import argparse
import csv
import json
import math
import os
import random
import re
import shutil
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit

import ccxt
import numpy as np
import pandas as pd
import requests

UTC = timezone.utc
HERE = Path(__file__).resolve().parent
DATA = Path(os.getenv("DATA_DIR", str(HERE / "smc_data"))).expanduser().resolve()
TOKEN = os.getenv("TG_BOT_TOKEN", "").strip()
CHAT = os.getenv("TG_CHAT_ID", "").strip()
ADMIN = os.getenv("TG_ADMIN_ID", "").strip()
API_KEY = os.getenv("LLM_API_KEY", "").strip()
LLM_URL = os.getenv("LLM_URL", "https://api.deepseek.com/chat/completions").strip()
LLM_MODEL = os.getenv("LLM_MODEL", "deepseek-chat").strip()
LLM_MODEL_STRONG = os.getenv("LLM_MODEL_STRONG", "deepseek-reasoner").strip()
if not LLM_MODEL_STRONG:
    LLM_MODEL_STRONG = LLM_MODEL
STRONG_MAX_PER_RUN = int(os.getenv("STRONG_MAX_PER_RUN", "3"))
LLM_RETRY_ATTEMPTS = max(1, int(os.getenv("LLM_RETRY_ATTEMPTS", "3")))
LLM_TIMEOUT_S = int(os.getenv("LLM_TIMEOUT_S", "60"))
STRONG_TIMEOUT_S = int(os.getenv("STRONG_TIMEOUT_S", "180"))
LLM_MAX_TOKENS = int(os.getenv("LLM_MAX_TOKENS", "1200"))
STRONG_MAX_TOKENS = int(os.getenv("STRONG_MAX_TOKENS", "8192"))
DEFAULT_SYMBOLS = "MNTUSDT,RIVERUSDT,ZROUSDT,ARBUSDT,WLFIUSDT,ZECUSDT"


def values(key, default=""):
    return [x.strip() for x in os.getenv(key, default).split(",") if x.strip()]


def canonical(s):
    s = s.upper().strip().removesuffix(":USDT").replace("/", "").replace("_", "")
    if not re.fullmatch(r"[A-Z0-9]+USDT", s):
        raise ValueError("Ожидается линейный контракт вида MNTUSDT")
    return s


try:
    SYMBOLS = list(dict.fromkeys(canonical(s) for s in values("SYMBOLS", DEFAULT_SYMBOLS)))
    SYMBOLS_ERROR = None
except ValueError as exc:
    SYMBOLS = []
    SYMBOLS_ERROR = str(exc)

COOLDOWN_MIN = int(os.getenv("COOLDOWN_MIN", "240"))
COOLDOWN_AFTER_STOP_MIN = int(os.getenv("COOLDOWN_AFTER_STOP_MIN", str(COOLDOWN_MIN * 2)))
MIN_SCORE = int(os.getenv("MIN_SCORE", "70"))
MIN_RR = float(os.getenv("MIN_RR", "2.0"))
MIN_STOP_PCT = float(os.getenv("MIN_STOP_PCT", "1.2"))
MAX_SIGNALS_PER_RUN = int(os.getenv("MAX_SIGNALS_PER_RUN", "2"))
MAX_SIGNALS_PER_DAY = int(os.getenv("MAX_SIGNALS_PER_DAY", "5"))
BLOCK_WEEKENDS = os.getenv("BLOCK_WEEKENDS", "false").lower() in {"true", "yes", "1"}
QUIET_HOURS_UTC = set(map(int, values("QUIET_HOURS_UTC", "22,23,0,1,2,3")))
NEWS_BLACKOUT_UTC = values("NEWS_BLACKOUT_UTC")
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
FEE_PCT_PER_SIDE = float(os.getenv("FEE_PCT_PER_SIDE", "0.02"))
SLIPPAGE_PCT = float(os.getenv("SLIPPAGE_PCT", "0.05"))
CYCLE_MIN_SWEEP_ATR = float(os.getenv("CYCLE_MIN_SWEEP_ATR", "0.25"))
CYCLE_MIN_SWEEP_VOL = float(os.getenv("CYCLE_MIN_SWEEP_VOL", "0.8"))
CYCLE_FAKE_BOS_PENALTY = int(os.getenv("CYCLE_FAKE_BOS_PENALTY", "5"))
RS_BLOCK_THRESHOLD = float(os.getenv("RS_BLOCK_THRESHOLD", "0.5"))
# --- Новые риск-гейты ---
KILL_CONSECUTIVE_STOPS = int(os.getenv("KILL_CONSECUTIVE_STOPS", "5"))
KILL_WEEK_NET_R = float(os.getenv("KILL_WEEK_NET_R", "-8.0"))
FUNDING_HOURS_UTC = set(map(int, values("FUNDING_HOURS_UTC", "0,8,16")))
FUNDING_WINDOW_MIN = int(os.getenv("FUNDING_WINDOW_MIN", "15"))
BTC_CASCADE_PCT = float(os.getenv("BTC_CASCADE_PCT", "2.0"))
MIN_24H_QUOTE_VOLUME = float(os.getenv("MIN_24H_QUOTE_VOLUME", "10000000"))
MAX_SPREAD_PCT = float(os.getenv("MAX_SPREAD_PCT", "0.2"))
MIN_DEPTH_MULT = float(os.getenv("MIN_DEPTH_MULT", "5"))
STOP_JITTER_ATR = float(os.getenv("STOP_JITTER_ATR", "0.15"))
RULE_SKIP_BELOW = int(os.getenv("RULE_SKIP_BELOW", "45"))
FALLBACK_RULE = os.getenv("FALLBACK_RULE", "false").lower() in {"true", "yes", "1"}
TF = ("1M", "1w", "1d", "12h", "6h", "4h", "1h")
COLUMNS = ["ts", "open", "high", "low", "close", "volume"]
STRATEGIES = {"SMC", "TrendPullback", "Breakout", "CycleSync"}
WEEKDAYS = {"MON": 0, "TUE": 1, "WED": 2, "THU": 3, "FRI": 4, "SAT": 5, "SUN": 6}
LOG_FIELDS = (
    "ts_utc symbol status strategy action entry stop tp1 tp2 rr score stop_pct regime session "
    "1M 1W 1D 12H 6H 4H 1H smc_bull smc_bear funding oi_change_30m fib_near reason "
    "raw_score penalty stop_adjusted rs_1h rs_4h strong_confirmed weak_raw_score weak_score"
).split()
RESULT_FIELDS = (
    "ts_sent ts_entry ts_closed symbol strategy action entry stop tp1 tp2 score result "
    "tp1_hit hours_to_result mfe_pct mae_pct gross_r net_r"
).split()


def utcnow():
    return datetime.now(UTC)


def iso(ts):
    return datetime.fromtimestamp(ts, UTC).isoformat()


def session_info(t):
    h = t.hour
    weekend = t.weekday() >= 5
    session = (
        "weekend"
        if weekend
        else "asia"
        if h < 8
        else "london"
        if h < 12
        else "prime"
        if h < 16
        else "ny"
        if h < 22
        else "late"
    )
    return session, h in QUIET_HOURS_UTC, weekend and BLOCK_WEEKENDS


def in_news_blackout(t):
    for token in NEWS_BLACKOUT_UTC:
        occurrences = []
        if token.startswith("W:"):
            try:
                _, wd, hh, mm = token.split(":")
                weekday = WEEKDAYS[wd.upper()]
                hour, minute = int(hh), int(mm)
                base = t.replace(hour=hour, minute=minute, second=0, microsecond=0)
                event = base + timedelta(days=(weekday - base.weekday()) % 7)
                occurrences = [event + timedelta(days=7 * d) for d in (-1, 0, 1)]
            except Exception:
                continue
        elif re.fullmatch(r"\d{1,2}:\d{2}", token):
            hour, minute = map(int, token.split(":"))
            event = t.replace(hour=hour, minute=minute, second=0, microsecond=0)
            occurrences = [event + timedelta(days=d) for d in (-1, 0, 1)]
        else:
            event = datetime.fromisoformat(token.replace("Z", "+00:00"))
            occurrences = [event.astimezone(UTC) if event.tzinfo else event.replace(tzinfo=UTC)]
        if any(
            -NEWS_BEFORE_MIN * 60 <= (t - e).total_seconds() <= NEWS_AFTER_MIN * 60
            for e in occurrences
        ):
            return True
    return False


def in_funding_window(t):
    for h in FUNDING_HOURS_UTC:
        for d in (-1, 0, 1):
            ev = t.replace(hour=h, minute=0, second=0, microsecond=0) + timedelta(days=d)
            if abs((t - ev).total_seconds()) <= FUNDING_WINDOW_MIN * 60:
                return True
    return False


def blocked_time(t):
    _, quiet, weekend = session_info(t)
    return quiet or weekend or in_news_blackout(t)


def validate_settings():
    if SYMBOLS_ERROR:
        raise ValueError("SYMBOLS: " + SYMBOLS_ERROR)
    if not SYMBOLS or not (TOKEN and CHAT and API_KEY and LLM_MODEL):
        raise ValueError("Для --run укажите TG_BOT_TOKEN, TG_CHAT_ID, LLM_API_KEY, SYMBOLS и модель.")
    if not re.fullmatch(r"-?\d+", CHAT) or (CHAT.startswith("-") and not ADMIN.isdigit()):
        raise ValueError("Укажите числовой TG_CHAT_ID и для групп также TG_ADMIN_ID.")
    url = urlsplit(LLM_URL)
    if url.scheme != "https" or not url.hostname or url.username or url.password:
        raise ValueError("Проверьте HTTPS-адрес LLM_URL.")
    if not (
        0 <= MIN_SCORE <= 100
        and 0 < MIN_RR < math.inf
        and 0 < MIN_STOP_PCT < 100
        and 0 < ACCOUNT_SIZE < math.inf
        and 0 < RISK_PER_TRADE_PCT <= 100
        and 0 <= MAX_CANDIDATE_CORR <= 1
        and FEE_PCT_PER_SIDE >= 0
        and SLIPPAGE_PCT >= 0
        and CYCLE_MIN_SWEEP_ATR >= 0
        and CYCLE_MIN_SWEEP_VOL >= 0
        and CYCLE_FAKE_BOS_PENALTY >= 0
        and RS_BLOCK_THRESHOLD >= 0
        and BTC_CASCADE_PCT >= 0
        and MIN_24H_QUOTE_VOLUME >= 0
        and MAX_SPREAD_PCT >= 0
        and MIN_DEPTH_MULT >= 0
        and KILL_CONSECUTIVE_STOPS > 0
        and STOP_JITTER_ATR >= 0
        and 0 <= RULE_SKIP_BELOW <= 100
        and FUNDING_WINDOW_MIN >= 0
        and FUNDING_HOURS_UTC <= set(range(24))
        and 0 <= HEARTBEAT_HOUR_UTC < 24
        and QUIET_HOURS_UTC <= set(range(24))
        and 0 < LEVERAGE
        and TIME_STOP_HOURS > 0
        and LLM_MAX_TOKENS > 0
        and STRONG_MAX_TOKENS > 0
        and LLM_TIMEOUT_S > 0
        and STRONG_TIMEOUT_S > 0
        and min(
            COOLDOWN_MIN,
            COOLDOWN_AFTER_STOP_MIN,
            MAX_SIGNALS_PER_DAY,
            MAX_SIGNALS_PER_RUN,
            NEAR_ALERT_MARGIN,
            NEAR_ALERT_MIN_GAP,
            NEWS_BEFORE_MIN,
            NEWS_AFTER_MIN,
            STRONG_MAX_PER_RUN,
            FUNDING_WINDOW_MIN,
        )
        >= 0
    ):
        raise ValueError("Проверьте параметры риска, времени и лимиты.")
    in_news_blackout(utcnow())


def counts():
    return {
        k: 0
        for k in (
            "closed_total",
            "wins",
            "losses",
            "flat",
            "timeouts",
            "tp1_hits",
            "tp2_hits",
            "unfilled",
            "ambiguous",
            "gross_r",
            "net_r",
        )
    }


def default_state():
    return dict(
        schema=2,
        last_signals={},
        daily_counts={},
        oi_history={},
        funding_history={},
        open_signals={},
        stats=dict(counts(), total_signals=0, by_strategy={}),
        paused=False,
        tg_offset=0,
        last_backup_date=None,
        last_heartbeat_date=None,
        last_near_alert={},
        near_misses={},
        last_stops={},
        consecutive_failures=0,
        last_failure_alert_at=0,
        consecutive_stops=0,
        r_by_day={},
        kill_switch_reason=None,
        last_run_utc=None,
        results_pending=[],
    )


def load_state():
    path = DATA / "state.json"
    if not path.exists():
        if any((DATA / name).exists() for name in ("signals_log.csv", "results_log.csv", "state.tmp")):
            raise ValueError(
                "Есть журналы или незавершённая запись без state.json. Проверьте резервную копию."
            )
        return default_state()
    state = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(state, dict) or state.get("schema") != 2:
        raise ValueError("Неизвестная версия state.json. Выберите отдельный DATA_DIR.")
    if not isinstance(state.get("last_stops"), dict):
        state["last_stops"] = {}
    if not isinstance(state.get("r_by_day"), dict):
        state["r_by_day"] = {}
    if not isinstance(state.get("consecutive_stops"), int):
        state["consecutive_stops"] = 0
    state.setdefault("kill_switch_reason", None)
    state["stats"].setdefault("net_r", 0)
    for _bucket in state["stats"].get("by_strategy", {}).values():
        if isinstance(_bucket, dict):
            _bucket.setdefault("net_r", 0)
    for key, value in default_state().items():
        if key not in state or (value is not None and type(state[key]) is not type(value)):
            raise ValueError("Некорректный state.json, поле " + key)
    if not default_state()["stats"].keys() <= state["stats"].keys():
        raise ValueError("Неполная статистика в state.json")
    return state


def save_state(state):
    DATA.mkdir(mode=0o700, parents=True, exist_ok=True)
    tmp = DATA / "state.tmp"
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, allow_nan=False, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, DATA / "state.json")


@contextmanager
def run_lock():
    DATA.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (DATA / "bot.lock").open("a+b") as handle:
        try:
            if os.name == "nt":
                import msvcrt

                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise RuntimeError("Каталог занят другим запуском или недоступен.") from exc
        yield


def write_csv(name, fields, row):
    file = DATA / name
    header = not file.exists() or not file.stat().st_size
    clean = dict(row)
    if str(clean.get("reason", "")).lstrip().startswith(("=", "+", "-", "@")):
        clean["reason"] = "'" + clean["reason"]
    with file.open("a", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        if header:
            writer.writeheader()
        writer.writerow(clean)
        f.flush()
        os.fsync(f.fileno())


def flush_results(state):
    if not state["results_pending"]:
        return
    path = DATA / "results_log.csv"
    seen = set()
    if path.exists():
        with path.open(encoding="utf-8", newline="") as f:
            seen = {(r["symbol"], r["ts_sent"]) for r in csv.DictReader(f)}
    for row in state["results_pending"]:
        key = (row["symbol"], row["ts_sent"])
        if key not in seen:
            write_csv(path.name, RESULT_FIELDS, row)
            seen.add(key)
    state["results_pending"].clear()
    save_state(state)


def backup_if_needed(state, t):
    today = t.date().isoformat()
    if state["last_backup_date"] == today:
        return
    folder = DATA / "backups"
    folder.mkdir(mode=0o700, exist_ok=True)
    for name in ("state.json", "signals_log.csv", "results_log.csv"):
        if (DATA / name).exists():
            shutil.copyfile(DATA / name, folder / f"{name}.{today}")
        for item in folder.glob(name + ".????-??-??"):
            try:
                date = datetime.strptime(item.name[-10:], "%Y-%m-%d").date()
            except ValueError:
                continue
            if date <= t.date() - timedelta(days=7):
                item.unlink()
    state["last_backup_date"] = today


def retry(fn, *args, **kwargs):
    for i in range(3):
        try:
            return fn(*args, **kwargs)
        except (ccxt.NetworkError, ccxt.RateLimitExceeded) as exc:
            if i == 2:
                raise
            delay = 2 ** i
            headers = getattr(getattr(exc, "response", None), "headers", None) or {}
            ra = headers.get("Retry-After")
            if ra and str(ra).isdigit():
                delay = min(int(ra), 30)
            time.sleep(delay)


def exchange():
    ex = ccxt.bybit(
        {
            "options": {"defaultType": "swap", "defaultSubType": "linear"},
            "enableRateLimit": True,
            "timeout": 15000,
        }
    )
    retry(ex.load_markets)
    return ex


def market(ex, sym):
    unified = f"{canonical(sym)[:-4]}/USDT:USDT"
    m = ex.market(unified)
    if not (
        m.get("swap")
        and m.get("linear")
        and m.get("settle") == "USDT"
        and m.get("symbol") == unified
        and m.get("active") is not False
    ):
        raise ValueError(f"Нет активного контракта {unified}")
    return unified


def clean_bars(raw, tf, asof_ms):
    df = pd.DataFrame(raw, columns=COLUMNS).apply(pd.to_numeric, errors="raise")
    if df.empty:
        return df
    if not np.isfinite(df.to_numpy(dtype=float)).all():
        raise ValueError("Пустые значения OHLCV")
    df["ts"] = df["ts"].astype("int64")
    df = df.drop_duplicates("ts", keep="last").sort_values("ts")
    if tf == "1M":
        end = pd.to_datetime(df.ts, unit="ms", utc=True) + pd.DateOffset(months=1)
        df = df[end <= pd.Timestamp(asof_ms, unit="ms", tz="UTC")]
    else:
        df = df[df.ts + ccxt.Exchange.parse_timeframe(tf) * 1000 <= asof_ms]
    if (
        (df.low <= 0)
        | (df.volume < 0)
        | (df.low > df[["open", "close"]].min(axis=1))
        | (df.high < df[["open", "close"]].max(axis=1))
    ).any():
        raise ValueError("Некорректный диапазон OHLCV")
    return df.reset_index(drop=True)


def fetch(ex, sym, tf, limit, asof_ms):
    tf_ms = ccxt.Exchange.parse_timeframe(tf) * 1000
    want = max(1, min(limit + 2, 1000))
    since = max(0, asof_ms - tf_ms * want)
    raw = retry(ex.fetch_ohlcv, market(ex, sym), timeframe=tf, since=since, limit=want)
    return clean_bars(raw, tf, asof_ms).tail(limit).reset_index(drop=True)


def aggregate(df, tf):
    """Равномерные 1h -> 6h/12h, 1d -> календарные недели и месяцы UTC."""
    dates = pd.to_datetime(df.ts, unit="ms", utc=True)
    if tf == "1M":
        group = dates.dt.normalize() - pd.to_timedelta(dates.dt.day - 1, unit="D")
    elif tf == "1w":
        group = dates.dt.normalize() - pd.to_timedelta(dates.dt.weekday, unit="D")
    else:
        group = dates.dt.floor(tf)
    obj = df.groupby(group, sort=True)
    bars = obj.agg(
        {"ts": "first", "open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
    )
    expected = bars.index.days_in_month if tf == "1M" else {"1w": 7, "6h": 6, "12h": 12}[tf]
    bars = bars[obj.size() == expected]
    return bars.reset_index(drop=True)


def frames(ex, sym, at):
    ms = int(at.timestamp() * 1000)
    d15 = fetch(ex, sym, "15m", 150, ms)
    h = fetch(ex, sym, "1h", 740, ms)
    four = fetch(ex, sym, "4h", 150, ms)
    days = fetch(ex, sym, "1d", 1000, ms)
    for table, unit, minimum in ((d15, 900, 96), (h, 3600, 60), (four, 14400, 20), (days, 86400, 20)):
        step = unit * 1000
        if (
            len(table) < minimum
            or ms - int(table.ts.iloc[-1]) >= 2 * step
            or not (table.ts.diff().dropna() == step).all()
        ):
            raise ValueError(f"Недостаточные, пропущенные или устаревшие свечи {unit} с")
    try:
        months = fetch(ex, sym, "1M", 60, ms)
    except (ccxt.BaseError, ValueError):
        months = pd.DataFrame()
    if months.empty:
        months = aggregate(days, "1M")
    return {
        "15m": d15,
        "1h": h.tail(200).reset_index(drop=True),
        "4h": four,
        "6h": aggregate(h, "6h").tail(60),
        "12h": aggregate(h, "12h").tail(60),
        "1d": days.tail(120),
        "1w": aggregate(days, "1w").tail(100),
        "1M": months,
    }


# Индикаторы и структура рынка
def atr_series(df, n=14):
    prev = df.close.shift()
    return (
        pd.concat([df.high - df.low, (df.high - prev).abs(), (df.low - prev).abs()], axis=1)
        .max(axis=1)
        .rolling(n)
        .mean()
    )


def ema(df, n):
    return float(df.close.ewm(span=n, adjust=False).mean().iloc[-1])


def rsi_series(df, n=14):
    delta = df.close.diff()
    gain = delta.clip(lower=0).ewm(alpha=1 / n, min_periods=n).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1 / n, min_periods=n).mean()
    return (100 * gain / (gain + loss).replace(0, np.nan)).fillna(50.0)


def macd(df):
    line = df.close.ewm(span=12, adjust=False).mean() - df.close.ewm(span=26, adjust=False).mean()
    signal = line.ewm(span=9, adjust=False).mean()
    return {
        k: float(s.iloc[-1]) for k, s in (("macd", line), ("signal", signal), ("hist", line - signal))
    }


def adx_value(df, n=14):
    up, down = df.high.diff(), -df.low.diff()

    def smooth(x):
        return x.ewm(alpha=1 / n, adjust=False).mean()

    plus = smooth(up.where((up > down) & (up > 0), 0.0))
    minus = smooth(down.where((down > up) & (down > 0), 0.0))
    dx = 100 * (plus - minus).abs() / (plus + minus).replace(0, np.nan)
    return round(float(smooth(dx.fillna(0)).iloc[-1]), 2)


def bb_width(df):
    roll = df.close.rolling(20)
    w = 4 * roll.std() / roll.mean()
    avg = float(w.tail(50).mean())
    ratio = float(w.iloc[-1]) / avg if avg else 1.0
    return {"ratio": round(ratio, 2), "squeeze": ratio < 0.75}


def vwap(df):
    v = float(df.volume.sum())
    if df.empty or v <= 0:
        return None
    return float((((df.high + df.low + df.close) / 3) * df.volume).sum() / v)


def volume_profile(df, bins=24):
    sub = df.tail(200)
    low, high = float(sub.low.min()), float(sub.high.max())
    if len(sub) < 50 or high <= low or not sub.volume.sum():
        return None
    hist, edges = np.histogram(
        (sub.high + sub.low + sub.close) / 3, bins, range=(low, high), weights=sub.volume.astype(float)
    )
    left = right = poc = int(np.argmax(hist))
    vol = hist[poc]
    while vol < 0.7 * hist.sum() and (left > 0 or right < bins - 1):
        if left > 0 and (right == bins - 1 or hist[left - 1] >= hist[right + 1]):
            left -= 1
            vol += hist[left]
        else:
            right += 1
            vol += hist[right]
    val, vah = float(edges[left]), float(edges[right + 1])
    price = float(sub.close.iloc[-1])
    return {
        "poc": float((edges[poc] + edges[poc + 1]) / 2),
        "val": val,
        "vah": vah,
        "position": "above_vah" if price > vah else "below_val" if price < val else "in_va",
    }


def all_swings(df, left=3, right=3, lookback=None):
    sub = df if lookback is None else df.tail(lookback)
    h, low = sub.high.to_numpy(), sub.low.to_numpy()
    highs, lows = [], []
    for i in range(left, len(sub) - right):
        if h[i] == max(h[i - left : i + right + 1]):
            highs.append((i, float(h[i])))
        if low[i] == min(low[i - left : i + right + 1]):
            lows.append((i, float(low[i])))
    return highs, lows


def direction(highs, lows):
    if min(len(highs), len(lows)) >= 2:
        if highs[-1][1] > highs[-2][1] and lows[-1][1] > lows[-2][1]:
            return "bullish"
        if highs[-1][1] < highs[-2][1] and lows[-1][1] < lows[-2][1]:
            return "bearish"
    return "neutral"


def get_bias(df, left=3, right=3):
    return direction(*all_swings(df, left, right)) if len(df) >= left + right + 2 else "neutral"


def divergence(df, rsi):
    highs, lows = all_swings(df, lookback=60)
    r = rsi.tail(60).to_numpy()
    for pts, d, trend in ((lows, 1, "bullish"), (highs, -1, "bearish")):
        if len(pts) >= 2:
            (i, a), (j, b) = pts[-2:]
            if j - i >= 5 and d * (a - b) > a * 0.001 and d * (r[j] - r[i]) > 2:
                return trend
    return "none"


def fib_levels(df):
    sub = df.tail(80)
    hi, lo = float(sub.high.max()), float(sub.low.min())
    span = hi - lo
    if span <= 0:
        return {}
    return {
        "bullish": [hi - 0.786 * span, hi - 0.618 * span],
        "bearish": [lo + 0.618 * span, lo + 0.786 * span],
    }


def session_hl(df, now):
    start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    d = df[df.ts >= int(start.timestamp() * 1000)]
    times = pd.to_datetime(d.ts, unit="ms", utc=True).dt.hour
    out = {}
    for name, h in (("asia", 0), ("london", 8), ("ny", 16)):
        window = d[(times >= h) & (times < h + 8)]
        if window.empty:
            continue
        hi, lo = float(window.high.max()), float(window.low.min())
        out[name] = {"high": hi, "low": lo}
        later = d[times >= h + 8].tail(8)
        out[name + "_high_swept"] = bool((later.high > hi).any())
        out[name + "_low_swept"] = bool((later.low < lo).any())
    return out


def detect_sweep(df):
    if len(df) < 8:
        return {"bull": None, "bear": None}
    highs, lows = all_swings(df, 3, 2)
    out = {"bull": None, "bear": None}
    for side, pts, field, d in (("bull", lows, "low", 1), ("bear", highs, "high", -1)):
        for j in range(max(0, len(df) - 6), len(df)):
            prior = [p for i, p in pts if i + 2 < j]
            if not prior:
                continue
            level = prior[-1]
            wick = float(df[field].iloc[j])
            if d * (wick - level) < 0 < d * (df.close.iloc[j] - level):
                out[side] = {"level": level, "candle": j, field: wick}
    return out


def detect_bos(df):
    highs, lows = all_swings(df.iloc[:-1], 3, 2)
    trend = direction(highs, lows)
    price = float(df.close.iloc[-1])
    out = {"bull": None, "bear": None, "prev_trend": trend}
    for side, pts, d in (("bull", highs, 1), ("bear", lows, -1)):
        if pts and d * (price - pts[-1][1]) > 0:
            out[side] = {
                "type": "BOS" if trend == side + "ish" else "CHoCH",
                "level": pts[-1][1],
                "idx": pts[-1][0],
                "close": price,
            }
    return out


def breakout_retest(df, atr):
    bos = detect_bos(df)
    res = {"bull": False, "bear": False, "level_bull": None, "level_bear": None}
    for side, d, field in (("bull", 1, "low"), ("bear", -1, "high")):
        if not bos[side]:
            continue
        level = bos[side]["level"]
        res["level_" + side] = level
        begin = max(len(df) - 12, bos[side]["idx"] + 3)
        for i in range(begin, len(df) - 1):
            after = df.iloc[i + 1 :]
            if d * (df.close.iloc[i] - level) > 0 and (d * (after[field] - level) <= 0.5 * atr).any():
                res[side] = True
                break
    return res


def find_fvg(df):
    h, low = df.high.to_numpy(), df.low.to_numpy()
    zones = []
    for i in range(max(2, len(df) - 40), len(df)):
        if low[i] > h[i - 2]:
            kind, a, b = "bull", h[i - 2], low[i]
            fill = (b - min(low[i + 1 :], default=b)) / (b - a)
        elif h[i] < low[i - 2]:
            kind, a, b = "bear", h[i], low[i - 2]
            fill = (max(h[i + 1 :], default=a) - a) / (b - a)
        else:
            continue
        if fill < 1:
            zones.append(
                {
                    "type": kind,
                    "low": float(a),
                    "high": float(b),
                    "idx": i,
                    "filled_pct": round(max(0.0, float(fill)), 2),
                }
            )
    return zones[-6:]


def detect_order_blocks(df):
    sub = df.tail(80)
    out = {"bull": [], "bear": []}
    atr = float(atr_series(sub).iloc[-1])
    for i in range(2, len(sub) - 3):
        row = sub.iloc[i]
        nxt = sub.iloc[i + 1 : i + 4]
        if row.close < row.open and nxt.high.max() > row.high + atr * 0.5:
            out["bull"].append({"low": float(row.low), "high": float(row.open), "idx": i})
        if row.close > row.open and nxt.low.min() < row.low - atr * 0.5:
            out["bear"].append({"low": float(row.open), "high": float(row.high), "idx": i})
    return {k: v[-4:] for k, v in out.items()}


def detect_eqh_eql(df):
    highs, lows = all_swings(df.iloc[:-6], lookback=80)

    def cluster(pts):
        groups = []
        for _, value in pts:
            for group in groups:
                if abs(value - group[0]) / group[0] <= 0.003:
                    group.append(value)
                    break
            else:
                groups.append([value])
        return [{"level": float(np.mean(g)), "count": len(g)} for g in groups if len(g) >= 2][-2:]

    res = {"eqh": cluster(highs), "eql": cluster(lows)}
    for key, field, d in (("eqh", "high", -1), ("eql", "low", 1)):
        res[key + "_swept"] = any(
            bool(
                (d * (df[field].tail(6) - p["level"]) < 0).any()
                and d * (df.close.iloc[-1] - p["level"]) > 0
            )
            for p in res[key]
        )
    return res


def smc_analysis(df):
    ob = detect_order_blocks(df)
    return dict(
        sweep=detect_sweep(df),
        bos=detect_bos(df),
        fvg=find_fvg(df),
        ob_bull=ob["bull"],
        ob_bear=ob["bear"],
        **detect_eqh_eql(df),
    )


def smc_flags(parts, price, atr):
    flags = {key: any(s[key] for s in parts) for key in ("eqh_swept", "eql_swept")}
    for side, key in (("bull", "eql_swept"), ("bear", "eqh_swept")):
        sweep = flags[key] or any(s["sweep"][side] for s in parts)
        bos = any(s["bos"][side] for s in parts)
        fvg = any(
            z["type"] == side
            and z["filled_pct"] < 0.9
            and (
                z["low"] <= price <= z["high"]
                or abs(price - (z["high"] + z["low"]) / 2) <= max(atr * 2, price * 0.015)
            )
            for s in parts
            for z in s["fvg"]
        )
        pad = max(0.5 * atr, 0.003 * price)
        ob = any(z["low"] - pad <= price <= z["high"] + pad for s in parts for z in s["ob_" + side])
        flags.update(
            {
                side + "_sweep": sweep,
                side + "_bos_choch": bos,
                side + "_fvg_near": fvg,
                side + "_ob_near": ob,
                "smc_" + side + "_ready": sweep and bos and (fvg or ob),
            }
        )
    return flags


def detect_inducement(df15, df1h, price, atr_val):
    out = {}
    for side, field, d in (("bull", "low", 1), ("bear", "high", -1)):
        candidates = []
        for df, limit in ((df15, 4), (df1h, 3)):
            sub = df.tail(40)
            highs, lows = all_swings(sub, 3, 2)
            pts = lows if side == "bull" else highs
            for i, level in pts[-limit:]:
                if 0.5 * atr_val <= d * (price - level) <= 3.5 * atr_val:
                    duration = 900000 if df is df15 else 3600000
                    candidates.append((level, int(sub.ts.iloc[i + 2]) + duration))
        out[side + "_level"] = None
        out[side + "_swept"] = False
        out[side + "_unswept"] = False
        if candidates:
            level, confirmed = min(candidates, key=lambda p: abs(price - p[0]))
            recent = df15.tail(5)
            wick = recent.loc[recent.ts >= confirmed, field]
            swept = bool((d * (wick - level) < 0).any() and d * (price - level) > 0)
            out[side + "_level"] = level
            out[side + "_swept"] = swept
            out[side + "_unswept"] = not swept
    out["note"] = (
        "Retail inducement not swept yet" if out["bull_unswept"] or out["bear_unswept"] else ""
    )
    return out


def check_displacement(df15, df1h, atr15):
    out = {"bull": False, "bear": False, "body_atr": 0.0, "vol_ratio": 0.0, "source": None}
    if len(df15) < 3 or len(df1h) < 15:
        return out
    d15 = None
    for i in (-1, -2, -3):
        row = df15.iloc[i]
        avg = float(df15.iloc[:i].volume.tail(20).mean())
        vol = float(row.volume) / avg if avg > 0 else 0
        body = float(row.close - row.open)
        if atr15 > 0 and abs(body) >= 1.2 * atr15 and vol >= 1.3:
            d15 = "bull" if body > 0 else "bear"
            out.update(body_atr=round(abs(body) / atr15, 2), vol_ratio=round(vol, 2))
            break
    d1h = None
    avg = float((df1h.high - df1h.low).tail(14).mean())
    body = float(df1h.close.iloc[-1] - df1h.open.iloc[-1])
    if avg > 0 and abs(body) >= 1.2 * avg:
        d1h = "bull" if body > 0 else "bear"
    if d15 and d1h and d15 != d1h:
        return out
    side = d15 or d1h
    if side:
        out[side] = True
        out["source"] = "15m" if d15 else "1h"
    return out


def evaluate_oi_funding(price, df1h, oi_chg_30m, oi_chg_1h, funding, funding_pctl, funding_extreme):
    chg = round(float(df1h.close.iloc[-1] / df1h.close.iloc[-2] - 1) * 100, 2)
    out = dict(price_chg_1h_pct=chg, penalty_buy=0, penalty_sell=0, block_buy=None, block_sell=None)
    notes = []
    oi = oi_chg_1h
    if oi is not None and abs(chg) > 0.3 and oi < -4:
        side = "buy" if chg > 0 else "sell"
        out["penalty_" + side] += 12
        label = "SHORT_COVERING" if chg > 0 else "LONG_LIQUIDATION"
        if oi < -8:
            out["block_" + side] = "BLOCKED_OI_" + label
        notes.append(label)
    if oi is not None and abs(chg) > 0.2 and oi > 8:
        out["penalty_buy"] += 5 if chg > 0 else 8
        out["penalty_sell"] += 8 if chg > 0 else 5
        notes.append("LONG_BUILDUP" if chg > 0 else "SHORT_BUILDUP")
    if funding_extreme and funding:
        side = "buy" if funding > 0 else "sell"
        out["penalty_" + side] += 10
        if funding_pctl is not None and (
            (funding > 0 and funding_pctl >= 95) or (funding < 0 and funding_pctl <= 5)
        ):
            out["block_" + side] = "BLOCKED_FUNDING_CROWD_" + ("LONG" if funding > 0 else "SHORT")
        notes.append("EXTREME_FUNDING")
    out["summary"] = " ".join(notes)
    return out


def adjust_stop_away_from_pools(action, entry, stop, eqh_pools, eql_pools, atr_val):
    original = stop
    buf = 0.35 * atr_val
    d = 1 if action == "buy" else -1
    levels = [float(z["level"]) for z in (eql_pools if d == 1 else eqh_pools)]
    for level in sorted(levels, reverse=d == 1):
        if level > 0 and d * (entry - level) > 0 and abs(stop - level) <= buf:
            stop = d * min(d * stop, d * level - buf)
    return entry, stop, stop != original


# Рыночный контекст
def update_oi(state, sym, value, ts):
    if value is None or value <= 0 or not math.isfinite(value):
        return None, None
    history = [p for p in state["oi_history"].get(sym, []) if 0 < ts - p["ts"] <= 7200 and p["oi"] > 0]

    def change(seconds):
        if not history:
            return None
        point = min(history, key=lambda p: abs(ts - p["ts"] - seconds))
        if abs(ts - point["ts"] - seconds) > 300:
            return None
        return round((value / point["oi"] - 1) * 100, 2)

    result = change(1800), change(3600)
    state["oi_history"][sym] = history[-240:] + [{"ts": ts, "oi": value}]
    return result


def funding_percentile(rates, value):
    if value is None or len(rates) < 20:
        return None
    arr = np.asarray(rates, dtype=float)
    return round(100 * float(np.mean(arr < value) + 0.5 * np.mean(arr == value)), 1)


def optional(label, fn, default=None):
    try:
        return fn()
    except Exception as exc:
        print(f"{label} недоступно ({type(exc).__name__})")
        return default


def number(x):
    if isinstance(x, bool):
        raise ValueError("Логическое значение вместо числа")
    n = float(x)
    if not math.isfinite(n):
        raise ValueError("Неконечное число")
    return n


def derivatives(ex, state, sym, ts):
    name = market(ex, sym)
    info = optional("Тикер " + sym, lambda: ex.fetch_ticker(name)["info"], {})

    def oi_from_interest():
        data = ex.fetch_open_interest(name)
        for key in ("openInterestAmount", "openInterest"):
            value = data.get(key)
            if value is not None:
                return number(value)
        return None

    oi = None
    if ex.has.get("fetchOpenInterest"):
        oi = optional("OI " + sym, oi_from_interest)
    if oi is None:
        for key in ("openInterest", "holdVol", "openInterestValue"):
            value = info.get(key)
            if value is None:
                continue
            try:
                oi = number(value)
                break
            except (TypeError, ValueError):
                continue

    funding = None
    if ex.has.get("fetchFundingRate"):
        funding = optional(
            "Funding " + sym,
            lambda: number(ex.fetch_funding_rate(name)["fundingRate"]),
        )
    if funding is None and info.get("fundingRate") is not None:
        funding = optional("Funding " + sym, lambda: number(info["fundingRate"]))

    def rates():
        rows = ex.fetch_funding_rate_history(name, limit=50)
        return [number(r["fundingRate"]) for r in rows if r.get("fundingRate") is not None]

    hist = optional("История funding " + sym, rates, [])
    if hist:
        state["funding_history"][sym] = {"ts": ts, "rates": hist}
    else:
        saved = state["funding_history"].get(sym, {})
        if ts - saved.get("ts", 0) < 86400:
            hist = saved["rates"]
    return funding, funding_percentile(hist, funding), oi, *update_oi(state, sym, oi, ts)


def returns(df):
    return df.set_index("ts").close.pct_change(fill_method=None).dropna().tail(30)


def correlation(a, b):
    if a is None or b is None:
        return None
    x, y = a.align(b, join="inner")
    if len(x) < 20 or x.nunique() < 2 or y.nunique() < 2:
        return None
    result = float(x.corr(y))
    return max(-1.0, min(1.0, result)) if math.isfinite(result) else None


def get_json(url):
    r = requests.get(url, timeout=10)
    r.raise_for_status()
    return r.json()


def globals_for_run(ex, t):
    ms = int(t.timestamp() * 1000)

    def btc_trend():
        daily = get_bias(fetch(ex, "BTCUSDT", "1d", 100, ms))
        four = get_bias(fetch(ex, "BTCUSDT", "4h", 100, ms))
        return daily if daily == four else "neutral"

    def sentiment():
        item = get_json("https://api.alternative.me/fng/?limit=1")["data"][0]
        return {"value": int(item["value"]), "classification": item.get("value_classification")}

    try:
        _bh = fetch(ex, "BTCUSDT", "1h", 5, ms)
        btc_ret_1h = float(_bh.close.iloc[-1] / _bh.close.iloc[-2] - 1) if len(_bh) >= 2 else None
    except Exception:
        btc_ret_1h = None
    try:
        _bf = fetch(ex, "BTCUSDT", "4h", 5, ms)
        btc_ret_4h = float(_bf.close.iloc[-1] / _bf.close.iloc[-2] - 1) if len(_bf) >= 2 else None
    except Exception:
        btc_ret_4h = None

    return {
        "btc_regime": optional("BTC", btc_trend, "neutral"),
        "fear_greed": optional("F&G", sentiment),
        "btc_dominance": optional(
            "BTC dominance",
            lambda: round(
                number(
                    get_json("https://api.coingecko.com/api/v3/global")["data"][
                        "market_cap_percentage"
                    ]["btc"]
                ),
                2,
            ),
        ),
        "btc_ret": optional("Доходности BTC", lambda: returns(fetch(ex, "BTCUSDT", "15m", 80, ms))),
        "btc_ret_1h": btc_ret_1h,
        "btc_ret_4h": btc_ret_4h,
    }


# Циклы и LTF
def three_candle_model(df):
    if len(df) < 3:
        return {"bull": False, "bear": False}
    c1, c2, c3 = df.iloc[-3], df.iloc[-2], df.iloc[-1]
    c1_h, c1_l, c1_c = float(c1["high"]), float(c1["low"]), float(c1["close"])
    c2_h, c2_l, c2_c = float(c2["high"]), float(c2["low"]), float(c2["close"])
    c3_h, c3_l, c3_c = float(c3["high"]), float(c3["low"]), float(c3["close"])
    c3_o = float(c3["open"])
    out = {"bull": False, "bear": False}
    if (
        c2_l < c1_l
        and c1_l <= c2_c <= c1_h
        and c3_l >= c2_l
        and c3_c > c3_o
        and c3_c > c2_c
        and c3_c > c1_c
    ):
        out["bull"] = True
    if (
        c2_h > c1_h
        and c1_l <= c2_c <= c1_h
        and c3_h <= c2_h
        and c3_c < c3_o
        and c3_c < c2_c
        and c3_c < c1_c
    ):
        out["bear"] = True
    return out


def candle_metrics(df):
    if len(df) < 1:
        return {}
    last = df.iloc[-1]
    hi, lo = float(last["high"]), float(last["low"])
    op, cl = float(last["open"]), float(last["close"])
    rng = hi - lo
    if rng <= 0:
        return {"body_ratio": 0.0, "upper_tail_ratio": 1.0, "lower_tail_ratio": 1.0, "is_bull": cl > op}
    body = abs(cl - op)
    return {
        "body_ratio": round(body / rng, 3),
        "upper_tail_ratio": round((hi - max(op, cl)) / rng, 3),
        "lower_tail_ratio": round((min(op, cl) - lo) / rng, 3),
        "is_bull": cl > op,
    }


def detect_fake_bos(df):
    if len(df) < 8:
        return {"upside": False, "downside": False}
    out = {"upside": False, "downside": False}
    try:
        highs, lows = all_swings(df.iloc[:-1], 3, 2)
        last = df.iloc[-1]
        hi, lo, cl = float(last["high"]), float(last["low"]), float(last["close"])
        if highs:
            ph = float(highs[-1][1])
            if hi > ph and cl < ph:
                out["upside"] = True
        if lows:
            pl = float(lows[-1][1])
            if lo < pl and cl > pl:
                out["downside"] = True
    except Exception:
        return {"upside": False, "downside": False}
    return out


def cycle_levels(df):
    if len(df) < 22:
        return {}
    try:
        c1, c2, c3 = df.iloc[-3], df.iloc[-2], df.iloc[-1]
        atr_val = float(atr_series(df).iloc[-1])
        v_avg = float(df["volume"].iloc[-22:-2].mean())
        return {
            "c1": {"low": float(c1["low"]), "high": float(c1["high"]), "close": float(c1["close"])},
            "c2": {"low": float(c2["low"]), "high": float(c2["high"]), "close": float(c2["close"])},
            "c3": {"low": float(c3["low"]), "high": float(c3["high"]), "close": float(c3["close"])},
            "mid_c2": round((float(c2["high"]) + float(c2["low"])) / 2, 8),
            "mid_c3": round((float(c3["high"]) + float(c3["low"])) / 2, 8),
            "range_c3": round(float(c3["high"]) - float(c3["low"]), 8),
            "atr": round(atr_val, 8),
            "bull_sweep_depth_atr": round((float(c1["low"]) - float(c2["low"])) / atr_val, 2) if atr_val > 0 else None,
            "bear_sweep_depth_atr": round((float(c2["high"]) - float(c1["high"])) / atr_val, 2) if atr_val > 0 else None,
            "vol_ratio_c2": round(float(c2["volume"]) / v_avg, 2) if v_avg > 0 else None,
            "vol_ratio_c3": round(float(c3["volume"]) / v_avg, 2) if v_avg > 0 else None,
        }
    except Exception:
        return {}


def build_cycle_sync(dfs):
    res = {}
    for tf in ("4h", "6h", "12h", "1d"):
        df = dfs.get(tf)
        if df is None or len(df) < 3:
            continue
        res[tf + "_model"] = three_candle_model(df)
        res[tf + "_candle"] = candle_metrics(df)
        res[tf + "_fake_bos"] = detect_fake_bos(df)
        res[tf + "_levels"] = cycle_levels(df)
    return res


def ltf_confirm(df15, df1h):
    empty = {"body_dir": False, "micro_bos": False, "vol_ok": False, "ema_ok": False, "score": 0}
    out = {"bull": dict(empty), "bear": dict(empty)}
    if len(df15) < 21 or len(df1h) < 20:
        return out
    for side, d in (("bull", 1), ("bear", -1)):
        try:
            c1, c2 = df15.iloc[-1], df15.iloc[-2]
            close = float(c1["close"])
            op = float(c1["open"])
            body_dir = d * (close - op) > 0
            micro_bos = d * (close - (float(c2["high"]) if d == 1 else float(c2["low"]))) > 0
            avg20 = float(df15["volume"].iloc[-21:-1].mean())
            vol_ok = avg20 > 0 and float(c1["volume"]) / avg20 >= 1.2
            e20h = float(df1h["close"].ewm(span=20, adjust=False).mean().iloc[-1])
            ema_ok = d * (close - e20h) > 0
            flags = {
                "body_dir": bool(body_dir),
                "micro_bos": bool(micro_bos),
                "vol_ok": bool(vol_ok),
                "ema_ok": bool(ema_ok),
            }
            flags["score"] = sum(int(v) for v in flags.values())
            out[side] = flags
        except Exception as exc:
            print(f"ltf_confirm {side} недоступно ({type(exc).__name__})")
    return out


def build_context(sym, t, dfs, deriv, shared):
    a, h, f = dfs["15m"], dfs["1h"], dfs["4h"]
    bias = {}
    for key in TF:
        p = 2 if key in {"1M", "1w", "12h", "6h"} else 3
        bias["bias_" + key] = get_bias(dfs[key], p, p)
    price = float(a.close.iloc[-1])
    atr_seq = atr_series(a)
    atr = number(atr_seq.iloc[-1])
    if atr <= 0:
        raise ValueError("Нет волатильности")
    ratio = atr / float(atr_seq.tail(50).mean())
    vol_state = "low" if ratio < 0.6 else "high" if ratio > 2.5 else "normal"
    adx, bb, e50 = adx_value(a), bb_width(a), ema(a, 50)
    regime = (
        "high_volatility"
        if vol_state == "high"
        else "trending_up"
        if adx >= 22 and price > e50
        else "trending_down"
        if adx >= 22 and price < e50
        else "squeeze"
        if bb["squeeze"]
        else "ranging"
    )
    a_smc, h_smc = smc_analysis(a), smc_analysis(h)
    flags = smc_flags([a_smc, h_smc], price, atr)
    vol_avg = float(a.volume.iloc[-21:-1].mean())
    vol_ratio = float(a.volume.iloc[-1]) / vol_avg if vol_avg else 0.0
    r15, rh = rsi_series(a), rsi_series(h)
    funding, pctl, oi, oi30, oi60 = deriv
    extreme = bool(
        funding is not None
        and (abs(funding) >= 0.0005 or (pctl is not None and (pctl >= 95 or pctl <= 5)))
    )
    day = t.replace(hour=0, minute=0, second=0, microsecond=0)
    week = day - timedelta(days=day.weekday())

    def current_open(start):
        ms = int(start.timestamp() * 1000)
        rows = a[a.ts == ms]
        if rows.empty:
            rows = h[h.ts == ms]
        return None if rows.empty else float(rows.open.iloc[0])

    daily, weekly = current_open(day), current_open(week)
    zone = fib_levels(h).get(bias["bias_1h"])
    sess = session_info(t)[0]
    highs, lows = all_swings(a)
    ret = returns(a)

    try:
        _p1h = float(h.close.iloc[-1] / h.close.iloc[-2] - 1) if len(h) >= 2 else None
        _p4h = float(f.close.iloc[-1] / f.close.iloc[-2] - 1) if len(f) >= 2 else None
    except Exception:
        _p1h = _p4h = None
    _b1 = shared.get("btc_ret_1h")
    _b4 = shared.get("btc_ret_4h")
    rs_1h = round((_p1h - _b1) * 100, 2) if _p1h is not None and _b1 is not None else None
    rs_4h = round((_p4h - _b4) * 100, 2) if _p4h is not None and _b4 is not None else None

    c = dict(
        symbol=sym,
        price=price,
        **bias,
        confluence={
            side + "_count": list(bias.values()).count(side + "ish") for side in ("bull", "bear")
        },
        regime=regime,
        adx_15m=adx,
        bb_width_ratio=bb["ratio"],
        bb_squeeze=bb["squeeze"],
        atr_15m=atr,
        min_stop_pct=MIN_STOP_PCT,
        min_stop_dist=max(1.5 * atr, price * MIN_STOP_PCT / 100),
        volatility_state=vol_state,
        vol_ratio_15m=vol_ratio,
        vwap_15m_24h=vwap(a.tail(96)),
        weekly_vwap=vwap(h[h.ts >= int(week.timestamp() * 1000)]) if weekly is not None else None,
        ema20_15m=ema(a, 20),
        ema50_15m=e50,
        rsi_15m=round(float(r15.iloc[-1]), 2),
        rsi_1h=round(float(rh.iloc[-1]), 2),
        rsi_div_1h=divergence(h, rh),
        rsi_div_4h=divergence(f, rsi_series(f)),
        macd_15m=macd(a),
        macd_1h=macd(h),
        ema20_1h=ema(h, 20),
        ema50_1h=ema(h, 50),
        funding_rate=funding,
        funding_percentile=pctl,
        funding_extreme=extreme,
        open_interest_contracts=oi,
        oi_change_30m_pct=oi30,
        oi_change_1h_pct=oi60,
        btc_corr_15m=correlation(ret, shared["btc_ret"]),
        btc_ret_1h=shared.get("btc_ret_1h"),
        btc_ret_4h=shared.get("btc_ret_4h"),
        rs_1h=rs_1h,
        rs_4h=rs_4h,
        btc_regime=shared["btc_regime"],
        fear_greed=shared["fear_greed"],
        btc_dominance=shared["btc_dominance"],
        session=sess,
        daily_open=daily,
        weekly_open=weekly,
        fib_zone_1h=zone,
        fib_near=bool(zone and zone[0] - atr <= price <= zone[1] + atr),
        volume_profile_1h=volume_profile(h),
        session_hl=session_hl(a, t),
        breakout_retest=breakout_retest(a, atr),
        inducement=detect_inducement(a, h, price, atr),
        displacement=check_displacement(a, h, atr),
        ltf_confirm=ltf_confirm(a, h),
        oi_funding_eval=evaluate_oi_funding(price, h, oi30, oi60, funding, pctl, extreme),
        cycle_sync=build_cycle_sync(dfs),
        smc_flags=flags,
        smc_15m=a_smc,
        smc_1h=h_smc,
        swings_15m={"highs": [v for i, v in highs[-3:]], "lows": [v for i, v in lows[-3:]]},
        last_candles_15m=a[COLUMNS[1:]].tail(15).to_dict(orient="records"),
        asof_utc=t.isoformat(),
        last_bar_ms=int(a.ts.iloc[-1]),
    )
    return c, ret


def ask_model(c, model_name=None):
    _m = model_name or LLM_MODEL
    _is_reasoner = "reasoner" in _m.lower()
    _timeout = STRONG_TIMEOUT_S if _is_reasoner else LLM_TIMEOUT_S
    _max_tokens = STRONG_MAX_TOKENS if _is_reasoner else LLM_MAX_TOKENS
    rules = f"""Ты аналитик swing/intraday на горизонте от часа до нескольких дней. Скальпинг исключён.
Четыре стратегии: SMC, TrendPullback, Breakout, CycleSync. SMC требует sweep + BOS/CHoCH + FVG или OB, флаг smc_bull_ready для buy, smc_bear_ready для sell. CycleSync: триггер — трёхсвечная модель (2-я свеча сняла экстремум 1-й и закрылась внутри неё, 3-я подтвердила) и body_ratio >= 0.6 на 4h или 6h. Нужна синхронизация со старшим ТФ: bias_12h или bias_1d в сторону сделки либо 12h_model/1d_model. Уровни бери из cycle_sync.4h_levels или 6h_levels: entry около mid_c3 или c3.close, stop за c2.low/high ± 0.2·atr, tp1 >= entry + 2·dist. Глубина свипа >= 0.25·atr, объём c2 >= 0.8 среднего. Учитывай ltf_confirm 15m: body_dir, micro_bos, vol_ok, ema_ok. tail_ratio <= 0.2; fake_bos на триггерном ТФ снижает score на 5 (учитывается программой).
При score < 85 для SMC обязателен displacement по направлению и запрещён unswept inducement по направлению.
TrendPullback требует тренда 1D/4H, отката к EMA20/50 на 1H или 15m и разворота. Исключи ranging.
Breakout требует пробоя 1H/15m, объёма 15m > 1.5 и удержания уровня. При score < 90 нужен ретест. Исключи ranging.
Против 4H нельзя всегда. Против 1D можно только при выравнивании 12H+6H+4H+1H в сторону сделки и score >= 85. При score < 85 исключи сделки против 1M и 1W вместе, пяти таймфреймов, BTC или дивергенции 4H. RS к BTC: rs_4h > 0 = лидер (приоритет buy), rs_4h < 0 = лаггард (снижай score или wait).
Учитывай экстремальные значения Fear & Greed (80 для buy, 20 для sell), OI и funding.
Числовые штрафы oi_funding_eval применит программа, не вычитай их повторно.
Учитывай Volume Profile, EMA, VWAP, уровни сессий, открытие дня и недели, Fib 0.618–0.786.
Стоп за экстремумом, расстояние не меньше min_stop_dist. R:R до TP1 >= {MIN_RR}, TP2 дальше по направлению.
Score 0–100 целый, это оценка условий. Ниже {MIN_SCORE} или при неопределённости выбирай wait.
Верни только JSON. action buy/sell/wait. strategy SMC/TrendPullback/Breakout/CycleSync/wait. reason кратко на русском.
Пример {{"action":"wait","strategy":"wait","entry":0,"stop":0,"tp1":0,"tp2":0,"score":0,"reason":"Нет подтверждения"}}"""
    body = dict(
        model=_m,
        max_tokens=_max_tokens,
        messages=[
            {"role": "system", "content": rules},
            {"role": "user", "content": json.dumps(c, ensure_ascii=False, allow_nan=False)},
        ],
    )
    if not _is_reasoner:
        body["temperature"] = 0.1
        body["response_format"] = {"type": "json_object"}
        if urlsplit(LLM_URL).hostname == "api.deepseek.com":
            body["thinking"] = {"type": "disabled"}

    last_exc = None
    response = None
    for attempt in range(LLM_RETRY_ATTEMPTS):
        try:
            response = requests.post(
                LLM_URL,
                headers={"Authorization": "Bearer " + API_KEY},
                json=body,
                timeout=_timeout,
                allow_redirects=False,
            )
            if response.status_code in (429, 500, 502, 503, 504) and attempt < LLM_RETRY_ATTEMPTS - 1:
                delay = 2 ** attempt
                ra = response.headers.get("Retry-After")
                if ra and str(ra).isdigit():
                    delay = min(int(ra), 15)
                time.sleep(delay)
                continue
            response.raise_for_status()
            break
        except requests.RequestException as exc:
            last_exc = exc
            if attempt < LLM_RETRY_ATTEMPTS - 1:
                time.sleep(2 ** attempt)
                continue
            raise
    else:
        raise last_exc or RuntimeError("LLM недоступно после ретраев")
    choice = response.json()["choices"][0]
    finish = choice.get("finish_reason")
    if finish not in {None, "stop"}:
        raise ValueError(f"Незавершённый ответ модели ({finish})")
    content = choice["message"]["content"]
    try:
        return json.loads(content)
    except Exception:
        _a = content.find("{")
        _b = content.rfind("}")
        if _a != -1 and _b > _a:
            return json.loads(content[_a:_b + 1])
        raise


def calc_position(entry, stop, account_size, risk_pct, leverage):
    dist = abs(entry - stop)
    if dist <= 0 or min(entry, stop, account_size, risk_pct, leverage) <= 0:
        raise ValueError("Некорректный риск")
    qty = min(account_size * risk_pct / 100 / dist, account_size * leverage / entry)
    return dict(qty=qty, notional=qty * entry, margin=qty * entry / leverage, risk_usd=dist * qty)


# Правила без LLM (rule_score / rule_signal)
def rule_score(c, action):
    side = "bull" if action == "buy" else "bear"
    opp = "bear" if side == "bull" else "bull"
    f = c["smc_flags"]
    s = 50
    s += 15 if f["smc_" + side + "_ready"] else 0
    s += 5 if f[side + "_sweep"] else 0
    s += 5 if f[side + "_bos_choch"] else 0
    s += 4 if f[side + "_fvg_near"] else 0
    s += 4 if f[side + "_ob_near"] else 0
    s += 8 if c["displacement"][side] else 0
    s -= 10 if c["inducement"][side + "_unswept"] else 0
    s += 6 if c["bias_4h"] == side + "ish" else 0
    s += 4 if c["bias_1d"] == side + "ish" else 0
    s += 2 * min(c["confluence"][side + "_count"], 7)
    if c["regime"].startswith("trending"):
        s += 4 if ((c["regime"] == "trending_up") == (side == "bull")) else -4
    rs = c.get("rs_4h")
    if rs is not None:
        good = (side == "bull" and rs > 0) or (side == "bear" and rs < 0)
        s += 5 if good else -5
    if c["bias_4h"] == opp + "ish":
        s -= 20
    if c["bias_1d"] == opp + "ish":
        s -= 10
    return max(0, min(100, s))


def rule_signal(c):
    rb, rs = rule_score(c, "buy"), rule_score(c, "sell")
    side = "buy" if rb >= rs else "sell"
    sc = max(rb, rs)
    if sc < MIN_SCORE:
        return {"action": "wait", "strategy": "wait", "score": sc, "reason": "rule: ниже порога"}
    d = 1 if side == "buy" else -1
    entry = c["price"]
    risk = c["min_stop_dist"]
    stop = entry - d * risk
    tp1 = entry + d * MIN_RR * risk
    tp2 = entry + d * (MIN_RR + 1.5) * risk
    s_side = "bull" if side == "buy" else "bear"
    if c["smc_flags"]["smc_" + s_side + "_ready"]:
        strategy = "SMC"
    elif c["breakout_retest"][s_side] and c["vol_ratio_15m"] > 1.5:
        strategy = "Breakout"
    elif c["regime"] in ("trending_up", "trending_down"):
        strategy = "TrendPullback"
    else:
        strategy = "SMC"
    return {
        "action": side,
        "strategy": strategy,
        "entry": entry,
        "stop": stop,
        "tp1": tp1,
        "tp2": tp2,
        "score": int(sc),
        "reason": "rule: deterministic",
    }


def evaluate(c, signal):
    if not isinstance(signal, dict):
        raise ValueError("Ожидался словарь")
    action = signal.get("action")
    strategy = signal.get("strategy", "wait")
    raw = number(signal["score"])
    if not raw.is_integer() or not 0 <= raw <= 100 or action not in ("buy", "sell", "wait"):
        raise ValueError("Неверные action или score")
    oi = c["oi_funding_eval"]
    penalty = oi.get("penalty_" + action, 0)
    if action in ("buy", "sell") and isinstance(strategy, str) and strategy == "CycleSync":
        cy0 = c.get("cycle_sync", {})
        side0 = "bull" if action == "buy" else "bear"
        fb_key = "upside" if action == "buy" else "downside"
        for tf in ("4h", "6h"):
            if (
                cy0.get(tf + "_model", {}).get(side0)
                and cy0.get(tf + "_candle", {}).get("body_ratio", 0) >= 0.6
                and cy0.get(tf + "_fake_bos", {}).get(fb_key)
            ):
                penalty += CYCLE_FAKE_BOS_PENALTY
                break
    score = max(0, int(raw) - penalty)
    flags = c["smc_flags"]
    row = dict(
        symbol=c["symbol"],
        ts_utc=c["asof_utc"],
        strategy=strategy,
        action=action,
        raw_score=int(raw),
        penalty=penalty,
        score=score,
        regime=c["regime"],
        session=c["session"],
        smc_bull=flags["smc_bull_ready"],
        smc_bear=flags["smc_bear_ready"],
        funding=c["funding_rate"],
        oi_change_30m=c["oi_change_30m_pct"],
        fib_near=c["fib_near"],
        rs_1h=c.get("rs_1h"),
        rs_4h=c.get("rs_4h"),
        strong_confirmed=False,
        weak_raw_score=None,
        weak_score=None,
        reason=" ".join(str(signal.get("reason", "")).split())[:300],
    )
    row.update({tf.upper(): c["bias_" + tf] for tf in TF})

    def result(status):
        return dict(row, status=status)

    if action == "wait":
        return result("WAIT")
    if not isinstance(strategy, str) or strategy not in STRATEGIES:
        return result("BLOCKED_STRATEGY")
    if score < MIN_SCORE:
        return result("BLOCKED_SCORE")
    d = 1 if action == "buy" else -1
    side, opp = ("bull", "bear") if d == 1 else ("bear", "bull")
    try:
        entry, stop, tp1, tp2 = (number(signal[k]) for k in ("entry", "stop", "tp1", "tp2"))
    except (KeyError, TypeError, ValueError, OverflowError):
        return result("BLOCKED_BAD_LEVELS")
    row.update(entry=entry, stop=stop, tp1=tp1, tp2=tp2)
    if min(entry, stop, tp1, tp2) <= 0 or not d * stop < d * entry < d * tp1 < d * tp2:
        return result("BLOCKED_INVALID_LEVELS_" + action.upper())
    if abs(entry - c["price"]) / c["price"] > 0.03:
        return result("BLOCKED_ENTRY_FAR")

    def pools(key):
        return c["smc_15m"][key][-2:] + c["smc_1h"][key][-2:]

    entry, stop, moved = adjust_stop_away_from_pools(
        action, entry, stop, pools("eqh"), pools("eql"), c["atr_15m"]
    )
    if stop <= 0:
        return result("BLOCKED_ADJUSTED_STOP")
    if STOP_JITTER_ATR > 0:
        seed = f"{c['symbol']}-{int(c['last_bar_ms']) // 900000}-{action}"
        jitter = random.Random(seed).uniform(0, STOP_JITTER_ATR) * c["atr_15m"]
        if jitter > 0:
            stop = stop - d * jitter
            moved = True
    if stop <= 0:
        return result("BLOCKED_ADJUSTED_STOP")
    dist = abs(entry - stop)
    rr = abs(tp1 - entry) / dist
    stop_pct = dist / entry * 100
    if not (math.isfinite(rr) and math.isfinite(stop_pct)):
        return result("BLOCKED_BAD_LEVELS")
    row.update(stop=stop, stop_adjusted=moved, stop_pct=stop_pct, rr=rr)
    if dist + entry * 1e-12 < max(c["min_stop_dist"], entry * MIN_STOP_PCT / 100):
        return result("BLOCKED_STOP_TOO_TIGHT")
    if rr + 1e-12 < MIN_RR:
        return result("BLOCKED_RR_LOW")

    if c["bias_4h"] == opp + "ish":
        return result("BLOCKED_4H")
    if c["bias_1d"] == opp + "ish":
        _strong_align = (
            c["bias_12h"] == side + "ish"
            and c["bias_6h"] == side + "ish"
            and c["bias_4h"] == side + "ish"
            and c["bias_1h"] == side + "ish"
        )
        if not (_strong_align and score >= 85):
            return result("BLOCKED_1D")

    _rs4 = c.get("rs_4h")
    if _rs4 is not None:
        if d == 1 and _rs4 < -RS_BLOCK_THRESHOLD:
            return result("BLOCKED_RS_BTC")
        if d == -1 and _rs4 > RS_BLOCK_THRESHOLD:
            return result("BLOCKED_RS_BTC")

    _btc1 = c.get("btc_ret_1h")
    if _btc1 is not None:
        if d == 1 and _btc1 <= -BTC_CASCADE_PCT / 100:
            return result("BLOCKED_BTC_CASCADE")
        if d == -1 and _btc1 >= BTC_CASCADE_PCT / 100:
            return result("BLOCKED_BTC_CASCADE")

    if strategy == "CycleSync":
        cy = c.get("cycle_sync", {})
        trigger_tfs = [
            tf
            for tf in ("4h", "6h")
            if cy.get(tf + "_model", {}).get(side)
            and cy.get(tf + "_candle", {}).get("body_ratio", 0) >= 0.6
        ]
        if not trigger_tfs:
            ok_model = any(cy.get(tf + "_model", {}).get(side) for tf in ("4h", "6h", "12h", "1d"))
            return result(
                "BLOCKED_CYCLESYNC_NO_TRIGGER" if ok_model else "BLOCKED_CYCLESYNC_NO_MODEL"
            )
        sync_ok = (
            c["bias_12h"] == side + "ish"
            or c["bias_1d"] == side + "ish"
            or cy.get("12h_model", {}).get(side)
            or cy.get("1d_model", {}).get(side)
        )
        if score < 85 and not sync_ok:
            return result("BLOCKED_CYCLESYNC_NO_SYNC")
        lv = {}
        for tf in trigger_tfs:
            if cy.get(tf + "_levels"):
                lv = cy[tf + "_levels"]
                break
        if lv:
            depth_key = "bull_sweep_depth_atr" if side == "bull" else "bear_sweep_depth_atr"
            depth = lv.get(depth_key)
            if score < 85 and (depth is None or depth < CYCLE_MIN_SWEEP_ATR):
                return result("BLOCKED_CYCLESYNC_SHALLOW_SWEEP")
            vc2 = lv.get("vol_ratio_c2")
            if score < 85 and vc2 is not None and vc2 < CYCLE_MIN_SWEEP_VOL:
                return result("BLOCKED_CYCLESYNC_WEAK_SWEEP_VOL")
            c3_key = "high" if d == 1 else "low"
            c3_level = lv.get("c3", {}).get(c3_key)
            atr_lv = lv.get("atr") or 0
            if c3_level is not None and atr_lv > 0 and d * (entry - c3_level) > 0.5 * atr_lv:
                return result("BLOCKED_CYCLESYNC_LATE")
        if score < 85:
            lt = c.get("ltf_confirm", {}).get(side, {})
            if not lt.get("body_dir", False) and c.get("displacement", {}).get(opp, False):
                return result("BLOCKED_CYCLESYNC_15M_AGAINST")
            if lt.get("score", 0) < 2:
                return result("BLOCKED_CYCLESYNC_NO_LTF")
    if strategy == "SMC" and not flags["smc_" + side + "_ready"]:
        return result("BLOCKED_SMC_MISSING_" + side.upper())
    if strategy == "Breakout":
        if c["regime"] == "ranging":
            return result("BLOCKED_BREAKOUT_RANGING")
        if not flags[side + "_bos_choch"] or c["vol_ratio_15m"] <= 1.5:
            return result("BLOCKED_BREAKOUT_STRUCTURE_VOLUME")
        if not c["breakout_retest"][side] and score < 90:
            return result("BLOCKED_BREAKOUT_NO_RETEST")
    if strategy == "TrendPullback":
        if c["regime"] == "ranging":
            return result("BLOCKED_PULLBACK_RANGING")
        if c["bias_4h"] != side + "ish" and c["bias_1d"] != side + "ish":
            return result("BLOCKED_PULLBACK_NO_TREND")

    if score < 85:
        if c["bias_1M"] == c["bias_1w"] == opp + "ish":
            return result("BLOCKED_MACRO_1M_1W")
        if c["confluence"][opp + "_count"] >= 5:
            return result("BLOCKED_CONFLUENCE_" + opp.upper())
        if c["btc_regime"] == opp + "ish":
            return result("BLOCKED_BTC_" + opp.upper() + "ISH")
        fg = (c["fear_greed"] or {}).get("value", 50)
        if (d == 1 and fg >= 80) or (d == -1 and fg <= 20):
            return result("BLOCKED_FEAR_GREED")
        if c["rsi_div_4h"] == opp + "ish":
            return result("BLOCKED_DIV_4H")
        if strategy == "SMC":
            if c["inducement"][side + "_unswept"]:
                return result("BLOCKED_IDM_" + side.upper() + "_UNSWEPT")
            if not c["displacement"][side]:
                return result("BLOCKED_NO_" + side.upper() + "_DISPLACEMENT")

    oi_block = oi.get("block_" + action)
    if oi_block:
        _sq_ok = (
            oi_block in ("BLOCKED_OI_SHORT_COVERING", "BLOCKED_OI_LONG_LIQUIDATION")
            and c.get("displacement", {}).get(side, False)
            and _rs4 is not None
            and ((action == "buy" and _rs4 > 0) or (action == "sell" and _rs4 < 0))
            and (c["bias_4h"] == side + "ish" or c["bias_6h"] == side + "ish")
        )
        if not _sq_ok:
            return result(oi_block)
    if c["funding_extreme"] and d * (c["funding_rate"] or 0) > 0:
        return result("BLOCKED_FUNDING_EXTREME")
    return result("CANDIDATE")


# Учёт гипотетических сделок по закрытым минутным свечам после публикации.
def track_new(row, ts):
    start = (int(ts) // 60 + 1) * 60
    return {
        **{k: row[k] for k in ("symbol", "action", "strategy", "score", "entry", "stop", "tp1", "tp2")},
        "ts_sent": int(ts),
        "ts_entry": None,
        "next_ts": start,
        "deadline": start + 3600 * TIME_STOP_HOURS,
        "mfe_pct": 0.0,
        "mae_pct": 0.0,
        "tp1_hit": False,
        "tp1_hit_ts": None,
    }


def advance(s, bars):
    """Возвращает (итог, события). При пропуске минуты курсор не перескакивает через неё."""
    events = []
    d = 1 if s["action"] == "buy" else -1
    entry = s["entry"]
    risk = abs(entry - s["stop"])
    r1 = abs(s["tp1"] - entry) / risk
    r2 = abs(s["tp2"] - entry) / risk

    def excursion(fav, adv):
        s["mfe_pct"] = max(s["mfe_pct"], fav / entry * 100)
        s["mae_pct"] = max(s["mae_pct"], adv / entry * 100)

    def close(code, gross):
        _stop_pct = abs(s["entry"] - s["stop"]) / s["entry"] * 100 if s["entry"] else 0.0
        _costs_r = 2 * (FEE_PCT_PER_SIDE + SLIPPAGE_PCT) / _stop_pct if _stop_pct > 0 else 0.0
        return dict(
            symbol=s["symbol"],
            ts_sent=iso(s["ts_sent"]),
            ts_entry=iso(s["ts_entry"]) if s["ts_entry"] is not None else None,
            ts_closed=iso(s["next_ts"]),
            result=code,
            hours_to_result=round((s["next_ts"] - s["ts_sent"]) / 3600, 4),
            gross_r=None if gross is None else round(gross, 6),
            net_r=None if gross is None else round(gross - _costs_r, 6),
            mfe_pct=round(s["mfe_pct"], 6),
            mae_pct=round(s["mae_pct"], 6),
            **{
                k: s[k]
                for k in ("strategy", "action", "entry", "stop", "tp1", "tp2", "score", "tp1_hit")
            },
        ), events

    for b in bars.itertuples(index=False):
        ts = int(b.ts) // 1000
        if ts < s["next_ts"]:
            continue
        if ts != s["next_ts"] or ts >= s["deadline"]:
            break
        s["next_ts"] = ts + 60
        entered_now = s["ts_entry"] is None
        if entered_now:
            if not b.low <= entry <= b.high:
                if s["next_ts"] == s["deadline"]:
                    return close("UNFILLED", None)
                continue
            s["ts_entry"] = ts
            events.append("ENTRY")
        fav_edge, adv_edge = (b.high, b.low) if d == 1 else (b.low, b.high)
        fav = d * (fav_edge - entry)
        adv = d * (entry - adv_edge)
        hit1 = d * (fav_edge - s["tp1"]) >= 0
        hit2 = d * (fav_edge - s["tp2"]) >= 0
        stop = d * (adv_edge - (entry if s["tp1_hit"] else s["stop"])) <= 0
        if entered_now and (stop or hit1):
            return close("AMBIGUOUS", None)
        if stop and (hit2 if s["tp1_hit"] else hit1):
            return close("AMBIGUOUS", None)
        if stop:
            if s["tp1_hit"]:
                return close("BE_AFTER_TP1", 0.5 * r1)
            excursion(0, risk)
            return close("STOP", -1.0)
        if hit1 and not s["tp1_hit"]:
            s["tp1_hit"] = True
            s["tp1_hit_ts"] = ts
            excursion(abs(s["tp1"] - entry), 0)
            events.append("TP1")
            if adv >= 0:
                if not hit2 and d * (b.close - entry) <= 0:
                    return close("BE_AFTER_TP1", 0.5 * r1)
                return close("AMBIGUOUS", None)
        if hit2:
            excursion(abs(s["tp2"] - entry), 0)
            return close("TP2", 0.5 * (r1 + r2))
        if entered_now:
            excursion(d * (b.close - entry), d * (entry - b.close))
        else:
            excursion(fav, adv)
        if s["next_ts"] == s["deadline"]:
            last = d * (b.close - entry) / risk
            return close("TIMEOUT", 0.5 * (r1 + last) if s["tp1_hit"] else last)
    return None, events


def book_result(state, row):
    st = state["stats"]
    result = row["result"]
    for bucket in (st, st["by_strategy"].setdefault(row["strategy"], counts())):
        if row["tp1_hit"]:
            bucket["tp1_hits"] += 1
        if result in ("UNFILLED", "AMBIGUOUS"):
            bucket[result.lower()] += 1
            continue
        bucket["closed_total"] += 1
        r = row["gross_r"]
        bucket["gross_r"] = round(bucket["gross_r"] + r, 6)
        bucket["net_r"] = round(bucket.get("net_r", 0) + (row.get("net_r") or 0), 6)
        bucket["wins" if r > 0 else "losses" if r < 0 else "flat"] += 1
        if result == "TIMEOUT":
            bucket["timeouts"] += 1
        if result == "TP2":
            bucket["tp2_hits"] += 1
    state["results_pending"].append(row)
    del state["open_signals"][row["symbol"]]
    if result == "STOP":
        try:
            ts = int(datetime.fromisoformat(row["ts_closed"]).timestamp())
        except Exception:
            ts = int(time.time())
        state.setdefault("last_stops", {})[row["symbol"]] = ts
    if result not in ("UNFILLED", "AMBIGUOUS"):
        day = (row.get("ts_closed") or "")[:10]
        if day:
            rb = state.setdefault("r_by_day", {})
            rb[day] = round(rb.get(day, 0) + (row.get("net_r") or 0), 6)
        if result == "STOP":
            state["consecutive_stops"] = int(state.get("consecutive_stops", 0)) + 1
        else:
            state["consecutive_stops"] = 0


def check_kill_switch(state, t):
    if state["paused"]:
        return
    stops = int(state.get("consecutive_stops", 0))
    since = (t.date() - timedelta(days=7)).isoformat()
    week = sum(v for k, v in state.get("r_by_day", {}).items() if k >= since)
    reason = None
    if stops >= KILL_CONSECUTIVE_STOPS:
        reason = f"{stops} стопов подряд"
    elif week <= KILL_WEEK_NET_R:
        reason = f"net_r за 7 дней {week:+.2f}R"
    if reason:
        state["paused"] = True
        state["kill_switch_reason"] = reason
        send_tg(f"🛑 Kill-switch: {reason}. Новые сигналы остановлены. /resume после разбора.")


def _update_messages(sym, s, events, result, partial=False):
    parts = []
    if "GAP" in events:
        parts.append("Пропуск минутных свечей. Учёт приостановлен до получения данных.")
    if "ENTRY" in events:
        parts.append(f"Касание входа {s['entry']}.")
    if "TP1" in events:
        parts.append(f"TP1 {s['tp1']}. В модели закрыто 50%, стоп остатка на входе.")
    if result:
        value = result["gross_r"]
        outcome = f"{value:+.3f}R до издержек" if value is not None else "в винрейт не входит"
        net = result.get("net_r")
        if net is not None:
            outcome += f" · {net:+.3f}R net"
        parts.append(f"{result['result']} · {outcome} · {result['hours_to_result']:.2f} ч от сигнала")
    if partial and parts:
        parts.append("(частичный прогресс, данные неполные)")
    if not parts:
        return None
    return "Учёт сигнала " + sym + "\n" + "\n".join(parts)


def update_open_signals(ex, state, t):
    for sym, old in list(state["open_signals"].items()):
        s = old.copy()
        end = min(int(t.timestamp()) // 60 * 60, s["deadline"])
        events = []
        result = None
        error_kind = None
        try:
            while s["next_ts"] < end:
                start = s["next_ts"]
                until = min(start + 900 * 60, end)
                raw = retry(
                    ex.fetch_ohlcv,
                    market(ex, sym),
                    timeframe="1m",
                    since=start * 1000,
                    limit=min((until - start) // 60 + 1, 1000),
                )
                bars = clean_bars(raw, "1m", until * 1000)
                result, notes = advance(s, bars)
                events.extend(notes)
                if result:
                    break
                if start == s["next_ts"]:
                    print(sym, "Нет непрерывных 1m с", iso(start))
                    if s.get("gap_at") != start:
                        s["gap_at"] = start
                        events.append("GAP")
                    break
                s.pop("gap_at", None)
        except Exception as exc:
            error_kind = type(exc).__name__
            print(sym, "Ошибка минутных свечей", error_kind)

        if error_kind:
            fails = int(old.get("data_failures", 0)) + 1
            s["data_failures"] = fails
            state["open_signals"][sym] = s
            save_state(state)
            msg = _update_messages(sym, s, events, None, partial=True)
            if msg:
                send_tg(msg)
            if fails == 3:
                send_tg(f"⚠️ {sym} · 3 сбоя загрузки минутных свечей. Результат пока не определён.")
            continue

        s.pop("data_failures", None)
        state["open_signals"][sym] = s
        if result:
            book_result(state, result)
        save_state(state)
        flush_results(state)
        msg = _update_messages(sym, s, events, result)
        if msg:
            send_tg(msg)


# Telegram
def send_tg(text):
    try:
        for attempt in range(2):
            r = requests.post(
                f"https://api.telegram.org/bot{TOKEN}/sendMessage",
                json={"chat_id": CHAT, "text": text[:3600]},
                timeout=20,
                allow_redirects=False,
            )
            if r.status_code == 429 and not attempt:
                delay = int(r.json().get("parameters", {}).get("retry_after", 2))
                if 0 < delay <= 10:
                    time.sleep(delay)
                    continue
            r.raise_for_status()
            payload = r.json()
            if payload.get("ok") is True and payload["result"].get("message_id"):
                return int(payload["result"].get("date") or time.time())
            print("Telegram не подтвердил доставку")
            break
    except Exception as exc:
        print("Ошибка Telegram", type(exc).__name__)
    return None


def status_text(state):
    opens = [
        s + (" (ожидание)" if x["ts_entry"] is None else " (вход)")
        for s, x in state["open_signals"].items()
    ]
    ks = state.get("kill_switch_reason")
    ks_line = f"\nKill-switch: {ks}" if ks else ""
    return (
        f"Статус · {state['last_run_utc'] or 'первый запуск'}\n"
        f"Пауза новых сигналов {'да' if state['paused'] else 'нет'}{ks_line}\n"
        f"Лимиты {MAX_SIGNALS_PER_RUN} за запуск, {MAX_SIGNALS_PER_DAY} за день UTC\n"
        f"Score ≥ {MIN_SCORE}, R:R ≥ {MIN_RR}\n"
        f"Cooldown {COOLDOWN_MIN} мин, после стопа {COOLDOWN_AFTER_STOP_MIN} мин\n"
        f"Отслеживаю {', '.join(opens) or '0'}\n"
        f"Сбоев подряд {state['consecutive_failures']} · стопов подряд {state.get('consecutive_stops', 0)}"
    )


def stats_text(state):
    st = state["stats"]
    wr = f"{100 * st['wins'] / st['closed_total']:.1f}%" if st["closed_total"] else "—"
    costs = 2 * (FEE_PCT_PER_SIDE + SLIPPAGE_PCT)
    lines = [
        f"Учёт сигналов · gross и net (издержки ≈ {costs:.3f}% на круг)",
        f"Отправлено {st['total_signals']}, в работе {len(state['open_signals'])}",
        f"Закрыто однозначно {st['closed_total']}, из них по времени {st['timeouts']}",
        f"Плюс {st['wins']} / минус {st['losses']} / ноль {st['flat']}. Винрейт {wr}",
        f"Без входа {st['unfilled']}, неясный порядок {st['ambiguous']}",
        f"TP1 в завершённых {st['tp1_hits']}, TP2 {st['tp2_hits']}, сумма "
        f"{st['gross_r']:+.2f}R gross / {st.get('net_r', 0.0):+.2f}R net",
    ]
    for k, v in st["by_strategy"].items():
        lines.append(
            f"{k} · W {v['wins']} / L {v['losses']} / "
            f"{v['gross_r']:+.2f}R gross / {v.get('net_r', 0.0):+.2f}R net"
        )
    return "\n".join(lines)


def daily_summary_text(state, t):
    today = t.date().isoformat()
    near = sorted(state["near_misses"].items(), key=lambda it: it[1]["score"], reverse=True)
    return (
        f"{today} UTC · сигналов сегодня {state['daily_counts'].get(today, 0)}/{MAX_SIGNALS_PER_DAY}\n"
        + stats_text(state)
        + "\nБлизко к порогу за сутки · "
        + (", ".join(f"{s} {info['score']}" for s, info in near[:3]) or "нет")
    )


def blocks_text():
    path = DATA / "signals_log.csv"
    if not path.exists():
        return "Журнал ещё пуст."
    try:
        with path.open(encoding="utf-8", newline="") as f:
            rows = list(csv.DictReader(f))[-500:]
    except Exception:
        return "Не удалось прочитать журнал."
    from collections import Counter

    top = Counter((r.get("status") or "?").strip() for r in rows).most_common(15)
    lines = ["Статусы последних 500 строк signals_log.csv:"]
    lines.extend(f"{status}: {cnt}" for status, cnt in top)
    return "\n".join(lines)


def poll_telegram(state):
    try:
        r = requests.get(
            f"https://api.telegram.org/bot{TOKEN}/getUpdates",
            params={"offset": state["tg_offset"], "timeout": 1},
            timeout=12,
            allow_redirects=False,
        )
        r.raise_for_status()
        data = r.json()
        if data.get("ok") is not True:
            return False
        updates = data["result"]
    except Exception as exc:
        print("Не удалось получить команды", type(exc).__name__)
        return False
    for update in updates:
        state["tg_offset"] = int(update["update_id"]) + 1
        msg = update.get("message") or {}
        if str(msg.get("chat", {}).get("id")) != CHAT:
            continue
        if ADMIN and str(msg.get("from", {}).get("id")) != ADMIN:
            continue
        word = (msg.get("text") or "").strip().lower().split()
        if not word:
            continue
        cmd = word[0].split("@")[0]
        if cmd in ("/pause", "/resume"):
            state["paused"] = cmd == "/pause"
            if cmd == "/resume":
                state["consecutive_stops"] = 0
                state["kill_switch_reason"] = None
            save_state(state)
            send_tg(
                "Новые сигналы на паузе. Учёт прежних продолжается. /resume"
                if state["paused"]
                else "Новые сигналы снова разрешены."
            )
        elif cmd == "/status":
            send_tg(status_text(state))
        elif cmd == "/stats":
            send_tg(stats_text(state))
        elif cmd == "/blocks":
            send_tg(blocks_text())
        elif cmd == "/start":
            send_tg("SMC · анализ сигналов без ордеров. /status /stats /blocks /pause /resume")
    save_state(state)
    return len(updates) < 100


def fmt(num):
    return "—" if num is None else f"{num:.10g}"


def fmt_session_hl(shl):
    if not shl:
        return "—"
    out = []
    for name in ("asia", "london", "ny"):
        w = shl.get(name)
        if not w:
            continue
        marks = ""
        if shl.get(name + "_high_swept"):
            marks += "↑"
        if shl.get(name + "_low_swept"):
            marks += "↓"
        out.append(f"{name} {fmt(w['high'])}/{fmt(w['low'])}{marks}")
    return " · ".join(out) or "—"


def messages(row, c):
    entry, stop = row["entry"], row["stop"]
    pos = calc_position(entry, stop, ACCOUNT_SIZE, RISK_PER_TRADE_PCT, LEVERAGE)
    bull = row["action"] == "buy"
    side = "bull" if bull else "bear"
    strong_tag = " ✅" if row.get("strong_confirmed") else ""
    short = (
        f"{'🟢' if bull else '🔴'} {row['symbol']} {row['action'].upper()} · "
        f"{row['strategy']} · {row['score']}/100{strong_tag}\n"
        f"Вход {fmt(entry)} · стоп {fmt(stop)} ({row['stop_pct']:.2f}%)\n"
        f"TP1 {fmt(row['tp1'])} · TP2 {fmt(row['tp2'])} · R:R {row['rr']:.2f}\n"
        f"Расчёт ≈ {fmt(pos['qty'])} ед. актива · {pos['notional']:.2f} USDT\n"
        f"Риск до издержек {pos['risk_usd']:.2f} USDT · маржа ×{LEVERAGE} ≈ {pos['margin']:.2f} USDT\n"
        f"Модель на {TIME_STOP_HOURS} ч · 50% на TP1, стоп остатка на вход, выход на TP2. Ордеров нет."
    )
    vp = c["volume_profile_1h"] or {}
    flags = c["smc_flags"]
    lt = c.get("ltf_confirm", {}).get(side, {})
    extra = [
        row["symbol"] + " · " + c["asof_utc"],
        " | ".join(f"{tf} {c['bias_' + tf]}" for tf in TF),
        f"Тренды {c['confluence']} · {c['regime']} · ADX {c['adx_15m']} · "
        f"BBx {c['bb_width_ratio']} · {c['session']}",
        "SMC · "
        + " / ".join(
            k + " " + str(flags[side + "_" + k]) for k in ("sweep", "bos_choch", "fvg_near", "ob_near")
        ),
        "CycleSync · "
        + " · ".join(
            tf
            + " "
            + (
                "B"
                if c.get("cycle_sync", {}).get(tf + "_model", {}).get("bull")
                else "S"
                if c.get("cycle_sync", {}).get(tf + "_model", {}).get("bear")
                else "-"
            )
            for tf in ("4h", "6h", "12h", "1d")
        ),
        f"LTF-подтверждение 15m {side}: {lt.get('score', 0)}/4 "
        f"(body {lt.get('body_dir')}, bos {lt.get('micro_bos')}, vol {lt.get('vol_ok')}, ema {lt.get('ema_ok')})",
        f"EQH {flags['eqh_swept']} · EQL {flags['eql_swept']} · ретест {c['breakout_retest'][side]}",
        f"IDM unswept {c['inducement'][side + '_unswept']} · импульс {c['displacement'][side]} · "
        f"сдвиг SL {row['stop_adjusted']}",
        f"ATR {fmt(c['atr_15m'])} · мин. стоп {fmt(c['min_stop_dist'])} · {c['volatility_state']}",
        f"VWAP 24ч {fmt(c['vwap_15m_24h'])} / неделя {fmt(c['weekly_vwap'])} · RSI {c['rsi_15m']}",
        f"Дивергенции 1ч {c['rsi_div_1h']}, 4ч {c['rsi_div_4h']}",
        f"POC {fmt(vp.get('poc'))} · VAH {fmt(vp.get('vah'))} · VAL {fmt(vp.get('val'))} · {vp.get('position', '—')}",
        f"Сессии UTC {fmt_session_hl(c['session_hl'])}",
        f"Funding {fmt(c['funding_rate'])} · процентиль {fmt(c['funding_percentile'])} · "
        f"экстремум {c['funding_extreme']}",
        f"Изменение OI (%) 30м {fmt(c['oi_change_30m_pct'])} / 1ч {fmt(c['oi_change_1h_pct'])}",
        f"RS к BTC (п.п.) 1ч {fmt(c.get('rs_1h'))} / 4ч {fmt(c.get('rs_4h'))}",
        f"BTC {c['btc_regime']} · F&G {fmt((c['fear_greed'] or {}).get('value'))} · "
        f"доминация {fmt(c['btc_dominance'])} · корр. {fmt(c['btc_corr_15m'])}",
        f"Открытие дня {fmt(c['daily_open'])} / недели {fmt(c['weekly_open'])} · Fib {c['fib_near']}",
        f"Оценка {row['raw_score']} − {row['penalty']} = {row['score']} · {c['oi_funding_eval']['summary']}",
        f"Подтверждена сильной моделью: {row.get('strong_confirmed', False)}",
        "Комментарий модели · " + row["reason"],
    ]
    return short, "\n".join(extra)


def eligibility(state, sym, t):
    if sym in state["open_signals"]:
        return "BLOCKED_OPEN_POSITION"
    if t.timestamp() - state["last_signals"].get(sym, 0) < COOLDOWN_MIN * 60:
        return "BLOCKED_COOLDOWN"
    _ls = state.get("last_stops", {}).get(sym, 0)
    if _ls and t.timestamp() - _ls < COOLDOWN_AFTER_STOP_MIN * 60:
        return "BLOCKED_POST_STOP"
    if state["daily_counts"].get(t.date().isoformat(), 0) >= MAX_SIGNALS_PER_DAY:
        return "BLOCKED_DAILY_LIMIT"
    return None


def log(row, status):
    print(row["symbol"], status)
    write_csv("signals_log.csv", LOG_FIELDS, dict(row, status=status))


def liquidity_gate(ex, sym, notional):
    try:
        name = market(ex, sym)
        t = ex.fetch_ticker(name)
        qv = t.get("quoteVolume")
        if qv is not None and qv < MIN_24H_QUOTE_VOLUME:
            return "BLOCKED_VOLUME_24H"
        ob = ex.fetch_order_book(name, 50)
        bids, asks = ob.get("bids") or [], ob.get("asks") or []
        if not bids or not asks:
            return "BLOCKED_ORDERBOOK"
        bid, ask = float(bids[0][0]), float(asks[0][0])
        mid = (bid + ask) / 2
        if mid <= 0:
            return "BLOCKED_ORDERBOOK"
        if (ask - bid) / mid * 100 > MAX_SPREAD_PCT:
            return "BLOCKED_SPREAD"
        depth = sum(float(p) * float(q) for p, q in bids if float(p) >= mid * 0.99)
        depth += sum(float(p) * float(q) for p, q in asks if float(p) <= mid * 1.01)
        if depth < MIN_DEPTH_MULT * notional:
            return "BLOCKED_DEPTH"
    except Exception as exc:
        print("liquidity_gate", sym, type(exc).__name__)
        return "BLOCKED_LIQUIDITY_CHECK"
    return None


def open_position_returns(ex, state, t):
    ms = int(t.timestamp() * 1000)
    out = {}
    for sym in list(state["open_signals"].keys()):
        try:
            out[sym] = returns(fetch(ex, sym, "15m", 80, ms))
        except Exception:
            continue
    return out


def publish(ex, state, candidates):
    selected = []
    failures = 0
    open_rets = open_position_returns(ex, state, utcnow())
    for row, c, ret in sorted(candidates, key=lambda cand: cand[0]["score"], reverse=True):
        sym = row["symbol"]
        now = utcnow()
        code = eligibility(state, sym, now)
        if len(selected) >= MAX_SIGNALS_PER_RUN:
            code = "BLOCKED_MAX_PER_RUN"
        elif state["paused"] or blocked_time(now):
            code = "BLOCKED_TIME"
        elif in_funding_window(now):
            code = "BLOCKED_FUNDING_WINDOW"
        elif int(now.timestamp() * 1000) >= c["last_bar_ms"] + 2 * 900000:
            code = "BLOCKED_STALE_CANDLE"
        if not code:
            for chosen, other in selected:
                corr = correlation(ret, other)
                if corr is None or abs(corr) > MAX_CANDIDATE_CORR:
                    code = "BLOCKED_CORR_" + chosen
                    break
        if not code:
            for open_sym, oret in open_rets.items():
                corr = correlation(ret, oret)
                if corr is not None and abs(corr) > MAX_CANDIDATE_CORR:
                    code = "BLOCKED_CORR_OPEN_" + open_sym
                    break
        if not code:
            _pos = calc_position(
                row["entry"], row["stop"], ACCOUNT_SIZE, RISK_PER_TRADE_PCT, LEVERAGE
            )
            code = liquidity_gate(ex, sym, _pos["notional"])
        if code:
            log(row, code)
            continue
        short, full = messages(row, c)
        ts = send_tg(short)
        if not ts:
            log(row, "SEND_FAILED")
            failures += 1
            continue
        ts = max(int(ts), int(now.timestamp()))
        day = datetime.fromtimestamp(ts, UTC).date().isoformat()
        state["last_signals"][sym] = ts
        state["daily_counts"][day] = state["daily_counts"].get(day, 0) + 1
        state["stats"]["total_signals"] += 1
        state["open_signals"][sym] = track_new(row, ts)
        state["near_misses"].pop(sym, None)
        selected.append((sym, ret))
        save_state(state)
        time.sleep(1.5)
        details = send_tg(full)
        log(dict(row, ts_utc=iso(ts)), "SENT" if details else "SENT_SHORT_ONLY")
    return len(selected), failures


def record_failure(state, failed):
    if failed:
        state["consecutive_failures"] = int(state.get("consecutive_failures", 0)) + 1
        now = int(time.time())
        last = int(state.get("last_failure_alert_at", 0))
        if state["consecutive_failures"] >= 3 and (not last or now - last >= 3600):
            send_tg(
                f"⚠️ Сбоев подряд {state['consecutive_failures']}. Проверьте журнал и доступность API."
            )
            state["last_failure_alert_at"] = now
    else:
        state["consecutive_failures"] = 0
        state["last_failure_alert_at"] = 0


def scan(ex, state, t):
    shared = globals_for_run(ex, t)
    ts = int(t.timestamp())
    near_sent = False
    candidates = []
    attempted = errors = 0
    strong_tried = 0
    for sym in SYMBOLS:
        code = eligibility(state, sym, t)
        if code:
            log({"symbol": sym, "ts_utc": t.isoformat()}, code)
            continue
        attempted += 1
        stage = "MARKET"
        try:
            dfs = frames(ex, sym, t)
            deriv = derivatives(ex, state, sym, int(time.time()))
            c, ret = build_context(sym, t, dfs, deriv, shared)
            _rbest = max(rule_score(c, "buy"), rule_score(c, "sell"))
            if RULE_SKIP_BELOW > 0 and _rbest < RULE_SKIP_BELOW:
                log(
                    {"symbol": sym, "ts_utc": t.isoformat(), "reason": f"rule_score {_rbest}"},
                    "RULE_SKIP_LLM",
                )
                continue
            stage = "LLM"
            row = evaluate(c, ask_model(c))
        except Exception as exc:
            errors += 1
            response = getattr(exc, "response", None)
            detail = f"HTTP {response.status_code}" if response is not None else type(exc).__name__
            if FALLBACK_RULE and stage == "LLM":
                try:
                    _row_fb = evaluate(c, rule_signal(c))
                    if _row_fb["status"] == "CANDIDATE":
                        _row_fb["reason"] = "rule fallback (LLM error): " + _row_fb["reason"]
                        log(_row_fb, "RULE_FALLBACK")
                        candidates.append((_row_fb, c, ret))
                        continue
                except Exception:
                    pass
            log(dict(symbol=sym, ts_utc=t.isoformat(), reason=detail), stage + "_ERROR")
            print(sym, detail)
            continue
        if row["status"] == "CANDIDATE":
            if LLM_MODEL_STRONG and LLM_MODEL_STRONG != LLM_MODEL and strong_tried < STRONG_MAX_PER_RUN:
                weak_raw, weak_score = int(row["raw_score"]), int(row["score"])
                try:
                    strong_tried += 1
                    _sig2 = ask_model(c, LLM_MODEL_STRONG)
                    _row2 = evaluate(c, _sig2)
                    print(sym, "STRONG", _row2.get("status"))
                    _row2["weak_raw_score"] = weak_raw
                    _row2["weak_score"] = weak_score
                    if _row2["status"] != "CANDIDATE":
                        log(_row2, "STRONG_" + _row2["status"])
                        continue
                    _row2["strong_confirmed"] = True
                    row = _row2
                except Exception as _exc:
                    print(sym, "STRONG error", type(_exc).__name__)
            candidates.append((row, c, ret))
            continue
        log(row, row["status"])
        score = row["score"]
        if row["status"] in {"WAIT", "BLOCKED_SCORE"} and MIN_SCORE - 10 <= score < MIN_SCORE:
            state["near_misses"][sym] = {"score": score, "ts": ts, "regime": c["regime"]}
            elapsed = ts - state["last_near_alert"].get(sym, 0)
            if (
                not near_sent
                and score >= MIN_SCORE - NEAR_ALERT_MARGIN
                and elapsed >= NEAR_ALERT_MIN_GAP * 60
                and not blocked_time(utcnow())
            ):
                sent = send_tg(
                    f"⏳ {sym} · оценка {score}/{MIN_SCORE}, {c['regime']}. Сигнала пока нет."
                )
                if sent:
                    state["last_near_alert"][sym] = sent
                    near_sent = True
    save_state(state)
    sent, failed = publish(ex, state, candidates)
    return (attempted > 0 and errors == attempted) or (failed > 0 and not sent)


def run_once():
    validate_settings()
    with run_lock():
        state = load_state()
        t = utcnow()
        if not (DATA / "state.json").exists():
            save_state(state)
        backup_if_needed(state, t)
        flush_results(state)
        poll_ok = poll_telegram(state)
        since = (t.date() - timedelta(days=7)).isoformat()
        state["daily_counts"] = {k: v for k, v in state["daily_counts"].items() if k >= since}
        state["near_misses"] = {
            k: v for k, v in state["near_misses"].items() if t.timestamp() - v["ts"] < 86400
        }
        state["last_stops"] = {
            k: v for k, v in state.get("last_stops", {}).items() if t.timestamp() - v < 7 * 86400
        }
        state["r_by_day"] = {k: v for k, v in state.get("r_by_day", {}).items() if k >= since}
        check_kill_switch(state, t)
        analyze = poll_ok and not state["paused"] and not blocked_time(t)
        failed = not poll_ok
        needs_scan = analyze and any(not eligibility(state, s, t) for s in SYMBOLS)
        if state["open_signals"] or needs_scan:
            try:
                ex = exchange()
            except Exception as exc:
                print("Ошибка загрузки Bybit", type(exc).__name__)
                record_failure(state, True)
                state["last_run_utc"] = utcnow().isoformat()
                save_state(state)
                return 1
            update_open_signals(ex, state, t)
            check_kill_switch(state, t)
            if analyze and not state["paused"]:
                failed = scan(ex, state, t)
        if not analyze:
            print("Новые сигналы пропущены · пауза, временной фильтр или сбой getUpdates")
        if analyze or failed:
            record_failure(state, failed)
        day = t.date().isoformat()
        if t.hour >= HEARTBEAT_HOUR_UTC and state["last_heartbeat_date"] != day and not state["paused"]:
            if send_tg(daily_summary_text(state, t)):
                state["last_heartbeat_date"] = day
        state["last_run_utc"] = utcnow().isoformat()
        save_state(state)
        return int(failed)


def demo_frames(t):
    """Искусственные OHLCV. Не являются котировками или прогнозом."""

    def make(idx):
        x = np.arange(len(idx), dtype=float)
        close = 100 + np.sin(x * 0.21) + 0.25 * np.cos(x * 0.51)
        op = np.roll(close, 1)
        return pd.DataFrame(
            dict(
                ts=[int(z.timestamp() * 1000) for z in idx],
                open=op,
                high=np.maximum(op, close) + 0.21,
                low=np.minimum(op, close) - 0.21,
                close=close,
                volume=100 + 20 * np.sin(x * 0.18),
            )
        )

    def series(tf, count):
        return make(pd.date_range(end=pd.Timestamp(t).floor(tf), freq=tf, periods=count + 1)[:-1])

    a, h, f, days = series("15min", 150), series("1h", 740), series("4h", 150), series("1D", 1000)
    return {
        "15m": a,
        "1h": h.tail(200).reset_index(drop=True),
        "4h": f,
        "1d": days.tail(120),
        "6h": aggregate(h, "6h").tail(60),
        "12h": aggregate(h, "12h").tail(60),
        "1w": aggregate(days, "1w").tail(100),
        "1M": aggregate(days, "1M"),
    }


def demo():
    t = datetime(2025, 1, 7, 12, 2, tzinfo=UTC)
    dfs = demo_frames(t)
    c, _ = build_context(
        "DEMOUSDT",
        t,
        dfs,
        (0.0001, 50, 1000, None, None),
        dict(
            btc_regime="neutral",
            btc_ret=None,
            fear_greed=None,
            btc_dominance=None,
            btc_ret_1h=None,
            btc_ret_4h=None,
        ),
    )
    json.dumps(c, allow_nan=False)
    if "4h_levels" not in c.get("cycle_sync", {}) or "bull" not in c.get("ltf_confirm", {}):
        raise RuntimeError("Проверка CycleSync/ltf не прошла")
    row = evaluate(c, {"action": "wait", "strategy": "wait", "score": 0})
    if row["status"] != "WAIT":
        raise RuntimeError("Проверка WAIT не прошла")
    _rb, _rs = rule_score(c, "buy"), rule_score(c, "sell")
    if not (0 <= _rb <= 100 and 0 <= _rs <= 100):
        raise RuntimeError("Проверка rule_score не прошла")
    example = dict(
        symbol="DEMOUSDT",
        action="buy",
        strategy="SMC",
        score=80,
        entry=100.0,
        stop=98.0,
        tp1=104.0,
        tp2=108.0,
    )
    s = track_new(example, int(t.timestamp()))
    data = [[100, 101, 99, 101], [101, 105, 101, 104], [104, 104, 99, 101]]
    bars = pd.DataFrame(
        [[(s["next_ts"] + 60 * i) * 1000, *b, 1.0] for i, b in enumerate(data)], columns=COLUMNS
    )
    result, _ = advance(s, bars)
    if not result or result["result"] != "BE_AFTER_TP1" or result["gross_r"] != 1.0:
        raise RuntimeError("Проверка частичного выхода не прошла")
    if result.get("net_r") is None or result["net_r"] >= result["gross_r"]:
        raise RuntimeError("Проверка net_r не прошла")
    print(
        "Офлайн-проверка пройдена. Искусственные свечи, 8 таймфреймов, CycleSync-уровни, LTF, rule_score, WAIT, "
        "вход → TP1 → безубыток остатка, net_r < gross_r."
    )
    print("Нет сетевых запросов и записи состояния. Справка по запуску — --help.")
    return 0


def check_market():
    if SYMBOLS_ERROR:
        print("SYMBOLS:", SYMBOLS_ERROR)
        return 1
    ex = exchange()
    failed = False
    for sym in dict.fromkeys(["BTCUSDT", *SYMBOLS]):
        try:
            t = utcnow()
            dfs = frames(ex, sym, t)
            funding, _, oi, _, _ = derivatives(ex, default_state(), sym, int(t.timestamp()))
            print(
                sym,
                market(ex, sym),
                "закрытых 15m",
                len(dfs["15m"]),
                "OI",
                fmt(oi),
                "funding",
                fmt(funding),
            )
            if oi is None or funding is None:
                failed = True
        except Exception as exc:
            print(sym, "ошибка", type(exc).__name__)
            failed = True
    return int(failed)


def doctor():
    print("=== Настройки ===")
    print(f"DATA_DIR          : {DATA}")
    print(f"SYMBOLS ({len(SYMBOLS)})     : {', '.join(SYMBOLS)}")
    if SYMBOLS_ERROR:
        print(f"SYMBOLS_ERROR     : {SYMBOLS_ERROR}")
    print(f"LLM_URL           : {LLM_URL}")
    print(f"LLM_MODEL         : {LLM_MODEL}")
    tag = " (= основная, strong отключён)" if LLM_MODEL_STRONG == LLM_MODEL else ""
    print(f"LLM_MODEL_STRONG  : {LLM_MODEL_STRONG}{tag}")
    print(f"LLM_RETRY_ATTEMPTS: {LLM_RETRY_ATTEMPTS}")
    print(f"LLM_TIMEOUT_S     : {LLM_TIMEOUT_S} / STRONG_TIMEOUT_S: {STRONG_TIMEOUT_S}")
    print(f"TG_BOT_TOKEN      : {'set' if TOKEN else 'нет'}")
    print(f"TG_CHAT_ID        : {'set' if CHAT else 'нет'}")
    print(f"TG_ADMIN_ID       : {'set' if ADMIN else 'нет'}")
    print(f"LLM_API_KEY       : {'set' if API_KEY else 'нет'}")
    print(f"MIN_SCORE={MIN_SCORE} MIN_RR={MIN_RR} MIN_STOP_PCT={MIN_STOP_PCT}%")
    print(f"LEVERAGE={LEVERAGE}x ACCOUNT_SIZE={ACCOUNT_SIZE} RISK_PER_TRADE={RISK_PER_TRADE_PCT}%")
    print(f"COOLDOWN_MIN={COOLDOWN_MIN} COOLDOWN_AFTER_STOP_MIN={COOLDOWN_AFTER_STOP_MIN}")
    print(f"MAX_SIGNALS_PER_RUN={MAX_SIGNALS_PER_RUN} MAX_SIGNALS_PER_DAY={MAX_SIGNALS_PER_DAY}")
    print(f"TIME_STOP_HOURS={TIME_STOP_HOURS} HEARTBEAT_HOUR_UTC={HEARTBEAT_HOUR_UTC}")
    print(f"FEE_PCT_PER_SIDE={FEE_PCT_PER_SIDE}% SLIPPAGE_PCT={SLIPPAGE_PCT}%")
    print(f"RS_BLOCK_THRESHOLD={RS_BLOCK_THRESHOLD}")
    print(
        f"CYCLE_MIN_SWEEP_ATR={CYCLE_MIN_SWEEP_ATR} CYCLE_MIN_SWEEP_VOL={CYCLE_MIN_SWEEP_VOL} "
        f"CYCLE_FAKE_BOS_PENALTY={CYCLE_FAKE_BOS_PENALTY}"
    )
    print(f"KILL_CONSECUTIVE_STOPS={KILL_CONSECUTIVE_STOPS} KILL_WEEK_NET_R={KILL_WEEK_NET_R}")
    print(f"FUNDING_HOURS_UTC={sorted(FUNDING_HOURS_UTC)} FUNDING_WINDOW_MIN={FUNDING_WINDOW_MIN}")
    print(f"BTC_CASCADE_PCT={BTC_CASCADE_PCT}")
    print(
        f"MIN_24H_QUOTE_VOLUME={MIN_24H_QUOTE_VOLUME} MAX_SPREAD_PCT={MAX_SPREAD_PCT} "
        f"MIN_DEPTH_MULT={MIN_DEPTH_MULT}"
    )
    print(f"STOP_JITTER_ATR={STOP_JITTER_ATR} RULE_SKIP_BELOW={RULE_SKIP_BELOW} FALLBACK_RULE={FALLBACK_RULE}")
    print(f"QUIET_HOURS_UTC={sorted(QUIET_HOURS_UTC)} BLOCK_WEEKENDS={BLOCK_WEEKENDS}")
    print(f"NEWS_BLACKOUT_UTC={NEWS_BLACKOUT_UTC}")
    print(f"NEWS_BEFORE_MIN={NEWS_BEFORE_MIN} NEWS_AFTER_MIN={NEWS_AFTER_MIN}")
    print()

    print("=== Валидация ===")
    try:
        validate_settings()
        print("OK — все параметры в порядке.")
    except ValueError as exc:
        print("ОШИБКА:", exc)
    print()

    print("=== Состояние ===")
    try:
        state = load_state()
        print(f"last_run_utc={state['last_run_utc']}")
        print(f"paused={state['paused']} consecutive_failures={state['consecutive_failures']}")
        print(
            f"consecutive_stops={state.get('consecutive_stops', 0)} "
            f"kill_switch_reason={state.get('kill_switch_reason')}"
        )
        print(f"open_signals={list(state['open_signals'].keys())}")
        print(
            f"daily_counts(сегодня)={state['daily_counts'].get(utcnow().date().isoformat(), 0)}"
            f"/{MAX_SIGNALS_PER_DAY}"
        )
        print()
        print(stats_text(state))
    except Exception as exc:
        print("Нет состояния или ошибка:", type(exc).__name__, str(exc)[:120])
    print()

    print("=== Последние статусы ===")
    print(blocks_text())
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--demo", action="store_true", help="локальная проверка без ключей и сети")
    group.add_argument(
        "--check-market", action="store_true", help="проверить публичные данные Bybit без Telegram и LLM"
    )
    group.add_argument(
        "--run", action="store_true", help="один рабочий цикл, с запросами к API и отправкой в Telegram"
    )
    group.add_argument(
        "--doctor", action="store_true", help="диагностика настроек и состояния без сети"
    )
    args = parser.parse_args()
    try:
        if args.run:
            return run_once()
        if args.check_market:
            return check_market()
        if args.doctor:
            return doctor()
        return demo()
    except (ValueError, RuntimeError) as exc:
        if args.run and (not TOKEN or not CHAT or not API_KEY):
            print("Для --run нужны TG_BOT_TOKEN, TG_CHAT_ID и LLM_API_KEY.")
        elif isinstance(exc, json.JSONDecodeError):
            print("Повреждённый JSON. Состояние не сброшено.")
        else:
            detail = str(exc)
            for secret in (TOKEN, API_KEY):
                if secret:
                    detail = detail.replace(secret, "***")
            print("Ошибка", type(exc).__name__, detail[:200])
        return 1
    except Exception as exc:
        print("Ошибка запуска", type(exc).__name__)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())