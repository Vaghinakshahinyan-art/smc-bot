Отлично, файл получил. Ниже — **готовый полный `main.py`** со всеми правками (90 дней по умолчанию, вчера UTC 00:00, кэш на диск, `--no-cache`).

**Что делать:**
1. Открой `main.py` на GitHub в режиме редактирования (карандаш ✏️).
2. **Ctrl+A → Delete** (выдели всё и удали).
3. **Вставь весь код ниже**.
4. **Commit changes** (сохрани).

---

```python
#!/usr/bin/env python3
"""
Bybit SMC Bot V4.0

Публичные данные Bybit USDT Linear Perpetual.
SMC / TrendPullback / Breakout / CycleSync.
DeepSeek, Telegram, виртуальное сопровождение, backtest.

Программа не создаёт реальные биржевые ордера.

Python 3.10+
"""

from __future__ import annotations

import argparse
import calendar
import csv
import json
import math
import os
import pickle
import random
import re
import shutil
import statistics
import sys
import time

from bisect import bisect_right
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP
from functools import lru_cache
from itertools import groupby
from pathlib import Path
from types import SimpleNamespace
from typing import NamedTuple
from urllib.parse import urlsplit

import requests


# ============================================================
# ОСНОВНЫЕ ПАРАМЕТРЫ
# ============================================================

VERSION = "4.0"
SCHEMA = 4

UTC = timezone.utc
HERE = Path(__file__).resolve().parent

MINUTE = 60
Q = 900
H = 3600
DAY = 86400
WEEK = DAY * 7

BYBIT_URL = "https://api.bybit.com"
BYBIT_WS = "wss://stream.bybit.com/v5/public/linear"

TF = ("1M", "1w", "1d", "12h", "6h", "4h", "1h")

STRATEGIES = {
    "SMC",
    "TrendPullback",
    "Breakout",
    "CycleSync",
}

WEEKDAYS = {
    "MON": 0,
    "TUE": 1,
    "WED": 2,
    "THU": 3,
    "FRI": 4,
    "SAT": 5,
    "SUN": 6,
}

DEFAULTS = {
    "SYMBOLS": "BTCUSDT,ETHUSDT,SOLUSDT,XRPUSDT,BNBUSDT,DOGEUSDT,ADAUSDT,AVAXUSDT,LINKUSDT,DOTUSDT,LTCUSDT,BCHUSDT,NEARUSDT,ATOMUSDT,APTUSDT,MNTUSDT,RIVERUSDT,ZROUSDT,ARBUSDT,WLFIUSDT,ZECUSDT",

    "DATA_DIR": str(Path.home() / "smc_data_bybit_v4"),

    "TG_BOT_TOKEN": "",
    "TG_CHAT_ID": "",
    "TG_ADMIN_ID": "",

    "LLM_API_KEY": "",
    "LLM_URL": "https://api.deepseek.com/chat/completions",
    "LLM_MODEL": "deepseek-chat",
    "LLM_MODEL_STRONG": "deepseek-reasoner",

    "LLM_TIMEOUT_S": 60,
    "STRONG_TIMEOUT_S": 180,

    "LLM_MAX_TOKENS": 1200,
    "STRONG_MAX_TOKENS": 8192,

    "LLM_RETRY_ATTEMPTS": 3,
    "LLM_MAX_PER_RUN": 6,
    "STRONG_MAX_PER_RUN": 3,

    "REQUIRE_STRONG_CONFIRM": True,
    "REQUIRE_MARKET_DATA": True,
    "FALLBACK_RULE": False,

    "RULE_SKIP_BELOW": 45,

    "MIN_SCORE": 70,
    "MIN_RR": 2.0,

    "MIN_STOP_PCT": 1.2,
    "MAX_STOP_PCT": 5.0,

    "ACCOUNT_SIZE": 500.0,
    "RISK_PER_TRADE_PCT": 0.5,
    "LEVERAGE": 3,

    "MAX_OPEN_SIGNALS": 3,
    "MAX_PORTFOLIO_RISK_PCT": 1.5,

    "MAX_SIGNALS_PER_RUN": 2,
    "MAX_SIGNALS_PER_DAY": 5,

    "COOLDOWN_MIN": 240,
    "COOLDOWN_AFTER_STOP_MIN": 480,

    "ENTRY_EXPIRY_HOURS": 4,
    "TIME_STOP_HOURS": 48,

    "MAX_ENTRY_DRIFT_PCT": 0.7,

    "MAX_CANDIDATE_CORR": 0.85,

    "MAX_DAILY_LOSS_R": -3.0,
    "KILL_WEEK_NET_R": -8.0,
    "KILL_CONSECUTIVE_STOPS": 5,

    "FEE_PCT_PER_SIDE": 0.055,
    "SLIPPAGE_PCT": 0.05,

    "STOP_JITTER_ATR": 0.15,

    "RS_BLOCK_THRESHOLD": 0.5,
    "BTC_CASCADE_PCT": 2.0,

    "MIN_24H_QUOTE_VOLUME": 10000000.0,
    "MAX_SPREAD_PCT": 0.2,
    "MIN_DEPTH_MULT": 5.0,

    "MAX_ORDERBOOK_AGE_S": 20,

    "CYCLE_MIN_SWEEP_ATR": 0.25,
    "CYCLE_MIN_SWEEP_VOL": 0.8,
    "CYCLE_FAKE_BOS_PENALTY": 5,

    "CYCLE_MIN_BODY": 0.6,
    "CYCLE_MAX_TAIL": 0.2,

    "FUNDING_WINDOW_MIN": 15,

    # Дополнительное ручное расписание.
    # Основное расписание берётся с Bybit.
    "FUNDING_HOURS_UTC": "",

    "BLOCK_WEEKENDS": False,
    "QUIET_HOURS_UTC": "22,23,0,1,2,3",

    "NEWS_BLACKOUT_UTC": "",
    "NEWS_BEFORE_MIN": 90,
    "NEWS_AFTER_MIN": 30,

    "HEARTBEAT_HOUR_UTC": 20,

    "NEAR_ALERT_MIN_GAP": 120,
    "NEAR_ALERT_MARGIN": 5,

    # 0 — отключить выборку ликвидаций.
    "LIQ_SAMPLE_SECONDS": 8,

    "BACKUP_DAYS": 7,
}

C = SimpleNamespace(**DEFAULTS)

HTTP = requests.Session()
HTTP.headers.update({
    "User-Agent": "Bybit-SMC-Bot/4.0"
})


# ============================================================
# ОШИБКИ
# ============================================================

class BotError(Exception):
    pass


class TemporaryError(BotError):
    pass


class TelegramRejected(BotError):
    pass


class Blocked(Exception):
    pass


def require(condition, message):
    if not condition:
        raise BotError(message)


def gate(condition, status):
    if not condition:
        raise Blocked(status)


# ============================================================
# УТИЛИТЫ И НАСТРОЙКИ
# ============================================================

def now():
    return int(time.time())


def utc(ts):
    return datetime.fromtimestamp(ts, UTC)


def iso(ts):
    if ts is None:
        return None
    return utc(ts).isoformat()


def day_key(ts):
    return utc(ts).date().isoformat()


def fmt(value):
    if value is None:
        return "—"
    return f"{float(value):.10g}"


def number(value):
    if isinstance(value, bool):
        raise BotError("Ожидалось число")

    try:
        result = float(value)
    except (ValueError, TypeError, OverflowError):
        raise BotError("Некорректное число") from None

    if not math.isfinite(result):
        raise BotError("Неконечное число")

    return result


def optional_number(value):
    if value is None or value == "":
        return None

    try:
        return number(value)
    except BotError:
        return None


def average(values):
    values = list(values)
    return sum(values) / len(values) if values else 0.0


def sign(value):
    return 1 if value > 0 else -1 if value < 0 else 0


def side_name(d):
    return "buy" if d == 1 else "sell"


def direction_name(d):
    return "bullish" if d == 1 else "bearish" if d == -1 else "neutral"


def direction_of(row):
    return 1 if row["action"] == "buy" else -1


def canonical(symbol):
    symbol = (
        symbol.upper()
        .strip()
        .removesuffix(":USDT")
        .replace("/", "")
        .replace("_", "")
    )

    if not re.fullmatch(r"[A-Z0-9]+USDT", symbol):
        raise BotError("Некорректный символ контракта")

    return symbol


def split_values(value):
    return [
        x.strip()
        for x in str(value).split(",")
        if x.strip()
    ]


def parse_bool(value):
    text = str(value).lower().strip()

    if text in {"true", "1", "yes", "on"}:
        return True

    if text in {"false", "0", "no", "off"}:
        return False

    raise BotError("Некорректное логическое значение")


def parse_news(raw):
    result = []

    for token in split_values(raw):
        try:
            if token.upper().startswith("W:"):
                _, weekday, hour, minute = token.upper().split(":")

                wd = WEEKDAYS[weekday]
                hour = int(hour)
                minute = int(minute)

                if not 0 <= hour < 24 or not 0 <= minute < 60:
                    raise ValueError

                # 5 января 1970 — понедельник.
                anchor = (
                    4 * DAY
                    + wd * DAY
                    + hour * H
                    + minute * 60
                )

                result.append((WEEK, anchor))

            elif re.fullmatch(r"\d{1,2}:\d{2}", token):
                hour, minute = map(int, token.split(":"))

                if not 0 <= hour < 24 or not 0 <= minute < 60:
                    raise ValueError

                result.append((DAY, hour * H + minute * 60))

            else:
                event = datetime.fromisoformat(
                    token.replace("Z", "+00:00")
                )

                if event.tzinfo is None:
                    event = event.replace(tzinfo=UTC)

                result.append((0, int(event.timestamp())))

        except (ValueError, KeyError):
            raise BotError(
                "Некорректное значение NEWS_BLACKOUT_UTC"
            ) from None

    return result


def configure(demo=False):
    global C

    config = {}

    for key, default in DEFAULTS.items():
        raw = None if demo else os.getenv(key)

        if raw is None:
            config[key] = default
            continue

        try:
            if isinstance(default, bool):
                config[key] = parse_bool(raw)

            elif isinstance(default, int):
                config[key] = int(raw)

            elif isinstance(default, float):
                config[key] = number(raw)

            else:
                config[key] = raw.strip()

        except (ValueError, TypeError, BotError):
            raise BotError(
                f"Ошибка настройки {key}"
            ) from None

    C = SimpleNamespace(**config)

    if not demo and os.getenv("COOLDOWN_AFTER_STOP_MIN") is None:
        C.COOLDOWN_AFTER_STOP_MIN = C.COOLDOWN_MIN * 2

    C.symbols = list(dict.fromkeys(
        canonical(s)
        for s in split_values(C.SYMBOLS)
    ))

    require(C.symbols, "Пустой список SYMBOLS")

    try:
        C.quiet = {
            int(x) for x in split_values(C.QUIET_HOURS_UTC)
        }

        C.funding_hours = {
            int(x) for x in split_values(C.FUNDING_HOURS_UTC)
        }

    except ValueError:
        raise BotError(
            "Некорректные часы UTC"
        ) from None

    C.news = parse_news(C.NEWS_BLACKOUT_UTC)

    C.root = Path(C.DATA_DIR).expanduser().resolve()
    C.data = C.root

    require(
        C.quiet <= set(range(24))
        and C.funding_hours <= set(range(24)),
        "Часы UTC должны находиться в диапазоне 0–23",
    )

    require(
        0 <= C.MIN_SCORE <= 100
        and 0 <= C.RULE_SKIP_BELOW <= 100,
        "Некорректный Score",
    )

    require(
        0 < C.MIN_RR
        and 0 < C.MIN_STOP_PCT < C.MAX_STOP_PCT < 100,
        "Некорректный R:R или расстояние стопа",
    )

    require(
        C.ACCOUNT_SIZE > 0
        and 0 < C.RISK_PER_TRADE_PCT <= 100
        and 0 < C.MAX_PORTFOLIO_RISK_PCT <= 100
        and C.LEVERAGE >= 1,
        "Некорректные настройки капитала",
    )

    require(
        C.MAX_DAILY_LOSS_R < 0
        and C.KILL_WEEK_NET_R < 0
        and C.KILL_CONSECUTIVE_STOPS > 0,
        "Некорректный Kill-switch",
    )

    require(
        0 <= C.MAX_CANDIDATE_CORR <= 1
        and 0 <= C.CYCLE_MIN_BODY <= 1
        and 0 <= C.CYCLE_MAX_TAIL <= 1,
        "Некорректные коэффициенты",
    )

    positive = (
        "ENTRY_EXPIRY_HOURS",
        "TIME_STOP_HOURS",
        "LLM_TIMEOUT_S",
        "STRONG_TIMEOUT_S",
        "LLM_MAX_TOKENS",
        "STRONG_MAX_TOKENS",
        "LLM_RETRY_ATTEMPTS",
        "MAX_ORDERBOOK_AGE_S",
        "BACKUP_DAYS",
    )

    for key in positive:
        require(
            getattr(C, key) > 0,
            f"{key} должен быть больше нуля",
        )

    nonnegative = (
        "MAX_SIGNALS_PER_RUN",
        "MAX_SIGNALS_PER_DAY",
        "MAX_OPEN_SIGNALS",
        "COOLDOWN_MIN",
        "COOLDOWN_AFTER_STOP_MIN",
        "MAX_ENTRY_DRIFT_PCT",
        "FEE_PCT_PER_SIDE",
        "SLIPPAGE_PCT",
        "STOP_JITTER_ATR",
        "RS_BLOCK_THRESHOLD",
        "BTC_CASCADE_PCT",
        "MIN_24H_QUOTE_VOLUME",
        "MAX_SPREAD_PCT",
        "MIN_DEPTH_MULT",
        "CYCLE_MIN_SWEEP_ATR",
        "CYCLE_MIN_SWEEP_VOL",
        "CYCLE_FAKE_BOS_PENALTY",
        "FUNDING_WINDOW_MIN",
        "NEWS_BEFORE_MIN",
        "NEWS_AFTER_MIN",
        "NEAR_ALERT_MIN_GAP",
        "NEAR_ALERT_MARGIN",
        "LLM_MAX_PER_RUN",
        "STRONG_MAX_PER_RUN",
        "LIQ_SAMPLE_SECONDS",
    )

    for key in nonnegative:
        require(
            getattr(C, key) >= 0,
            f"{key} не может быть отрицательным",
        )

    require(
        0 <= C.HEARTBEAT_HOUR_UTC < 24,
        "Некорректный HEARTBEAT_HOUR_UTC",
    )

    require(
        C.LIQ_SAMPLE_SECONDS <= 60,
        "LIQ_SAMPLE_SECONDS должен быть не больше 60",
    )


def validate_live():
    require(
        C.TG_BOT_TOKEN
        and C.TG_CHAT_ID
        and C.LLM_API_KEY
        and C.LLM_MODEL,
        "Для --run нужны TG_BOT_TOKEN, TG_CHAT_ID, "
        "LLM_API_KEY и LLM_MODEL",
    )

    require(
        re.fullmatch(r"-?\d+", C.TG_CHAT_ID),
        "Некорректный TG_CHAT_ID",
    )

    if C.TG_ADMIN_ID:
        require(
            C.TG_ADMIN_ID.isdigit(),
            "Некорректный TG_ADMIN_ID",
        )

    if C.TG_CHAT_ID.startswith("-"):
        require(
            C.TG_ADMIN_ID.isdigit(),
            "Для Telegram-группы необходим TG_ADMIN_ID",
        )

    url = urlsplit(C.LLM_URL)

    require(
        url.scheme == "https"
        and url.hostname
        and not url.username
        and not url.password
        and not url.query
        and not url.fragment,
        "Проверьте безопасный HTTPS-адрес LLM_URL",
    )

    if C.REQUIRE_STRONG_CONFIRM:
        require(
            C.LLM_MODEL_STRONG
            and C.LLM_MODEL_STRONG != C.LLM_MODEL
            and C.STRONG_MAX_PER_RUN > 0,
            "Для строгой проверки нужны две разные модели "
            "и STRONG_MAX_PER_RUN > 0",
        )


def in_news_blackout(ts):
    before = C.NEWS_BEFORE_MIN * 60
    after = C.NEWS_AFTER_MIN * 60

    for period, event in C.news:
        if period:
            if (
                (ts - event) % period <= after
                or (event - ts) % period <= before
            ):
                return True

        elif -before <= ts - event <= after:
            return True

    return False


def session_name(ts):
    d = utc(ts)

    if d.weekday() >= 5:
        return "weekend"

    if d.hour < 8:
        return "asia"

    if d.hour < 12:
        return "london"

    if d.hour < 16:
        return "prime"

    if d.hour < 22:
        return "ny"

    return "late"


def blocked_time(ts):
    d = utc(ts)

    return (
        d.hour in C.quiet
        or (C.BLOCK_WEEKENDS and d.weekday() >= 5)
        or in_news_blackout(ts)
    )


def manual_funding_window(ts):
    if C.FUNDING_WINDOW_MIN <= 0:
        return False

    window = C.FUNDING_WINDOW_MIN * 60

    for hour in C.funding_hours:
        anchor = hour * H
        delta = (ts - anchor) % DAY

        if min(delta, DAY - delta) <= window:
            return True

    return False


# ============================================================
# HTTP / BYBIT V5
# ============================================================

def http_json(
    method,
    url,
    *,
    params=None,
    body=None,
    headers=None,
    timeout=20,
    attempts=3,
    bybit=False,
):
    for attempt in range(attempts):
        delay = 2 ** attempt
        error = "Сетевая ошибка"

        try:
            response = HTTP.request(
                method,
                url,
                params=params,
                json=body,
                headers=headers,
                timeout=timeout,
                allow_redirects=False,
            )

        except (
            requests.Timeout,
            requests.ConnectionError,
        ) as exc:
            error = type(exc).__name__

        except requests.RequestException:
            raise BotError("HTTP-запрос отклонён") from None

        else:
            status = response.status_code

            if status in (408, 429, 500, 502, 503, 504):
                error = f"HTTP {status}"

                retry_after = response.headers.get("Retry-After", "")

                if retry_after.isdigit():
                    delay = min(int(retry_after), 30)

            elif not 200 <= status < 300:
                raise BotError(f"HTTP {status}")

            else:
                try:
                    data = response.json()
                except ValueError:
                    raise BotError(
                        "API вернул некорректный JSON"
                    ) from None

                require(
                    isinstance(data, dict),
                    "Неожиданный формат ответа API",
                )

                if not bybit:
                    return data

                code = data.get("retCode")

                if code == 0:
                    return data

                if code not in (10000, 10006, 10016):
                    raise BotError(
                        f"Bybit retCode={code}"
                    )

                error = f"Bybit retCode={code}"

        if attempt + 1 == attempts:
            raise TemporaryError(error)

        time.sleep(delay)

    raise TemporaryError("Истекло количество попыток")


def public(endpoint, **params):
    data = http_json(
        "GET",
        BYBIT_URL + "/v5/market/" + endpoint,
        params=params,
        bybit=True,
        timeout=15,
    )

    result = data.get("result")

    require(
        isinstance(result, dict),
        "Нет результата Bybit",
    )

    return result


def check_server_clock():
    data = public("time")
    server_time = int(data["timeSecond"])

    require(
        abs(server_time - now()) <= 20,
        "Системное время отличается от Bybit более чем на 20 секунд",
    )


@lru_cache(maxsize=256)
def instrument(sym):
    data = public(
        "instruments-info",
        category="linear",
        symbol=sym,
    )

    rows = data.get("list") or []

    require(
        rows,
        f"Контракт {sym} отсутствует в ответе Bybit",
    )

    row = rows[0]

    require(
        row.get("symbol") == sym
        and row.get("contractType") == "LinearPerpetual"
        and row.get("settleCoin") == "USDT"
        and row.get("status") == "Trading",
        f"{sym}: нужен активный USDT Linear Perpetual",
    )

    lot = row["lotSizeFilter"]
    price = row["priceFilter"]

    info = {
        "symbol": sym,
        "tick": number(price["tickSize"]),
        "step": number(lot["qtyStep"]),
        "min_qty": number(lot["minOrderQty"]),
        "max_qty": number(lot["maxOrderQty"]),
        "min_notional": number(
            lot.get("minNotionalValue") or 0
        ),
        "max_leverage": number(
            row["leverageFilter"]["maxLeverage"]
        ),
        "funding_interval": int(
            row.get("fundingInterval") or 0
        ) * MINUTE,
    }

    require(
        min(
            info["tick"],
            info["step"],
            info["min_qty"],
            info["max_qty"],
        ) > 0,
        f"{sym}: некорректные ограничения инструмента",
    )

    return info


def ticker(sym):
    rows = public(
        "tickers",
        category="linear",
        symbol=sym,
    ).get("list") or []

    require(
        rows and rows[0].get("symbol") == sym,
        f"{sym}: тикер недоступен",
    )

    return rows[0]


class Bar(NamedTuple):
    # t — время ЗАКРЫТИЯ свечи в секундах UTC.
    t: int
    o: float
    h: float
    l: float
    c: float
    v: float
    turnover: float


def candles(sym, step, start, end):
    """
    Закрытые свечи с временем открытия в [start, end).
    Пагинация учитывает ограничение 1000 свечей.
    """

    start = int(start)
    end = int(end)

    require(
        start % step == 0 and end % step == 0,
        "Границы свечей не выровнены",
    )

    interval = "D" if step == DAY else str(step // MINUTE)

    out = {}
    right = end

    while right > start:
        left = max(start, right - 1000 * step)

        raw = public(
            "kline",
            category="linear",
            symbol=sym,
            interval=interval,
            start=left * 1000,
            end=right * 1000 - 1,
            limit=1000,
        ).get("list") or []

        if not raw:
            break

        for item in raw:
            stamp_ms = int(item[0])

            require(
                stamp_ms % (step * 1000) == 0,
                f"{sym}: неверное время свечи",
            )

            opening = stamp_ms // 1000

            if not left <= opening < right:
                continue

            o, h, l, c, v, turnover = (
                number(x) for x in item[1:7]
            )

            require(
                l > 0
                and v >= 0
                and turnover >= 0
                and l <= min(o, c)
                and h >= max(o, c),
                f"{sym}: повреждённая OHLCV-свеча",
            )

            closing = opening + step

            if closing <= end:
                out[closing] = Bar(
                    closing,
                    o,
                    h,
                    l,
                    c,
                    v,
                    turnover,
                )

        right = left

    result = [out[k] for k in sorted(out)]

    for a, b in zip(result, result[1:]):
        require(
            b.t - a.t == step,
            f"{sym}: пропуск свечей {step} секунд после {iso(a.t)}",
        )

    return result


def aggregate(rows, base_step, target):
    def group_key(bar):
        opening = bar.t - base_step

        if target == "1M":
            dt = utc(opening)

            begin = opening - (dt.day - 1) * DAY

            count = calendar.monthrange(
                dt.year,
                dt.month,
            )[1]

            return begin, count

        if target == "1w":
            begin = opening - utc(opening).weekday() * DAY
            return begin, 7

        begin = opening // target * target
        return begin, target // base_step

    result = []

    for (begin, count), items in groupby(
        rows,
        key=group_key,
    ):
        group = list(items)

        if (
            len(group) != count
            or group[0].t != begin + base_step
            or group[-1].t != begin + count * base_step
        ):
            continue

        result.append(Bar(
            group[-1].t,
            group[0].o,
            max(x.h for x in group),
            min(x.l for x in group),
            group[-1].c,
            sum(x.v for x in group),
            sum(x.turnover for x in group),
        ))

    return result


def prepare_frames(a, h, f, days):
    return {
        "15m": a,
        "1h": h,
        "4h": f,
        "6h": aggregate(h, H, 6 * H),
        "12h": aggregate(h, H, 12 * H),
        "1d": days,
        "1w": aggregate(days, DAY, "1w"),
        "1M": aggregate(days, DAY, "1M"),
    }


def load_price_history(sym, start, end):
    def get(step, warmup):
        left = start // step * step - warmup * step
        right = end // step * step

        return candles(
            sym,
            step,
            max(0, left),
            right,
        )

    return prepare_frames(
        get(Q, 180),
        get(H, 760),
        get(4 * H, 180),
        get(DAY, 1900),
    )


def index_at(rows, ts):
    return bisect_right(
        rows,
        ts,
        key=lambda x: x[0],
    )


def frames_at(history, ts):
    limits = {
        "15m": 180,
        "1h": 200,
        "4h": 150,
        "6h": 80,
        "12h": 60,
        "1d": 120,
        "1w": 100,
        "1M": 60,
    }

    result = {}

    for tf, limit in limits.items():
        rows = history[tf]

        end = index_at(rows, ts)

        result[tf] = rows[max(0, end - limit):end]

    minimums = {
        "15m": (Q, 100),
        "1h": (H, 80),
        "4h": (4 * H, 24),
        "1d": (DAY, 20),
    }

    for tf, (step, minimum) in minimums.items():
        rows = result[tf]

        require(
            len(rows) >= minimum
            and rows[-1].t == ts // step * step,
            f"{tf}: недостаточные или устаревшие свечи",
        )

    return result


def get_frames(sym, ts, archive=None):
    if archive is not None:
        history = archive[sym]["frames"]
    else:
        history = load_price_history(sym, ts, ts)

    return frames_at(history, ts)


def funding_history(sym, start, end):
    result = {}

    right = int(end)

    while right >= start:
        rows = public(
            "funding/history",
            category="linear",
            symbol=sym,
            endTime=right * 1000,
            limit=200,
        ).get("list") or []

        if not rows:
            break

        timestamps = []

        for item in rows:
            stamp = int(
                item["fundingRateTimestamp"]
            ) // 1000

            rate = number(item["fundingRate"])

            timestamps.append(stamp)

            if start <= stamp <= end:
                require(
                    stamp % MINUTE == 0,
                    f"{sym}: нестандартное время funding",
                )

                result[stamp] = rate

        oldest = min(timestamps)

        require(
            oldest <= right,
            f"{sym}: ошибка пагинации funding",
        )

        if oldest <= start or len(rows) < 200:
            break

        right = oldest - 1

    return sorted(result.items())


def oi_history(sym, start, end):
    """
    OI линейного Bybit-контракта в базовом активе.
    Денежный openInterestValue не используется.
    """

    step = 300
    result = {}

    right = end // step * step

    while right >= start:
        left = max(start, right - 199 * step)

        rows = public(
            "open-interest",
            category="linear",
            symbol=sym,
            intervalTime="5min",
            startTime=left * 1000,
            endTime=right * 1000,
            limit=200,
        ).get("list") or []

        for item in rows:
            stamp = int(item["timestamp"]) // 1000
            value = number(item["openInterest"])

            if start <= stamp <= end and value > 0:
                result[stamp] = value

        right = left - step

    return sorted(result.items())


@lru_cache(maxsize=4096)
def funding_mark_price(sym, funding_ts):
    """
    Приближение цены маркировки:
    последняя закрытая минутная mark-price candle до funding.
    """

    rows = public(
        "mark-price-kline",
        category="linear",
        symbol=sym,
        interval="1",
        start=(funding_ts - MINUTE) * 1000,
        end=funding_ts * 1000 - 1,
        limit=1,
    ).get("list") or []

    require(
        rows
        and int(rows[0][0]) // 1000 == funding_ts - MINUTE,
        f"{sym}: нет mark-price для расчёта funding",
    )

    price = number(rows[0][4])

    require(price > 0, "Некорректная mark-price")

    return price


def orderbook(sym):
    data = public(
        "orderbook",
        category="linear",
        symbol=sym,
        limit=50,
    )

    bids = data.get("b") or []
    asks = data.get("a") or []

    require(
        bids and asks,
        f"{sym}: пустой стакан",
    )

    stamp = int(data.get("ts") or 0) // 1000

    require(
        abs(now() - stamp) <= C.MAX_ORDERBOOK_AGE_S,
        f"{sym}: устаревший стакан",
    )

    bid = number(bids[0][0])
    ask = number(asks[0][0])

    require(
        0 < bid < ask,
        f"{sym}: некорректный спред",
    )

    mid = (bid + ask) / 2

    def depth(levels):
        total = 0.0

        for item in levels:
            price = number(item[0])
            qty = number(item[1])

            if (
                price > 0
                and qty > 0
                and abs(price / mid - 1) <= 0.01
            ):
                total += price * qty

        return total

    bd = depth(bids)
    ad = depth(asks)

    require(
        bd > 0 and ad > 0,
        f"{sym}: недостаточно данных стакана",
    )

    return {
        "bid": bid,
        "ask": ask,
        "mid": mid,
        "spread_pct": (ask - bid) / mid * 100,
        "bid_depth": bd,
        "ask_depth": ad,
        "depth": min(bd, ad),
        "imbalance": round((bd - ad) / (bd + ad), 4),
        "book_ts": stamp,
    }


# ============================================================
# ПУБЛИЧНЫЕ ЛИКВИДАЦИИ BYBIT
# ============================================================

def liquidation_sample(symbols):
    """
    Короткая выборка реальных событий WebSocket.

    Не является исторической статистикой за сутки.
    Если подключение отсутствует, возвращается неизвестное
    значение, а не искусственный ноль.
    """

    if not symbols or C.LIQ_SAMPLE_SECONDS <= 0:
        return {}

    try:
        import websocket
    except ImportError:
        print("Ликвидации: установите websocket-client")
        return {}

    sock = None

    try:
        sock = websocket.create_connection(
            BYBIT_WS,
            timeout=8,
        )

        sock.send(json.dumps({
            "op": "subscribe",
            "args": [
                "allLiquidation." + sym
                for sym in symbols
            ],
        }))

        result = {
            sym: {
                "long_usdt": 0.0,
                "short_usdt": 0.0,
                "events": 0,
            }
            for sym in symbols
        }

        accepted = False
        started = time.monotonic()
        deadline = started + C.LIQ_SAMPLE_SECONDS
        last_ping = started

        while time.monotonic() < deadline:
            remaining = deadline - time.monotonic()

            sock.settimeout(
                max(0.1, min(1.0, remaining))
            )

            if time.monotonic() - last_ping > 15:
                sock.send(json.dumps({"op": "ping"}))
                last_ping = time.monotonic()

            try:
                message = sock.recv()
            except websocket.WebSocketTimeoutException:
                continue

            if not message:
                break

            data = json.loads(message)

            if data.get("op") == "subscribe":
                accepted = data.get("success") is True
                continue

            if not str(data.get("topic", "")).startswith(
                "allLiquidation."
            ):
                continue

            for event in data.get("data") or []:
                sym = event.get("s")

                if sym not in result:
                    continue

                qty = number(event["v"])
                price = number(event["p"])

                if qty <= 0 or price <= 0:
                    continue

                amount = qty * price

                if event.get("S") == "Buy":
                    result[sym]["long_usdt"] += amount

                elif event.get("S") == "Sell":
                    result[sym]["short_usdt"] += amount

                else:
                    continue

                result[sym]["events"] += 1

        if not accepted:
            return {}

        elapsed = round(time.monotonic() - started, 1)

        for item in result.values():
            long_value = item["long_usdt"]
            short_value = item["short_usdt"]
            total = long_value + short_value

            item["long_usdt"] = round(long_value, 2)
            item["short_usdt"] = round(short_value, 2)
            item["seconds"] = elapsed

            item["imbalance"] = (
                round((short_value - long_value) / total, 4)
                if total > 0 else None
            )

        return result

    except Exception as exc:
        print("Ликвидации недоступны:", type(exc).__name__)
        return {}

    finally:
        if sock:
            try:
                sock.close()
            except Exception:
                pass


# ============================================================
# РЫНОЧНЫЕ ДАННЫЕ / OPEN INTEREST / FUNDING
# ============================================================

def percentile(values, current):
    if current is None or len(values) < 20:
        return None

    less = sum(x < current for x in values)
    equal = sum(x == current for x in values)

    return round(
        100 * (less + 0.5 * equal) / len(values),
        1,
    )


def oi_change(history, current, ts, seconds):
    if current is None or current <= 0:
        return None

    wanted = ts - seconds

    end = index_at(history, wanted)

    if end <= 0:
        return None

    stamp, old = history[end - 1]

    if wanted - stamp > 300 or old <= 0:
        return None

    return round(
        (current / old - 1) * 100,
        3,
    )


def market_data(sym, frames, ts, archive=None):
    meta = instrument(sym)

    historical = archive is not None

    if historical:
        data = archive[sym]

        history = data["funding"]

        end = index_at(history, ts)

        # Только уже опубликованные исторические ставки.
        paid = history[max(0, end - 51):end]

        rate = paid[-1][1] if paid else None

        rates = [x[1] for x in paid[:-1]]

        oi_rows = data["oi"]

        oi_index = index_at(oi_rows, ts - 300)

        if oi_index:
            oi_ts, oi = oi_rows[oi_index - 1]

            if ts - oi_ts > 600:
                oi = None
        else:
            oi_ts, oi = ts, None

        price = frames["15m"][-1].c

        previous_funding = paid[-1][0] if paid else None

        # Используется только информация, известная
        # к моменту исторического решения.
        interval = (
            paid[-1][0] - paid[-2][0]
            if len(paid) >= 2 else None
        )

        next_funding = (
            previous_funding + interval
            if previous_funding is not None and interval else None
        )

        quote = {
            "bid": price,
            "ask": price,
            "mid": price,
            "spread_pct": None,
            "depth": None,
            "imbalance": None,
            "turnover24h": sum(
                x.turnover for x in frames["15m"][-96:]
            ),
        }

    else:
        tick = ticker(sym)

        ts = now()

        try:
            oi_rows = oi_history(
                sym,
                ts - 2 * H,
                ts,
            )
        except BotError:
            oi_rows = []

        oi = optional_number(tick.get("openInterest"))
        oi_ts = ts

        if oi is None or oi <= 0:
            if oi_rows and ts - oi_rows[-1][0] <= 600:
                oi_ts, oi = oi_rows[-1]
            else:
                oi = None

        rate = optional_number(tick.get("fundingRate"))

        try:
            paid = funding_history(
                sym,
                ts - 25 * DAY,
                ts,
            )[-50:]
        except BotError:
            paid = []

        rates = [x[1] for x in paid]

        previous_funding = paid[-1][0] if paid else None

        next_funding = int(
            tick.get("nextFundingTime") or 0
        ) // 1000

        interval = meta["funding_interval"]

        if tick.get("fundingIntervalHour"):
            interval = int(
                number(tick["fundingIntervalHour"]) * H
            )

        quote = orderbook(sym)

        quote["turnover24h"] = optional_number(
            tick.get("turnover24h")
        )

        quote["last_price"] = optional_number(
            tick.get("lastPrice")
        )

    oi30 = oi_change(
        oi_rows,
        oi,
        oi_ts,
        1800,
    )

    oi60 = oi_change(
        oi_rows,
        oi,
        oi_ts,
        3600,
    )

    pctl = percentile(rates, rate)

    extreme = bool(
        rate is not None
        and (
            abs(rate) >= 0.0005
            or (
                pctl is not None
                and (pctl >= 95 or pctl <= 5)
            )
        )
    )

    quote.update({
        "historical": historical,
        "oi_base": oi,
        "oi_30m_pct": oi30,
        "oi_1h_pct": oi60,
        "funding_rate": rate,
        "funding_percentile": pctl,
        "funding_extreme": extreme,
        "previous_funding": previous_funding,
        "next_funding": next_funding,
        "funding_interval": interval,
    })

    return quote


def check_market_filters(md, row, ts):
    if C.REQUIRE_MARKET_DATA:
        gate(
            md.get("oi_base") is not None
            and md["oi_base"] > 0,
            "BLOCKED_OI_DATA",
        )

        gate(
            md.get("funding_rate") is not None,
            "BLOCKED_FUNDING_DATA",
        )

    volume = md.get("turnover24h")

    if C.MIN_24H_QUOTE_VOLUME > 0:
        gate(
            volume is not None,
            "BLOCKED_VOLUME_DATA",
        )

        gate(
            volume >= C.MIN_24H_QUOTE_VOLUME,
            "BLOCKED_VOLUME_24H",
        )

    if not md["historical"]:
        gate(
            md["spread_pct"] <= C.MAX_SPREAD_PCT,
            "BLOCKED_SPREAD",
        )

        gate(
            md["depth"] >= C.MIN_DEPTH_MULT * row["notional"],
            "BLOCKED_DEPTH",
        )

        gate(
            abs(ts - md["book_ts"]) <= C.MAX_ORDERBOOK_AGE_S,
            "BLOCKED_STALE_ORDERBOOK",
        )

    lower, upper = sorted((row["stop"], row["tp1"]))

    gate(
        lower < md["bid"] and md["ask"] < upper,
        "BLOCKED_PRICE_OUTSIDE",
    )

    drift = abs(
        md["mid"] / row["entry"] - 1
    ) * 100

    gate(
        drift <= C.MAX_ENTRY_DRIFT_PCT,
        "BLOCKED_PRICE_MOVED",
    )

    if manual_funding_window(ts):
        raise Blocked("BLOCKED_FUNDING_WINDOW")

    if C.FUNDING_WINDOW_MIN > 0:
        next_funding = md.get("next_funding")
        previous = md.get("previous_funding")
        interval = md.get("funding_interval")

        window = C.FUNDING_WINDOW_MIN * MINUTE

        if next_funding and interval and interval > 0:
            remaining = next_funding - ts

            if not md["historical"]:
                gate(
                    0 <= remaining <= interval + 60,
                    "BLOCKED_FUNDING_SCHEDULE",
                )

            if 0 <= remaining <= window:
                raise Blocked("BLOCKED_FUNDING_WINDOW")

            if (
                not md["historical"]
                and 0 <= interval - remaining <= window
            ):
                raise Blocked("BLOCKED_FUNDING_WINDOW")

        elif C.REQUIRE_MARKET_DATA:
            raise Blocked("BLOCKED_FUNDING_SCHEDULE")

        if previous is not None:
            if 0 <= ts - previous <= window:
                raise Blocked("BLOCKED_FUNDING_WINDOW")


# ============================================================
# ИНДИКАТОРЫ
# ============================================================

def ema_values(values, length, alpha=None):
    if not values:
        return []

    a = alpha if alpha is not None else 2 / (length + 1)

    result = [float(values[0])]

    for value in values[1:]:
        result.append(
            result[-1] + a * (value - result[-1])
        )

    return result


def ema(rows, length):
    return ema_values(
        [x.c for x in rows],
        length,
    )[-1]


def true_ranges(rows):
    if not rows:
        return []

    result = [rows[0].h - rows[0].l]

    for prev, bar in zip(rows, rows[1:]):
        result.append(max(
            bar.h - bar.l,
            abs(bar.h - prev.c),
            abs(bar.l - prev.c),
        ))

    return result


def atr(rows, length=14):
    return average(
        true_ranges(rows[-length - 1:])[-length:]
    )


def rsi_values(rows, length=14):
    if not rows:
        return []

    gains = [0.0]
    losses = [0.0]

    for prev, bar in zip(rows, rows[1:]):
        change = bar.c - prev.c

        gains.append(max(0.0, change))
        losses.append(max(0.0, -change))

    gain = ema_values(gains, length, 1 / length)
    loss = ema_values(losses, length, 1 / length)

    result = []

    for i, (g, l) in enumerate(zip(gain, loss)):
        if i < length or g + l == 0 or not math.isfinite(g + l):
            result.append(50.0)
        else:
            result.append(100 * g / (g + l))

    return result


def macd(rows):
    closes = [x.c for x in rows]

    fast = ema_values(closes, 12)
    slow = ema_values(closes, 26)

    line = [
        x - y for x, y in zip(fast, slow)
    ]

    signal_line = ema_values(line, 9)

    return {
        "macd": line[-1],
        "signal": signal_line[-1],
        "hist": line[-1] - signal_line[-1],
    }


def adx(rows, length=14):
    plus = [0.0]
    minus = [0.0]

    for prev, bar in zip(rows, rows[1:]):
        up = bar.h - prev.h
        down = prev.l - bar.l

        plus.append(
            up if up > down and up > 0 else 0.0
        )

        minus.append(
            down if down > up and down > 0 else 0.0
        )

    p = ema_values(plus, length, 1 / length)
    m = ema_values(minus, length, 1 / length)

    dx = [
        100 * abs(a - b) / (a + b)
        if a + b else 0.0
        for a, b in zip(p, m)
    ]

    return round(
        ema_values(dx, length, 1 / length)[-1],
        2,
    )


def bb_width(rows):
    values = [x.c for x in rows]
    widths = []

    for i in range(max(20, len(values) - 49), len(values) + 1):
        sub = values[i - 20:i]
        mid = average(sub)

        if mid > 0:
            widths.append(
                4 * statistics.pstdev(sub) / mid
            )

    if not widths or average(widths) <= 0:
        return 1.0

    return round(
        widths[-1] / average(widths),
        3,
    )


def volume_ratio(rows, index=-1):
    i = index if index >= 0 else len(rows) + index

    if i < 20:
        return 0.0

    mean = average(x.v for x in rows[i - 20:i])

    return rows[i].v / mean if mean > 0 else 0.0


def vwap(rows):
    volume = sum(x.v for x in rows)

    if volume <= 0:
        return None

    turnover = sum(x.turnover for x in rows)

    if turnover > 0:
        return turnover / volume

    return sum(
        (x.h + x.l + x.c) / 3 * x.v
        for x in rows
    ) / volume


def volume_profile(rows, bins=24):
    rows = rows[-200:]

    if len(rows) < 50:
        return None

    low = min(x.l for x in rows)
    high = max(x.h for x in rows)

    if high <= low:
        return None

    step = (high - low) / bins
    hist = [0.0] * bins

    for bar in rows:
        price = (bar.h + bar.l + bar.c) / 3

        i = min(
            bins - 1,
            max(0, int((price - low) / step)),
        )

        hist[i] += bar.v

    if sum(hist) <= 0:
        return None

    poc = max(range(bins), key=hist.__getitem__)

    left = right = poc
    volume = hist[poc]

    while (
        volume < sum(hist) * 0.7
        and (left > 0 or right < bins - 1)
    ):
        if left > 0 and (
            right == bins - 1
            or hist[left - 1] >= hist[right + 1]
        ):
            left -= 1
            volume += hist[left]

        else:
            right += 1
            volume += hist[right]

    val = low + left * step
    vah = low + (right + 1) * step

    price = rows[-1].c

    return {
        "poc": low + (poc + 0.5) * step,
        "val": val,
        "vah": vah,
        "position": (
            "above_vah" if price > vah
            else "below_val" if price < val
            else "in_va"
        ),
    }


# ============================================================
# СТРУКТУРА РЫНКА
# ============================================================

def edge(bar, d):
    return bar.h if d == 1 else bar.l


def pivots(rows, d, left=3, right=2):
    values = [d * edge(x, d) for x in rows]

    points = []

    for i in range(left, len(rows) - right):
        if (
            values[i] > max(values[i - left:i])
            and values[i] >= max(values[i + 1:i + right + 1])
        ):
            points.append(i)

    return points


def bias(rows, width=3):
    if len(rows) < 2 * width + 4:
        return 0

    highs = pivots(rows, 1, width, width)
    lows = pivots(rows, -1, width, width)

    if min(len(highs), len(lows)) < 2:
        return 0

    h1, h2 = highs[-2:]
    l1, l2 = lows[-2:]

    if (
        rows[h2].h > rows[h1].h
        and rows[l2].l > rows[l1].l
    ):
        return 1

    if (
        rows[h2].h < rows[h1].h
        and rows[l2].l < rows[l1].l
    ):
        return -1

    return 0


def divergence(rows):
    sub = rows[-60:]
    rsi = rsi_values(sub)

    for d in (1, -1):
        points = pivots(sub, -d, 3, 3)

        if len(points) < 2:
            continue

        i, j = points[-2:]

        a = edge(sub[i], -d)
        b = edge(sub[j], -d)

        if (
            j - i >= 5
            and d * (a - b) > a * 0.001
            and d * (rsi[j] - rsi[i]) > 2
        ):
            return d

    return 0


def fib_zone(rows, d):
    if not d:
        return None

    sub = rows[-80:]

    high = max(x.h for x in sub)
    low = min(x.l for x in sub)

    span = high - low

    if span <= 0:
        return None

    if d == 1:
        return [
            high - 0.786 * span,
            high - 0.618 * span,
        ]

    return [
        low + 0.618 * span,
        low + 0.786 * span,
    ]


def pools(rows, d):
    sub = rows[-90:-4]

    points = pivots(sub, d)

    groups = []

    for i in points:
        price = edge(sub[i], d)

        for group in groups:
            if abs(price / group[0] - 1) <= 0.003:
                group.append(price)
                break
        else:
            groups.append([price])

    return [
        average(group)
        for group in groups
        if len(group) >= 2
    ][-4:]


def session_levels(rows, ts):
    day = ts // DAY * DAY

    result = {}

    for name, start, end in (
        ("asia", 0, 8),
        ("london", 8, 16),
        ("ny", 16, 24),
    ):
        selected = [
            x for x in rows
            if day + start * H <= x.t - Q < day + end * H
        ]

        if not selected:
            continue

        hi = max(x.h for x in selected)
        lo = min(x.l for x in selected)

        later = [
            x for x in rows
            if x.t - Q >= day + end * H
        ]

        result[name] = {
            "high": hi,
            "low": lo,
            "high_swept": any(x.h > hi for x in later),
            "low_swept": any(x.l < lo for x in later),
        }

    return result


def inducement(rows, price, distance, d):
    points = pivots(rows, -d)

    candidates = []

    for i in points[-5:]:
        level = edge(rows[i], -d)

        gap = d * (price - level)

        if not 0.5 * distance <= gap <= 3.5 * distance:
            continue

        later = rows[i + 3:]

        swept = any(
            d * (edge(x, -d) - level) < 0
            for x in later
        )

        candidates.append({
            "level": level,
            "swept": swept,
            "gap": gap,
        })

    if not candidates:
        return {
            "level": None,
            "unswept": False,
        }

    nearest = min(candidates, key=lambda x: x["gap"])

    return {
        "level": nearest["level"],
        "unswept": not nearest["swept"],
    }


def is_displacement(rows, i, d):
    if i < 21:
        return False

    bar = rows[i]
    prior_atr = atr(rows[:i])

    return (
        prior_atr > 0
        and d * (bar.c - bar.o) >= 1.2 * prior_atr
        and volume_ratio(rows, i) >= 1.3
    )


def recent_displacement(rows):
    for i in range(len(rows) - 1, max(20, len(rows) - 4), -1):
        for d in (1, -1):
            if is_displacement(rows, i, d):
                return d

    return 0


def ltf_confirmation(a, h, d):
    last = a[-1]
    previous = a[-2]

    result = {
        "body": d * (last.c - last.o) > 0,
        "micro_bos": d * (
            last.c - edge(previous, d)
        ) > 0,
        "volume": volume_ratio(a) >= 1.2,
        "ema": d * (
            last.c - ema(h, 20)
        ) > 0,
    }

    result["score"] = sum(int(v) for v in result.values())

    return result


# ============================================================
# CYCLESYNC
# ============================================================

def three_candle_direction(rows):
    if len(rows) < 3:
        return 0

    c1, c2, c3 = rows[-3:]

    if (
        c2.l < c1.l
        and c1.l <= c2.c <= c1.h
        and c3.l >= c2.l
        and c3.c > c3.o
        and c3.c > c2.c
        and c3.c > c1.c
    ):
        return 1

    if (
        c2.h > c1.h
        and c1.l <= c2.c <= c1.h
        and c3.h <= c2.h
        and c3.c < c3.o
        and c3.c < c2.c
        and c3.c < c1.c
    ):
        return -1

    return 0


def cycle_structure(rows):
    if len(rows) < 22:
        return {"d": 0}

    d = three_candle_direction(rows)

    if d == 0:
        return {"d": 0}

    c1, c2, c3 = rows[-3:]

    current_atr = atr(rows[:-2])

    if current_atr <= 0:
        return {"d": 0}

    span = c3.h - c3.l

    if span <= 0:
        return {"d": 0}

    body = abs(c3.c - c3.o) / span

    closing_tail = (
        (c3.h - c3.c) / span
        if d == 1
        else (c3.c - c3.l) / span
    )

    sweep_depth = (
        d * (
            edge(c1, -d) - edge(c2, -d)
        ) / current_atr
    )

    previous = rows[:-1]

    pts = pivots(previous, d)

    fake = False

    if pts:
        level = edge(previous[pts[-1]], d)

        fake = (
            d * (edge(c3, d) - level) > 0
            and d * (c3.c - level) < 0
        )

    return {
        "d": d,
        "body_ratio": round(body, 4),
        "tail_ratio": round(closing_tail, 4),
        "sweep_atr": round(sweep_depth, 4),
        "vol_c2": round(volume_ratio(rows, -2), 4),
        "vol_c3": round(volume_ratio(rows, -1), 4),
        "atr": current_atr,
        "c2_low": c2.l,
        "c2_high": c2.h,
        "c3_close": c3.c,
        "c3_mid": (c3.h + c3.l) / 2,
        "c3_low": c3.l,
        "c3_high": c3.h,
        "fake_bos": fake,
        "confirmed": iso(c3.t),
    }


# ============================================================
# СТРАТЕГИЯ SMC
# ============================================================

def smc_setup(rows, a, d, atr15):
    """
    Подтверждённый Sweep.
    Затем импульс, закрытие за структурой,
    подтверждённая FVG или OB и последующий ретест.
    """

    if len(rows) < 40:
        return None

    opposite = pivots(rows, -d)
    structural = pivots(rows, d)

    n = len(rows)

    for j in range(n - 3, max(21, n - 19), -1):
        sweep_bar = rows[j]

        prior = [
            i for i in opposite
            if i + 2 < j
        ]

        levels = [
            i for i in structural
            if i + 2 < j
        ]

        if not prior or not levels:
            continue

        pool_level = edge(rows[prior[-1]], -d)

        sweep_edge = edge(sweep_bar, -d)

        if not (
            d * (sweep_edge - pool_level) < 0
            and d * (sweep_bar.c - pool_level) > 0
        ):
            continue

        if abs(sweep_edge - pool_level) < 0.1 * atr(rows[:j]):
            continue

        pivot_index = levels[-1]
        break_level = edge(rows[pivot_index], d)

        if any(
            d * (bar.c - break_level) > 0
            for bar in rows[pivot_index + 1:j + 1]
        ):
            continue

        break_index = None

        for i in range(j + 1, min(n, j + 8)):
            if d * (rows[i].c - break_level) > 0:
                break_index = i
                break

        if break_index is None:
            continue

        impulse = next((
            i for i in range(j + 1, break_index + 1)
            if is_displacement(rows, i, d)
        ), None)

        if impulse is None:
            continue

        if any(
            d * (edge(bar, -d) - sweep_edge) < 0
            for bar in rows[j + 1:]
        ):
            continue

        zones = []

        # FVG подтверждается только после формирования
        # соответствующей трёхсвечной структуры.
        for k in range(
            max(2, break_index, impulse + 1),
            min(n, break_index + 4),
        ):
            if d == 1 and rows[k].l > rows[k - 2].h:
                zones.append((
                    "FVG",
                    rows[k - 2].h,
                    rows[k].l,
                    rows[k].t,
                ))

            elif d == -1 and rows[k].h < rows[k - 2].l:
                zones.append((
                    "FVG",
                    rows[k].h,
                    rows[k - 2].l,
                    rows[k].t,
                ))

        # Последняя противоположная свеча перед импульсом.
        for k in range(impulse - 1, max(-1, j - 3), -1):
            bar = rows[k]

            if d * (bar.c - bar.o) >= 0:
                continue

            if d == 1:
                low, high = bar.l, bar.o
            else:
                low, high = bar.o, bar.h

            # Не использовать OB, который уже был пробит
            # до подтверждения BOS.
            invalid = any(
                d * (
                    edge(x, -d) - (low if d == 1 else high)
                ) < 0
                for x in rows[k + 1:break_index + 1]
            )

            if not invalid:
                zones.append((
                    "OB",
                    low,
                    high,
                    rows[break_index].t,
                ))

            break

        for kind, low, high, confirmed in zones:
            if high <= low:
                continue

            later = [
                x for x in a
                if x.t > confirmed
            ]

            if len(later) < 2:
                continue

            # Зона должна быть достаточно свежей.
            if a[-1].t - confirmed > 12 * H:
                continue

            far_edge = low if d == 1 else high

            if kind == "FVG":
                invalid = any(
                    d * (
                        edge(x, -d) - far_edge
                    ) <= 0
                    for x in later
                )
            else:
                invalid = any(
                    d * (
                        edge(x, -d) - far_edge
                    ) < 0
                    for x in later
                )

            if invalid:
                continue

            touches = [
                x for x in later[-5:-1]
                if x.l <= high and x.h >= low
            ]

            if not touches:
                continue

            if a[-1].c > high + 1.5 * atr15:
                continue

            if a[-1].c < low - 1.5 * atr15:
                continue

            return {
                "anchor": sweep_edge,
                "zone": kind,
                "zone_low": low,
                "zone_high": high,
                "sweep_level": pool_level,
                "bos_level": break_level,
                "sweep_time": iso(sweep_bar.t),
                "impulse_time": iso(rows[impulse].t),
                "bos_time": iso(rows[break_index].t),
                "zone_time": iso(confirmed),
                "retest_time": iso(touches[-1].t),
                "structure": (
                    "BOS"
                    if bias(rows[:j]) == d
                    else "CHoCH"
                ),
            }

    return None


# ============================================================
# СТРАТЕГИЯ TREND PULLBACK
# ============================================================

def pullback_setup(rows, d):
    if len(rows) < 55:
        return None

    distance = atr(rows)

    if distance <= 0:
        return None

    closes = [x.c for x in rows]

    for length in (20, 50):
        curve = ema_values(closes, length)

        last = rows[-1]

        if d * (last.c - curve[-1]) <= 0:
            continue

        if abs(last.c - curve[-1]) > 1.5 * distance:
            continue

        if d * (last.c - last.o) <= 0:
            continue

        if d * (last.c - edge(rows[-2], d)) <= 0:
            continue

        for i in range(len(rows) - 2, len(rows) - 6, -1):
            bar = rows[i]
            level = curve[i]

            if d * (rows[i - 1].c - curve[i - 1]) <= 0:
                continue

            # Реальное приближение к EMA.
            if not (
                bar.l <= level + 0.1 * distance
                and bar.h >= level - 0.1 * distance
            ):
                continue

            adverse = edge(bar, -d)

            if d * (adverse - level) < -0.6 * distance:
                continue

            if not (
                d * (bar.c - bar.o) < 0
                or d * (bar.c - rows[i - 1].c) < 0
            ):
                continue

            if any(
                d * (rows[k].c - curve[k]) < -0.4 * distance
                for k in range(i, len(rows))
            ):
                continue

            extreme = (
                min(x.l for x in rows[i:])
                if d == 1
                else max(x.h for x in rows[i:])
            )

            return {
                "anchor": extreme,
                "ema": length,
                "ema_level": level,
                "touch_time": iso(bar.t),
                "reversal_time": iso(last.t),
            }

    return None


# ============================================================
# СТРАТЕГИЯ BREAKOUT
# ============================================================

def breakout_setup(rows, d):
    if len(rows) < 40:
        return None

    distance = atr(rows)

    if distance <= 0:
        return None

    points = pivots(rows, d)

    for i in range(len(rows) - 3, len(rows) - 14, -1):
        confirmed = [
            k for k in points
            if k + 2 < i
        ]

        if not confirmed:
            continue

        pivot_index = confirmed[-1]
        level = edge(rows[pivot_index], d)

        if any(
            d * (x.c - level) > 0
            for x in rows[pivot_index + 1:i]
        ):
            continue

        if d * (rows[i].c - level) < 0.1 * distance:
            continue

        if volume_ratio(rows, i) < 1.2:
            continue

        after = rows[i + 1:]

        if len(after) < 2:
            continue

        # Ограничение глубины обратного прокола.
        if any(
            d * (edge(x, -d) - level) < -0.35 * distance
            for x in after
        ):
            continue

        # Удержание закрытий на правильной стороне.
        if any(
            d * (x.c - level) < -0.05 * distance
            for x in after
        ):
            continue

        retests = [
            x for x in after[:-1]
            if (
                abs(edge(x, -d) - level) <= 0.35 * distance
                and d * (x.c - level) > 0
            )
        ]

        if not retests:
            continue

        last = rows[-1]

        if not (
            d * (last.c - last.o) > 0
            and d * (last.c - edge(rows[-2], d)) > 0
            and d * (last.c - level) > 0
        ):
            continue

        if abs(last.c - level) > 2.5 * distance:
            continue

        anchor = (
            min(x.l for x in after)
            if d == 1
            else max(x.h for x in after)
        )

        return {
            "anchor": anchor,
            "break_level": level,
            "break_time": iso(rows[i].t),
            "retest_time": iso(retests[-1].t),
            "break_volume": round(volume_ratio(rows, i), 3),
        }

    return None


# ============================================================
# КОРРЕЛЯЦИЯ / КОНТЕКСТ РЫНКА
# ============================================================

def returns(rows):
    return {
        b.t: b.c / a.c - 1
        for a, b in zip(rows[-31:], rows[-30:])
    } if len(rows) >= 31 else {}


def correlation(a, b):
    if not a or not b:
        return None

    common = sorted(set(a) & set(b))

    if len(common) < 20:
        return None

    x = [a[k] for k in common]
    y = [b[k] for k in common]

    if len(set(x)) < 2 or len(set(y)) < 2:
        return None

    try:
        value = statistics.correlation(x, y)
    except statistics.StatisticsError:
        return None

    if not math.isfinite(value):
        return None

    return max(-1.0, min(1.0, value))


def market_mood(state, ts):
    saved = state.get("mood") or {}

    if 0 <= ts - saved.get("ts", 0) < H:
        return saved

    result = {
        "ts": ts,
        "fear_greed": None,
        "btc_dominance": None,
    }

    try:
        data = http_json(
            "GET",
            "https://api.alternative.me/fng/",
            params={"limit": 1},
            attempts=1,
            timeout=8,
        )

        fg = int(data["data"][0]["value"])

        if 0 <= fg <= 100:
            result["fear_greed"] = fg

    except Exception:
        pass

    try:
        data = http_json(
            "GET",
            "https://api.coingecko.com/api/v3/global",
            attempts=1,
            timeout=8,
        )

        value = number(
            data["data"]["market_cap_percentage"]["btc"]
        )

        result["btc_dominance"] = round(value, 2)

    except Exception:
        pass

    state["mood"] = result

    return result


def price_change(rows):
    if len(rows) < 2:
        return None

    return (rows[-1].c / rows[-2].c - 1) * 100


def build_context(sym, frames, btc, ts, mood):
    a = frames["15m"]
    h = frames["1h"]
    f = frames["4h"]

    price = a[-1].c
    atr15 = atr(a)

    require(
        atr15 > 0,
        f"{sym}: отсутствует волатильность",
    )

    trends = {
        tf: bias(
            frames[tf],
            2 if tf in ("1M", "1w", "12h", "6h") else 3,
        )
        for tf in TF
    }

    btc_day = bias(btc["1d"])
    btc_four = bias(btc["4h"])

    btc_bias = btc_day if btc_day == btc_four else 0

    btc_1h = price_change(btc["1h"])
    btc_4h = price_change(btc["4h"])

    change1 = price_change(h)
    change4 = price_change(f)

    rs1 = (
        change1 - btc_1h
        if change1 is not None and btc_1h is not None
        else None
    )

    rs4 = (
        change4 - btc_4h
        if change4 is not None and btc_4h is not None
        else None
    )

    current_adx = adx(a)
    bb = bb_width(a)

    ema50 = ema(a, 50)

    mean_range = average(true_ranges(a)[-50:])

    volatility = atr15 / mean_range if mean_range else 1.0

    if volatility > 2.5:
        regime = "high_volatility"

    elif current_adx >= 22 and price > ema50:
        regime = "trending_up"

    elif current_adx >= 22 and price < ema50:
        regime = "trending_down"

    elif bb < 0.75:
        regime = "squeeze"

    else:
        regime = "ranging"

    day_start = ts // DAY * DAY
    week_start = day_start - utc(ts).weekday() * DAY

    def opening(start):
        for rows, step in ((a, Q), (h, H)):
            for item in rows:
                if item.t - step == start:
                    return item.o
        return None

    fib = fib_zone(h, trends["1h"])

    fib_near = bool(
        fib
        and fib[0] - atr15 <= price <= fib[1] + atr15
    )

    weekly_rows = [
        x for x in h
        if x.t - H >= week_start
    ]

    context = {
        "symbol": sym,
        "asof_utc": iso(ts),
        "bar_ts": a[-1].t,
        "price": price,
        "atr_15m": atr15,

        "bias": trends,

        "bull_count": list(trends.values()).count(1),
        "bear_count": list(trends.values()).count(-1),

        "regime": regime,
        "session": session_name(ts),

        "adx_15m": current_adx,
        "bb_width_ratio": bb,
        "volatility_ratio": round(volatility, 3),

        "vol_ratio_15m": round(volume_ratio(a), 4),

        "ema20_15m": ema(a, 20),
        "ema50_15m": ema50,

        "ema20_1h": ema(h, 20),
        "ema50_1h": ema(h, 50),

        "rsi_15m": round(rsi_values(a)[-1], 2),
        "rsi_1h": round(rsi_values(h)[-1], 2),

        "div_1h": divergence(h),
        "div_4h": divergence(f),

        "macd_15m": macd(a),
        "macd_1h": macd(h),

        "vwap24": vwap(a[-96:]),
        "weekly_vwap": vwap(weekly_rows),

        "profile": volume_profile(h),

        "daily_open": opening(day_start),
        "weekly_open": opening(week_start),

        "session_levels": session_levels(a, ts),

        "fib": fib,
        "fib_near": fib_near,

        "btc_bias": btc_bias,
        "btc_ret_1h_pct": btc_1h,
        "btc_ret_4h_pct": btc_4h,

        "change_1h_pct": change1,

        "rs_1h": round(rs1, 3) if rs1 is not None else None,
        "rs_4h": round(rs4, 3) if rs4 is not None else None,

        "btc_corr": correlation(
            returns(a),
            returns(btc["15m"]),
        ),

        "fear_greed": mood.get("fear_greed"),
        "btc_dominance": mood.get("btc_dominance"),

        "displacement_15m": recent_displacement(a),
        "displacement_1h": recent_displacement(h),

        "ltf": {
            side_name(d): ltf_confirmation(a, h, d)
            for d in (1, -1)
        },

        "idm": {
            side_name(d): inducement(a, price, atr15, d)
            for d in (1, -1)
        },

        "pools": {
            "buy": pools(a, -1) + pools(h, -1),
            "sell": pools(a, 1) + pools(h, 1),
        },

        "cycles": {
            tf: cycle_structure(frames[tf])
            for tf in ("4h", "6h", "12h", "1d")
        },

        "last_15m": [
            {
                "open": b.o,
                "high": b.h,
                "low": b.l,
                "close": b.c,
                "volume": b.v,
            }
            for b in a[-8:]
        ],

        "liquidations": None,
    }

    return context


# ============================================================
# ПОИСК ТОРГОВЫХ СЦЕНАРИЕВ
# ============================================================

def find_setups(c, frames):
    result = []
    reasons = []

    def add(strategy, tf, d, entry, anchor, buffer, evidence):
        result.append({
            "strategy": strategy,
            "tf": tf,
            "d": d,
            "entry": entry,
            "anchor": anchor,
            "buffer": buffer,
            "evidence": evidence,
        })

    price = c["price"]
    atr15 = c["atr_15m"]

    for d in (1, -1):
        action = side_name(d)
        lt = c["ltf"][action]
        trends = c["bias"]

        if trends["4h"] == -d:
            reasons.append("BLOCKED_4H")
            continue

        if not lt["body"] or lt["score"] < 2:
            reasons.append("WAIT_LTF")
            continue

        for tf in ("15m", "1h"):
            rows = frames[tf]

            if lt["micro_bos"]:
                smc = smc_setup(
                    rows,
                    frames["15m"],
                    d,
                    atr15,
                )

                if smc:
                    add(
                        "SMC",
                        tf,
                        d,
                        price,
                        smc["anchor"],
                        atr15 * 0.25,
                        smc,
                    )

            trending = (
                c["regime"] == (
                    "trending_up"
                    if d == 1 else "trending_down"
                )
            )

            if (
                trending
                and (
                    trends["4h"] == d
                    or trends["1d"] == d
                )
            ):
                pullback = pullback_setup(rows, d)

                if pullback:
                    add(
                        "TrendPullback",
                        tf,
                        d,
                        price,
                        pullback["anchor"],
                        atr15 * 0.3,
                        pullback,
                    )
                else:
                    reasons.append("WAIT_PULLBACK_REACTION")

            if (
                c["regime"] != "ranging"
                and c["vol_ratio_15m"] > 1.5
                and lt["micro_bos"]
            ):
                breakout = breakout_setup(rows, d)

                if breakout:
                    add(
                        "Breakout",
                        tf,
                        d,
                        price,
                        breakout["anchor"],
                        atr15 * 0.25,
                        breakout,
                    )
                else:
                    reasons.append("WAIT_BREAKOUT_RETEST")

        # CycleSync: обязательные условия НЕ зависят от score.
        cycles = c["cycles"]

        for tf in ("4h", "6h"):
            model = cycles[tf]

            if model.get("d") != d:
                continue

            if model["body_ratio"] < C.CYCLE_MIN_BODY:
                reasons.append("BLOCKED_CYCLE_BODY")
                continue

            if model["tail_ratio"] > C.CYCLE_MAX_TAIL:
                reasons.append("BLOCKED_CYCLE_TAIL")
                continue

            if model["sweep_atr"] < C.CYCLE_MIN_SWEEP_ATR:
                reasons.append("BLOCKED_CYCLE_SHALLOW_SWEEP")
                continue

            if model["vol_c2"] < C.CYCLE_MIN_SWEEP_VOL:
                reasons.append("BLOCKED_CYCLE_VOLUME")
                continue

            sync = (
                trends["12h"] == d
                or trends["1d"] == d
                or cycles["12h"].get("d") == d
                or cycles["1d"].get("d") == d
            )

            if not sync:
                reasons.append("BLOCKED_CYCLE_NO_SYNC")
                continue

            if (
                c["displacement_15m"] == -d
                or lt["score"] < 2
            ):
                reasons.append("BLOCKED_CYCLE_LTF")
                continue

            entry = min(
                (model["c3_close"], model["c3_mid"]),
                key=lambda x: abs(price - x),
            )

            c3_extreme = (
                model["c3_high"]
                if d == 1 else model["c3_low"]
            )

            if d * (price - c3_extreme) > 0.5 * model["atr"]:
                reasons.append("BLOCKED_CYCLE_LATE")
                continue

            anchor = (
                model["c2_low"]
                if d == 1 else model["c2_high"]
            )

            add(
                "CycleSync",
                tf,
                d,
                entry,
                anchor,
                0.2 * model["atr"],
                model,
            )

    return result, reasons


# ============================================================
# ОЦЕНКА СЦЕНАРИЕВ
# ============================================================

def rule_score(c, setup):
    d = setup["d"]
    action = side_name(d)
    trends = c["bias"]

    score = 46

    score += {
        "SMC": 15,
        "TrendPullback": 9,
        "Breakout": 11,
        "CycleSync": 13,
    }[setup["strategy"]]

    score += min(
        12,
        2 * list(trends.values()).count(d),
    )

    score += 7 if trends["4h"] == d else 0
    score += 5 if trends["1d"] == d else 0

    score += c["ltf"][action]["score"] * 3

    if c["displacement_15m"] == d:
        score += 5

    if c["displacement_1h"] == d:
        score += 3

    if c["vol_ratio_15m"] >= 1.5:
        score += 4

    if (
        c["fib_near"]
        and trends["1h"] == d
    ):
        score += 3

    if c["btc_bias"] == d:
        score += 3

    if c["btc_bias"] == -d:
        score -= 6

    if c["div_4h"] == -d:
        score -= 5

    rs = c.get("rs_4h")

    if rs is not None:
        score += 4 * sign(d * rs)

    if (
        setup["strategy"] == "SMC"
        and c["idm"][action]["unswept"]
    ):
        score -= 8

    if c["regime"] == "high_volatility":
        score -= 8

    return max(0, min(100, int(score)))


def derivatives_penalty(c, row):
    md = c["market"]

    d = direction_of(row)

    oi = md.get("oi_1h_pct")
    change = c["change_1h_pct"]

    penalty = 0
    notes = []

    if (
        oi is not None
        and change is not None
        and abs(change) > 0.3
        and oi < -4
        and d * change > 0
    ):
        penalty += 12

        notes.append(
            "SHORT_COVERING"
            if change > 0
            else "LONG_LIQUIDATION"
        )

        if oi < -8:
            rs = c.get("rs_4h")

            squeeze_confirmed = (
                c["displacement_15m"] == d
                and rs is not None
                and d * rs > 0
                and (
                    c["bias"]["4h"] == d
                    or c["bias"]["6h"] == d
                )
            )

            gate(
                squeeze_confirmed,
                "BLOCKED_OI_COLLAPSE",
            )

    if (
        oi is not None
        and change is not None
        and oi > 8
        and abs(change) > 0.2
    ):
        penalty += 5 if d * change > 0 else 8

        notes.append(
            "LONG_BUILDUP"
            if change > 0
            else "SHORT_BUILDUP"
        )

    rate = md.get("funding_rate")

    if (
        md.get("funding_extreme")
        and rate is not None
        and d * rate > 0
    ):
        raise Blocked("BLOCKED_FUNDING_EXTREME")

    if (
        row["strategy"] == "CycleSync"
        and row["evidence"].get("fake_bos")
    ):
        penalty += C.CYCLE_FAKE_BOS_PENALTY
        notes.append("FAKE_BOS")

    return penalty, notes


def grade(c, row):
    d = direction_of(row)

    penalty, notes = derivatives_penalty(c, row)

    scores = [row["rule_score"]]

    if row.get("weak_score") is not None:
        scores.append(row["weak_score"])

    if row.get("strong_score") is not None:
        scores.append(row["strong_score"])

    raw = min(scores)

    score = max(0, raw - penalty)

    row.update({
        "raw_score": raw,
        "penalty": penalty,
        "score": score,
        "notes": " ".join(notes),
    })

    gate(
        row["rule_score"] >= C.RULE_SKIP_BELOW,
        "RULE_SKIP_LLM",
    )

    gate(
        score >= C.MIN_SCORE,
        "BLOCKED_SCORE",
    )

    trends = c["bias"]

    gate(
        trends["4h"] != -d,
        "BLOCKED_4H",
    )

    if trends["1d"] == -d:
        aligned = all(
            trends[tf] == d
            for tf in ("12h", "6h", "4h", "1h")
        )

        gate(
            aligned and score >= 85,
            "BLOCKED_1D",
        )

    rs4 = c.get("rs_4h")
    btc1 = c.get("btc_ret_1h_pct")
    btc4 = c.get("btc_ret_4h_pct")

    if C.REQUIRE_MARKET_DATA:
        gate(
            rs4 is not None
            and btc1 is not None
            and btc4 is not None,
            "BLOCKED_BTC_DATA",
        )

    if rs4 is not None:
        gate(
            d * rs4 >= -C.RS_BLOCK_THRESHOLD,
            "BLOCKED_RS_BTC",
        )

    if btc1 is not None and C.BTC_CASCADE_PCT > 0:
        gate(
            d * btc1 > -C.BTC_CASCADE_PCT,
            "BLOCKED_BTC_CASCADE",
        )

    if score < 85:
        gate(
            not (
                trends["1M"] == -d
                and trends["1w"] == -d
            ),
            "BLOCKED_MACRO",
        )

        gate(
            list(trends.values()).count(-d) < 5,
            "BLOCKED_CONFLUENCE",
        )

        gate(
            c["btc_bias"] != -d,
            "BLOCKED_BTC_TREND",
        )

        gate(
            c["div_4h"] != -d,
            "BLOCKED_DIVERGENCE",
        )

        fg = c.get("fear_greed")

        if fg is not None:
            gate(
                not (
                    (d == 1 and fg >= 80)
                    or (d == -1 and fg <= 20)
                ),
                "BLOCKED_FEAR_GREED",
            )

        if row["strategy"] == "SMC":
            gate(
                not c["idm"][row["action"]]["unswept"],
                "BLOCKED_IDM_UNSWEPT",
            )

    return row


# ============================================================
# ТОЧНОСТЬ ЦЕН / РИСК / РАЗМЕР ПОЗИЦИИ
# ============================================================

def snap(value, step, direction=0):
    require(
        step > 0,
        "Некорректный шаг цены",
    )

    if direction > 0:
        rounding = ROUND_CEILING
    elif direction < 0:
        rounding = ROUND_FLOOR
    else:
        rounding = ROUND_HALF_UP

    decimal_step = Decimal(str(step))

    units = (
        Decimal(str(value)) / decimal_step
    ).to_integral_value(rounding=rounding)

    return float(units * decimal_step)


def calculate_position(entry, stop, meta):
    distance = abs(entry - stop)

    gate(
        entry > 0 and stop > 0 and distance > 0,
        "BLOCKED_INVALID_RISK",
    )

    gate(
        C.LEVERAGE <= meta["max_leverage"],
        "BLOCKED_LEVERAGE",
    )

    costs = (
        C.FEE_PCT_PER_SIDE + C.SLIPPAGE_PCT
    ) / 100

    estimated_loss_per_unit = (
        distance + costs * (entry + stop)
    )

    risk_budget = (
        C.ACCOUNT_SIZE * C.RISK_PER_TRADE_PCT / 100
    )

    quantity = min(
        risk_budget / estimated_loss_per_unit,
        C.ACCOUNT_SIZE * C.LEVERAGE / entry,
        meta["max_qty"],
    )

    # Две равные части для TP1 и TP2.
    double_step = float(
        Decimal(str(meta["step"])) * 2
    )

    quantity = snap(quantity, double_step, -1)

    gate(
        quantity > 0
        and quantity / 2 >= meta["min_qty"],
        "BLOCKED_MIN_QUANTITY",
    )

    gate(
        quantity / 2 * min(entry, stop) >= meta["min_notional"],
        "BLOCKED_MIN_NOTIONAL",
    )

    risk_net = quantity * estimated_loss_per_unit

    gate(
        risk_net <= risk_budget + 1e-8,
        "BLOCKED_POSITION_RISK",
    )

    return {
        "qty": quantity,
        "notional": quantity * entry,
        "margin": quantity * entry / C.LEVERAGE,
        "risk_gross_usdt": quantity * distance,
        "risk_usdt": risk_net,
        "fee_pct": C.FEE_PCT_PER_SIDE,
        "slippage_pct": C.SLIPPAGE_PCT,
    }


def construct_plan(c, setup, meta):
    d = setup["d"]
    action = side_name(d)

    tick = meta["tick"]

    entry = snap(
        setup["entry"],
        tick,
    )

    gate(entry > 0, "BLOCKED_BAD_ENTRY")

    atr15 = c["atr_15m"]

    min_distance = max(
        1.5 * atr15,
        entry * C.MIN_STOP_PCT / 100,
    )

    structural_stop = (
        setup["anchor"] - d * setup["buffer"]
    )

    stop = d * min(
        d * structural_stop,
        d * entry - min_distance,
    )

    original_stop = stop

    if C.STOP_JITTER_ATR > 0:
        seed = (
            f"{c['symbol']}:{c['bar_ts']}:"
            f"{action}:{setup['strategy']}"
        )

        jitter = random.Random(seed).uniform(
            0,
            C.STOP_JITTER_ATR,
        ) * atr15

        stop -= d * jitter

    # Сдвиг стопа от скоплений равных экстремумов.
    buffer = 0.35 * atr15

    liquidity_levels = sorted(
        c["pools"][action],
        reverse=d == 1,
    )

    for level in liquidity_levels:
        if (
            d * (entry - level) > 0
            and abs(stop - level) <= buffer
        ):
            stop = d * min(
                d * stop,
                d * level - buffer,
            )

    # Стоп округляется наружу.
    stop = snap(stop, tick, -d)

    gate(
        stop > 0 and d * (entry - stop) > 0,
        "BLOCKED_BAD_STOP",
    )

    distance = abs(entry - stop)

    stop_pct = distance / entry * 100

    gate(
        distance + entry * 1e-12 >= min_distance,
        "BLOCKED_STOP_TOO_TIGHT",
    )

    gate(
        stop_pct <= C.MAX_STOP_PCT + 1e-10,
        "BLOCKED_STOP_TOO_WIDE",
    )

    # Цели рассчитываются только ПОСЛЕ итогового стопа.
    tp1 = snap(
        entry + d * C.MIN_RR * distance,
        tick,
        d,
    )

    tp2 = snap(
        entry + d * (C.MIN_RR + 1.5) * distance,
        tick,
        d,
    )

    gate(
        min(entry, stop, tp1, tp2) > 0
        and d * stop < d * entry < d * tp1 < d * tp2,
        "BLOCKED_INVALID_LEVELS",
    )

    rr = abs(tp1 - entry) / distance

    gate(
        rr + 1e-10 >= C.MIN_RR,
        "BLOCKED_RR_LOW",
    )

    position = calculate_position(
        entry,
        stop,
        meta,
    )

    costs = (
        C.FEE_PCT_PER_SIDE + C.SLIPPAGE_PCT
    ) / 100

    rr_net = (
        abs(tp1 - entry) - costs * (entry + tp1)
    ) / (
        distance + costs * (entry + stop)
    )

    row = {
        "symbol": c["symbol"],
        "action": action,
        "strategy": setup["strategy"],
        "tf": setup["tf"],

        "entry": entry,
        "stop": stop,
        "tp1": tp1,
        "tp2": tp2,

        "rr": rr,
        "rr_net": rr_net,
        "stop_pct": stop_pct,
        "stop_adjusted": stop != original_stop,

        "bar_ts": c["bar_ts"],
        "regime": c["regime"],
        "session": c["session"],

        "evidence": setup["evidence"],

        "rule_score": rule_score(c, setup),

        "weak_score": None,
        "strong_score": None,

        "strong_confirmed": False,
        "source": "rules",

        "reason": "Программные условия подтверждены.",

        "rs_1h": c["rs_1h"],
        "rs_4h": c["rs_4h"],

        "entry_expiry_hours": C.ENTRY_EXPIRY_HOURS,
        "time_stop_hours": C.TIME_STOP_HOURS,

        **position,
    }

    return row


# ============================================================
# DEEPSEEK — НЕЗАВИСИМАЯ ПРОВЕРКА
# ============================================================

def model_payload(c, row):
    plan_keys = (
        "symbol",
        "action",
        "strategy",
        "tf",
        "entry",
        "stop",
        "tp1",
        "tp2",
        "rr",
        "rr_net",
        "stop_pct",
        "evidence",
    )

    return {
        "market_context": c,
        "proposed_plan": {
            k: row[k]
            for k in plan_keys
        },
    }


def ask_model(payload, strong=False):
    model = (
        C.LLM_MODEL_STRONG
        if strong else C.LLM_MODEL
    )

    timeout = (
        C.STRONG_TIMEOUT_S
        if strong else C.LLM_TIMEOUT_S
    )

    max_tokens = (
        C.STRONG_MAX_TOKENS
        if strong else C.LLM_MAX_TOKENS
    )

    prompt = f"""
Ты независимый аналитик рынка криптовалютных USDT perpetual.

Твоя задача — проверить подготовленный Python торговый сценарий.
Это модельный анализ без выставления реальных ордеров.

Проверь структуру, ликвидность, тренд, импульс, объём,
волатильность, корреляцию с BTC, относительную силу,
funding, OI, положение цены и достижимость целей.

Код направления:
1 — bullish, -1 — bearish, 0 — neutral.

Стратегии:
SMC — последовательный sweep, displacement, BOS/CHoCH,
подтверждённая FVG или OB, возврат и подтверждение 15m.

TrendPullback — направленный тренд, откат к EMA20/50,
реакция и продолжение движения.

Breakout — пробой уровня, удержание, ограниченный ретест,
продолжение движения.

CycleSync — трёхсвечная модель 4h/6h, подтверждение старшего ТФ,
контроль глубины sweep, объёма C2, тела и теней C3.

Не изменяй предложенные цены, направление и стратегию.
Если сценарий недостаточно качественный, выбери wait.
Не предлагай противоположную сделку.

BUY: TP1 выше входа минимум на {C.MIN_RR} расстояния стопа.
SELL: TP1 ниже входа минимум на {C.MIN_RR} расстояния стопа.

Недоступные данные не считай подтверждением.
Выборка ликвидаций — короткое наблюдение, а не статистика за сутки.
Не вычитай числовые штрафы Python повторно.

Score — целое число от 0 до 100.
Это оценка качества условий, а не вероятность прибыли.

Верни только JSON:
{{"action":"buy","strategy":"SMC","score":80,"reason":"Краткая причина на русском"}}

Или:
{{"action":"wait","strategy":"wait","score":50,"reason":"Причина отказа"}}
""".strip()

    body = {
        "model": model,
        "max_tokens": max_tokens,
        "messages": [
            {
                "role": "system",
                "content": prompt,
            },
            {
                "role": "user",
                "content": json.dumps(
                    payload,
                    ensure_ascii=False,
                    allow_nan=False,
                ),
            },
        ],
    }

    if "reasoner" not in model.lower():
        body["temperature"] = 0.1
        body["response_format"] = {
            "type": "json_object"
        }

    data = http_json(
        "POST",
        C.LLM_URL,
        body=body,
        headers={
            "Authorization": "Bearer " + C.LLM_API_KEY,
        },
        timeout=timeout,
        attempts=C.LLM_RETRY_ATTEMPTS,
    )

    try:
        choice = data["choices"][0]

        require(
            choice.get("finish_reason") in (None, "stop"),
            "Незавершённый ответ модели",
        )

        content = choice["message"]["content"]

        require(
            isinstance(content, str),
            "Нет текста ответа модели",
        )

        content = content.strip()

        if content.startswith("```"):
            content = re.sub(
                r"^```(?:json)?\s*|\s*```$",
                "",
                content,
                flags=re.IGNORECASE,
            )

        result = json.loads(content)

    except (KeyError, IndexError, TypeError, ValueError):
        raise BotError(
            "Некорректный JSON модели"
        ) from None

    require(
        isinstance(result, dict)
        and type(result.get("score")) is int
        and 0 <= result["score"] <= 100
        and result.get("action") in ("buy", "sell", "wait"),
        "Некорректные поля ответа модели",
    )

    return result


def apply_verdict(row, verdict, strong):
    prefix = "STRONG" if strong else "LLM"

    score_key = (
        "strong_score"
        if strong else "weak_score"
    )

    row[score_key] = verdict["score"]

    reason = " ".join(
        str(verdict.get("reason") or "").split()
    )[:350]

    if verdict["action"] == "wait":
        row["reason"] = reason
        row["score"] = min(
            row.get("score", 100),
            verdict["score"],
        )
        raise Blocked(prefix + "_WAIT")

    gate(
        verdict["action"] == row["action"]
        and verdict.get("strategy") == row["strategy"],
        "BLOCKED_" + prefix + "_CONFLICT",
    )

    if verdict["score"] < C.MIN_SCORE:
        row["score"] = verdict["score"]
        row["reason"] = reason

        raise Blocked(prefix + "_LOW_SCORE")

    row["reason"] = reason or "Сценарий подтверждён."

    if strong:
        row["strong_confirmed"] = True
        row["source"] = "dual_llm"
    else:
        row["source"] = "llm"


def confirm_models(c, row, budget):
    gate(
        budget["weak"] < C.LLM_MAX_PER_RUN,
        "BLOCKED_LLM_LIMIT",
    )

    if C.REQUIRE_STRONG_CONFIRM:
        gate(
            budget["strong"] < C.STRONG_MAX_PER_RUN,
            "BLOCKED_STRONG_LIMIT",
        )

    payload = model_payload(c, row)

    budget["weak"] += 1

    try:
        first = ask_model(
            payload,
            strong=False,
        )

    except TemporaryError:
        if C.FALLBACK_RULE and not C.REQUIRE_STRONG_CONFIRM:
            row["source"] = "rule_fallback"
            row["reason"] = (
                "Резервная программная оценка. "
                "Основная модель временно недоступна."
            )
            return

        raise

    apply_verdict(
        row,
        first,
        strong=False,
    )

    grade(c, row)

    if not C.REQUIRE_STRONG_CONFIRM:
        return

    gate(
        now() < row["bar_ts"] + Q,
        "BLOCKED_STALE_CANDLE",
    )

    budget["strong"] += 1

    # Вторая модель не получает ответ первой.
    second = ask_model(
        payload,
        strong=True,
    )

    apply_verdict(
        row,
        second,
        strong=True,
    )

    grade(c, row)


# ============================================================
# СОСТОЯНИЕ И ФАЙЛЫ
# ============================================================

LOG_FIELDS = (
    "ts_utc symbol status strategy action tf "
    "entry stop tp1 tp2 rr rr_net stop_pct "
    "rule_score raw_score penalty score weak_score strong_score "
    "strong_confirmed source regime session "
    "qty notional margin risk_usdt "
    "rs_1h rs_4h funding oi_30m oi_1h "
    "book_imbalance liq_imbalance reason"
).split()

RESULT_FIELDS = (
    "ts_sent ts_entry ts_closed symbol strategy action tf "
    "session regime score entry stop tp1 tp2 qty "
    "result tp1_hit hours_to_result "
    "mfe_pct mae_pct gross_r costs_r funding_r net_r "
    "net_usdt funding_usdt"
).split()


def initial_state(mode):
    return {
        "schema": SCHEMA,
        "exchange": "bybit_linear_usdt",
        "mode": mode,

        "open": {},
        "closed": [],

        "last_signals": {},
        "last_stops": {},
        "daily_counts": {},

        "paused": False,
        "kill": None,
        "stop_ack_ts": 0,

        "last_bar": 0,

        "tg_offset": 0,

        "last_run": None,
        "last_backup": None,
        "last_heartbeat": None,

        "near": {},
        "last_near_alert": {},

        "consecutive_failures": 0,
        "failure_alert_at": 0,

        "recent": [],
        "pending": None,
        "mood": {},
    }


def load_state(mode):
    path = C.data / "state.json"

    if not path.exists():
        leftovers = (
            "state.tmp",
            "results_log.csv",
            "signals_log.csv",
        )

        if any(
            (C.data / name).exists()
            for name in leftovers
        ):
            raise BotError(
                "Обнаружены журналы без state.json. "
                "Необходимо проверить резервную копию."
            )

        return initial_state(mode)

    try:
        state = json.loads(
            path.read_text(encoding="utf-8")
        )

    except (ValueError, OSError):
        raise BotError(
            "Не удалось прочитать state.json. "
            "Автоматического сброса не будет."
        ) from None

    require(
        isinstance(state, dict)
        and state.get("schema") == SCHEMA
        and state.get("exchange") == "bybit_linear_usdt"
        and state.get("mode") == mode,
        "Несовместимое состояние. Проверьте DATA_DIR. "
        "Не смешивайте старые версии и режимы.",
    )

    reference = initial_state(mode)

    for key, example in reference.items():
        require(
            key in state,
            f"Отсутствует поле состояния {key}",
        )

        if example is not None:
            require(
                type(state[key]) is type(example),
                f"Некорректный тип поля {key}",
            )

    for sym, position in state["open"].items():
        require(
            isinstance(position, dict)
            and position.get("symbol") == sym
            and position.get("action") in ("buy", "sell")
            and position.get("strategy") in STRATEGIES,
            "Повреждён открытый сигнал",
        )

        for key in ("entry", "stop", "tp1", "tp2", "qty"):
            require(
                number(position.get(key)) > 0,
                "Некорректные уровни открытого сигнала",
            )

    return state


def save_state(state):
    if state["mode"] == "backtest":
        return

    C.data.mkdir(
        parents=True,
        exist_ok=True,
        mode=0o700,
    )

    temporary = C.data / "state.tmp"
    target = C.data / "state.json"

    with temporary.open("w", encoding="utf-8") as file:
        json.dump(
            state,
            file,
            ensure_ascii=False,
            allow_nan=False,
            indent=2,
        )

        file.flush()
        os.fsync(file.fileno())

    os.replace(temporary, target)


@contextmanager
def run_lock():
    C.data.mkdir(
        parents=True,
        exist_ok=True,
        mode=0o700,
    )

    with (C.data / "bot.lock").open("a+b") as handle:
        try:
            if os.name == "nt":
                import msvcrt

                handle.seek(0)
                msvcrt.locking(
                    handle.fileno(),
                    msvcrt.LK_NBLCK,
                    1,
                )

            else:
                import fcntl

                fcntl.flock(
                    handle,
                    fcntl.LOCK_EX | fcntl.LOCK_NB,
                )

        except OSError:
            raise BotError(
                "Другой процесс уже работает в этом DATA_DIR"
            ) from None

        yield


def clean_csv_row(row):
    result = {}

    for key, value in row.items():
        if (
            key in ("ts_sent", "ts_entry", "ts_closed")
            and isinstance(value, int)
        ):
            value = iso(value)

        if (
            isinstance(value, str)
            and value.lstrip().startswith(("=", "+", "-", "@"))
        ):
            value = "'" + value

        result[key] = value

    return result


def write_results_file(path, rows, exclusive=False):
    mode = "x" if exclusive else "w"

    with path.open(
        mode,
        encoding="utf-8",
        newline="",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=RESULT_FIELDS,
            extrasaction="ignore",
        )

        writer.writeheader()

        for row in rows:
            writer.writerow(clean_csv_row(row))

        file.flush()
        os.fsync(file.fileno())


def sync_results(state):
    if state["mode"] == "backtest":
        return

    temporary = C.data / "results.tmp"
    target = C.data / "results_log.csv"

    write_results_file(
        temporary,
        state["closed"],
    )

    os.replace(temporary, target)


def write_log(state, ts, sym, status, row=None, reason=None):
    entry = dict(row or {})

    entry.update({
        "ts_utc": iso(ts),
        "symbol": sym,
        "status": status,
    })

    if reason is not None:
        entry["reason"] = str(reason)[:350]

    state["recent"].append(status)
    state["recent"] = state["recent"][-500:]

    if state["mode"] == "backtest":
        return

    print(sym, status)

    path = C.data / "signals_log.csv"

    header = not path.exists() or not path.stat().st_size

    with path.open(
        "a",
        encoding="utf-8",
        newline="",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=LOG_FIELDS,
            extrasaction="ignore",
        )

        if header:
            writer.writeheader()

        writer.writerow(clean_csv_row(entry))

        file.flush()
        os.fsync(file.fileno())


def backup_if_needed(state, ts):
    today = day_key(ts)

    if state["last_backup"] == today:
        return

    folder = C.data / "backups"

    folder.mkdir(
        mode=0o700,
        exist_ok=True,
    )

    for name in (
        "state.json",
        "signals_log.csv",
        "results_log.csv",
    ):
        source = C.data / name

        if source.exists():
            target = folder / f"{name}.{today}"
            shutil.copyfile(source, target)

        for item in folder.glob(name + ".????-??-??"):
            try:
                stamp = datetime.strptime(
                    item.name[-10:],
                    "%Y-%m-%d",
                ).date()
            except ValueError:
                continue

            if stamp <= utc(ts).date() - timedelta(days=C.BACKUP_DAYS):
                item.unlink()

    state["last_backup"] = today


# ============================================================
# РИСК ПОРТФЕЛЯ И KILL-SWITCH
# ============================================================

def risk_summary(state, ts):
    result = [
        row for row in state["closed"]
        if row.get("net_r") is not None
        and row["ts_closed"] <= ts
    ]

    result.sort(
        key=lambda r: (
            r["ts_closed"],
            r["symbol"],
        )
    )

    today_start = ts // DAY * DAY

    # Сегодня и шесть предыдущих календарных дней UTC.
    week_start = today_start - 6 * DAY

    daily = sum(
        row["net_r"]
        for row in result
        if row["ts_closed"] >= today_start
    )

    weekly = sum(
        row["net_r"]
        for row in result
        if row["ts_closed"] >= week_start
    )

    consecutive = 0

    for row in reversed(result):
        if row["ts_closed"] <= state["stop_ack_ts"]:
            break

        if row["result"] != "STOP":
            break

        consecutive += 1

    portfolio = sum(
        row["risk_usdt"]
        for row in state["open"].values()
    )

    margin = sum(
        row["margin"]
        for row in state["open"].values()
    )

    return {
        "daily": round(daily, 6),
        "weekly": round(weekly, 6),
        "stops": consecutive,
        "portfolio": portfolio,
        "margin": margin,
    }


def check_kill_switch(state, ts):
    risk = risk_summary(state, ts)

    if state["kill"]:
        return state["kill"]

    reason = None

    if risk["stops"] >= C.KILL_CONSECUTIVE_STOPS:
        reason = f"{risk['stops']} стопов подряд"

    elif risk["daily"] <= C.MAX_DAILY_LOSS_R:
        reason = (
            f"Дневной результат {risk['daily']:+.2f}R"
        )

    elif risk["weekly"] <= C.KILL_WEEK_NET_R:
        reason = (
            f"За 7 дней {risk['weekly']:+.2f}R"
        )

    if reason:
        state["paused"] = True
        state["kill"] = reason

    return reason


def resume_state(state, ts):
    if not state["paused"]:
        return "Бот уже работает. Счётчики сохранены."

    risk = risk_summary(state, ts)

    if risk["daily"] <= C.MAX_DAILY_LOSS_R:
        return (
            "Возобновление заблокировано: "
            f"дневной результат {risk['daily']:+.2f}R."
        )

    if risk["weekly"] <= C.KILL_WEEK_NET_R:
        return (
            "Возобновление заблокировано: "
            f"7 дней {risk['weekly']:+.2f}R."
        )

    if state["kill"] and risk["stops"] >= C.KILL_CONSECUTIVE_STOPS:
        state["stop_ack_ts"] = ts

    state["paused"] = False
    state["kill"] = None

    return "Новые сигналы снова разрешены."


def eligibility(state, sym, ts):
    if state["paused"]:
        return "BLOCKED_PAUSED"

    if state.get("pending"):
        return "BLOCKED_PENDING_DELIVERY"

    if sym in state["open"]:
        return "BLOCKED_OPEN_POSITION"

    if len(state["open"]) >= C.MAX_OPEN_SIGNALS:
        return "BLOCKED_MAX_OPEN"

    last = state["last_signals"].get(sym)

    if last is not None:
        if ts - last < C.COOLDOWN_MIN * MINUTE:
            return "BLOCKED_COOLDOWN"

    last_stop = state["last_stops"].get(sym)

    if last_stop is not None:
        if ts - last_stop < C.COOLDOWN_AFTER_STOP_MIN * MINUTE:
            return "BLOCKED_POST_STOP"

    if (
        state["daily_counts"].get(day_key(ts), 0)
        >= C.MAX_SIGNALS_PER_DAY
    ):
        return "BLOCKED_DAILY_LIMIT"

    return None


def portfolio_check(state, row, ts, current_returns, open_returns):
    risk = risk_summary(state, ts)

    max_risk = (
        C.ACCOUNT_SIZE * C.MAX_PORTFOLIO_RISK_PCT / 100
    )

    gate(
        risk["portfolio"] + row["risk_usdt"] <= max_risk + 1e-8,
        "BLOCKED_PORTFOLIO_RISK",
    )

    gate(
        risk["margin"] + row["margin"] <= C.ACCOUNT_SIZE + 1e-8,
        "BLOCKED_PORTFOLIO_MARGIN",
    )

    for sym in state["open"]:
        other = open_returns.get(sym)

        corr = correlation(
            current_returns,
            other,
        )

        gate(
            corr is not None,
            "BLOCKED_CORR_DATA_" + sym,
        )

        gate(
            abs(corr) <= C.MAX_CANDIDATE_CORR,
            "BLOCKED_CORR_" + sym,
        )


# ============================================================
# ВИРТУАЛЬНОЕ СОПРОВОЖДЕНИЕ
# ============================================================

def track_new(row, sent_ts):
    # Учитываем только полные минуты ПОСЛЕ отправки.
    start = (sent_ts // MINUTE + 1) * MINUTE

    return {
        **row,

        "ts_sent": sent_ts,
        "ts_entry": None,
        "ts_closed": None,

        "cursor": start,

        "expiry": (
            start + row["entry_expiry_hours"] * H
        ),

        "deadline": None,

        "tp1_hit": False,
        "tp1_time": None,

        "mfe_pct": 0.0,
        "mae_pct": 0.0,

        # Подписанная стоимость funding на одну единицу.
        # Положительное значение — расход.
        "funding_per_unit": 0.0,

        "funding_events": 0,
    }


def register_signal(state, row, sent_ts):
    sym = row["symbol"]

    require(
        sym not in state["open"],
        "Попытка повторного открытия сигнала",
    )

    state["open"][sym] = track_new(
        row,
        sent_ts,
    )

    state["last_signals"][sym] = sent_ts

    day = day_key(sent_ts)

    state["daily_counts"][day] = (
        state["daily_counts"].get(day, 0) + 1
    )

    state["near"].pop(sym, None)

    state["pending"] = None


def funding_charge(position, rate, mark):
    fraction = 0.5 if position["tp1_hit"] else 1.0

    position["funding_per_unit"] += (
        direction_of(position)
        * rate
        * mark
        * fraction
    )

    position["funding_events"] += 1


def close_position(position, code, exit_price=None):
    result = dict(position)

    result["result"] = code
    result["ts_closed"] = position["cursor"]

    result["hours_to_result"] = round(
        (position["cursor"] - position["ts_sent"]) / H,
        4,
    )

    if exit_price is None:
        result.update({
            "gross_r": None,
            "costs_r": None,
            "funding_r": None,
            "net_r": None,
            "net_usdt": None,
            "funding_usdt": None,
        })

        return result

    d = direction_of(position)

    entry = position["entry"]

    distance = abs(entry - position["stop"])

    if position["tp1_hit"]:
        average_exit = (
            position["tp1"] + exit_price
        ) / 2
    else:
        average_exit = exit_price

    gross_per_unit = d * (average_exit - entry)

    cost_rate = (
        position["fee_pct"]
        + position["slippage_pct"]
    ) / 100

    costs_per_unit = cost_rate * (
        entry + average_exit
    )

    funding_per_unit = position["funding_per_unit"]

    net_per_unit = (
        gross_per_unit
        - costs_per_unit
        - funding_per_unit
    )

    result.update({
        "gross_r": round(gross_per_unit / distance, 6),
        "costs_r": round(costs_per_unit / distance, 6),
        "funding_r": round(funding_per_unit / distance, 6),
        "net_r": round(net_per_unit / distance, 6),

        "net_usdt": round(
            net_per_unit * position["qty"],
            6,
        ),

        "funding_usdt": round(
            funding_per_unit * position["qty"],
            6,
        ),
    })

    return result


def advance_bar(p, bar):
    """
    Обработка одной закрытой минутной свечи.
    Неоднозначное внутрисвечное движение не угадывается.
    """

    require(
        bar.t == p["cursor"] + MINUTE,
        f"{p['symbol']}: пропущена минутная свеча",
    )

    events = []

    opening_ts = p["cursor"]

    p["cursor"] = bar.t

    d = direction_of(p)

    entry = p["entry"]

    entered_now = p["ts_entry"] is None

    if entered_now:
        if not bar.l <= entry <= bar.h:
            if p["cursor"] >= p["expiry"]:
                return close_position(
                    p,
                    "UNFILLED",
                ), events

            # До касания входа цена уже ушла за цель
            # или за уровень отмены сценария.
            if (
                d * (bar.c - p["tp1"]) >= 0
                or d * (bar.c - p["stop"]) <= 0
            ):
                return close_position(
                    p,
                    "CANCELLED",
                ), events

            return None, events

        p["ts_entry"] = opening_ts

        p["deadline"] = (
            opening_ts + p["time_stop_hours"] * H
        )

        events.append("ENTRY")

    favorable = edge(bar, d)
    adverse = edge(bar, -d)

    hit1 = d * (favorable - p["tp1"]) >= 0
    hit2 = d * (favorable - p["tp2"]) >= 0

    active_stop = (
        entry if p["tp1_hit"] else p["stop"]
    )

    hit_stop = d * (adverse - active_stop) <= 0

    if entered_now and (hit1 or hit_stop):
        return close_position(
            p,
            "AMBIGUOUS",
        ), events

    # Если открытие свечи уже за стопом,
    # учитываем менее выгодную цену открытия.
    if (
        not entered_now
        and d * (bar.o - active_stop) <= 0
    ):
        code = (
            "BE_AFTER_TP1"
            if p["tp1_hit"]
            else "STOP"
        )

        p["mae_pct"] = max(
            p["mae_pct"],
            d * (entry - bar.o) / entry * 100,
        )

        return close_position(
            p,
            code,
            bar.o,
        ), events

    if (
        not entered_now
        and d * (bar.o - p["tp2"]) >= 0
    ):
        if not p["tp1_hit"]:
            p["tp1_hit"] = True
            p["tp1_time"] = opening_ts
            events.append("TP1")

        p["mfe_pct"] = max(
            p["mfe_pct"],
            abs(p["tp2"] - entry) / entry * 100,
        )

        return close_position(
            p,
            "TP2",
            p["tp2"],
        ), events

    if hit_stop and (
        hit2 if p["tp1_hit"] else hit1
    ):
        return close_position(
            p,
            "AMBIGUOUS",
        ), events

    if hit_stop:
        if p["tp1_hit"]:
            return close_position(
                p,
                "BE_AFTER_TP1",
                entry,
            ), events

        p["mae_pct"] = max(
            p["mae_pct"],
            abs(entry - p["stop"]) / entry * 100,
        )

        return close_position(
            p,
            "STOP",
            p["stop"],
        ), events

    if hit1 and not p["tp1_hit"]:
        p["tp1_hit"] = True
        p["tp1_time"] = opening_ts

        events.append("TP1")

        p["mfe_pct"] = max(
            p["mfe_pct"],
            abs(p["tp1"] - entry) / entry * 100,
        )

        crossed_entry = (
            d * (adverse - entry) <= 0
        )

        if crossed_entry:
            if not hit2 and d * (bar.c - entry) <= 0:
                return close_position(
                    p,
                    "BE_AFTER_TP1",
                    entry,
                ), events

            return close_position(
                p,
                "AMBIGUOUS",
            ), events

    if hit2:
        p["mfe_pct"] = max(
            p["mfe_pct"],
            abs(p["tp2"] - entry) / entry * 100,
        )

        return close_position(
            p,
            "TP2",
            p["tp2"],
        ), events

    if entered_now:
        # В минуту входа порядок экстремумов неизвестен.
        favorable_move = d * (bar.c - entry)
        adverse_move = d * (entry - bar.c)

    else:
        favorable_move = d * (favorable - entry)
        adverse_move = d * (entry - adverse)

    p["mfe_pct"] = max(
        p["mfe_pct"],
        favorable_move / entry * 100,
    )

    p["mae_pct"] = max(
        p["mae_pct"],
        adverse_move / entry * 100,
    )

    if p["cursor"] >= p["deadline"]:
        return close_position(
            p,
            "TIMEOUT",
            bar.c,
        ), events

    return None, events


def candles_for_position(sym, start, end, archive):
    if archive is None:
        return candles(
            sym,
            MINUTE,
            start,
            end,
        )

    records = archive[sym]["minute"]

    left = index_at(records, start)
    right = index_at(records, end)

    return records[left:right]


def update_positions(state, ts, archive=None):
    """
    Сначала рассчитывает результаты по всем инструментам.
    Затем применяет результаты в порядке времени закрытия.

    При ошибке данных изменения текущего пакета не фиксируются.
    """

    staged = []
    completed = []

    cutoff = ts // MINUTE * MINUTE

    for sym, original in list(state["open"].items()):
        p = dict(original)

        start = p["cursor"]

        max_end = (
            p["deadline"]
            if p["deadline"] is not None
            else p["expiry"] + p["time_stop_hours"] * H
        )

        end = min(cutoff, max_end)

        if start >= end:
            continue

        records = candles_for_position(
            sym,
            start,
            end,
            archive,
        )

        require(
            records,
            f"{sym}: отсутствуют минутные свечи",
        )

        if archive is None:
            settlements = dict(
                funding_history(
                    sym,
                    start,
                    end - 1,
                )
            )
        else:
            rates = archive[sym]["funding"]

            left = index_at(rates, start - 1)
            right = index_at(rates, end - 1)

            settlements = dict(
                rates[left:right]
            )

        expected_funding = p.get("next_funding")

        events = []
        result = None

        for bar in records:
            require(
                bar.t == p["cursor"] + MINUTE,
                f"{sym}: разрыв минутных данных",
            )

            opening = bar.t - MINUTE

            if (
                p["ts_entry"] is not None
                and p["ts_entry"] < opening
            ):
                if (
                    archive is None
                    and expected_funding
                    and opening == expected_funding
                    and opening not in settlements
                ):
                    raise TemporaryError(
                        f"{sym}: ожидается публикация funding"
                    )

                if opening in settlements:
                    rate = settlements[opening]

                    mark = funding_mark_price(
                        sym,
                        opening,
                    )

                    funding_charge(
                        p,
                        rate,
                        mark,
                    )

            result, notes = advance_bar(p, bar)

            events.extend(notes)

            if result is not None:
                completed.append(result)
                break

        if result is None:
            require(
                p["cursor"] == end,
                f"{sym}: неполный набор минутных свечей",
            )

            if (
                archive is None
                and (
                    not expected_funding
                    or expected_funding < end
                )
            ):
                current = ticker(sym)

                p["next_funding"] = int(
                    current.get("nextFundingTime") or 0
                ) // 1000

        staged.append((sym, p, events, result))

    previous_kill = state["kill"]

    for sym, p, events, result in staged:
        if result is None:
            state["open"][sym] = p
        else:
            del state["open"][sym]

    completed.sort(
        key=lambda r: (
            r["ts_closed"],
            r["symbol"],
        )
    )

    for row in completed:
        state["closed"].append(row)

        if row["result"] == "STOP":
            state["last_stops"][row["symbol"]] = row["ts_closed"]

        check_kill_switch(
            state,
            row["ts_closed"],
        )

    check_kill_switch(state, ts)

    if staged:
        save_state(state)

    if completed:
        sync_results(state)

    if state["mode"] != "backtest":
        for sym, p, events, result in staged:
            lines = []

            if "ENTRY" in events:
                lines.append(
                    f"Вход: {fmt(p['entry'])}"
                )

            if "TP1" in events:
                lines.append(
                    f"TP1: {fmt(p['tp1'])}. "
                    "50% закрыто, стоп остатка на входе."
                )

            if result is not None:
                lines.append(
                    "Результат: " + result["result"]
                )

                if result["net_r"] is not None:
                    lines.append(
                        f"Gross: {result['gross_r']:+.3f}R\n"
                        f"Издержки: {result['costs_r']:.3f}R\n"
                        f"Funding: {result['funding_r']:+.3f}R\n"
                        f"Net: {result['net_r']:+.3f}R\n"
                        f"Итог модели: {result['net_usdt']:+.3f} USDT"
                    )
                else:
                    lines.append(
                        "Не входит в расчёт винрейта."
                    )

            if lines:
                notify(
                    state,
                    f"📍 {sym}\n" + "\n".join(lines),
                )

    if state["kill"] and not previous_kill:
        save_state(state)

        notify(
            state,
            "🛑 KILL-SWITCH\n"
            + state["kill"]
            + "\nНовые сигналы остановлены.",
        )


# ============================================================
# СТАТИСТИКА
# ============================================================

def statistics_for(rows):
    valid = [
        r for r in rows
        if r.get("net_r") is not None
    ]

    valid.sort(
        key=lambda r: (
            r["ts_closed"],
            r["symbol"],
        )
    )

    wins = sum(
        r["net_r"] > 0 for r in valid
    )

    losses = sum(
        r["net_r"] < 0 for r in valid
    )

    flat = len(valid) - wins - losses

    profit = sum(
        max(0, r["net_r"]) for r in valid
    )

    loss = abs(sum(
        min(0, r["net_r"]) for r in valid
    ))

    equity = 0.0
    peak = 0.0
    maximum_drawdown = 0.0

    for row in valid:
        equity += row["net_r"]
        peak = max(peak, equity)

        maximum_drawdown = max(
            maximum_drawdown,
            peak - equity,
        )

    return {
        "closed": len(valid),
        "wins": wins,
        "losses": losses,
        "flat": flat,

        "gross_wins": sum(
            r["gross_r"] > 0 for r in valid
        ),

        "gross_r": sum(
            r["gross_r"] for r in valid
        ),

        "net_r": sum(
            r["net_r"] for r in valid
        ),

        "net_usdt": sum(
            r["net_usdt"] for r in valid
        ),

        "costs_r": sum(
            r["costs_r"] for r in valid
        ),

        "funding_r": sum(
            r["funding_r"] for r in valid
        ),

        "winrate": (
            wins / len(valid) * 100
            if valid else None
        ),

        "expected_r": (
            equity / len(valid)
            if valid else None
        ),

        "profit_factor": (
            profit / loss
            if loss > 0 else None
        ),

        "drawdown": maximum_drawdown,

        "tp1": sum(
            bool(r.get("tp1_hit")) for r in valid
        ),

        "tp2": sum(
            r["result"] == "TP2" for r in valid
        ),

        "timeout": sum(
            r["result"] == "TIMEOUT" for r in valid
        ),

        "unfilled": sum(
            r["result"] == "UNFILLED" for r in rows
        ),

        "cancelled": sum(
            r["result"] == "CANCELLED" for r in rows
        ),

        "ambiguous": sum(
            r["result"] == "AMBIGUOUS" for r in rows
        ),
    }


def stats_text(state):
    values = statistics_for(state["closed"])

    wr = (
        f"{values['winrate']:.1f}%"
        if values["winrate"] is not None
        else "—"
    )

    gross_wr = (
        f"{100 * values['gross_wins'] / values['closed']:.1f}%"
        if values["closed"]
        else "—"
    )

    pf = (
        f"{values['profit_factor']:.2f}"
        if values["profit_factor"] is not None
        else "—"
    )

    expectancy = (
        f"{values['expected_r']:+.3f}R"
        if values["expected_r"] is not None
        else "—"
    )

    total = len(state["closed"]) + len(state["open"])

    return (
        f"📊 BYBIT SMC V{VERSION}\n"
        f"Режим: {state['mode']}\n"
        f"Всего сигналов: {total}\n"
        f"В работе: {len(state['open'])}\n"
        f"Закрыто однозначно: {values['closed']}\n\n"

        f"✅ Плюс: {values['wins']}\n"
        f"❌ Минус: {values['losses']}\n"
        f"Ноль: {values['flat']}\n"
        f"Winrate net: {wr}\n"
        f"Winrate gross: {gross_wr}\n\n"

        f"TP1: {values['tp1']}\n"
        f"TP2: {values['tp2']}\n"
        f"TIMEOUT: {values['timeout']}\n"
        f"Без входа: {values['unfilled']}\n"
        f"Отменено: {values['cancelled']}\n"
        f"Неоднозначно: {values['ambiguous']}\n\n"

        f"Gross: {values['gross_r']:+.2f}R\n"
        f"Издержки: {values['costs_r']:.2f}R\n"
        f"Funding: {values['funding_r']:+.2f}R\n"
        f"Net: {values['net_r']:+.2f}R\n"
        f"Модель: {values['net_usdt']:+.2f} USDT\n\n"

        f"Profit Factor: {pf}\n"
        f"Ожидание: {expectancy}\n"
        f"Макс. просадка закрытых сделок: "
        f"{values['drawdown']:.2f}R"
    )


def report_text(state):
    lines = [stats_text(state)]

    for field, heading in (
        ("strategy", "СТРАТЕГИИ"),
        ("symbol", "ИНСТРУМЕНТЫ"),
        ("session", "ТОРГОВЫЕ СЕССИИ"),
    ):
        lines.append("\n━━ " + heading + " ━━")

        names = sorted({
            row.get(field, "unknown")
            for row in state["closed"]
        })

        if not names:
            lines.append("Пока нет завершённых сигналов.")

        for name in names:
            rows = [
                row for row in state["closed"]
                if row.get(field, "unknown") == name
            ]

            values = statistics_for(rows)

            wr = (
                f"{values['winrate']:.1f}%"
                if values["winrate"] is not None
                else "—"
            )

            lines.append(
                f"{name}: {values['closed']} сделок · "
                f"W {values['wins']} / L {values['losses']} · "
                f"WR {wr} · {values['net_r']:+.2f}R"
            )

    return "\n".join(lines)


def status_text(state):
    ts = now()
    risk = risk_summary(state, ts)

    opened = []

    for sym, position in state["open"].items():
        stage = (
            "ожидание"
            if position["ts_entry"] is None
            else "TP1"
            if position["tp1_hit"]
            else "в позиции"
        )

        opened.append(f"{sym}: {stage}")

    return (
        f"🤖 BYBIT SMC V{VERSION}\n"
        f"Режим: {state['mode']}\n"
        f"Последний цикл: {state['last_run'] or '—'}\n"
        f"Пауза: {'да' if state['paused'] else 'нет'}\n"
        f"Kill-switch: {state['kill'] or 'нет'}\n"
        f"Неясная доставка: {'да' if state['pending'] else 'нет'}\n\n"

        f"Score ≥ {C.MIN_SCORE}\n"
        f"R:R ≥ {C.MIN_RR}\n"
        f"Открыто: {len(state['open'])}/{C.MAX_OPEN_SIGNALS}\n"

        f"Сегодня: "
        f"{state['daily_counts'].get(day_key(ts), 0)}"
        f"/{C.MAX_SIGNALS_PER_DAY}\n"

        f"Риск портфеля: {risk['portfolio']:.2f} USDT\n"
        f"Маржа модели: {risk['margin']:.2f} USDT\n"

        f"Сегодня net: {risk['daily']:+.2f}R\n"
        f"7 дней net: {risk['weekly']:+.2f}R\n"
        f"Стопов подряд: {risk['stops']}\n"
        f"Сбоев подряд: {state['consecutive_failures']}\n\n"

        + ("\n".join(opened) or "Активных сигналов нет.")
    )


def blocks_text(state):
    counter = Counter(state["recent"])

    lines = [
        "Статусы последних 500 проверок:"
    ]

    for name, count in counter.most_common(20):
        lines.append(f"{name}: {count}")

    if len(lines) == 1:
        lines.append("Журнал пока пуст.")

    return "\n".join(lines)


# ============================================================
# TELEGRAM
# ============================================================

def telegram_send(text):
    require(
        len(text) <= 4000,
        "Слишком длинное сообщение Telegram",
    )

    try:
        response = HTTP.post(
            f"https://api.telegram.org/bot{C.TG_BOT_TOKEN}/sendMessage",
            json={
                "chat_id": C.TG_CHAT_ID,
                "text": text,
            },
            timeout=20,
            allow_redirects=False,
        )

        data = response.json()

    except (requests.RequestException, ValueError):
        raise TemporaryError(
            "Статус доставки Telegram неизвестен"
        ) from None

    if (
        isinstance(data, dict)
        and data.get("ok") is False
        and 400 <= response.status_code < 500
    ):
        raise TelegramRejected(
            f"Telegram HTTP {response.status_code}"
        )

    if (
        not isinstance(data, dict)
        or data.get("ok") is not True
        or not data.get("result", {}).get("message_id")
    ):
        raise TemporaryError(
            "Telegram не подтвердил доставку"
        )

    return int(
        data["result"].get("date") or now()
    )


def notify(state, text):
    if state["mode"] == "backtest":
        return True

    if state["mode"] == "forward":
        print(text)
        return True

    try:
        remaining = text

        while remaining:
            block = remaining[:3600]

            if len(remaining) > 3600:
                pos = block.rfind("\n")

                if pos > 1000:
                    block = block[:pos]

            telegram_send(block)

            remaining = remaining[len(block):].lstrip("\n")

            if remaining:
                time.sleep(1.1)

        return True

    except BotError as exc:
        print("Оповещение Telegram:", type(exc).__name__)
        return False


def poll_telegram(state):
    for _ in range(5):
        try:
            response = HTTP.get(
                f"https://api.telegram.org/bot{C.TG_BOT_TOKEN}/getUpdates",
                params={
                    "offset": state["tg_offset"],
                    "limit": 100,
                    "timeout": 0,
                },
                timeout=12,
                allow_redirects=False,
            )

            data = response.json()

            if not isinstance(data, dict) or data.get("ok") is not True:
                raise BotError("Telegram getUpdates недоступен")

            updates = data["result"]

        except (
            requests.RequestException,
            ValueError,
            KeyError,
        ):
            raise TemporaryError(
                "Не удалось получить команды Telegram"
            ) from None

        for update in updates:
            state["tg_offset"] = int(
                update["update_id"]
            ) + 1

            message = update.get("message") or {}

            chat = str(
                message.get("chat", {}).get("id")
            )

            user = str(
                message.get("from", {}).get("id")
            )

            if chat != C.TG_CHAT_ID:
                continue

            if C.TG_ADMIN_ID and user != C.TG_ADMIN_ID:
                continue

            words = (
                message.get("text") or ""
            ).strip().lower().split()

            if not words:
                continue

            cmd = words[0].split("@")[0]

            reply = None

            if cmd == "/pause":
                state["paused"] = True

                reply = (
                    "⏸ Новые сигналы остановлены. "
                    "Сопровождение прежних продолжается."
                )

            elif cmd == "/resume":
                reply = resume_state(
                    state,
                    now(),
                )

            elif cmd == "/status":
                reply = status_text(state)

            elif cmd == "/stats":
                reply = stats_text(state)

            elif cmd == "/report":
                reply = report_text(state)

            elif cmd == "/blocks":
                reply = blocks_text(state)

            elif cmd in ("/start", "/help"):
                reply = (
                    f"Bybit SMC V{VERSION}\n"
                    "Виртуальные сигналы без ордеров.\n\n"
                    "/status — состояние\n"
                    "/stats — статистика\n"
                    "/report — подробный отчёт\n"
                    "/blocks — причины блокировок\n"
                    "/pause — приостановить\n"
                    "/resume — возобновить"
                )

            if reply:
                save_state(state)
                notify(state, reply)

        save_state(state)

        if len(updates) < 100:
            return

    raise TemporaryError(
        "Очередь Telegram не обработана полностью"
    )


def signal_message(row, c):
    md = c["market"]

    buy = row["action"] == "buy"
    d = direction_of(row)

    direction = "LONG" if buy else "SHORT"

    icon = "🟢" if buy else "🔴"

    confirmation = (
        "✅ Две модели"
        if row["strong_confirmed"]
        else "Одна модель"
        if row["source"] == "llm"
        else "Программные правила"
    )

    trends = " | ".join(
        tf + " " + (
            "↑" if c["bias"][tf] == 1
            else "↓" if c["bias"][tf] == -1
            else "→"
        )
        for tf in TF
    )

    liq = c.get("liquidations")

    if liq:
        liq_text = (
            f"За {liq['seconds']} с: "
            f"Long {liq['long_usdt']:.0f} / "
            f"Short {liq['short_usdt']:.0f} USDT"
        )
    else:
        liq_text = "нет подтверждённых данных"

    funding_rate = md.get("funding_rate")

    funding_text = (
        f"{funding_rate * 100:.4f}%"
        if funding_rate is not None
        else "—"
    )

    lt = c["ltf"][side_name(d)]

    return (
        f"{icon} {row['symbol']} — {direction}\n"
        f"BYBIT USDT PERPETUAL\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"Стратегия: {row['strategy']} · {row['tf']}\n"
        f"Оценка: {row['score']}/100\n"
        f"{confirmation}\n\n"

        f"🎯 Вход: {fmt(row['entry'])}\n"
        f"🛑 Stop Loss: {fmt(row['stop'])}\n"
        f"Расстояние SL: {row['stop_pct']:.2f}%\n\n"

        f"💰 TP1: {fmt(row['tp1'])}\n"
        f"💰 TP2: {fmt(row['tp2'])}\n"
        f"R:R: {row['rr']:.2f}\n"
        f"R:R после расчётных торговых расходов: "
        f"{row['rr_net']:.2f}\n\n"

        f"Размер модели: {fmt(row['qty'])} ед.\n"
        f"Номинал: {row['notional']:.2f} USDT\n"
        f"Маржа ×{C.LEVERAGE}: {row['margin']:.2f} USDT\n"
        f"Риск до расходов: {row['risk_gross_usdt']:.2f} USDT\n"
        f"Риск с расходами: {row['risk_usdt']:.2f} USDT\n\n"

        f"📈 {trends}\n"
        f"Режим: {c['regime']}\n"
        f"Сессия: {c['session']}\n"
        f"ADX: {c['adx_15m']} · RSI: {c['rsi_15m']}\n"
        f"ATR: {fmt(c['atr_15m'])}\n"
        f"LTF: {lt['score']}/4\n"
        f"Объём 15m: ×{c['vol_ratio_15m']:.2f}\n"
        f"VWAP 24h: {fmt(c['vwap24'])}\n\n"

        f"BTC: {direction_name(c['btc_bias'])}\n"
        f"RS 1H / 4H: {fmt(c['rs_1h'])} / {fmt(c['rs_4h'])}\n"
        f"Fear & Greed: {fmt(c['fear_greed'])}\n"
        f"Funding: {funding_text}\n"
        f"OI 30m / 1h: "
        f"{fmt(md['oi_30m_pct'])}% / {fmt(md['oi_1h_pct'])}%\n"
        f"Дисбаланс стакана: {fmt(md.get('imbalance'))}\n"

        f"Ликвидации: {liq_text}\n\n"

        f"📝 {row['reason']}\n"
        f"Штрафы: {row['penalty']} · {row['notes'] or 'нет'}\n\n"

        f"Ожидание входа: {C.ENTRY_EXPIRY_HOURS} ч.\n"
        f"Сопровождение: {C.TIME_STOP_HOURS} ч после входа.\n"
        f"TP1: закрыть 50%, остаток на безубыток.\n"
        f"TP2: закрыть остаток.\n\n"

        f"Виртуальная модель. Ордеров нет.\n"
        f"Score не является вероятностью прибыли."
    )


def publish_signal(state, row, c, ts):
    sym = row["symbol"]

    if state["mode"] == "live":
        message = signal_message(row, c)

        # Сначала фиксируем намерение. При сетевой
        # неопределённости не отправляем сигнал повторно.
        state["pending"] = {
            "row": row,
            "created": ts,
        }

        save_state(state)

        try:
            sent = telegram_send(message)

        except TelegramRejected:
            state["pending"] = None
            save_state(state)
            raise

        except TemporaryError:
            print(
                "Неизвестный результат доставки. "
                "Проверьте Telegram и --doctor."
            )
            raise

    else:
        sent = ts

        if state["mode"] == "forward":
            print(signal_message(row, c))

    register_signal(
        state,
        row,
        sent,
    )

    save_state(state)

    status = (
        "SENT"
        if state["mode"] == "live"
        else "FORWARD"
        if state["mode"] == "forward"
        else "BACKTEST"
    )

    write_log(
        state,
        sent,
        sym,
        status,
        row,
    )


# ============================================================
# СКАНИРОВАНИЕ РЫНКА
# ============================================================

def market_log_fields(row, c):
    md = c["market"]
    liq = c.get("liquidations") or {}

    row.update({
        "funding": md.get("funding_rate"),
        "oi_30m": md.get("oi_30m_pct"),
        "oi_1h": md.get("oi_1h_pct"),
        "book_imbalance": md.get("imbalance"),
        "liq_imbalance": liq.get("imbalance"),
        "next_funding": md.get("next_funding"),
    })


def record_near(state, sym, row, ts):
    score = row.get("score")

    if score is None:
        return

    if not C.MIN_SCORE - 10 <= score < C.MIN_SCORE:
        return

    state["near"][sym] = {
        "score": score,
        "ts": ts,
        "regime": row.get("regime", "unknown"),
    }


def near_alert(state, ts):
    if (
        state["mode"] != "live"
        or state["paused"]
        or blocked_time(ts)
    ):
        return

    candidates = sorted(
        state["near"].items(),
        key=lambda item: item[1]["score"],
        reverse=True,
    )

    for sym, item in candidates:
        if sym in state["open"]:
            continue

        if ts - item["ts"] > Q:
            continue

        if item["score"] < C.MIN_SCORE - C.NEAR_ALERT_MARGIN:
            continue

        last = state["last_near_alert"].get(sym, 0)

        if ts - last < C.NEAR_ALERT_MIN_GAP * MINUTE:
            continue

        text = (
            f"⏳ {sym}\n"
            f"Оценка {item['score']}/{C.MIN_SCORE}\n"
            f"Режим: {item['regime']}\n"
            "Подтверждённого сигнала пока нет."
        )

        if notify(state, text):
            state["last_near_alert"][sym] = ts

        break


def open_return_map(state, ts, archive):
    result = {}

    for sym in state["open"]:
        if archive is not None:
            data = archive[sym]["frames"]["15m"]

            end = index_at(data, ts)

            rows = data[max(0, end - 31):end]

        else:
            rows = candles(
                sym,
                Q,
                ts - 31 * Q,
                ts,
            )

        require(
            len(rows) >= 31 and rows[-1].t == ts,
            f"{sym}: нет данных для корреляции",
        )

        result[sym] = returns(rows)

    return result


def time_gate(state, row, ts):
    gate(
        not state["paused"],
        "BLOCKED_PAUSED",
    )

    gate(
        not blocked_time(ts),
        "BLOCKED_TIME",
    )

    gate(
        row["bar_ts"] <= ts < row["bar_ts"] + Q,
        "BLOCKED_STALE_CANDLE",
    )

    code = eligibility(
        state,
        row["symbol"],
        ts,
    )

    if code:
        raise Blocked(code)


def scan(state, ts, archive=None):
    backtest = archive is not None
    live = state["mode"] == "live"

    cutoff = ts // Q * Q

    if (
        state["paused"]
        or state["pending"]
        or blocked_time(ts)
        or C.MAX_SIGNALS_PER_RUN == 0
    ):
        return False

    if state["last_bar"] >= cutoff:
        return False

    available = []

    for sym in C.symbols:
        code = eligibility(state, sym, ts)

        if code:
            write_log(
                state,
                ts,
                sym,
                code,
            )
        else:
            available.append(sym)

    if not available:
        state["last_bar"] = cutoff
        return False

    btc = get_frames(
        "BTCUSDT",
        cutoff,
        archive,
    )

    if backtest:
        mood = {
            "fear_greed": None,
            "btc_dominance": None,
        }
    else:
        mood = market_mood(state, ts)

    open_returns = open_return_map(
        state,
        cutoff,
        archive,
    )

    # Один анализ каждой закрытой 15m свечи.
    # Исключает повторные платные вызовы LLM.
    state["last_bar"] = cutoff
    save_state(state)

    candidates = []

    errors = 0
    evaluated = 0

    for sym in available:
        row = None

        try:
            if not backtest:
                gate(
                    now() < cutoff + Q,
                    "BLOCKED_STALE_CANDLE",
                )

            meta = instrument(sym)

            frames = (
                btc
                if sym == "BTCUSDT"
                else get_frames(sym, cutoff, archive)
            )

            c = build_context(
                sym,
                frames,
                btc,
                cutoff,
                mood,
            )

            setups, reasons = find_setups(c, frames)

            if not setups:
                reason = (
                    reasons[0]
                    if reasons
                    else "WAIT_NO_SETUP"
                )

                write_log(
                    state,
                    ts,
                    sym,
                    reason,
                    {
                        "regime": c["regime"],
                        "session": c["session"],
                    },
                    ", ".join(dict.fromkeys(reasons))[:300],
                )

                evaluated += 1
                continue

            md = market_data(
                sym,
                frames,
                cutoff if backtest else now(),
                archive,
            )

            c["market"] = md

            valid = []
            rejected = []

            for setup in setups:
                candidate = None

                try:
                    candidate = construct_plan(
                        c,
                        setup,
                        meta,
                    )

                    market_log_fields(candidate, c)

                    grade(c, candidate)

                    check_market_filters(
                        md,
                        candidate,
                        cutoff if backtest else now(),
                    )

                    valid.append(candidate)

                except Blocked as exc:
                    rejected.append((
                        str(exc),
                        candidate,
                    ))

            evaluated += 1

            if not valid:
                if rejected:
                    rejected.sort(
                        key=lambda item: (
                            (item[1] or {}).get("score", -1)
                        ),
                        reverse=True,
                    )

                    status, row = rejected[0]

                    write_log(
                        state,
                        ts,
                        sym,
                        status,
                        row,
                    )

                    if row and status == "BLOCKED_SCORE":
                        record_near(
                            state,
                            sym,
                            row,
                            ts,
                        )

                continue

            row = max(
                valid,
                key=lambda r: (
                    r["score"],
                    r["rr_net"],
                ),
            )

            candidates.append((
                row,
                c,
                frames,
                returns(frames["15m"]),
            ))

        except Blocked as exc:
            write_log(
                state,
                ts,
                sym,
                str(exc),
                row,
            )

        except BotError as exc:
            if backtest:
                raise

            errors += 1

            write_log(
                state,
                ts,
                sym,
                "MARKET_ERROR",
                row,
                str(exc),
            )

            print(sym, str(exc))

    candidates.sort(
        key=lambda item: (
            item[0]["score"],
            item[0]["rr_net"],
        ),
        reverse=True,
    )

    if candidates and not backtest:
        liquidations = liquidation_sample([
            item[0]["symbol"]
            for item in candidates
        ])
    else:
        liquidations = {}

    sent_count = 0

    budget = {
        "weak": 0,
        "strong": 0,
    }

    for row, c, frames, ret in candidates:
        sym = row["symbol"]

        stage = "PRECHECK"

        try:
            current = cutoff if backtest else now()

            gate(
                sent_count < C.MAX_SIGNALS_PER_RUN,
                "BLOCKED_MAX_PER_RUN",
            )

            time_gate(
                state,
                row,
                current,
            )

            portfolio_check(
                state,
                row,
                current,
                ret,
                open_returns,
            )

            c["liquidations"] = liquidations.get(sym)

            if live:
                stage = "LLM"

                confirm_models(
                    c,
                    row,
                    budget,
                )

                if C.REQUIRE_STRONG_CONFIRM:
                    gate(
                        row["strong_confirmed"],
                        "BLOCKED_NO_STRONG_CONFIRMATION",
                    )

                # Команда /pause, полученная во время
                # анализа моделей, должна быть обработана.
                stage = "TELEGRAM_POLL"

                poll_telegram(state)

            stage = "FINAL_MARKET_CHECK"

            current = cutoff if backtest else now()

            time_gate(
                state,
                row,
                current,
            )

            if not backtest:
                # Повторная проверка стакана, OI, funding,
                # текущей цены после ответа нейросети.
                c["market"] = market_data(
                    sym,
                    frames,
                    current,
                )

            market_log_fields(row, c)

            grade(c, row)

            current = cutoff if backtest else now()

            check_market_filters(
                c["market"],
                row,
                current,
            )

            portfolio_check(
                state,
                row,
                current,
                ret,
                open_returns,
            )

            time_gate(
                state,
                row,
                current,
            )

            stage = "PUBLISH"

            publish_signal(
                state,
                row,
                c,
                current,
            )

            open_returns[sym] = ret
            sent_count += 1

        except Blocked as exc:
            code = str(exc)

            write_log(
                state,
                current,
                sym,
                code,
                row,
            )

            if code in (
                "BLOCKED_SCORE",
                "LLM_WAIT",
                "LLM_LOW_SCORE",
                "STRONG_WAIT",
                "STRONG_LOW_SCORE",
            ):
                record_near(
                    state,
                    sym,
                    row,
                    current,
                )

        except BotError as exc:
            if backtest:
                raise

            errors += 1

            write_log(
                state,
                current,
                sym,
                stage + "_ERROR",
                row,
                str(exc),
            )

            print(sym, stage, str(exc))

            if state["pending"] or stage == "TELEGRAM_POLL":
                break

    if not backtest and sent_count == 0:
        near_alert(
            state,
            now(),
        )

    save_state(state)

    return (
        errors > 0
        and (
            evaluated == 0
            or sent_count == 0
        )
    )


# ============================================================
# ОСНОВНОЙ ЦИКЛ
# ============================================================

def record_failure(state, failed):
    if not failed:
        state["consecutive_failures"] = 0
        state["failure_alert_at"] = 0
        return

    state["consecutive_failures"] += 1

    ts = now()

    if (
        state["consecutive_failures"] >= 3
        and ts - state["failure_alert_at"] >= H
    ):
        notify(
            state,
            "⚠️ Обнаружены последовательные ошибки.\n"
            f"Количество: {state['consecutive_failures']}\n"
            "Проверьте Bybit, DeepSeek, Telegram и журнал.",
        )

        state["failure_alert_at"] = ts


def daily_heartbeat(state, ts):
    if state["mode"] != "live":
        return

    today = day_key(ts)

    if (
        utc(ts).hour < C.HEARTBEAT_HOUR_UTC
        or state["last_heartbeat"] == today
    ):
        return

    risk = risk_summary(state, ts)

    near = sorted(
        state["near"].items(),
        key=lambda entry: entry[1]["score"],
        reverse=True,
    )

    near_text = ", ".join(
        f"{sym}: {item['score']}"
        for sym, item in near[:3]
    ) or "нет"

    message = (
        f"📅 Сводка {today} UTC\n"
        f"Сегодня сигналов: "
        f"{state['daily_counts'].get(today, 0)}\n"
        f"Дневной результат: {risk['daily']:+.2f}R\n"
        f"Результат 7 дней: {risk['weekly']:+.2f}R\n"
        f"Близко к порогу: {near_text}\n\n"
        + stats_text(state)
    )

    if notify(state, message):
        state["last_heartbeat"] = today


def run_once(forward=False):
    mode = "forward" if forward else "live"

    if not forward:
        validate_live()

    with run_lock():
        state = load_state(mode)

        ts = now()

        save_state(state)

        backup_if_needed(state, ts)

        # results_log.csv можно восстановить из состояния.
        sync_results(state)

        state["near"] = {
            sym: item
            for sym, item in state["near"].items()
            if 0 <= ts - item["ts"] < DAY
        }

        failed = False
        poll_ok = True

        if not forward:
            try:
                poll_telegram(state)

            except BotError as exc:
                print("Telegram:", str(exc))

                failed = True
                poll_ok = False

        check_kill_switch(state, ts)

        try:
            needs_market = (
                bool(state["open"])
                or (
                    not state["paused"]
                    and not state["pending"]
                    and not blocked_time(ts)
                    and state["last_bar"] < ts // Q * Q
                )
            )

            if needs_market:
                check_server_clock()

            # Сопровождение не останавливается при /pause.
            if state["open"]:
                update_positions(
                    state,
                    now(),
                )

            check_kill_switch(
                state,
                now(),
            )

            if (
                poll_ok
                and not state["paused"]
                and not state["pending"]
            ):
                scan_failed = scan(
                    state,
                    now(),
                )

                failed = failed or scan_failed

            if state["pending"]:
                print(
                    "Новые сигналы заблокированы: "
                    "необходимо проверить доставку Telegram."
                )

                failed = True

        except BotError as exc:
            failed = True
            print("Ошибка цикла:", str(exc))

        record_failure(
            state,
            failed,
        )

        daily_heartbeat(
            state,
            now(),
        )

        state["last_run"] = iso(now())

        save_state(state)

        if not failed:
            print(
                "Цикл завершён.",
                "Открыто:",
                len(state["open"]),
                "Пауза:",
                state["paused"],
            )

        return int(failed)


# ============================================================
# ИСТОРИЧЕСКИЙ BACKTEST + КЭШ
# ============================================================

def parse_date(text):
    try:
        return int(
            datetime.strptime(
                text,
                "%Y-%m-%d",
            ).replace(tzinfo=UTC).timestamp()
        )
    except ValueError:
        raise BotError(
            "Используйте формат даты YYYY-MM-DD"
        ) from None


CACHE_SCHEMA = 1


def _bar_to_tuple(bar):
    return (bar.t, bar.o, bar.h, bar.l, bar.c, bar.v, bar.turnover)


def _bar_from_tuple(row):
    return Bar(*row)


def cache_dir_for(start, end):
    return C.data / "cache" / f"bt_{start}_{end}"


def _cache_manifest_ok(folder, start, end, symbols):
    path = folder / "manifest.json"

    if not path.exists():
        return False

    try:
        manifest = json.loads(
            path.read_text(encoding="utf-8")
        )
    except (ValueError, OSError):
        return False

    if not isinstance(manifest, dict):
        return False

    return (
        manifest.get("schema") == CACHE_SCHEMA
        and manifest.get("start") == start
        and manifest.get("end") == end
        and list(manifest.get("symbols") or []) == list(symbols)
        and (folder / "archive.pkl").exists()
    )


def save_cache(folder, start, end, symbols, archive):
    folder.mkdir(parents=True, exist_ok=True, mode=0o700)

    packed = {}

    for sym, data in archive.items():
        packed[sym] = {
            "frames": {
                tf: [_bar_to_tuple(b) for b in rows]
                for tf, rows in data["frames"].items()
            },
            "minute": [
                _bar_to_tuple(b)
                for b in data["minute"]
            ],
            "funding": list(data["funding"]),
            "oi": list(data["oi"]),
        }

    target = folder / "archive.pkl"
    tmp = folder / "archive.tmp"

    with tmp.open("wb") as file:
        pickle.dump(
            packed,
            file,
            protocol=pickle.HIGHEST_PROTOCOL,
        )
        file.flush()
        os.fsync(file.fileno())

    os.replace(tmp, target)

    manifest = {
        "schema": CACHE_SCHEMA,
        "start": start,
        "end": end,
        "symbols": list(symbols),
        "created": iso(now()),
        "size_bytes": target.stat().st_size,
    }

    m_target = folder / "manifest.json"
    m_tmp = folder / "manifest.tmp"

    with m_tmp.open("w", encoding="utf-8") as file:
        json.dump(manifest, file, ensure_ascii=False, indent=2)
        file.flush()
        os.fsync(file.fileno())

    os.replace(m_tmp, m_target)


def load_cache(folder, symbols):
    target = folder / "archive.pkl"

    try:
        with target.open("rb") as file:
            packed = pickle.load(file)
    except (OSError, pickle.UnpicklingError, EOFError):
        return None

    if not isinstance(packed, dict):
        return None

    archive = {}

    try:
        for sym in symbols:
            if sym not in packed:
                return None

            data = packed[sym]

            frames = {
                tf: [_bar_from_tuple(r) for r in rows]
                for tf, rows in data["frames"].items()
            }

            archive[sym] = {
                "frames": frames,
                "minute": [
                    _bar_from_tuple(r) for r in data["minute"]
                ],
                "funding": [
                    (int(t), float(r))
                    for t, r in data["funding"]
                ],
                "oi": [
                    (int(t), float(v))
                    for t, v in data["oi"]
                ],
            }
    except (KeyError, TypeError, ValueError):
        return None

    return archive


def clear_cache(folder):
    if folder.exists():
        shutil.rmtree(folder, ignore_errors=True)


def run_backtest(args):
    end = (
        parse_date(args.end)
        if args.end
        else now() // DAY * DAY - DAY
    )

    start = (
        parse_date(args.start)
        if args.start
        else end - 90 * DAY
    )

    require(
        start < end <= now(),
        "Некорректный период backtest",
    )

    require(
        end - start <= 90 * DAY,
        "За один запуск разрешено максимум 90 дней.",
    )

    all_symbols = list(dict.fromkeys(["BTCUSDT", *C.symbols]))

    print("=" * 60)
    print("BYBIT BACKTEST — ПРОГРАММНЫЕ ПРАВИЛА")
    print("Начало:", iso(start))
    print("Конец, не включая:", iso(end))
    print("Длительность:", (end - start) // DAY, "дней")
    print("Символы:", ", ".join(C.symbols))
    print("DeepSeek и Telegram отключены.")
    print("Исторический стакан и ликвидации не моделируются.")
    print("Funding: опубликованные ставки и mark-price proxy.")
    print("Применяются текущие ограничения контрактов Bybit.")
    print("=" * 60)

    folder = cache_dir_for(start, end)
    use_cache = not getattr(args, "no_cache", False)

    if use_cache and _cache_manifest_ok(
        folder, start, end, all_symbols
    ):
        cached = load_cache(folder, all_symbols)

        if cached is not None:
            print("Кэш найден:", folder)
            archive = cached

            for sym in all_symbols:
                data = archive[sym]
                frames_at(data["frames"], start)

                if sym in C.symbols:
                    require(
                        len(data["minute"])
                        == (end - start) // MINUTE
                        and data["minute"][0].t == start + MINUTE
                        and data["minute"][-1].t == end,
                        f"{sym}: неполная минутная история в кэше",
                    )
                    require(
                        data["funding"],
                        f"{sym}: пустой funding в кэше",
                    )
                    if C.REQUIRE_MARKET_DATA:
                        require(
                            data["oi"],
                            f"{sym}: пустой OI в кэше",
                        )

            print("Данные кэша проверены.")
        else:
            print("Кэш повреждён — будет перекачан.")
            use_cache = False
    else:
        use_cache = False

    if not use_cache:
        archive = {}

        for sym in all_symbols:
            print("Загрузка истории:", sym)

            instrument(sym)

            history = load_price_history(
                sym,
                start,
                end,
            )

            frames_at(history, start)

            archive[sym] = {
                "frames": history,
                "minute": [],
                "funding": [],
                "oi": [],
            }

            if sym not in C.symbols:
                continue

            minute_rows = candles(
                sym,
                MINUTE,
                start,
                end,
            )

            require(
                len(minute_rows) == (end - start) // MINUTE
                and minute_rows[0].t == start + MINUTE
                and minute_rows[-1].t == end,
                f"{sym}: неполная минутная история backtest",
            )

            funding_rows = funding_history(
                sym,
                start - 25 * DAY,
                end,
            )

            require(
                funding_rows,
                f"{sym}: отсутствует история funding",
            )

            try:
                oi_rows = oi_history(
                    sym,
                    start - 2 * H,
                    end,
                )
            except BotError:
                if C.REQUIRE_MARKET_DATA:
                    raise
                oi_rows = []

            if C.REQUIRE_MARKET_DATA:
                require(
                    oi_rows,
                    f"{sym}: отсутствует история OI",
                )

            archive[sym].update({
                "minute": minute_rows,
                "funding": funding_rows,
                "oi": oi_rows,
            })

            print(
                f"  1m: {len(minute_rows)} · "
                f"OI: {len(oi_rows)} · "
                f"Funding: {len(funding_rows)}"
            )

        try:
            save_cache(
                folder,
                start,
                end,
                all_symbols,
                archive,
            )
            print("Кэш сохранён:", folder)

        except OSError as exc:
            print("Кэш не сохранён:", type(exc).__name__)

    state = initial_state("backtest")

    for ts in range(start, end + 1, Q):
        if state["open"]:
            update_positions(state, ts, archive)

        check_kill_switch(state, ts)

        if ts >= end:
            break

        if not state["paused"]:
            scan(state, ts, archive)

        if ts % DAY == 0:
            print(
                day_key(ts),
                "завершено:",
                len(state["closed"]),
                "открыто:",
                len(state["open"]),
            )

    print()
    print(report_text(state))
    print()
    print(blocks_text(state))

    if state["kill"]:
        print()
        print("Сработал Kill-switch:", state["kill"])
        print(
            "После срабатывания новые сигналы "
            "не создавались."
        )

    if state["open"]:
        print()
        print(
            "Незавершённые сигналы на конце периода:",
            ", ".join(state["open"]),
        )
        print(
            "Они не включены в реализованный результат."
        )

    if args.out:
        path = Path(args.out).expanduser().resolve()

        require(
            not path.exists(),
            "Выходной CSV уже существует",
        )

        path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        write_results_file(
            path,
            state["closed"],
            exclusive=True,
        )

        print("Результаты записаны:", path)

    return 0


# ============================================================
# ОФЛАЙН-ПРОВЕРКИ
# ============================================================

def synthetic_series(end, step, count):
    result = []
    previous = 100.0

    for i in range(count):
        closing = end - (count - 1 - i) * step

        value = (
            100
            + math.sin(i * 0.21)
            + 0.25 * math.cos(i * 0.51)
        )

        volume = 100 + 20 * math.sin(i * 0.18)

        result.append(Bar(
            closing,
            previous,
            max(previous, value) + 0.21,
            min(previous, value) - 0.21,
            value,
            volume,
            value * volume,
        ))

        previous = value

    return result


def demo():
    print("Автономная проверка Bybit SMC V4.0")

    ts = int(
        datetime(
            2025,
            1,
            7,
            12,
            0,
            tzinfo=UTC,
        ).timestamp()
    )

    history = prepare_frames(
        synthetic_series(ts, Q, 180),
        synthetic_series(ts, H, 760),
        synthetic_series(ts, 4 * H, 180),
        synthetic_series(
            ts // DAY * DAY,
            DAY,
            1000,
        ),
    )

    frames = frames_at(history, ts)

    require(
        all(tf in frames for tf in TF)
        and "15m" in frames,
        "Ошибка таймфреймов",
    )

    c = build_context(
        "DEMOUSDT",
        frames,
        frames,
        ts,
        {},
    )

    json.dumps(
        c,
        ensure_ascii=False,
        allow_nan=False,
    )

    require(
        c["atr_15m"] > 0
        and "buy" in c["ltf"]
        and "4h" in c["cycles"],
        "Ошибка индикаторов",
    )

    find_setups(c, frames)

    print("OK: таймфреймы и индикаторы")

    meta = {
        "tick": 0.01,
        "step": 0.001,
        "min_qty": 0.001,
        "max_qty": 100000,
        "min_notional": 1.0,
        "max_leverage": 100,
    }

    require(
        snap(100.014, 0.01, -1) == 100.01
        and snap(100.014, 0.01, 1) == 100.02,
        "Ошибка округления tick size",
    )

    print("OK: Tick Size")

    example_context = dict(c)

    example_context.update({
        "price": 100.0,
        "atr_15m": 1.0,
        "pools": {
            "buy": [98.0],
            "sell": [102.0],
        },
    })

    for d in (1, -1):
        setup = {
            "strategy": "SMC",
            "tf": "15m",
            "d": d,
            "entry": 100.0,
            "anchor": 98.0 if d == 1 else 102.0,
            "buffer": 0.0,
            "evidence": {},
        }

        row = construct_plan(
            example_context,
            setup,
            meta,
        )

        require(
            row["rr"] + 1e-10 >= C.MIN_RR,
            "Ошибка расчёта R:R после коррекции стопа",
        )

        require(
            row["risk_usdt"]
            <= C.ACCOUNT_SIZE * C.RISK_PER_TRADE_PCT / 100 + 1e-8,
            "Превышен расчётный риск",
        )

    print("OK: LONG/SHORT, стоп, R:R и риск позиции")

    base = {
        "symbol": "DEMOUSDT",
        "strategy": "SMC",
        "tf": "15m",
        "action": "buy",
        "session": "prime",
        "regime": "trending_up",
        "score": 80,
        "entry": 100.0,
        "stop": 98.0,
        "tp1": 104.0,
        "tp2": 108.0,
        "qty": 1.0,
        "margin": 33.34,
        "risk_usdt": 2.2,
        "fee_pct": C.FEE_PCT_PER_SIDE,
        "slippage_pct": C.SLIPPAGE_PCT,
        "entry_expiry_hours": 4,
        "time_stop_hours": 48,
    }

    def simulate(source, data):
        position = track_new(source, ts)

        outcome = None
        events = []

        for o, h, l, close in data:
            bar = Bar(
                position["cursor"] + MINUTE,
                o,
                h,
                l,
                close,
                10,
                1000,
            )

            outcome, notes = advance_bar(
                position,
                bar,
            )

            events.extend(notes)

            if outcome:
                break

        return outcome, events

    outcome, events = simulate(
        base,
        [
            (100, 101, 99, 101),
            (101, 105, 101, 104),
            (104, 104, 99, 101),
        ],
    )

    require(
        outcome
        and outcome["result"] == "BE_AFTER_TP1"
        and outcome["gross_r"] == 1.0
        and "TP1" in events,
        "Ошибка частичного выхода",
    )

    rate = (
        C.FEE_PCT_PER_SIDE + C.SLIPPAGE_PCT
    ) / 100

    expected_net = round(
        1.0 - 101 * rate,
        6,
    )

    require(
        outcome["net_r"] == expected_net,
        "Ошибка расчёта торговых расходов",
    )

    print("OK: вход → TP1 → BE → net R")

    short = dict(
        base,
        action="sell",
        stop=102.0,
        tp1=96.0,
        tp2=92.0,
    )

    outcome, _ = simulate(
        short,
        [
            (100, 101, 99, 99),
            (99, 99, 91, 92),
        ],
    )

    require(
        outcome
        and outcome["result"] == "TP2"
        and outcome["gross_r"] == 3.0,
        "Ошибка SHORT TP2",
    )

    print("OK: SHORT → TP2")

    outcome, _ = simulate(
        base,
        [
            (100, 101, 99, 100),
            (100, 101, 97, 98),
        ],
    )

    require(
        outcome
        and outcome["result"] == "STOP"
        and outcome["gross_r"] == -1,
        "Ошибка STOP",
    )

    print("OK: STOP")

    outcome, _ = simulate(
        base,
        [
            (100, 101, 99, 100),
            (100, 105, 97, 101),
        ],
    )

    require(
        outcome
        and outcome["result"] == "AMBIGUOUS"
        and outcome["net_r"] is None,
        "Ошибка AMBIGUOUS",
    )

    print("OK: неоднозначные свечи")

    pending = track_new(base, ts)
    pending["expiry"] = pending["cursor"] + MINUTE

    expired, _ = advance_bar(
        pending,
        Bar(
            pending["cursor"] + MINUTE,
            101,
            102,
            100.5,
            101,
            10,
            1000,
        ),
    )

    require(
        expired
        and expired["result"] == "UNFILLED",
        "Ошибка срока ожидания входа",
    )

    print("OK: ENTRY EXPIRY")

    position = track_new(base, ts)

    bar = Bar(
        position["cursor"] + MINUTE,
        100,
        101,
        99,
        100,
        10,
        1000,
    )

    advance_bar(position, bar)

    require(
        position["deadline"]
        == position["ts_entry"] + 48 * H,
        "Ошибка времени сопровождения",
    )

    funding_charge(
        position,
        0.0001,
        100.0,
    )

    require(
        math.isclose(
            position["funding_per_unit"],
            0.01,
        ),
        "Ошибка начисления funding",
    )

    position["tp1_hit"] = True

    funding_charge(
        position,
        0.0001,
        100.0,
    )

    require(
        math.isclose(
            position["funding_per_unit"],
            0.015,
        ),
        "Ошибка funding после TP1",
    )

    print("OK: funding и частичная позиция")

    state = initial_state("backtest")

    state["closed"] = [
        {
            "symbol": "AUSDT",
            "ts_closed": ts - 7 * DAY,
            "result": "STOP",
            "net_r": -10.0,
        },
        {
            "symbol": "BUSDT",
            "ts_closed": ts - 6 * DAY,
            "result": "TP2",
            "net_r": 1.0,
        },
    ]

    require(
        risk_summary(state, ts)["weekly"] == 1.0,
        "Ошибка семи календарных дней",
    )

    print("OK: недельный Kill-switch")

    conflict = dict(base)

    try:
        apply_verdict(
            conflict,
            {
                "action": "sell",
                "strategy": "SMC",
                "score": 95,
                "reason": "Проверка конфликта",
            },
            True,
        )

    except Blocked as exc:
        require(
            str(exc) == "BLOCKED_STRONG_CONFLICT",
            "Ошибка статуса конфликта",
        )

    else:
        raise BotError(
            "Противоположный сигнал не был заблокирован"
        )

    print("OK: конфликт двух моделей")

    gap_position = track_new(base, ts)

    try:
        advance_bar(
            gap_position,
            Bar(
                gap_position["cursor"] + 120,
                100,
                101,
                99,
                100,
                10,
                1000,
            ),
        )

    except BotError:
        pass

    else:
        raise BotError(
            "Пропущенная минута не обнаружена"
        )

    print("OK: обнаружение пропусков минутных свечей")

    print("=" * 50)
    print("Встроенная автономная проверка завершена.")
    print("Сетевых запросов и записи состояния не было.")
    print("=" * 50)

    return 0


# ============================================================
# ДИАГНОСТИКА
# ============================================================

def check_market():
    check_server_clock()

    failed = False

    print("=" * 60)
    print("Проверка публичного API Bybit V5")
    print("=" * 60)

    for sym in dict.fromkeys(["BTCUSDT", *C.symbols]):
        try:
            ts = now()
            cutoff = ts // Q * Q

            meta = instrument(sym)

            frames = get_frames(
                sym,
                cutoff,
            )

            md = market_data(
                sym,
                frames,
                now(),
            )

            print()
            print(sym)
            print("  Цена:", fmt(md["mid"]))
            print("  Tick size:", fmt(meta["tick"]))
            print("  Qty step:", fmt(meta["step"]))

            print(
                "  Свечи:",
                ", ".join(
                    f"{k}={len(v)}"
                    for k, v in frames.items()
                ),
            )

            print("  OI:", fmt(md["oi_base"]))
            print("  OI 30m:", fmt(md["oi_30m_pct"]), "%")
            print("  OI 1h:", fmt(md["oi_1h_pct"]), "%")

            print(
                "  Funding:",
                fmt(md["funding_rate"]),
            )

            print(
                "  Следующий funding:",
                iso(md["next_funding"])
                if md.get("next_funding")
                else "—",
            )

            print(
                "  Интервал funding:",
                fmt(
                    md["funding_interval"] / H
                    if md.get("funding_interval")
                    else None
                ),
                "ч",
            )

            print(
                "  Оборот 24h:",
                fmt(md["turnover24h"]),
                "USDT",
            )

            print(
                "  Спред:",
                f"{md['spread_pct']:.5f}%",
            )

            print(
                "  Глубина слабой стороны:",
                f"{md['depth']:.2f}",
                "USDT",
            )

            print(
                "  Дисбаланс:",
                fmt(md["imbalance"]),
            )

            require(
                md["oi_base"] is not None
                and md["funding_rate"] is not None,
                "Не удалось проверить OI или funding",
            )

            print("  Статус данных: OK")

        except (BotError, KeyError, ValueError) as exc:
            failed = True

            message = (
                str(exc)
                if isinstance(exc, BotError)
                else type(exc).__name__
            )

            print(sym, "ОШИБКА:", message)

    if C.LIQ_SAMPLE_SECONDS > 0:
        print()
        print("Проверка WebSocket ликвидаций...")

        data = liquidation_sample([
            "BTCUSDT"
        ])

        if data:
            print("WebSocket:", data["BTCUSDT"])
        else:
            print(
                "WebSocket недоступен. "
                "Дополнительная выборка ликвидаций отсутствует."
            )

    return int(failed)


def doctor(forward=False):
    mode = "forward" if forward else "live"

    failed = False

    print("=" * 60)
    print(f"BYBIT SMC V{VERSION} — ДИАГНОСТИКА")
    print("=" * 60)

    print("Python:", sys.version.split()[0])
    print("Режим:", mode)
    print("DATA_DIR:", C.data)
    print("SYMBOLS:", ", ".join(C.symbols))

    print()
    print("TG_BOT_TOKEN:", "SET" if C.TG_BOT_TOKEN else "НЕТ")
    print("TG_CHAT_ID:", "SET" if C.TG_CHAT_ID else "НЕТ")
    print("TG_ADMIN_ID:", "SET" if C.TG_ADMIN_ID else "НЕТ")
    print("LLM_API_KEY:", "SET" if C.LLM_API_KEY else "НЕТ")

    print("LLM_MODEL:", C.LLM_MODEL)
    print("LLM_MODEL_STRONG:", C.LLM_MODEL_STRONG)

    print()
    print("REQUIRE_STRONG_CONFIRM:", C.REQUIRE_STRONG_CONFIRM)
    print("REQUIRE_MARKET_DATA:", C.REQUIRE_MARKET_DATA)
    print("FALLBACK_RULE:", C.FALLBACK_RULE)

    print("MIN_SCORE:", C.MIN_SCORE)
    print("MIN_RR:", C.MIN_RR)
    print("MIN_STOP_PCT:", C.MIN_STOP_PCT)
    print("MAX_STOP_PCT:", C.MAX_STOP_PCT)

    print()
    print("ACCOUNT_SIZE:", C.ACCOUNT_SIZE)
    print("RISK_PER_TRADE_PCT:", C.RISK_PER_TRADE_PCT)
    print("MAX_PORTFOLIO_RISK_PCT:", C.MAX_PORTFOLIO_RISK_PCT)
    print("MAX_OPEN_SIGNALS:", C.MAX_OPEN_SIGNALS)
    print("LEVERAGE:", C.LEVERAGE)

    print()
    print("MAX_DAILY_LOSS_R:", C.MAX_DAILY_LOSS_R)
    print("KILL_WEEK_NET_R:", C.KILL_WEEK_NET_R)
    print("KILL_CONSECUTIVE_STOPS:", C.KILL_CONSECUTIVE_STOPS)

    print()
    print("ENTRY_EXPIRY_HOURS:", C.ENTRY_EXPIRY_HOURS)
    print("TIME_STOP_HOURS:", C.TIME_STOP_HOURS)
    print("MAX_ENTRY_DRIFT_PCT:", C.MAX_ENTRY_DRIFT_PCT)

    print()
    print("QUIET_HOURS_UTC:", sorted(C.quiet))
    print("BLOCK_WEEKENDS:", C.BLOCK_WEEKENDS)
    print("NEWS_BLACKOUT_UTC:", C.NEWS_BLACKOUT_UTC)
    print("FUNDING_WINDOW_MIN:", C.FUNDING_WINDOW_MIN)

    print()
    print("FEE_PCT_PER_SIDE:", C.FEE_PCT_PER_SIDE)
    print("SLIPPAGE_PCT:", C.SLIPPAGE_PCT)

    if not forward:
        try:
            validate_live()
            print("\nНастройки рабочего режима: OK")

        except BotError as exc:
            failed = True
            print("\nОшибка настроек:", str(exc))

    try:
        state = load_state(mode)

        print()
        print(status_text(state))

        print()
        print(stats_text(state))

        print()
        print(blocks_text(state))

        if state["pending"]:
            failed = True

            pending = state["pending"]

            print()
            print("ВНИМАНИЕ: неопределённая доставка сигнала.")
            print("Символ:", pending["row"]["symbol"])
            print("Время попытки:", iso(pending["created"]))

            print(
                "Проверьте чат Telegram. "
                "Не отправляйте сигнал повторно автоматически."
            )

    except BotError as exc:
        failed = True
        print("Ошибка состояния:", str(exc))

    return int(failed)


def resolve_pending(value):
    with run_lock():
        state = load_state("live")

        pending = state.get("pending")

        require(
            pending is not None,
            "Нет неопределённых доставок",
        )

        if value == "not-sent":
            state["pending"] = None
            save_state(state)

            print(
                "Оператор подтвердил отсутствие доставки. "
                "Повторного сигнала в этой свече не будет."
            )

            return 0

        try:
            sent_ts = int(value)
        except ValueError:
            raise BotError(
                "Укажите время отправки Unix в секундах "
                "или not-sent"
            ) from None

        require(
            pending["created"] - 60 <= sent_ts <= now() + 60,
            "Неправдоподобное время отправки",
        )

        register_signal(
            state,
            pending["row"],
            sent_ts,
        )

        save_state(state)

        write_log(
            state,
            sent_ts,
            pending["row"]["symbol"],
            "SENT_RECOVERED",
            pending["row"],
        )

        print(
            "Доставка подтверждена оператором. "
            "Сигнал добавлен в сопровождение."
        )

        return 0


# ============================================================
# ТОЧКА ВХОДА
# ============================================================

def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
    )

    group = parser.add_mutually_exclusive_group()

    group.add_argument(
        "--demo",
        action="store_true",
        help="Автономные проверки без сети и ключей",
    )

    group.add_argument(
        "--doctor",
        action="store_true",
        help="Диагностика настроек и состояния",
    )

    group.add_argument(
        "--check-market",
        action="store_true",
        help="Проверить публичный API Bybit",
    )

    group.add_argument(
        "--run",
        action="store_true",
        help="Один рабочий цикл с DeepSeek и Telegram",
    )

    group.add_argument(
        "--backtest",
        action="store_true",
        help="Исторический тест программных правил",
    )

    group.add_argument(
        "--report",
        action="store_true",
        help="Показать статистику",
    )

    group.add_argument(
        "--resume-forward",
        action="store_true",
        help="Возобновить остановленный forward test",
    )

    group.add_argument(
        "--resolve-pending",
        metavar="UNIX_TIME_OR_NOT_SENT",
        help="Ручная проверка неопределённой доставки",
    )

    parser.add_argument(
        "--forward",
        action="store_true",
        help="Виртуальный режим без Telegram и DeepSeek",
    )

    parser.add_argument(
        "--start",
        help="Начало backtest: YYYY-MM-DD",
    )

    parser.add_argument(
        "--end",
        help="Конец backtest, не включая: YYYY-MM-DD",
    )

    parser.add_argument(
        "--out",
        help="CSV-файл результатов backtest",
    )

    parser.add_argument(
        "--no-cache",
        action="store_true",
        help="Игнорировать кэш истории backtest и скачать заново",
    )

    args = parser.parse_args()

    if args.forward and (
        args.run
        or args.backtest
        or args.demo
        or args.check_market
        or args.resolve_pending
    ):
        parser.error(
            "--forward несовместим с выбранным режимом"
        )

    no_mode = not any((
        args.demo,
        args.doctor,
        args.check_market,
        args.run,
        args.backtest,
        args.report,
        args.forward,
        args.resume_forward,
        args.resolve_pending,
    ))

    try:
        if os.name != "nt":
            os.umask(0o077)

        demo_mode = args.demo or no_mode

        configure(demo=demo_mode)

        if args.forward or args.resume_forward:
            C.data = C.root / "forward"

        if demo_mode:
            return demo()

        if args.doctor:
            return doctor(args.forward)

        if args.check_market:
            return check_market()

        if args.backtest:
            return run_backtest(args)

        if args.report:
            mode = (
                "forward"
                if args.forward else "live"
            )

            state = load_state(mode)

            print(report_text(state))
            return 0

        if args.resolve_pending:
            return resolve_pending(
                args.resolve_pending
            )

        if args.resume_forward:
            with run_lock():
                state = load_state("forward")

                message = resume_state(
                    state,
                    now(),
                )

                save_state(state)

                print(message)

                return int(state["paused"])

        if args.forward:
            return run_once(forward=True)

        if args.run:
            return run_once(forward=False)

        return demo()

    except KeyboardInterrupt:
        print("Остановка оператором.")
        return 130

    except BotError as exc:
        message = str(exc)

        for secret in (
            getattr(C, "TG_BOT_TOKEN", ""),
            getattr(C, "LLM_API_KEY", ""),
        ):
            if secret:
                message = message.replace(secret, "***")

        print("ОШИБКА:", message[:400])
        return 1

    except Blocked as exc:
        print("БЛОКИРОВКА:", str(exc))
        return 1

    except Exception as exc:
        # Не выводим URL запросов, поскольку они могут
        # содержать секреты Telegram.
        print(
            "НЕОЖИДАННАЯ ОШИБКА:",
            type(exc).__name__,
        )

        return 1


if __name__ == "__main__":
    raise SystemExit(main())
```

---

## Что изменилось (кратко)

1. **`import pickle`** — добавлен.
2. **Дефолт `end`** = `now() // DAY * DAY - DAY` (вчера 00:00 UTC).
3. **Дефолт `start`** = `end - 90 * DAY`.
4. **Кэш**: после загрузки сохраняется в `~/smc_data_bybit_v4/cache/bt_<start>_<end>/` (`archive.pkl` + `manifest.json`).
5. **Повторный запуск** с теми же датами — читает из кэша (строка `Кэш найден`).
6. **`--no-cache`** — принудительно перекачать.

---

## Как проверить

Открой терминал в папке с `main.py`:

```
python main.py --demo
```
Должно быть в конце: «Встроенная автономная проверка завершена».

Затем:
```
python main.py --backtest
```
Начнётся загрузка 90 дней до вчера — займёт время (может, 10–60 минут). В конце покажет отчёт.

Если что-то упадёт — пришли Traceback, поправлю.
