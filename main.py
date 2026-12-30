#!/usr/bin/env python3
"""
Bybit SMC Bot V4.1 (Improved)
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
import hashlib
import json
import logging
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
from typing import NamedTuple, Any
from urllib.parse import urlsplit

import requests

# ============================================================
# ЛОГИРОВАНИЕ
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("bybit_smc")

# ============================================================
# ОСНОВНЫЕ ПАРАМЕТРЫ
# ============================================================

VERSION = "4.1"
SCHEMA = 4

UTC = timezone.utc
HERE = Path(__file__).resolve().parent

MINUTE = 60
FIVE = 300          # 5 минут — для точки входа 3-свечных стратегий
Q = 900
H = 3600
DAY = 86400
WEEK = DAY * 7

BYBIT_URL = "https://api.bybit.com"
BYBIT_WS = "wss://stream.bybit.com/v5/public/linear"


# ============================================================
# ПАРАМЕТРЫ ТАЙМФРЕЙМОВ
# ============================================================
# Основные рабочие таймфреймы бота:
# - 5m   : точка входа для 3-свечных стратегий (Sweep3Candle / CycleSync)
# - 15m  : основной для входа и LTF-подтверждения
# - 1h   : промежуточный (контекст, VWAP, объём)
# - 4h   : старший для тренда и SMC
# - 1d   : дневной тренд
# Дополнительные: 6h, 12h, 1w, 1M — для CycleSync и старшего контекста

TF_ENTRY = "15m"       # Таймфрейм для поиска входа (общие стратегии)
TF_ENTRY_3C = "5m"     # Таймфрейм точки входа для 3-свечных стратегий
TF_CONTEXT = "1h"      # Промежуточный контекст
TF_TREND = "4h"        # Основной тренд
TF_HIGHER = "1d"       # Старший тренд

# ============================================================
# ПАРАМЕТРЫ SMC
# ============================================================
SMC_MIN_ZONE_ATR = 0.15          # Минимальная ширина зоны (чуть мягче)
SMC_MIN_SWEEP_ATR = 0.08         # Минимальный размер sweep
SMC_MIN_DISPLACEMENT_ATR = 0.65  # Минимальный размер импульса
SMC_MIN_OB_SCORE = 2             # Минимальное качество Order Block
SMC_MIN_FVG_SCORE = 1            # Минимальное качество FVG
SMC_MAX_FVG_FILLED = 70

def adaptive_smc_params(atr_pct):
    """Адаптивные параметры SMC в зависимости от волатильности.
    В высокой волатильности требования чуть выше.
    """
    mult = 1.0
    if atr_pct > 3.0:
        mult = 1.15
    elif atr_pct < 1.2:
        mult = 0.9
    return {
        "min_zone": SMC_MIN_ZONE_ATR * mult,
        "min_sweep": SMC_MIN_SWEEP_ATR * mult,
        "min_displacement": SMC_MIN_DISPLACEMENT_ATR * mult,
    }

# ============================================================
# ПРИМЕРЫ СЕТАПОВ
# ============================================================
# Пример 1: SMC Long
# - Sweep ниже локального минимума
# - Displacement вверх
# - BOS
# - Bullish Order Block или FVG
# - Цена возвращается в зону
# - 15m подтверждение
#
# Пример 2: Breakout
# - Консолидация
# - Пробой уровня с объёмом
# - Цена удерживается выше/ниже уровня
#
# Пример 3: TrendPullback
# - Старший тренд вверх (4h)
# - Откат к зоне
# - Разворотная свеча на 15m
#
# Пример 4: SessionBreakout
# - Азиатский диапазон
# - Пробой в европейскую/американскую сессию
# - Подтверждение объёмом


# ============================================================
# ПРИМЕРЫ ИСПОЛЬЗОВАНИЯ
# ============================================================
# Пример вызова анализа Volume Profile:
# profile = volume_profile(rows_1h)
# analysis = analyze_poc(profile, current_price, atr)
#
# Пример проверки режима:
# bonus = regime_strategy_match("trending_up", "TrendPullback")
#
# Пример адаптивного таймаута:
# hours = adaptive_time_stop("SMC", atr_pct=2.1)
#
# Пример статистики SMC после бэктеста:
# stats = smc_backtest_stats(state["closed"])
# print(stats["win_rate"], stats["avg_r"])

EXAMPLE_SETUPS = {
    "SMC_Long": {
        "description": "Sweep + Displacement + Bullish OB/FVG + Retest",
        "min_score": 75,
        "preferred_regime": ["trending_up", "strong_trend_up"],
    },
    "Breakout": {
        "description": "Consolidation breakout with volume",
        "min_score": 72,
        "preferred_regime": ["squeeze", "ranging"],
    },
    "TrendPullback": {
        "description": "Pullback to zone in higher timeframe trend",
        "min_score": 70,
        "preferred_regime": ["trending_up", "trending_down"],
    },
}



# ============================================================
# ПАРАМЕТРЫ R (RISK-REWARD)
# ============================================================
MIN_RR = 1.8                    # Минимальный R:R
TARGET_RR = 2.2                 # Целевой R:R
SMC_RR_BONUS = 0.2              # Бонус R:R для качественных SMC
HIGH_SCORE_RR_REDUCTION = 0.15  # Снижение требования при высоком score

TF = ("1M", "1w", "1d", "12h", "6h", "4h", "1h")

STRATEGIES = {
    "SMC",
    "TrendPullback",
    "Breakout",
    "CycleSync",
    "Sweep3Candle",
    "SessionBreakout",
    "Squeeze",
}

WEEKDAYS = {
    "MON": 0, "TUE": 1, "WED": 2, "THU": 3,
    "FRI": 4, "SAT": 5, "SUN": 6,
}

DEFAULTS = {
    "SYMBOLS": "BTCUSDT,ETHUSDT,SOLUSDT,XRPUSDT,BNBUSDT,DOGEUSDT,ADAUSDT,AVAXUSDT,LINKUSDT,DOTUSDT,LTCUSDT,BCHUSDT,NEARUSDT,ATOMUSDT,APTUSDT,MNTUSDT,RIVERUSDT,ZROUSDT,ARBUSDT,WLFIUSDT,ZECUSDT,XAUUSDT,XAGUSDT,HYPEUSDT,MOVEUSDT,CRVUSDT,SHIBA1000USDT,APEUSDT,ONDOUSDT,STRKUSDT,DASHUSDT,AAVEUSDT,GALAUSDT,1000PEPEUSDT,JELLYJELLYUSDT",
    "DATA_DIR": str(Path.home() / "smc_data_bybit_v4"),
    "CONFIG_FILE": "",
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
    "MIN_STOP_PCT": 0.8,
    "MAX_STOP_PCT": 4.0,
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
    "STOP_JITTER_ATR": 0.25,
    "RS_BLOCK_THRESHOLD": 0.5,
    "BTC_CASCADE_PCT": 2.0,
    "MIN_24H_QUOTE_VOLUME": 10000000.0,
    "MAX_SPREAD_PCT": 0.2,
    "MIN_DEPTH_MULT": 5.0,
    "MAX_ORDERBOOK_AGE_S": 20,
    "CYCLE_MIN_SWEEP_ATR": 0.20,
    "CYCLE_MIN_SWEEP_VOL": 0.8,
    "CYCLE_FAKE_BOS_PENALTY": 5,
    "CYCLE_MIN_BODY": 0.6,
    "CYCLE_MAX_TAIL": 0.2,
    "FUNDING_WINDOW_MIN": 15,
    "FUNDING_HOURS_UTC": "",
    "BLOCK_WEEKENDS": False,
    "QUIET_HOURS_UTC": "22,23,0,1,2,3",
    "NEWS_BLACKOUT_UTC": "",
    "NEWS_BEFORE_MIN": 90,
    "NEWS_AFTER_MIN": 30,
    "HEARTBEAT_HOUR_UTC": 20,
    "NEAR_ALERT_MIN_GAP": 120,
    "NEAR_ALERT_MARGIN": 5,
    "LIQ_SAMPLE_SECONDS": 8,
    "BACKUP_DAYS": 7,
    "BYBIT_RATE_LIMIT": 8,          # запросов в секунду (консервативно)
    "CIRCUIT_BREAKER_THRESHOLD": 5,
    "CIRCUIT_BREAKER_COOLDOWN_S": 300,
}

C = SimpleNamespace(**DEFAULTS)

HTTP = requests.Session()
HTTP.headers.update({"User-Agent": "Bybit-SMC-Bot/4.1"})

# Простой rate limiter
class RateLimiter:
    def __init__(self, rate: float):
        self.rate = rate
        self.tokens = rate
        self.last = time.monotonic()

    def wait(self):
        now = time.monotonic()
        elapsed = now - self.last
        self.tokens = min(self.rate, self.tokens + elapsed * self.rate)
        self.last = now
        if self.tokens < 1:
            sleep_time = (1 - self.tokens) / self.rate
            time.sleep(sleep_time)
            self.tokens = 0
        else:
            self.tokens -= 1

RATE_LIMITER = RateLimiter(C.BYBIT_RATE_LIMIT)

# Circuit breaker
class CircuitBreaker:
    def __init__(self, threshold: int, cooldown: int):
        self.threshold = threshold
        self.cooldown = cooldown
        self.failures = 0
        self.open_until = 0

    def record_failure(self):
        self.failures += 1
        if self.failures >= self.threshold:
            self.open_until = time.time() + self.cooldown
            logger.warning("Circuit breaker opened for %s seconds", self.cooldown)

    def record_success(self):
        self.failures = 0

    def is_open(self) -> bool:
        if time.time() < self.open_until:
            return True
        if self.failures >= self.threshold:
            self.failures = 0
        return False

CIRCUIT = CircuitBreaker(C.CIRCUIT_BREAKER_THRESHOLD, C.CIRCUIT_BREAKER_COOLDOWN_S)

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

# ============================================================
# ПАТТЕРН RESULT
# ============================================================

class Result:
    """Простой Result (Ok / Err) без исключений."""
    def __init__(self, value=None, error=None):
        self.value = value
        self.error = error

    @classmethod
    def ok(cls, value):
        return cls(value=value)

    @classmethod
    def err(cls, error):
        return cls(error=error)

    def is_ok(self):
        return self.error is None

    def is_err(self):
        return self.error is not None

    def unwrap(self):
        if self.is_err():
            raise BotError(self.error)
        return self.value

    def unwrap_or(self, default):
        return self.value if self.is_ok() else default


def require(condition, message):
    if not condition:
        raise BotError(message)

def gate(condition, status):
    if not condition:
        raise Blocked(status)


# ============================================================
# DRY HELPERS
# ============================================================

def validate_range(value, min_v, max_v, name):
    require(min_v <= value <= max_v, f"Некорректный {name}")

def validate_positive(*names):
    for name in names:
        require(getattr(C, name) > 0, f"{name} должен быть больше нуля")

def validate_nonnegative(*names):
    for name in names:
        require(getattr(C, name) >= 0, f"{name} не может быть отрицательным")

def safe_avg(values):
    vals = list(values)
    return sum(vals) / len(vals) if vals else 0.0

def bar_ok(o, h, l, c, v, turnover):
    return l > 0 and v >= 0 and turnover >= 0 and l <= min(o, c) and h >= max(o, c)

# ============================================================
# УТИЛИТЫ
# ============================================================


# ============================================================
# KISS HELPERS (упрощение сложных проверок)
# ============================================================

def is_bullish_bar(bar):
    return bar.c > bar.o

def is_bearish_bar(bar):
    return bar.c < bar.o

def crossed_level(bar, level, direction):
    if direction == 1:
        return bar.h >= level
    return bar.l <= level

def simple_gate(condition, status):
    gate(condition, status)

# ============================================================
# ДОПОЛНИТЕЛЬНЫЕ DRY ХЕЛПЕРЫ
# ============================================================

def require_positive(value, msg):
    require(value is not None and value > 0, msg)

def gate_if(condition, status):
    if not condition:
        raise Blocked(status)

def update_mfe_mae(position, favorable_move, adverse_move, entry):
    position["mfe_pct"] = max(position["mfe_pct"], favorable_move / entry * 100)
    position["mae_pct"] = max(position["mae_pct"], adverse_move / entry * 100)

def make_zone_result(sweep_edge, kind, low, high, pool_level, break_level,
                     sweep_bar, impulse, break_index, confirmed, last_touch, d, rows, j):
    return {
        "anchor": sweep_edge, "zone": kind,
        "zone_low": low, "zone_high": high,
        "sweep_level": pool_level, "bos_level": break_level,
        "sweep_time": iso(sweep_bar.t),
        "impulse_time": iso(rows[impulse].t),
        "bos_time": iso(rows[break_index].t),
        "zone_time": iso(confirmed),
        "retest_time": iso(last_touch.t),
        "structure": ("BOS" if bias(rows[:j]) == d else "CHoCH"),
    }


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


def optional_number_result(value) -> Result:
    """Версия optional_number с паттерном Result."""
    if value is None or value == "":
        return Result.ok(None)
    try:
        return Result.ok(number(value))
    except BotError as e:
        return Result.err(str(e))


# ============================================================
# RESULT-ВЕРСИИ ФУНКЦИЙ
# ============================================================

def candles_result(sym, step, start, end) -> Result:
    """Полная версия candles на паттерне Result."""
    start = int(start)
    end = int(end)
    if start % step != 0 or end % step != 0:
        return Result.err("Границы свечей не выровнены")
    interval = "D" if step == DAY else str(step // MINUTE)
    out = {}
    right = end
    while right > start:
        left = max(start, right - 1000 * step)
        try:
            raw = public(
                "kline", category="linear", symbol=sym, interval=interval,
                start=left * 1000, end=right * 1000 - 1, limit=1000,
            ).get("list") or []
        except BotError as e:
            return Result.err(str(e))
        if not raw:
            break
        for item in raw:
            try:
                stamp_ms = int(item[0])
                if stamp_ms % (step * 1000) != 0:
                    return Result.err(f"{sym}: неверное время свечи")
                opening = stamp_ms // 1000
                if not left <= opening < right:
                    continue
                o, h, l, c, v, turnover = (number(x) for x in item[1:7])
                if not (l > 0 and v >= 0 and turnover >= 0 and l <= min(o, c) and h >= max(o, c)):
                    return Result.err(f"{sym}: повреждённая OHLCV-свеча")
                closing = opening + step
                if closing <= end:
                    out[closing] = Bar(closing, o, h, l, c, v, turnover)
            except (ValueError, TypeError, IndexError):
                return Result.err(f"{sym}: ошибка разбора свечи")
        right = left
    result = [out[k] for k in sorted(out)]
    for a, b in zip(result, result[1:]):
        if b.t - a.t != step:
            return Result.err(f"{sym}: пропуск свечей {step} секунд после {iso(a.t)}")
    return Result.ok(result)

def market_data_result(sym, frames, ts, archive=None) -> Result:
    """Полная версия market_data на паттерне Result."""
    try:
        meta = instrument(sym)
    except BotError as e:
        return Result.err(str(e))
    historical = archive is not None
    if historical:
        data = archive[sym]
        history = data["funding"]
        end = index_at(history, ts)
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
        interval = (paid[-1][0] - paid[-2][0] if len(paid) >= 2 else None)
        next_funding = (previous_funding + interval if previous_funding is not None and interval else None)
        quote = {
            "bid": price, "ask": price, "mid": price,
            "spread_pct": None, "depth": None, "imbalance": None,
            "turnover24h": sum(x.turnover for x in frames["15m"][-96:]),
        }
    else:
        try:
            tick = ticker(sym)
        except BotError as e:
            return Result.err(str(e))
        ts = now()
        try:
            oi_rows = oi_history(sym, ts - 2 * H, ts)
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
            paid = funding_history(sym, ts - 25 * DAY, ts)[-50:]
        except BotError:
            paid = []
        rates = [x[1] for x in paid]
        previous_funding = paid[-1][0] if paid else None
        next_funding = int(tick.get("nextFundingTime") or 0) // 1000
        interval = meta["funding_interval"]
        if tick.get("fundingIntervalHour"):
            try:
                interval = int(number(tick["fundingIntervalHour"]) * H)
            except BotError:
                pass
        try:
            quote = orderbook(sym)
        except BotError as e:
            return Result.err(str(e))
        quote["turnover24h"] = optional_number(tick.get("turnover24h"))
        quote["last_price"] = optional_number(tick.get("lastPrice"))

    oi30 = oi_change(oi_rows, oi, oi_ts, 1800)
    oi60 = oi_change(oi_rows, oi, oi_ts, 3600)
    pctl = percentile(rates, rate)
    extreme = bool(
        rate is not None and (
            abs(rate) >= 0.0005 or (pctl is not None and (pctl >= 95 or pctl <= 5))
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
    return Result.ok(quote)

def ask_model_result(payload, strong=False) -> Result:
    """Полная версия ask_model на паттерне Result (без исключений)."""
    model = C.LLM_MODEL_STRONG if strong else C.LLM_MODEL
    timeout = C.STRONG_TIMEOUT_S if strong else C.LLM_TIMEOUT_S
    max_tokens = C.STRONG_MAX_TOKENS if strong else C.LLM_MAX_TOKENS
    prompt = f"""
Ты независимый аналитик рынка криптовалютных USDT perpetual.
Твоя задача — проверить подготовленный Python торговый сценарий. Это модельный анализ без выставления реальных ордеров.
Проверь структуру, ликвидность, тренд, импульс, объём, волатильность, корреляцию с BTC, относительную силу, funding, OI, положение цены и достижимость целей.
Код направления: 1 — bullish, -1 — bearish, 0 — neutral.
Стратегии: SMC — последовательный sweep, displacement, BOS/CHoCH, подтверждённая FVG или OB, возврат и подтверждение 15m.
TrendPullback — направленный тренд, откат к EMA20/50, реакция и продолжение движения.
Breakout — пробой уровня, удержание, ограниченный ретест, продолжение движения.
CycleSync — трёхсвечная модель 4h/6h, подтверждение старшего ТФ, контроль глубины sweep, объёма C2, тела и теней C3.
Не изменяй предложенные цены, направление и стратегию. Если сценарий недостаточно качественный, выбери wait. Не предлагай противоположную сделку.
BUY: TP1 выше входа минимум на {C.MIN_RR} расстояния стопа.
SELL: TP1 ниже входа минимум на {C.MIN_RR} расстояния стопа.
Недоступные данные не считай подтверждением. Выборка ликвидаций — короткое наблюдение, а не статистика за сутки. Не вычитай числовые штрафы Python повторно.
Score — целое число от 0 до 100. Это оценка качества условий, а не вероятность прибыли.
Верни только JSON:
{{"action":"buy","strategy":"SMC","score":80,"reason":"Краткая причина на русском"}}
Или:
{{"action":"wait","strategy":"wait","score":50,"reason":"Причина отказа"}}
""".strip()
    body = {
        "model": model,
        "max_tokens": max_tokens,
        "messages": [
            {"role": "system", "content": prompt},
            {"role": "user", "content": json.dumps(payload, ensure_ascii=False, allow_nan=False)},
        ],
    }
    if "reasoner" not in model.lower():
        body["temperature"] = 0.1
        body["response_format"] = {"type": "json_object"}

    # HTTP call (still may raise, wrap it)
    try:
        data = http_json(
            "POST", C.LLM_URL, body=body,
            headers={"Authorization": "Bearer " + C.LLM_API_KEY},
            timeout=timeout, attempts=C.LLM_RETRY_ATTEMPTS,
        )
    except BotError as e:
        return Result.err(str(e))

    try:
        choice = data["choices"][0]
        if choice.get("finish_reason") not in (None, "stop"):
            return Result.err("Незавершённый ответ модели")
        content = choice["message"]["content"]
        if not isinstance(content, str):
            return Result.err("Нет текста ответа модели")
        content = content.strip()
        if content.startswith("```"):
            content = re.sub(r"^```(?:json)?\s*|\s*```$", "", content, flags=re.IGNORECASE)
        result = json.loads(content)
    except (KeyError, IndexError, TypeError, ValueError):
        return Result.err("Некорректный JSON модели")

    if not (
        isinstance(result, dict)
        and type(result.get("score")) is int
        and 0 <= result["score"] <= 100
        and result.get("action") in ("buy", "sell", "wait")
    ):
        return Result.err("Некорректные поля ответа модели")

    return Result.ok(result)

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
    return [x.strip() for x in str(value).split(",") if x.strip()]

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
                anchor = (4 * DAY + wd * DAY + hour * H + minute * 60)
                result.append((WEEK, anchor))
            elif re.fullmatch(r"\d{1,2}:\d{2}", token):
                hour, minute = map(int, token.split(":"))
                if not 0 <= hour < 24 or not 0 <= minute < 60:
                    raise ValueError
                result.append((DAY, hour * H + minute * 60))
            else:
                event = datetime.fromisoformat(token.replace("Z", "+00:00"))
                if event.tzinfo is None:
                    event = event.replace(tzinfo=UTC)
                result.append((0, int(event.timestamp())))
        except (ValueError, KeyError):
            raise BotError("Некорректное значение NEWS_BLACKOUT_UTC") from None
    return result

def load_config_file(path: str) -> dict:
    if not path:
        return {}
    p = Path(path).expanduser()
    if not p.exists():
        logger.warning("Config file not found: %s", path)
        return {}
    try:
        with p.open(encoding="utf-8") as f:
            return json.load(f)
    except Exception as exc:
        raise BotError(f"Ошибка чтения config файла: {exc}") from None

def configure(demo=False):
    global C
    config = {}
    file_cfg = {} if demo else load_config_file(os.getenv("CONFIG_FILE", ""))

    for key, default in DEFAULTS.items():
        raw = None if demo else os.getenv(key)
        if raw is None and key in file_cfg:
            raw = file_cfg[key]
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
                config[key] = str(raw).strip()
        except (ValueError, TypeError, BotError):
            raise BotError(f"Ошибка настройки {key}") from None

    C = SimpleNamespace(**config)

    if not demo and os.getenv("COOLDOWN_AFTER_STOP_MIN") is None and "COOLDOWN_AFTER_STOP_MIN" not in file_cfg:
        C.COOLDOWN_AFTER_STOP_MIN = C.COOLDOWN_MIN * 2

    C.symbols = list(dict.fromkeys(canonical(s) for s in split_values(C.SYMBOLS)))
    require(C.symbols, "Пустой список SYMBOLS")

    try:
        C.quiet = {int(x) for x in split_values(C.QUIET_HOURS_UTC)}
        C.funding_hours = {int(x) for x in split_values(C.FUNDING_HOURS_UTC)}
    except ValueError:
        raise BotError("Некорректные часы UTC") from None

    C.news = parse_news(C.NEWS_BLACKOUT_UTC)
    C.root = Path(C.DATA_DIR).expanduser().resolve()
    C.data = C.root

    # Обновляем rate limiter
    global RATE_LIMITER
    RATE_LIMITER = RateLimiter(getattr(C, "BYBIT_RATE_LIMIT", 8))

    require(
        C.quiet <= set(range(24)) and C.funding_hours <= set(range(24)),
        "Часы UTC должны находиться в диапазоне 0–23",
    )
    require(0 <= C.MIN_SCORE <= 100 and 0 <= C.RULE_SKIP_BELOW <= 100, "Некорректный Score")
    require(0 < C.MIN_RR and 0 < C.MIN_STOP_PCT < C.MAX_STOP_PCT < 100, "Некорректный R:R или расстояние стопа")
    require(
        C.ACCOUNT_SIZE > 0 and 0 < C.RISK_PER_TRADE_PCT <= 100
        and 0 < C.MAX_PORTFOLIO_RISK_PCT <= 100 and C.LEVERAGE >= 1,
        "Некорректные настройки капитала",
    )
    require(C.MAX_DAILY_LOSS_R < 0 and C.KILL_WEEK_NET_R < 0 and C.KILL_CONSECUTIVE_STOPS > 0, "Некорректный Kill-switch")
    require(0 <= C.MAX_CANDIDATE_CORR <= 1 and 0 <= C.CYCLE_MIN_BODY <= 1 and 0 <= C.CYCLE_MAX_TAIL <= 1, "Некорректные коэффициенты")

    validate_positive(
        "ENTRY_EXPIRY_HOURS", "TIME_STOP_HOURS", "LLM_TIMEOUT_S", "STRONG_TIMEOUT_S",
        "LLM_MAX_TOKENS", "STRONG_MAX_TOKENS", "LLM_RETRY_ATTEMPTS",
        "MAX_ORDERBOOK_AGE_S", "BACKUP_DAYS",
    )
    validate_nonnegative(
        "MAX_SIGNALS_PER_RUN", "MAX_SIGNALS_PER_DAY", "MAX_OPEN_SIGNALS",
        "COOLDOWN_MIN", "COOLDOWN_AFTER_STOP_MIN", "MAX_ENTRY_DRIFT_PCT",
        "FEE_PCT_PER_SIDE", "SLIPPAGE_PCT", "STOP_JITTER_ATR",
        "RS_BLOCK_THRESHOLD", "BTC_CASCADE_PCT", "MIN_24H_QUOTE_VOLUME",
        "MAX_SPREAD_PCT", "MIN_DEPTH_MULT", "CYCLE_MIN_SWEEP_ATR",
        "CYCLE_MIN_SWEEP_VOL", "CYCLE_FAKE_BOS_PENALTY", "FUNDING_WINDOW_MIN",
        "NEWS_BEFORE_MIN", "NEWS_AFTER_MIN", "NEAR_ALERT_MIN_GAP",
        "NEAR_ALERT_MARGIN", "LLM_MAX_PER_RUN", "STRONG_MAX_PER_RUN",
        "LIQ_SAMPLE_SECONDS",
    )

    require(0 <= C.HEARTBEAT_HOUR_UTC < 24, "Некорректный HEARTBEAT_HOUR_UTC")
    require(C.LIQ_SAMPLE_SECONDS <= 60, "LIQ_SAMPLE_SECONDS должен быть не больше 60")

def validate_live():
    require(
        C.TG_BOT_TOKEN and C.TG_CHAT_ID and C.LLM_API_KEY and C.LLM_MODEL,
        "Для --run нужны TG_BOT_TOKEN, TG_CHAT_ID, LLM_API_KEY и LLM_MODEL",
    )
    require(re.fullmatch(r"-?\d+", C.TG_CHAT_ID), "Некорректный TG_CHAT_ID")
    if C.TG_ADMIN_ID:
        require(C.TG_ADMIN_ID.isdigit(), "Некорректный TG_ADMIN_ID")
    if C.TG_CHAT_ID.startswith("-"):
        require(C.TG_ADMIN_ID.isdigit(), "Для Telegram-группы необходим TG_ADMIN_ID")

    url = urlsplit(C.LLM_URL)
    require(
        url.scheme == "https" and url.hostname and not url.username
        and not url.password and not url.query and not url.fragment,
        "Проверьте безопасный HTTPS-адрес LLM_URL",
    )
    if C.REQUIRE_STRONG_CONFIRM:
        require(
            C.LLM_MODEL_STRONG and C.LLM_MODEL_STRONG != C.LLM_MODEL
            and C.STRONG_MAX_PER_RUN > 0,
            "Для строгой проверки нужны две разные модели и STRONG_MAX_PER_RUN > 0",
        )

def in_news_blackout(ts):
    before = C.NEWS_BEFORE_MIN * 60
    after = C.NEWS_AFTER_MIN * 60
    for period, event in C.news:
        if period:
            if ((ts - event) % period <= after or (event - ts) % period <= before):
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
# HTTP / BYBIT V5 (с rate limit и circuit breaker)
# ============================================================

def http_json(
    method, url, *, params=None, body=None, headers=None,
    timeout=20, attempts=3, bybit=False,
):
    if CIRCUIT.is_open():
        raise TemporaryError("Circuit breaker is open")

    for attempt in range(attempts):
        delay = 2 ** attempt
        error = "Сетевая ошибка"
        try:
            if bybit:
                RATE_LIMITER.wait()
            response = HTTP.request(
                method, url, params=params, json=body,
                headers=headers, timeout=timeout, allow_redirects=False,
            )
        except (requests.Timeout, requests.ConnectionError) as exc:
            error = type(exc).__name__
            CIRCUIT.record_failure()
        except requests.RequestException:
            CIRCUIT.record_failure()
            raise BotError("HTTP-запрос отклонён") from None
        else:
            status = response.status_code
            if status in (408, 429, 500, 502, 503, 504):
                error = f"HTTP {status}"
                CIRCUIT.record_failure()
                retry_after = response.headers.get("Retry-After", "")
                if retry_after.isdigit():
                    delay = min(int(retry_after), 30)
            elif not 200 <= status < 300:
                CIRCUIT.record_failure()
                raise BotError(f"HTTP {status}")
            else:
                try:
                    data = response.json()
                except ValueError:
                    CIRCUIT.record_failure()
                    raise BotError("API вернул некорректный JSON") from None
                require(isinstance(data, dict), "Неожиданный формат ответа API")
                if not bybit:
                    CIRCUIT.record_success()
                    return data
                code = data.get("retCode")
                if code == 0:
                    CIRCUIT.record_success()
                    return data
                if code not in (10000, 10006, 10016):
                    CIRCUIT.record_failure()
                    raise BotError(f"Bybit retCode={code}")
                error = f"Bybit retCode={code}"
                CIRCUIT.record_failure()

        if attempt + 1 == attempts:
            raise TemporaryError(error)
        time.sleep(delay)

    raise TemporaryError("Истекло количество попыток")

def public(endpoint, **params):
    data = http_json(
        "GET", BYBIT_URL + "/v5/market/" + endpoint,
        params=params, bybit=True, timeout=15,
    )
    result = data.get("result")
    require(isinstance(result, dict), "Нет результата Bybit")
    return result

def check_server_clock():
    data = public("time")
    server_time = int(data["timeSecond"])
    require(abs(server_time - now()) <= 20, "Системное время отличается от Bybit более чем на 20 секунд")

@lru_cache(maxsize=256)
def instrument(sym):
    data = public("instruments-info", category="linear", symbol=sym)
    rows = data.get("list") or []
    require(rows, f"Контракт {sym} отсутствует в ответе Bybit")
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
        "min_notional": number(lot.get("minNotionalValue") or 0),
        "max_leverage": number(row["leverageFilter"]["maxLeverage"]),
        "funding_interval": int(row.get("fundingInterval") or 0) * MINUTE,
    }
    require(min(info["tick"], info["step"], info["min_qty"], info["max_qty"]) > 0, f"{sym}: некорректные ограничения инструмента")
    return info

def ticker(sym):
    rows = public("tickers", category="linear", symbol=sym).get("list") or []
    require(rows and rows[0].get("symbol") == sym, f"{sym}: тикер недоступен")
    return rows[0]

class Bar(NamedTuple):
    t: int
    o: float
    h: float
    l: float
    c: float
    v: float
    turnover: float

def candles(sym, step, start, end):
    start = int(start)
    end = int(end)
    require(start % step == 0 and end % step == 0, "Границы свечей не выровнены")
    interval = "D" if step == DAY else str(step // MINUTE)
    out = {}
    right = end
    while right > start:
        left = max(start, right - 1000 * step)
        raw = public(
            "kline", category="linear", symbol=sym, interval=interval,
            start=left * 1000, end=right * 1000 - 1, limit=1000,
        ).get("list") or []
        if not raw:
            break
        for item in raw:
            stamp_ms = int(item[0])
            require(stamp_ms % (step * 1000) == 0, f"{sym}: неверное время свечи")
            opening = stamp_ms // 1000
            if not left <= opening < right:
                continue
            o, h, l, c, v, turnover = (number(x) for x in item[1:7])
            require(
                l > 0 and v >= 0 and turnover >= 0
                and l <= min(o, c) and h >= max(o, c),
                f"{sym}: повреждённая OHLCV-свеча",
            )
            closing = opening + step
            if closing <= end:
                out[closing] = Bar(closing, o, h, l, c, v, turnover)
        right = left
    result = [out[k] for k in sorted(out)]
    for a, b in zip(result, result[1:]):
        require(b.t - a.t == step, f"{sym}: пропуск свечей {step} секунд после {iso(a.t)}")
    return result

def aggregate(rows, base_step, target):
    def group_key(bar):
        opening = bar.t - base_step
        if target == "1M":
            dt = utc(opening)
            begin = opening - (dt.day - 1) * DAY
            count = calendar.monthrange(dt.year, dt.month)[1]
            return begin, count
        if target == "1w":
            begin = opening - utc(opening).weekday() * DAY
            return begin, 7
        begin = opening // target * target
        return begin, target // base_step

    result = []
    for (begin, count), items in groupby(rows, key=group_key):
        group = list(items)
        if (
            len(group) != count
            or group[0].t != begin + base_step
            or group[-1].t != begin + count * base_step
        ):
            continue
        result.append(Bar(
            group[-1].t, group[0].o,
            max(x.h for x in group), min(x.l for x in group),
            group[-1].c, sum(x.v for x in group), sum(x.turnover for x in group),
        ))
    return result

def prepare_frames(a5, a, h, f, days):
    return {
        "5m": a5, "15m": a, "1h": h, "4h": f,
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
        return candles(sym, step, max(0, left), right)
    return prepare_frames(
        get(FIVE, 300),   # 5m
        get(Q, 180),      # 15m
        get(H, 760),      # 1h
        get(4 * H, 180),  # 4h
        get(DAY, 1900),   # 1d
    )

def index_at(rows, ts):
    return bisect_right(rows, ts, key=lambda x: x[0])

def frames_at(history, ts):
    limits = {
        "5m": 200, "15m": 180, "1h": 200, "4h": 150, "6h": 80,
        "12h": 60, "1d": 120, "1w": 100, "1M": 60,
    }
    result = {}
    for tf, limit in limits.items():
        rows = history[tf]
        end = index_at(rows, ts)
        result[tf] = rows[max(0, end - limit):end]
    minimums = {"5m": (FIVE, 60), "15m": (Q, 100), "1h": (H, 80), "4h": (4 * H, 24), "1d": (DAY, 20)}
    for tf, (step, minimum) in minimums.items():
        rows = result[tf]
        require(
            len(rows) >= minimum and rows[-1].t == ts // step * step,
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
            "funding/history", category="linear", symbol=sym,
            endTime=right * 1000, limit=200,
        ).get("list") or []
        if not rows:
            break
        timestamps = []
        for item in rows:
            stamp = int(item["fundingRateTimestamp"]) // 1000
            rate = number(item["fundingRate"])
            timestamps.append(stamp)
            if start <= stamp <= end:
                require(stamp % MINUTE == 0, f"{sym}: нестандартное время funding")
                result[stamp] = rate
        oldest = min(timestamps)
        require(oldest <= right, f"{sym}: ошибка пагинации funding")
        if oldest <= start or len(rows) < 200:
            break
        right = oldest - 1
    return sorted(result.items())

def oi_history(sym, start, end):
    step = 300
    result = {}
    right = end // step * step
    while right >= start:
        left = max(start, right - 199 * step)
        rows = public(
            "open-interest", category="linear", symbol=sym,
            intervalTime="5min", startTime=left * 1000,
            endTime=right * 1000, limit=200,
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
    rows = public(
        "mark-price-kline", category="linear", symbol=sym,
        interval="1", start=(funding_ts - MINUTE) * 1000,
        end=funding_ts * 1000 - 1, limit=1,
    ).get("list") or []
    require(
        rows and int(rows[0][0]) // 1000 == funding_ts - MINUTE,
        f"{sym}: нет mark-price для расчёта funding",
    )
    price = number(rows[0][4])
    require(price > 0, "Некорректная mark-price")
    return price





def imbalance_velocity(current_imb, previous_imb):
    """Скорость изменения дисбаланса стакана."""
    if previous_imb is None:
        return 0.0
    return round(current_imb - previous_imb, 4)

def order_flow_analysis(md, d):
    """Анализ Order Flow для направления сделки.
    Смотрит дисбаланс стакана и давление.
    """
    imbalance = md.get("imbalance") or 0
    near_imb = md.get("near_imbalance") or 0
    pressure = "buy" if near_imb > 0.1 else "sell" if near_imb < -0.1 else "neutral"
    aligned = (d == 1 and pressure == "buy") or (d == -1 and pressure == "sell")
    strength = abs(near_imb)
    return {
        "pressure": pressure,
        "aligned": aligned,
        "strength": round(strength, 3),
        "imbalance": round(imbalance, 3),
        "near_imbalance": round(near_imb, 3),
    }

def market_microstructure(md):
    """Анализ микроструктуры рынка.
    Объединяет спред, дисбаланс и глубину в одну оценку.
    """
    spread = md.get("spread_pct") or 0.2
    imbalance = md.get("imbalance") or 0
    near_imb = md.get("near_imbalance") or 0
    depth = md.get("depth") or 0
    score = 50
    # Узкий спред = лучше
    if spread < 0.08:
        score += 15
    elif spread > 0.3:
        score -= 10
    # Сильный дисбаланс в ближайших уровнях
    if abs(near_imb) > 0.3:
        score += 10
    # Достаточная глубина
    if depth > 50000:
        score += 10
    elif depth < 10000:
        score -= 8
    pressure = "buy" if near_imb > 0.15 else "sell" if near_imb < -0.15 else "neutral"
    return {
        "micro_score": max(0, min(100, score)),
        "pressure": pressure,
        "spread": round(spread, 4),
        "near_imbalance": round(near_imb, 3),
    }



def weighted_imbalance(bids, asks, decay=0.85):
    """Взвешенный дисбаланс: ближние уровни важнее дальних.
    decay < 1 означает, что дальние уровни имеют меньший вес.
    """
    def weighted_side(levels):
        total = 0.0
        weight = 1.0
        for lvl in levels[:15]:
            qty = number(lvl[1])
            total += qty * weight
            weight *= decay
        return total
    bid_w = weighted_side(bids)
    ask_w = weighted_side(asks)
    if bid_w + ask_w == 0:
        return 0.0
    return round((bid_w - ask_w) / (bid_w + ask_w), 4)

def orderbook_concentration(bids, asks, top_n=3):
    """Концентрация объёма на верхних уровнях стакана.
    Высокая концентрация = сильный уровень.
    """
    def top_share(levels):
        if not levels:
            return 0.0
        total = sum(number(x[1]) for x in levels[:10]) or 1
        top = sum(number(x[1]) for x in levels[:top_n])
        return top / total
    return {
        "bid_concentration": round(top_share(bids), 3),
        "ask_concentration": round(top_share(asks), 3),
    }

def orderbook_depth_analysis(bids, asks, mid, levels=10):
    """Детальный анализ глубины стакана.
    Смотрит ближайшие уровни и концентрацию объёма.
    """
    def side_depth(levels_list, n):
        total = 0.0
        for i, lvl in enumerate(levels_list[:n]):
            price = number(lvl[0])
            qty = number(lvl[1])
            total += price * qty
        return total
    bid_near = side_depth(bids, 5)
    ask_near = side_depth(asks, 5)
    bid_far = side_depth(bids, levels)
    ask_far = side_depth(asks, levels)
    near_imbalance = (bid_near - ask_near) / (bid_near + ask_near) if (bid_near + ask_near) > 0 else 0
    return {
        "bid_near": round(bid_near, 2),
        "ask_near": round(ask_near, 2),
        "near_imbalance": round(near_imbalance, 3),
        "total_depth": round(bid_far + ask_far, 2),
    }

def orderbook(sym):
    """Получение стакана. Использует Guard Clauses."""
    data = public("orderbook", category="linear", symbol=sym, limit=50)
    bids = data.get("b") or []
    asks = data.get("a") or []
    require(bids and asks, f"{sym}: пустой стакан")
    stamp = int(data.get("ts") or 0) // 1000
    require(abs(now() - stamp) <= C.MAX_ORDERBOOK_AGE_S, f"{sym}: устаревший стакан")
    bid = number(bids[0][0])
    ask = number(asks[0][0])
    require(0 < bid < ask, f"{sym}: некорректный спред")
    mid = (bid + ask) / 2

    def depth(levels):
        total = 0.0
        for item in levels:
            price = number(item[0])
            qty = number(item[1])
            if price > 0 and qty > 0 and abs(price / mid - 1) <= 0.01:
                total += price * qty
        return total

    bd = depth(bids)
    ad = depth(asks)
    depth_info = orderbook_depth_analysis(bids, asks, mid)
    conc = orderbook_concentration(bids, asks)
    weighted_imb = weighted_imbalance(bids, asks)
    require(bd > 0 and ad > 0, f"{sym}: недостаточно данных стакана")
    return {
        "bid": bid, "ask": ask, "mid": mid,
        "spread_pct": (ask - bid) / mid * 100,
        "bid_depth": bd, "ask_depth": ad,
        "depth": min(bd, ad),
        "imbalance": round((bd - ad) / (bd + ad), 4) if (bd + ad) > 0 else 0.0,
        "near_imbalance": depth_info.get("near_imbalance"),
        "total_depth": depth_info.get("total_depth"),
        "bid_concentration": conc.get("bid_concentration"),
        "ask_concentration": conc.get("ask_concentration"),
        "weighted_imbalance": weighted_imb,
        "book_ts": stamp,
    }

# ============================================================
# ЛИКВИДАЦИИ (опционально)
# ============================================================

def liquidation_sample(symbols):
    if not symbols or C.LIQ_SAMPLE_SECONDS <= 0:
        return {}
    try:
        import websocket
    except ImportError:
        logger.info("Ликвидации: установите websocket-client")
        return {}
    sock = None
    try:
        sock = websocket.create_connection(BYBIT_WS, timeout=8)
        sock.send(json.dumps({
            "op": "subscribe",
            "args": ["allLiquidation." + sym for sym in symbols],
        }))
        result = {sym: {"long_usdt": 0.0, "short_usdt": 0.0, "events": 0} for sym in symbols}
        accepted = False
        started = time.monotonic()
        deadline = started + C.LIQ_SAMPLE_SECONDS
        last_ping = started
        while time.monotonic() < deadline:
            remaining = deadline - time.monotonic()
            sock.settimeout(max(0.1, min(1.0, remaining)))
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
            if not str(data.get("topic", "")).startswith("allLiquidation."):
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
                round((short_value - long_value) / total, 4) if total > 0 else None
            )
        return result
    except Exception as exc:
        logger.warning("Ликвидации недоступны: %s", type(exc).__name__)
        return {}
    finally:
        if sock:
            try:
                sock.close()
            except Exception:
                pass

# ============================================================
# РЫНОЧНЫЕ ДАННЫЕ
# ============================================================

def percentile(values, current):
    if current is None or len(values) < 20:
        return None
    less = sum(x < current for x in values)
    equal = sum(x == current for x in values)
    return round(100 * (less + 0.5 * equal) / len(values), 1)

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
    return round((current / old - 1) * 100, 3)

def market_data(sym, frames, ts, archive=None):
    """Сбор рыночных данных. Использует ранние ветки (Guard-style)."""
    meta = instrument(sym)
    historical = archive is not None
    if historical:
        data = archive[sym]
        history = data["funding"]
        end = index_at(history, ts)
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
        interval = (paid[-1][0] - paid[-2][0] if len(paid) >= 2 else None)
        next_funding = (previous_funding + interval if previous_funding is not None and interval else None)
        quote = {
            "bid": price, "ask": price, "mid": price,
            "spread_pct": None, "depth": None, "imbalance": None,
            "turnover24h": sum(x.turnover for x in frames["15m"][-96:]),
        }
    else:
        tick = ticker(sym)
        ts = now()
        try:
            oi_rows = oi_history(sym, ts - 2 * H, ts)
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
            paid = funding_history(sym, ts - 25 * DAY, ts)[-50:]
        except BotError:
            paid = []
        rates = [x[1] for x in paid]
        previous_funding = paid[-1][0] if paid else None
        next_funding = int(tick.get("nextFundingTime") or 0) // 1000
        interval = meta["funding_interval"]
        if tick.get("fundingIntervalHour"):
            interval = int(number(tick["fundingIntervalHour"]) * H)
        quote = orderbook(sym)
        quote["turnover24h"] = optional_number(tick.get("turnover24h"))
        quote["last_price"] = optional_number(tick.get("lastPrice"))

    oi30 = oi_change(oi_rows, oi, oi_ts, 1800)
    oi60 = oi_change(oi_rows, oi, oi_ts, 3600)
    pctl = percentile(rates, rate)
    extreme = bool(
        rate is not None and (
            abs(rate) >= 0.0005 or (pctl is not None and (pctl >= 95 or pctl <= 5))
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


# ============================================================
# ГЛУБОКИЕ GUARD CLAUSE ХЕЛПЕРЫ
# ============================================================

def guard_market_data(md):
    """Guard для обязательных рыночных данных."""
    if C.REQUIRE_MARKET_DATA:
        gate(md.get("oi_base") is not None and md["oi_base"] > 0, "BLOCKED_OI_DATA")
        gate(md.get("funding_rate") is not None, "BLOCKED_FUNDING_DATA")

def guard_volume(md):
    """Guard для объёма."""
    if C.MIN_24H_QUOTE_VOLUME > 0:
        volume = md.get("turnover24h")
        gate(volume is not None, "BLOCKED_VOLUME_DATA")
        gate(volume >= C.MIN_24H_QUOTE_VOLUME, "BLOCKED_VOLUME_24H")

def guard_orderbook(md, row, ts):
    """Guard для стакана (только live)."""
    if md["historical"]:
        return
    gate(md["spread_pct"] <= C.MAX_SPREAD_PCT, "BLOCKED_SPREAD")
    gate(md["depth"] >= C.MIN_DEPTH_MULT * row["notional"], "BLOCKED_DEPTH")
    gate(abs(ts - md["book_ts"]) <= C.MAX_ORDERBOOK_AGE_S, "BLOCKED_STALE_ORDERBOOK")

def guard_price_levels(md, row):
    """Guard для цены относительно уровней."""
    lower, upper = sorted((row["stop"], row["tp1"]))
    gate(lower < md["bid"] and md["ask"] < upper, "BLOCKED_PRICE_OUTSIDE")
    drift = abs(md["mid"] / row["entry"] - 1) * 100
    gate(drift <= C.MAX_ENTRY_DRIFT_PCT, "BLOCKED_PRICE_MOVED")


# ============================================================
# ЗАЩИТА ОТ МАНИПУЛЯЦИЙ
# ============================================================

def is_obvious_level(c, row):
    """Проверяет, слишком ли очевидный уровень (высокий риск stop hunt)."""
    profile = c.get("profile") or {}
    poc = profile.get("poc")
    if poc and row.get("entry"):
        dist = abs(row["entry"] - poc) / row["entry"] * 100
        if dist < 0.15:  # очень близко к POC
            return True
    # Много раз тестированный уровень (по количеству пулов)
    pools = c.get("pools", {}).get(row.get("action"), [])
    if len(pools) >= 3:
        return True
    return False

def low_volume_risk(c):
    """Низкий объём = выше риск манипуляции."""
    vol_ratio = c.get("vol_ratio_15m", 1.0)
    return vol_ratio < 0.7

def oi_manipulation_risk(md, row, change=None):
    """Подозрительное поведение OI.
    Изменение цены берётся из контекста: в market_data его нет.
    """
    oi_1h = md.get("oi_1h_pct")
    if oi_1h is None:
        return False
    d = 1 if row.get("action") == "buy" else -1
    if change is None:
        change = md.get("change_1h_pct")
    change = change or 0
    if oi_1h < -6 and d * change > 0.3:
        return True
    return False


# ============================================================
# ОЦЕНКА ЛИКВИДНОСТИ
# ============================================================


def order_flow_imbalance(md, row):
    """Анализ Order Flow Imbalance.
    Положительный imbalance = больше спроса (bid), отрицательный = больше предложения (ask).
    """
    imbalance = md.get("imbalance")
    if imbalance is None:
        return {"value": 0.0, "signal": "neutral", "strength": "none"}
    d = 1 if row.get("action") == "buy" else -1
    aligned = d * imbalance
    if aligned > 0.35:
        signal = "strong_support"
        strength = "strong"
    elif aligned > 0.15:
        signal = "support"
        strength = "moderate"
    elif aligned < -0.35:
        signal = "strong_against"
        strength = "strong"
    elif aligned < -0.15:
        signal = "against"
        strength = "moderate"
    else:
        signal = "neutral"
        strength = "weak"
    return {
        "value": round(imbalance, 4),
        "aligned": round(aligned, 4),
        "signal": signal,
        "strength": strength,
    }


def is_metal(symbol):
    """Проверяет, является ли символ металлом (золото/серебро)."""
    return symbol in ("XAUUSDT", "XAGUSDT")

def metal_liquidity_ok(md, row):
    """Дополнительная проверка ликвидности для металлов.
    Металлы часто имеют более широкий спред и меньшую глубину.
    """
    if not is_metal(row.get("symbol", "")):
        return True
    # В backtest стакана нет: depth=None — это не тонкий стакан.
    if md.get("historical") or md.get("depth") is None:
        return True
    spread = md.get("spread_pct") or 0
    depth = md["depth"]
    notional = row.get("notional") or 1
    # Более мягкие пороги для металлов
    if spread > 0.25:
        return False
    if depth < notional * 2:
        return False
    return True


def bybit_liquidity_score(md, symbol):
    """Оценка ликвидности с учётом особенностей Bybit.
    Учитывает спред, глубину и тип актива.
    """
    spread = md.get("spread_pct") or 0.5
    depth = md.get("depth") or 0
    score = 50
    # Спред
    if spread < 0.05:
        score += 20
    elif spread < 0.15:
        score += 10
    elif spread > 0.4:
        score -= 15
    # Глубина
    if depth > 100000:
        score += 15
    elif depth > 30000:
        score += 5
    elif depth < 5000:
        score -= 10
    # Металлы обычно менее ликвидны
    if is_metal(symbol):
        score -= 8
    return max(0, min(100, score))

def assess_liquidity(md, row, c):
    """Комплексная оценка ликвидности для сигнала.
    Возвращает score (0-100) и флаги рисков.
    """
    score = 50
    flags = []
    spread = md.get("spread_pct")
    if spread is not None:
        if spread > 0.15:
            score -= 20
            flags.append("wide_spread")
        elif spread < 0.05:
            score += 10
    depth = md.get("depth")
    notional = row.get("notional") or 1
    if depth is not None:
        if depth < notional * 3:
            score -= 15
            flags.append("thin_book")
        elif depth > notional * 10:
            score += 10
    # Order Flow Imbalance
    ofi = order_flow_imbalance(md, row)
    row["ofi"] = ofi
    if ofi["signal"] in ("strong_against", "against"):
        score -= 12 if ofi["strength"] == "strong" else 6
        flags.append("adverse_imbalance")
    elif ofi["signal"] in ("strong_support", "support"):
        score += 10 if ofi["strength"] == "strong" else 5
    # Объём
    vol_ratio = c.get("vol_ratio_15m", 1)
    if vol_ratio < 0.6:
        score -= 12
        flags.append("low_volume")
    elif vol_ratio > 1.8:
        score += 8
    # Скопления ликвидности (пулы)
    pools = c.get("pools", {}).get(row.get("action"), [])
    if len(pools) >= 4:
        score -= 8
        flags.append("crowded_level")
    score = max(0, min(100, score))
    return {"score": score, "flags": flags, "risk": "high" if score < 40 else "medium" if score < 65 else "low"}

def check_market_filters(md, row, ts):
    """Проверка рыночных фильтров. Использует глубокие Guard Clauses."""
    guard_market_data(md)
    guard_volume(md)
    guard_orderbook(md, row, ts)
    guard_price_levels(md, row)

    # Guard: funding window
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
                gate(0 <= remaining <= interval + 60, "BLOCKED_FUNDING_SCHEDULE")
            if 0 <= remaining <= window:
                raise Blocked("BLOCKED_FUNDING_WINDOW")
            if not md["historical"] and 0 <= interval - remaining <= window:
                raise Blocked("BLOCKED_FUNDING_WINDOW")
        elif C.REQUIRE_MARKET_DATA:
            raise Blocked("BLOCKED_FUNDING_SCHEDULE")

        if previous is not None and 0 <= ts - previous <= window:
            raise Blocked("BLOCKED_FUNDING_WINDOW")

# ============================================================
# ИНДИКАТОРЫ (без изменений по логике)
# ============================================================

def ema_values(values, length, alpha=None):
    if not values:
        return []
    a = alpha if alpha is not None else 2 / (length + 1)
    result = [float(values[0])]
    for value in values[1:]:
        result.append(result[-1] + a * (value - result[-1]))
    return result

def ema(rows, length):
    return ema_values([x.c for x in rows], length)[-1]

def true_ranges(rows):
    if not rows:
        return []
    result = [rows[0].h - rows[0].l]
    for prev, bar in zip(rows, rows[1:]):
        result.append(max(bar.h - bar.l, abs(bar.h - prev.c), abs(bar.l - prev.c)))
    return result

def atr(rows, length=14):
    """Классический ATR (среднее True Range)."""
    if len(rows) < 2:
        return 0.0
    return average(true_ranges(rows[-length - 1:])[-length:])



def regime_description(regime):
    """Человекочитаемое описание режима рынка."""
    descriptions = {
        "high_volatility": "Высокая волатильность",
        "strong_trend_up": "Сильный восходящий тренд",
        "strong_trend_down": "Сильный нисходящий тренд",
        "trending_up": "Восходящий тренд",
        "trending_down": "Нисходящий тренд",
        "squeeze": "Сжатие (низкая волатильность)",
        "ranging": "Боковик",
    }
    return descriptions.get(regime, regime)


def regime_strategy_match(regime, strategy):
    """Проверяет, подходит ли стратегия текущему режиму рынка.
    Возвращает бонус или штраф.
    """
    suitable = regime_suitable_strategies(regime)
    if strategy in suitable:
        return 4  # бонус
    if regime == "high_volatility" and strategy not in ("SMC",):
        return -5
    if regime == "ranging" and strategy in ("Breakout", "TrendPullback"):
        return -3
    return 0

def regime_suitable_strategies(regime):
    """Какие стратегии предпочтительны в данном режиме."""
    mapping = {
        "strong_trend_up": ["TrendPullback", "Breakout", "SMC"],
        "strong_trend_down": ["TrendPullback", "Breakout", "SMC"],
        "trending_up": ["TrendPullback", "SMC", "Breakout"],
        "trending_down": ["TrendPullback", "SMC", "Breakout"],
        "squeeze": ["Squeeze", "SessionBreakout"],
        "ranging": ["SessionBreakout", "SMC", "Sweep3Candle"],
        "high_volatility": ["SMC", "Sweep3Candle"],
    }
    return mapping.get(regime, [])

def crypto_volatility_regime(atr_pct, symbol):
    """Классификация волатильности с учётом типа актива.
    Крипта обычно более волатильна, чем металлы.
    """
    if is_metal(symbol):
        # Металлы — более низкие пороги
        if atr_pct > 1.8:
            return "high"
        elif atr_pct < 0.4:
            return "low"
        return "normal"
    # Криптовалюты
    if atr_pct > 4.0:
        return "extreme"
    elif atr_pct > 2.5:
        return "high"
    elif atr_pct < 0.7:
        return "low"
    return "normal"

def atr_analysis(rows, length=14):
    """Расширенный анализ ATR: значение, процент, перцентиль, наклон."""
    if len(rows) < length + 5:
        return {"atr": 0.0, "atr_pct": 0.0, "percentile": 50.0, "slope": 0.0}
    trs = true_ranges(rows)
    atr_series = []
    for i in range(length, len(trs) + 1):
        atr_series.append(average(trs[i - length:i]))
    current = atr_series[-1] if atr_series else 0.0
    price = rows[-1].c
    atr_pct = (current / price * 100) if price > 0 else 0.0
    # Перцентиль текущего ATR относительно последних значений
    recent = atr_series[-50:] if len(atr_series) >= 50 else atr_series
    percentile = sum(1 for x in recent if x <= current) / len(recent) * 100 if recent else 50.0
    slope = round(atr_series[-1] - atr_series[-6], 4) if len(atr_series) >= 6 else 0.0
    return {
        "atr": round(current, 6),
        "atr_pct": round(atr_pct, 3),
        "percentile": round(percentile, 1),
        "slope": slope,
    }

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


def rsi_macd_analysis(rows_15m, rows_1h):
    """Совместный анализ RSI и MACD."""
    rsi15 = rsi_values(rows_15m)[-1] if rows_15m else 50
    rsi1h = rsi_values(rows_1h)[-1] if rows_1h else 50
    macd15 = macd(rows_15m) if rows_15m else {}
    macd1h = macd(rows_1h) if rows_1h else {}
    # RSI зоны
    def rsi_zone(val):
        if val >= 70:
            return "overbought"
        elif val <= 30:
            return "oversold"
        elif val >= 55:
            return "bullish"
        elif val <= 45:
            return "bearish"
        return "neutral"
    # MACD направление
    def macd_dir(m):
        hist = m.get("hist", 0)
        if hist > 0:
            return "bullish"
        elif hist < 0:
            return "bearish"
        return "neutral"
    return {
        "rsi_15m": round(rsi15, 1),
        "rsi_1h": round(rsi1h, 1),
        "rsi_15m_zone": rsi_zone(rsi15),
        "rsi_1h_zone": rsi_zone(rsi1h),
        "macd_15m_dir": macd_dir(macd15),
        "macd_1h_dir": macd_dir(macd1h),
        "macd_15m_hist": round(macd15.get("hist", 0), 6),
    }

def macd(rows):
    closes = [x.c for x in rows]
    fast = ema_values(closes, 12)
    slow = ema_values(closes, 26)
    line = [x - y for x, y in zip(fast, slow)]
    signal_line = ema_values(line, 9)
    return {"macd": line[-1], "signal": signal_line[-1], "hist": line[-1] - signal_line[-1]}

def adx(rows, length=14):
    """Возвращает ADX, DI+, DI- и наклон ADX (slope)."""
    plus = [0.0]
    minus = [0.0]
    for prev, bar in zip(rows, rows[1:]):
        up = bar.h - prev.h
        down = prev.l - bar.l
        plus.append(up if up > down and up > 0 else 0.0)
        minus.append(down if down > up and down > 0 else 0.0)
    p = ema_values(plus, length, 1 / length)
    m = ema_values(minus, length, 1 / length)
    dx = [100 * abs(a - b) / (a + b) if a + b else 0.0 for a, b in zip(p, m)]
    adx_series = ema_values(dx, length, 1 / length)
    adx_val = round(adx_series[-1], 2) if adx_series else 0.0
    di_plus = round(p[-1], 2) if p else 0.0
    di_minus = round(m[-1], 2) if m else 0.0
    # Наклон ADX: разница за последние 5 баров
    slope = 0.0
    if len(adx_series) >= 6:
        slope = round(adx_series[-1] - adx_series[-6], 2)
    return adx_val, di_plus, di_minus, slope

def bb_width(rows):
    """Отношение текущей ширины BB к средней (squeeze-детектор)."""
    values = [x.c for x in rows]
    widths = []
    for i in range(max(20, len(values) - 49), len(values) + 1):
        sub = values[i - 20:i]
        mid = average(sub)
        if mid > 0:
            widths.append(4 * statistics.pstdev(sub) / mid)
    if not widths or average(widths) <= 0:
        return 1.0
    return round(widths[-1] / average(widths), 3)

def bollinger_bands(rows, length=20, std_mult=2.0):
    """Полный анализ Bollinger Bands: upper, middle, lower, %B, width, position."""
    if len(rows) < length:
        return None
    closes = [x.c for x in rows]
    mid = average(closes[-length:])
    std = statistics.pstdev(closes[-length:])
    upper = mid + std_mult * std
    lower = mid - std_mult * std
    price = closes[-1]
    width = (upper - lower) / mid if mid > 0 else 0.0
    percent_b = (price - lower) / (upper - lower) if upper != lower else 0.5
    position = (
        "above_upper" if price > upper else
        "below_lower" if price < lower else
        "upper_half" if price > mid else
        "lower_half"
    )
    return {
        "upper": round(upper, 6),
        "middle": round(mid, 6),
        "lower": round(lower, 6),
        "width": round(width, 4),
        "percent_b": round(percent_b, 3),
        "position": position,
    }


def volume_analysis(rows, lookback=20):
    """Расширенный анализ объёма: отношение, тренд, аномалии."""
    if len(rows) < lookback + 5:
        return {"ratio": 1.0, "trend": "neutral", "spike": False}
    recent = [x.v for x in rows[-lookback:]]
    current = rows[-1].v
    avg = average(recent[:-1]) if len(recent) > 1 else current
    ratio = current / avg if avg > 0 else 1.0
    # Тренд объёма (растёт или падает)
    first_half = average(recent[:lookback//2])
    second_half = average(recent[lookback//2:])
    if second_half > first_half * 1.15:
        trend = "rising"
    elif second_half < first_half * 0.85:
        trend = "falling"
    else:
        trend = "neutral"
    spike = ratio >= 2.0
    return {
        "ratio": round(ratio, 2),
        "trend": trend,
        "spike": spike,
        "avg": round(avg, 2),
    }

def volume_ratio(rows, index=-1):
    i = index if index >= 0 else len(rows) + index
    if i < 20:
        return 0.0
    mean = average(x.v for x in rows[i - 20:i])
    return rows[i].v / mean if mean > 0 else 0.0


def vwap_analysis(price, vwap_value, atr):
    """Анализ положения цены относительно VWAP."""
    if not vwap_value or price <= 0 or atr <= 0:
        return {"position": "unknown", "dist_atr": 0.0}
    dist = price - vwap_value
    dist_atr = dist / atr
    if abs(dist_atr) < 0.3:
        position = "at_vwap"
    elif dist > 0:
        position = "above_vwap"
    else:
        position = "below_vwap"
    return {
        "vwap": vwap_value,
        "position": position,
        "dist_atr": round(dist_atr, 2),
        "dist_pct": round(abs(dist) / price * 100, 3),
    }

def vwap(rows):
    volume = sum(x.v for x in rows)
    if volume <= 0:
        return None
    turnover = sum(x.turnover for x in rows)
    if turnover > 0:
        return turnover / volume
    return sum((x.h + x.l + x.c) / 3 * x.v for x in rows) / volume



def volume_profile_visible_range(rows, lookback=120, bins=24):
    """VPVR — Volume Profile Visible Range.
    Считает профиль объёма по последним `lookback` свечам (видимый диапазон).
    """
    if not rows or len(rows) < 30:
        return None
    subset = rows[-lookback:]
    low = min(x.l for x in subset)
    high = max(x.h for x in subset)
    if high <= low:
        return None
    return volume_profile_fixed_range(subset, low, high, bins)

def volume_profile_fixed_range(rows, start_price=None, end_price=None, bins=24):
    """Volume Profile Fixed Range: профиль объёма в заданном ценовом диапазоне.
    Если start_price/end_price не заданы — берётся диапазон последних 100 свечей.
    """
    if not rows or len(rows) < 20:
        return None
    subset = rows[-100:]
    if start_price is None:
        start_price = min(x.l for x in subset)
    if end_price is None:
        end_price = max(x.h for x in subset)
    if end_price <= start_price:
        return None
    # Фильтруем свечи, которые пересекают заданный диапазон
    relevant = [x for x in subset if x.h >= start_price and x.l <= end_price]
    if len(relevant) < 10:
        return None
    step = (end_price - start_price) / bins
    hist = [0.0] * bins
    for bar in relevant:
        price = (bar.h + bar.l + bar.c) / 3
        if start_price <= price <= end_price:
            i = min(bins - 1, max(0, int((price - start_price) / step)))
            hist[i] += bar.v
    total = sum(hist)
    if total <= 0:
        return None
    poc = max(range(bins), key=hist.__getitem__)
    left = right = poc
    volume = hist[poc]
    while volume < total * 0.7 and (left > 0 or right < bins - 1):
        if left > 0 and (right == bins - 1 or hist[left - 1] >= hist[right + 1]):
            left -= 1
            volume += hist[left]
        else:
            right += 1
            volume += hist[right]
    val = start_price + left * step
    vah = start_price + (right + 1) * step
    poc_price = start_price + (poc + 0.5) * step
    price = rows[-1].c
    return {
        "poc": round(poc_price, 6),
        "val": round(val, 6),
        "vah": round(vah, 6),
        "range_low": round(start_price, 6),
        "range_high": round(end_price, 6),
        "position": ("above_vah" if price > vah else "below_val" if price < val else "in_va"),
        "va_width_pct": round((vah - val) / price * 100, 3) if price > 0 else 0.0,
        "type": "fixed_range",
    }



def volume_profile_delta(rows, bins=24):
    """Volume Profile с разделением на покупательский и продавательский объём (упрощённо)."""
    if len(rows) < 30:
        return None
    subset = rows[-150:]
    low = min(x.l for x in subset)
    high = max(x.h for x in subset)
    if high <= low:
        return None
    step = (high - low) / bins
    buy_vol = [0.0] * bins
    sell_vol = [0.0] * bins
    for bar in subset:
        typical = (bar.h + bar.l + bar.c) / 3
        i = min(bins - 1, max(0, int((typical - low) / step)))
        # Упрощённо: если close > open — больше покупок
        if bar.c >= bar.o:
            buy_vol[i] += bar.v * 0.6
            sell_vol[i] += bar.v * 0.4
        else:
            buy_vol[i] += bar.v * 0.4
            sell_vol[i] += bar.v * 0.6
    delta = [b - s for b, s in zip(buy_vol, sell_vol)]
    total_delta = sum(delta)
    return {
        "buy_volume": round(sum(buy_vol), 2),
        "sell_volume": round(sum(sell_vol), 2),
        "delta": round(total_delta, 2),
        "delta_pct": round(total_delta / (sum(buy_vol) + sum(sell_vol)) * 100, 2) if (sum(buy_vol) + sum(sell_vol)) > 0 else 0,
    }


def hvn_lvn_analysis(profile, price):
    """Детальный анализ High Volume Nodes и Low Volume Nodes.
    HVN — зоны притяжения, LVN — зоны быстрого прохождения.
    """
    if not profile or price <= 0:
        return {"hvn_near": False, "lvn_near": False, "nearest_hvn": None}
    levels = profile.get("levels") or []
    if not levels:
        return {"hvn_near": False, "lvn_near": False}
    total = sum(v for _, v in levels) or 1
    hvn_levels = [p for p, v in levels if v / total >= 0.08]
    lvn_levels = [p for p, v in levels if v / total <= 0.03]
    def nearest(levels_list):
        if not levels_list:
            return None
        return min(levels_list, key=lambda x: abs(x - price))
    nearest_hvn = nearest(hvn_levels)
    nearest_lvn = nearest(lvn_levels)
    hvn_dist = abs(nearest_hvn - price) / price * 100 if nearest_hvn else 999
    lvn_dist = abs(nearest_lvn - price) / price * 100 if nearest_lvn else 999
    return {
        "hvn_near": hvn_dist < 0.5,
        "lvn_near": lvn_dist < 0.4,
        "nearest_hvn": nearest_hvn,
        "nearest_lvn": nearest_lvn,
        "hvn_dist_pct": round(hvn_dist, 3) if nearest_hvn else None,
        "lvn_dist_pct": round(lvn_dist, 3) if nearest_lvn else None,
    }

def volume_nodes(profile, bins=24):
    """Определяет High Volume Nodes и Low Volume Nodes."""
    if not profile:
        return None
    # Упрощённо: используем poc_volume_share как индикатор
    share = profile.get("poc_volume_share", 0)
    return {
        "hvn": share >= 0.12,          # High Volume Node около POC
        "lvn_near": share < 0.05,      # Low Volume Node
        "poc_strength": "high" if share >= 0.15 else "medium" if share >= 0.08 else "low",
    }


def val_interaction(poc_analysis, d):
    """Логика взаимодействия с VAL.
    VAL часто работает как поддержка.
    """
    if not poc_analysis:
        return "none"
    near = poc_analysis.get("near_val", False)
    val_dist = poc_analysis.get("val_dist") or {}
    above_val = val_dist.get("above", True)
    if near and d == 1:
        return "potential_support"
    if near and d == -1 and not above_val:
        return "broken_support"
    if not above_val and d == 1:
        return "below_support"
    return "neutral"





def poc_confluence(vp_mtf, price):
    """Проверяет, совпадают ли POC на разных таймфреймах.
    Возвращает количество таймфреймов, где цена близко к POC.
    """
    if not vp_mtf or price <= 0:
        return 0
    count = 0
    for tf, data in vp_mtf.items():
        analysis = data.get("analysis") or {}
        poc_dist = analysis.get("poc_dist") or {}
        if poc_dist.get("dist_pct", 999) < 0.4:  # ближе 0.4%
            count += 1
    return count

def multi_tf_volume_profile(frames, price, atr):
    """Volume Profile на нескольких таймфреймах."""
    result = {}
    for tf in ("15m", "1h", "4h"):
        rows = frames.get(tf, [])
        if len(rows) < 40:
            continue
        profile = volume_profile(rows)
        if profile:
            result[tf] = {
                "profile": profile,
                "analysis": analyze_poc(profile, price, atr),
            }
    return result

def value_area_analysis(poc_analysis, d):
    """Совместный анализ VAH и VAL (границы Value Area)."""
    if not poc_analysis:
        return {"zone": "unknown", "signal": "none"}
    near_vah = poc_analysis.get("near_vah", False)
    near_val = poc_analysis.get("near_val", False)
    position = poc_analysis.get("va_position", "in_va")
    if near_vah and d == -1:
        signal = "at_resistance"
    elif near_val and d == 1:
        signal = "at_support"
    elif position == "above_vah" and d == 1:
        signal = "above_value"
    elif position == "below_val" and d == -1:
        signal = "below_value"
    elif position == "in_va":
        signal = "inside_value"
    else:
        signal = "neutral"
    return {
        "zone": position,
        "near_vah": near_vah,
        "near_val": near_val,
        "signal": signal,
    }

def vpoc_vah_analysis(poc_analysis, d):
    """Совместный анализ VPOC и VAH.
    VAH часто работает как сопротивление, VPOC — как магнит.
    """
    if not poc_analysis:
        return {"signal": "none"}
    near_vah = poc_analysis.get("near_vah", False)
    interaction = poc_analysis.get("interaction")
    strength = poc_analysis.get("strength")
    if near_vah and d == -1:
        signal = "vah_resistance"
    elif near_vah and d == 1:
        signal = "vah_breakout_attempt"
    elif interaction == "at_poc" and strength == "strong":
        signal = "strong_vpoc"
    elif interaction == "above_poc" and d == 1:
        signal = "above_vpoc_bullish"
    elif interaction == "below_poc" and d == -1:
        signal = "below_vpoc_bearish"
    else:
        signal = "neutral"
    return {
        "signal": signal,
        "near_vah": near_vah,
        "vpoc_strength": strength,
        "vpoc_interaction": interaction,
    }

def analyze_poc(profile, price, atr):
    """Анализ POC, VAH и VAL: расстояние, сила, взаимодействие."""
    if not profile or price <= 0:
        return None
    poc = profile.get("poc")
    vah = profile.get("vah")
    val = profile.get("val")
    if poc is None:
        return None
    def dist_info(level):
        if level is None or atr <= 0:
            return None
        return {
            "dist_pct": round(abs(price - level) / price * 100, 3),
            "dist_atr": round(abs(price - level) / atr, 2),
            "above": price > level,
        }
    share = profile.get("poc_volume_share", 0)
    strength = "strong" if share >= 0.15 else "medium" if share >= 0.08 else "weak"
    poc_dist = dist_info(poc)
    interaction = "at_poc" if poc_dist and poc_dist["dist_atr"] < 0.3 else (
        "above_poc" if price > poc else "below_poc"
    )
    return {
        "poc": poc,
        "vah": vah,
        "val": val,
        "poc_dist": poc_dist,
        "vah_dist": dist_info(vah),
        "val_dist": dist_info(val),
        "strength": strength,
        "interaction": interaction,
        "va_position": profile.get("position"),
        "near_vah": bool(vah and abs(price - vah) / price * 100 < 0.25),
        "near_val": bool(val and abs(price - val) / price * 100 < 0.25),
    }

def volume_profile(rows, bins=24):
    """Volume Profile: POC, Value Area (VAH/VAL), положение цены, ширина VA."""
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
        i = min(bins - 1, max(0, int((price - low) / step)))
        hist[i] += bar.v
    total = sum(hist)
    if total <= 0:
        return None
    poc = max(range(bins), key=hist.__getitem__)
    left = right = poc
    volume = hist[poc]
    while volume < total * 0.7 and (left > 0 or right < bins - 1):
        if left > 0 and (right == bins - 1 or hist[left - 1] >= hist[right + 1]):
            left -= 1
            volume += hist[left]
        else:
            right += 1
            volume += hist[right]
    val = low + left * step
    vah = low + (right + 1) * step
    poc_price = low + (poc + 0.5) * step
    price = rows[-1].c
    va_width_pct = (vah - val) / price * 100 if price > 0 else 0.0
    position = (
        "above_vah" if price > vah else
        "below_val" if price < val else
        "in_va"
    )
    # Близость к POC
    dist_to_poc_pct = abs(price - poc_price) / price * 100 if price > 0 else 0.0
    return {
        "poc": round(poc_price, 6),
        "val": round(val, 6),
        "vah": round(vah, 6),
        "position": position,
        "va_width_pct": round(va_width_pct, 3),
        "dist_to_poc_pct": round(dist_to_poc_pct, 3),
        "poc_volume_share": round(hist[poc] / total, 3),
    }

# ============================================================
# СТРУКТУРА РЫНКА + СТРАТЕГИИ
# (логика сохранена, добавлены только защитные проверки)
# ============================================================

def edge(bar, d):
    return bar.h if d == 1 else bar.l

def pivots(rows, d, left=3, right=2):
    values = [d * edge(x, d) for x in rows]
    points = []
    for i in range(left, len(rows) - right):
        if values[i] > max(values[i - left:i]) and values[i] >= max(values[i + 1:i + right + 1]):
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
    if rows[h2].h > rows[h1].h and rows[l2].l > rows[l1].l:
        return 1
    if rows[h2].h < rows[h1].h and rows[l2].l < rows[l1].l:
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
        if j - i >= 5 and d * (a - b) > a * 0.001 and d * (rsi[j] - rsi[i]) > 2:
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
        return [high - 0.786 * span, high - 0.618 * span]
    return [low + 0.618 * span, low + 0.786 * span]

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
    return [average(group) for group in groups if len(group) >= 2][-4:]

def session_levels(rows, ts):
    day = ts // DAY * DAY
    result = {}
    for name, start, end in (("asia", 0, 8), ("london", 8, 16), ("ny", 16, 24)):
        selected = [x for x in rows if day + start * H <= x.t - Q < day + end * H]
        if not selected:
            continue
        hi = max(x.h for x in selected)
        lo = min(x.l for x in selected)
        later = [x for x in rows if x.t - Q >= day + end * H]
        result[name] = {
            "high": hi, "low": lo,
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
        swept = any(d * (edge(x, -d) - level) < 0 for x in later)
        candidates.append({"level": level, "swept": swept, "gap": gap})
    if not candidates:
        return {"level": None, "unswept": False}
    nearest = min(candidates, key=lambda x: x["gap"])
    return {"level": nearest["level"], "unswept": not nearest["swept"]}

def is_displacement(rows, i, d):
    if i < 21:
        return False
    bar = rows[i]
    prior_atr = atr(rows[:i])
    return prior_atr > 0 and d * (bar.c - bar.o) >= 1.2 * prior_atr and volume_ratio(rows, i) >= 1.3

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
        "micro_bos": d * (last.c - edge(previous, d)) > 0,
        "volume": volume_ratio(a) >= 1.2,
        "ema": d * (last.c - ema(h, 20)) > 0,
    }
    result["score"] = sum(int(v) for v in result.values())
    return result

# CycleSync

def liquidity_sweep_3candle(rows, d):
    """Стратегия Sweep3Candle на закрытых свечах 4h/6h.
    C1 = предпоследняя, C2 = последняя закрытая.
    C2 фитилём снимает экстремум C1, тело C2 закрывается внутри C1.
    SL = фитиль C1, TP = противоположный фитиль C1.
    Вход — середина ближайшего незаполненного FVG в сторону сделки.
    """
    if len(rows) < 5 or d not in (1, -1):
        return None
    c1, c2 = rows[-2], rows[-1]
    if d == 1:
        swept = c2.l < c1.l
        sl, tp = c1.l, c1.h
    else:
        swept = c2.h > c1.h
        sl, tp = c1.h, c1.l
    body_inside = c1.l <= c2.o <= c1.h and c1.l <= c2.c <= c1.h
    if not (swept and body_inside and tp > sl):
        return None
    fvg = None
    for i in range(len(rows) - 1, max(1, len(rows) - 8), -1):
        if i < 2:
            break
        later = rows[i + 1:]
        if d == 1 and rows[i].l > rows[i - 2].h:
            low, high = rows[i - 2].h, rows[i].l
            if any(bar.c <= low for bar in later):
                continue
            fvg = [low, high]
            break
        if d == -1 and rows[i].h < rows[i - 2].l:
            low, high = rows[i].h, rows[i - 2].l
            if any(bar.c >= high for bar in later):
                continue
            fvg = [low, high]
            break
    if not fvg:
        return None
    entry = (fvg[0] + fvg[1]) / 2
    if d * (entry - sl) <= 0 or d * (tp - entry) <= 0:
        return None
    # Цена уже закрылась за серединой FVG в сторону сделки — вход опоздал.
    if d * (c2.c - entry) > 0:
        return None
    return {
        "type": "sweep_3candle",
        "sl": sl,
        "tp": tp,
        "entry": entry,
        "fvg": fvg,
        "c1_low": c1.l,
        "c1_high": c1.h,
    }

def _bar_range(bar):
    return max(bar.h - bar.l, 1e-12)

def _bar_body(bar):
    return abs(bar.c - bar.o)

def _bar_dir(bar):
    if bar.c > bar.o:
        return 1
    if bar.c < bar.o:
        return -1
    return 0

def detect_candle_patterns(rows):
    """Классические свечные паттерны на последних 1–3 закрытых свечах.
    d = 1 бычий, -1 медвежий, 0 нейтральный. Не открывает сделку сам.
    """
    if len(rows) < 3:
        return []
    a, b, c = rows[-3], rows[-2], rows[-1]
    found = []

    def add(name, d):
        found.append({"name": name, "d": d})

    cr, cb = _bar_range(c), _bar_body(c)
    br, bb = _bar_range(b), _bar_body(b)
    upper = c.h - max(c.o, c.c)
    lower = min(c.o, c.c) - c.l
    cd, bd, ad = _bar_dir(c), _bar_dir(b), _bar_dir(a)

    if cb <= 0.1 * cr:
        if lower >= 0.6 * cr and upper <= 0.1 * cr:
            add("dragonfly_doji", 1)
        elif upper >= 0.6 * cr and lower <= 0.1 * cr:
            add("gravestone_doji", -1)
        else:
            add("doji", 0)
    if cb <= 0.35 * cr and lower >= 2 * max(cb, cr * 0.05) and upper <= 0.3 * cr:
        add("hammer" if bd <= 0 else "hanging_man", 1 if bd <= 0 else -1)
    if cb <= 0.35 * cr and upper >= 2 * max(cb, cr * 0.05) and lower <= 0.3 * cr:
        add("inverted_hammer" if bd <= 0 else "shooting_star", 1 if bd <= 0 else -1)
    if cb >= 0.9 * cr and cd:
        add("marubozu", cd)
    if 0.1 * cr < cb <= 0.3 * cr and upper >= 0.25 * cr and lower >= 0.25 * cr:
        add("spinning_top", 0)
    if lower >= 2 * cb and lower > upper * 2 and cd >= 0:
        add("pin_bar", 1)
    elif upper >= 2 * cb and upper > lower * 2 and cd <= 0:
        add("pin_bar", -1)
    if cd and bd == -cd and c.o <= min(b.o, b.c) and c.c >= max(b.o, b.c) and cb > bb:
        add("engulfing", cd)
    if bd and cd == -bd and max(c.o, c.c) <= max(b.o, b.c) and min(c.o, c.c) >= min(b.o, b.c) and cb < bb * 0.6:
        add("harami", cd)
    mid_b = (b.o + b.c) / 2
    if bd == -1 and cd == 1 and c.o < b.l and c.c > mid_b and c.c < b.o:
        add("piercing_line", 1)
    if bd == 1 and cd == -1 and c.o > b.h and c.c < mid_b and c.c > b.o:
        add("dark_cloud", -1)
    if abs(c.l - b.l) <= 0.1 * cr and cd == 1 and bd == -1:
        add("tweezer_bottom", 1)
    if abs(c.h - b.h) <= 0.1 * cr and cd == -1 and bd == 1:
        add("tweezer_top", -1)
    if max(c.h, c.l) and c.h <= b.h and c.l >= b.l:
        add("inside_bar", 0)
    ar, ab = _bar_range(a), _bar_body(a)
    if ad == -1 and cd == 1 and ab >= 0.5 * ar and cb >= 0.5 * cr and bb <= 0.35 * br and c.c > (a.o + a.c) / 2:
        add("morning_star", 1)
    if ad == 1 and cd == -1 and ab >= 0.5 * ar and cb >= 0.5 * cr and bb <= 0.35 * br and c.c < (a.o + a.c) / 2:
        add("evening_star", -1)
    if ad == bd == cd == 1 and a.c < b.c < c.c and a.o < b.o < c.o and min(ab, bb, cb) >= 0.5 * min(ar, br, cr):
        add("three_white_soldiers", 1)
    if ad == bd == cd == -1 and a.c > b.c > c.c and a.o > b.o > c.o and min(ab, bb, cb) >= 0.5 * min(ar, br, cr):
        add("three_black_crows", -1)
    return found

def candle_pattern_bias(patterns):
    """Сводит найденные паттерны к направлению и списку имён."""
    score = sum(item["d"] for item in patterns if item["d"])
    names = [item["name"] for item in patterns]
    if score > 0:
        return 1, names
    if score < 0:
        return -1, names
    return 0, names

def three_candle_direction(rows):
    if len(rows) < 3:
        return 0
    c1, c2, c3 = rows[-3:]
    if (c2.l < c1.l and c1.l <= c2.c <= c1.h and c3.l >= c2.l
        and c3.c > c3.o and c3.c > c2.c and c3.c > c1.c):
        return 1
    if (c2.h > c1.h and c1.l <= c2.c <= c1.h and c3.h <= c2.h
        and c3.c < c3.o and c3.c < c2.c and c3.c < c1.c):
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
    closing_tail = (c3.h - c3.c) / span if d == 1 else (c3.c - c3.l) / span
    sweep_depth = d * (edge(c1, -d) - edge(c2, -d)) / current_atr
    previous = rows[:-1]
    pts = pivots(previous, d)
    fake = False
    if pts:
        level = edge(previous[pts[-1]], d)
        fake = d * (edge(c3, d) - level) > 0 and d * (c3.c - level) < 0
    return {
        "d": d,
        "body_ratio": round(body, 4),
        "tail_ratio": round(closing_tail, 4),
        "sweep_atr": round(sweep_depth, 4),
        "vol_c2": round(volume_ratio(rows, -2), 4),
        "vol_c3": round(volume_ratio(rows, -1), 4),
        "atr": current_atr,
        "c2_low": c2.l, "c2_high": c2.h,
        "c3_close": c3.c, "c3_mid": (c3.h + c3.l) / 2,
        "c3_low": c3.l, "c3_high": c3.h,
        "fake_bos": fake,
        "confirmed": iso(c3.t),
    }

# SMC

def _valid_zone(kind, low, high, confirmed, a, d, atr15):
    """Проверяет, что зона FVG/OB ещё актуальна и цена в ней."""
    if high <= low:
        return False
    later = [x for x in a if x.t > confirmed]
    if len(later) < 2 or a[-1].t - confirmed > 12 * H:
        return False
    far_edge = low if d == 1 else high
    if kind == "FVG":
        if any(d * (edge(x, -d) - far_edge) <= 0 for x in later):
            return False
    else:
        if any(d * (edge(x, -d) - far_edge) < 0 for x in later):
            return False
    touches = [x for x in later[-5:-1] if x.l <= high and x.h >= low]
    if not touches:
        return False
    if a[-1].c > high + 1.5 * atr15 or a[-1].c < low - 1.5 * atr15:
        return False
    return touches[-1]


def smc_4h_bias(frames, d):
    """Проверяет, поддерживает ли 4h структура направление SMC.
    На 4h смотрим общий bias и отсутствие сильного противоречия.
    """
    rows_4h = frames.get("4h", [])
    if len(rows_4h) < 30:
        return True  # недостаточно данных — не блокируем
    bias_4h = bias(rows_4h, 3)
    # Если 4h явно против направления — снижаем качество
    if bias_4h == -d:
        return False
    return True




def fvg_filled_pct(rows, low, high, after_index):
    """Сколько процентов FVG уже заполнено после формирования."""
    if after_index >= len(rows) - 1 or high <= low:
        return 0.0
    zone_size = high - low
    max_fill = 0.0
    for i in range(after_index + 1, len(rows)):
        overlap = min(rows[i].h, high) - max(rows[i].l, low)
        if overlap > 0:
            max_fill = max(max_fill, overlap / zone_size)
    return round(max_fill * 100, 1)

def fvg_quality(rows, idx, d, atr):
    """Оценка качества Fair Value Gap.
    Хороший FVG: достаточная ширина, объём на импульсной свече, не слишком старый.
    """
    if idx < 2 or idx >= len(rows):
        return 0
    # Ширина гэпа
    if d == 1:
        gap = rows[idx].l - rows[idx - 2].h
    else:
        gap = rows[idx - 2].l - rows[idx].h
    if gap <= 0:
        return 0
    score = 0
    if gap >= 0.3 * atr:
        score += 2
    elif gap >= 0.15 * atr:
        score += 1
    # Объём на средней свече импульса
    if volume_ratio(rows, idx - 1) >= 1.3:
        score += 2
    elif volume_ratio(rows, idx - 1) >= 1.0:
        score += 1
    return score  # 0-4


def ob_was_tested(rows, low, high, after_index):
    """Проверяет, заходила ли цена в зону OB после его формирования."""
    for i in range(after_index + 1, len(rows)):
        if rows[i].l <= high and rows[i].h >= low:
            return True
    return False

def order_block_quality(rows, ob_index, d, atr):
    """Оценка качества Order Block + ликвидность внутри зоны.
    Хороший OB: сильное тело, объём, и наличие ликвидности (фитили) внутри зоны.
    """
    if ob_index < 1 or ob_index >= len(rows):
        return 0
    bar = rows[ob_index]
    body = abs(bar.c - bar.o)
    full = bar.h - bar.l
    if full <= 0:
        return 0
    body_ratio = body / full
    vol_ratio = volume_ratio(rows, ob_index)
    score = 0
    if body_ratio >= 0.6:
        score += 2
    if vol_ratio >= 1.2:
        score += 2
    if body >= 0.5 * atr:
        score += 1
    # Ликвидность внутри OB: длинные фитили говорят о снятии ликвидности
    upper_wick = bar.h - max(bar.o, bar.c)
    lower_wick = min(bar.o, bar.c) - bar.l
    wick_ratio = max(upper_wick, lower_wick) / full
    if wick_ratio >= 0.3:
        score += 1  # есть ликвидность внутри зоны
    return min(score, 6)

def smc_setup(rows, a, d, atr15):
    """SMC: Sweep ликвидности → Displacement → BOS → FVG/OB → Retest.
    Улучшенные фильтры качества зоны и размера displacement.
    """
    if len(rows) < 40:
        return None
    opposite = pivots(rows, -d)
    structural = pivots(rows, d)
    n = len(rows)
    for j in range(n - 3, max(21, n - 19), -1):
        sweep_bar = rows[j]
        prior = [i for i in opposite if i + 2 < j]
        levels = [i for i in structural if i + 2 < j]
        if not prior or not levels:
            continue
        pool_level = edge(rows[prior[-1]], -d)
        sweep_edge = edge(sweep_bar, -d)
        if not (d * (sweep_edge - pool_level) < 0 and d * (sweep_bar.c - pool_level) > 0):
            continue
        if abs(sweep_edge - pool_level) < 0.1 * atr(rows[:j]):
            continue
        pivot_index = levels[-1]
        break_level = edge(rows[pivot_index], d)
        if any(d * (bar.c - break_level) > 0 for bar in rows[pivot_index + 1:j + 1]):
            continue
        break_index = None
        for i in range(j + 1, min(n, j + 8)):
            if d * (rows[i].c - break_level) > 0:
                break_index = i
                break
        if break_index is None:
            continue
        impulse = next((i for i in range(j + 1, break_index + 1) if is_displacement(rows, i, d)), None)
        if impulse is None:
            continue
        if any(d * (edge(bar, -d) - sweep_edge) < 0 for bar in rows[j + 1:]):
            continue
        zones = []
        for k in range(max(2, break_index, impulse + 1), min(n, break_index + 4)):
            if d == 1 and rows[k].l > rows[k - 2].h:
                fq = fvg_quality(rows, k, d, atr15)
                if fq >= SMC_MIN_FVG_SCORE:
                    zones.append(("Bullish FVG", rows[k - 2].h, rows[k].l, rows[k].t, fq))
            elif d == -1 and rows[k].h < rows[k - 2].l:
                fq = fvg_quality(rows, k, d, atr15)
                if fq >= SMC_MIN_FVG_SCORE:
                    zones.append(("Bearish FVG", rows[k].h, rows[k - 2].l, rows[k].t, fq))
        for k in range(impulse - 1, max(-1, j - 3), -1):
            bar = rows[k]
            if d * (bar.c - bar.o) >= 0:
                continue
            if d == 1:
                low, high = bar.l, bar.o
            else:
                low, high = bar.o, bar.h
            invalid = any(
                d * (edge(x, -d) - (low if d == 1 else high)) < 0
                for x in rows[k + 1:break_index + 1]
            )
            if not invalid:
                ob_score = order_block_quality(rows, k, d, atr(rows[:k]) if k > 14 else atr15)
                if ob_score >= SMC_MIN_OB_SCORE:  # минимальное качество
                    ob_type = "Bullish OB" if d == 1 else "Bearish OB"
                    zones.append((ob_type, low, high, rows[break_index].t, ob_score))
            break
        for item in zones:
            kind, low, high, confirmed = item[:4]
            last_touch = _valid_zone(kind, low, high, confirmed, a, d, atr15)
            if not last_touch:
                continue
            # Улучшенные фильтры SMC
            zone_width = abs(high - low)
            ref_price = a[-1].c if a else 0.0
            atr_pct = (atr15 / ref_price * 100) if ref_price > 0 else 1.5
            params = adaptive_smc_params(atr_pct)
            if zone_width < params["min_zone"] * atr15:
                continue
            # Минимальный размер sweep
            sweep_size = abs(sweep_edge - pool_level)
            if sweep_size < SMC_MIN_SWEEP_ATR * atr(rows[:j]):
                continue
            # Дополнительный фильтр качества SMC
            displacement_size = abs(rows[impulse].c - rows[impulse].o)
            if displacement_size < SMC_MIN_DISPLACEMENT_ATR * atr(rows[:impulse]):
                continue
            tested = ob_was_tested(rows, low, high, break_index) if "OB" in str(kind) else False
            # Свежесть OB
            ob_age = len(rows) - break_index if "OB" in str(kind) else 0
            ob_freshness = max(0, 3 - ob_age // 8) if "OB" in str(kind) else 0
            # Размер зоны относительно ATR
            zone_size_atr = abs(high - low) / atr15 if atr15 > 0 else 0
            # 1. Свежесть FVG (чем ближе к текущему моменту, тем лучше)
            age = len(rows) - break_index
            freshness = max(0, 3 - age // 10)  # 0-3 балла
            # 2. Фильтр по заполнению
            filled = fvg_filled_pct(rows, low, high, break_index) if "FVG" in str(kind) else 0
            if "FVG" in str(kind) and filled > SMC_MAX_FVG_FILLED:
                continue  # слишком заполнен
            # 3. Совпадение с OB
            overlaps_ob = any("OB" in z[0] and z[1] <= high and z[2] >= low for z in zones if len(z) > 2)
            result = make_zone_result(
                sweep_edge, kind, low, high, pool_level, break_level,
                sweep_bar, impulse, break_index, confirmed, last_touch, d, rows, j
            )
            if result:
                result["vp_fixed"] = volume_profile_fixed_range(rows[max(0, j-20):break_index+3])
                if "OB" in str(result.get("kind", "")):
                    result["ob_score"] = next((z[4] for z in zones if "OB" in z[0] and len(z) > 4), 0)
                    result["ob_tested"] = tested
                    result["ob_freshness"] = ob_freshness
                    result["ob_size_atr"] = round(zone_size_atr, 2)
                if "FVG" in str(result.get("kind", "")):
                    result["fvg_score"] = next((z[4] for z in zones if "FVG" in z[0] and len(z) > 4), 0)
                    result["fvg_filled"] = filled
                    result["fvg_freshness"] = freshness
                    result["fvg_in_ob"] = overlaps_ob
                # Мягкий VWAP-фильтр для SMC (штраф вместо блокировки)
                vwap_val = vwap(a[-96:]) if len(a) >= 96 else None
                if vwap_val:
                    result["vwap_aligned"] = (d == 1 and a[-1].c > vwap_val) or (d == -1 and a[-1].c < vwap_val)
                    if not result["vwap_aligned"]:
                        result["vwap_penalty"] = 6  # штраф в score
            return result
    return None

# TrendPullback
def pullback_setup(rows, d):
    if len(rows) < 55:
        return None
    distance = atr(rows)
    if distance <= 0:
        return None
    closes = [x.c for x in rows]
    # Улучшенный фильтр тренда: EMA20 vs EMA50
    ema20 = ema_values(closes, 20)
    ema50 = ema_values(closes, 50)
    if d == 1 and ema20[-1] <= ema50[-1]:
        return None
    if d == -1 and ema20[-1] >= ema50[-1]:
        return None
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
            if not (bar.l <= level + 0.1 * distance and bar.h >= level - 0.1 * distance):
                continue
            adverse = edge(bar, -d)
            if d * (adverse - level) < -0.6 * distance:
                continue
            if not (d * (bar.c - bar.o) < 0 or d * (bar.c - rows[i - 1].c) < 0):
                continue
            if any(d * (rows[k].c - curve[k]) < -0.4 * distance for k in range(i, len(rows))):
                continue
            extreme = min(x.l for x in rows[i:]) if d == 1 else max(x.h for x in rows[i:])
            return {
                "anchor": extreme, "ema": length, "ema_level": level,
                "touch_time": iso(bar.t), "reversal_time": iso(last.t),
            }
    return None

# Breakout
def breakout_setup(rows, d):
    """Улучшенный Breakout: пробой + удержание + ретест + объём."""
    if len(rows) < 40:
        return None
    distance = atr(rows)
    if distance <= 0:
        return None
    points = pivots(rows, d)
    for i in range(len(rows) - 3, len(rows) - 14, -1):
        confirmed = [k for k in points if k + 2 < i]
        if not confirmed:
            continue
        pivot_index = confirmed[-1]
        level = edge(rows[pivot_index], d)
        # До пробоя цена не должна была закрываться за уровнем
        if any(d * (x.c - level) > 0 for x in rows[pivot_index + 1:i]):
            continue
        # Сила пробоя
        if d * (rows[i].c - level) < 0.15 * distance:
            continue
        # Объём на пробое
        if volume_ratio(rows, i) < 1.3:
            continue
        after = rows[i + 1:]
        if len(after) < 2:
            continue
        # Не должно быть глубокого возврата за уровень
        if any(d * (edge(x, -d) - level) < -0.4 * distance for x in after):
            continue
        if any(d * (x.c - level) < -0.1 * distance for x in after):
            continue
        # Ретест уровня
        retests = [
            x for x in after[:-1]
            if abs(edge(x, -d) - level) <= 0.4 * distance and d * (x.c - level) > 0
        ]
        if not retests:
            continue
        last = rows[-1]
        # Подтверждение продолжения
        if not (d * (last.c - last.o) > 0 and d * (last.c - edge(rows[-2], d)) > 0 and d * (last.c - level) > 0):
            continue
        # Не слишком далеко от уровня
        if abs(last.c - level) > 2.0 * distance:
            continue
        anchor = min(x.l for x in after) if d == 1 else max(x.h for x in after)
        return {
            "anchor": anchor, "break_level": level,
            "break_time": iso(rows[i].t),
            "retest_time": iso(retests[-1].t),
            "break_volume": round(volume_ratio(rows, i), 3),
            "quality": "confirmed_retest",
            "vp_fixed": volume_profile_fixed_range(rows[max(0, i-30):i+5]),
        }
    return None

# ============================================================
# КОНТЕКСТ И ПОИСК СЕТАПОВ
# ============================================================

def returns(rows):
    return {b.t: b.c / a.c - 1 for a, b in zip(rows[-31:], rows[-30:])} if len(rows) >= 31 else {}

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
    result = {"ts": ts, "fear_greed": None, "btc_dominance": None}
    try:
        data = http_json("GET", "https://api.alternative.me/fng/", params={"limit": 1}, attempts=1, timeout=8)
        fg = int(data["data"][0]["value"])
        if 0 <= fg <= 100:
            result["fear_greed"] = fg
    except Exception:
        pass
    try:
        data = http_json("GET", "https://api.coingecko.com/api/v3/global", attempts=1, timeout=8)
        value = number(data["data"]["market_cap_percentage"]["btc"])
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
    atr_info = atr_analysis(a)
    atr15 = atr_info["atr"]
    require(atr15 > 0, f"{sym}: отсутствует волатильность")
    trends = {
        tf: bias(frames[tf], 2 if tf in ("1M", "1w", "12h", "6h") else 3)
        for tf in TF
    }
    btc_day = bias(btc["1d"])
    btc_four = bias(btc["4h"])
    btc_bias = btc_day if btc_day == btc_four else 0
    btc_1h = price_change(btc["1h"])
    btc_4h = price_change(btc["4h"])
    change1 = price_change(h)
    change4 = price_change(f)
    rs1 = change1 - btc_1h if change1 is not None and btc_1h is not None else None
    rs4 = change4 - btc_4h if change4 is not None and btc_4h is not None else None
    current_adx, di_plus, di_minus, adx_slope = adx(a)
    bb = bb_width(a)
    bb_full = bollinger_bands(a)

    ema50 = ema(a, 50)
    mean_range = average(true_ranges(a)[-50:])
    volatility = atr15 / mean_range if mean_range else 1.0
    # Нормализованный ATR в процентах (лучше отражает волатильность)
    atr_pct = (atr15 / price * 100) if price > 0 else 0.0
    # Классификация тренда по ADX + направлению DI+/DI-
    # + фильтрация ложных сигналов
    di_diff = abs(di_plus - di_minus)
    di_direction = 1 if di_plus > di_minus else -1 if di_minus > di_plus else 0
    # Фильтр: минимальная разница DI и минимальный ADX для подтверждения
    strong_di = di_diff >= 8.0
    moderate_di = di_diff >= 4.0

    if volatility > 2.2 or atr_pct > 3.5:
        regime = "high_volatility"
    elif current_adx >= 26 and di_direction == 1 and strong_di:
        regime = "strong_trend_up"
    elif current_adx >= 26 and di_direction == -1 and strong_di:
        regime = "strong_trend_down"
    elif current_adx >= 20 and di_direction == 1 and moderate_di:
        regime = "trending_up"
    elif current_adx >= 20 and di_direction == -1 and moderate_di:
        regime = "trending_down"
    elif bb < 0.80 or atr_pct < 0.8:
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
    fib_near = bool(fib and fib[0] - atr15 <= price <= fib[1] + atr15)
    weekly_rows = [x for x in h if x.t - H >= week_start]
    context = {
        "symbol": sym, "asof_utc": iso(ts), "bar_ts": a[-1].t, "price": price,
        "atr_15m": atr15, "atr_pct": atr_info["atr_pct"], "atr_percentile": atr_info["percentile"], "atr_slope": atr_info["slope"], "bias": trends,
        "bull_count": list(trends.values()).count(1),
        "bear_count": list(trends.values()).count(-1),
        "regime": regime, "regime_desc": regime_description(regime), "suitable_strategies": regime_suitable_strategies(regime), "session": session_name(ts),
        "microstructure": {},  # заполняется после получения market data
        "adx_15m": current_adx, "di_plus": di_plus, "di_minus": di_minus, "di_diff": round(di_diff, 2), "adx_slope": adx_slope, "bb_width_ratio": bb, "bb": bb_full,
        "volatility_ratio": round(volatility, 3),
        "atr_pct": round(atr_pct, 3),
        "vol_ratio_15m": round(volume_ratio(a), 4),
        "ema20_15m": ema(a, 20), "ema50_15m": ema50,
        "ema20_1h": ema(h, 20), "ema50_1h": ema(h, 50),
        "rsi_15m": round(rsi_values(a)[-1], 2),
        "rsi_1h": round(rsi_values(h)[-1], 2), "rsi_macd": rsi_macd_analysis(a, h),
        "div_1h": divergence(h), "div_4h": divergence(f),
        "macd_15m": macd(a), "macd_1h": macd(h),
        "vwap24": vwap(a[-96:]), "weekly_vwap": vwap(weekly_rows), "vwap_analysis": vwap_analysis(price, vwap(a[-96:]), atr15),
        "profile": volume_profile(h),
        "poc_analysis": analyze_poc(volume_profile(h), price, atr15), "vpoc_vah": vpoc_vah_analysis(analyze_poc(volume_profile(h), price, atr15), 0),
        "vp_delta": volume_profile_delta(h),
        "vp_nodes": volume_nodes(volume_profile(h)), "hvn_lvn": hvn_lvn_analysis(volume_profile(h), price),
        "vpvr": volume_profile_visible_range(a, lookback=96),
        "vp_mtf": multi_tf_volume_profile(frames, price, atr15),
        "daily_open": opening(day_start), "weekly_open": opening(week_start),
        "session_levels": session_levels(a, ts),
        "fib": fib, "fib_near": fib_near,
        "btc_bias": btc_bias, "btc_ret_1h_pct": btc_1h, "btc_ret_4h_pct": btc_4h,
        "change_1h_pct": change1,
        "rs_1h": round(rs1, 3) if rs1 is not None else None,
        "rs_4h": round(rs4, 3) if rs4 is not None else None,
        "btc_corr": correlation(returns(a), returns(btc["15m"])),
        "fear_greed": mood.get("fear_greed"), "btc_dominance": mood.get("btc_dominance"),
        "displacement_15m": recent_displacement(a),
        "displacement_1h": recent_displacement(h),
        "candle_patterns": {
            "15m": detect_candle_patterns(a),
            "1h": detect_candle_patterns(h),
            "4h": detect_candle_patterns(f),
        },
        "ltf": {side_name(d): ltf_confirmation(a, h, d) for d in (1, -1)},
        "ltf_5m": {side_name(d): ltf_confirmation(frames.get("5m", a), h, d) for d in (1, -1)},
        "idm": {side_name(d): inducement(a, price, atr15, d) for d in (1, -1)},
        "pools": {"buy": pools(a, -1) + pools(h, -1), "sell": pools(a, 1) + pools(h, 1)},
        "cycles": {tf: cycle_structure(frames[tf]) for tf in ("4h", "6h", "12h", "1d")},
        "last_15m": [
            {"open": b.o, "high": b.h, "low": b.l, "close": b.c, "volume": b.v}
            for b in a[-8:]
        ],
        "liquidations": None,
    }
    return context


def _cycle_valid(model, d, trends, cycles, c, lt):
    """Проверяет все обязательные условия CycleSync. Возвращает причину отказа или None."""
    if model.get("d") != d:
        return None
    if model["body_ratio"] < C.CYCLE_MIN_BODY:
        return "BLOCKED_CYCLE_BODY"
    if model["tail_ratio"] > C.CYCLE_MAX_TAIL:
        return "BLOCKED_CYCLE_TAIL"
    if model["sweep_atr"] < C.CYCLE_MIN_SWEEP_ATR:
        return "BLOCKED_CYCLE_SHALLOW_SWEEP"
    if model["vol_c2"] < C.CYCLE_MIN_SWEEP_VOL:
        return "BLOCKED_CYCLE_VOLUME"
    sync = (
        trends["12h"] == d or trends["1d"] == d
        or cycles["12h"].get("d") == d or cycles["1d"].get("d") == d
    )
    if not sync:
        return "BLOCKED_CYCLE_NO_SYNC"
    if c["displacement_15m"] == -d or lt["score"] < 2:
        return "BLOCKED_CYCLE_LTF"
    return "OK"


# ============================================================
# НОВАЯ СТРАТЕГИЯ: Session Range Breakout
# ============================================================

def session_range_breakout(frames, d, atr15):
    """Пробой диапазона азиатской сессии + Volume Profile Fixed Range."""
    rows_15m = frames.get("15m", [])
    if len(rows_15m) < 50:
        return None
    last = rows_15m[-1]
    last_open = last.t - Q
    day = last_open // DAY * DAY
    # Пока Азия не закрыта, берём уже завершённую сессию предыдущих суток.
    if last_open % DAY < 8 * H:
        day -= DAY
    asian_bars = [bar for bar in rows_15m if day <= bar.t - Q < day + 8 * H]
    if len(asian_bars) < 8:
        return None
    asian_high = max(bar.h for bar in asian_bars)
    asian_low = min(bar.l for bar in asian_bars)
    range_size = asian_high - asian_low
    if range_size < 0.4 * atr15:
        return None
    # Volume Profile Fixed Range по азиатской сессии
    vp_fixed = volume_profile_fixed_range(asian_bars, asian_low, asian_high)
    last = rows_15m[-1]
    result = None
    if d == 1 and last.c > asian_high and last.c - asian_high > 0.08 * atr15:
        result = {
            "anchor": asian_low,
            "level": asian_high,
            "range": range_size,
            "type": "asian_breakout",
            "vp_fixed": vp_fixed,
        }
    elif d == -1 and last.c < asian_low and asian_low - last.c > 0.08 * atr15:
        result = {
            "anchor": asian_high,
            "level": asian_low,
            "range": range_size,
            "type": "asian_breakout",
            "vp_fixed": vp_fixed,
        }
    # Дополнительный фильтр: если POC Fixed Range сильно против направления — пропускаем
    if result and vp_fixed:
        poc = vp_fixed.get("poc")
        if poc and d == 1 and last.c < poc:
            return None
        if poc and d == -1 and last.c > poc:
            return None
    return result


# ============================================================
# СТРАТЕГИЯ: Squeeze Breakout
# ============================================================

def squeeze_setup(frames, d, c):
    """Пробой после сжатия Bollinger Bands.

    Вход только когда сжатие сгорает: недавно полосы были узкими и уже
    расширяются, два закрытия за полосой, объём, 1h, ADX и MACD в сторону
    сделки. Далеко за полосой (больше 0.5 ATR) не входим.
    """
    bb = c.get("bb")
    if not bb or c.get("regime") != "squeeze":
        return None
    rows = frames.get("15m", [])
    if len(rows) < 40:
        return None
    if c.get("atr_pct", 1) > 1.5:
        return None
    if c.get("vol_ratio_15m", 0) < 1.5:
        return None
    if (c.get("bias") or {}).get("1h") != d:
        return None
    if (c.get("adx_slope") or 0) <= 0:
        return None
    need = "bullish" if d == 1 else "bearish"
    if ((c.get("rsi_macd") or {}).get("macd_15m_dir")) != need:
        return None
    atr15 = c.get("atr_15m") or 0
    if atr15 <= 0:
        return None

    closes = [x.c for x in rows]

    def bands(end):
        sub = closes[end - 20:end]
        mid = average(sub)
        if mid <= 0:
            return None
        std = statistics.pstdev(sub)
        upper = mid + 2 * std
        lower = mid - 2 * std
        return lower, upper, (upper - lower) / mid

    n = len(closes)
    series = []
    for end in range(n - 6, n + 1):
        item = bands(end)
        if item is None:
            return None
        series.append(item)
    if min(item[2] for item in series[:-1]) > 0.04:
        return None
    if series[-1][2] <= series[-3][2]:
        return None

    lower, upper, width = series[-1]
    prev_lower, prev_upper, _prev_width = series[-2]
    band = upper - lower
    if band <= 0:
        return None
    last, prev = rows[-1], rows[-2]
    if d == 1:
        beyond = last.c - upper
        if not (last.c > upper and prev.c > prev_upper and beyond > 0.05 * band):
            return None
        if beyond > 0.5 * atr15:
            return None
        anchor, level = lower, upper
    else:
        beyond = lower - last.c
        if not (last.c < lower and prev.c < prev_lower and beyond > 0.05 * band):
            return None
        if beyond > 0.5 * atr15:
            return None
        anchor, level = upper, lower
    return {
        "anchor": anchor,
        "level": level,
        "width": round(width, 4),
        "percent_b": bb.get("percent_b"),
        "type": "squeeze_breakout",
    }

def find_setups(c, frames):
    result = []
    reasons = []

    def add(strategy, tf, d, entry, anchor, buffer, evidence):
        result.append({
            "strategy": strategy, "tf": tf, "d": d, "entry": entry,
            "anchor": anchor, "buffer": buffer, "evidence": evidence,
        })

    price = c["price"]
    atr15 = c["atr_15m"]
    for d in (1, -1):
        action = side_name(d)
        lt = c["ltf"][action]
        trends = c["bias"]
        # Sweep3Candle до жёсткого фильтра 4h: свип часто идёт против 4h.
        # 6h проверяется, если на 4h свип есть, но 5m не подтвердил.
        for htf in ("4h", "6h"):
            htf_rows = frames.get(htf, [])
            sweep = liquidity_sweep_3candle(htf_rows, d)
            if not sweep:
                continue
            lt5 = c.get("ltf_5m", {}).get(action, {})
            if lt5.get("score", 0) >= 1:
                add("Sweep3Candle", htf, d, sweep["entry"], sweep["sl"], 0, sweep)
                break
            reasons.append("WAIT_LTF_5M_SWEEP")
        if trends["4h"] == -d:
            reasons.append("BLOCKED_4H")
            continue
        if not lt["body"] or lt["score"] < 2:
            reasons.append("WAIT_LTF")
            continue
        for tf in ("15m", "1h"):
            rows = frames[tf]
            if lt["micro_bos"]:
                smc = smc_setup(rows, frames["15m"], d, atr15)
                if smc and smc_4h_bias(frames, d):
                    add("SMC", tf, d, price, smc["anchor"], atr15 * 0.25, smc)
                elif smc and not smc_4h_bias(frames, d):
                    reasons.append("SMC_4H_CONFLICT")
            # Адаптивный выбор стратегии по режиму рынка
            regime = c["regime"]
            trending = regime in (
                ("trending_up", "strong_trend_up") if d == 1 else ("trending_down", "strong_trend_down")
            )

            # TrendPullback — предпочтителен в тренде
            if trending and (trends["4h"] == d or trends["1d"] == d):
                pullback = pullback_setup(rows, d)
                if pullback:
                    add("TrendPullback", tf, d, price, pullback["anchor"], atr15 * 0.3, pullback)
                else:
                    reasons.append("WAIT_PULLBACK_REACTION")

            # Breakout — в тренде и при высокой волатильности
            if regime not in ("ranging", "squeeze") and c["vol_ratio_15m"] > 1.5 and lt["micro_bos"]:
                breakout = breakout_setup(rows, d)
                if breakout:
                    add("Breakout", tf, d, price, breakout["anchor"], atr15 * 0.25, breakout)
                else:
                    reasons.append("WAIT_BREAKOUT_RETEST")

            # Session Range Breakout — в ranging / squeeze
            if regime in ("ranging", "squeeze") and tf == "15m":
                session_bo = session_range_breakout(frames, d, atr15)
                if session_bo:
                    add("SessionBreakout", tf, d, price, session_bo["anchor"], atr15 * 0.2, session_bo)
            # Squeeze Breakout — только в режиме squeeze
            if regime == "squeeze" and tf == "15m":
                sq = squeeze_setup(frames, d, c)
                if sq:
                    add("Squeeze", tf, d, price, sq["anchor"], atr15 * 0.15, sq)
        cycles = c["cycles"]
        for tf in ("4h", "6h"):
            model = cycles[tf]
            lt5 = c.get("ltf_5m", {}).get(action, {})
            status = _cycle_valid(model, d, trends, cycles, c, lt5)
            if status is None:
                continue
            if status != "OK":
                reasons.append(status)
                continue
            entry = min((model["c3_close"], model["c3_mid"]), key=lambda x: abs(price - x))
            c3_extreme = model["c3_high"] if d == 1 else model["c3_low"]
            if d * (price - c3_extreme) > 0.5 * model["atr"]:
                reasons.append("BLOCKED_CYCLE_LATE")
                continue
            anchor = model["c2_low"] if d == 1 else model["c2_high"]
            add("CycleSync", tf, d, entry, anchor, 0.2 * model["atr"], model)
    # Фильтр по одной стратегии (если задан --strategy)
    if getattr(C, "ONLY_STRATEGY", None):
        result = [s for s in result if s.get("strategy") == C.ONLY_STRATEGY]
    return result, reasons

# ============================================================
# ОЦЕНКА И ПЛАН
# ============================================================

def rule_score(c, setup):
    d = setup["d"]
    action = side_name(d)
    trends = c["bias"]
    score = 46
    score += {"SMC": 15, "TrendPullback": 9, "Breakout": 11, "CycleSync": 13, "Sweep3Candle": 12, "SessionBreakout": 10, "Squeeze": 12}[setup["strategy"]]
    score += min(12, 2 * list(trends.values()).count(d))
    score += 7 if trends["4h"] == d else 0
    score += 5 if trends["1d"] == d else 0
    score += c["ltf"][action]["score"] * 3
    if c["displacement_15m"] == d:
        score += 5
    rm = c.get("rsi_macd") or {}
    if rm.get("macd_15m_dir") == ("bullish" if d == 1 else "bearish"):
        score += 2
    if rm.get("rsi_15m_zone") == ("oversold" if d == 1 else "overbought"):
        score += 3
    if c["displacement_1h"] == d:
        score += 3
    if c["vol_ratio_15m"] >= 1.5:
        score += 4
    va = c.get("volume_analysis") or {}
    if va.get("spike"):
        score += 3
    if va.get("trend") == "rising" and setup["d"] == 1:
        score += 2
    elif va.get("trend") == "rising" and setup["d"] == -1:
        score += 1
    if c["fib_near"] and trends["1h"] == d:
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
    if setup["strategy"] == "Sweep3Candle" and trends["4h"] == -d:
        score -= 4
    if setup["strategy"] == "SMC" and c["idm"][action]["unswept"]:
        score -= 8
    if setup["strategy"] == "SMC" and setup.get("evidence", {}).get("vwap_penalty"):
        score -= setup["evidence"]["vwap_penalty"]
    if setup.get("evidence", {}).get("fvg_freshness", 0) >= 2:
        score += 2
    if setup.get("evidence", {}).get("fvg_in_ob"):
        score += 3
    if setup.get("evidence", {}).get("ob_freshness", 0) >= 2:
        score += 2
    score += regime_strategy_match(c.get("regime", ""), setup.get("strategy", ""))
    of = order_flow_analysis(c.get("market", {}), setup["d"])
    if of["aligned"] and of["strength"] > 0.2:
        score += 4
    vel = c.get("imbalance_velocity") or 0
    if (setup["d"] == 1 and vel > 0.1) or (setup["d"] == -1 and vel < -0.1):
        score += 2
    elif of["aligned"]:
        score += 2
    if 0.3 <= setup.get("evidence", {}).get("ob_size_atr", 0) <= 1.5:
        score += 1
    if c["regime"] == "high_volatility":
        score -= 8
    vr = c.get("vol_regime")
    if vr == "extreme":
        score -= 6
    elif vr == "low" and setup["strategy"] in ("Breakout", "Squeeze"):
        score -= 3
    # Volume Profile scoring
    poc_a = c.get("poc_analysis") or {}
    if poc_a.get("interaction") == "at_poc" and poc_a.get("strength") == "strong":
        score += 4
    nodes = c.get("vp_nodes") or {}
    if nodes.get("hvn") and poc_a.get("interaction") == "at_poc":
        score += 3
    hl = c.get("hvn_lvn") or {}
    if hl.get("hvn_near") and d == 1:
        score += 2
    if hl.get("lvn_near"):
        score -= 1  # LVN — зона быстрого прохождения, меньше поддержки
    vp_d = c.get("vp_delta") or {}
    d = setup["d"]
    if vp_d.get("delta_pct", 0) * d > 5:
        score += 3
    elif vp_d.get("delta_pct", 0) * d < -5:
        score -= 4
    # VPOC + VAH
    vv = vpoc_vah_analysis(c.get("poc_analysis"), d)
    if vv["signal"] == "vah_resistance" and d == -1:
        score += 3
    elif vv["signal"] == "strong_vpoc":
        score += 3
    elif vv["signal"] == "above_vpoc_bullish" and d == 1:
        score += 2
    # Value Area (VAH + VAL)
    va = value_area_analysis(c.get("poc_analysis"), d)
    if va["signal"] == "at_support" and d == 1:
        score += 4
    elif va["signal"] == "at_resistance" and d == -1:
        score += 4
    elif va["signal"] == "inside_value":
        score += 1
    # VWAP
    va = c.get("vwap_analysis") or {}
    if va.get("position") == "above_vwap" and setup["d"] == 1:
        score += 2
    elif va.get("position") == "below_vwap" and setup["d"] == -1:
        score += 2
    # Совпадение POC на разных таймфреймах
    conf = poc_confluence(c.get("vp_mtf"), c.get("price", 0))
    if conf >= 2:
        score += 5
    elif conf == 1:
        score += 2
    # VAL interaction
    val_act = val_interaction(c.get("poc_analysis"), d)
    if val_act == "potential_support" and d == 1:
        score += 4
    elif val_act == "broken_support" and d == -1:
        score += 2
    elif val_act == "below_support" and d == 1:
        score -= 3
    # Свечные паттерны: бонус если совпали с направлением, штраф если против.
    pats = []
    for tf_name in ("15m", "1h", "4h"):
        pats.extend((c.get("candle_patterns") or {}).get(tf_name) or [])
    aligned = sum(1 for item in pats if item.get("d") == d)
    against = sum(1 for item in pats if item.get("d") == -d)
    if aligned:
        score += min(6, 2 * aligned)
    if against:
        score -= min(4, 2 * against)
    return max(0, min(100, int(score)))

def derivatives_penalty(c, row):
    md = c["market"]
    d = direction_of(row)
    oi = md.get("oi_1h_pct")
    change = c["change_1h_pct"]
    penalty = 0
    notes = []
    if (oi is not None and change is not None and abs(change) > 0.3
        and oi < -4 and d * change > 0):
        penalty += 12
        notes.append("SHORT_COVERING" if change > 0 else "LONG_LIQUIDATION")
        if oi < -8:
            rs = c.get("rs_4h")
            squeeze_confirmed = (
                c["displacement_15m"] == d and rs is not None
                and d * rs > 0 and (c["bias"]["4h"] == d or c["bias"]["6h"] == d)
            )
            gate(squeeze_confirmed, "BLOCKED_OI_COLLAPSE")
    if oi is not None and change is not None and oi > 8 and abs(change) > 0.2:
        penalty += 5 if d * change > 0 else 8
        notes.append("LONG_BUILDUP" if change > 0 else "SHORT_BUILDUP")
    rate = md.get("funding_rate")
    if md.get("funding_extreme") and rate is not None and d * rate > 0:
        raise Blocked("BLOCKED_FUNDING_EXTREME")
    if row["strategy"] == "CycleSync" and row["evidence"].get("fake_bos"):
        penalty += C.CYCLE_FAKE_BOS_PENALTY
        notes.append("FAKE_BOS")
    return penalty, notes

def grade(c, row):
    """Оценка сценария с Guard Clauses (ранние выходы при нарушении условий)."""
    d = direction_of(row)
    penalty, notes = derivatives_penalty(c, row)

    scores = [row["rule_score"]]
    if row.get("weak_score") is not None:
        scores.append(row["weak_score"])
    if row.get("strong_score") is not None:
        scores.append(row["strong_score"])
    raw = min(scores)
    score = max(0, raw - penalty)
    row.update({"raw_score": raw, "penalty": penalty, "score": score, "notes": " ".join(notes)})

    # Guard Clauses
    gate(row["rule_score"] >= C.RULE_SKIP_BELOW, "RULE_SKIP_LLM")
    gate(score >= C.MIN_SCORE, "BLOCKED_SCORE")

    trends = c["bias"]
    if row.get("strategy") != "Sweep3Candle":
        gate(trends["4h"] != -d, "BLOCKED_4H")

    if trends["1d"] == -d:
        aligned = all(trends[tf] == d for tf in ("12h", "6h", "4h", "1h"))
        gate(aligned and score >= 85, "BLOCKED_1D")

    rs4 = c.get("rs_4h")
    btc1 = c.get("btc_ret_1h_pct")
    btc4 = c.get("btc_ret_4h_pct")

    if C.REQUIRE_MARKET_DATA:
        gate(rs4 is not None and btc1 is not None and btc4 is not None, "BLOCKED_BTC_DATA")

    if rs4 is not None:
        gate(d * rs4 >= -C.RS_BLOCK_THRESHOLD, "BLOCKED_RS_BTC")

    if btc1 is not None and C.BTC_CASCADE_PCT > 0:
        gate(d * btc1 > -C.BTC_CASCADE_PCT, "BLOCKED_BTC_CASCADE")

    # Squeeze не освобождается порогом 85: BTC и дивергенция 4h всегда.
    if row.get("strategy") == "Squeeze":
        gate(c["btc_bias"] != -d, "BLOCKED_BTC_TREND")
        gate(c["div_4h"] != -d, "BLOCKED_DIVERGENCE")
    # Остальные жёсткие фильтры только для score < 85
    if score >= 85:
        return row

    gate(not (trends["1M"] == -d and trends["1w"] == -d), "BLOCKED_MACRO")
    gate(list(trends.values()).count(-d) < 5, "BLOCKED_CONFLUENCE")
    gate(c["btc_bias"] != -d, "BLOCKED_BTC_TREND")
    gate(c["div_4h"] != -d, "BLOCKED_DIVERGENCE")

    fg = c.get("fear_greed")
    if fg is not None:
        gate(not ((d == 1 and fg >= 80) or (d == -1 and fg <= 20)), "BLOCKED_FEAR_GREED")

    if row["strategy"] == "SMC":
        gate(not c["idm"][row["action"]]["unswept"], "BLOCKED_IDM_UNSWEPT")

    # Защита от манипуляций. Штраф реально снижает score (повторный grade не удваивает его).
    manip = 0
    extra = []
    if is_obvious_level(c, row):
        manip += 6
        extra.append("OBVIOUS_LEVEL")
    if low_volume_risk(c):
        manip += 4
        extra.append("LOW_VOLUME")
    row["filter_penalty"] = manip
    if manip:
        score = max(0, score - manip)
        row["score"] = score
        row["notes"] = ((row.get("notes") or "") + " " + " ".join(extra)).strip()
        gate(score >= C.MIN_SCORE, "BLOCKED_SCORE")
    md = c.get("market") or {}
    if oi_manipulation_risk(md, row, c.get("change_1h_pct")):
        raise Blocked("BLOCKED_OI_MANIPULATION")
    # Оценка ликвидности
    liq = assess_liquidity(md, row, c)
    row["liquidity"] = liq
    if liq["risk"] == "high":
        gate(row.get("score", 0) >= 78, "BLOCKED_LOW_LIQUIDITY")
    # Дополнительная проверка для металлов
    if is_metal(row.get("symbol", "")) and not metal_liquidity_ok(md, row):
        gate(row.get("score", 0) >= 80, "BLOCKED_METAL_LIQUIDITY")
    # Фильтр по слишком тонкому стакану. None = стакана нет (backtest), не ноль.
    if md.get("depth") is not None and md["depth"] < 5000:
        gate(row.get("score", 0) >= 80, "BLOCKED_THIN_BOOK")
    # Volume Profile filter
    poc_a = c.get("poc_analysis") or {}
    d = direction_of(row)
    if poc_a.get("strength") == "strong" and poc_a.get("interaction") == "below_poc" and d == 1:
        gate(row.get("score", 0) >= 77, "BLOCKED_VP_STRONG_POC")
    if poc_a.get("strength") == "strong" and poc_a.get("interaction") == "above_poc" and d == -1:
        gate(row.get("score", 0) >= 77, "BLOCKED_VP_STRONG_POC")

    return row

def snap(value, step, direction=0):
    require(step > 0, "Некорректный шаг цены")
    if direction > 0:
        rounding = ROUND_CEILING
    elif direction < 0:
        rounding = ROUND_FLOOR
    else:
        rounding = ROUND_HALF_UP
    decimal_step = Decimal(str(step))
    units = (Decimal(str(value)) / decimal_step).to_integral_value(rounding=rounding)
    return float(units * decimal_step)

def calculate_position(entry, stop, meta):
    distance = abs(entry - stop)
    gate(entry > 0 and stop > 0 and distance > 0, "BLOCKED_INVALID_RISK")
    gate(C.LEVERAGE <= meta["max_leverage"], "BLOCKED_LEVERAGE")
    costs = (C.FEE_PCT_PER_SIDE + C.SLIPPAGE_PCT) / 100
    estimated_loss_per_unit = distance + costs * (entry + stop)
    risk_budget = C.ACCOUNT_SIZE * C.RISK_PER_TRADE_PCT / 100
    quantity = min(
        risk_budget / estimated_loss_per_unit,
        C.ACCOUNT_SIZE * C.LEVERAGE / entry,
        meta["max_qty"],
    )
    double_step = float(Decimal(str(meta["step"])) * 2)
    quantity = snap(quantity, double_step, -1)
    gate(quantity > 0 and quantity / 2 >= meta["min_qty"], "BLOCKED_MIN_QUANTITY")
    gate(quantity / 2 * min(entry, stop) >= meta["min_notional"], "BLOCKED_MIN_NOTIONAL")
    risk_net = quantity * estimated_loss_per_unit
    gate(risk_net <= risk_budget + 1e-8, "BLOCKED_POSITION_RISK")
    return {
        "qty": quantity, "notional": quantity * entry,
        "margin": quantity * entry / C.LEVERAGE,
        "risk_gross_usdt": quantity * distance,
        "risk_usdt": risk_net,
        "fee_pct": C.FEE_PCT_PER_SIDE,
        "slippage_pct": C.SLIPPAGE_PCT,
    }

def construct_plan(c, setup, meta):
    """Формирование торгового плана. Использует Guard Clauses."""
    d = setup["d"]
    action = side_name(d)
    tick = meta["tick"]

    # Guard: вход
    entry = snap(setup["entry"], tick)
    gate(entry > 0, "BLOCKED_BAD_ENTRY")

    atr15 = c["atr_15m"]
    is_sweep = setup["strategy"] == "Sweep3Candle"
    min_distance = 0 if is_sweep else max(1.2 * atr15, entry * C.MIN_STOP_PCT / 100)
    structural_stop = setup["anchor"] - d * setup["buffer"]
    if is_sweep:
        stop = structural_stop
    else:
        stop = d * min(d * structural_stop, d * entry - min_distance)
    original_stop = stop

    # Jitter (опционально). Для Sweep3 стоп остаётся на фитиле C1.
    if C.STOP_JITTER_ATR > 0 and not is_sweep:
        seed = f"{c['symbol']}:{c['bar_ts']}:{action}:{setup['strategy']}"
        jitter = random.Random(seed).uniform(0, C.STOP_JITTER_ATR) * atr15
        stop -= d * jitter

    # Сдвиг от ликвидности
    buffer = 0.35 * atr15
    liquidity_levels = sorted(c["pools"][action], reverse=d == 1)
    for level in liquidity_levels:
        if d * (entry - level) > 0 and abs(stop - level) <= buffer:
            stop = d * min(d * stop, d * level - buffer)

    stop = snap(stop, tick, -d)

    # Guard Clauses: стоп
    gate(stop > 0 and d * (entry - stop) > 0, "BLOCKED_BAD_STOP")
    distance = abs(entry - stop)
    stop_pct = distance / entry * 100
    if not is_sweep:
        gate(distance + entry * 1e-12 >= min_distance, "BLOCKED_STOP_TOO_TIGHT")
    gate(stop_pct <= C.MAX_STOP_PCT + 1e-10, "BLOCKED_STOP_TOO_WIDE")

    # Цели. Sweep3Candle: TP1 — противоположный фитиль первой свечи
    # (long = high C1, short = low C1). TP2 — то же расстояние дальше.
    evidence = setup.get("evidence") or {}
    sweep_tp = None
    if setup["strategy"] == "Sweep3Candle":
        sweep_tp = evidence.get("tp")
        if sweep_tp is None:
            sweep_tp = evidence.get("c1_high") if d == 1 else evidence.get("c1_low")
    if sweep_tp is not None:
        tp1 = snap(float(sweep_tp), tick, d)
        gate(d * (tp1 - entry) > 0, "BLOCKED_SWEEP_TP")
        span = abs(tp1 - entry)
        tp2 = snap(entry + d * span * 2, tick, d)
        if d * (tp2 - tp1) <= 0:
            tp2 = snap(tp1 + d * tick, tick, d)
    else:
        tp1 = snap(entry + d * C.MIN_RR * distance, tick, d)
        tp2 = snap(entry + d * (C.MIN_RR + 1.5) * distance, tick, d)

    # Guard: уровни
    gate(
        min(entry, stop, tp1, tp2) > 0
        and d * stop < d * entry < d * tp1 < d * tp2,
        "BLOCKED_INVALID_LEVELS",
    )
    rr = abs(tp1 - entry) / distance
    if sweep_tp is None:
        gate(rr + 1e-10 >= C.MIN_RR, "BLOCKED_RR_LOW")

    # Позиция и итог
    position = calculate_position(entry, stop, meta)
    costs = (C.FEE_PCT_PER_SIDE + C.SLIPPAGE_PCT) / 100
    rr_net = (
        (abs(tp1 - entry) - costs * (entry + tp1))
        / (distance + costs * (entry + stop))
    )

    row = {
        "symbol": c["symbol"], "action": action, "strategy": setup["strategy"],
        "tf": setup["tf"], "entry": entry, "stop": stop, "tp1": tp1, "tp2": tp2,
        "rr": rr, "rr_net": rr_net, "stop_pct": stop_pct,
        "stop_adjusted": stop != original_stop, "bar_ts": c["bar_ts"],
        "regime": c["regime"], "session": c["session"],
        "evidence": setup["evidence"], "rule_score": max(0, rule_score(c, setup) - setup.get("filter_penalty", 0)),
        "weak_score": None, "strong_score": None, "strong_confirmed": False,
        "source": "rules", "reason": "Программные условия подтверждены.",
        "rs_1h": c["rs_1h"], "rs_4h": c["rs_4h"],
        "entry_expiry_hours": C.ENTRY_EXPIRY_HOURS,
        "time_stop_hours": C.TIME_STOP_HOURS,
        **position,
    }
    return row

# ============================================================
# LLM
# ============================================================

def model_payload(c, row):
    plan_keys = (
        "symbol", "action", "strategy", "tf", "entry", "stop",
        "tp1", "tp2", "rr", "rr_net", "stop_pct", "evidence",
    )
    return {
        "market_context": c,
        "proposed_plan": {k: row[k] for k in plan_keys},
    }

def ask_model(payload, strong=False):
    model = C.LLM_MODEL_STRONG if strong else C.LLM_MODEL
    timeout = C.STRONG_TIMEOUT_S if strong else C.LLM_TIMEOUT_S
    max_tokens = C.STRONG_MAX_TOKENS if strong else C.LLM_MAX_TOKENS
    prompt = f"""
Ты независимый аналитик рынка криптовалютных USDT perpetual.
Твоя задача — проверить подготовленный Python торговый сценарий. Это модельный анализ без выставления реальных ордеров.
Проверь структуру, ликвидность, тренд, импульс, объём, волатильность, корреляцию с BTC, относительную силу, funding, OI, положение цены и достижимость целей.
Код направления: 1 — bullish, -1 — bearish, 0 — neutral.
Стратегии: SMC — последовательный sweep, displacement, BOS/CHoCH, подтверждённая FVG или OB, возврат и подтверждение 15m.
TrendPullback — направленный тренд, откат к EMA20/50, реакция и продолжение движения.
Breakout — пробой уровня, удержание, ограниченный ретест, продолжение движения.
CycleSync — трёхсвечная модель 4h/6h, подтверждение старшего ТФ, контроль глубины sweep, объёма C2, тела и теней C3.
Не изменяй предложенные цены, направление и стратегию. Если сценарий недостаточно качественный, выбери wait. Не предлагай противоположную сделку.
BUY: TP1 выше входа минимум на {C.MIN_RR} расстояния стопа.
SELL: TP1 ниже входа минимум на {C.MIN_RR} расстояния стопа.
Недоступные данные не считай подтверждением. Выборка ликвидаций — короткое наблюдение, а не статистика за сутки. Не вычитай числовые штрафы Python повторно.
Score — целое число от 0 до 100. Это оценка качества условий, а не вероятность прибыли.
Верни только JSON:
{{"action":"buy","strategy":"SMC","score":80,"reason":"Краткая причина на русском"}}
Или:
{{"action":"wait","strategy":"wait","score":50,"reason":"Причина отказа"}}
""".strip()
    body = {
        "model": model,
        "max_tokens": max_tokens,
        "messages": [
            {"role": "system", "content": prompt},
            {"role": "user", "content": json.dumps(payload, ensure_ascii=False, allow_nan=False)},
        ],
    }
    if "reasoner" not in model.lower():
        body["temperature"] = 0.1
        body["response_format"] = {"type": "json_object"}
    data = http_json(
        "POST", C.LLM_URL, body=body,
        headers={"Authorization": "Bearer " + C.LLM_API_KEY},
        timeout=timeout, attempts=C.LLM_RETRY_ATTEMPTS,
    )
    try:
        choice = data["choices"][0]
        require(choice.get("finish_reason") in (None, "stop"), "Незавершённый ответ модели")
        content = choice["message"]["content"]
        require(isinstance(content, str), "Нет текста ответа модели")
        content = content.strip()
        if content.startswith("```"):
            content = re.sub(r"^```(?:json)?\s*|\s*```$", "", content, flags=re.IGNORECASE)
        result = json.loads(content)
    except (KeyError, IndexError, TypeError, ValueError):
        raise BotError("Некорректный JSON модели") from None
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
    score_key = "strong_score" if strong else "weak_score"
    row[score_key] = verdict["score"]
    reason = " ".join(str(verdict.get("reason") or "").split())[:350]
    if verdict["action"] == "wait":
        row["reason"] = reason
        row["score"] = min(row.get("score", 100), verdict["score"])
        raise Blocked(prefix + "_WAIT")
    gate(
        verdict["action"] == row["action"] and verdict.get("strategy") == row["strategy"],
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
    gate(budget["weak"] < C.LLM_MAX_PER_RUN, "BLOCKED_LLM_LIMIT")
    if C.REQUIRE_STRONG_CONFIRM:
        gate(budget["strong"] < C.STRONG_MAX_PER_RUN, "BLOCKED_STRONG_LIMIT")
    payload = model_payload(c, row)
    budget["weak"] += 1
    try:
        first = ask_model(payload, strong=False)
    except TemporaryError:
        if C.FALLBACK_RULE and not C.REQUIRE_STRONG_CONFIRM:
            row["source"] = "rule_fallback"
            row["reason"] = "Резервная программная оценка. Основная модель временно недоступна."
            return
        raise
    apply_verdict(row, first, strong=False)
    grade(c, row)
    if not C.REQUIRE_STRONG_CONFIRM:
        return
    gate(now() < row["bar_ts"] + Q, "BLOCKED_STALE_CANDLE")
    budget["strong"] += 1
    second = ask_model(payload, strong=True)
    apply_verdict(row, second, strong=True)
    grade(c, row)

# ============================================================
# СОСТОЯНИЕ И ФАЙЛЫ
# ============================================================

LOG_FIELDS = (
    "ts_utc symbol status strategy action tf entry stop tp1 tp2 rr rr_net stop_pct "
    "rule_score raw_score penalty score weak_score strong_score strong_confirmed source "
    "regime session qty notional margin risk_usdt rs_1h rs_4h funding oi_30m oi_1h "
    "book_imbalance liq_imbalance reason"
).split()

RESULT_FIELDS = (
    "ts_sent ts_entry ts_closed symbol strategy action tf session regime score entry stop "
    "tp1 tp2 qty result tp1_hit hours_to_result mfe_pct mae_pct gross_r costs_r funding_r "
    "net_r net_usdt funding_usdt"
).split()

def initial_state(mode):
    return {
        "schema": SCHEMA, "exchange": "bybit_linear_usdt", "mode": mode,
        "open": {}, "closed": [], "last_signals": {}, "last_stops": {},
        "daily_counts": {}, "paused": False, "kill": None, "stop_ack_ts": 0,
        "last_bar": 0, "tg_offset": 0, "last_run": None, "last_backup": None,
        "last_heartbeat": None, "near": {}, "last_near_alert": {},
        "consecutive_failures": 0, "failure_alert_at": 0, "recent": [],
        "pending": None, "mood": {},
    }

def load_state(mode):
    path = C.data / "state.json"
    if not path.exists():
        leftovers = ("state.tmp", "results_log.csv", "signals_log.csv")
        if any((C.data / name).exists() for name in leftovers):
            raise BotError("Обнаружены журналы без state.json. Необходимо проверить резервную копию.")
        return initial_state(mode)
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (ValueError, OSError):
        raise BotError("Не удалось прочитать state.json. Автоматического сброса не будет.") from None
    require(
        isinstance(state, dict) and state.get("schema") == SCHEMA
        and state.get("exchange") == "bybit_linear_usdt" and state.get("mode") == mode,
        "Несовместимое состояние. Проверьте DATA_DIR. Не смешивайте старые версии и режимы.",
    )
    reference = initial_state(mode)
    for key, example in reference.items():
        require(key in state, f"Отсутствует поле состояния {key}")
        if example is not None:
            require(type(state[key]) is type(example), f"Некорректный тип поля {key}")
    for sym, position in state["open"].items():
        require(
            isinstance(position, dict) and position.get("symbol") == sym
            and position.get("action") in ("buy", "sell")
            and position.get("strategy") in STRATEGIES,
            "Повреждён открытый сигнал",
        )
        for key in ("entry", "stop", "tp1", "tp2", "qty"):
            require(number(position.get(key)) > 0, "Некорректные уровни открытого сигнала")
    return state

def save_state(state):
    if state["mode"] == "backtest":
        return
    C.data.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = C.data / "state.tmp"
    target = C.data / "state.json"
    with temporary.open("w", encoding="utf-8") as file:
        json.dump(state, file, ensure_ascii=False, allow_nan=False, indent=2)
        file.flush()
        os.fsync(file.fileno())
    os.replace(temporary, target)

@contextmanager
def run_lock():
    C.data.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (C.data / "bot.lock").open("a+b") as handle:
        try:
            if os.name == "nt":
                import msvcrt
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise BotError("Другой процесс уже работает в этом DATA_DIR") from None
        yield

def clean_csv_row(row):
    result = {}
    for key, value in row.items():
        if key in ("ts_sent", "ts_entry", "ts_closed") and isinstance(value, int):
            value = iso(value)
        if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
            value = "'" + value
        result[key] = value
    return result

def write_results_file(path, rows, exclusive=False):
    mode = "x" if exclusive else "w"
    with path.open(mode, encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=RESULT_FIELDS, extrasaction="ignore")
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
    write_results_file(temporary, state["closed"])
    os.replace(temporary, target)

def write_log(state, ts, sym, status, row=None, reason=None):
    entry = dict(row or {})
    entry.update({"ts_utc": iso(ts), "symbol": sym, "status": status})
    if reason is not None:
        entry["reason"] = str(reason)[:350]
    state["recent"].append(status)
    state["recent"] = state["recent"][-500:]
    if state["mode"] == "backtest":
        return
    logger.info("%s %s", sym, status)
    path = C.data / "signals_log.csv"
    header = not path.exists() or not path.stat().st_size
    with path.open("a", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=LOG_FIELDS, extrasaction="ignore")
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
    folder.mkdir(mode=0o700, exist_ok=True)
    for name in ("state.json", "signals_log.csv", "results_log.csv"):
        source = C.data / name
        if source.exists():
            target = folder / f"{name}.{today}"
            shutil.copyfile(source, target)
        for item in folder.glob(name + ".????-??-??"):
            try:
                stamp = datetime.strptime(item.name[-10:], "%Y-%m-%d").date()
            except ValueError:
                continue
            if stamp <= utc(ts).date() - timedelta(days=C.BACKUP_DAYS):
                item.unlink()
    state["last_backup"] = today

# ============================================================
# РИСК И KILL-SWITCH
# ============================================================

def risk_summary(state, ts):
    result = [row for row in state["closed"] if row.get("net_r") is not None and row["ts_closed"] <= ts]
    result.sort(key=lambda r: (r["ts_closed"], r["symbol"]))
    today_start = ts // DAY * DAY
    week_start = today_start - 6 * DAY
    daily = sum(row["net_r"] for row in result if row["ts_closed"] >= today_start)
    weekly = sum(row["net_r"] for row in result if row["ts_closed"] >= week_start)
    consecutive = 0
    for row in reversed(result):
        if row["ts_closed"] <= state["stop_ack_ts"]:
            break
        if row["result"] != "STOP":
            break
        consecutive += 1
    portfolio = sum(row["risk_usdt"] for row in state["open"].values())
    margin = sum(row["margin"] for row in state["open"].values())
    return {
        "daily": round(daily, 6), "weekly": round(weekly, 6),
        "stops": consecutive, "portfolio": portfolio, "margin": margin,
    }

def check_kill_switch(state, ts):
    risk = risk_summary(state, ts)
    if state["kill"]:
        return state["kill"]
    reason = None
    if risk["stops"] >= C.KILL_CONSECUTIVE_STOPS:
        reason = f"{risk['stops']} стопов подряд"
    elif risk["daily"] <= C.MAX_DAILY_LOSS_R:
        reason = f"Дневной результат {risk['daily']:+.2f}R"
    elif risk["weekly"] <= C.KILL_WEEK_NET_R:
        reason = f"За 7 дней {risk['weekly']:+.2f}R"
    if reason:
        state["paused"] = True
        state["kill"] = reason
    return reason

def resume_state(state, ts):
    if not state["paused"]:
        return "Бот уже работает. Счётчики сохранены."
    risk = risk_summary(state, ts)
    if risk["daily"] <= C.MAX_DAILY_LOSS_R:
        return f"Возобновление заблокировано: дневной результат {risk['daily']:+.2f}R."
    if risk["weekly"] <= C.KILL_WEEK_NET_R:
        return f"Возобновление заблокировано: 7 дней {risk['weekly']:+.2f}R."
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
    if last is not None and ts - last < C.COOLDOWN_MIN * MINUTE:
        return "BLOCKED_COOLDOWN"
    last_stop = state["last_stops"].get(sym)
    if last_stop is not None and ts - last_stop < C.COOLDOWN_AFTER_STOP_MIN * MINUTE:
        return "BLOCKED_POST_STOP"
    if state["daily_counts"].get(day_key(ts), 0) >= C.MAX_SIGNALS_PER_DAY:
        return "BLOCKED_DAILY_LIMIT"
    return None

def portfolio_check(state, row, ts, current_returns, open_returns):
    risk = risk_summary(state, ts)
    max_risk = C.ACCOUNT_SIZE * C.MAX_PORTFOLIO_RISK_PCT / 100
    gate(risk["portfolio"] + row["risk_usdt"] <= max_risk + 1e-8, "BLOCKED_PORTFOLIO_RISK")
    gate(risk["margin"] + row["margin"] <= C.ACCOUNT_SIZE + 1e-8, "BLOCKED_PORTFOLIO_MARGIN")
    for sym in state["open"]:
        other = open_returns.get(sym)
        corr = correlation(current_returns, other)
        gate(corr is not None, "BLOCKED_CORR_DATA_" + sym)
        gate(abs(corr) <= C.MAX_CANDIDATE_CORR, "BLOCKED_CORR_" + sym)

# ============================================================
# ВИРТУАЛЬНОЕ СОПРОВОЖДЕНИЕ (логика сохранена)
# ============================================================

def track_new(row, sent_ts):
    start = (sent_ts // MINUTE + 1) * MINUTE
    return {
        **row, "ts_sent": sent_ts, "ts_entry": None, "ts_closed": None,
        "cursor": start, "expiry": start + row["entry_expiry_hours"] * H,
        "deadline": None, "tp1_hit": False, "tp1_time": None,
        "mfe_pct": 0.0, "mae_pct": 0.0, "funding_per_unit": 0.0, "funding_events": 0,
    }

def register_signal(state, row, sent_ts):
    sym = row["symbol"]
    require(sym not in state["open"], "Попытка повторного открытия сигнала")
    state["open"][sym] = track_new(row, sent_ts)
    state["last_signals"][sym] = sent_ts
    day = day_key(sent_ts)
    state["daily_counts"][day] = state["daily_counts"].get(day, 0) + 1
    state["near"].pop(sym, None)
    state["pending"] = None

def funding_charge(position, rate, mark):
    fraction = 0.5 if position["tp1_hit"] else 1.0
    position["funding_per_unit"] += direction_of(position) * rate * mark * fraction
    position["funding_events"] += 1

def close_position(position, code, exit_price=None):
    result = dict(position)
    result["result"] = code
    result["ts_closed"] = position["cursor"]
    result["hours_to_result"] = round((position["cursor"] - position["ts_sent"]) / H, 4)
    if exit_price is None:
        result.update({
            "gross_r": None, "costs_r": None, "funding_r": None,
            "net_r": None, "net_usdt": None, "funding_usdt": None,
        })
        return result
    d = direction_of(position)
    entry = position["entry"]
    distance = abs(entry - position["stop"])
    if position["tp1_hit"]:
        average_exit = (position["tp1"] + exit_price) / 2
    else:
        average_exit = exit_price
    gross_per_unit = d * (average_exit - entry)
    cost_rate = (position["fee_pct"] + position["slippage_pct"]) / 100
    costs_per_unit = cost_rate * (entry + average_exit)
    funding_per_unit = position["funding_per_unit"]
    net_per_unit = gross_per_unit - costs_per_unit - funding_per_unit
    result.update({
        "gross_r": round(gross_per_unit / distance, 6),
        "costs_r": round(costs_per_unit / distance, 6),
        "funding_r": round(funding_per_unit / distance, 6),
        "net_r": round(net_per_unit / distance, 6),
        "net_usdt": round(net_per_unit * position["qty"], 6),
        "funding_usdt": round(funding_per_unit * position["qty"], 6),
    })
    return result



def adaptive_min_rr(score, strategy, base_rr=2.0):
    """Адаптивное минимальное R:R.
    Высокий score и качественные стратегии позволяют чуть ниже R:R.
    """
    rr = base_rr
    if score >= 85:
        rr -= HIGH_SCORE_RR_REDUCTION
    if strategy == "SMC" and score >= 80:
        rr += SMC_RR_BONUS
    return max(1.5, min(3.0, rr))

def adaptive_time_stop(strategy, atr_pct, base_hours=48):
    """Адаптивный таймаут позиции.
    Более волатильные рынки и быстрые стратегии — короче удержание.
    """
    hours = base_hours
    # Стратегии
    if strategy in ("Breakout", "Squeeze", "SessionBreakout"):
        hours = int(hours * 0.7)
    elif strategy == "SMC":
        hours = int(hours * 0.85)
    # Волатильность
    if atr_pct > 3.0:
        hours = int(hours * 0.75)
    elif atr_pct < 1.0:
        hours = int(hours * 1.15)
    return max(12, min(72, hours))

def advance_bar(p, bar):
    """Обработка одной минутной свечи с Early Return.
    Неоднозначные случаи помечаются как AMBIGUOUS.
    """
    require(bar.t == p["cursor"] + MINUTE, f"{p['symbol']}: пропущена минутная свеча")
    events = []
    opening_ts = p["cursor"]
    p["cursor"] = bar.t
    d = direction_of(p)
    entry = p["entry"]
    entered_now = p["ts_entry"] is None

    # Early Return: вход не состоялся
    if entered_now and not (bar.l <= entry <= bar.h):
        if p["cursor"] >= p["expiry"]:
            return close_position(p, "UNFILLED"), events
        if crossed_level(bar, p["tp1"], d) or crossed_level(bar, p["stop"], -d):
            return close_position(p, "CANCELLED"), events
        return None, events

    # Фиксируем вход
    if entered_now:
        p["ts_entry"] = opening_ts
        adaptive_hours = adaptive_time_stop(
            p.get("strategy", ""),
            p.get("atr_pct", 1.5),
            p.get("time_stop_hours", 48)
        )
        p["deadline"] = opening_ts + adaptive_hours * H
        p["adaptive_hours"] = adaptive_hours
        events.append("ENTRY")

    favorable = edge(bar, d)
    adverse = edge(bar, -d)
    hit1 = crossed_level(bar, p["tp1"], d)
    hit2 = crossed_level(bar, p["tp2"], d)
    active_stop = entry if p["tp1_hit"] else p["stop"]
    hit_stop = crossed_level(bar, active_stop, -d)

    # Early Return: неоднозначность в минуту входа
    if entered_now and (hit1 or hit_stop):
        return close_position(p, "AMBIGUOUS"), events

    # Early Return: открытие уже за стопом
    if not entered_now and d * (bar.o - active_stop) <= 0:
        code = "BE_AFTER_TP1" if p["tp1_hit"] else "STOP"
        p["mae_pct"] = max(p["mae_pct"], abs(d * (entry - bar.o)) / entry * 100)
        return close_position(p, code, bar.o), events

    # Early Return: открытие уже за TP2
    if not entered_now and d * (bar.o - p["tp2"]) >= 0:
        if not p["tp1_hit"]:
            p["tp1_hit"] = True
            p["tp1_time"] = opening_ts
            events.append("TP1")
        p["mfe_pct"] = max(p["mfe_pct"], abs(p["tp2"] - entry) / entry * 100)
        return close_position(p, "TP2", p["tp2"]), events

    # Early Return: одновременное касание
    if hit_stop and (hit2 if p["tp1_hit"] else hit1):
        return close_position(p, "AMBIGUOUS"), events

    # Early Return: чистый стоп
    if hit_stop:
        if p["tp1_hit"]:
            return close_position(p, "BE_AFTER_TP1", entry), events
        p["mae_pct"] = max(p["mae_pct"], abs(entry - p["stop"]) / entry * 100)
        return close_position(p, "STOP", p["stop"]), events

    # TP1
    if hit1 and not p["tp1_hit"]:
        p["tp1_hit"] = True
        p["tp1_time"] = opening_ts
        events.append("TP1")
        p["mfe_pct"] = max(p["mfe_pct"], abs(p["tp1"] - entry) / entry * 100)
        if crossed_level(bar, entry, -d):
            if not hit2 and d * (bar.c - entry) <= 0:
                return close_position(p, "BE_AFTER_TP1", entry), events
            return close_position(p, "AMBIGUOUS"), events

    # Early Return: TP2
    if hit2:
        p["mfe_pct"] = max(p["mfe_pct"], abs(p["tp2"] - entry) / entry * 100)
        return close_position(p, "TP2", p["tp2"]), events

    # Обновление MFE / MAE (основной путь)
    if entered_now:
        fav_move = d * (bar.c - entry)
        adv_move = d * (entry - bar.c)
    else:
        fav_move = d * (favorable - entry)
        adv_move = d * (entry - adverse)
    p["mfe_pct"] = max(p["mfe_pct"], fav_move / entry * 100)
    p["mae_pct"] = max(p["mae_pct"], adv_move / entry * 100)

    # Early Return: тайм-аут. До входа deadline ещё нет.
    if p.get("deadline") is not None and p["cursor"] >= p["deadline"]:
        return close_position(p, "TIMEOUT", bar.c), events

    return None, events

def candles_for_position(sym, start, end, archive):
    if archive is None:
        return candles(sym, MINUTE, start, end)
    records = archive[sym]["minute"]
    left = index_at(records, start)
    right = index_at(records, end)
    return records[left:right]

def update_positions(state, ts, archive=None):
    """Обновление открытых позиций. Использует ранние continue (Guard-style)."""
    staged = []
    completed = []
    cutoff = ts // MINUTE * MINUTE
    for sym, original in list(state["open"].items()):
        p = dict(original)
        start = p["cursor"]
        max_end = p["deadline"] if p["deadline"] is not None else p["expiry"] + p["time_stop_hours"] * H
        end = min(cutoff, max_end)
        if start >= end:
            continue
        records = candles_for_position(sym, start, end, archive)
        require(records, f"{sym}: отсутствуют минутные свечи")
        if archive is None:
            settlements = dict(funding_history(sym, start, end - 1))
        else:
            rates = archive[sym]["funding"]
            left = index_at(rates, start - 1)
            right = index_at(rates, end - 1)
            settlements = dict(rates[left:right])
        expected_funding = p.get("next_funding")
        events = []
        result = None
        for bar in records:
            require(bar.t == p["cursor"] + MINUTE, f"{sym}: разрыв минутных данных")
            opening = bar.t - MINUTE
            if p["ts_entry"] is not None and p["ts_entry"] < opening:
                if archive is None and expected_funding and opening == expected_funding and opening not in settlements:
                    raise TemporaryError(f"{sym}: ожидается публикация funding")
                if opening in settlements:
                    rate = settlements[opening]
                    if archive is None:
                        mark = funding_mark_price(sym, opening)
                    else:
                        minutes = archive[sym]["minute"]
                        idx = index_at(minutes, opening)
                        if idx > 0 and minutes[idx - 1].t == opening:
                            mark = minutes[idx - 1].c
                        else:
                            mark = bar.o
                    require(mark > 0, f"{sym}: нет цены для funding")
                    funding_charge(p, rate, mark)
            result, notes = advance_bar(p, bar)
            events.extend(notes)
            if result is not None:
                completed.append(result)
                break
        if result is None:
            require(p["cursor"] == end, f"{sym}: неполный набор минутных свечей")
            if archive is None and (not expected_funding or expected_funding < end):
                current = ticker(sym)
                p["next_funding"] = int(current.get("nextFundingTime") or 0) // 1000
        staged.append((sym, p, events, result))
    previous_kill = state["kill"]
    for sym, p, events, result in staged:
        if result is None:
            state["open"][sym] = p
        else:
            del state["open"][sym]
    completed.sort(key=lambda r: (r["ts_closed"], r["symbol"]))
    for row in completed:
        state["closed"].append(row)
        if row["result"] == "STOP":
            state["last_stops"][row["symbol"]] = row["ts_closed"]
        check_kill_switch(state, row["ts_closed"])
    check_kill_switch(state, ts)
    if staged:
        save_state(state)
    if completed:
        sync_results(state)
    if state["mode"] != "backtest":
        for sym, p, events, result in staged:
            lines = []
            if "ENTRY" in events:
                lines.append(f"Вход: {fmt(p['entry'])}")
            if "TP1" in events:
                lines.append(f"TP1: {fmt(p['tp1'])}. 50% закрыто, стоп остатка на входе.")
            if result is not None:
                lines.append("Результат: " + result["result"])
                if result["net_r"] is not None:
                    lines.append(
                        f"Gross: {result['gross_r']:+.3f}R\n"
                        f"Издержки: {result['costs_r']:.3f}R\n"
                        f"Funding: {result['funding_r']:+.3f}R\n"
                        f"Net: {result['net_r']:+.3f}R\n"
                        f"Итог модели: {result['net_usdt']:+.3f} USDT"
                    )
                else:
                    lines.append("Не входит в расчёт винрейта.")
            if lines:
                notify(state, f"📍 {sym}\n" + "\n".join(lines))
    if state["kill"] and not previous_kill:
        save_state(state)
        notify(state, "🛑 KILL-SWITCH\n" + state["kill"] + "\nНовые сигналы остановлены.")

# ============================================================
# СТАТИСТИКА И ТЕКСТЫ
# ============================================================

def statistics_for(rows):
    valid = [r for r in rows if r.get("net_r") is not None]
    valid.sort(key=lambda r: (r["ts_closed"], r["symbol"]))
    wins = sum(r["net_r"] > 0 for r in valid)
    losses = sum(r["net_r"] < 0 for r in valid)
    flat = len(valid) - wins - losses
    profit = sum(max(0, r["net_r"]) for r in valid)
    loss = abs(sum(min(0, r["net_r"]) for r in valid))
    equity = 0.0
    peak = 0.0
    maximum_drawdown = 0.0
    for row in valid:
        equity += row["net_r"]
        peak = max(peak, equity)
        maximum_drawdown = max(maximum_drawdown, peak - equity)
    return {
        "closed": len(valid), "wins": wins, "losses": losses, "flat": flat,
        "gross_wins": sum(r["gross_r"] > 0 for r in valid),
        "gross_r": sum(r["gross_r"] for r in valid),
        "net_r": sum(r["net_r"] for r in valid),
        "net_usdt": sum(r["net_usdt"] for r in valid),
        "costs_r": sum(r["costs_r"] for r in valid),
        "funding_r": sum(r["funding_r"] for r in valid),
        "winrate": wins / len(valid) * 100 if valid else None,
        "expected_r": equity / len(valid) if valid else None,
        "profit_factor": profit / loss if loss > 0 else None,
        "drawdown": maximum_drawdown,
        "tp1": sum(bool(r.get("tp1_hit")) for r in valid),
        "tp2": sum(r["result"] == "TP2" for r in valid),
        "timeout": sum(r["result"] == "TIMEOUT" for r in valid),
        "unfilled": sum(r["result"] == "UNFILLED" for r in rows),
        "cancelled": sum(r["result"] == "CANCELLED" for r in rows),
        "ambiguous": sum(r["result"] == "AMBIGUOUS" for r in rows),
    }

def stats_text(state):
    values = statistics_for(state["closed"])
    wr = f"{values['winrate']:.1f}%" if values["winrate"] is not None else "—"
    gross_wr = f"{100 * values['gross_wins'] / values['closed']:.1f}%" if values["closed"] else "—"
    pf = f"{values['profit_factor']:.2f}" if values["profit_factor"] is not None else "—"
    expectancy = f"{values['expected_r']:+.3f}R" if values["expected_r"] is not None else "—"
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
        f"Макс. просадка закрытых сделок: {values['drawdown']:.2f}R"
    )

def report_text(state):
    lines = [stats_text(state)]
    for field, heading in (("strategy", "СТРАТЕГИИ"), ("symbol", "ИНСТРУМЕНТЫ"), ("session", "ТОРГОВЫЕ СЕССИИ")):
        lines.append("\n━━ " + heading + " ━━")
        names = sorted({row.get(field, "unknown") for row in state["closed"]})
        if not names:
            lines.append("Пока нет завершённых сигналов.")
        for name in names:
            rows = [row for row in state["closed"] if row.get(field, "unknown") == name]
            values = statistics_for(rows)
            wr = f"{values['winrate']:.1f}%" if values["winrate"] is not None else "—"
            lines.append(f"{name}: {values['closed']} сделок · W {values['wins']} / L {values['losses']} · WR {wr} · {values['net_r']:+.2f}R")
    return "\n".join(lines)

def status_text(state):
    ts = now()
    risk = risk_summary(state, ts)
    opened = []
    for sym, position in state["open"].items():
        stage = "ожидание" if position["ts_entry"] is None else "TP1" if position["tp1_hit"] else "в позиции"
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
        f"Сегодня: {state['daily_counts'].get(day_key(ts), 0)}/{C.MAX_SIGNALS_PER_DAY}\n"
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
    lines = ["Статусы последних 500 проверок:"]
    for name, count in counter.most_common(20):
        lines.append(f"{name}: {count}")
    if len(lines) == 1:
        lines.append("Журнал пока пуст.")
    return "\n".join(lines)

# ============================================================
# TELEGRAM
# ============================================================

def telegram_send(text):
    require(len(text) <= 4000, "Слишком длинное сообщение Telegram")
    try:
        response = HTTP.post(
            f"https://api.telegram.org/bot{C.TG_BOT_TOKEN}/sendMessage",
            json={"chat_id": C.TG_CHAT_ID, "text": text},
            timeout=20, allow_redirects=False,
        )
        data = response.json()
    except (requests.RequestException, ValueError):
        raise TemporaryError("Статус доставки Telegram неизвестен") from None
    if isinstance(data, dict) and data.get("ok") is False and 400 <= response.status_code < 500:
        raise TelegramRejected(f"Telegram HTTP {response.status_code}")
    if not isinstance(data, dict) or data.get("ok") is not True or not data.get("result", {}).get("message_id"):
        raise TemporaryError("Telegram не подтвердил доставку")
    return int(data["result"].get("date") or now())

def notify(state, text):
    if state["mode"] == "backtest":
        return True
    if state["mode"] == "forward":
        logger.info(text)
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
        logger.error("Оповещение Telegram: %s", type(exc).__name__)
        return False

def poll_telegram(state):
    for _ in range(5):
        try:
            response = HTTP.get(
                f"https://api.telegram.org/bot{C.TG_BOT_TOKEN}/getUpdates",
                params={"offset": state["tg_offset"], "limit": 100, "timeout": 0},
                timeout=12, allow_redirects=False,
            )
            data = response.json()
            if not isinstance(data, dict) or data.get("ok") is not True:
                raise BotError("Telegram getUpdates недоступен")
            updates = data["result"]
        except (requests.RequestException, ValueError, KeyError):
            raise TemporaryError("Не удалось получить команды Telegram") from None
        for update in updates:
            state["tg_offset"] = int(update["update_id"]) + 1
            message = update.get("message") or {}
            chat = str(message.get("chat", {}).get("id"))
            user = str(message.get("from", {}).get("id"))
            if chat != C.TG_CHAT_ID:
                continue
            if C.TG_ADMIN_ID and user != C.TG_ADMIN_ID:
                continue
            words = (message.get("text") or "").strip().lower().split()
            if not words:
                continue
            cmd = words[0].split("@")[0]
            reply = None
            if cmd == "/pause":
                state["paused"] = True
                reply = "⏸ Новые сигналы остановлены. Сопровождение прежних продолжается."
            elif cmd == "/resume":
                reply = resume_state(state, now())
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
                    f"Bybit SMC V{VERSION}\nВиртуальные сигналы без ордеров.\n\n"
                    "/status — состояние\n/stats — статистика\n/report — подробный отчёт\n"
                    "/blocks — причины блокировок\n/pause — приостановить\n/resume — возобновить"
                )
            if reply:
                save_state(state)
                notify(state, reply)
        save_state(state)
        if len(updates) < 100:
            return
    raise TemporaryError("Очередь Telegram не обработана полностью")



def smc_backtest_stats(history):
    """Статистика по SMC-сделкам из истории бэктеста.
    Показывает win rate, средний R и распределение по типам зон.
    """
    smc_trades = [x for x in history if x.get("strategy") == "SMC"]
    if not smc_trades:
        return {"count": 0}
    wins = [x for x in smc_trades if x.get("result") in ("TP2", "BE_AFTER_TP1")]
    losses = [x for x in smc_trades if x.get("result") == "STOP"]
    timeouts = [x for x in smc_trades if x.get("result") == "TIMEOUT"]
    avg_r = average([x.get("net_r") or 0 for x in smc_trades])
    ob_trades = [x for x in smc_trades if "OB" in str(x.get("evidence", {}).get("kind", ""))]
    fvg_trades = [x for x in smc_trades if "FVG" in str(x.get("evidence", {}).get("kind", ""))]
    return {
        "count": len(smc_trades),
        "win_rate": round(len(wins) / len(smc_trades) * 100, 1) if smc_trades else 0,
        "avg_r": round(avg_r, 3),
        "wins": len(wins),
        "losses": len(losses),
        "timeouts": len(timeouts),
        "ob_count": len(ob_trades),
        "fvg_count": len(fvg_trades),
    }

def strategy_stats(state):
    """Простая статистика по стратегиям из истории."""
    stats = {}
    for item in state.get("closed", [])[-200:]:
        strat = item.get("strategy", "unknown")
        res = item.get("result")
        if strat not in stats:
            stats[strat] = {"count": 0, "wins": 0}
        stats[strat]["count"] += 1
        if res in ("TP2", "BE_AFTER_TP1"):
            stats[strat]["wins"] += 1
    return stats

def signal_message(row, c):
    md = c["market"]
    buy = row["action"] == "buy"
    d = direction_of(row)
    direction = "LONG" if buy else "SHORT"
    icon = "🟢" if buy else "🔴"
    confirmation = (
        "✅ Две модели" if row["strong_confirmed"]
        else "Одна модель" if row["source"] == "llm"
        else "Программные правила"
    )
    trends = " | ".join(
        tf + " " + ("↑" if c["bias"][tf] == 1 else "↓" if c["bias"][tf] == -1 else "→")
        for tf in TF
    )
    liq = c.get("liquidations")
    if liq:
        liq_text = f"За {liq['seconds']} с: Long {liq['long_usdt']:.0f} / Short {liq['short_usdt']:.0f} USDT"
    else:
        liq_text = "нет подтверждённых данных"
    funding_rate = md.get("funding_rate")
    funding_text = f"{funding_rate * 100:.4f}%" if funding_rate is not None else "—"
    lt = c["ltf"][side_name(d)]
    return (
        f"{icon} {row['symbol']} — {direction}\n"
        f"BYBIT USDT PERPETUAL\n━━━━━━━━━━━━━━━━━━\n"
        f"Стратегия: {row['strategy']} · {row['tf']}\n"
        f"Оценка: {row['score']}/100\n{confirmation}\n\n"
        f"🎯 Вход: {fmt(row['entry'])}\n"
        f"🛑 Stop Loss: {fmt(row['stop'])}\n"
        f"Расстояние SL: {row['stop_pct']:.2f}%\n\n"
        f"💰 TP1: {fmt(row['tp1'])}\n"
        f"💰 TP2: {fmt(row['tp2'])}\n"
        f"R:R: {row['rr']:.2f}\n"
        f"R:R после расчётных торговых расходов: {row['rr_net']:.2f}\n\n"
        f"Размер модели: {fmt(row['qty'])} ед.\n"
        f"Номинал: {row['notional']:.2f} USDT\n"
        f"Маржа ×{C.LEVERAGE}: {row['margin']:.2f} USDT\n"
        f"Риск до расходов: {row['risk_gross_usdt']:.2f} USDT\n"
        f"Риск с расходами: {row['risk_usdt']:.2f} USDT\n\n"
        f"📈 {trends}\n"
        f"Режим: {c['regime']}\n"
        f"Сессия: {c['session']}\n"
        f"ADX: {c['adx_15m']} · RSI: {c['rsi_15m']}\n"
        f"ATR: {fmt(c['atr_15m'])} ({c.get('atr_pct', 0):.2f}%) · "
        f"Перцентиль: {c.get('atr_percentile', 50):.0f} · "
        f"Наклон: {c.get('atr_slope', 0):+.3f}\n"
        f"📊 POC: {fmt((c.get('poc_analysis') or {}).get('poc'))}\n"
        f"📦 Зона: {row.get('evidence', {}).get('kind', '—')} "
        f"(OB: {row.get('evidence', {}).get('ob_score', '—')}, "
        f"FVG: {row.get('evidence', {}).get('fvg_score', '—')}, "
        f"заполнено: {row.get('evidence', {}).get('fvg_filled', '—')}%)\n"
        f"   VAH: {fmt((c.get('poc_analysis') or {}).get('vah'))} · VAL: {fmt((c.get('poc_analysis') or {}).get('val'))}\n"
        f"   Совпадение POC: {poc_confluence(c.get('vp_mtf'), c.get('price', 0))} ТФ\n"
        f"💧 Ликвидность: {row.get('liquidity', {}).get('score', '—')}/100 ({row.get('liquidity', {}).get('risk', '—')})\n"
        f"🔬 Микроструктура: {c.get('microstructure', {}).get('micro_score', '—')}/100 "
        f"({c.get('microstructure', {}).get('pressure', '—')})\n"
        f"📚 Глубина: {fmt(c.get('market', {}).get('depth'))} · "
        f"Near: {c.get('market', {}).get('near_imbalance', '—')}\n"
        f"LTF: {lt['score']}/4\n"
        f"Объём 15m: ×{c['vol_ratio_15m']:.2f}\n"
        f"Паттерны: {', '.join(p['name'] for tf in ('15m','1h','4h') for p in (c.get('candle_patterns') or {}).get(tf) or []) or '—'}\n"
        f"VWAP 24h: {fmt(c['vwap24'])}\n\n"
        f"BTC: {direction_name(c['btc_bias'])}\n"
        f"RS 1H / 4H: {fmt(c['rs_1h'])} / {fmt(c['rs_4h'])}\n"
        f"Fear & Greed: {fmt(c['fear_greed'])}\n"
        f"Funding: {funding_text}\n"
        f"OI 30m / 1h: {fmt(md['oi_30m_pct'])}% / {fmt(md['oi_1h_pct'])}%\n"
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
    """Публикация сигнала. Использует Guard Clauses."""
    sym = row["symbol"]

    # Guard: live-режим — отправка в Telegram
    if state["mode"] == "live":
        message = signal_message(row, c)
        state["pending"] = {"row": row, "created": ts}
        save_state(state)
        try:
            sent = telegram_send(message)
        except TelegramRejected:
            state["pending"] = None
            save_state(state)
            raise
        except TemporaryError:
            logger.warning("Неизвестный результат доставки. Проверьте Telegram и --doctor.")
            raise
    else:
        # Guard: forward / backtest
        sent = ts
        if state["mode"] == "forward":
            logger.info(signal_message(row, c))

    # Регистрация и лог
    register_signal(state, row, sent)
    save_state(state)
    status = "SENT" if state["mode"] == "live" else "FORWARD" if state["mode"] == "forward" else "BACKTEST"
    write_log(state, sent, sym, status, row)

# ============================================================
# СКАНИРОВАНИЕ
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
    state["near"][sym] = {"score": score, "ts": ts, "regime": row.get("regime", "unknown")}

def near_alert(state, ts):
    if state["mode"] != "live" or state["paused"] or blocked_time(ts):
        return
    candidates = sorted(state["near"].items(), key=lambda item: item[1]["score"], reverse=True)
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
            f"⏳ {sym}\nОценка {item['score']}/{C.MIN_SCORE}\n"
            f"Режим: {item['regime']}\nПодтверждённого сигнала пока нет."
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
            rows = candles(sym, Q, ts - 31 * Q, ts)
        require(len(rows) >= 31 and rows[-1].t == ts, f"{sym}: нет данных для корреляции")
        result[sym] = returns(rows)
    return result

def time_gate(state, row, ts):
    gate(not state["paused"], "BLOCKED_PAUSED")
    gate(not blocked_time(ts), "BLOCKED_TIME")
    gate(row["bar_ts"] <= ts < row["bar_ts"] + Q, "BLOCKED_STALE_CANDLE")
    code = eligibility(state, row["symbol"], ts)
    if code:
        raise Blocked(code)

def scan(state, ts, archive=None):
    """Сканирование рынка. Использует Guard Clauses для раннего выхода."""
    backtest = archive is not None
    live = state["mode"] == "live"
    cutoff = ts // Q * Q

    # Guard Clauses: ранние выходы
    if state["paused"] or state["pending"] or blocked_time(ts) or C.MAX_SIGNALS_PER_RUN == 0:
        return False
    if state["last_bar"] >= cutoff:
        return False

    # Собираем доступные символы
    available = []
    for sym in C.symbols:
        code = eligibility(state, sym, ts)
        if code:
            write_log(state, ts, sym, code)
        else:
            available.append(sym)

    if not available:
        state["last_bar"] = cutoff
        return False

    # Подготовка данных
    btc = get_frames("BTCUSDT", cutoff, archive)
    mood = {"fear_greed": None, "btc_dominance": None} if backtest else market_mood(state, ts)
    open_returns = open_return_map(state, cutoff, archive)

    state["last_bar"] = cutoff
    save_state(state)

    candidates = []
    errors = 0
    evaluated = 0

    for sym in available:
        row = None
        try:
            if not backtest:
                gate(now() < cutoff + Q, "BLOCKED_STALE_CANDLE")

            meta = instrument(sym)
            frames = btc if sym == "BTCUSDT" else get_frames(sym, cutoff, archive)
            c = build_context(sym, frames, btc, cutoff, mood)
            setups, reasons = find_setups(c, frames)

            if not setups:
                reason = reasons[0] if reasons else "WAIT_NO_SETUP"
                write_log(
                    state, ts, sym, reason,
                    {"regime": c["regime"], "session": c["session"]},
                    ", ".join(dict.fromkeys(reasons))[:300],
                )
                evaluated += 1
                continue

            md = market_data(sym, frames, cutoff if backtest else now(), archive)
            c["market"] = md
            c["microstructure"] = market_microstructure(md)
            c["volume_analysis"] = volume_analysis(frames["15m"])
            c["vol_regime"] = crypto_volatility_regime(c.get("atr_pct", 0), sym)
            c["imbalance_velocity"] = 0.0

            valid = []
            rejected = []
            for setup in setups:
                candidate = None
                try:
                    candidate = construct_plan(c, setup, meta)
                    market_log_fields(candidate, c)
                    grade(c, candidate)
                    check_market_filters(md, candidate, cutoff if backtest else now())
                    valid.append(candidate)
                except Blocked as exc:
                    rejected.append((str(exc), candidate))

            evaluated += 1
            if not valid:
                if rejected:
                    rejected.sort(key=lambda item: (item[1] or {}).get("score", -1), reverse=True)
                    status, row = rejected[0]
                    write_log(state, ts, sym, status, row)
                    if row and status == "BLOCKED_SCORE":
                        record_near(state, sym, row, ts)
                continue

            row = max(valid, key=lambda r: (r["score"], r["rr_net"]))
            candidates.append((row, c, frames, returns(frames["15m"])))

        except Blocked as exc:
            write_log(state, ts, sym, str(exc), row)
        except BotError as exc:
            if backtest:
                raise
            errors += 1
            write_log(state, ts, sym, "MARKET_ERROR", row, str(exc))
            logger.error("%s %s", sym, str(exc))

    # Сортировка и подготовка
    candidates.sort(key=lambda item: (item[0]["score"], item[0]["rr_net"]), reverse=True)
    liquidations = {} if backtest or not candidates else liquidation_sample([item[0]["symbol"] for item in candidates])

    sent_count = 0
    budget = {"weak": 0, "strong": 0}

    for row, c, frames, ret in candidates:
        sym = row["symbol"]
        stage = "PRECHECK"
        try:
            current = cutoff if backtest else now()

            # Guard Clauses перед публикацией
            gate(sent_count < C.MAX_SIGNALS_PER_RUN, "BLOCKED_MAX_PER_RUN")
            time_gate(state, row, current)
            portfolio_check(state, row, current, ret, open_returns)

            c["liquidations"] = liquidations.get(sym)

            if live:
                stage = "LLM"
                confirm_models(c, row, budget)
                if C.REQUIRE_STRONG_CONFIRM:
                    gate(row["strong_confirmed"], "BLOCKED_NO_STRONG_CONFIRMATION")
                stage = "TELEGRAM_POLL"
                poll_telegram(state)

            stage = "FINAL_MARKET_CHECK"
            current = cutoff if backtest else now()
            time_gate(state, row, current)

            if not backtest:
                c["market"] = market_data(sym, frames, current)
                c["microstructure"] = market_microstructure(c["market"])

            market_log_fields(row, c)
            grade(c, row)
            current = cutoff if backtest else now()
            check_market_filters(c["market"], row, current)
            portfolio_check(state, row, current, ret, open_returns)
            time_gate(state, row, current)

            stage = "PUBLISH"
            publish_signal(state, row, c, current)
            open_returns[sym] = ret
            sent_count += 1

        except Blocked as exc:
            code = str(exc)
            write_log(state, current, sym, code, row)
            if code in ("BLOCKED_SCORE", "LLM_WAIT", "LLM_LOW_SCORE", "STRONG_WAIT", "STRONG_LOW_SCORE"):
                record_near(state, sym, row, current)
        except BotError as exc:
            if backtest:
                raise
            errors += 1
            write_log(state, current, sym, stage + "_ERROR", row, str(exc))
            logger.error("%s %s %s", sym, stage, str(exc))
            if state["pending"] or stage == "TELEGRAM_POLL":
                break

    if not backtest and sent_count == 0:
        near_alert(state, now())

    save_state(state)
    return errors > 0 and (evaluated == 0 or sent_count == 0)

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
    if state["consecutive_failures"] >= 3 and ts - state["failure_alert_at"] >= H:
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
    if utc(ts).hour < C.HEARTBEAT_HOUR_UTC or state["last_heartbeat"] == today:
        return
    risk = risk_summary(state, ts)
    near = sorted(state["near"].items(), key=lambda entry: entry[1]["score"], reverse=True)
    near_text = ", ".join(f"{sym}: {item['score']}" for sym, item in near[:3]) or "нет"
    message = (
        f"📅 Сводка {today} UTC\n"
        f"Сегодня сигналов: {state['daily_counts'].get(today, 0)}\n"
        f"Дневной результат: {risk['daily']:+.2f}R\n"
        f"Результат 7 дней: {risk['weekly']:+.2f}R\n"
        f"Близко к порогу: {near_text}\n\n"
        + stats_text(state)
    )
    if notify(state, message):
        state["last_heartbeat"] = today

def run_once(forward=False):
    """Один рабочий цикл. Использует Guard Clauses."""
    mode = "forward" if forward else "live"

    # Guard: валидация live-режима
    if not forward:
        validate_live()

    with run_lock():
        state = load_state(mode)
        ts = now()
        save_state(state)
        backup_if_needed(state, ts)
        sync_results(state)
        state["near"] = {sym: item for sym, item in state["near"].items() if 0 <= ts - item["ts"] < DAY}

        failed = False
        poll_ok = True

        # Guard: Telegram (только live)
        if not forward:
            try:
                poll_telegram(state)
            except BotError as exc:
                logger.error("Telegram: %s", str(exc))
                failed = True
                poll_ok = False

        check_kill_switch(state, ts)

        try:
            # Guard: нужно ли обновлять рынок
            needs_market = (
                bool(state["open"]) or (
                    not state["paused"] and not state["pending"]
                    and not blocked_time(ts) and state["last_bar"] < ts // Q * Q
                )
            )
            if needs_market:
                check_server_clock()

            # Сопровождение открытых позиций
            if state["open"]:
                update_positions(state, now())

            check_kill_switch(state, now())

            # Guard: можно ли сканировать
            if poll_ok and not state["paused"] and not state["pending"]:
                scan_failed = scan(state, now())
                failed = failed or scan_failed

            # Guard: pending-доставка
            if state["pending"]:
                logger.warning("Новые сигналы заблокированы: необходимо проверить доставку Telegram.")
                failed = True

        except BotError as exc:
            failed = True
            logger.error("Ошибка цикла: %s", str(exc))

        record_failure(state, failed)
        daily_heartbeat(state, now())
        state["last_run"] = iso(now())
        save_state(state)

        if not failed:
            logger.info("Цикл завершён. Открыто: %s Пауза: %s", len(state["open"]), state["paused"])

        return int(failed)

# ============================================================
# BACKTEST + КЭШ (улучшенный)
# ============================================================

def parse_date(text):
    try:
        return int(datetime.strptime(text, "%Y-%m-%d").replace(tzinfo=UTC).timestamp())
    except ValueError:
        raise BotError("Используйте формат даты YYYY-MM-DD") from None

CACHE_SCHEMA = 2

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
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (ValueError, OSError):
        return False
    if not isinstance(manifest, dict):
        return False
    archive_path = folder / "archive.json"
    return (
        manifest.get("schema") == CACHE_SCHEMA
        and manifest.get("start") == start
        and manifest.get("end") == end
        and list(manifest.get("symbols") or []) == list(symbols)
        and archive_path.exists()
    )

def save_cache(folder, start, end, symbols, archive):
    folder.mkdir(parents=True, exist_ok=True, mode=0o700)
    packed = {}
    for sym, data in archive.items():
        packed[sym] = {
            "frames": {tf: [_bar_to_tuple(b) for b in rows] for tf, rows in data["frames"].items()},
            "minute": [_bar_to_tuple(b) for b in data["minute"]],
            "funding": list(data["funding"]),
            "oi": list(data["oi"]),
        }
    target = folder / "archive.json"
    tmp = folder / "archive.tmp"
    content = json.dumps(packed, ensure_ascii=False)
    checksum = hashlib.sha256(content.encode()).hexdigest()
    with tmp.open("w", encoding="utf-8") as file:
        file.write(content)
        file.flush()
        os.fsync(file.fileno())
    os.replace(tmp, target)
    manifest = {
        "schema": CACHE_SCHEMA, "start": start, "end": end,
        "symbols": list(symbols), "created": iso(now()),
        "size_bytes": target.stat().st_size, "checksum": checksum,
    }
    m_target = folder / "manifest.json"
    m_tmp = folder / "manifest.tmp"
    with m_tmp.open("w", encoding="utf-8") as file:
        json.dump(manifest, file, ensure_ascii=False, indent=2)
        file.flush()
        os.fsync(file.fileno())
    os.replace(m_tmp, m_target)

def load_cache(folder, symbols):
    target = folder / "archive.json"
    manifest_path = folder / "manifest.json"
    try:
        content = target.read_text(encoding="utf-8")
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        expected = manifest.get("checksum")
        if expected and hashlib.sha256(content.encode()).hexdigest() != expected:
            logger.warning("Cache checksum mismatch")
            return None
        packed = json.loads(content)
    except (OSError, ValueError):
        return None
    if not isinstance(packed, dict):
        return None
    archive = {}
    try:
        for sym in symbols:
            if sym not in packed:
                return None
            data = packed[sym]
            frames = {tf: [_bar_from_tuple(r) for r in rows] for tf, rows in data["frames"].items()}
            archive[sym] = {
                "frames": frames,
                "minute": [_bar_from_tuple(r) for r in data["minute"]],
                "funding": [(int(t), float(r)) for t, r in data["funding"]],
                "oi": [(int(t), float(v)) for t, v in data["oi"]],
            }
    except (KeyError, TypeError, ValueError):
        return None
    return archive

def clear_cache(folder):
    if folder.exists():
        shutil.rmtree(folder, ignore_errors=True)

def _pack_symbol(data):
    return {
        "frames": {tf: [_bar_to_tuple(b) for b in rows] for tf, rows in data["frames"].items()},
        "minute": [_bar_to_tuple(b) for b in data["minute"]],
        "funding": list(data["funding"]),
        "oi": list(data["oi"]),
    }

def _unpack_symbol(packed):
    frames = {tf: [_bar_from_tuple(r) for r in rows] for tf, rows in packed["frames"].items()}
    return {
        "frames": frames,
        "minute": [_bar_from_tuple(r) for r in packed["minute"]],
        "funding": [(int(t), float(r)) for t, r in packed["funding"]],
        "oi": [(int(t), float(v)) for t, v in packed["oi"]],
    }

def symbol_part_path(folder, sym):
    return folder / "parts" / f"{sym}.json"

def save_symbol_part(folder, start, end, sym, data):
    part_dir = folder / "parts"
    part_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    payload = {"schema": CACHE_SCHEMA, "start": start, "end": end, "symbol": sym, **_pack_symbol(data)}
    target = symbol_part_path(folder, sym)
    tmp = part_dir / f"{sym}.tmp"
    with tmp.open("w", encoding="utf-8") as file:
        file.write(json.dumps(payload, ensure_ascii=False))
        file.flush()
        os.fsync(file.fileno())
    os.replace(tmp, target)

def load_symbol_part(folder, start, end, sym):
    target = symbol_part_path(folder, sym)
    if not target.exists():
        return None
    try:
        packed = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(packed, dict):
        return None
    if packed.get("schema") != CACHE_SCHEMA or packed.get("start") != start or packed.get("end") != end or packed.get("symbol") != sym:
        return None
    try:
        return _unpack_symbol(packed)
    except (KeyError, TypeError, ValueError):
        return None

def symbol_part_ok(sym, data, start, end):
    try:
        frames_at(data["frames"], start)
    except BotError:
        return False
    if sym not in C.symbols:
        return True
    minutes = data.get("minute") or []
    if len(minutes) != (end - start) // MINUTE or not minutes:
        return False
    if minutes[0].t != start + MINUTE or minutes[-1].t != end:
        return False
    if not data.get("funding"):
        return False
    if C.REQUIRE_MARKET_DATA and not data.get("oi"):
        return False
    return True

def run_backtest(args):
    # Фиксированный период по умолчанию (не зависит от текущей даты)
    DEFAULT_START = parse_date("2026-09-29")
    DEFAULT_END = parse_date("2026-12-28")
    end = parse_date(args.end) if args.end else DEFAULT_END
    start = parse_date(args.start) if args.start else DEFAULT_START
    require(start < end <= now(), "Некорректный период backtest")
    require(end - start <= 90 * DAY, "За один запуск разрешено максимум 90 дней.")
    all_symbols = list(dict.fromkeys(["BTCUSDT", *C.symbols]))
    logger.info("=" * 60)
    logger.info("BYBIT BACKTEST — ПРОГРАММНЫЕ ПРАВИЛА")
    logger.info("Начало: %s", iso(start))
    logger.info("Конец, не включая: %s", iso(end))
    logger.info("Длительность: %s дней", (end - start) // DAY)
    logger.info("Символы: %s", ", ".join(C.symbols))
    logger.info("DeepSeek и Telegram отключены.")
    logger.info("Исторический стакан и ликвидации не моделируются.")
    logger.info("=" * 60)
    folder = cache_dir_for(start, end)
    use_cache = not getattr(args, "no_cache", False)
    archive = None
    if use_cache and _cache_manifest_ok(folder, start, end, all_symbols):
        cached = load_cache(folder, all_symbols)
        if cached is not None:
            logger.info("Кэш найден: %s", folder)
            archive = cached
            for sym in all_symbols:
                data = archive[sym]
                frames_at(data["frames"], start)
                if sym in C.symbols:
                    require(
                        len(data["minute"]) == (end - start) // MINUTE
                        and data["minute"][0].t == start + MINUTE
                        and data["minute"][-1].t == end,
                        f"{sym}: неполная минутная история в кэше",
                    )
                    require(data["funding"], f"{sym}: пустой funding в кэше")
                    if C.REQUIRE_MARKET_DATA:
                        require(data["oi"], f"{sym}: пустой OI в кэше")
            logger.info("Данные кэша проверены.")
        else:
            logger.warning("Кэш повреждён — будет перекачан.")
    if archive is None:
        archive = {}
        if use_cache:
            for sym in all_symbols:
                part = load_symbol_part(folder, start, end, sym)
                if part is not None and symbol_part_ok(sym, part, start, end):
                    archive[sym] = part
            if archive:
                logger.info("Частичный кэш: %s из %s", len(archive), len(all_symbols))
        for sym in all_symbols:
            if sym in archive:
                logger.info("Кэш: %s", sym)
                continue
            logger.info("Загрузка истории: %s", sym)
            instrument(sym)
            history = load_price_history(sym, start, end)
            frames_at(history, start)
            archive[sym] = {"frames": history, "minute": [], "funding": [], "oi": []}
            if sym in C.symbols:
                minute_rows = candles(sym, MINUTE, start, end)
                require(
                    len(minute_rows) == (end - start) // MINUTE
                    and minute_rows[0].t == start + MINUTE
                    and minute_rows[-1].t == end,
                    f"{sym}: неполная минутная история backtest",
                )
                funding_rows = funding_history(sym, start - 25 * DAY, end)
                require(funding_rows, f"{sym}: отсутствует история funding")
                try:
                    oi_rows = oi_history(sym, start - 2 * H, end)
                except BotError:
                    if C.REQUIRE_MARKET_DATA:
                        raise
                    oi_rows = []
                if C.REQUIRE_MARKET_DATA:
                    require(oi_rows, f"{sym}: отсутствует история OI")
                archive[sym].update({"minute": minute_rows, "funding": funding_rows, "oi": oi_rows})
                logger.info("  1m: %s · OI: %s · Funding: %s", len(minute_rows), len(oi_rows), len(funding_rows))
            try:
                save_symbol_part(folder, start, end, sym, archive[sym])
                logger.info("Кэш записан: %s", sym)
            except OSError as exc:
                logger.warning("Кэш не записан %s: %s", sym, type(exc).__name__)
        try:
            save_cache(folder, start, end, all_symbols, archive)
            logger.info("Кэш сохранён: %s", folder)
        except OSError as exc:
            logger.warning("Кэш не сохранён: %s", type(exc).__name__)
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
            logger.info("%s завершено: %s открыто: %s", day_key(ts), len(state["closed"]), len(state["open"]))
    logger.info("\n%s", report_text(state))
    logger.info("\n%s", blocks_text(state))
    if state["kill"]:
        logger.info("\nСработал Kill-switch: %s", state["kill"])
        logger.info("После срабатывания новые сигналы не создавались.")
    if state["open"]:
        logger.info("\nНезавершённые сигналы на конце периода: %s", ", ".join(state["open"]))
        logger.info("Они не включены в реализованный результат.")
    if args.out:
        path = Path(args.out).expanduser().resolve()
        require(not path.exists(), "Выходной CSV уже существует")
        path.parent.mkdir(parents=True, exist_ok=True)
        write_results_file(path, state["closed"], exclusive=True)
        logger.info("Результаты записаны: %s", path)
    return 0

# ============================================================
# DEMO / DOCTOR / MAIN
# ============================================================

def synthetic_series(end, step, count):
    result = []
    previous = 100.0
    for i in range(count):
        closing = end - (count - 1 - i) * step
        value = 100 + math.sin(i * 0.21) + 0.25 * math.cos(i * 0.51)
        volume = 100 + 20 * math.sin(i * 0.18)
        result.append(Bar(
            closing, previous,
            max(previous, value) + 0.21, min(previous, value) - 0.21,
            value, volume, value * volume,
        ))
        previous = value
    return result

def demo():
    logger.info("Автономная проверка Bybit SMC V4.1")
    ts = int(datetime(2025, 1, 7, 12, 0, tzinfo=UTC).timestamp())
    history = prepare_frames(
        synthetic_series(ts, FIVE, 200),
        synthetic_series(ts, Q, 180),
        synthetic_series(ts, H, 760),
        synthetic_series(ts, 4 * H, 180),
        synthetic_series(ts // DAY * DAY, DAY, 1000),
    )
    frames = frames_at(history, ts)
    require(all(tf in frames for tf in TF) and "15m" in frames, "Ошибка таймфреймов")
    c = build_context("DEMOUSDT", frames, frames, ts, {})
    json.dumps(c, ensure_ascii=False, allow_nan=False)
    require(c["atr_15m"] > 0 and "buy" in c["ltf"] and "4h" in c["cycles"], "Ошибка индикаторов")
    find_setups(c, frames)
    logger.info("OK: таймфреймы и индикаторы")
    meta = {
        "tick": 0.01, "step": 0.001, "min_qty": 0.001,
        "max_qty": 100000, "min_notional": 1.0, "max_leverage": 100,
    }
    require(snap(100.014, 0.01, -1) == 100.01 and snap(100.014, 0.01, 1) == 100.02, "Ошибка округления tick size")
    logger.info("OK: Tick Size")
    example_context = dict(c)
    example_context.update({"price": 100.0, "atr_15m": 1.0, "pools": {"buy": [98.0], "sell": [102.0]}})
    for d in (1, -1):
        setup = {
            "strategy": "SMC", "tf": "15m", "d": d, "entry": 100.0,
            "anchor": 98.0 if d == 1 else 102.0, "buffer": 0.0, "evidence": {},
        }
        row = construct_plan(example_context, setup, meta)
        require(row["rr"] + 1e-10 >= C.MIN_RR, "Ошибка расчёта R:R после коррекции стопа")
        require(row["risk_usdt"] <= C.ACCOUNT_SIZE * C.RISK_PER_TRADE_PCT / 100 + 1e-8, "Превышен расчётный риск")
    sweep_rows = []
    px = 100.0
    for i in range(8):
        o = px
        c = px + (0.4 if i % 2 == 0 else -0.2)
        sweep_rows.append(Bar(
            ts + i * 4 * H, o, max(o, c) + 0.3, min(o, c) - 0.3, c, 100, 10000,
        ))
        px = c
    # Бычий FVG между барами 3 и 5, C1 = бар 6, sweep = бар 7.
    sweep_rows[3] = Bar(sweep_rows[3].t, 100.0, 100.2, 99.6, 100.1, 100, 10000)
    sweep_rows[4] = Bar(sweep_rows[4].t, 100.1, 100.5, 99.8, 100.4, 100, 10000)
    sweep_rows[5] = Bar(sweep_rows[5].t, 101.9, 102.4, 101.8, 102.2, 100, 10000)
    sweep_rows[6] = Bar(sweep_rows[6].t, 102.2, 104.0, 100.0, 103.0, 100, 10000)
    sweep_rows[7] = Bar(sweep_rows[7].t, 102.0, 103.5, 99.0, 101.5, 100, 10000)
    found = liquidity_sweep_3candle(sweep_rows, 1)
    require(found is not None and found["c1_low"] == 100.0 and found["tp"] == 104.0, "Sweep3: неверные C1/TP")
    require(found["sl"] == 100.0 and abs(found["entry"] - 101.0) < 1e-9, "Sweep3: неверный вход FVG")
    require(isinstance(found["fvg"], list), "Sweep3: FVG должен быть списком для JSON")
    json.dumps({"evidence": found}, allow_nan=False)
    require(liquidity_sweep_3candle(sweep_rows[:3], 1) is None, "Sweep3: короткая серия")
    empty_deadline = {
        "symbol": "BTCUSDT", "action": "buy", "entry": 100.0, "stop": 98.0,
        "tp1": 104.0, "tp2": 108.0, "cursor": ts, "expiry": ts + 10 * H,
        "deadline": None, "ts_entry": None, "tp1_hit": False, "mfe_pct": 0.0, "mae_pct": 0.0,
    }
    no_fill = Bar(ts + MINUTE, 101, 101.2, 100.8, 101.1, 1, 100)
    result, _events = advance_bar(dict(empty_deadline), no_fill)
    require(result is None, "До входа deadline=None не должен закрывать сделку")
    logger.info("OK: Sweep3Candle, FVG и таймаут до входа")
    logger.info("OK: LONG/SHORT, стоп, R:R и риск позиции")
    logger.info("=" * 50)
    logger.info("Встроенная автономная проверка завершена.")
    logger.info("Сетевых запросов и записи состояния не было.")
    logger.info("=" * 50)
    return 0

def check_market():
    check_server_clock()
    failed = False
    logger.info("=" * 60)
    logger.info("Проверка публичного API Bybit V5")
    logger.info("=" * 60)
    for sym in dict.fromkeys(["BTCUSDT", *C.symbols]):
        try:
            ts = now()
            cutoff = ts // Q * Q
            meta = instrument(sym)
            frames = get_frames(sym, cutoff)
            md = market_data(sym, frames, now())
            logger.info("\n%s", sym)
            logger.info("  Цена: %s", fmt(md["mid"]))
            logger.info("  Tick size: %s", fmt(meta["tick"]))
            logger.info("  Qty step: %s", fmt(meta["step"]))
            logger.info("  Свечи: %s", ", ".join(f"{k}={len(v)}" for k, v in frames.items()))
            logger.info("  OI: %s", fmt(md["oi_base"]))
            logger.info("  Funding: %s", fmt(md["funding_rate"]))
            logger.info("  Статус данных: OK")
            require(md["oi_base"] is not None and md["funding_rate"] is not None, "Не удалось проверить OI или funding")
        except (BotError, KeyError, ValueError) as exc:
            failed = True
            message = str(exc) if isinstance(exc, BotError) else type(exc).__name__
            logger.error("%s ОШИБКА: %s", sym, message)
    return int(failed)

def doctor(forward=False):
    mode = "forward" if forward else "live"
    failed = False
    logger.info("=" * 60)
    logger.info("BYBIT SMC V%s — ДИАГНОСТИКА", VERSION)
    logger.info("=" * 60)
    logger.info("Python: %s", sys.version.split()[0])
    logger.info("Режим: %s", mode)
    logger.info("DATA_DIR: %s", C.data)
    logger.info("SYMBOLS: %s", ", ".join(C.symbols))
    logger.info("TG_BOT_TOKEN: %s", "SET" if C.TG_BOT_TOKEN else "НЕТ")
    logger.info("LLM_API_KEY: %s", "SET" if C.LLM_API_KEY else "НЕТ")
    if not forward:
        try:
            validate_live()
            logger.info("\nНастройки рабочего режима: OK")
        except BotError as exc:
            failed = True
            logger.error("\nОшибка настроек: %s", str(exc))
    try:
        state = load_state(mode)
        logger.info("\n%s", status_text(state))
        logger.info("\n%s", stats_text(state))
        logger.info("\n%s", blocks_text(state))
        if state["pending"]:
            failed = True
            pending = state["pending"]
            logger.warning("ВНИМАНИЕ: неопределённая доставка сигнала.")
            logger.warning("Символ: %s", pending["row"]["symbol"])
            logger.warning("Время попытки: %s", iso(pending["created"]))
    except BotError as exc:
        failed = True
        logger.error("Ошибка состояния: %s", str(exc))
    return int(failed)

def resolve_pending(value):
    with run_lock():
        state = load_state("live")
        pending = state.get("pending")
        require(pending is not None, "Нет неопределённых доставок")
        if value == "not-sent":
            state["pending"] = None
            save_state(state)
            logger.info("Оператор подтвердил отсутствие доставки. Повторного сигнала в этой свече не будет.")
            return 0
        try:
            sent_ts = int(value)
        except ValueError:
            raise BotError("Укажите время отправки Unix в секундах или not-sent") from None
        require(pending["created"] - 60 <= sent_ts <= now() + 60, "Неправдоподобное время отправки")
        register_signal(state, pending["row"], sent_ts)
        save_state(state)
        write_log(state, sent_ts, pending["row"]["symbol"], "SENT_RECOVERED", pending["row"])
        logger.info("Доставка подтверждена оператором. Сигнал добавлен в сопровождение.")
        return 0

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--demo", action="store_true", help="Автономные проверки без сети и ключей")
    group.add_argument("--doctor", action="store_true", help="Диагностика настроек и состояния")
    group.add_argument("--check-market", action="store_true", help="Проверить публичный API Bybit")
    group.add_argument("--run", action="store_true", help="Один рабочий цикл с DeepSeek и Telegram")
    group.add_argument("--backtest", action="store_true", help="Исторический тест программных правил")
    group.add_argument("--report", action="store_true", help="Показать статистику")
    group.add_argument("--resume-forward", action="store_true", help="Возобновить остановленный forward test")
    group.add_argument("--resolve-pending", metavar="UNIX_TIME_OR_NOT_SENT", help="Ручная проверка неопределённой доставки")
    parser.add_argument("--forward", action="store_true", help="Виртуальный режим без Telegram и DeepSeek")
    parser.add_argument("--start", help="Начало backtest: YYYY-MM-DD")
    parser.add_argument("--end", help="Конец backtest, не включая: YYYY-MM-DD")
    parser.add_argument("--out", help="CSV-файл результатов backtest")
    parser.add_argument("--no-cache", action="store_true", help="Игнорировать кэш истории backtest и скачать заново")
    parser.add_argument("--strategy", help="Тестировать только одну стратегию (SMC, Breakout, TrendPullback, CycleSync, Sweep3Candle, Squeeze, SessionBreakout)")
    args = parser.parse_args()
    if args.forward and (args.run or args.backtest or args.demo or args.check_market or args.resolve_pending):
        parser.error("--forward несовместим с выбранным режимом")
    no_mode = not any((
        args.demo, args.doctor, args.check_market, args.run, args.backtest,
        args.report, args.forward, args.resume_forward, args.resolve_pending,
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
        if args.strategy:
            require(args.strategy in STRATEGIES, "Неизвестная стратегия: " + args.strategy)
            C.ONLY_STRATEGY = args.strategy
            logger.info("Тестируется только стратегия: %s", args.strategy)
        if args.backtest:
            return run_backtest(args)
        if args.report:
            mode = "forward" if args.forward else "live"
            state = load_state(mode)
            print(report_text(state))
            return 0
        if args.resolve_pending:
            return resolve_pending(args.resolve_pending)
        if args.resume_forward:
            with run_lock():
                state = load_state("forward")
                message = resume_state(state, now())
                save_state(state)
                print(message)
                return int(state["paused"])
        if args.forward:
            return run_once(forward=True)
        if args.run:
            return run_once(forward=False)
        return demo()
    except KeyboardInterrupt:
        logger.info("Остановка оператором.")
        return 130
    except BotError as exc:
        message = str(exc)
        for secret in (getattr(C, "TG_BOT_TOKEN", ""), getattr(C, "LLM_API_KEY", "")):
            if secret:
                message = message.replace(secret, "***")
        logger.error("ОШИБКА: %s", message[:400])
        return 1
    except Blocked as exc:
        logger.error("БЛОКИРОВКА: %s", str(exc))
        return 1
    except Exception as exc:
        logger.exception("НЕОЖИДАННАЯ ОШИБКА: %s", type(exc).__name__)
        return 1

if __name__ == "__main__":
    raise SystemExit(main())
