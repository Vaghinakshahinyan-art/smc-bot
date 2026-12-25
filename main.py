import os
import json
import time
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

EX = ccxt.mexc({"options": {"defaultType": "swap"}, "enableRateLimit": True})

def send_tg(text):
    requests.post(
        f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage",
        json={"chat_id": TG_CHAT_ID, "text": text},
        timeout=20,
    )

def fetch(symbol, tf, limit=200):
    raw = EX.fetch_ohlcv(symbol, timeframe=tf, limit=limit)
    return pd.DataFrame(raw, columns=["ts", "open", "high", "low", "close", "volume"])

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

def swings(df, left=3, right=3):
    h, l = df["high"].values, df["low"].values
    highs, lows = [], []
    for i in range(left, len(df) - right):
        if h[i] == max(h[i-left:i+right+1]):
            highs.append(h[i])
        if l[i] == min(l[i-left:i+right+1]):
            lows.append(l[i])
    return highs[-3:], lows[-3:]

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
    return {
        "macd": round(float(line.iloc[-1]), 8),
        "signal": round(float(sig.iloc[-1]), 8),
        "hist": round(float(hist.iloc[-1]), 8),
    }

def rolling_vwap(df, n=96):
    tp = (df["high"] + df["low"] + df["close"]) / 3
    pv = tp * df["volume"]
    vol_sum = df["volume"].rolling(n).sum().iloc[-1]
    if vol_sum == 0:
        return round(float(df["close"].iloc[-1]), 8)
    return round(float(pv.rolling(n).sum().iloc[-1] / vol_sum), 8)

def avg_volume(df, n=20):
    return float(df["volume"].tail(n).mean())

def get_funding(symbol):
    try:
        fr = EX.fetch_funding_rate(symbol)
        return round(float(fr.get("fundingRate", 0)), 6)
    except Exception:
        return None

def get_oi(symbol):
    try:
        o = EX.fetch_open_interest(symbol)
        v = o.get("openInterestAmount") or o.get("openInterestValue")
        return round(float(v), 2) if v is not None else None
    except Exception:
        return None

def get_last_signal_time(symbol):
    if not os.path.exists("/root/last_signals.json"):
        return 0
    try:
        with open("/root/last_signals.json", "r", encoding="utf-8") as f:
            return json.load(f).get(symbol, 0)
    except Exception:
        return 0

def save_last_signal_time(symbol, ts):
    data = {}
    if os.path.exists("/root/last_signals.json"):
        try:
            with open("/root/last_signals.json", "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            data = {}
    data[symbol] = ts
    with open("/root/last_signals.json", "w", encoding="utf-8") as f:
        json.dump(data, f)

try:
    df_btc = fetch("BTCUSDT", "15m", 80)
    btc_ret = df_btc["close"].pct_change().dropna().tail(30).values
except Exception:
    btc_ret = None

for SYMBOL in SYMBOLS:
    try:
        df1M = fetch_tf(SYMBOL, "1M", 60)
        df1w = fetch_tf(SYMBOL, "1w", 100)
        df1d = fetch_tf(SYMBOL, "1d", 120)
        df12h = fetch_tf(SYMBOL, "12h", 60)
        df6h = fetch_tf(SYMBOL, "6h", 60)
        df4h = fetch_tf(SYMBOL, "4h", 150)
        df1h = fetch_tf(SYMBOL, "1h", 150)
        df15 = fetch_tf(SYMBOL, "15m", 150)

        bias_1M = get_bias(df1M, 2, 2)
        bias_1w = get_bias(df1w, 2, 2)
        bias_1d = get_bias(df1d, 3, 3)
        bias_12h = get_bias(df12h, 2, 2)
        bias_6h = get_bias(df6h, 2, 2)
        bias_4h = get_bias(df4h, 3, 3)
        bias_1h = get_bias(df1h, 3, 3)

        price = float(df15["close"].iloc[-1])
        atr15_s = atr_series(df15, 14)
        atr15 = float(atr15_s.iloc[-1])
        atr_mean = float(atr15_s.tail(50).mean())
        vol_ratio = (atr15 / atr_mean) if atr_mean > 0 else 1.0
        vol_state = "low" if vol_ratio < 0.6 else ("high" if vol_ratio > 2.5 else "normal")

        min_stop_dist = max(1.5 * atr15, price * MIN_STOP_PCT / 100.0)

        vol15 = float(df15["volume"].iloc[-1])
        avg_vol15 = avg_volume(df15, 20)
        rsi15_s = rsi_series(df15, 14)
        rsi15 = round(float(rsi15_s.iloc[-1]), 2)
        rsi1h = round(float(rsi_series(df1h, 14).iloc[-1]), 2)
        vwap15 = rolling_vwap(df15, 96)
        funding = get_funding(SYMBOL)
        oi = get_oi(SYMBOL)

        corr = None
        if btc_ret is not None and len(btc_ret) == 30:
            if SYMBOL == "BTCUSDT":
                corr = 1.0
            else:
                ret = df15["close"].pct_change().dropna().tail(30).values
                if len(ret) == 30:
                    try:
                        corr = round(float(np.corrcoef(ret, btc_ret)[0, 1]), 2)
                    except Exception:
                        corr = None

        h15, l15 = swings(df15, 3, 3)
        context = {
            "symbol": SYMBOL,
            "price": price,
            "bias_1M": bias_1M,
            "bias_1w": bias_1w,
            "bias_1d": bias_1d,
            "bias_12h": bias_12h,
            "bias_6h": bias_6h,
            "bias_4h": bias_4h,
            "bias_1h": bias_1h,
            "atr_15m": round(atr15, 8),
            "min_stop_pct": MIN_STOP_PCT,
            "min_stop_dist": round(min_stop_dist, 8),
            "volatility_state": vol_state,
            "vol_ratio_15m": round(vol15 / avg_vol15, 2) if avg_vol15 > 0 else 0,
            "vwap_15m_24h": vwap15,
            "ema20_15m": ema(df15, 20),
            "ema50_15m": ema(df15, 50),
            "rsi_15m": rsi15,
            "rsi_1h": rsi1h,
            "macd_15m": macd(df15),
            "macd_1h": macd(df1h),
            "ema20_1h": ema(df1h, 20),
            "ema50_1h": ema(df1h, 50),
            "funding_rate": funding,
            "open_interest": oi,
            "btc_corr_15m": corr,
            "swings_15m": {
                "highs": [round(float(x), 8) for x in h15[-3:]],
                "lows": [round(float(x), 8) for x in l15[-3:]],
            },
            "last_candles_15m": df15[["open", "high", "low", "close", "volume"]].tail(20).to_dict(orient="records"),
        }

        prompt = f"""
Ты swing/intraday аналитик. СКАЛЬПИНГ ЗАПРЕЩЁН. Горизонт сделки: от 1 часа до нескольких дней.

СТРАТЕГИИ:
1) SMC — sweep ликвидности на 15m/1H + CHoCH/MSS + OB/FVG.
2) TrendPullback — тренд 1D/4H + откат на 1H/15m к EMA20/50 + разворотная структура.
3) Breakout — пробой swing high/low на 1H или 15m + объём > 1.5x + удержание.

ЖЁСТКИЕ ПРАВИЛА:
- Не торгуй против bias_1d и bias_4h.
- Если bias_1M и bias_1w оба против направления — score<50 или wait.
- Стоп-лосс обязан быть не ближе min_stop_dist (= max(1.5*atr_15m, {MIN_STOP_PCT}% цены)) и за структурным экстремумом.
- R:R до TP1 минимум {MIN_RR}. TP2 — следующий уровень или 2×TP1.
- Если такой стоп невозможен или RR не выходит — action="wait".
- Никаких микро-стопов и входов на 5м шуме.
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

        if action in ("buy", "sell") and score >= MIN_SCORE:
            entry, stop, tp1 = float(sig["entry"]), float(sig["stop"]), float(sig["tp1"])
            tp2 = sig.get("tp2", tp1)

            if abs(entry - price) / price > 0.03:
                print(f"{SYMBOL}: entry too far from price"); continue

            if (bias_1d == "bullish" and action == "sell") or (bias_1d == "bearish" and action == "buy"):
                print(f"{SYMBOL}: blocked by 1D"); continue
            if (bias_4h == "bullish" and action == "sell") or (bias_4h == "bearish" and action == "buy"):
                print(f"{SYMBOL}: blocked by 4H"); continue

            macro_oppose = (
                (bias_1M == "bullish" and bias_1w == "bullish" and action == "sell") or
                (bias_1M == "bearish" and bias_1w == "bearish" and action == "buy")
            )
            if macro_oppose and score < 85:
                print(f"{SYMBOL}: macro 1M+1W oppose (score {score} < 85)"); continue

            if abs(entry - stop) < min_stop_dist:
                print(f"{SYMBOL}: stop too tight (scalping blocked)"); continue

            if action == "buy" and not (stop < entry < tp1):
                print(f"{SYMBOL}: invalid buy levels"); continue
            if action == "sell" and not (stop > entry > tp1):
                print(f"{SYMBOL}: invalid sell levels"); continue

            rr = abs(tp1 - entry) / abs(entry - stop) if abs(entry - stop) > 0 else 0
            if rr < MIN_RR:
                print(f"{SYMBOL}: RR too low ({rr:.2f})"); continue

            now_ts = int(time.time())
            if now_ts - get_last_signal_time(SYMBOL) < COOLDOWN_MIN * 60:
                print(f"{SYMBOL}: cooldown"); continue

            stop_pct = abs(entry - stop) / entry * 100
            msg = (
                f"{SYMBOL}\n"
                f"Strategy: {strategy}\n"
                f"Action: {action}\n"
                f"Entry: {entry}\n"
                f"Stop: {stop} ({stop_pct:.2f}%)\n"
                f"TP1: {tp1}\n"
                f"TP2: {tp2}\n"
                f"RR: {rr:.2f}\n"
                f"Score: {score}\n"
                f"1M: {bias_1M} | 1W: {bias_1w} | 1D: {bias_1d}\n"
                f"12H: {bias_12h} | 6H: {bias_6h} | 4H: {bias_4h} | 1H: {bias_1h}\n"
                f"ATR15: {atr15:.6f} | MinStop: {min_stop_dist:.6f}\n"
                f"VWAP15: {vwap15} | RSI15: {rsi15} | CorrBTC: {corr}\n"
                f"Funding: {funding} | OI: {oi}\n"
                f"Reason: {sig.get('reason')}"
            )
            send_tg(msg)
            save_last_signal_time(SYMBOL, now_ts)
            print(f"{SYMBOL}: Signal sent [{strategy}] score={score} stop_pct={stop_pct:.2f}%")
        else:
            print(f"{SYMBOL}: No trade (action={action}, strategy={strategy}, score={score}, 1M={bias_1M}, 1W={bias_1w}, 1D={bias_1d}, 4H={bias_4h}, 1H={bias_1h})")

    except Exception as e:
        print(f"{SYMBOL} error:", e)
