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

COOLDOWN_MIN = int(os.getenv("COOLDOWN_MIN", "60"))
MIN_SCORE = int(os.getenv("MIN_SCORE", "70"))
MIN_RR = float(os.getenv("MIN_RR", "1.5"))

EX = ccxt.mexc({
    "options": {"defaultType": "swap"},
    "enableRateLimit": True,
})

def send_tg(text):
    requests.post(
        f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage",
        json={"chat_id": TG_CHAT_ID, "text": text},
        timeout=20,
    )

def fetch(symbol, tf, limit=200):
    raw = EX.fetch_ohlcv(symbol, timeframe=tf, limit=limit)
    return pd.DataFrame(raw, columns=["ts", "open", "high", "low", "close", "volume"])

def swings(df, left=3, right=3):
    h, l = df["high"].values, df["low"].values
    highs, lows = [], []
    for i in range(left, len(df) - right):
        if h[i] == max(h[i-left:i+right+1]):
            highs.append(h[i])
        if l[i] == min(l[i-left:i+right+1]):
            lows.append(l[i])
    return highs[-3:], lows[-3:]

def get_bias(df):
    highs, lows = swings(df)
    if len(highs) < 2 or len(lows) < 2:
        return "neutral"
    if highs[-1] > highs[-2] and lows[-1] > lows[-2]:
        return "bullish"
    if highs[-1] < highs[-2] and lows[-1] < lows[-2]:
        return "bearish"
    return "neutral"

def atr(df, n=14):
    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - df["close"].shift()).abs(),
        (df["low"] - df["close"].shift()).abs(),
    ], axis=1).max(axis=1)
    return float(tr.rolling(n).mean().iloc[-1])

def ema(df, n):
    return round(float(df["close"].ewm(span=n, adjust=False).mean().iloc[-1]), 8)

def rsi(df, n=14):
    delta = df["close"].diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1/n, min_periods=n).mean()
    avg_loss = loss.ewm(alpha=1/n, min_periods=n).mean()
    rs = avg_gain / avg_loss.replace(0, np.nan)
    val = 100 - (100 / (1 + rs))
    return round(float(val.iloc[-1]), 2) if not pd.isna(val.iloc[-1]) else 50.0

def macd(df):
    ema12 = df["close"].ewm(span=12, adjust=False).mean()
    ema26 = df["close"].ewm(span=26, adjust=False).mean()
    macd_line = ema12 - ema26
    signal_line = macd_line.ewm(span=9, adjust=False).mean()
    hist = macd_line - signal_line
    return {
        "macd": round(float(macd_line.iloc[-1]), 8),
        "signal": round(float(signal_line.iloc[-1]), 8),
        "hist": round(float(hist.iloc[-1]), 8),
    }

def avg_volume(df, n=20):
    return float(df["volume"].tail(n).mean())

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

for SYMBOL in SYMBOLS:
    try:
        df1d = fetch(SYMBOL, "1d", 120)
        df4h = fetch(SYMBOL, "4h", 200)
        df1h = fetch(SYMBOL, "1h", 200)
        df15 = fetch(SYMBOL, "15m", 200)
        df5 = fetch(SYMBOL, "5m", 200)

        bias_1d = get_bias(df1d)
        bias_4h = get_bias(df4h)
        bias_1h = get_bias(df1h)

        price = float(df5["close"].iloc[-1])
        atr5 = atr(df5)
        vol5 = float(df5["volume"].iloc[-1])
        avg_vol5 = avg_volume(df5)
        h15, l15 = swings(df15)

        context = {
            "symbol": SYMBOL,
            "price": price,
            "bias_1d": bias_1d,
            "bias_4h": bias_4h,
            "bias_1h": bias_1h,
            "atr_5m": round(atr5, 8),
            "vol_ratio_5m": round(vol5 / avg_vol5, 2) if avg_vol5 > 0 else 0,
            "ema20_15m": ema(df15, 20),
            "ema50_15m": ema(df15, 50),
            "rsi_15m": rsi(df15),
            "macd_15m": macd(df15),
            "ema20_1h": ema(df1h, 20),
            "ema50_1h": ema(df1h, 50),
            "rsi_1h": rsi(df1h),
            "macd_1h": macd(df1h),
            "swings_15m": {"highs": [round(float(x), 8) for x in h15[-3:]], "lows": [round(float(x), 8) for x in l15[-3:]]},
            "last_candles_5m": df5[["open", "high", "low", "close", "volume"]].tail(25).to_dict(orient="records"),
        }

        prompt = f"""
Ты — строгий SMC и Price Action аналитик. Оцени данные и выбери стратегию или wait.

СТРАТЕГИИ (выбери одну, если есть чёткий сетап):
1) SMC: sweep ликвидности (прокол хая/лоя и возврат) + CHoCH/MSS на 5m + зона OB/FVG.
2) TrendPullback: тренд по 1D и 4H в одну сторону; откат на 15m/1h к EMA20/50 + разворотная свеча на 5m.
3) Breakout: пробой swing high/low на 15m/1h + объём > 1.5× среднего + импульс RSI/MACD.

ПРАВИЛА:
- Не торгуй против 1D и 4H. Если bias_1d или bias_4h противоречит направлению — action="wait".
- Вход только с подтверждением на 5m.
- Стоп за экстремум, дистанция не меньше 1.2×atr_5m.
- R:R до TP1 минимум {MIN_RR}; TP2 можно указать как 2×TP1 или дальше.
- score от 0 до 100. Если score < {MIN_SCORE} — action="wait".
- Если нет чёткого сетапа — action="wait".

Верни ТОЛЬКО валидный JSON без markdown:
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
        strategy = sig.get("strategy", "Unknown")
        score = int(sig.get("score", 0))

        if action in ("buy", "sell") and score >= MIN_SCORE:
            entry, stop, tp1 = float(sig["entry"]), float(sig["stop"]), float(sig["tp1"])
            tp2 = sig.get("tp2", tp1)

            if (bias_1d == "bullish" and action == "sell") or (bias_1d == "bearish" and action == "buy"):
                print(f"{SYMBOL}: blocked by 1D filter")
                continue
            if (bias_4h == "bullish" and action == "sell") or (bias_4h == "bearish" and action == "buy"):
                print(f"{SYMBOL}: blocked by 4H filter")
                continue
            if abs(entry - stop) < 1.2 * atr5:
                print(f"{SYMBOL}: stop too close")
                continue

            rr = abs(tp1 - entry) / abs(entry - stop) if abs(entry - stop) > 0 else 0
            if rr < MIN_RR:
                print(f"{SYMBOL}: RR too low ({rr:.2f})")
                continue

            now_ts = int(time.time())
            if now_ts - get_last_signal_time(SYMBOL) < COOLDOWN_MIN * 60:
                print(f"{SYMBOL}: cooldown")
                continue

            msg = (
                f"{SYMBOL}\n"
                f"Strategy: {strategy}\n"
                f"Action: {action}\n"
                f"Entry: {entry}\n"
                f"Stop: {stop}\n"
                f"TP1: {tp1}\n"
                f"TP2: {tp2}\n"
                f"RR: {rr:.2f}\n"
                f"Score: {score}\n"
                f"1D: {bias_1d} | 4H: {bias_4h} | 1H: {bias_1h}\n"
                f"Reason: {sig.get('reason')}"
            )
            send_tg(msg)
            save_last_signal_time(SYMBOL, now_ts)
            print(f"{SYMBOL}: Signal sent [{strategy}] score={score}")
        else:
            print(f"{SYMBOL}: No trade (action={action}, strategy={strategy}, score={score}, 1D={bias_1d}, 4H={bias_4h}, 1H={bias_1h})")

    except Exception as e:
        print(f"{SYMBOL} error:", e)
