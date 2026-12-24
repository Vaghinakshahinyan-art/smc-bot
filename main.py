import os
import json
import time
import requests
import ccxt
import pandas as pd

SYMBOLS = [s.strip().upper() for s in os.getenv(
    "SYMBOLS",
    "MNTUSDT,RIVERUSDT,ZROUSDT,ARBUSDT,WLFIUSDT,GOLD(XAU)USDT"
).split(",") if s.strip()]

TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN")
TG_CHAT_ID = os.getenv("TG_CHAT_ID")
LLM_API_KEY = os.getenv("LLM_API_KEY")
LLM_URL = os.getenv("LLM_URL", "https://api.deepseek.com/chat/completions")
LLM_MODEL = os.getenv("LLM_MODEL", "deepseek-chat")

COOLDOWN_MIN = int(os.getenv("COOLDOWN_MIN", "60"))
MIN_SCORE = int(os.getenv("MIN_SCORE", "70"))
MIN_RR = float(os.getenv("MIN_RR", "1.5"))

def send_tg(text):
    requests.post(
        f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage",
        json={"chat_id": TG_CHAT_ID, "text": text},
        timeout=20,
    )

def fetch(symbol, tf, limit=200):
    ex = ccxt.mexc({"options": {"defaultType": "swap"}})
    raw = ex.fetch_ohlcv(symbol, timeframe=tf, limit=limit)
    df = pd.DataFrame(raw, columns=["ts", "open", "high", "low", "close", "volume"])
    return df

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
    highs, lows = swings(df, 3, 3)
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

def avg_volume(df, n=20):
    return float(df["volume"].tail(n).mean())

def get_last_signal_time(symbol):
    if not os.path.exists("last_signals.json"):
        return 0
    try:
        with open("last_signals.json", "r", encoding="utf-8") as f:
            data = json.load(f)
            return data.get(symbol, 0)
    except Exception:
        return 0

def save_last_signal_time(symbol, ts):
    data = {}
    if os.path.exists("last_signals.json"):
        try:
            with open("last_signals.json", "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            data = {}
    data[symbol] = ts
    with open("last_signals.json", "w", encoding="utf-8") as f:
        json.dump(data, f)

for SYMBOL in SYMBOLS:
    try:
        df4h = fetch(SYMBOL, "4h")
        df1h = fetch(SYMBOL, "1h")
        df15 = fetch(SYMBOL, "15m")
        df5 = fetch(SYMBOL, "5m")

        bias_4h = get_bias(df4h)
        bias_1h = get_bias(df1h)

        price = float(df5["close"].iloc[-1])
        atr5 = atr(df5, 14)
        vol5 = float(df5["volume"].iloc[-1])
        avg_vol5 = avg_volume(df5, 20)

        context = {
            "symbol": SYMBOL,
            "price": price,
            "bias_4h": bias_4h,
            "bias_1h": bias_1h,
            "atr_5m": round(atr5, 6),
            "last_volume_5m": round(vol5, 4),
            "avg_volume_20_5m": round(avg_vol5, 4),
            "last_candles_5m": df5[["open", "high", "low", "close", "volume"]].tail(30).to_dict(orient="records"),
        }

        prompt = f"""
Ты SMC-аналитик. Анализируй строго по данным.
Правила:
1) Торгуй только в сторону bias_4h и bias_1h. Если bias_4h=bullish — запрещены sell; если bias_4h=bearish — запрещены buy.
2) Вход только если на 5м есть подтверждение (CHoCH/MSS, сильная свеча, всплеск объёма > 1.3× среднего).
3) Стоп-лосс за экстремум, не ближе 1.2×atr_5m от входа.
4) R:R (TP1) минимум {MIN_RR}.
5) Оцени качество сетапа score от 0 до 100. Если score < {MIN_SCORE} — action="wait".
6) Если нет чёткого сетапа — action="wait".

Верни ТОЛЬКО валидный JSON без markdown:
{{"action":"buy|sell|wait","entry":0,"stop":0,"tp1":0,"score":0,"reason":""}}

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
        score = int(sig.get("score", 0))

        if action in ("buy", "sell") and score >= MIN_SCORE:
            try:
                entry = float(sig["entry"])
                stop = float(sig["stop"])
                tp1 = float(sig["tp1"])
            except Exception:
                print(f"{SYMBOL}: bad levels in signal")
                continue

            # 4H-фильтр на стороне кода
            if bias_4h == "bullish" and action == "sell":
                print(f"{SYMBOL}: blocked by 4H filter (sell against bullish 4H)")
                continue
            if bias_4h == "bearish" and action == "buy":
                print(f"{SYMBOL}: blocked by 4H filter (buy against bearish 4H)")
                continue

            # ATR-фильтр
            if abs(entry - stop) < 1.2 * atr5:
                print(f"{SYMBOL}: stop too close to entry (ATR filter)")
                continue

            rr = abs(tp1 - entry) / abs(entry - stop) if abs(entry - stop) > 0 else 0
            if rr < MIN_RR:
                print(f"{SYMBOL}: RR too low ({rr:.2f})")
                continue

            last_ts = get_last_signal_time(SYMBOL)
            now_ts = int(time.time())
            if now_ts - last_ts < COOLDOWN_MIN * 60:
                print(f"{SYMBOL}: skipped (cooldown)")
                continue

            msg = (
                f"{SYMBOL}\n"
                f"Action: {action}\n"
                f"Entry: {entry}\n"
                f"Stop: {stop}\n"
                f"TP1: {tp1}\n"
                f"RR: {rr:.2f}\n"
                f"Score: {score}\n"
                f"4H: {bias_4h} | 1H: {bias_1h}\n"
                f"Reason: {sig.get('reason')}"
            )
            send_tg(msg)
            save_last_signal_time(SYMBOL, now_ts)
            print(f"{SYMBOL}: Signal sent (score={score}, 4H={bias_4h}, 1H={bias_1h})")
        else:
            print(f"{SYMBOL}: No trade (action={action}, score={score}, 4H={bias_4h}, 1H={bias_1h})")

    except Exception as e:
        print(f"{SYMBOL} error:", e)
