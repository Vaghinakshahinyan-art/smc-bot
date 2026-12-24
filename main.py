import os
import json
import time
import requests
import ccxt
import pandas as pd

SYMBOLS = [s.strip().upper() for s in os.getenv(
    "SYMBOLS",
    "MNTUSDT,RIVERUSDT,ZROUSDT,ARBUSDT,WLFIUSDT,1000PEPEUSDT"
).split(",") if s.strip()]

TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN")
TG_CHAT_ID = os.getenv("TG_CHAT_ID")
LLM_API_KEY = os.getenv("LLM_API_KEY")
LLM_URL = os.getenv("LLM_URL", "https://api.deepseek.com/chat/completions")
LLM_MODEL = os.getenv("LLM_MODEL", "deepseek-chat")

# антиспам: сколько минут не повторять сигнал по одной монете
COOLDOWN_MIN = int(os.getenv("COOLDOWN_MIN", "60"))

def send_tg(text):
    requests.post(
        f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage",
        json={"chat_id": TG_CHAT_ID, "text": text},
        timeout=20,
    )

def fetch(tf, limit=200):
    ex = ccxt.mexc({"options": {"defaultType": "swap"}})
    raw = ex.fetch_ohlcv(SYMBOL, timeframe=tf, limit=limit)
    df = pd.DataFrame(raw, columns=["ts", "open", "high", "low", "close", "volume"])
    return df

def swings(df):
    h, l = df["high"].values, df["low"].values
    highs, lows = [], []
    for i in range(3, len(df) - 3):
        if h[i] == max(h[i-3:i+4]):
            highs.append(h[i])
        if l[i] == min(l[i-3:i+4]):
            lows.append(l[i])
    return highs[-3:], lows[-3:]

def get_last_signal_time(symbol):
    """Читает время последнего сигнала по монете из локального файла."""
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
        df1h = fetch("1h")
        df15 = fetch("15m")
        df5 = fetch("5m")

        h1, l1 = swings(df1h)
        bias = "neutral"
        if len(h1) >= 2 and len(l1) >= 2:
            if h1[-1] > h1[-2] and l1[-1] > l1[-2]:
                bias = "bullish"
            elif h1[-1] < h1[-2] and l1[-1] < l1[-2]:
                bias = "bearish"

        price = float(df5["close"].iloc[-1])
        context = {
            "symbol": SYMBOL,
            "price": price,
            "bias_1h": bias,
            "last_candles_5m": df5[["open", "high", "low", "close"]].tail(20).to_dict(orient="records"),
        }

        prompt = f"""
Ты SMC-аналитик. По данным реши: buy / sell / wait.
Торгуй только в сторону bias_1h.
Если нет сетапа — wait.
Верни только JSON:
{{"action":"buy|sell|wait","entry":0,"stop":0,"tp1":0,"confidence":0,"reason":""}}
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

        if sig.get("action") in ("buy", "sell"):
            last_ts = get_last_signal_time(SYMBOL)
            now_ts = int(time.time())
            if now_ts - last_ts < COOLDOWN_MIN * 60:
                print(f"{SYMBOL}: Signal skipped (cooldown)")
                continue

            msg = (
                f"{SYMBOL}\n"
                f"Action: {sig['action']}\n"
                f"Entry: {sig.get('entry')}\n"
                f"Stop: {sig.get('stop')}\n"
                f"TP1: {sig.get('tp1')}\n"
                f"Confidence: {sig.get('confidence')}\n"
                f"Reason: {sig.get('reason')}"
            )
            send_tg(msg)
            save_last_signal_time(SYMBOL, now_ts)
            print(f"{SYMBOL}: Signal sent")
        else:
            print(f"{SYMBOL}: No trade", sig)

    except Exception as e:
        print(f"{SYMBOL} error:", e)