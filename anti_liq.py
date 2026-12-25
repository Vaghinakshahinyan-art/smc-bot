import numpy as np
import pandas as pd

def _swings_list(df, left=3, right=2, lookback=40):
    sub = df.tail(lookback).reset_index(drop=True)
    h, l = sub["high"].values, sub["low"].values
    n = len(sub)
    highs, lows = [], []
    for i in range(left, n - right):
        if h[i] == max(h[i-left:i+right+1]):
            highs.append((i, float(h[i])))
        if l[i] == min(l[i-left:i+right+1]):
            lows.append((i, float(l[i])))
    return highs, lows

def detect_inducement(df15, df1h, price, atr_val):
    res = {
        "bull_unswept": False,
        "bear_unswept": False,
        "bull_level": None,
        "bear_level": None,
        "bull_swept": False,
        "bear_swept": False,
        "note": ""
    }
    try:
        h15, l15 = _swings_list(df15, 3, 2, 40)
        h1h, l1h = _swings_list(df1h, 3, 2, 40)
        lows = l15[-4:] + l1h[-3:]
        highs = h15[-4:] + h1h[-3:]
        recent15 = df15.tail(5)

        # Bullish inducement: minor low below current price within 0.5..3.5 ATR
        cand_lows = [x for x in lows if price - 3.5 * atr_val <= x[1] < price]
        if cand_lows:
            idm_low = max(cand_lows, key=lambda x: x[1])[1]
            res["bull_level"] = round(idm_low, 8)
            swept = bool((recent15["low"] < idm_low).any() and float(recent15["close"].iloc[-1]) > idm_low)
            res["bull_swept"] = swept
            if not swept:
                res["bull_unswept"] = True

        # Bearish inducement: minor high above current price
        cand_highs = [x for x in highs if price < x[1] <= price + 3.5 * atr_val]
        if cand_highs:
            idm_high = min(cand_highs, key=lambda x: x[1])[1]
            res["bear_level"] = round(idm_high, 8)
            swept = bool((recent15["high"] > idm_high).any() and float(recent15["close"].iloc[-1]) < idm_high)
            res["bear_swept"] = swept
            if not swept:
                res["bear_unswept"] = True

        if res["bull_unswept"] or res["bear_unswept"]:
            res["note"] = "Retail inducement not swept yet"
    except Exception as e:
        res["note"] = f"idm_error: {e}"
    return res

def check_displacement(df15, df1h, atr15):
    res = {"bull": False, "bear": False, "body_atr": 0.0, "vol_ratio": 0.0}
    try:
        sub = df15.tail(5).reset_index(drop=True)
        avg_vol = float(df15["volume"].tail(20).mean()) if len(df15) >= 20 else 0.0
        for i in range(len(sub) - 1, max(-1, len(sub) - 4), -1):
            c = float(sub.loc[i, "close"])
            o = float(sub.loc[i, "open"])
            v = float(sub.loc[i, "volume"])
            body = abs(c - o)
            vol_ratio = (v / avg_vol) if avg_vol > 0 else 0.0
            if body >= 1.2 * atr15 and vol_ratio >= 1.3:
                if c > o:
                    res["bull"] = True
                else:
                    res["bear"] = True
                res["body_atr"] = round(body / atr15, 2) if atr15 > 0 else 0.0
                res["vol_ratio"] = round(vol_ratio, 2)
                break

        # also check 1h last candle body
        if len(df1h) >= 20:
            tr1 = (df1h["high"] - df1h["low"]).tail(14).mean()
            last = df1h.iloc[-1]
            body1 = abs(float(last["close"]) - float(last["open"]))
            if tr1 and body1 >= 1.2 * float(tr1):
                if float(last["close"]) > float(last["open"]):
                    res["bull"] = True
                else:
                    res["bear"] = True
    except Exception as e:
        res["error"] = str(e)
    return res

def evaluate_oi_funding(price, df1h, oi_chg_30m, oi_chg_1h, funding, funding_pctl, funding_extreme):
    out = {
        "price_chg_1h_pct": 0.0,
        "penalty_buy": 0,
        "penalty_sell": 0,
        "block_buy": None,
        "block_sell": None,
        "summary": ""
    }
    try:
        if len(df1h) >= 2:
            c_prev = float(df1h["close"].iloc[-2])
            c_now = float(df1h["close"].iloc[-1])
            if c_prev > 0:
                out["price_chg_1h_pct"] = round((c_now - c_prev) / c_prev * 100, 2)
        chg = out["price_chg_1h_pct"]

        # Short covering: price up, OI down -> weak rally
        if chg > 0.3 and oi_chg_1h is not None and oi_chg_1h < -4.0:
            out["penalty_buy"] += 12
            if oi_chg_1h < -8.0:
                out["block_buy"] = "BLOCKED_OI_SHORT_COVERING"
            out["summary"] += "Short-covering rally (OI falling). "

        # Long liquidation: price down, OI down -> weak drop
        if chg < -0.3 and oi_chg_1h is not None and oi_chg_1h < -4.0:
            out["penalty_sell"] += 12
            if oi_chg_1h < -8.0:
                out["block_sell"] = "BLOCKED_OI_LONG_LIQUIDATION"
            out["summary"] += "Long-liquidation drop (OI falling). "

        # Aggressive long buildup: price up + OI sharply up
        if chg > 0.2 and oi_chg_1h is not None and oi_chg_1h > 8.0:
            out["penalty_sell"] += 8
            out["penalty_buy"] += 5
            out["summary"] += "Aggressive long buildup. "

        # Aggressive short buildup: price down + OI sharply up
        if chg < -0.2 and oi_chg_1h is not None and oi_chg_1h > 8.0:
            out["penalty_buy"] += 8
            out["penalty_sell"] += 5
            out["summary"] += "Aggressive short buildup. "

        # Extreme funding against crowd
        if funding_extreme and funding is not None:
            if funding > 0:
                out["penalty_buy"] += 10
                if funding_pctl is not None and funding_pctl >= 95:
                    out["block_buy"] = "BLOCKED_FUNDING_CROWD_LONG"
                out["summary"] += "Funding extreme positive. "
            elif funding < 0:
                out["penalty_sell"] += 10
                if funding_pctl is not None and funding_pctl <= 5:
                    out["block_sell"] = "BLOCKED_FUNDING_CROWD_SHORT"
                out["summary"] += "Funding extreme negative. "
    except Exception as e:
        out["summary"] = f"oi_eval_error: {e}"
    return out

def adjust_stop_away_from_pools(action, entry, stop, eqh_pools, eql_pools, atr_val):
    adjusted = False
    try:
        buf = 0.35 * atr_val
        if action == "buy":
            for z in (eql_pools or []):
                lvl = float(z.get("level", 0))
                if lvl > 0 and lvl < entry and abs(stop - lvl) <= buf:
                    new_stop = min(stop, lvl - buf)
                    if new_stop < entry:
                        stop = new_stop
                        adjusted = True
        else:
            for z in (eqh_pools or []):
                lvl = float(z.get("level", 0))
                if lvl > 0 and lvl > entry and abs(stop - lvl) <= buf:
                    new_stop = max(stop, lvl + buf)
                    if new_stop > entry:
                        stop = new_stop
                        adjusted = True
    except Exception:
        pass
    return entry, stop, adjusted