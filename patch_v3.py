from pathlib import Path
import sys

p = Path("/root/main.py")
s = p.read_text(encoding="utf-8")

def rep(name, old, new):
    global s
    if old not in s:
        print("ANCHOR NOT FOUND:", name)
        sys.exit(1)
    s = s.replace(old, new, 1)
    print("OK:", name)

# 1. globals_for_run: btc_ret_1h, btc_ret_4h
old = '''    def sentiment():
        item = get_json("https://api.alternative.me/fng/?limit=1")["data"][0]
        return {"value": int(item["value"]), "classification": item.get("value_classification")}

    return {
        "btc_regime": optional("BTC", btc_trend, "neutral"),
        "fear_greed": optional("F&G", sentiment),
        "btc_dominance": optional("BTC dominance", fetch_btc_dominance),
        "btc_ret": optional("Доходности BTC", lambda: returns(fetch(ex, "BTCUSDT", "15m", 80, ms))),
    }'''
new = '''    def sentiment():
        item = get_json("https://api.alternative.me/fng/?limit=1")["data"][0]
        return {"value": int(item["value"]), "classification": item.get("value_classification")}

    try:
        _b1h = fetch(ex, "BTCUSDT", "1h", 5, ms)
        btc_ret_1h = float(_b1h.close.iloc[-1] / _b1h.close.iloc[-2] - 1) if len(_b1h) >= 2 else 0.0
    except Exception:
        btc_ret_1h = 0.0
    try:
        _b4h = fetch(ex, "BTCUSDT", "4h", 5, ms)
        btc_ret_4h = float(_b4h.close.iloc[-1] / _b4h.close.iloc[-2] - 1) if len(_b4h) >= 2 else 0.0
    except Exception:
        btc_ret_4h = 0.0

    return {
        "btc_regime": optional("BTC", btc_trend, "neutral"),
        "fear_greed": optional("F&G", sentiment),
        "btc_dominance": optional("BTC dominance", fetch_btc_dominance),
        "btc_ret": optional("Доходности BTC", lambda: returns(fetch(ex, "BTCUSDT", "15m", 80, ms))),
        "btc_ret_1h": btc_ret_1h,
        "btc_ret_4h": btc_ret_4h,
    }'''
rep("globals_ret", old, new)

# 2. build_context: RS + expiry
old = '''    ret = returns(a)
    c = dict('''
new = '''    ret = returns(a)
    try:
        _p1h = float(h.close.iloc[-1] / h.close.iloc[-2] - 1) if len(h) >= 2 else 0.0
        _p4h = float(f.close.iloc[-1] / f.close.iloc[-2] - 1) if len(f) >= 2 else 0.0
    except Exception:
        _p1h, _p4h = 0.0, 0.0
    rs_1h = round((_p1h - shared.get("btc_ret_1h", 0.0)) * 100, 2)
    rs_4h = round((_p4h - shared.get("btc_ret_4h", 0.0)) * 100, 2)
    import calendar as _cal
    _last_day = _cal.monthrange(t.year, t.month)[1]
    _last_fri = max(d for d in range(_last_day - 6, _last_day + 1) if datetime(t.year, t.month, d, tzinfo=UTC).weekday() == 4)
    _exp_dt = datetime(t.year, t.month, _last_fri, 8, 0, tzinfo=UTC)
    is_expiry_day = t.date() == _exp_dt.date()
    minutes_to_expiry = int((_exp_dt - t).total_seconds() / 60)
    c = dict('''
rep("build_rs", old, new)

# 3. build_context: fields
old = '''        btc_corr_15m=correlation(ret, shared["btc_ret"]),
        btc_regime=shared["btc_regime"],'''
new = '''        btc_corr_15m=correlation(ret, shared["btc_ret"]),
        rs_1h=rs_1h,
        rs_4h=rs_4h,
        is_expiry_day=is_expiry_day,
        minutes_to_expiry=minutes_to_expiry,
        btc_regime=shared["btc_regime"],'''
rep("build_fields", old, new)

# 4. evaluate: soft 1D
old = '''    for tf in ("1d", "4h"):
        if c["bias_" + tf] == opp + "ish":
            return result("BLOCKED_" + tf.upper())'''
new = '''    if c["bias_4h"] == opp + "ish":
        return result("BLOCKED_4H")
    if c["bias_1d"] == opp + "ish":
        _strong_align = (c["bias_12h"] == side + "ish" and c["bias_6h"] == side + "ish" and c["bias_4h"] == side + "ish" and c["bias_1h"] == side + "ish")
        if not (_strong_align and score >= 85):
            return result("BLOCKED_1D")'''
rep("eval_1d", old, new)

# 5. evaluate: expiry
old = '''    if score < MIN_SCORE:
        return result("BLOCKED_SCORE")'''
new = '''    if score < MIN_SCORE:
        return result("BLOCKED_SCORE")
    if c.get("is_expiry_day") and 0 <= c.get("minutes_to_expiry", 9999) <= 120:
        return result("BLOCKED_EXPIRY")'''
rep("eval_expiry", old, new)

# 6. evaluate: RS hard block
old = '''    if strategy == "SMC" and not flags["smc_" + side + "_ready"]:
        return result("BLOCKED_SMC_MISSING_" + side.upper())'''
new = '''    if action == "buy" and c.get("rs_4h", 0) < -0.5:
        return result("BLOCKED_RS_BTC")
    if action == "sell" and c.get("rs_4h", 0) > 0.5:
        return result("BLOCKED_RS_BTC")
    if strategy == "SMC" and not flags["smc_" + side + "_ready"]:
        return result("BLOCKED_SMC_MISSING_" + side.upper())'''
rep("eval_rs", old, new)

# 7. evaluate: soft short squeeze
old = '''        if oi.get("block_" + action):
            return result(oi["block_" + action])'''
new = '''        oi_block = oi.get("block_" + action)
        if oi_block:
            _sq_ok = (
                oi_block in ("BLOCKED_OI_SHORT_COVERING", "BLOCKED_OI_LONG_LIQUIDATION")
                and c.get("displacement", {}).get(side, False)
                and ((action == "buy" and c.get("rs_4h", 0) > 0) or (action == "sell" and c.get("rs_4h", 0) < 0))
                and (c["bias_4h"] == side + "ish" or c["bias_6h"] == side + "ish")
            )
            if not _sq_ok:
                return result(oi_block)'''
rep("eval_squeeze", old, new)

# 8. prompt
old = '''Против 1D или 4H нельзя. При score < 85 исключи сделки против 1M и 1W вместе, пяти таймфреймов, BTC или дивергенции 4H.'''
new = '''Против 4H нельзя всегда. Против 1D можно только при выравнивании 12H+6H+4H+1H в сторону сделки и score >= 85. При score < 85 исключи сделки против 1M и 1W вместе, пяти таймфреймов, BTC или дивергенции 4H. RS к BTC: rs_4h > 0 = лидер (приоритет buy), rs_4h < 0 = лаггард (снижай score или wait). При is_expiry_day и 0..120 мин до экспирации не входить.'''
rep("prompt_rs", old, new)

p.write_text(s, encoding="utf-8")
print("PATCH3 OK")