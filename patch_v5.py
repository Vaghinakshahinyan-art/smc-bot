from pathlib import Path
import sys

p = Path("/root/main.py")
s = p.read_text(encoding="utf-8")

if "CycleSync" in s:
    print("CycleSync already present — skip.")
    sys.exit(0)

has_v3 = "rs_4h" in s
has_v4 = "LLM_MODEL_STRONG" in s
print(f"Status: v3(RS/expiry)={has_v3}, v4(hybrid)={has_v4}")

def rep(name, old, new, required=True):
    global s
    if old not in s:
        if required:
            print("ANCHOR NOT FOUND:", name); sys.exit(1)
        print("skip:", name); return False
    s = s.replace(old, new, 1)
    print("OK:", name); return True

# 1) STRATEGIES
rep("strategies",
    'STRATEGIES = {"SMC", "TrendPullback", "Breakout"}',
    'STRATEGIES = {"SMC", "TrendPullback", "Breakout", "CycleSync"}')

# 2) helpers before evaluate
new_funcs = '''
def three_candle_model(df):
    if len(df) < 3:
        return {"bull": False, "bear": False}
    c1, c2, c3 = df.iloc[-3], df.iloc[-2], df.iloc[-1]
    c1_h, c1_l = float(c1["high"]), float(c1["low"])
    c2_h, c2_l, c2_c = float(c2["high"]), float(c2["low"]), float(c2["close"])
    c3_h, c3_l, c3_c = float(c3["high"]), float(c3["low"]), float(c3["close"])
    c3_o = float(c3["open"])
    out = {"bull": False, "bear": False}
    if c2_l < c1_l and c1_l <= c2_c <= c1_h and c3_l >= c2_l and c3_c > c3_o and c3_c > c2_c:
        out["bull"] = True
    if c2_h > c1_h and c1_l <= c2_c <= c1_h and c3_h <= c2_h and c3_c < c3_o and c3_c < c2_c:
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
        return {"body_ratio": 0.0, "upper_tail_ratio": 1.0, "lower_tail_ratio": 1.0, "is_bull": cl >= op}
    body = abs(cl - op)
    return {
        "body_ratio": round(body / rng, 3),
        "upper_tail_ratio": round((hi - max(op, cl)) / rng, 3),
        "lower_tail_ratio": round((min(op, cl) - lo) / rng, 3),
        "is_bull": cl > op,
    }


def detect_fake_bos(df):
    if len(df) < 3:
        return {"upside": False, "downside": False}
    try:
        highs, lows = all_swings(df.iloc[:-1], 3, 2)
    except Exception:
        return {"upside": False, "downside": False}
    last = df.iloc[-1]
    hi, lo, cl = float(last["high"]), float(last["low"]), float(last["close"])
    out = {"upside": False, "downside": False}
    if highs:
        ph = highs[-1][1]
        if hi > ph and cl < ph:
            out["upside"] = True
    if lows:
        pl = lows[-1][1]
        if lo < pl and cl > pl:
            out["downside"] = True
    return out


def build_cycle_sync(dfs):
    res = {}
    for tf in ("4h", "6h", "12h", "1d"):
        df = dfs.get(tf)
        if df is None or len(df) < 3:
            continue
        res[tf + "_model"] = three_candle_model(df)
        res[tf + "_candle"] = candle_metrics(df)
        res[tf + "_fake_bos"] = detect_fake_bos(df)
    return res


def evaluate('''
rep("add_funcs", "def evaluate(", new_funcs)

# 3) context cycle_sync
rep("ctx_cycle",
    '        oi_funding_eval=evaluate_oi_funding(price, h, oi30, oi60, funding, pctl, extreme),\n        smc_flags=flags,',
    '        oi_funding_eval=evaluate_oi_funding(price, h, oi30, oi60, funding, pctl, extreme),\n        cycle_sync=build_cycle_sync(dfs),\n        smc_flags=flags,')

# 4) prompt update
rep("prompt_head",
    'Три стратегии. SMC требует sweep + BOS/CHoCH + FVG или OB, флаг smc_bull_ready для buy, smc_bear_ready для sell.',
    'Четыре стратегии: SMC, TrendPullback, Breakout, CycleSync. SMC требует sweep + BOS/CHoCH + FVG или OB, флаг smc_bull_ready для buy, smc_bear_ready для sell. CycleSync: проверь cycle_sync.{4h,6h,12h,1d}_model.{bull|bear} = true (3-свечная модель: 2-я сняла экстремум 1-й и закрылась внутри неё, 3-я подтвердила). Для buy нужен bull=true хотя бы на одном из 4h/6h/12h/1d; для sell — bear=true. Учитывай body_ratio >= 0.6, tail_ratio <= 0.2; fake_bos — предупреждение против входа.')

rep("prompt_strategy",
    'strategy SMC/TrendPullback/Breakout/wait',
    'strategy SMC/TrendPullback/Breakout/CycleSync/wait')

# 5) remove expiry block (uniform 24/7)
exp_block = '    if c.get("is_expiry_day") and 0 <= c.get("minutes_to_expiry", 9999) <= 120:\n        return result("BLOCKED_EXPIRY")\n'
if exp_block in s:
    s = s.replace(exp_block, '', 1)
    print("OK: removed expiry block")

# 6) remove session priority hint from prompt
if ' Приоритет 12–16 UTC.' in s:
    s = s.replace(' Приоритет 12–16 UTC.', '', 1)
    print("OK: removed session priority hint")

# 7) remove expiry hint from prompt (if v3 added)
if ' При is_expiry_day и 0..120 мин до экспирации не входить.' in s:
    s = s.replace(' При is_expiry_day и 0..120 мин до экспирации не входить.', '', 1)
    print("OK: removed expiry hint")

# 8) CycleSync evaluate checks
rep("eval_cyclesync",
    '    if strategy == "SMC" and not flags["smc_" + side + "_ready"]:',
    '''    if strategy == "CycleSync":
        cy = c.get("cycle_sync", {})
        ok_model = any(cy.get(tf + "_model", {}).get(side, False) for tf in ("4h", "6h", "12h", "1d"))
        if not ok_model:
            return result("BLOCKED_CYCLESYNC_NO_MODEL")
        ok_body = False
        for tf in ("4h", "6h"):
            cm = cy.get(tf + "_candle", {})
            if cm and cm.get("body_ratio", 0) >= 0.6:
                ok_body = True
                break
        if not ok_body:
            return result("BLOCKED_CYCLESYNC_WEAK_BODY")
    if strategy == "SMC" and not flags["smc_" + side + "_ready"]:''')

p.write_text(s, encoding="utf-8")
print("PATCH5 OK")