import re
import runpy

SRC = "/root/main.py"
DST = "/root/main_patched.py"

with open(SRC, "r", encoding="utf-8") as f:
    code = f.read()

# 1. Inject anti_liq calls after breakout_retest
anchor1 = "            retest = breakout_retest(df15, atr15)"
if anchor1 not in code:
    anchor1 = "        retest = breakout_retest(df15, atr15)"

inject1 = anchor1 + """
            from anti_liq import detect_inducement, check_displacement, evaluate_oi_funding, adjust_stop_away_from_pools
            idm = detect_inducement(df15, df1h, price, atr15)
            disp = check_displacement(df15, df1h, atr15)
            oi_eval = evaluate_oi_funding(price, df1h, oi_chg_30m, oi_chg_1h, funding, funding_pctl, funding_extreme)"""

if anchor1 in code:
    code = code.replace(anchor1, inject1, 1)
else:
    print("WARN anchor1 not found")

# 2. Add context keys
anchor2 = '                "breakout_retest": retest,'
if anchor2 not in code:
    anchor2 = '            "breakout_retest": retest,'

inject2 = anchor2 + """
                "inducement": idm,
                "displacement": disp,
                "oi_funding_eval": oi_eval,"""

if anchor2 in code:
    code = code.replace(anchor2, inject2, 1)
else:
    print("WARN anchor2 not found")

# 3. Prompt extra rules
anchor3 = "- Стоп за экстремум и не ближе min_stop_dist"
inject3 = (
    "- Inducement (IDM): если inducement.bull_unswept=true, не покупай без снятия приманки (score<85 → wait). "
    "Если inducement.bear_unswept=true, не продавай без снятия (score<85 → wait).\n"
    "- Displacement: для SMC обязателен displacement.bull=true (buy) / displacement.bear=true (sell) при score<85.\n"
    "- OI/Funding: учитывай oi_funding_eval (short covering, long liquidation, buildup, funding extreme).\n"
) + anchor3

if anchor3 in code:
    code = code.replace(anchor3, inject3, 1)
else:
    print("WARN anchor3 not found")

# 4. Apply OI penalty before score check
anchor4 = '            score = int(sig.get("score", 0))'
if anchor4 not in code:
    anchor4 = '        score = int(sig.get("score", 0))'

if anchor4 in code:
    # detect indentation dynamically
    ind_score = anchor4[:len(anchor4) - len(anchor4.lstrip())]
    inject4 = (
        anchor4
        + f"\n{ind_score}if action == 'buy' and oi_eval:\n"
        + f"{ind_score}    score = max(0, score - int(oi_eval.get('penalty_buy', 0)))\n"
        + f"{ind_score}elif action == 'sell' and oi_eval:\n"
        + f"{ind_score}    score = max(0, score - int(oi_eval.get('penalty_sell', 0)))"
    )
    code = code.replace(anchor4, inject4, 1)
else:
    print("WARN anchor4 not found")

# 5. Adjust stop away from pools (SAFE regex injection before stop_pct)
pattern5 = r'(\n([ \t]+)stop_pct = abs\(entry - stop\) / entry \* 100 if entry > 0 else 0)'
m5 = re.search(pattern5, code)
if m5:
    indent5 = m5.group(2)
    inject5 = (
        f'\n{indent5}entry, stop, _stop_adj = adjust_stop_away_from_pools('
        f'action, entry, stop, '
        f'eq15["eqh"][-2:] + eq1h["eqh"][-2:], '
        f'eq15["eql"][-2:] + eq1h["eql"][-2:], '
        f'atr15)'
    )
    code = code[:m5.start()] + inject5 + code[m5.start():]
else:
    print("WARN anchor5_regex not found")

# 6. Hard SMC IDM + displacement checks
anchor6 = '                    if action == "sell" and not smc_bear_ready:\n                        reject("BLOCKED_SMC_MISSING_BEAR")\n                        continue'
if anchor6 not in code:
    anchor6 = '                if action == "sell" and not smc_bear_ready:\n                    reject("BLOCKED_SMC_MISSING_BEAR")\n                    continue'

if anchor6 in code:
    ind6 = anchor6[:len(anchor6) - len(anchor6.lstrip())]
    inject6 = anchor6 + f"""
{ind6}if action == "buy" and idm.get("bull_unswept") and score < 85:
{ind6}    reject("BLOCKED_IDM_BULL_UNSWEPT")
{ind6}    continue
{ind6}if action == "sell" and idm.get("bear_unswept") and score < 85:
{ind6}    reject("BLOCKED_IDM_BEAR_UNSWEPT")
{ind6}    continue
{ind6}if action == "buy" and not disp.get("bull") and score < 85:
{ind6}    reject("BLOCKED_NO_BULL_DISPLACEMENT")
{ind6}    continue
{ind6}if action == "sell" and not disp.get("bear") and score < 85:
{ind6}    reject("BLOCKED_NO_BEAR_DISPLACEMENT")
{ind6}    continue"""
    code = code.replace(anchor6, inject6, 1)
else:
    print("WARN anchor6 not found")

# 7. OI/funding hard block
anchor7 = '                if funding_extreme:'
if anchor7 not in code:
    anchor7 = '            if funding_extreme:'

if anchor7 in code:
    ind7 = anchor7[:len(anchor7) - len(anchor7.lstrip())]
    inject7 = f"""{ind7}if action == "buy" and oi_eval and oi_eval.get("block_buy") and score < 85:
{ind7}    reject(oi_eval["block_buy"])
{ind7}    continue
{ind7}if action == "sell" and oi_eval and oi_eval.get("block_sell") and score < 85:
{ind7}    reject(oi_eval["block_sell"])
{ind7}    continue
""" + anchor7
    code = code.replace(anchor7, inject7, 1)
else:
    print("WARN anchor7 not found")

# 8. Stricter breakout retest
old_breakout = 'if strategy == "Breakout" and not (retest.get("bull") if action == "buy" else retest.get("bear")) and score < 80:'
new_breakout = 'if strategy == "Breakout" and not (retest.get("bull") if action == "buy" else retest.get("bear")) and score < 90:'
if old_breakout in code:
    code = code.replace(old_breakout, new_breakout, 1)
else:
    print("WARN breakout anchor not found")

with open(DST, "w", encoding="utf-8") as f:
    f.write(code)

print("PATCHED OK ->", DST)
runpy.run_path(DST, run_name="__main__")