#!/usr/bin/env python3
# sweep3_test.py — Sweep3Candle (вариант 2: 5m-вход внутри H4/H6/H12/D1 зоны)
import argparse, csv, json, math, sys, time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
import urllib.request

UTC = timezone.utc
BYBIT = "https://api.bybit.com"
H = 3600
Q = 900
FIVE = 300
DAY = 86400
MINUTE = 60
FEE_PCT = 0.055
SLIP_PCT = 0.05
TIME_STOP_HOURS = 96
ENTRY_EXPIRY_HOURS = 4
HTF_LIST = ("4h", "6h", "12h", "1d")
HTF_STEP = {"4h": 4*H, "6h": 6*H, "12h": 12*H, "1d": DAY}
HTF_INTERVAL = {"4h": "240", "6h": "360", "12h": "720", "1d": "D"}

def now():
    return int(time.time())

def iso(ts):
    return datetime.fromtimestamp(ts, UTC).isoformat() if ts else None

def side_name(d):
    return "buy" if d == 1 else "sell"

def http_get(path, params, attempts=3):
    url = BYBIT + path + "?" + urlencode(params)
    last = None
    for i in range(attempts):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "sweep3-test/1"})
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = json.loads(resp.read().decode())
            if data.get("retCode") != 0:
                raise RuntimeError("Bybit retCode=%s" % data.get("retCode"))
            return data.get("result") or {}
        except Exception as e:
            last = e
            time.sleep(1 + i)
    raise RuntimeError("HTTP failed: %s" % last)

class Bar:
    __slots__ = ("t", "o", "h", "l", "c", "v", "turnover")
    def __init__(self, t, o, h, l, c, v, turnover):
        self.t = t; self.o = o; self.h = h; self.l = l; self.c = c; self.v = v; self.turnover = turnover

def fetch_candles(symbol, interval, step_sec, start, end):
    out = {}
    right = end
    while right > start:
        left = max(start, right - 1000 * step_sec)
        res = http_get("/v5/market/kline", {
            "category": "linear", "symbol": symbol, "interval": interval,
            "start": left * 1000, "end": right * 1000 - 1, "limit": 1000,
        })
        rows = res.get("list") or []
        if not rows:
            break
        for item in rows:
            try:
                ms = int(item[0])
                if ms % (step_sec * 1000) != 0:
                    continue
                opening = ms // 1000
                if not left <= opening < right:
                    continue
                o, h, l, c, v, to = (float(x) for x in item[1:7])
                if l <= 0 or v < 0 or to < 0 or l > min(o, c) or h < max(o, c):
                    continue
                closing = opening + step_sec
                if closing <= end:
                    out[closing] = Bar(closing, o, h, l, c, v, to)
            except (ValueError, TypeError, IndexError):
                continue
        right = left
    return [out[k] for k in sorted(out)]

def instrument(symbol):
    res = http_get("/v5/market/instruments-info", {"category": "linear", "symbol": symbol})
    rows = res.get("list") or []
    if not rows:
        raise RuntimeError("нет инструмента %s" % symbol)
    r = rows[0]
    return {"tick": float(r["priceFilter"]["tickSize"]),
            "step": float(r["lotSizeFilter"]["qtyStep"]),
            "min_qty": float(r["lotSizeFilter"]["minOrderQty"]),
            "max_qty": float(r["lotSizeFilter"]["maxOrderQty"]),
            "min_notional": float(r["lotSizeFilter"].get("minNotionalValue") or 0),
            "max_leverage": float(r["leverageFilter"]["maxLeverage"])}

def find_fvg(rows, d, extra_filter=None):
    for i in range(len(rows) - 1, max(1, len(rows) - 8), -1):
        if i < 2:
            break
        later = rows[i + 1:]
        if d == 1 and rows[i].l > rows[i - 2].h:
            low, high = rows[i - 2].h, rows[i].l
            if any(b.c <= low for b in later):
                continue
        elif d == -1 and rows[i].h < rows[i - 2].l:
            low, high = rows[i].h, rows[i - 2].l
            if any(b.c >= high for b in later):
                continue
        else:
            continue
        if extra_filter and not extra_filter(low, high):
            continue
        return (low, high)
    return None

def sweep3(rows, d, zone=None):
    if len(rows) < 5 or d not in (1, -1):
        return None
    c1, c2 = rows[-2], rows[-1]
    if d == 1:
        swept = c2.l < c1.l
        sl, tp = c1.l, c1.h
    else:
        swept = c2.h > c1.h
        sl, tp = c1.h, c1.l
    body_inside = (c1.l <= c2.o <= c1.h) and (c1.l <= c2.c <= c1.h)
    if not (swept and body_inside and tp > sl):
        return None
    if zone is not None:
        zl, zh = zone
        if not (max(c1.h, c2.h) >= zl and min(c1.l, c2.l) <= zh):
            return None
        fvg = find_fvg(rows, d, lambda l, h: not (h < zone[0] or l > zone[1]))
    else:
        fvg = find_fvg(rows, d)
    if not fvg:
        return None
    entry = (fvg[0] + fvg[1]) / 2
    if d * (entry - sl) <= 0 or d * (tp - entry) <= 0:
        return None
    if d * (c2.c - entry) > 0:
        return None
    return {"sl": sl, "tp": tp, "fvg": fvg, "entry": entry,
            "c1_low": c1.l, "c1_high": c1.h, "c2_time": c2.t}

def find_setups_sweep3(frames):
    results = []
    rows_5m = frames.get("5m", [])
    if len(rows_5m) < 6:
        return results
    for d in (1, -1):
        for htf in HTF_LIST:
            rows_htf = frames.get(htf) or []
            if len(rows_htf) < 5:
                continue
            htf_set = sweep3(rows_htf, d)
            if not htf_set:
                continue
            ltf_set = sweep3(rows_5m, d, zone=tuple(htf_set["fvg"]))
            if not ltf_set:
                continue
            entry = ltf_set["entry"]
            sl_final = htf_set["sl"]
            tp_final = htf_set["tp"]
            if d * (entry - sl_final) <= 0 or d * (tp_final - entry) <= 0:
                continue
            distance = abs(entry - sl_final)
            rr = abs(tp_final - entry) / distance if distance > 0 else 0
            tp2 = entry + d * 2 * abs(tp_final - entry)
            results.append({
                "strategy": "Sweep3Candle", "tf": "%s->5m" % htf, "htf": htf,
                "d": d, "action": side_name(d),
                "entry": entry, "sl": sl_final, "tp1": tp_final, "tp2": tp2,
                "rr": rr, "stop_pct": distance / entry * 100, "distance": distance,
                "evidence": {
                    "htf_fvg": htf_set["fvg"], "ltf_fvg": ltf_set["fvg"],
                    "c1_htf_low": htf_set["c1_low"], "c1_htf_high": htf_set["c1_high"],
                    "c1_5m_low": ltf_set["c1_low"], "c1_5m_high": ltf_set["c1_high"],
                    "c2_htf_time": iso(htf_set["c2_time"]),
                    "c2_5m_time": iso(ltf_set["c2_time"]),
                },
            })
    return results

def crossing(bar, level, d):
    return bar.h >= level if d == 1 else bar.l <= level

def fetch_minutes_range(sym, start, end):
    if end <= start:
        return []
    return fetch_candles(sym, interval="1", step_sec=MINUTE, start=start, end=end)

def simulate_trade(setup, minutes_list, ts_signal):
    d = setup["d"]
    entry = setup["entry"]
    stop = setup["sl"]
    tp1 = setup["tp1"]
    tp2 = setup["tp2"]
    expiry = ts_signal + ENTRY_EXPIRY_HOURS * H
    ts_entry = None
    for bar in minutes_list:
        opening = bar.t - MINUTE
        if opening < ts_signal:
            continue
        if opening >= expiry:
            break
        if bar.l <= entry <= bar.h:
            ts_entry = opening
            break
        if crossing(bar, stop, -d):
            return {"result": "CANCELLED", "ts_entry": None, "ts_closed": opening,
                    "gross_r": None, "costs_r": None, "net_r": None,
                    "hours_to_result": None, "mfe_pct": 0.0, "mae_pct": 0.0, "tp1_hit": False}
    if ts_entry is None:
        return {"result": "UNFILLED", "ts_entry": None, "ts_closed": expiry,
                "gross_r": None, "costs_r": None, "net_r": None,
                "hours_to_result": None, "mfe_pct": 0.0, "mae_pct": 0.0, "tp1_hit": False}

    deadline = ts_entry + TIME_STOP_HOURS * H
    tp1_hit = False
    mfe_pct = 0.0
    mae_pct = 0.0
    ts_closed = None
    exit_price = None
    result = None

    for bar in minutes_list:
        opening = bar.t - MINUTE
        if opening < ts_entry:
            continue
        if opening >= deadline:
            exit_price = bar.o
            ts_closed = opening
            result = "TIMEOUT"
            break
        active_stop = entry if tp1_hit else stop
        hit_stop = crossing(bar, active_stop, -d)
        hit_tp1 = crossing(bar, tp1, d)
        hit_tp2 = crossing(bar, tp2, d)
        if opening == ts_entry and (hit_stop or hit_tp1):
            ts_closed = opening
            result = "AMBIGUOUS"
            exit_price = entry
            break
        if d * (bar.o - active_stop) <= 0:
            ts_closed = opening
            if tp1_hit:
                result = "BE_AFTER_TP1"; exit_price = entry
            else:
                result = "STOP"; exit_price = active_stop
            break
        if d * (bar.o - tp2) >= 0:
            if not tp1_hit:
                tp1_hit = True
            ts_closed = opening
            result = "TP2"; exit_price = tp2
            break
        if hit_stop and (hit_tp2 if tp1_hit else hit_tp1):
            ts_closed = opening
            result = "AMBIGUOUS"; exit_price = active_stop
            break
        if hit_stop:
            ts_closed = opening
            if tp1_hit:
                result = "BE_AFTER_TP1"; exit_price = entry
            else:
                result = "STOP"; exit_price = active_stop
            break
        if hit_tp1 and not tp1_hit:
            tp1_hit = True
            if crossing(bar, entry, -d):
                if not hit_tp2 and d * (bar.c - entry) <= 0:
                    ts_closed = opening
                    result = "BE_AFTER_TP1"; exit_price = entry
                    break
                else:
                    ts_closed = opening
                    result = "AMBIGUOUS"; exit_price = entry
                    break
        if hit_tp2:
            ts_closed = opening
            result = "TP2"; exit_price = tp2
            break
        if d == 1:
            fav = bar.h - entry
            adv = entry - bar.l
        else:
            fav = entry - bar.l
            adv = bar.h - entry
        mfe_pct = max(mfe_pct, fav / entry * 100)
        mae_pct = max(mae_pct, adv / entry * 100)

    if result is None:
        ts_closed = minutes_list[-1].t
        exit_price = minutes_list[-1].c
        result = "TIMEOUT"

    distance = abs(entry - stop)
    if tp1_hit:
        avg_exit = (tp1 + exit_price) / 2
    else:
        avg_exit = exit_price
    cost_rate = (FEE_PCT + SLIP_PCT) / 100
    gross_per_unit = d * (avg_exit - entry)
    cost_per_unit = cost_rate * (entry + avg_exit)
    net_per_unit = gross_per_unit - cost_per_unit
    gross_r = gross_per_unit / distance if distance > 0 else 0
    costs_r = cost_per_unit / distance if distance > 0 else 0
    net_r = net_per_unit / distance if distance > 0 else 0
    return {"result": result, "ts_entry": ts_entry, "ts_closed": ts_closed,
            "exit_price": exit_price, "tp1_hit": tp1_hit,
            "hours_to_result": round((ts_closed - ts_signal) / H, 2),
            "mfe_pct": round(mfe_pct, 3), "mae_pct": round(mae_pct, 3),
            "gross_r": round(gross_r, 4), "costs_r": round(costs_r, 4),
            "net_r": round(net_r, 4)}

CSV_FIELDS = (
    "timestamp_signal symbol strategy tf htf action entry stop tp1 tp2 rr stop_pct "
    "timestamp_entry timestamp_closed result hours_to_result net_r gross_r costs_r "
    "mfe_pct mae_pct tp1_hit evidence_json"
).split()

def fetch_frames_from_minutes(minutes, ts):
    frames = {}
    def agg(step_min):
        step_sec = step_min * 60
        end = ts // step_sec * step_sec
        start = end - 500 * step_sec
        selected = [b for b in minutes if start < b.t <= end]
        groups = {}
        for b in selected:
            key = (b.t - MINUTE) // step_sec * step_sec + step_sec
            groups.setdefault(key, []).append(b)
        bars = []
        for closing in sorted(groups):
            grp = groups[closing]
            bars.append(Bar(closing, grp[0].o, max(x.h for x in grp),
                            min(x.l for x in grp), grp[-1].c,
                            sum(x.v for x in grp), sum(x.turnover for x in grp)))
        return bars
    frames["5m"] = agg(5)[:400]
    frames["15m"] = agg(15)[:200]
    for htf in HTF_LIST:
        frames[htf] = agg(HTF_STEP[htf] // 60)[:30]
    return frames

def print_stats(results):
    print("\n" + "=" * 60)
    print("СВОДКА SWEEP3CANDLE")
    print("=" * 60)
    if not results:
        print("Нет сделок.")
        return
    by_result = {}
    for r in results:
        by_result[r["result"]] = by_result.get(r["result"], 0) + 1
    print("Всего: %d" % len(results))
    for k, v in sorted(by_result.items()):
        print("  %s: %d" % (k, v))
    filled = [r for r in results if r["result"] not in ("UNFILLED", "CANCELLED")]
    if filled:
        wg = sum(1 for r in filled if (r["gross_r"] or 0) > 0) / len(filled) * 100
        wn = sum(1 for r in filled if (r["net_r"] or 0) > 0) / len(filled) * 100
        avg_net = sum(r["net_r"] for r in filled if r["net_r"] is not None) / len(filled)
        print("Исполнено: %d" % len(filled))
        print("Winrate gross: %.1f%% | net: %.1f%%" % (wg, wn))
        print("Средний net R: %+.3f" % avg_net)
    by_tf = {}
    for r in filled:
        by_tf.setdefault(r["tf"], []).append(r)
    print("\nРазбивка по tf:")
    for tf, items in sorted(by_tf.items()):
        avg = sum(x["net_r"] for x in items) / len(items)
        wr = sum(1 for x in items if (x["net_r"] or 0) > 0) / len(items) * 100
        print("  %s: %d | WR net %.1f%% | avg net R %+.3f" % (tf, len(items), wr, avg))

def run_backtest(symbols, start_ts, end_ts, out_csv):
    results = []
    total_steps = (end_ts - start_ts) // Q
    minute_cache = {}
    print("Загрузка минутных свечей для %d символов..." % len(symbols))
    for sym in symbols:
        t0 = time.time()
        minute_cache[sym] = fetch_minutes_range(sym, start_ts - 500 * DAY, end_ts)
        print("  %s: %d минутных свечей (%.1fs)" % (sym, len(minute_cache[sym]), time.time() - t0))
    print("\nСканируем с шагом 15м с %s по %s..." % (iso(start_ts), iso(end_ts)))
    ts = start_ts + Q
    step_idx = 0
    window = TIME_STOP_HOURS * H + ENTRY_EXPIRY_HOURS * H
    seen = set()
    while ts < end_ts:
        step_idx += 1
        if step_idx % 50 == 0:
            print("  шаг %d/%d (%s)..." % (step_idx, total_steps, iso(ts)))
        for sym in symbols:
            try:
                minutes = minute_cache[sym]
                relevant = [b for b in minutes if ts <= b.t - MINUTE < ts + window]
                if not relevant:
                    continue
                frames = fetch_frames_from_minutes(minutes, ts)
                setups = find_setups_sweep3(frames)
                if not setups:
                    continue
                for setup in setups:
                    key = (sym, setup["tf"], setup["d"], round(setup["entry"], 6), round(setup["sl"], 6), ts // Q)
                    if key in seen:
                        continue
                    seen.add(key)
                    sim = simulate_trade(setup, relevant, ts)
                    results.append({
                        "timestamp_signal": iso(ts), "symbol": sym,
                        "strategy": setup["strategy"], "tf": setup["tf"], "htf": setup["htf"],
                        "action": setup["action"], "entry": setup["entry"],
                        "stop": setup["sl"], "tp1": setup["tp1"], "tp2": setup["tp2"],
                        "rr": round(setup["rr"], 3), "stop_pct": round(setup["stop_pct"], 3),
                        "timestamp_entry": iso(sim.get("ts_entry")) if sim.get("ts_entry") else None,
                        "timestamp_closed": iso(sim.get("ts_closed")) if sim.get("ts_closed") else None,
                        "result": sim.get("result"), "hours_to_result": sim.get("hours_to_result"),
                        "net_r": sim.get("net_r"), "gross_r": sim.get("gross_r"),
                        "costs_r": sim.get("costs_r"), "mfe_pct": sim.get("mfe_pct"),
                        "mae_pct": sim.get("mae_pct"), "tp1_hit": sim.get("tp1_hit"),
                        "evidence_json": json.dumps(setup["evidence"], ensure_ascii=False),
                    })
            except Exception as e:
                print("  %s @ %s: ошибка %s: %s" % (sym, iso(ts), type(e).__name__, e))
        ts += Q
    Path(out_csv).parent.mkdir(parents=True, exist_ok=True)
    with open(out_csv, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        w.writeheader()
        for row in results:
            w.writerow(row)
    print_stats(results)
    print("\nCSV: %s" % out_csv)

def parse_date(s):
    return int(datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=UTC).timestamp())

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--symbols", default="BTCUSDT,ETHUSDT,SOLUSDT")
    p.add_argument("--start", required=True)
    p.add_argument("--end", required=True)
    p.add_argument("--out", default="sweep3_results.csv")
    args = p.parse_args()
    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    start = parse_date(args.start)
    end = parse_date(args.end)
    if end <= start:
        print("Ошибка: end <= start"); return 1
    if end > now():
        print("Ошибка: end в будущем"); return 1
    run_backtest(symbols, start, end, args.out)
    return 0

if __name__ == "__main__":
    sys.exit(main())