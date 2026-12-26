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

# 1. Новые константы и переменная сильной модели
old = 'LLM_MODEL = os.getenv("LLM_MODEL", "deepseek-chat").strip()\n'
new = old + 'LLM_MODEL_STRONG = os.getenv("LLM_MODEL_STRONG", "deepseek-reasoner").strip()\nSTRONG_MAX_PER_RUN = int(os.getenv("STRONG_MAX_PER_RUN", "3"))\n'
rep("constants", old, new)

# 2. ask_model с выбором модели
old = 'def ask_model(c):\n    rules = f"""'
new = 'def ask_model(c, model_name=None):\n    _m = model_name or LLM_MODEL\n    rules = f"""'
rep("ask_sig", old, new)

old = '        model=LLM_MODEL,\n'
new = '        model=_m,\n'
rep("ask_model_field", old, new)

old = '        **({"temperature": 0.1} if LLM_MODEL != "deepseek-reasoner" else {}),\n'
new = '        **({"temperature": 0.1} if _m != "deepseek-reasoner" else {}),\n'
rep("ask_temp", old, new)

old = '        max_tokens=8192,\n'
new = '        max_tokens=8192 if _m == "deepseek-reasoner" else 1200,\n'
rep("ask_maxtok", old, new)

old = '        **({"response_format": {"type": "json_object"}} if LLM_MODEL != "deepseek-reasoner" else {}),\n'
new = '        **({"response_format": {"type": "json_object"}} if _m != "deepseek-reasoner" else {}),\n'
rep("ask_rf", old, new)

old = '    if LLM_MODEL != "deepseek-reasoner" and urlsplit(LLM_URL).hostname == "api.deepseek.com":\n'
new = '    if _m != "deepseek-reasoner" and urlsplit(LLM_URL).hostname == "api.deepseek.com":\n'
rep("ask_thinking", old, new)

old = '        timeout=180,\n'
new = '        timeout=180 if _m == "deepseek-reasoner" else 60,\n'
rep("ask_timeout", old, new)

# 3. Устойчивый парсинг JSON
old = '    return json.loads(choice["message"]["content"])\n'
new = '''    content = choice["message"]["content"]
    try:
        return json.loads(content)
    except Exception:
        _a = content.find("{")
        _b = content.rfind("}")
        if _a != -1 and _b > _a:
            return json.loads(content[_a:_b + 1])
        raise
'''
rep("ask_parse", old, new)

# 4. scan: счётчик strong-вызовов
old = '    attempted = errors = 0\n    for sym in SYMBOLS:\n'
new = '    attempted = errors = 0\n    strong_tried = 0\n    for sym in SYMBOLS:\n'
rep("scan_init", old, new)

# 5. scan: подтверждение кандидатов reasoner'ом
old = '''        if row["status"] == "CANDIDATE":
            candidates.append((row, c, ret))
            continue
'''
new = '''        if row["status"] == "CANDIDATE":
            if LLM_MODEL_STRONG and LLM_MODEL_STRONG != LLM_MODEL and strong_tried < STRONG_MAX_PER_RUN:
                try:
                    strong_tried += 1
                    _sig2 = ask_model(c, LLM_MODEL_STRONG)
                    _row2 = evaluate(c, _sig2)
                    print(sym, "STRONG", _row2.get("status"))
                    if _row2["status"] != "CANDIDATE":
                        log(_row2, "STRONG_" + _row2["status"])
                        continue
                    if int(_row2.get("score", 0)) < int(row.get("score", 0)):
                        row = _row2
                    row["strong_confirmed"] = True
                except Exception as _exc:
                    print(sym, "STRONG error", type(_exc).__name__)
            candidates.append((row, c, ret))
            continue
'''
rep("scan_candidate", old, new)

p.write_text(s, encoding="utf-8")
print("PATCH4 OK")