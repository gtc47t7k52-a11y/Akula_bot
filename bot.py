#!/usr/bin/env python3
"""
Автоскринер: ложный пробой последнего HL (лонг) + уведомления в Telegram.
Запускается по расписанию в GitHub Actions (каждые 5 минут). Сам проверяет,
закрылась ли новая свеча на 15m, 1h, 4h, 1d, 1w, и только тогда сканирует топ монет.
Присылает все стадии (ВХОД, ЖДЁМ, ПРОБОЙ, ПОДХОД), но каждое событие только один раз.
Нужны секреты: TELEGRAM_TOKEN и TELEGRAM_CHAT_ID.
"""
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests

# ---------- ПАРАМЕТРЫ (меняйте под свою систему) ----------
TF_LIST = ["15m", "1h", "4h", "1d", "1w"]   # какие таймфреймы проверять
TOP_N = 200            # сколько монет брать из топа по капитализации
RECENT_BACK = 3        # ВХОД/ЖДЁМ, которые были 1-3 свечи назад, тоже считаются событием
CANDLES = 200
PIVOT_N = 2   # пивот = экстремум среди 2 свечей с каждой стороны
HH_MIN_PCT = 0.0      # на сколько % новый HH должен превысить прежний (0 = любое строгое превышение)
MIN_SWINGS = 2   # достаточно одного обновлённого HH (2 = один HH, 3 = два HH)
WICK_RATIO = 0.4   # нижняя тень >= 40% диапазона свечи
WICK_VS_BODY = 0.7   # нижняя тень >= 0.7 тела
CLOSE_POS = 0.4   # закрытие пинбара не ниже 40% диапазона снизу
VOL_MULT = 0.0   # объём НЕ фильтрует сигналы (0 = выключено); если хотите фильтр, поставьте например 0.7
VOL_LOOKBACK = 20
VOL_HIGH = 1.2         # только для пометки в списке: объём пинбара выше среднего в 1.2 раза
SWEEP_BACK = 3         # ложный пробой может быть на самом пинбаре или за 3 свечи до него
APPROACH_PCT = 0.02    # "подход": цена не выше 2% над зоной


TF_MS = {"15m": 900_000, "1h": 3_600_000, "4h": 14_400_000,
         "1d": 86_400_000, "1w": 604_800_000}
WEEK_OFFSET = 4 * 86_400_000     # недели на биржах начинаются в понедельник (эпоха: четверг)
STATE_PATH = os.environ.get("STATE_PATH", "state.json")
STABLES = {"USDT", "USDC", "DAI", "FDUSD", "TUSD", "USDE", "USDS", "PYUSD",
           "USDD", "BUSD", "WBTC", "STETH", "WSTETH", "WETH", "WEETH", "BSC-USD"}

def is_stable(base):
    """Стейблкоины и привязанные к доллару/евро токены (шум около 1.00) пропускаем."""
    return (base in STABLES or base == "U" or base.startswith("USD")
            or base.endswith("USD") or "EUR" in base)


def looks_pegged(c):
    """Цена прижата к 1.00 и почти не двигается: вероятно, стейблкоин."""
    hi = max(x[1] for x in c)
    lo = min(x[2] for x in c)
    return 0.97 <= c[-1][3] <= 1.03 and (hi - lo) / c[-1][3] < 0.02


FETCH = None   # функция загрузки свечей выбранной биржи: FETCH(символ, таймфрейм)
VOL = {}       # {символ: оборот 24ч} выбранной биржи
EXCHANGE = ""


def _json(url, params=None):
    r = requests.get(url, params=params, timeout=15)
    if r.status_code != 200:
        raise RuntimeError(f"HTTP {r.status_code}")
    return r.json()


def _row(k):
    return (float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[5]))


def init_binance():
    base = "https://data-api.binance.vision"
    tk = _json(base + "/api/v3/ticker/24hr")
    vol = {x["symbol"]: float(x["quoteVolume"]) for x in tk
           if x["symbol"].endswith("USDT")}

    def fetch(sym, tf):
        raw = _json(base + "/api/v3/klines",
                    {"symbol": sym, "interval": tf, "limit": CANDLES})
        now = time.time() * 1000
        return [_row(k) for k in raw if k[6] < now]
    return vol, fetch


def init_okx():
    base = "https://www.okx.com"
    d = _json(base + "/api/v5/market/tickers", {"instType": "SPOT"})
    if d.get("code") != "0":
        raise RuntimeError(d.get("msg"))
    vol = {x["instId"].replace("-", ""): float(x.get("volCcy24h") or 0)
           for x in d["data"] if x["instId"].endswith("-USDT")}
    bars = {"15m": "15m", "1h": "1H", "4h": "4H", "1d": "1Dutc", "1w": "1Wutc"}

    def fetch(sym, tf):
        res = _json(base + "/api/v5/market/candles",
                    {"instId": sym[:-4] + "-USDT", "bar": bars[tf], "limit": 300})
        rows = sorted([k for k in res["data"] if k[8] == "1"],
                      key=lambda k: int(k[0]))
        return [_row(k) for k in rows][-CANDLES:]
    return vol, fetch


def init_bybit():
    base = "https://api.bybit.com"
    d = _json(base + "/v5/market/tickers", {"category": "spot"})
    if d.get("retCode") != 0:
        raise RuntimeError(d.get("retMsg"))
    vol = {x["symbol"]: float(x.get("turnover24h") or 0)
           for x in d["result"]["list"] if x["symbol"].endswith("USDT")}
    ivs = {"15m": "15", "1h": "60", "4h": "240", "1d": "D", "1w": "W"}

    def fetch(sym, tf):
        res = _json(base + "/v5/market/kline",
                    {"category": "spot", "symbol": sym,
                     "interval": ivs[tf], "limit": CANDLES})
        if res.get("retCode") != 0:
            raise RuntimeError(res.get("retMsg"))
        now = time.time() * 1000
        rows = sorted(res["result"]["list"], key=lambda k: int(k[0]))
        return [_row(k) for k in rows if int(k[0]) + TF_MS[tf] <= now]
    return vol, fetch


def connect():
    """Пробует биржи по очереди, выбирает первую рабочую."""
    global FETCH, VOL, EXCHANGE
    for name, init in [("Binance", init_binance), ("OKX", init_okx),
                       ("Bybit", init_bybit)]:
        try:
            VOL, FETCH = init()
            EXCHANGE = name
            return True
        except Exception as e:
            print(f"{name}: недоступна ({e})")
    return False


def top_symbols():
    """Топ по капитализации (CoinGecko) среди пар USDT выбранной биржи.
    Запасной вариант: топ по обороту."""
    try:
        r = requests.get(
            "https://api.coingecko.com/api/v3/coins/markets",
            params={"vs_currency": "usd", "order": "market_cap_desc",
                    "per_page": TOP_N, "page": 1}, timeout=20)
        r.raise_for_status()
        syms = [c["symbol"].upper() for c in r.json()]
        out = [s + "USDT" for s in syms if not is_stable(s) and s + "USDT" in VOL]
        if len(out) >= 30:
            return out
    except Exception:
        pass
    ranked = sorted((s for s in VOL if not is_stable(s[:-4])),
                    key=lambda s: VOL[s], reverse=True)
    return ranked[:TOP_N]


def candles(symbol, tf):
    return FETCH(symbol, tf)


# ---------- ЛОГИКА ----------
def pivots(c, n=PIVOT_N):
    highs, lows = [], []
    for i in range(n, len(c) - n):
        left_h = [x[1] for x in c[i - n:i]]
        right_h = [x[1] for x in c[i + 1:i + n + 1]]
        left_l = [x[2] for x in c[i - n:i]]
        right_l = [x[2] for x in c[i + 1:i + n + 1]]
        # слева строго, справа нестрого: при равных экстремумах берётся первый
        if c[i][1] > max(left_h) and c[i][1] >= max(right_h):
            highs.append((i, c[i][1]))
        if c[i][2] < min(left_l) and c[i][2] <= min(right_l):
            lows.append((i, c[i][2]))
    return highs, lows


def structure(c):
    """Восходящая структура по правилу: HL становится зоной интереса только после
    того, как цена ОБНОВИЛА максимум (новый HH строго выше прежнего).
    Максимум, который лишь повторил прежний или не дошёл до него, структуру не двигает,
    а низ после него зоной не считается.
    Возвращает (зона = последний подтверждённый HL, последний HH) или None."""
    highs, lows = pivots(c)
    if not highs:
        return None
    records = [highs[0]]                       # цепочка обновляющихся максимумов
    for i, p in highs[1:]:
        if p > records[-1][1] * (1 + HH_MIN_PCT / 100):
            records.append((i, p))
    if len(records) < MIN_SWINGS:
        return None
    use = records[-MIN_SWINGS:]
    hls = []                                   # HL = самый низкий пивот между двумя HH
    for a, b in zip(use, use[1:]):
        between = [(i, p) for i, p in lows if a[0] < i < b[0]]
        if not between:
            return None
        hls.append(min(between, key=lambda x: x[1]))
    if any(hls[k][1] >= hls[k + 1][1] for k in range(len(hls) - 1)):
        return None                            # HL должны расти
    zone_i, zone = hls[-1]
    if any(k[3] < zone for k in c[zone_i + 1:]):
        return None                            # закрытие ниже зоны: структура сломана
    return zone, use[-1][1]


def is_red(k):
    return k[3] < k[0]


def is_pinbar(k):
    o, h, l, c, _ = k
    rng = h - l
    if rng <= 0:
        return False
    body = abs(c - o)
    lower = min(o, c) - l
    return (lower >= WICK_RATIO * rng and lower >= WICK_VS_BODY * body
            and (c - l) / rng >= CLOSE_POS)


def vol_ok(c, idx):
    """Объём свечи c[idx] vs среднее за VOL_LOOKBACK свечей до неё."""
    i = idx if idx >= 0 else len(c) + idx
    prev = [x[4] for x in c[max(0, i - VOL_LOOKBACK):i]]
    return bool(prev) and c[i][4] >= VOL_MULT * (sum(prev) / len(prev))


def vol_high(c, idx):
    i = idx if idx >= 0 else len(c) + idx
    prev = [x[4] for x in c[max(0, i - VOL_LOOKBACK):i]]
    return bool(prev) and c[i][4] >= VOL_HIGH * (sum(prev) / len(prev))


def confirm_level(R, P, zone):
    """Выше какого уровня должна закрыться подтверждающая свеча:
    середина тела красной свечи перед пинбаром ИЛИ максимум пинбара (что ниже),
    но обязательно выше зоны (цена вернулась на восходящий график)."""
    lvl = P[1]
    if is_red(R):
        lvl = min(lvl, (R[0] + R[3]) / 2)
    return max(lvl, zone)


def evaluate(c):
    SB = SWEEP_BACK
    if len(c) < 60 + SB:
        return None

    # 1) ВХОД: ложный пробой (на пинбаре или до него) -> пинбар -> подтверждающая свеча
    s = structure(c[:-(3 + SB)])
    if s:
        zone, hh = s
        R, P, C = c[-3], c[-2], c[-1]
        swept = min(x[2] for x in c[-(2 + SB):-1]) < zone
        if (swept and is_pinbar(P) and (vol_ok(c, -2) or vol_ok(c, -3))
                and C[3] > C[0] and C[3] > confirm_level(R, P, zone)):
            return ("ENTRY", {"entry": C[3], "vol": vol_high(c, -2)}, zone)

    # 2) ЖДЁМ ПОДТВЕРЖДЕНИЯ: пинбар только что закрылся
    s = structure(c[:-(1 + SB)])
    if s:
        zone, hh = s
        R, P = c[-2], c[-1]
        swept = min(x[2] for x in c[-(1 + SB):]) < zone
        if swept and is_pinbar(P) and (vol_ok(c, -1) or vol_ok(c, -2)):
            return ("WAIT", {"trigger": confirm_level(R, P, zone),
                             "vol": vol_high(c, -1)}, zone)

    # 3) ПРОБОЙ ЗОНЫ / ПОДХОД К ЗОНЕ
    s = structure(c[:-1])
    if s:
        zone, hh = s
        L = c[-1]
        if L[2] < zone:
            return ("SWEEP", {"low": L[2], "close": L[3]}, zone)
        if L[3] > zone and (L[3] - zone) / zone <= APPROACH_PCT:
            return ("APPROACH", {"close": L[3]}, zone)
    return None


def fmt(x):
    return f"{x:.6g}"


def recent(c):
    """Был ли ВХОД (приоритет) или ЖДЁМ 1-3 свечи назад. Возвращает (k, результат) или None."""
    for kind in ("ENTRY", "WAIT"):
        for k in range(1, RECENT_BACK + 1):
            r = evaluate(c[:-k])
            if r and r[0] == kind:
                return k, r
    return None



# ---------- АВТОЗАПУСК И TELEGRAM ----------
ORDER = {"ENTRY": 0, "WAIT": 1, "SWEEP": 2, "APPROACH": 3}
LABEL = {"ENTRY": "🟢 ВХОД", "WAIT": "🟠 ЖДЁМ ПОДТВЕРЖДЕНИЯ",
         "SWEEP": "🟡 ПРОБОЙ ЗОНЫ", "APPROACH": "⚪ ПОДХОД К ЗОНЕ"}


def last_closed_id(tf, now_ms):
    """Время открытия последней закрытой свечи таймфрейма (мс)."""
    iv = TF_MS[tf]
    off = WEEK_OFFSET if tf == "1w" else 0
    return ((now_ms - off) // iv) * iv + off - iv


def load_state():
    try:
        with open(STATE_PATH, encoding="utf-8") as f:
            st = json.load(f)
    except Exception:
        st = {}
    st.setdefault("last", {})
    st.setdefault("sent", {})
    return st


def save_state(st):
    with open(STATE_PATH, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)


def send(text):
    token = os.environ.get("TELEGRAM_TOKEN")
    chat = os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat:
        print("[Telegram не настроен, сообщение только в лог]\n" + text)
        return False
    try:
        r = requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                          json={"chat_id": chat, "text": text,
                                "disable_web_page_preview": True}, timeout=20)
        if r.status_code != 200:
            print("Ошибка Telegram:", r.status_code, r.text[:300])
            return False
        return True
    except Exception as e:
        print("Ошибка Telegram:", e)
        return False


def send_long(text):
    """Telegram принимает до 4096 символов: режем по строкам."""
    part = ""
    for line in text.split("\n"):
        if len(part) + len(line) + 1 > 3800:
            send(part)
            part = ""
        part += line + "\n"
    if part.strip():
        send(part)


def scan_one(sym, tf):
    for _ in range(2):                # одна повторная попытка при сбое/лимите запросов
        try:
            c = candles(sym, tf)
            if len(c) < 20 or looks_pegged(c):
                return sym, None, None
            cur = evaluate(c)
            rc = recent(c)
            if rc:
                k, (kind, info, zone) = rc
                info = dict(info)
                if kind == "WAIT":
                    info["confirmed"] = any(x[3] > x[0] and x[3] > info["trigger"]
                                            for x in c[-k:])
                rc = (k, (kind, info, zone))
            return sym, cur, rc
        except Exception:
            time.sleep(0.5)
    return sym, None, None


def collect_events(results, sent, tf):
    """Отбирает только НОВЫЕ события (о которых ещё не писали) и обновляет память."""
    events, active = [], set()
    for sym, cur, rc in results:
        cands = []
        if cur:
            cands.append((cur[0], cur[1], cur[2], 0))
        if rc:
            k, (kind, info, zone) = rc
            cands.append((kind, info, zone, k))
        strong = [x for x in cands if x[0] in ("ENTRY", "WAIT")]
        use = sorted(strong if strong else cands, key=lambda x: ORDER[x[0]])
        uniq, seen = [], set()
        for x in use:
            if x[0] not in seen:
                seen.add(x[0])
                uniq.append(x)
        if any(x[0] == "ENTRY" for x in uniq):
            uniq = [x for x in uniq if x[0] != "WAIT"]   # ВХОД важнее, ЖДЁМ уже не нужен
        if not uniq:
            continue
        key = f"{tf}|{sym}"
        zkey = f"{uniq[0][2]:.6g}"
        active.add(key)
        rec = sent.get(key)
        if not rec or rec["zone"] != zkey:
            rec = {"zone": zkey, "kinds": []}
        for kind, info, zone, k in uniq:
            if kind not in rec["kinds"]:
                events.append((kind, sym, zone, info, k))
                rec["kinds"].append(kind)
        sent[key] = rec
    for key in [k for k in sent if k.startswith(tf + "|") and k not in active]:
        del sent[key]                 # монета вышла из всех стадий: забываем
    return events


def event_line(kind, sym, zone, info, k):
    s = f"{sym} · зона {fmt(zone)}"
    if kind == "ENTRY":
        s += f" · цена {fmt(info['entry'])}"
        if k:
            s += f" · вход был {k} св. назад"
        if info.get("vol"):
            s += " · объём выше среднего"
    elif kind == "WAIT":
        s += f" · закрытие свечи выше {fmt(info['trigger'])}"
        if k:
            s += (f" · пинбар был {k} св. назад, подтверждение "
                  + ("уже было" if info.get("confirmed") else "ещё не было"))
        if info.get("vol"):
            s += " · объём выше среднего"
    elif kind == "SWEEP":
        s += f" · минимум {fmt(info['low'])}, закрытие {fmt(info['close'])}"
    else:
        s += f" · цена {fmt(info['close'])}"
    return s


def send_events(tf, events, candle_open_ms):
    if not events:
        return
    close_dt = datetime.fromtimestamp((candle_open_ms + TF_MS[tf]) / 1000, timezone.utc)
    text = f"⏱ {tf} · {EXCHANGE} · свеча закрылась {close_dt:%d.%m %H:%M} UTC\n"
    for kind in ORDER:
        rows = [e for e in events if e[0] == kind]
        if rows:
            text += f"\n{LABEL[kind]}\n"
            text += "\n".join(event_line(*e) for e in rows) + "\n"
    send_long(text)


def get_universe(state):
    u = state.get("universe")
    if (u and u.get("ex") == EXCHANGE and u.get("syms")
            and time.time() - u["ts"] < 12 * 3600):
        return u["syms"]
    syms = top_symbols()
    state["universe"] = {"ts": time.time(), "ex": EXCHANGE, "syms": syms}
    return syms


def main():
    force = os.environ.get("FORCE") == "1"      # ручной запуск из GitHub: проверить всё сразу
    state = load_state()
    now = int(time.time() * 1000) - 30_000      # даём бирже 30 секунд опубликовать свечу
    ids = {tf: last_closed_id(tf, now) for tf in TF_LIST}
    due = [tf for tf in TF_LIST if force or state["last"].get(tf) != ids[tf]]
    if not due:
        print("Новых закрытых свечей нет, проверять нечего.")
        return
    if not connect():
        print("Ни одна биржа (Binance, OKX, Bybit) не открылась.")
        if time.time() - state.get("err_ts", 0) > 6 * 3600:
            send("⚠️ Бот не смог подключиться ни к одной бирже. Проверю снова автоматически.")
            state["err_ts"] = time.time()
            save_state(state)
        return
    if force:
        send("✅ Бот запущен и работает. Проверяю таймфреймы: " + ", ".join(due))
    syms = get_universe(state)
    print(f"Биржа {EXCHANGE}, монет: {len(syms)}, таймфреймы: {', '.join(due)}")
    for tf in due:
        with ThreadPoolExecutor(max_workers=6) as ex:
            res = list(ex.map(lambda s: scan_one(s, tf), syms))
        events = collect_events(res, state["sent"], tf)
        print(f"{tf}: новых событий {len(events)}")
        send_events(tf, events, ids[tf])
        state["last"][tf] = ids[tf]
        save_state(state)
    save_state(state)


if __name__ == "__main__":
    main()
