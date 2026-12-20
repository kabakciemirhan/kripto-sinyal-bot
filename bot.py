#!/usr/bin/env python3
"""
Kripto Sinyal Botu (Midas listesi)
----------------------------------
Midas'ta listelenen ve Binance'te USDT paritesi olan tüm coinleri her 5 dakikada
kontrol eder. EMA9/EMA21 kesişimi + RSI filtresiyle AL / SAT sinyali üretir ve
o turdaki tüm sinyalleri TEK Telegram mesajında gönderir.

Gerçek işlem YAPMAZ. Her sinyalde sanal pozisyon açar/kapatır ve komisyon dahil
kâr/zararı raporlar; böylece stratejinin işe yarayıp yaramadığını veriyle görürsün.

Çalıştırma:
  python3 bot.py          -> sürekli döngü (sunucu / VPS için)
  python3 bot.py --once   -> tek tur çalışıp çıkar (GitHub Actions için)

Ortam değişkenleri:
  TELEGRAM_TOKEN, TELEGRAM_CHAT_ID  (zorunlu)
  SYMBOLS  (isteğe bağlı; verilirse Midas listesi yerine bu kullanılır, örn. "BTCUSDT,ETHUSDT")
"""

import csv
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

# ---------------- Ayarlar ----------------
TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")
ENV_SYMBOLS = [s.strip().upper() for s in os.environ.get("SYMBOLS", "").split(",") if s.strip()]

INTERVAL = "5m"
CHECK_EVERY = 300          # saniye
EMA_FAST, EMA_SLOW, RSI_LEN = 9, 21, 14
RSI_UPPER, RSI_LOWER = 70, 30
FEE = 0.001                # işlem başı %0.1 (al + sat = 2 kez)
WORKERS = 8                # aynı anda kaç coin verisi çekilsin
LIST_REFRESH_HOURS = 24    # Midas listesi günde bir yenilenir

STATE_FILE = "state.json"
LOG_FILE = "sinyaller.csv"
BINANCE = "https://data-api.binance.vision/api/v3"
MIDAS_URL = "https://www.midaskripto.com/kripto-paralar/"
TR = timezone(timedelta(hours=3))
UA = {"User-Agent": "Mozilla/5.0 (sinyal-bot)"}

# Dolara sabit coinlerde sinyal anlamsız, bunlar atlanır
STABLES = {"USDT", "USDC", "FDUSD", "TUSD", "DAI", "USD1", "USDE", "EUR", "EURI",
           "BFUSD", "USDP", "RLUSD", "XUSD", "U", "AEUR", "PYUSD", "EURC"}

# Midas'a ulaşılamazsa kullanılacak yedek liste (20 Aralık 2026 itibarıyla)
FALLBACK_SYMBOLS = "0GUSDT,1000CATUSDT,1INCHUSDT,2ZUSDT,AUSDT,AAVEUSDT,ACEUSDT,ACHUSDT,ACMUSDT,ACTUSDT,ADAUSDT,AEROUSDT,AEVOUSDT,AIXBTUSDT,ALGOUSDT,ALLOUSDT,AMPUSDT,ANIMEUSDT,ANKRUSDT,APEUSDT,API3USDT,APTUSDT,ARUSDT,ARBUSDT,ARKUSDT,ARKMUSDT,ARPAUSDT,ASRUSDT,ASTERUSDT,ASTRUSDT,ATMUSDT,ATOMUSDT,AUCTIONUSDT,AUDIOUSDT,AVAXUSDT,AVNTUSDT,AWEUSDT,AXLUSDT,AXSUSDT,BANANAS31USDT,BARUSDT,BARDUSDT,BBUSDT,BCHUSDT,BEAMXUSDT,BELUSDT,BERAUSDT,BIOUSDT,BMTUSDT,BNBUSDT,BOMEUSDT,BONKUSDT,BREVUSDT,BTCUSDT,BTTCUSDT,CUSDT,CAKEUSDT,CATIUSDT,CETUSUSDT,CFGUSDT,CFXUSDT,CGPTUSDT,CHIPUSDT,CHZUSDT,CITYUSDT,CKBUSDT,COMPUSDT,COOKIEUSDT,COTIUSDT,COWUSDT,CRVUSDT,CTSIUSDT,CVCUSDT,CYBERUSDT,DEXEUSDT,DODOUSDT,DOGEUSDT,DOGSUSDT,DOTUSDT,DYDXUSDT,DYMUSDT,EDENUSDT,EDUUSDT,EGLDUSDT,EIGENUSDT,ENAUSDT,ENJUSDT,ENSUSDT,ENSOUSDT,ESPUSDT,ETHUSDT,ETHFIUSDT,EULUSDT,FETUSDT,FFUSDT,FILUSDT,FLOKIUSDT,FOGOUSDT,FORMUSDT,GUSDT,GALAUSDT,GENIUSUSDT,GMTUSDT,GNOUSDT,GPSUSDT,GRAMUSDT,GRTUSDT,HBARUSDT,HEIUSDT,HMSTRUSDT,HOMEUSDT,HOTUSDT,HUMAUSDT,HYPEUSDT,HYPERUSDT,ICPUSDT,IMXUSDT,INITUSDT,INJUSDT,IOUSDT,IOTAUSDT,JASMYUSDT,JSTUSDT,JTOUSDT,JUPUSDT,JUVUSDT,KAIAUSDT,KAITOUSDT,KATUSDT,KERNELUSDT,KITEUSDT,KMNOUSDT,KSMUSDT,LAYERUSDT,LAZIOUSDT,LDOUSDT,LINEAUSDT,LINKUSDT,LISTAUSDT,LPTUSDT,LSKUSDT,LTCUSDT,LUMIAUSDT,MAGICUSDT,MANAUSDT,MANTAUSDT,MANTRAUSDT,MARSCOINUSDT,MASKUSDT,MEUSDT,MEGAUSDT,MEMEUSDT,METUSDT,METISUSDT,MINAUSDT,MONUSDT,MORPHOUSDT,MUBARAKUSDT,NEARUSDT,NEIROUSDT,NEOUSDT,NEWTUSDT,NEXOUSDT,NMRUSDT,NOMUSDT,NOTUSDT,OGNUSDT,ONDOUSDT,ONEUSDT,OPUSDT,OPNUSDT,ORCAUSDT,ORDIUSDT,PARTIUSDT,PAXGUSDT,PENDLEUSDT,PENGUUSDT,PEPEUSDT,PHAUSDT,PIXELUSDT,PLUMEUSDT,POLUSDT,PORTOUSDT,PSGUSDT,PUMPUSDT,PYTHUSDT,QNTUSDT,QTUMUSDT,RADUSDT,RAREUSDT,RAYUSDT,REUSDT,REDUSDT,RENDERUSDT,REZUSDT,ROBOUSDT,RONINUSDT,ROSEUSDT,RSRUSDT,SUSDT,SAGAUSDT,SAHARAUSDT,SANDUSDT,SANTOSUSDT,SAPIENUSDT,SCRUSDT,SEIUSDT,SENTUSDT,SFPUSDT,SHELLUSDT,SHIBUSDT,SIGNUSDT,SKLUSDT,SKYUSDT,SNXUSDT,SOLUSDT,SOLVUSDT,SOMIUSDT,SPELLUSDT,SPKUSDT,STEEMUSDT,STRKUSDT,STXUSDT,SUIUSDT,SUNUSDT,SUPERUSDT,SUSHIUSDT,SXTUSDT,SYNUSDT,SYRUPUSDT,TAOUSDT,THETAUSDT,TIAUSDT,TNSRUSDT,TRBUSDT,TREEUSDT,TRUMPUSDT,TRXUSDT,TURBOUSDT,TUTUSDT,TWTUSDT,UMAUSDT,UNIUSDT,USUALUSDT,VANAUSDT,VETUSDT,VIRTUALUSDT,WUSDT,WALUSDT,WCTUSDT,WIFUSDT,WLDUSDT,WLFIUSDT,XAUTUSDT,XLMUSDT,XPLUSDT,XRPUSDT,XTZUSDT,XVSUSDT,ZAMAUSDT,ZENUSDT,ZKUSDT,ZKCUSDT,ZROUSDT".split(",")


# ---------------- HTTP ----------------
def get_json(url, timeout=20):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def get_text(url, timeout=30):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "ignore")


# ---------------- Coin listesi ----------------
def fetch_midas_binance_symbols():
    """Midas'taki coinlerden Binance'te USDT paritesi açık olanları döndürür."""
    html = get_text(MIDAS_URL)
    midas = set(re.findall(r'"symbol":"([A-Z0-9]+)"', html))
    if len(midas) < 50:
        raise RuntimeError(f"Midas listesi beklenenden kısa ({len(midas)})")
    info = get_json(f"{BINANCE}/exchangeInfo?permissions=SPOT", timeout=40)
    usdt = {s["baseAsset"] for s in info["symbols"]
            if s["quoteAsset"] == "USDT" and s["status"] == "TRADING"}
    return sorted(f"{c}USDT" for c in midas & usdt if c not in STABLES)


def get_symbols(state):
    if ENV_SYMBOLS:
        return ENV_SYMBOLS
    cached = state.get("symbols", {})
    age_h = (time.time() - cached.get("updated", 0)) / 3600
    if cached.get("list") and age_h < LIST_REFRESH_HOURS:
        return cached["list"]
    try:
        lst = fetch_midas_binance_symbols()
        state["symbols"] = {"list": lst, "updated": time.time()}
        return lst
    except Exception as e:
        print("Midas listesi alınamadı, yedek liste kullanılıyor:", e)
        return cached.get("list") or FALLBACK_SYMBOLS


# ---------------- Veri ----------------
def get_closed_candles(symbol):
    """(kapanmış mumların açılış zamanları, kapanış fiyatları)"""
    q = urllib.parse.urlencode({"symbol": symbol, "interval": INTERVAL, "limit": 120})
    raw = get_json(f"{BINANCE}/klines?{q}", timeout=15)
    closed = raw[:-1]  # son mum hâlâ oluşuyor
    return [k[0] for k in closed], [float(k[4]) for k in closed]


# ---------------- Göstergeler ----------------
def ema(values, n):
    k = 2 / (n + 1)
    out = [values[0]]
    for v in values[1:]:
        out.append(v * k + out[-1] * (1 - k))
    return out


def rsi(values, n=RSI_LEN):
    gains, losses = [], []
    for a, b in zip(values, values[1:]):
        d = b - a
        gains.append(max(d, 0.0))
        losses.append(max(-d, 0.0))
    avg_g, avg_l = sum(gains[:n]) / n, sum(losses[:n]) / n
    for g, l in zip(gains[n:], losses[n:]):
        avg_g = (avg_g * (n - 1) + g) / n
        avg_l = (avg_l * (n - 1) + l) / n
    if avg_l == 0:
        return 100.0
    return 100 - 100 / (1 + avg_g / avg_l)


def get_signal(times, closes, last_seen):
    """
    Son değerlendirilen mumdan bu yana EMA kesişimi oldu mu?
    (Çalışma gecikse bile aradaki kesişimi kaçırmaz.)
    """
    if len(closes) < EMA_SLOW + RSI_LEN + 2:
        return None, 50.0
    f, s = ema(closes, EMA_FAST), ema(closes, EMA_SLOW)
    diff = [a - b for a, b in zip(f, s)]
    if last_seen in times:
        prev = diff[times.index(last_seen)]
    else:
        prev = diff[-2]
    cur = diff[-1]
    r = rsi(closes)
    if prev <= 0 < cur and r < RSI_UPPER:
        return "AL", r
    if prev >= 0 > cur and r > RSI_LOWER:
        return "SAT", r
    return None, r


# ---------------- Telegram ----------------
def send(text):
    if not TOKEN or not CHAT_ID:
        print("[TELEGRAM YOK]\n" + text)
        return
    # Telegram mesaj sınırı 4096 karakter; uzun mesajı böl
    chunks, cur = [], ""
    for line in text.split("\n"):
        if len(cur) + len(line) + 1 > 3900:
            chunks.append(cur)
            cur = ""
        cur += line + "\n"
    chunks.append(cur)
    for c in chunks:
        data = urllib.parse.urlencode({"chat_id": CHAT_ID, "text": c}).encode()
        try:
            urllib.request.urlopen(
                f"https://api.telegram.org/bot{TOKEN}/sendMessage", data=data, timeout=15).read()
        except Exception as e:
            print("Telegram hatası:", e)


# ---------------- Durum ve kayıt ----------------
def load_state():
    try:
        with open(STATE_FILE) as f:
            st = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        st = {}
    st.setdefault("positions", {})
    st.setdefault("trades", [])
    st.setdefault("last_candle", {})
    return st


def save_state(state):
    with open(STATE_FILE, "w") as f:
        json.dump(state, f)


def log_row(symbol, side, price, r, pnl=""):
    new = not os.path.exists(LOG_FILE)
    with open(LOG_FILE, "a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["zaman", "sembol", "sinyal", "fiyat", "rsi", "kar_zarar_%"])
        w.writerow([datetime.now(TR).strftime("%Y-%m-%d %H:%M"), symbol, side,
                    price, round(r, 1), pnl])


def stats(trades):
    if not trades:
        return "Henüz kapanmış işlem yok."
    wins = sum(1 for p in trades if p > 0)
    avg = sum(trades) / len(trades)
    return (f"{len(trades)} işlem | Kazanma %{wins / len(trades) * 100:.0f} | "
            f"Ortalama işlem %{avg * 100:+.2f}")


def fmt(price):
    if price >= 10:
        return f"{price:,.2f}"
    if price >= 0.01:
        return f"{price:.4f}"
    return f"{price:.8f}".rstrip("0")


# ---------------- Tek tur ----------------
def safe_fetch(sym):
    try:
        return sym, get_closed_candles(sym)
    except Exception as e:
        return sym, e


def check_once(state):
    symbols = get_symbols(state)
    buys, sells, errors = [], [], 0

    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        results = list(ex.map(safe_fetch, symbols))

    for sym, res in results:
        if isinstance(res, Exception):
            errors += 1
            continue
        times, closes = res
        if not times:
            continue
        last_seen = state["last_candle"].get(sym)
        if last_seen == times[-1]:
            continue
        sig, r = get_signal(times, closes, last_seen)
        state["last_candle"][sym] = times[-1]
        price = closes[-1]
        pos = state["positions"].get(sym)

        if sig == "AL" and pos is None:
            state["positions"][sym] = price
            log_row(sym, "AL", price, r)
            buys.append(f"🟢 {sym[:-4]}  {fmt(price)} $  (RSI {r:.0f})")
        elif sig == "SAT" and pos is not None:
            pnl = (price / pos) * (1 - FEE) ** 2 - 1
            state["trades"].append(round(pnl, 6))
            del state["positions"][sym]
            log_row(sym, "SAT", price, r, round(pnl * 100, 2))
            sells.append(f"🔴 {sym[:-4]}  {fmt(price)} $  ({pnl * 100:+.2f}%)")

    if buys or sells:
        now = datetime.now(TR).strftime("%H:%M")
        parts = [f"⏱ {now} sinyalleri"]
        if buys:
            parts += ["", "AL:"] + buys
        if sells:
            parts += ["", "SAT (komisyon dahil sonuç):"] + sells
        parts += ["", f"📊 {stats(state['trades'])}",
                  f"Açık sanal pozisyon: {len(state['positions'])}"]
        send("\n".join(parts))

    if symbols and errors > len(symbols) / 2:
        send(f"⚠️ Veri alınamadı: {errors}/{len(symbols)} coin. Binance verisine erişim sorunu olabilir.")

    save_state(state)
    print(f"{datetime.now(TR):%H:%M} | {len(symbols)} coin | AL {len(buys)} | SAT {len(sells)} | hata {errors}")


def main():
    state = load_state()
    if "--once" in sys.argv:
        check_once(state)
        return
    syms = get_symbols(state)
    send(f"🤖 Sinyal botu başladı\nTakip: {len(syms)} coin (Midas ∩ Binance)\n"
         f"Kontrol: her 5 dk | EMA{EMA_FAST}/{EMA_SLOW} + RSI\n📊 {stats(state['trades'])}")
    while True:
        try:
            check_once(state)
        except Exception as e:
            print("Tur hatası:", e)
        now = time.time()
        time.sleep(CHECK_EVERY - (now % CHECK_EVERY) + 10)


if __name__ == "__main__":
    main()
