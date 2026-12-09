from datetime import datetime, timedelta, timezone
import gc
import io
import json
import os
import re
import threading
import time
import urllib.parse
import xml.etree.ElementTree as ET

import edge_tts
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
import pandas as pd
from pydantic import BaseModel
import requests
import yfinance as yf

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
HIST_FILE = os.path.join(BASE_DIR, "rank1_history.json")
app = FastAPI(title="JK Cloud F&O + Cash + Rank 1 Scanner")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

TECH_CACHE = {"ts": 0.0, "tech": {}}
LIVE_CACHE = {"ts": 0.0, "data": None}
BOSS_CACHE = {"ts": 0.0, "data": None}
RANK1_CACHE = {"ts": 0.0, "data": None}
SCAN_LOCK = threading.Lock()

NIFTY50_SET = {
    "RELIANCE","TCS","HDFCBANK","ICICIBANK","INFY","SBIN","BHARTIARTL","ITC","LT","AXISBANK",
    "KOTAKBANK","MARUTI","TATAMOTORS","M&M","SUNPHARMA","CIPLA","TATASTEEL","JSWSTEEL","HINDALCO",
    "ULTRACEMCO","BAJFINANCE","NTPC","ONGC","WIPRO","HCLTECH","TITAN","ASIANPAINT","BAJAJ-AUTO",
    "EICHERMOT","HEROMOTOCO","DRREDDY","HINDUNILVR","NESTLEIND","BRITANNIA","TATACONSUM",
    "POWERGRID","BPCL","INDUSINDBK","ADANIPORTS","TRENT","BEL","SHRIRAMFIN","JIOFIN","TECHM","GRASIM"
}

FNO_SECTORS = {
    "PSU BANK": ["SBIN","BANKBARODA","BANKINDIA","PNB","CANBK","INDIANB","UNIONBANK","MAHABANK"],
    "PVT BANK": ["HDFCBANK","ICICIBANK","AXISBANK","KOTAKBANK","INDUSINDBK","FEDERALBNK","IDFCFIRSTB","RBLBANK","BANDHANBNK","AUBANK"],
    "IT": ["TCS","INFY","HCLTECH","WIPRO","TECHM","LTIM","PERSISTENT","COFORGE","MPHASIS","LTTS","OFSS","KPITTECH","TATAELXSI"],
    "AUTO": ["MARUTI","TATAMOTORS","M&M","BAJAJ-AUTO","EICHERMOT","HEROMOTOCO","TVSMOTOR","ASHOKLEY","BHARATFORG","MOTHERSON","EXIDEIND","SONACOMS"],
    "PHARMA": ["SUNPHARMA","CIPLA","DRREDDY","DIVISLAB","LUPIN","AUROPHARMA","TORNTPHARM","ALKEM","BIOCON","ZYDUSLIFE","GLENMARK","LAURUSLABS","APOLLOHOSP"],
    "METAL": ["TATASTEEL","JSWSTEEL","HINDALCO","VEDL","JINDALSTEL","NMDC","SAIL","NATIONALUM","HINDCOPPER","APLAPOLLO"],
    "FMCG": ["ITC","HINDUNILVR","NESTLEIND","BRITANNIA","TATACONSUM","DABUR","GODREJCP","MARICO","COLPAL","VBL","UBL","UNITDSPR"],
    "ENERGY": ["RELIANCE","ONGC","NTPC","POWERGRID","BPCL","IOC","GAIL","TATAPOWER","ADANIGREEN","ADANIENSOL","JSWENERGY","NHPC","IGL","PETRONET"],
    "REALTY": ["DLF","GODREJPROP","LODHA","OBEROIRLTY","PRESTIGE","PHOENIXLTD","BRIGADE"],
    "CEMENT": ["ULTRACEMCO","AMBUJACEM","ACC","SHREECEM","DALBHARAT","JKCEMENT","RAMCOCEM"],
    "FIN SERVICE": ["BAJFINANCE","BAJAJFINSV","JIOFIN","CHOLAFIN","SHRIRAMFIN","MUTHOOTFIN","HDFCLIFE","SBILIFE","ICICIPRULI","PFC","RECLTD","IRFC","LICHSGFIN","LTF"],
    "CAPITAL MKT": ["BSE","CDSL","MCX","ANGELONE","CAMS","KFINTECH","IEX"],
    "DEFENCE & INFRA": ["HAL","BEL","MAZDOCK","DATAPATTNS","LT","BHEL","SIEMENS","ABB","CUMMINSIND","CGPOWER","RVNL","IRCTC","CONCOR","ADANIPORTS","GMRAIRPORT"],
    "CHEMICALS": ["TATACHEM","HSCL","SRF","PIIND","AARTIIND","NAVINFLUOR","DEEPAKNTR","ATUL","UPL"],
    "CONSR DURBL": ["TITAN","DIXON","KAYNES","POLYCAB","KEI","VOLTAS","HAVELLS","CROMPTON","BLUESTARCO","ASIANPAINT","PIDILITIND","TRENT"],
    "MEDIA & TELECOM": ["BHARTIARTL","INDUSTOWER","IDEA","TATACOMM","ZEEL","PVRINOX","SUNTV"],
}

CASH_NIFTY500 = [
    "HSCL","RRKABEL","DATAPATTNS","COCHINSHIP","GRSE","ZENTEC","RAILTEL","IRCON","SUZLON","TANLA",
    "TEJASNET","ENGINERSIN","TIMKEN","KAJARIACER","AETHER","RITES","MAPMYINDIA","KPIGREEN","BEML",
    "AEGISLOG","ANANTRAJ","ASTERDM","BLUEDART","CASTROLIND","CEATLTD","CENTURYPLY","CLEAN",
    "CREDITACC","FINCABLES","GPPL","HONASA","JKLAKSHMI","KARURVYSYA","KSB","TATAINVEST"
]

SECTOR_OF = {s: sec for sec, syms in FNO_SECTORS.items() for s in syms}
for cs in CASH_NIFTY500:
    if cs not in SECTOR_OF:
        SECTOR_OF[cs] = "CASH (NIFTY 500)"

FNO_SET = set(s for syms in FNO_SECTORS.values() for s in syms)
ALL_SYMS = sorted(SECTOR_OF.keys())

OFFICIAL_INDICES = [
    ("^NSEI", "NIFTY 50"), ("^NSEBANK", "NIFTY BANK"), ("^CNXPSUBANK", "PSU BANK"),
    ("^CNXIT", "NIFTY IT"), ("^CNXAUTO", "NIFTY AUTO"), ("^CNXPHARMA", "NIFTY PHARMA"),
    ("^CNXMETAL", "NIFTY METAL"), ("^CNXFMCG", "NIFTY FMCG"), ("^CNXREALTY", "NIFTY REALTY"),
    ("^CNXENERGY", "NIFTY ENERGY"), ("^CNXINFRA", "NIFTY INFRA"), ("^CNXMEDIA", "NIFTY MEDIA"),
    ("^CNXCMDT", "COMMODITIES"), ("^CNXCONSUM", "CONSUMPTION"), ("^CNXMIDCAP", "MIDCAP 100"),
    ("^INDIAVIX", "INDIA VIX"),
]

CHART_ALIASES = {
    "NIFTY": ("^NSEI", "NIFTY 50"), "NIFTY 50": ("^NSEI", "NIFTY 50"),
    "NIFTY BANK": ("^NSEBANK", "NIFTY BANK"), "BANKNIFTY": ("^NSEBANK", "NIFTY BANK"), "BANK NIFTY": ("^NSEBANK", "NIFTY BANK"),
    "PSU BANK": ("^CNXPSUBANK", "NIFTY PSU BANK"), "NIFTY PSU BANK": ("^CNXPSUBANK", "NIFTY PSU BANK"),
    "NIFTY IT": ("^CNXIT", "NIFTY IT"), "IT": ("^CNXIT", "NIFTY IT"),
    "NIFTY AUTO": ("^CNXAUTO", "NIFTY AUTO"), "AUTO": ("^CNXAUTO", "NIFTY AUTO"),
    "NIFTY PHARMA": ("^CNXPHARMA", "NIFTY PHARMA"), "PHARMA": ("^CNXPHARMA", "NIFTY PHARMA"),
    "NIFTY METAL": ("^CNXMETAL", "NIFTY METAL"), "METAL": ("^CNXMETAL", "NIFTY METAL"),
    "NIFTY FMCG": ("^CNXFMCG", "NIFTY FMCG"), "FMCG": ("^CNXFMCG", "NIFTY FMCG"),
    "NIFTY REALTY": ("^CNXREALTY", "NIFTY REALTY"), "REALTY": ("^CNXREALTY", "NIFTY REALTY"),
    "NIFTY ENERGY": ("^CNXENERGY", "NIFTY ENERGY"), "ENERGY": ("^CNXENERGY", "NIFTY ENERGY"),
    "NIFTY INFRA": ("^CNXINFRA", "NIFTY INFRA"), "NIFTY MEDIA": ("^CNXMEDIA", "NIFTY MEDIA"),
    "COMMODITIES": ("^CNXCMDT", "COMMODITIES"), "CONSUMPTION": ("^CNXCONSUM", "CONSUMPTION"),
    "MIDCAP 100": ("^CNXMIDCAP", "MIDCAP 100"), "INDIA VIX": ("^INDIAVIX", "INDIA VIX"),
    "CEMENT": ("ULTRACEMCO.NS", "ULTRACEMCO (Cement)"),
}


def load_hist():
    try:
        with open(HIST_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def save_hist(h):
    try:
        with open(HIST_FILE, "w", encoding="utf-8") as f:
            json.dump(h, f, ensure_ascii=False, indent=2)
    except Exception:
        pass


def is_market_open_ist() -> bool:
    ist = datetime.now(timezone(timedelta(hours=5, minutes=30)))
    if ist.weekday() >= 5:
        return False
    return (9, 15) <= (ist.hour, ist.minute) <= (15, 30)


def calc_rsi(series, period=14):
    if len(series) < period + 2:
        return 50.0
    delta = series.diff()
    gain = delta.clip(lower=0).rolling(period).mean()
    loss = (-delta.clip(upper=0)).rolling(period).mean()
    rs = gain / loss.replace(0, 1e-9)
    val = (100 - (100 / (1 + rs))).iloc[-1]
    return round(float(val), 1) if pd.notna(val) else 50.0


def download_batched(tickers, period, interval="1d"):
    frames = {}
    for i in range(0, len(tickers), 70):
        chunk = tickers[i:i + 70]
        try:
            df = yf.download(chunk, period=period, interval=interval, group_by="ticker", auto_adjust=False, threads=True, progress=False)
            if isinstance(df.columns, pd.MultiIndex):
                for sym in set(df.columns.get_level_values(0)):
                    frames[sym] = df[sym]
            elif len(chunk) == 1:
                frames[chunk[0]] = df
        except Exception:
            continue
    return frames


def update_tech_cache():
    frames = download_batched([f"{s}.NS" for s in ALL_SYMS], "1mo")
    tech = {}
    for s in ALL_SYMS:
        t = f"{s}.NS"
        if t not in frames:
            continue
        try:
            sub = frames[t].dropna(subset=["Close", "High"])
            if len(sub) < 5:
                continue
            avg_v = float(sub["Volume"].iloc[:-1].mean()) if len(sub) >= 6 else float(sub["Volume"].mean())
            h1m = float(sub["High"].iloc[:-1].max())
            ema20 = float(sub["Close"].ewm(span=20).mean().iloc[-1])
            rsi14 = calc_rsi(sub["Close"])
            tech[s] = {"avgVol": avg_v, "high3m": round(h1m, 2), "ema20": round(ema20, 2), "rsi": rsi14}
        except Exception:
            continue
    if tech:
        TECH_CACHE["ts"], TECH_CACHE["tech"] = time.time(), tech
    gc.collect()


def backfill_past_rank1_history(frames_5d):
    """Backfills last 3 trading days' top Rank-1 candidates from 5d daily frames if history is empty."""
    hist = load_hist()
    if len(hist) >= 3:
        return hist
    try:
        sample = frames_5d.get("^NSEI")
        if sample is None or len(sample) < 3:
            return hist
        dates = [str(idx)[:10] for idx in sample.index[:-1]][-3:]
        for d_idx, dt_str in enumerate(dates):
            if dt_str in hist:
                continue
            pos_in_df = -(len(dates) - d_idx + 1)
            day_picks = []
            for s in ALL_SYMS:
                sub = frames_5d.get(f"{s}.NS")
                if sub is None:
                    continue
                sub = sub.dropna(subset=["Close", "High", "Low"])
                if len(sub) < abs(pos_in_df) + 1:
                    continue
                try:
                    ltp = float(sub["Close"].iloc[pos_in_df])
                    prev = float(sub["Close"].iloc[pos_in_df - 1])
                    pdh = float(sub["High"].iloc[pos_in_df - 1])
                    hi = float(sub["High"].iloc[pos_in_df])
                    lo = float(sub["Low"].iloc[pos_in_df])
                    vol = float(sub["Volume"].iloc[pos_in_df])
                    avg_v = float(sub["Volume"].mean())
                    pct = round(((ltp - prev) / prev) * 100, 2) if prev else 0.0
                    vx = round(vol / avg_v, 2) if avg_v > 0 else 1.0
                    if pct > 1.0 and ltp > pdh and vx >= 1.1:
                        sc = pct * 2 + vx * 2 + (2 if (ltp - lo) / max(hi - lo, 0.01) > 0.7 else 0)
                        day_picks.append({"sym": s, "sector": SECTOR_OF[s], "ltp": round(ltp, 2), "chgPct": pct, "volX": vx, "score": round(sc, 1), "passed": 9})
                except Exception:
                    continue
            day_picks.sort(key=lambda x: x["score"], reverse=True)
            if day_picks:
                hist[dt_str] = day_picks[:5]
        save_hist(hist)
    except Exception:
        pass
    return hist


def refresh_live_data():
    if not SCAN_LOCK.acquire(blocking=False):
        return LIVE_CACHE["data"]
    try:
        tech = TECH_CACHE["tech"]
        idx_tickers = [x[0] for x in OFFICIAL_INDICES]
        stk_tickers = [f"{s}.NS" for s in ALL_SYMS]
        frames = download_batched(idx_tickers + stk_tickers, "5d")
        tdate = datetime.now().strftime("%Y-%m-%d")

        indices = []
        for sym, nm in OFFICIAL_INDICES:
            if sym not in frames:
                continue
            try:
                sub = frames[sym].dropna(subset=["Close"])
                if len(sub) >= 2:
                    ltp, prev = float(sub["Close"].iloc[-1]), float(sub["Close"].iloc[-2])
                    chg = round(ltp - prev, 2)
                    pct = round((chg / prev) * 100, 2) if prev else 0.0
                    if sym == "^NSEI":
                        tdate = str(sub.index[-1])[:10]
                    indices.append({"sym": sym, "name": nm, "ltp": round(ltp, 2), "chg": chg, "chgPct": pct, "pos": chg >= 0})
            except Exception:
                continue

        stocks = []
        for s in ALL_SYMS:
            t = f"{s}.NS"
            if t not in frames:
                continue
            try:
                sub = frames[t].dropna(subset=["Close", "High", "Low"])
                if len(sub) < 2:
                    continue
                ltp, prev = float(sub["Close"].iloc[-1]), float(sub["Close"].iloc[-2])
                hi, lo = float(sub["High"].iloc[-1]), float(sub["Low"].iloc[-1])
                pdh, pdl = round(float(sub["High"].iloc[-2]), 2), round(float(sub["Low"].iloc[-2]), 2)
                vol = float(sub["Volume"].iloc[-1]) if "Volume" in sub.columns else 0.0
                tc = tech.get(s, {"avgVol": vol, "high3m": hi, "ema20": ltp, "rsi": 50.0})
                vx = round(vol / tc["avgVol"], 2) if tc["avgVol"] > 0 else 1.0
                chg = round(ltp - prev, 2)
                pct = round((chg / prev) * 100, 2) if prev else 0.0
                nbrk = ltp >= (tc["high3m"] * 0.97)
                above_pdh = ltp > pdh
                near_hi = ((ltp - lo) / (hi - lo)) >= 0.72 if hi > lo else False
                raw_pts = 40
                if pct > 0: raw_pts += min(pct * 5.5, 22)
                if vx >= 1.2: raw_pts += min((vx - 1.0) * 10, 18)
                if above_pdh: raw_pts += 10
                if near_hi: raw_pts += 6
                if ltp > tc["ema20"]: raw_pts += 4
                prob = int(min(max(round(raw_pts), 35), 97))

                score = (pct * 1.5) + (vx * 2.0) + (3.0 if nbrk else 0) + (2.0 if above_pdh else 0)
                bear_score = (-pct * 1.5) + (vx * 1.8) + (2.0 if ltp < tc["ema20"] else 0) + (2.0 if tc["rsi"] < 45 else 0)
                stocks.append({
                    "sym": s, "sector": SECTOR_OF[s], "isFno": s in FNO_SET,
                    "ltp": round(ltp, 2), "chg": chg, "chgPct": pct, "pos": chg >= 0,
                    "volX": vx, "dayHigh": round(hi, 2), "dayLow": round(lo, 2),
                    "pdh": pdh, "pdl": pdl, "high3m": tc["high3m"], "ema20": tc["ema20"],
                    "rsi": tc["rsi"], "nearBrk": nbrk, "prob": prob,
                    "score": round(score, 2), "bearScore": round(bear_score, 2)
                })
            except Exception:
                continue

        old = LIVE_CACHE["data"]
        if old and len(stocks) < len(old["stocks"]) * 0.7:
            return old

        fno_stks = [x for x in stocks if x["isFno"]]
        adv = sum(1 for x in fno_stks if x["chgPct"] > 0.05)
        dec = sum(1 for x in fno_stks if x["chgPct"] < -0.05)
        unch = len(fno_stks) - adv - dec
        tot_ad = max(adv + dec, 1)

        n50 = [x for x in stocks if x["sym"] in NIFTY50_SET]
        n_adv = sum(1 for x in n50 if x["chgPct"] > 0.05)
        n_dec = sum(1 for x in n50 if x["chgPct"] < -0.05)

        sec_map = {**FNO_SECTORS, "CASH (NIFTY 500)": CASH_NIFTY500}
        sectors = []
        for sec_name, syms in sec_map.items():
            ss = sorted([x for x in stocks if x["sym"] in syms], key=lambda k: k["chgPct"], reverse=True)
            if not ss:
                continue
            avg_chg = round(sum(x["chgPct"] for x in ss) / len(ss), 2)
            s_adv = sum(1 for x in ss if x["chgPct"] > 0.05)
            s_dec = sum(1 for x in ss if x["chgPct"] < -0.05)
            sectors.append({"name": sec_name, "avgChg": avg_chg, "adv": s_adv, "dec": s_dec, "pos": avg_chg >= 0, "stocks": ss})
        sectors.sort(key=lambda x: x["avgChg"], reverse=True)

        if not load_hist():
            backfill_past_rank1_history(frames)

        mkt_open = is_market_open_ist()
        payload = {
            "date": tdate, "marketOpen": mkt_open,
            "updatedAt": datetime.now(timezone(timedelta(hours=5, minutes=30))).strftime("%H:%M:%S") + (" IST LIVE" if mkt_open else " (Closed)"),
            "fnoBreadth": {"adv": adv, "dec": dec, "unch": unch, "total": len(fno_stks), "advPct": round((adv / tot_ad) * 100)},
            "niftyBreadth": {"adv": n_adv, "dec": n_dec, "bias": "BULLISH" if n_adv >= n_dec else "BEARISH"},
            "indices": indices, "sectors": sectors, "stocks": stocks,
        }
        LIVE_CACHE["ts"], LIVE_CACHE["data"] = time.time(), payload
        gc.collect()
        return payload
    finally:
        SCAN_LOCK.release()


def scan_rank1_10cond(force=False):
    """Exact 10-Condition Top Gainer Rank 1 Scanner + Daily History Save."""
    now = time.time()
    if not force and RANK1_CACHE["data"] and (not is_market_open_ist() or now - RANK1_CACHE["ts"] < 20):
        return RANK1_CACHE["data"]

    data = run_live_scan()
    if not data or not data["sectors"]:
        return {"date": "", "ranks": [], "history": load_hist()}

    sec_map = {s["name"]: s for s in data["sectors"]}
    top_sec_names = {s["name"] for s in data["sectors"][:4] if s["avgChg"] > 0}
    mkt_adv_ok = data["fnoBreadth"]["adv"] >= data["fnoBreadth"]["dec"]

    # Pick top 35 positive stocks from strongest sectors + highest momentum
    candidates = sorted(
        [s for s in data["stocks"] if s["chgPct"] > 0.2],
        key=lambda x: (x["sector"] in top_sec_names, x["ltp"] > x["pdh"], x["prob"]),
        reverse=True
    )[:35]

    frames = download_batched([f"{c['sym']}.NS" for c in candidates], "2d", interval="5m") if candidates else {}
    ranked = []

    for c in candidates:
        t = f"{c['sym']}.NS"
        df = frames.get(t)
        vwap = c["ltp"]
        orb_brk = False
        up_vol_pct = 50
        if df is not None and not df.empty:
            try:
                df = df.dropna(subset=["Open", "High", "Low", "Close", "Volume"])
                last_day = df.index[-1].date()
                tdf = df[df.index.date == last_day]
                if len(tdf) >= 2:
                    tp = (tdf["High"] + tdf["Low"] + tdf["Close"]) / 3.0
                    cum_v = tdf["Volume"].cumsum()
                    vwap_s = (tp * tdf["Volume"]).cumsum() / cum_v.replace(0, 1)
                    vwap = round(float(vwap_s.iloc[-1]), 2)
                    # Opening Range Breakout (first 3 candles = 9:15-9:30 High)
                    orb_hi = float(tdf["High"].iloc[:min(3, len(tdf))].max())
                    orb_brk = c["ltp"] > orb_hi
                    up_v = float(tdf.loc[tdf["Close"] >= tdf["Open"], "Volume"].sum())
                    tot_v = float(tdf["Volume"].sum())
                    up_vol_pct = round((up_v / tot_v) * 100) if tot_v > 0 else 50
            except Exception:
                pass

        sec_obj = sec_map.get(c["sector"], {"avgChg": 0})
        rng = max(c["dayHigh"] - c["dayLow"], 0.01)
        buy_press = ((c["ltp"] - c["dayLow"]) / rng) >= 0.58 and up_vol_pct >= 52

        conds = [
            {"id": 1, "name": "Sector Strength", "ok": sec_obj["avgChg"] > 0, "val": f"{sec_obj['avgChg']}%"},
            {"id": 2, "name": "Volume > Avg", "ok": c["volX"] >= 1.1, "val": f"{c['volX']}x"},
            {"id": 3, "name": "Price Momentum", "ok": c["chgPct"] >= 0.8, "val": f"+{c['chgPct']}%"},
            {"id": 4, "name": "PDH Break", "ok": c["ltp"] > c["pdh"], "val": f"PDH ₹{c['pdh']}"},
            {"id": 5, "name": "Buying Pressure", "ok": buy_press, "val": f"UpVol {up_vol_pct}%"},
            {"id": 6, "name": "Market Adv > Dec", "ok": mkt_adv_ok, "val": f"{data['fnoBreadth']['adv']}/{data['fnoBreadth']['dec']}"},
            {"id": 7, "name": "Relative Strength", "ok": c["chgPct"] > sec_obj["avgChg"], "val": f">{sec_obj['avgChg']}%"},
            {"id": 8, "name": "Above VWAP", "ok": c["ltp"] > vwap, "val": f"VWAP ₹{vwap}"},
            {"id": 9, "name": "Opening Breakout", "ok": orb_brk or c["nearBrk"], "val": "ORB ✓" if orb_brk else "Near Hi"},
            {"id": 10, "name": "Accumulation (Proxy)", "ok": up_vol_pct >= 55 and c["volX"] >= 1.15, "val": f"{up_vol_pct}% BuyVol"},
        ]
        passed = sum(1 for x in conds if x["ok"])
        if passed >= 7:
            strength_score = round((passed * 10) + c["chgPct"] + (c["volX"] * 1.5), 1)
            ranked.append({**c, "vwap": vwap, "passed": passed, "checks": conds, "strengthScore": strength_score})

    ranked.sort(key=lambda x: (x["passed"], x["strengthScore"]), reverse=True)
    for idx, r in enumerate(ranked):
        r["rank"] = idx + 1

    # Save today's top Rank 1-5 picks into Daily History
    hist = load_hist()
    if ranked:
        hist[data["date"]] = [
            {"rank": r["rank"], "sym": r["sym"], "sector": r["sector"], "ltp": r["ltp"], "chgPct": r["chgPct"], "volX": r["volX"], "passed": r["passed"]}
            for r in ranked[:5]
        ]
        # Keep latest 30 trading days
        keys_sorted = sorted(hist.keys(), reverse=True)[:30]
        hist = {k: hist[k] for k in keys_sorted}
        save_hist(hist)

    gc.collect()
    res = {
        "date": data["date"], "updatedAt": data["updatedAt"],
        "marketBreadth": data["fnoBreadth"], "topSector": data["sectors"][0],
        "ranks": ranked[:15], "history": hist
    }
    RANK1_CACHE["ts"], RANK1_CACHE["data"] = now, res
    return res


def scan_boss_setup(force=False):
    now = time.time()
    if not force and BOSS_CACHE["data"] and (not is_market_open_ist() or now - BOSS_CACHE["ts"] < 20):
        return BOSS_CACHE["data"]

    data = run_live_scan()
    if not data or not data["sectors"]:
        return {"bias": "NEUTRAL", "matches": [], "nearMatches": []}

    nb = data.get("niftyBreadth", {"adv": 0, "dec": 0, "bias": "BULLISH"})
    top_secs = data["sectors"][:3]
    weak_secs = list(reversed(data["sectors"][-2:]))

    candidates, seen = [], set()
    for sec in top_secs:
        for st in sec["stocks"]:
            if st["ltp"] >= st.get("pdh", st["ltp"]) * 0.997 and abs(st["chgPct"]) <= 12.0 and st["sym"] not in seen:
                candidates.append((st, "BULL")); seen.add(st["sym"])
    for st in sorted(data["stocks"], key=lambda x: x["prob"], reverse=True)[:22]:
        if st["ltp"] > st.get("pdh", st["ltp"]) and abs(st["chgPct"]) <= 12.0 and st["sym"] not in seen:
            candidates.append((st, "BULL")); seen.add(st["sym"])
    for sec in weak_secs:
        for st in sec["stocks"]:
            if st["ltp"] <= st.get("pdl", st["ltp"]) * 1.003 and abs(st["chgPct"]) <= 10.0 and st["sym"] not in seen:
                candidates.append((st, "BEAR")); seen.add(st["sym"])

    candidates = candidates[:38]
    frames = download_batched([f"{c[0]['sym']}.NS" for c in candidates], "2d", interval="5m") if candidates else {}
    triggered, ready_watch = [], []

    for c, side in candidates:
        t = f"{c['sym']}.NS"
        if t not in frames:
            continue
        try:
            df = frames[t].dropna(subset=["Open", "High", "Low", "Close", "Volume"])
            if len(df) < 5:
                continue
            last_day = df.index[-1].date()
            tdf = df[df.index.date == last_day]
            if len(tdf) < 4:
                continue

            vols = tdf["Volume"].values
            opens, closes = tdf["Open"].values, tdf["Close"].values
            highs, lows = tdf["High"].values, tdf["Low"].values
            pdh, pdl = float(c["pdh"]), float(c["pdl"])

            for k in range(len(tdf) - 1, 2, -1):
                v = float(vols[k])
                if v <= 0:
                    continue
                prev_min = float(vols[:k].min())
                is_red, is_green = closes[k] < opens[k], closes[k] > opens[k]
                if not (is_red if side == "BULL" else is_green):
                    continue
                if not ((highs[k] >= pdh * 0.996) if side == "BULL" else (lows[k] <= pdl * 1.004)):
                    continue
                if v <= prev_min * 1.05:
                    hi_k, lo_k = round(float(highs[k]), 2), round(float(lows[k]), 2)
                    entry = hi_k if side == "BULL" else lo_k
                    sl = lo_k if side == "BULL" else hi_k
                    risk = round(abs(entry - sl), 2)
                    ctime = str(tdf.index[k])[11:16]
                    confirmed = any((closes[m] > hi_k and closes[m] > pdh) if side == "BULL" else (closes[m] < lo_k and closes[m] < pdl) for m in range(k + 1, len(tdf)))
                    if confirmed and k >= len(tdf) - 12:
                        triggered.append({**c, "pattern": f"3 {'BUY >PDH + LowVol Red' if side=='BULL' else 'SELL <PDL + LowVol Grn'} ({ctime})", "side": side, "entry": entry, "sl": sl, "risk": risk, "candleTime": ctime})
                        break
                    elif not confirmed and k >= len(tdf) - 3:
                        ready_watch.append({**c, "pattern": f"Wait Break {'>' if side=='BULL' else '<'}{entry} (LowVol {ctime})", "side": side, "entry": entry, "sl": sl, "risk": risk, "candleTime": ctime})
                        break
        except Exception:
            continue

    gc.collect()
    res = {"date": data["date"], "updatedAt": data["updatedAt"], "niftyBreadth": nb, "strongSector": top_secs[0], "weakSector": weak_secs[0], "matches": triggered[:15], "nearMatches": ready_watch[:15]}
    BOSS_CACHE["ts"], BOSS_CACHE["data"] = now, res
    return res


def _bg_loop():
    try:
        refresh_live_data()
        update_tech_cache()
        refresh_live_data()
        scan_boss_setup(force=True)
        scan_rank1_10cond(force=True)
    except Exception:
        pass
    while True:
        time.sleep(15 if is_market_open_ist() else 60)
        if time.time() - TECH_CACHE["ts"] > 900:
            try:
                update_tech_cache()
            except Exception:
                pass
        if is_market_open_ist() or LIVE_CACHE["data"] is None:
            try:
                refresh_live_data()
                scan_boss_setup(force=True)
                scan_rank1_10cond(force=True)
            except Exception:
                pass


@app.on_event("startup")
def start_bg():
    threading.Thread(target=_bg_loop, daemon=True).start()


def run_live_scan(force=False):
    if force or LIVE_CACHE["data"] is None:
        return refresh_live_data()
    return LIVE_CACHE["data"]


def get_yt_transcript(url: str):
    m = re.search(r"(?:v=|youtu\.be/|shorts/)([A-Za-z0-9_-]{11})", url)
    if not m:
        return ""
    vid = m.group(1)
    try:
        from youtube_transcript_api import YouTubeTranscriptApi
        api = YouTubeTranscriptApi()
        try:
            tr = api.list(vid).find_transcript(["hi", "en", "en-IN"])
            return " ".join([getattr(x, "text", "") for x in tr.fetch()])[:6000]
        except Exception:
            for tr in api.list(vid):
                return " ".join([getattr(x, "text", "") for x in tr.fetch()])[:6000]
    except Exception:
        return ""


def fetch_news():
    news = []
    try:
        q = urllib.parse.quote_plus('(Nifty OR Sensex OR RBI OR "stock market" OR stocks) India when:2d')
        r = requests.get(f"https://news.google.com/rss/search?q={q}&hl=en-IN&gl=IN&ceid=IN:en", headers={"User-Agent": "Mozilla/5.0"}, timeout=10)
        root = ET.fromstring(r.content)
        for item in root.findall(".//item"):
            t = item.findtext("title", "")
            if any(bad in t.lower() for bad in ["share price today", "scanx", "live bse/nse"]):
                continue
            news.append(t)
            if len(news) >= 5:
                break
    except Exception:
        pass
    return news


def norm_sym(raw: str):
    s = raw.strip().upper()
    if s in CHART_ALIASES:
        return CHART_ALIASES[s]
    if s.startswith("^") or s.endswith(".NS") or s.endswith(".BO"):
        return s, s.replace(".NS", "").replace(".BO", "")
    return f"{s}.NS", s


@app.get("/")
def home():
    p = os.path.join(BASE_DIR, "index.html")
    return FileResponse(p) if os.path.exists(p) else JSONResponse({"ok": True})


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/api/tts")
async def api_tts(text: str = Query(...), voice: str = Query("hi-IN-MadhurNeural")):
    clean = re.sub(r"[*#`<>_]", " ", text)[:450]
    comm = edge_tts.Communicate(clean, voice)
    buf = io.BytesIO()
    async for c in comm.stream():
        if c["type"] == "audio":
            buf.write(c["data"])
    buf.seek(0)
    return StreamingResponse(buf, media_type="audio/mpeg")


@app.get("/api/live-board")
def api_live_board(refresh: bool = False):
    data = run_live_scan(force=refresh)
    if not data:
        raise HTTPException(status_code=503, detail="Initializing market...")
    return data


@app.get("/api/boss-setup")
def api_boss_setup(refresh: bool = False):
    if not refresh and BOSS_CACHE["data"]:
        return BOSS_CACHE["data"]
    return scan_boss_setup(force=refresh)


@app.get("/api/rank1-scanner")
def api_rank1(refresh: bool = False):
    if not refresh and RANK1_CACHE["data"]:
        return RANK1_CACHE["data"]
    return scan_rank1_10cond(force=refresh)


@app.get("/api/chart/{symbol}")
def api_chart(symbol: str, tf: str = Query("5m")):
    yf_sym, disp = norm_sym(symbol)
    tf_map = {"1m": ("1d", "1m"), "5m": ("5d", "5m"), "10m": ("5d", "5m"), "15m": ("5d", "15m"), "1D": ("6mo", "1d")}
    period, interval = tf_map.get(tf, ("5d", "5m"))
    t = yf.Ticker(yf_sym)
    df = t.history(period=period, interval=interval, auto_adjust=False)
    if df is None or df.empty:
        df = t.history(period="5d", interval="5m", auto_adjust=False)
    if df is None or df.empty:
        raise HTTPException(status_code=404, detail=f"Not found: {disp}")
    df = df.dropna(subset=["Open", "High", "Low", "Close"]).copy()
    if tf == "1m":
        df = df[df.index.date == df.index[-1].date()]
    if tf == "10m":
        df = df.resample("10min").agg({"Open": "first", "High": "max", "Low": "min", "Close": "last", "Volume": "sum"}).dropna(subset=["Close"])
    df["EMA10"] = df["Close"].ewm(span=10).mean()
    intra = tf in ("1m", "5m", "10m", "15m")
    candles, vols, ema, seen = [], [], [], set()
    for idx, r in df.iterrows():
        tv = (int(idx.timestamp()) + 19800) if intra else str(idx)[:10]
        if tv in seen:
            continue
        seen.add(tv)
        o, h, l, c = round(float(r["Open"]), 2), round(float(r["High"]), 2), round(float(r["Low"]), 2), round(float(r["Close"]), 2)
        v = float(r["Volume"]) if "Volume" in df.columns and pd.notna(r["Volume"]) else 0.0
        candles.append({"time": tv, "open": o, "high": h, "low": l, "close": c})
        vols.append({"time": tv, "value": v, "color": "rgba(16,185,129,0.45)" if c >= o else "rgba(248,113,113,0.45)"})
        ema.append({"time": tv, "value": round(float(r["EMA10"]), 2)})
    last_day = df.index[-1].date()
    day_df = df[df.index.date == last_day]
    day_high, day_low = round(float(day_df["High"].max()), 2), round(float(day_df["Low"].min()), 2)
    last_vol = int(day_df["Volume"].sum()) if "Volume" in day_df.columns else 0
    ltp, prev, pdh, pdl = candles[-1]["close"], candles[0]["open"], day_high, day_low
    try:
        d = t.history(period="5d", interval="1d", auto_adjust=False).dropna(subset=["Close"])
        if len(d) >= 2:
            prev, ltp = round(float(d["Close"].iloc[-2]), 2), round(float(d["Close"].iloc[-1]), 2)
            pdh, pdl = round(float(d["High"].iloc[-2]), 2), round(float(d["Low"].iloc[-2]), 2)
    except Exception:
        pass
    chg = round(ltp - prev, 2)
    return {"displaySymbol": disp, "tf": tf, "ltp": ltp, "prevClose": prev, "pdh": pdh, "pdl": pdl, "chg": chg, "chgPct": round((chg / prev) * 100, 2) if prev else 0, "pos": chg >= 0, "dayHigh": day_high, "dayLow": day_low, "dayVol": last_vol, "candles": candles, "volumes": vols, "ema": ema}


class CmdReq(BaseModel):
    message: str
    apiKey: str = ""


@app.post("/api/command")
def api_command(req: CmdReq):
    msg = req.message.strip()
    low = msg.lower().strip(" ?!.,")
    if low in ("jk", "hey jk", "hi jk", "hello jk", "suno jk"):
        return {"reply": "Haan Boss, haazir hoon! Boliye kya karna hai?", "wake": True}

    gkey = req.apiKey.strip() or os.environ.get("GEMINI_API_KEY", "").strip()

    if "youtu" in low and any(w in low for w in ["setup", "video", "dekh", "strategy", "analyze", "scan", "kya"]):
        urls = re.findall(r"https?://\S+", msg)
        vurl = urls[0] if urls else ""
        if not vurl:
            return {"reply": "Boss, YouTube video link paste karein!"}
        if not gkey:
            return {"reply": "Boss, video analyze karne ke liye upar ⚙️ mein Free Gemini API Key save karein!"}
        transcript = get_yt_transcript(vurl)
        scan = run_live_scan()
        prompt = (
            "Analyze this trading strategy video and extract its exact setup rules in Hinglish + JSON filter.\n"
            f"Video URL: {vurl}\n" + (f"Transcript:\n{transcript}\n" if transcript else "Use the attached YouTube video directly.\n")
            + 'Return ONLY JSON: {"setupName":"short title","summary":"3-4 lines Hinglish explaining the setup","minVolX":0.0,"aboveEma20":true,"nearHigh":false,"rsiMin":35,"rsiMax":85,"bullish":true}'
        )
        parts = [{"text": prompt}]
        if not transcript:
            parts.insert(0, {"file_data": {"file_uri": vurl}})
        try:
            r = requests.post(f"https://generativelanguage.googleapis.com/v1beta/models/gemini-3.5-flash-lite:generateContent?key={gkey}", json={"contents": [{"role": "user", "parts": parts}], "generationConfig": {"responseMimeType": "application/json", "temperature": 0.2}}, timeout=30)
            rj = r.json()
            if "candidates" not in rj:
                return {"reply": f"Boss, Gemini error: {rj.get('error',{}).get('message',str(rj))[:180]}"}
            cfg_s = json.loads(rj["candidates"][0]["content"]["parts"][0]["text"])
            matches = [s for s in scan["stocks"] if ((cfg_s.get("bullish", True) and s["pos"]) or (not cfg_s.get("bullish", True) and not s["pos"])) and s["volX"] >= float(cfg_s.get("minVolX", 0)) and (not cfg_s.get("aboveEma20") or s["ltp"] >= s["ema20"]) and (not cfg_s.get("nearHigh") or s["nearBrk"]) and float(cfg_s.get("rsiMin", 0)) <= s["rsi"] <= float(cfg_s.get("rsiMax", 100))]
            matches.sort(key=lambda x: x["score"], reverse=True)
            if not matches:
                matches = sorted([s for s in scan["stocks"] if s["pos"]], key=lambda x: x["score"], reverse=True)[:5]
            top_m = matches[:5]
            mlist = "\n".join([f"{i+1}. {m['sym']} ₹{m['ltp']} ({'+' if m['pos'] else ''}{m['chgPct']}%) | Vol {m['volX']}x" for i, m in enumerate(top_m)])
            return {"reply": f"🎥 Video Setup: {cfg_s.get('setupName','Strategy')}\n\n{cfg_s.get('summary','')}\n\n📊 Matching Charts ({scan['date']}):\n{mlist}", "picks": top_m, "chartSymbol": top_m[0]["sym"] if top_m else None, "chartTf": "5m"}
        except Exception as e:
            return {"reply": f"Boss, video analyze error: {str(e)[:150]}"}

    if "rank" in low or "10" in low:
        res = RANK1_CACHE["data"] or scan_rank1_10cond()
        rlist = res.get("ranks", [])[:5]
        if rlist:
            txt = "\n".join([f"Rank #{r['rank']} {r['sym']} ({r['passed']}/10) ₹{r['ltp']} (+{r['chgPct']}%) | VWAP ₹{r['vwap']}" for r in rlist])
            return {"reply": f"🏆 Top Rank-1 Scanner ({res['date']}):\n\n{txt}", "picks": rlist, "chartSymbol": rlist[0]["sym"], "chartTf": "5m"}
        return {"reply": "Boss, abhi koi 8+/10 condition wala stock nahi mila."}

    if "boss setup" in low or "setup" in low or "pdh" in low or "pdl" in low or ("low" in low and "volume" in low):
        res = BOSS_CACHE["data"] or scan_boss_setup()
        nb = res.get("niftyBreadth", {"adv": 0, "dec": 0, "bias": "BULLISH"})
        all_m = res.get("matches", []) + res.get("nearMatches", [])
        if all_m:
            lines = "\n".join([f"• {m['sym']} ({m['sector']}): {m['pattern']} | Entry ₹{m['entry']} | SL ₹{m['sl']}" for m in all_m[:6]])
            return {"reply": f"Boss Setup (PDH + 5m Day LowVol)!\nNifty 50: {nb['adv']} Adv / {nb['dec']} Dec ({nb['bias']})\n\n{lines}", "picks": all_m[:6], "chartSymbol": all_m[0]["sym"], "chartTf": "5m"}
        return {"reply": "Boss, abhi koi exact PDH + Day LowVol Red candle setup nahi mila."}

    if "whatsapp" in low:
        return {"reply": "Ji Boss! WhatsApp kholne ke liye tap karein.", "actionUrl": "https://wa.me/", "actionLabel": "Open WhatsApp"}
    if "tradingview" in low or "trading view" in low:
        sym = "BANKNIFTY" if "bank" in low else ("NIFTY" if "nifty" in low else "RELIANCE")
        return {"reply": f"Ji Boss! TradingView {sym} (5m) kholne ke liye tap karein.", "actionUrl": f"https://in.tradingview.com/chart/?symbol=NSE:{sym}&interval=5", "actionLabel": f"Open TradingView ({sym})"}
    if re.search(r"(nse|nsc|nac|heat\s*map|hit\s*map|eat\s*map)", low) and "news" not in low:
        return {"reply": "Ji Boss! NSE Heatmap kholne ke liye tap karein.", "actionUrl": "https://www.nseindia.com/market-data/live-market-indices/heatmap", "actionLabel": "Open NSE Heatmap"}
    if "horizontal" in low or ("line" in low and ("high" in low or "low" in low)):
        return {"reply": "Ji Boss, Chart par line khich di hai!", "drawLine": "DAY_LOW" if "low" in low else "DAY_HIGH"}
    if any(w in low for w in ["khabar", "news", "pick", "breakout", "gainer", "loser"]):
        scan = run_live_scan(); news = fetch_news()
        bulls = sorted([s for s in scan["stocks"] if s["prob"] >= 75], key=lambda x: x["prob"], reverse=True)[:5]
        if not bulls:
            bulls = sorted([s for s in scan["stocks"] if s["pos"]], key=lambda x: x["score"], reverse=True)[:5]
        bears = sorted([s for s in scan["stocks"] if not s["pos"]], key=lambda x: x["bearScore"], reverse=True)[:5]
        ntxt = "\n".join([f"• {n}" for n in news]) if news else "• Fresh news check ki gayi."
        btxt = "\n".join([f"{i+1}. {p['sym']} ₹{p['ltp']} (+{p['chgPct']}%) [Score {p['prob']}%]" for i, p in enumerate(bulls)])
        ltxt = "\n".join([f"{i+1}. {p['sym']} ₹{p['ltp']} ({p['chgPct']}%)" for i, p in enumerate(bears)])
        return {"reply": f"Boss ({scan['date']}), News + 80-95% Top Gainer Radar:\n\n📰 News:\n{ntxt}\n\n🚀 Potential Top Gainers:\n{btxt}\n\n🔴 Bearish:\n{ltxt}", "picks": bulls[:3] + bears[:2]}
    if any(w in low for w in ["chart", "candle"]):
        sym = next((k for k in CHART_ALIASES if k.lower() in low), None) or "NIFTY 50"
        return {"reply": f"Ji Boss! {sym} chart khol raha hoon.", "chartSymbol": sym, "chartTf": "5m"}

    if gkey:
        try:
            scan = run_live_scan()
            r = requests.post(
                f"https://generativelanguage.googleapis.com/v1beta/models/gemini-3.5-flash-lite:generateContent?key={gkey}",
                json={"contents": [{"role": "user", "parts": [{"text": f"You are JK, Boss's loyal AI trading assistant. Call user 'Boss'. Reply in short Hinglish.\nNifty50: {scan['niftyBreadth']}\nTop Sector: {scan['sectors'][0]['name']}\nBoss: {msg}"}]}]},
                timeout=15,
            )
            rj = r.json()
            if "candidates" in rj:
                return {"reply": rj["candidates"][0]["content"]["parts"][0]["text"]}
        except Exception:
            pass

    return {"reply": "Boss, 'Rank 1 dikhao' ya 'Boss setup dikhao' bolein!"}
