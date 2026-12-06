from datetime import datetime
import os
import re
import time
import urllib.parse
import xml.etree.ElementTree as ET

from bs4 import BeautifulSoup
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
import pandas as pd
from pydantic import BaseModel
import requests
import yfinance as yf

app = FastAPI(title="JK Personal AI")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
MARKET_CACHE = {"ts": 0.0, "data": None}
CACHE_TTL = 180

SECTORS = {
    "IT": ["TCS", "INFY", "HCLTECH", "WIPRO", "TECHM", "PERSISTENT"],
    "Bank": ["HDFCBANK", "ICICIBANK", "SBIN", "KOTAKBANK", "AXISBANK", "INDUSINDBK"],
    "Auto": ["MARUTI", "TATAMOTORS", "M&M", "BAJAJ-AUTO", "EICHERMOT", "TVSMOTOR"],
    "Pharma": ["SUNPHARMA", "CIPLA", "DRREDDY", "DIVISLAB", "LUPIN", "ZYDUSLIFE"],
    "Metal": ["TATASTEEL", "JSWSTEEL", "HINDALCO", "VEDL", "JINDALSTEL"],
    "FMCG": ["ITC", "HINDUNILVR", "NESTLEIND", "BRITANNIA", "TATACONSUM"],
    "Energy": ["RELIANCE", "ONGC", "NTPC", "POWERGRID", "BPCL"],
    "Realty": ["DLF", "GODREJPROP", "LODHA", "OBEROIRLTY", "PRESTIGE"],
}

STOCK_TO_SECTOR = {sym: sec for sec, syms in SECTORS.items() for sym in syms}
ALL_NSE_TICKERS = [f"{sym}.NS" for sym in STOCK_TO_SECTOR.keys()]

SITE_URLS = {
    "nse": ("NSE India", "https://www.nseindia.com", "nseindia.com"),
    "bse": ("BSE India", "https://www.bseindia.com", "bseindia.com"),
    "screener": ("Screener.in", "https://www.screener.in", "screener.in"),
    "moneycontrol": ("Moneycontrol", "https://www.moneycontrol.com", "moneycontrol.com"),
    "tradingview": ("TradingView", "https://in.tradingview.com", "tradingview.com"),
    "google": ("Google", "https://www.google.com", ""),
    "youtube": ("YouTube", "https://www.youtube.com", "youtube.com"),
    "amazon": ("Amazon India", "https://www.amazon.in", "amazon.in"),
    "flipkart": ("Flipkart", "https://www.flipkart.com", "flipkart.com"),
    "instagram": ("Instagram", "https://www.instagram.com", "instagram.com"),
}

WEB_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) "
        "AppleWebKit/605.1.15 Version/18.0 Mobile/15E148 Safari/604.1"
    )
}


def fmt_vol(qty: float) -> str:
    if qty >= 1e7:
        return f"{qty / 1e7:.2f}Cr"
    if qty >= 1e5:
        return f"{qty / 1e5:.2f}L"
    if qty >= 1e3:
        return f"{qty / 1e3:.1f}K"
    return str(int(qty))


def normalize_yf_symbol(raw: str) -> tuple[str, str]:
    s = raw.strip().upper()
    aliases = {
        "NIFTY": "^NSEI",
        "NIFTY 50": "^NSEI",
        "NIFTY50": "^NSEI",
        "^NSEI": "^NSEI",
        "BANKNIFTY": "^NSEBANK",
        "BANK NIFTY": "^NSEBANK",
        "^NSEBANK": "^NSEBANK",
        "VIX": "^INDIAVIX",
        "INDIAVIX": "^INDIAVIX",
        "INDIA VIX": "^INDIAVIX",
        "^INDIAVIX": "^INDIAVIX",
    }
    if s in aliases:
        yf_sym = aliases[s]
        names = {"^NSEI": "NIFTY 50", "^NSEBANK": "BANK NIFTY", "^INDIAVIX": "INDIA VIX"}
        return yf_sym, names[yf_sym]
    if s.startswith("^") or s.endswith(".NS") or s.endswith(".BO"):
        return s, s.replace(".NS", "").replace(".BO", "")
    return f"{s}.NS", s


def fetch_real_market(force: bool = False) -> dict:
    now = time.time()
    if not force and MARKET_CACHE["data"] is not None and (now - MARKET_CACHE["ts"] < CACHE_TTL):
        return MARKET_CACHE["data"]

    indices_map = {"^NSEI": "NIFTY 50", "^NSEBANK": "BANK NIFTY", "^INDIAVIX": "INDIA VIX"}
    indices_out = []
    trade_date = datetime.now().strftime("%Y-%m-%d")

    idx_df = yf.download(
        list(indices_map.keys()),
        period="5d",
        interval="1d",
        group_by="ticker",
        auto_adjust=False,
        threads=True,
        progress=False,
    )

    for yf_sym, name in indices_map.items():
        try:
            if isinstance(idx_df.columns, pd.MultiIndex):
                sub = idx_df[yf_sym].dropna(subset=["Close"])
            else:
                sub = idx_df.dropna(subset=["Close"])
            if len(sub) >= 1:
                ltp = float(sub["Close"].iloc[-1])
                prev = float(sub["Close"].iloc[-2]) if len(sub) >= 2 else float(sub["Open"].iloc[-1])
                chg = ltp - prev
                chg_pct = (chg / prev) * 100.0 if prev else 0.0
                trade_date = str(sub.index[-1])[:10]
                indices_out.append({
                    "sym": yf_sym,
                    "name": name,
                    "ltp": round(ltp, 2),
                    "chg": round(chg, 2),
                    "chgPct": round(chg_pct, 2),
                    "pos": chg_pct >= 0,
                })
        except Exception:
            continue

    stk_df = yf.download(
        ALL_NSE_TICKERS,
        period="5d",
        interval="1d",
        group_by="ticker",
        auto_adjust=False,
        threads=True,
        progress=False,
    )

    stocks_out = []
    top_lvl = set(stk_df.columns.get_level_values(0)) if isinstance(stk_df.columns, pd.MultiIndex) else set()

    for sym_ns in ALL_NSE_TICKERS:
        if sym_ns not in top_lvl:
            continue
        try:
            sub = stk_df[sym_ns].dropna(subset=["Close"])
            if len(sub) < 1:
                continue
            ltp = float(sub["Close"].iloc[-1])
            prev = float(sub["Close"].iloc[-2]) if len(sub) >= 2 else float(sub["Open"].iloc[-1])
            if prev <= 0:
                continue
            chg_pct = ((ltp - prev) / prev) * 100.0
            vol = float(sub["Volume"].iloc[-1]) if "Volume" in sub.columns else 0.0
            clean_sym = sym_ns.replace(".NS", "")
            stocks_out.append({
                "sym": clean_sym,
                "sector": STOCK_TO_SECTOR.get(clean_sym, "NSE"),
                "open": round(float(sub["Open"].iloc[-1]), 2),
                "high": round(float(sub["High"].iloc[-1]), 2),
                "low": round(float(sub["Low"].iloc[-1]), 2),
                "ltp": round(ltp, 2),
                "prev": round(prev, 2),
                "chgPct": round(chg_pct, 2),
                "pos": chg_pct >= 0,
                "volRaw": vol,
                "vol": fmt_vol(vol),
            })
        except Exception:
            continue

    if not stocks_out and not indices_out:
        raise HTTPException(status_code=503, detail="Live market feed unavailable right now.")

    adv = sum(1 for s in stocks_out if s["chgPct"] > 0.05)
    dec = sum(1 for s in stocks_out if s["chgPct"] < -0.05)
    unch = len(stocks_out) - adv - dec
    ad_ratio = round(adv / max(dec, 1), 2)

    sectors_out = []
    for sec_name, syms in SECTORS.items():
        sec_stocks = [s for s in stocks_out if s["sym"] in syms]
        if not sec_stocks:
            continue
        avg_chg = round(sum(s["chgPct"] for s in sec_stocks) / len(sec_stocks), 2)
        s_adv = sum(1 for s in sec_stocks if s["chgPct"] > 0.05)
        s_dec = sum(1 for s in sec_stocks if s["chgPct"] < -0.05)
        tone = "bull" if avg_chg > 0.15 else ("bear" if avg_chg < -0.15 else "neutral")
        sectors_out.append({
            "name": sec_name,
            "avgChg": avg_chg,
            "adv": s_adv,
            "dec": s_dec,
            "tone": tone,
        })
    sectors_out.sort(key=lambda x: x["avgChg"], reverse=True)

    gainers = sorted(stocks_out, key=lambda x: x["chgPct"], reverse=True)[:10]
    losers = sorted(stocks_out, key=lambda x: x["chgPct"])[:10]
    active = sorted(stocks_out, key=lambda x: x["volRaw"] * x["ltp"], reverse=True)[:10]

    payload = {
        "date": trade_date,
        "source": "Yahoo Finance Real NSE",
        "indices": indices_out,
        "breadth": {"advancers": adv, "decliners": dec, "unchanged": unch, "adRatio": ad_ratio},
        "sectors": sectors_out,
        "gainers": gainers,
        "losers": losers,
        "active": active,
        "allStocks": sorted(stocks_out, key=lambda x: x["sym"]),
    }
    MARKET_CACHE["ts"] = now
    MARKET_CACHE["data"] = payload
    return payload


def read_webpage(url: str) -> dict:
    if not url.startswith(("http://", "https://")):
        url = "https://" + url
    resp = requests.get(url, headers=WEB_HEADERS, timeout=12)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "html.parser")
    for tag in soup(["script", "style", "noscript", "svg", "header", "footer", "nav"]):
        tag.decompose()
    title = soup.title.string.strip() if soup.title and soup.title.string else url
    text = re.sub(r"\s+", " ", soup.get_text(" ", strip=True))
    return {"url": url, "title": title, "content": text[:4500]}


def search_web(query: str) -> list[dict]:
    results = []
    try:
        q_enc = urllib.parse.quote_plus(query)
        ddg_url = f"https://html.duckduckgo.com/html/?q={q_enc}"
        resp = requests.get(ddg_url, headers=WEB_HEADERS, timeout=10)
        soup = BeautifulSoup(resp.text, "html.parser")
        for res in soup.select(".result")[:5]:
            a = res.select_one(".result__a")
            snip = res.select_one(".result__snippet")
            if a:
                results.append({
                    "title": a.get_text(strip=True),
                    "url": a.get("href", ""),
                    "snippet": snip.get_text(strip=True) if snip else "",
                })
    except Exception:
        pass

    if not results:
        try:
            q_enc = urllib.parse.quote_plus(query)
            rss_url = f"https://news.google.com/rss/search?q={q_enc}&hl=en-IN&gl=IN&ceid=IN:en"
            resp = requests.get(rss_url, headers=WEB_HEADERS, timeout=10)
            root = ET.fromstring(resp.content)
            for item in root.findall(".//item")[:5]:
                results.append({
                    "title": item.findtext("title", ""),
                    "url": item.findtext("link", ""),
                    "snippet": item.findtext("pubDate", ""),
                })
        except Exception:
            pass
    return results


@app.get("/")
def serve_app():
    idx = os.path.join(BASE_DIR, "index.html")
    if os.path.exists(idx):
        return FileResponse(idx)
    return JSONResponse({"status": "ok", "message": "index.html missing"})


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/api/market")
def api_market(refresh: bool = False):
    return fetch_real_market(force=refresh)


@app.get("/api/chart/{symbol}")
def api_chart(symbol: str, tf: str = Query("1M")):
    yf_sym, disp = normalize_yf_symbol(symbol)
    tf = tf.upper()
    tf_map = {
        "1D": ("1d", "5m"),
        "1W": ("5d", "15m"),
        "1M": ("1mo", "1d"),
        "3M": ("3mo", "1d"),
        "1Y": ("1y", "1d"),
    }
    period, interval = tf_map.get(tf, ("1mo", "1d"))
    ticker = yf.Ticker(yf_sym)
    df = ticker.history(period=period, interval=interval, auto_adjust=False)

    if tf == "1D" and (df is None or df.empty):
        df = ticker.history(period="5d", interval="5m", auto_adjust=False)
        if df is not None and not df.empty:
            last_day = df.index[-1].date()
            df = df[df.index.date == last_day]

    if df is None or df.empty:
        raise HTTPException(status_code=404, detail=f"Chart data not found for {disp}")

    df = df.dropna(subset=["Open", "High", "Low", "Close"]).copy()
    is_intraday = tf in ("1D", "1W")

    candles = []
    volumes = []
    seen = set()

    for idx, row in df.iterrows():
        t_val = (int(idx.timestamp()) + 19800) if is_intraday else str(idx)[:10]
        if t_val in seen:
            continue
        seen.add(t_val)

        o = round(float(row["Open"]), 2)
        h = round(float(row["High"]), 2)
        l = round(float(row["Low"]), 2)
        c = round(float(row["Close"]), 2)
        v = float(row["Volume"]) if "Volume" in df.columns and pd.notna(row["Volume"]) else 0.0

        candles.append({"time": t_val, "open": o, "high": h, "low": l, "close": c})
        volumes.append({
            "time": t_val,
            "value": v,
            "color": "rgba(16, 185, 129, 0.45)" if c >= o else "rgba(248, 113, 113, 0.45)",
        })

    if not candles:
        raise HTTPException(status_code=404, detail=f"No candles available for {disp}")

    ltp = candles[-1]["close"]
    prev_close = candles[0]["open"]
    try:
        daily = ticker.history(period="5d", interval="1d", auto_adjust=False).dropna(subset=["Close"])
        if len(daily) >= 2:
            prev_close = round(float(daily["Close"].iloc[-2]), 2)
            ltp = round(float(daily["Close"].iloc[-1]), 2)
    except Exception:
        pass

    chg = round(ltp - prev_close, 2)
    chg_pct = round((chg / prev_close) * 100.0, 2) if prev_close else 0.0

    return {
        "symbol": yf_sym,
        "displaySymbol": disp,
        "tf": tf,
        "ltp": ltp,
        "prevClose": prev_close,
        "chg": chg,
        "chgPct": chg_pct,
        "pos": chg >= 0,
        "candles": candles,
        "volumes": volumes,
    }


@app.get("/api/web/read")
def api_web_read(url: str):
    try:
        return read_webpage(url)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/api/web/search")
def api_web_search(q: str):
    return {"query": q, "results": search_web(q)}


class AIRequest(BaseModel):
    message: str
    history: list[dict] = []
    memory: list[str] = []
    apiKey: str = ""


def detect_site_action(msg: str) -> tuple[dict | None, str]:
    low = msg.lower()
    if "whatsapp" in low:
        clean = re.sub(r".*whatsapp\s*(par|pe|on|to|mein)?", "", msg, flags=re.I).strip()
        q = urllib.parse.quote(clean or "Hello")
        return {"label": "Open WhatsApp", "url": f"https://wa.me/?text={q}"}, ""
    if "map" in low or "direction" in low or "rasta" in low:
        q = re.sub(r".*(maps?|direction|rasta)\s*(par|pe|to|of|dikhao|kholo)?", "", msg, flags=re.I).strip()
        return {"label": "Open Google Maps", "url": f"https://maps.google.com/?q={urllib.parse.quote(q or 'India')}"}, ""
    if "call " in low:
        nums = re.findall(r"\+?\d[\d\s-]{7,14}", msg)
        if nums:
            tel = re.sub(r"[\s-]", "", nums[0])
            return {"label": f"Call {tel}", "url": f"tel:{tel}"}, ""

    for key, (label, url, domain) in SITE_URLS.items():
        if key in low:
            # Check if user wants to search inside that site or just open it
            if any(w in low for w in ["dhundh", "search", "find", "check", "batao", "kya"]):
                if key == "google":
                    q = re.sub(r"(google|par|pe|mein|se|dhundho|dhundh|search|karo|batao)", " ", low).strip()
                    q_url = f"https://www.google.com/search?q={urllib.parse.quote(q or msg)}"
                    return {"label": "Open on Google", "url": q_url}, q or msg
                return {"label": f"Open {label}", "url": url}, f"site:{domain} {msg}" if domain else msg
            return {"label": f"Open {label}", "url": url}, ""
    return None, ""


def build_local_fallback_and_actions(msg: str, market_ctx, web_ctx, search_ctx: list, site_action):
    low = msg.lower().strip()
    action = site_action
    chart_sym = None
    note = None

    if any(w in low for w in ["chart", "candle", "graph"]) and not (action and "tradingview" in action["label"].lower()):
        if "bank" in low and "nifty" in low:
            chart_sym = "^NSEBANK"
        elif "nifty" in low:
            chart_sym = "^NSEI"
        else:
            for s in STOCK_TO_SECTOR.keys():
                if s.lower() in low:
                    chart_sym = s
                    break
            if not chart_sym:
                words = re.findall(r"\b[A-Z]{2,12}\b", msg)
                if words:
                    chart_sym = words[0]

    reply_parts = []
    note_parts = []

    if web_ctx:
        note = {"title": f"Web Summary: {web_ctx['title'][:40]}", "content": web_ctx["content"][:900]}
        reply_parts.append(
            f"Boss, maine yeh website padh li hai ({web_ctx['title']}): "
            f"{web_ctx['content'][:280]}... Summary Notepad par likh diya hai."
        )

    if market_ctx:
        asked_sector = "sector" in low
        asked_gainer = "gainer" in low or "ganer" in low
        asked_loser = "loser" in low

        if asked_sector or asked_gainer or asked_loser:
            if asked_gainer:
                g5 = market_ctx["gainers"][:5]
                g_txt = "\n".join([f"{i+1}. {g['sym']}: ₹{g['ltp']} (+{g['chgPct']}%)" for i, g in enumerate(g5)])
                reply_parts.append("Top 5 Gainers:\n" + g_txt)
                note_parts.append("TOP 5 GAINERS:\n" + g_txt)
            if asked_loser:
                l5 = market_ctx["losers"][:5]
                l_txt = "\n".join([f"{i+1}. {l['sym']}: ₹{l['ltp']} ({l['chgPct']}%)" for i, l in enumerate(l5)])
                reply_parts.append("Top 5 Losers:\n" + l_txt)
                note_parts.append("TOP 5 LOSERS:\n" + l_txt)
            if asked_sector:
                s_txt = "\n".join([
                    f"- {s['name']}: {'+' if s['avgChg'] >= 0 else ''}{s['avgChg']}% ({s['adv']} Up / {s['dec']} Dn)"
                    for s in market_ctx["sectors"]
                ])
                reply_parts.append("Sectors:\n" + s_txt)
                note_parts.append("SECTORS:\n" + s_txt)

            note = {"title": f"Market Report ({market_ctx['date']})", "content": "\n\n".join(note_parts)}
            reply_parts.insert(0, f"Ji Boss! Yeh raha {market_ctx['date']} ka real NSE data (Notepad par bhi save kar diya hai):")
        else:
            matched = next((s for s in market_ctx["allStocks"] if s["sym"].lower() in low), None)
            if matched:
                chart_sym = chart_sym or matched["sym"]
                sign = "+" if matched["chgPct"] >= 0 else ""
                note = {
                    "title": f"{matched['sym']} Report ({market_ctx['date']})",
                    "content": (
                        f"LTP: ₹{matched['ltp']} ({sign}{matched['chgPct']}%)\n"
                        f"Open: ₹{matched['open']} | High: ₹{matched['high']} | Low: ₹{matched['low']}\n"
                        f"Vol: {matched['vol']}"
                    ),
                }
                reply_parts.append(
                    f"Boss, {matched['sym']} ₹{matched['ltp']} par hai ({sign}{matched['chgPct']}%). "
                    f"High ₹{matched['high']} aur Low ₹{matched['low']} raha."
                )
            elif "briefing" in low or "morning" in low or "market" in low or "nifty" in low:
                nifty = next((i for i in market_ctx["indices"] if i["name"] == "NIFTY 50"), None)
                top_s = market_ctx["sectors"][0]
                g1 = market_ctx["gainers"][0]
                if nifty:
                    sign = "+" if nifty["chgPct"] >= 0 else ""
                    reply_parts.append(
                        f"Boss, NIFTY 50 ₹{nifty['ltp']} ({sign}{nifty['chgPct']}%) par hai. "
                        f"Top sector {top_s['name']} ({top_s['avgChg']}%) aur Top Gainer {g1['sym']} (+{g1['chgPct']}%) hai."
                    )

    if search_ctx and not reply_parts:
        lines = [f"• {r['title']}\n  {r['snippet']}" for r in search_ctx[:4]]
        note = {"title": f"Search: {msg[:35]}", "content": "\n\n".join(lines)}
        reply_parts.append(
            f"Boss, maine search kar liya! Top results:\n" +
            "\n".join([f"{i+1}. {r['title']}" for i, r in enumerate(search_ctx[:3])]) +
            "\n(Full details Boss Notepad par save kar di hain!)"
        )

    reply = "\n\n".join(reply_parts)
    if action and not reply:
        reply = f"Ji Boss! {action['label']} open karne ke liye button taiyaar hai, tap kijiye."
    if chart_sym and not reply:
        reply = f"Ji Boss! {chart_sym} ka live Candlestick Chart khol raha hoon."

    return reply, action, chart_sym, note


@app.post("/api/ai")
def api_ai(req: AIRequest):
    msg = (req.message or "").strip()
    if not msg:
        raise HTTPException(status_code=400, detail="Empty message")

    low = msg.lower().strip(" ?!.,")
    if low in ("jk", "hey jk", "hi jk", "hello jk", "ok jk", "suno jk"):
        return {
            "reply": "Haan Boss, haazir hoon! Boliye kya karna hai?",
            "wake": True,
            "action": None,
            "chartSymbol": None,
            "note": None,
            "remember": None,
        }

    # Memory save ("Yaad rakhna...")
    remember_fact = None
    if low.startswith(("yaad rakhna", "yaad rakh", "remember")):
        fact = re.sub(r"^(yaad rakhna|yaad rakh|remember)\s*(ki|that|:)?", "", msg, flags=re.I).strip()
        if fact:
            remember_fact = fact
            return {
                "reply": f"Ji Boss, maine hamesha ke liye yaad rakh liya: {fact}",
                "wake": False,
                "action": None,
                "chartSymbol": None,
                "note": None,
                "remember": remember_fact,
            }

    site_action, site_search_q = detect_site_action(msg)
    market_ctx = None
    web_ctx = None
    search_ctx = []

    urls = re.findall(r"https?://\S+|www\.\S+", msg)
    if urls:
        try:
            web_ctx = read_webpage(urls[0])
        except Exception:
            pass

    market_words = [
        "market", "nifty", "banknifty", "sector", "gainer", "ganer",
        "loser", "stock", "share", "chart", "candle", "price", "briefing", "morning"
    ]
    if any(w in low for w in market_words) or any(s.lower() in low for s in STOCK_TO_SECTOR.keys()):
        try:
            market_ctx = fetch_real_market()
        except Exception:
            pass

    if site_search_q:
        search_ctx = search_web(site_search_q)
    elif not urls and not market_ctx:
        search_words = ["search", "dhundh", "news", "kya", "who", "what", "latest", "today", "aaj", "batao", "rate", "price"]
        if any(w in low for w in search_words) or len(msg.split()) >= 3:
            search_ctx = search_web(msg)

    fallback_reply, action, chart_sym, note = build_local_fallback_and_actions(
        msg, market_ctx, web_ctx, search_ctx, site_action
    )

    gemini_key = (req.apiKey or "").strip() or os.environ.get("GEMINI_API_KEY", "").strip()
    if not gemini_key:
        if not fallback_reply:
            fallback_reply = (
                "Boss, basic tools chal rahe hain! Har sawal ka full human AI jawab "
                "paane ke liye Settings mein apna free Gemini API Key daal dein."
            )
        return {
            "reply": fallback_reply,
            "wake": False,
            "action": action,
            "chartSymbol": chart_sym,
            "note": note,
            "remember": remember_fact,
        }

    ctx_parts = []
    if req.memory:
        ctx_parts.append("BOSS PERSONAL MEMORY:\n" + "\n".join(f"- {m}" for m in req.memory[-15:]))
    if market_ctx:
        ctx_parts.append(
            f"REAL NSE MARKET DATA ({market_ctx['date']}):\n"
            f"Indices: {market_ctx['indices']}\n"
            f"Sectors: {market_ctx['sectors']}\n"
            f"Top 5 Gainers: {market_ctx['gainers'][:5]}\n"
            f"Top 5 Losers: {market_ctx['losers'][:5]}"
        )
    if web_ctx:
        ctx_parts.append(f"WEBPAGE ({web_ctx['url']} - {web_ctx['title']}):\n{web_ctx['content']}")
    if search_ctx:
        ctx_parts.append(f"LIVE WEB/GOOGLE SEARCH RESULTS:\n{search_ctx}")

    system_prompt = """You are JK, Boss's loyal futuristic Ultron/Jarvis-style AI assistant.
ALWAYS call the user 'Boss'. Speak like a sharp, warm human in Hinglish/Hindi matching Boss's language.
If Boss asks for multiple things (like Top 5 Gainers + Top 5 Losers + Sectors), give ALL requested items clearly!
NEVER fake stock numbers; ONLY use exact numbers from REAL CONTEXT.
If Boss asks for code/UI, wrap it in ```html or ``` blocks."""

    user_prompt = msg
    if ctx_parts:
        joined = "\n\n".join(ctx_parts)
        user_prompt = f"REAL LIVE CONTEXT:\n{joined}\n\nBOSS COMMAND:\n{msg}"

    contents = []
    for h in req.history[-6:]:
        role = "model" if h.get("role") == "ai" else "user"
        txt = re.sub(r"<[^>]*>", "", h.get("text", ""))[:500]
        if txt:
            contents.append({"role": role, "parts": [{"text": txt}]})
    contents.append({"role": "user", "parts": [{"text": user_prompt}]})

    try:
        g_url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={gemini_key}"
        g_resp = requests.post(
            g_url,
            json={
                "system_instruction": {"parts": [{"text": system_prompt}]},
                "contents": contents,
                "generationConfig": {"temperature": 0.6, "maxOutputTokens": 900},
            },
            timeout=20,
        )
        g_json = g_resp.json()
        ai_text = g_json["candidates"][0]["content"]["parts"][0]["text"]

        if not note and any(w in low for w in ["note", "likh", "notepad", "list", "banao", "gainer", "loser", "sector"]):
            note = {"title": f"JK Report: {msg[:35]}", "content": ai_text[:1000]}

        return {
            "reply": ai_text,
            "wake": False,
            "action": action,
            "chartSymbol": chart_sym,
            "note": note,
            "remember": remember_fact,
        }
    except Exception:
        return {
            "reply": fallback_reply or "Boss, Gemini server abhi busy hai. Thodi der baad try karein.",
            "wake": False,
            "action": action,
            "chartSymbol": chart_sym,
            "note": note,
            "remember": remember_fact,
        }
