import asyncio
import base64
import csv
import hashlib
import hmac
import io
import json
import os
import random
import secrets
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse

import httpx
from fastapi import BackgroundTasks, FastAPI, File, Header, HTTPException, UploadFile
from fastapi.responses import HTMLResponse, JSONResponse, Response

try:
    import yfinance as yf
except Exception:
    yf = None

try:
    from pypdf import PdfReader
except Exception:
    PdfReader = None

APP_VERSION = "Beta v2.4.0"
MYT = timezone(timedelta(hours=8))
BASE_DIR = Path(__file__).parent
VOLUME_MOUNTED = Path("/app/data").exists()
DATA_DIR = Path("/app/data") if VOLUME_MOUNTED else (BASE_DIR / "data")
DATA_DIR.mkdir(parents=True, exist_ok=True)

STATE_FILE = DATA_DIR / "model_state.json"
STOCKS_FILE = DATA_DIR / "stocks_cache.json"
TG_CONFIG_FILE = DATA_DIR / "telegram_config.json"

DOMAIN_MAP = {
    "MAYBANK": "maybank.com",
    "PBBANK": "pbebank.com",
    "CIMB": "cimb.com",
    "TENAGA": "tnb.com.my",
    "PETGAS": "petronas.com",
    "PETDAG": "petronas.com",
    "PCHEM": "petronas.com",
    "TM": "tm.com.my",
    "INARI": "inari-amertron.com",
    "MYEG": "myeg.com.my",
    "YTLPOWR": "ytlpowerinternational.com",
    "YTL": "ytl.com",
    "GAMUDA": "gamuda.com.my",
    "IHH": "ihhhealthcare.com",
    "SUNWAY": "sunway.com.my",
    "KLK": "klk.com.my",
    "PPB": "ppbgroup.com",
    "MISC": "miscgroup.com",
    "MAXIS": "maxis.com.my",
    "AXIATA": "axiata.com",
    "CDB": "celcomdigi.com",
    "HLBANK": "hlb.com.my",
    "RHBBANK": "rhbgroup.com",
    "AMBANK": "ambank.com.my",
    "BIMB": "bankislam.com",
    "MRDIY": "mrdiy.com",
    "NESTLE": "nestle.com.my",
    "SIME": "simedarby.com",
    "SDG": "sdguthrie.com",
    "IOICORP": "ioigroup.com",
    "QL": "ql.com.my",
    "PMETAL": "pressmetal.com",
    "DIALOG": "dialogasia.com",
    "GENTING": "genting.com",
    "GENM": "gentingmalaysia.com",
    "TOPGLOV": "topglove.com",
    "HARTA": "hartalega.com.my",
    "KOSSAN": "kossan.com.my",
    "FRONTKN": "frontken.com",
    "GREATEC": "greatech-group.com",
    "VITROX": "vitrox.com",
    "PENTA": "pentamaster.com.my",
    "MPI": "mpind.my",
    "UNISEM": "unisemgroup.com",
    "BURSA": "bursamalaysia.com",
    "ECOWLD": "ecoworld.my",
    "SPSETIA": "spsetia.com",
    "MAHSING": "mahsing.com.my",
    "CAPITALA": "airasia.com",
    "WPRTS": "westportsmalaysia.com",
    "PADINI": "padini.com",
    "AEON": "aeonretail.com.my",
    "KPJ": "kpjhealth.com.my",
    "IJM": "ijm.com",
}

DEFAULT_AUTOFETCH_URLS = [
    "https://scoreyourstock.com/scores.csv",
    "https://raw.githubusercontent.com/scoreyourstock/data/main/scores.csv",
]

NEWS_DIGEST_LINES = [
    "1. [CAUTIOUS] Year-end window dressing cushions KLCI near 1,516.",
    "2. [NEUTRAL] FBM KLCI expands 30 -> 50 constituents effective Dec 21.",
    "3. [BULLISH] CPO futures climb >3%, supporting KLK & PPB.",
    "4. [BULLISH] Data-centre demand lifts TENAGA, TM & YTLPOWR.",
]

DEFAULT_STOCKS = [
    {"code": "1155", "ticker": "MAYBANK.KL", "name": "Malayan Banking Bhd", "category": "Banking", "shariah": False, "price": 10.14, "changePct": 0.4, "fairLow": 9.85, "fairHigh": 10.75, "status": "PULLBACK", "conv": 74, "pe": "12.4x", "pb": "1.28x", "yield": "6.0%", "rsi": 51, "logo": "MB", "domain": "maybank.com", "bg": "#FACC15", "fg": "#0F172A", "spark": [9.95, 10.0, 10.05, 10.02, 10.08, 10.14], "note": "Malaysia's largest lender delivering a dependable 6.0% yield with solid CET1 capital buffers.", "source": "sample"},
    {"code": "1295", "ticker": "PBBANK.KL", "name": "Public Bank Bhd", "category": "Banking", "shariah": False, "price": 4.30, "changePct": -0.7, "fairLow": 4.28, "fairHigh": 4.78, "status": "BUY ZONE", "conv": 82, "pe": "12.1x", "pb": "1.46x", "yield": "4.7%", "rsi": 43, "logo": "PB", "domain": "pbebank.com", "bg": "#BE123C", "fg": "#FFFFFF", "spark": [4.46, 4.42, 4.38, 4.35, 4.33, 4.30], "note": "Conservative banking franchise trading right at its lower Fair Value band with low impaired loans.", "source": "sample"},
    {"code": "1023", "ticker": "CIMB.KL", "name": "CIMB Group Holdings", "category": "Banking", "shariah": False, "price": 8.22, "changePct": 1.5, "fairLow": 7.35, "fairHigh": 7.98, "status": "OVERVALUED", "conv": 54, "pe": "11.6x", "pb": "1.25x", "yield": "5.1%", "rsi": 69, "logo": "CB", "domain": "cimb.com", "bg": "#DC2626", "fg": "#FFFFFF", "spark": [7.65, 7.78, 7.89, 8.01, 8.10, 8.22], "note": "Strong ASEAN ROE momentum, though short-term price sits above its Fair Value ceiling.", "source": "sample"},
    {"code": "5347", "ticker": "TENAGA.KL", "name": "Tenaga Nasional Bhd", "category": "Utilities", "shariah": True, "price": 13.86, "changePct": 0.6, "fairLow": 13.60, "fairHigh": 15.10, "status": "BUY ZONE", "conv": 81, "pe": "19.8x", "pb": "1.31x", "yield": "3.6%", "rsi": 48, "logo": "TN", "domain": "tnb.com.my", "bg": "#1D4ED8", "fg": "#FFFFFF", "spark": [13.52, 13.60, 13.68, 13.75, 13.78, 13.86], "note": "Data-centre grid upgrades and regulated returns provide defensive earnings visibility.", "source": "sample"},
    {"code": "5681", "ticker": "PETGAS.KL", "name": "PETRONAS Gas Bhd", "category": "Utilities", "shariah": True, "price": 17.84, "changePct": 0.2, "fairLow": 16.60, "fairHigh": 17.55, "status": "OVERVALUED", "conv": 58, "pe": "18.8x", "pb": "2.52x", "yield": "4.1%", "rsi": 59, "logo": "PG", "domain": "petronas.com", "bg": "#0F766E", "fg": "#FFFFFF", "spark": [17.42, 17.50, 17.61, 17.70, 17.80, 17.84], "note": "Predictable regulated gas processing utility, currently modestly above Fair Value.", "source": "sample"},
    {"code": "4863", "ticker": "TM.KL", "name": "Telekom Malaysia Bhd", "category": "Telco", "shariah": True, "price": 6.38, "changePct": -0.9, "fairLow": 6.35, "fairHigh": 7.25, "status": "BUY ZONE", "conv": 88, "pe": "14.5x", "pb": "2.54x", "yield": "4.1%", "rsi": 44, "logo": "TM", "domain": "tm.com.my", "bg": "#2563EB", "fg": "#FFFFFF", "spark": [6.68, 6.62, 6.54, 6.48, 6.44, 6.38], "note": "Top AI conviction: expanding data-centre fibre demand with strong free cash flow near support.", "source": "sample"},
    {"code": "0166", "ticker": "INARI.KL", "name": "Inari Amertron Bhd", "category": "Tech", "shariah": True, "price": 2.86, "changePct": -1.4, "fairLow": 2.84, "fairHigh": 3.35, "status": "BUY ZONE", "conv": 84, "pe": "28.4x", "pb": "3.98x", "yield": "2.8%", "rsi": 42, "logo": "IN", "domain": "inari-amertron.com", "bg": "#4338CA", "fg": "#FFFFFF", "spark": [3.04, 2.98, 2.95, 2.91, 2.89, 2.86], "note": "Stabilizing RF semiconductor demand and cool RSI offer attractive risk-reward.", "source": "sample"},
    {"code": "0138", "ticker": "MYEG.KL", "name": "My E.G. Services Bhd", "category": "Tech", "shariah": True, "price": 0.94, "changePct": 1.1, "fairLow": 0.90, "fairHigh": 1.18, "status": "BUY ZONE", "conv": 79, "pe": "11.2x", "pb": "2.65x", "yield": "2.3%", "rsi": 47, "logo": "MY", "domain": "myeg.com.my", "bg": "#0EA5E9", "fg": "#FFFFFF", "spark": [0.89, 0.90, 0.91, 0.92, 0.93, 0.94], "note": "Growing Zetrix blockchain and cross-border e-government transaction volumes.", "source": "sample"},
    {"code": "6742", "ticker": "YTLPOWR.KL", "name": "YTL Power International", "category": "Utilities", "shariah": False, "price": 3.72, "changePct": 1.9, "fairLow": 3.45, "fairHigh": 4.30, "status": "PULLBACK", "conv": 76, "pe": "10.8x", "pb": "1.48x", "yield": "1.9%", "rsi": 54, "logo": "YP", "domain": "ytlpowerinternational.com", "bg": "#1E293B", "fg": "#FACC15", "spark": [3.52, 3.56, 3.60, 3.65, 3.68, 3.72], "note": "AI data-centre campus rollout in Johor underpins medium-term earnings expansion.", "source": "sample"},
    {"code": "5398", "ticker": "GAMUDA.KL", "name": "Gamuda Bhd", "category": "Construction", "shariah": True, "price": 4.72, "changePct": 1.1, "fairLow": 4.45, "fairHigh": 5.15, "status": "PULLBACK", "conv": 77, "pe": "22.0x", "pb": "2.15x", "yield": "2.1%", "rsi": 55, "logo": "GM", "domain": "gamuda.com.my", "bg": "#0369A1", "fg": "#FFFFFF", "spark": [4.50, 4.54, 4.59, 4.63, 4.68, 4.72], "note": "Record orderbook spanning regional rail and hyperscale data-centre builds.", "source": "sample"},
    {"code": "5225", "ticker": "IHH.KL", "name": "IHH Healthcare Bhd", "category": "Healthcare", "shariah": True, "price": 7.12, "changePct": 0.3, "fairLow": 6.80, "fairHigh": 7.60, "status": "PULLBACK", "conv": 72, "pe": "30.8x", "pb": "2.09x", "yield": "1.6%", "rsi": 54, "logo": "IH", "domain": "ihhhealthcare.com", "bg": "#0D9488", "fg": "#FFFFFF", "spark": [6.92, 6.96, 7.01, 7.05, 7.10, 7.12], "note": "Resilient regional hospital occupancy supports steady earnings across macro cycles.", "source": "sample"},
    {"code": "5069", "ticker": "SUNWAY.KL", "name": "Sunway Bhd", "category": "Construction", "shariah": True, "price": 4.58, "changePct": 1.8, "fairLow": 3.95, "fairHigh": 4.35, "status": "OVERVALUED", "conv": 51, "pe": "29.4x", "pb": "1.78x", "yield": "1.3%", "rsi": 71, "logo": "SW", "domain": "sunway.com.my", "bg": "#EA580C", "fg": "#FFFFFF", "spark": [4.18, 4.26, 4.35, 4.44, 4.50, 4.58], "note": "Strong healthcare & Johor property catalysts, but RSI signals short-term overextension.", "source": "sample"},
    {"code": "2445", "ticker": "KLK.KL", "name": "Kuala Lumpur Kepong", "category": "Plantation", "shariah": True, "price": 21.40, "changePct": 0.8, "fairLow": 20.50, "fairHigh": 23.20, "status": "PULLBACK", "conv": 71, "pe": "22.5x", "pb": "1.62x", "yield": "3.2%", "rsi": 52, "logo": "KL", "domain": "klk.com.my", "bg": "#15803D", "fg": "#FFFFFF", "spark": [20.90, 21.00, 21.12, 21.20, 21.30, 21.40], "note": "Integrated upstream estates benefit from firmer CPO futures pricing heading into Q1.", "source": "sample"},
    {"code": "4065", "ticker": "PPB.KL", "name": "PPB Group Bhd", "category": "Plantation", "shariah": True, "price": 13.90, "changePct": -0.3, "fairLow": 13.70, "fairHigh": 15.80, "status": "BUY ZONE", "conv": 78, "pe": "14.1x", "pb": "0.72x", "yield": "3.0%", "rsi": 41, "logo": "PP", "domain": "ppbgroup.com", "bg": "#047857", "fg": "#FFFFFF", "spark": [14.30, 14.22, 14.14, 14.05, 13.98, 13.90], "note": "Trading below book value (0.72x P/B) with Wilmar stake and consumer grains stability.", "source": "sample"},
    {"code": "3816", "ticker": "MISC.KL", "name": "MISC Bhd", "category": "Energy", "shariah": True, "price": 7.45, "changePct": 0.3, "fairLow": 7.20, "fairHigh": 8.10, "status": "PULLBACK", "conv": 73, "pe": "14.2x", "pb": "0.86x", "yield": "4.8%", "rsi": 50, "logo": "MI", "domain": "miscgroup.com", "bg": "#1E40AF", "fg": "#FFFFFF", "spark": [7.32, 7.36, 7.38, 7.40, 7.42, 7.45], "note": "Long-term LNG carrier charters underpin attractive 4.8% dividend yield.", "source": "sample"},
    {"code": "6012", "ticker": "MAXIS.KL", "name": "Maxis Bhd", "category": "Telco", "styleGroup": "Dividend", "shariah": True, "price": 3.58, "changePct": -0.6, "fairLow": 3.48, "fairHigh": 4.05, "status": "BUY ZONE", "conv": 75, "pe": "19.6x", "pb": "4.78x", "yield": "4.5%", "rsi": 45, "logo": "MX", "domain": "maxis.com.my", "bg": "#16A34A", "fg": "#FFFFFF", "spark": [3.68, 3.66, 3.64, 3.62, 3.60, 3.58], "note": "Steady postpaid subscriber base and resilient enterprise fibre cash flows.", "source": "sample"},
    {"code": "0820EA", "ticker": "FBMM.KL", "name": "iShares FTSE BM KLCI ETF", "category": "ETF", "styleGroup": "ETF", "shariah": True, "price": 1.58, "changePct": 0.2, "fairLow": 1.52, "fairHigh": 1.72, "status": "PULLBACK", "conv": 72, "pe": "—", "pb": "—", "yield": "3.4%", "rsi": 50, "logo": "FM", "domain": "blackrock.com", "bg": "#0F172A", "fg": "#FFFFFF", "spark": [1.54, 1.55, 1.56, 1.57, 1.57, 1.58], "note": "Broad Bursa benchmark basket exposure for core ETF allocation.", "source": "sample"},
    {"code": "5106", "ticker": "AXREIT.KL", "name": "Axis Real Estate REIT", "category": "REIT", "styleGroup": "ETF", "shariah": True, "price": 1.82, "changePct": 0.5, "fairLow": 1.76, "fairHigh": 1.98, "status": "PULLBACK", "conv": 75, "pe": "16.2x", "pb": "1.15x", "yield": "5.2%", "rsi": 49, "logo": "AX", "domain": "axisreit.com.my", "bg": "#047857", "fg": "#FFFFFF", "spark": [1.78, 1.79, 1.80, 1.80, 1.81, 1.82], "note": "Shariah industrial REIT offering income stability; mapped to ETF style group.", "source": "sample"},
    {"code": "5123", "ticker": "SUNREIT.KL", "name": "Sunway REIT", "category": "REIT", "styleGroup": "ETF", "shariah": False, "price": 1.74, "changePct": -0.3, "fairLow": 1.68, "fairHigh": 1.90, "status": "PULLBACK", "conv": 71, "pe": "15.4x", "pb": "1.02x", "yield": "5.5%", "rsi": 47, "logo": "SR", "domain": "sunwayreit.com", "bg": "#B91C1C", "fg": "#FFFFFF", "spark": [1.78, 1.77, 1.76, 1.76, 1.75, 1.74], "note": "Conventional retail & hospitality REIT basket exposure.", "source": "sample"},
]

DEFAULT_MODEL = {
    "winRate": 68.4,
    "evaluated": 57,
    "avgRet": 6.1,
    "lastCycle": "Today, 08:30 AM MYT",
    "weights": [
        {"key": "quality", "label": "Business Quality (ROIC/ROE)", "weight": 30, "delta": 0.0},
        {"key": "cashflow", "label": "Cash Flow & Resilience", "weight": 22, "delta": 0.0},
        {"key": "valuation", "label": "Fair Value Gap", "weight": 22, "delta": 0.0},
        {"key": "trend", "label": "EMA / Momentum", "weight": 14, "delta": 0.0},
        {"key": "timing", "label": "RSI 14 Timing", "weight": 12, "delta": 0.0},
    ],
    "catAccuracy": [
        {"cat": "Telco", "rate": 76},
        {"cat": "Banking", "rate": 72},
        {"cat": "Tech", "rate": 67},
        {"cat": "Utilities", "rate": 74},
        {"cat": "Plantation", "rate": 65},
    ],
}

DEFAULT_TG_CONFIG = {
    "bot_token": "",
    "chat_id": "",
    "pin_hash": "",
    "enabled": True,
    "lang": "en",
    "slots": {"pre": True, "mid": False, "post": True, "news": True},
    "times": {"pre": "08:30", "mid": "12:45", "post": "17:30", "news": "08:30"},
    "last_sent": {},
}

MANIFEST = {
    "name": f"Bursa Pulse {APP_VERSION}",
    "short_name": "BursaPulse",
    "version": APP_VERSION,
    "start_url": "/",
    "display": "standalone",
    "background_color": "#F8F7F6",
    "theme_color": "#D90416",
    "icons": [{"src": "/logo.png", "sizes": "192x192", "type": "image/png"}],
}

LOGO_PNG_BYTES = base64.b64decode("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")

HTML_PAGE = "<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n  <meta charset=\"UTF-8\" />\n  <meta name=\"viewport\" content=\"width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no\" />\n  <title>Bursa Pulse Beta v2.4.0 — Bursa Malaysia Stock Screener &amp; AI Intel</title>\n  <meta name=\"theme-color\" content=\"#F8F7F6\" id=\"metaThemeColor\" />\n  <link rel=\"manifest\" href=\"/manifest.json\" />\n\n  <!-- Inline SVG Data-URI Favicon & Apple Touch Icon: Bunga Raya Outline + Rising Pulse Dot -->\n  <link rel=\"icon\" type=\"image/png\" href=\"/logo.png\" />\n  <link rel=\"apple-touch-icon\" href=\"/logo.png\" />\n\n  <!-- Tailwind CSS CDN -->\n  <script src=\"https://cdn.tailwindcss.com\"></script>\n\n  <!-- Google Fonts: Plus Jakarta Sans, Inter & JetBrains Mono -->\n  <link rel=\"preconnect\" href=\"https://fonts.googleapis.com\" />\n  <link rel=\"preconnect\" href=\"https://fonts.gstatic.com\" crossorigin />\n  <link href=\"https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@500;600;700&family=Plus+Jakarta+Sans:wght@600;700;800&display=swap\" rel=\"stylesheet\" />\n\n  <style>\n    :root {\n      --bg: #F8F7F6;\n      --surface: #FFFFFF;\n      --surface-2: #F2EFEC;\n      --surface-3: #E5E0DB;\n      --border: rgba(34, 34, 34, 0.08);\n      --text: #222222;\n      --subtext: #686562;\n      --nav-pill: #D90416;\n      --nav-pill-text: #FFFFFF;\n      --brand: #D90416;\n      --brand-soft: #FFF1F2;\n      --accent: #D90416;\n      --accent-soft: #FFF1F2;\n      --accent-ink: #B50312;\n      --buy: #10B981;\n      --buy-soft: #ECFDF5;\n      --buy-ink: #047857;\n      --wait: #D97706;\n      --wait-soft: #FFFBEB;\n      --wait-ink: #B45309;\n      --over: #E11D48;\n      --over-soft: #FFE4E6;\n      --over-ink: #BE123C;\n      --intel: #C80614;\n      --intel-soft: #FFF0F1;\n      --intel-ink: #A80410;\n      --dock-bg: rgba(255, 255, 255, 0.9);\n      --shadow-card: 0 1px 2px rgba(34, 34, 34, 0.04), 0 8px 24px -12px rgba(34, 34, 34, 0.08);\n      --shadow-dock: 0 16px 40px -12px rgba(34, 34, 34, 0.18), 0 2px 10px rgba(34, 34, 34, 0.06);\n      --spring: cubic-bezier(0.34, 1.56, 0.64, 1);\n      --ease-out: cubic-bezier(0.22, 1, 0.36, 1);\n    }\n\n    html.dark {\n      --bg: #0D0B0C;\n      --surface: #161214;\n      --surface-2: #201A1D;\n      --surface-3: #2E2429;\n      --border: rgba(255, 255, 255, 0.09);\n      --text: #F8F7F6;\n      --subtext: #A8A0A4;\n      --nav-pill: #D90416;\n      --nav-pill-text: #FFFFFF;\n      --brand: #FF3B4E;\n      --brand-soft: rgba(217, 4, 22, 0.18);\n      --accent: #FF3B4E;\n      --accent-soft: rgba(217, 4, 22, 0.16);\n      --accent-ink: #FF7A87;\n      --buy: #10B981;\n      --buy-soft: rgba(16, 185, 129, 0.15);\n      --buy-ink: #34D399;\n      --wait: #F59E0B;\n      --wait-soft: rgba(245, 158, 11, 0.16);\n      --wait-ink: #FBBF24;\n      --over: #FB7185;\n      --over-soft: rgba(244, 63, 94, 0.16);\n      --over-ink: #FDA4AF;\n      --intel: #FF4D5E;\n      --intel-soft: rgba(217, 4, 22, 0.18);\n      --intel-ink: #FF8C97;\n      --dock-bg: rgba(22, 18, 20, 0.9);\n      --shadow-card: 0 1px 2px rgba(0, 0, 0, 0.45), 0 12px 28px -14px rgba(0, 0, 0, 0.72);\n      --shadow-dock: 0 18px 44px -10px rgba(0, 0, 0, 0.82);\n    }\n\n    * { box-sizing: border-box; -webkit-tap-highlight-color: transparent; }\n\n    html, body {\n      margin: 0;\n      padding: 0;\n      min-height: 100vh;\n      font-family: 'Inter', -apple-system, BlinkMacSystemFont, sans-serif;\n      background-color: var(--bg);\n      color: var(--text);\n      transition: background-color 0.25s ease, color 0.25s ease;\n    }\n\n    .font-display { font-family: 'Plus Jakarta Sans', 'Inter', sans-serif; }\n    .font-mono-num { font-family: 'JetBrains Mono', ui-monospace, SFMono-Regular, monospace; font-variant-numeric: tabular-nums; }\n    .no-scrollbar::-webkit-scrollbar { display: none; }\n    .no-scrollbar { -ms-overflow-style: none; scrollbar-width: none; }\n\n    @media (min-width: 520px) {\n      body {\n        background-image:\n          radial-gradient(circle at 18% 0%, rgba(217, 4, 22, 0.07) 0%, transparent 42%),\n          radial-gradient(circle at 82% 100%, rgba(200, 6, 20, 0.05) 0%, transparent 40%);\n      }\n      #appFrame {\n        box-shadow: 0 0 0 1px var(--border), 0 32px 80px -24px rgba(34, 34, 34, 0.2);\n      }\n    }\n\n    .bp-card {\n      background-color: var(--surface);\n      border: 1px solid var(--border);\n      box-shadow: var(--shadow-card);\n      transition: transform 0.16s var(--spring), background-color 0.22s ease, border-color 0.22s ease;\n    }\n    .bp-card-tap:active { transform: scale(0.985); }\n\n    .bp-glass {\n      background-color: var(--dock-bg);\n      border: 1px solid var(--border);\n      box-shadow: var(--shadow-dock);\n      backdrop-filter: blur(22px) saturate(180%);\n      -webkit-backdrop-filter: blur(22px) saturate(180%);\n    }\n\n    .nav-slider {\n      position: absolute;\n      top: 5px;\n      bottom: 5px;\n      left: 5px;\n      width: calc(20% - 2px);\n      border-radius: 9999px;\n      background-color: var(--nav-pill);\n      box-shadow: 0 6px 16px -3px rgba(217, 4, 22, 0.36);\n      transition: transform 0.38s var(--spring), background-color 0.25s ease;\n      z-index: 0;\n      pointer-events: none;\n    }\n\n    .nav-btn {\n      position: relative;\n      z-index: 1;\n      transition: color 0.22s ease, transform 0.16s var(--spring);\n      user-select: none;\n    }\n    .nav-btn:active { transform: scale(0.9); }\n    .nav-btn.is-active { color: var(--nav-pill-text); }\n    .nav-btn:not(.is-active) { color: var(--subtext); }\n\n    .shariah-chip {\n      transition: transform 0.2s var(--spring), background-color 0.24s ease, color 0.24s ease, border-color 0.24s ease;\n    }\n    .shariah-chip:active { transform: scale(0.88); }\n    .shariah-chip.is-active {\n      background-color: var(--brand-soft);\n      color: var(--brand);\n      border-color: rgba(217, 4, 22, 0.36);\n      box-shadow: 0 10px 24px -8px rgba(217, 4, 22, 0.32);\n    }\n\n    @keyframes tabSlideRight { from { opacity: 0; transform: translateX(20px); } to { opacity: 1; transform: translateX(0); } }\n    @keyframes tabSlideLeft { from { opacity: 0; transform: translateX(-20px); } to { opacity: 1; transform: translateX(0); } }\n    .tab-slide-right { animation: tabSlideRight 0.32s var(--ease-out) both; }\n    .tab-slide-left { animation: tabSlideLeft 0.32s var(--ease-out) both; }\n\n    @keyframes pulseDot { 0%, 100% { opacity: 1; transform: scale(1); } 50% { opacity: 0.45; transform: scale(0.8); } }\n    .pulse-dot { animation: pulseDot 2s ease-in-out infinite; }\n\n    @keyframes spinOnce { to { transform: rotate(360deg); } }\n    .spin-once { animation: spinOnce 0.75s ease-in-out; }\n    @keyframes spinLoop { to { transform: rotate(360deg); } }\n    .btn-spinner {\n      display: inline-block;\n      width: 12px;\n      height: 12px;\n      border: 2px solid rgba(255,255,255,0.35);\n      border-top-color: #FFFFFF;\n      border-radius: 9999px;\n      animation: spinLoop 0.7s linear infinite;\n      vertical-align: middle;\n      margin-right: 6px;\n    }\n    @keyframes syncShimmer {\n      0% { transform: translateX(-100%); }\n      100% { transform: translateX(250%); }\n    }\n    .sync-bar-track {\n      position: relative;\n      height: 4px;\n      width: 100%;\n      border-radius: 9999px;\n      overflow: hidden;\n      background-color: var(--surface-3);\n    }\n    .sync-bar-fill {\n      height: 100%;\n      border-radius: 9999px;\n      background: linear-gradient(90deg, #D90416 0%, #F59E0B 100%);\n      transition: width 0.4s ease;\n    }\n    .sync-bar-shimmer {\n      position: absolute;\n      inset: 0;\n      width: 40%;\n      background: linear-gradient(90deg, transparent, rgba(255,255,255,0.65), transparent);\n      animation: syncShimmer 1.2s ease-in-out infinite;\n    }\n\n    @keyframes logoPulseRing {\n      0% { transform: scale(0.92); opacity: 0.75; }\n      70% { transform: scale(1.38); opacity: 0; }\n      100% { transform: scale(1.38); opacity: 0; }\n    }\n    @keyframes logoFloatShine {\n      0%, 100% { transform: scale(1) rotate(0deg); }\n      50% { transform: scale(1.07) rotate(-4deg); }\n    }\n    @keyframes logoSpinLux {\n      0% { transform: rotate(0deg) scale(1); }\n      50% { transform: rotate(180deg) scale(1.12); }\n      100% { transform: rotate(360deg) scale(1); }\n    }\n    .logo-ring::after {\n      content: \"\";\n      position: absolute;\n      inset: -3px;\n      border-radius: 14px;\n      border: 2px solid rgba(255, 255, 255, 0.7);\n      opacity: 0;\n      pointer-events: none;\n    }\n    .logo-ring.is-syncing::after {\n      animation: logoPulseRing 1.35s cubic-bezier(0.22, 1, 0.36, 1) infinite;\n    }\n    .logo-ring.is-syncing img {\n      animation: logoSpinLux 1.15s cubic-bezier(0.34, 1.56, 0.64, 1) infinite;\n    }\n    .logo-ring.is-pop img {\n      animation: logoFloatShine 0.55s cubic-bezier(0.34, 1.56, 0.64, 1);\n    }\n\n    @keyframes cardIn { from { opacity: 0; transform: translateY(8px); } to { opacity: 1; transform: translateY(0); } }\n    .card-in { animation: cardIn 0.26s var(--ease-out) backwards; }\n\n    .sheet-backdrop {\n      background-color: rgba(9, 12, 16, 0.52);\n      backdrop-filter: blur(4px);\n      -webkit-backdrop-filter: blur(4px);\n      transition: opacity 0.22s ease;\n    }\n    .sheet-panel {\n      background-color: var(--surface);\n      border: 1px solid var(--border);\n      transition: transform 0.32s var(--ease-out), opacity 0.22s ease;\n    }\n  </style>\n</head>\n<body class=\"antialiased\">\n\n  <!-- MOBILE-FIRST APP FRAME -->\n  <div id=\"appFrame\" class=\"w-full max-w-[480px] mx-auto min-h-screen px-3.5 pt-3 pb-28 relative\" style=\"background-color: var(--bg);\">\n\n    <!-- 1. TOP FLOATING CAPSULE HEADER WITH MINIMALIST 5-PETAL BUNGA RAYA LOGO -->\n    <header class=\"rounded-2xl px-3 py-2 flex items-center justify-between gap-2 sticky top-3 z-50 mb-3.5 text-white\"\n            style=\"background: linear-gradient(135deg, #D90416 0%, #9F0310 100%); border: 1px solid rgba(255,255,255,0.16); box-shadow: 0 14px 30px -10px rgba(217, 4, 22, 0.45);\">\n      <div class=\"flex items-center gap-2 min-w-0\">\n        <div id=\"headerLogoWrap\" class=\"logo-ring relative w-9 h-9 rounded-xl flex items-center justify-center shrink-0 bg-white shadow-sm\">\n          <img src=\"/logo.png\" alt=\"Bursa Pulse Logo\" class=\"w-8 h-8 object-contain\" />\n        </div>\n\n        <div class=\"flex items-center gap-1.5 min-w-0\">\n          <h1 class=\"font-display text-[15px] font-extrabold tracking-tight truncate text-white\">Bursa Pulse</h1>\n          <span class=\"px-1.5 py-0.5 rounded-full text-[9px] font-mono-num font-bold shrink-0\"\n                style=\"background-color: rgba(255,255,255,0.18); color: #FFFFFF; border: 1px solid rgba(255,255,255,0.28);\">\n            Beta v2.4.0\n          </span>\n        </div>\n      </div>\n\n      <div class=\"flex items-center gap-1.5 shrink-0\">\n        <!-- Quick Live Sync (.KL) -->\n        <button id=\"headerSyncBtn\" type=\"button\" aria-label=\"Sync Live Bursa Prices\" title=\"Sync Live Bursa Prices\"\n                class=\"w-8 h-8 rounded-xl flex items-center justify-center transition-transform active:scale-90 text-white\"\n                style=\"background-color: rgba(255,255,255,0.16); border: 1px solid rgba(255,255,255,0.22);\">\n          <svg id=\"headerSyncSvg\" class=\"w-4 h-4\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\">\n            <path d=\"M21 12a9 9 0 0 0-9-9 9.75 9.75 0 0 0-6.74 2.74L3 8\"/><path d=\"M3 3v5h5\"/>\n            <path d=\"M3 12a9 9 0 0 0 9 9 9.75 9.75 0 0 0 6.74-2.74L21 16\"/><path d=\"M16 16h5v5\"/>\n          </svg>\n        </button>\n\n\n\n        <!-- Light/Dark Theme Toggle -->\n        <button id=\"themeToggleBtn\" type=\"button\" aria-label=\"Toggle Light/Dark theme\"\n                class=\"w-8 h-8 rounded-xl flex items-center justify-center transition-transform active:scale-90 text-white\"\n                style=\"background-color: rgba(255,255,255,0.16); border: 1px solid rgba(255,255,255,0.22);\">\n          <svg id=\"iconSun\" class=\"w-4 h-4 hidden\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\">\n            <circle cx=\"12\" cy=\"12\" r=\"4\"/>\n            <path d=\"M12 2v2M12 20v2m-7.07-15.07 1.41 1.41m11.32 11.32 1.41 1.41M2 12h2m16 0h2m-15.07 7.07 1.41-1.41m11.32-11.32 1.41-1.41\"/>\n          </svg>\n          <svg id=\"iconMoon\" class=\"w-4 h-4\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\">\n            <path d=\"M12 3a6 6 0 0 0 9 9 9 9 0 1 1-9-9Z\"/>\n          </svg>\n        </button>\n      </div>\n    </header>\n\n    <!-- LIVE SYNC STATUS BAR (Always visible when syncing or synced) -->\n    <div id=\"liveSyncBar\" class=\"hidden rounded-2xl px-3 py-2 mb-3 bp-card space-y-1.5\"\n         style=\"border: 1px solid rgba(217, 4, 22, 0.22);\">\n      <div class=\"flex items-center justify-between gap-2 text-[10px] font-bold\">\n        <div class=\"flex items-center gap-1.5 min-w-0\">\n          <span id=\"liveSyncDot\" class=\"w-2 h-2 rounded-full pulse-dot shrink-0\" style=\"background-color: var(--buy);\"></span>\n          <span id=\"liveSyncText\" class=\"truncate\" style=\"color: var(--text);\">Ready</span>\n        </div>\n        <span id=\"liveSyncMeta\" class=\"font-mono-num shrink-0\" style=\"color: var(--subtext);\">0/0</span>\n      </div>\n      <div class=\"sync-bar-track\">\n        <div id=\"liveSyncFill\" class=\"sync-bar-fill\" style=\"width: 0%;\"></div>\n        <div id=\"liveSyncShimmer\" class=\"sync-bar-shimmer hidden\"></div>\n      </div>\n    </div>\n\n    <!-- ================= TAB 1: SCREENER ================= -->\n    <main id=\"tab-screener\" class=\"space-y-3.5\">\n\n      <!-- Pre-Market AI Briefing Hero Card -->\n      <section class=\"bp-card rounded-[24px] p-4 space-y-3.5\">\n        <div class=\"flex items-center justify-between gap-2 flex-wrap\">\n          <div class=\"inline-flex items-center gap-1.5 px-2.5 py-1 rounded-full text-[11px] font-semibold\"\n               style=\"background-color: var(--surface-2); color: var(--text);\">\n            <span id=\"sessionDot\" class=\"w-2 h-2 rounded-full pulse-dot\" style=\"background-color: var(--buy);\"></span>\n            <span id=\"sessionLabel\">Checking MYT...</span>\n          </div>\n          <div class=\"flex items-center gap-1.5\">\n            <div id=\"syncProgressBadge\" class=\"hidden px-2 py-1 rounded-full text-[9px] font-mono-num font-bold\"\n                 style=\"background-color: var(--intel-soft); color: var(--intel-ink);\">\n              Syncing...\n            </div>\n            <div id=\"klciBadge\" class=\"px-2.5 py-1 rounded-full text-[10px] font-mono-num font-semibold\"\n                 style=\"background-color: var(--wait-soft); color: var(--wait-ink);\">\n              FBM KLCI • Live Ready\n            </div>\n          </div>\n        </div>\n\n        <!-- 3 Clickable Market Radar Status Segments -->\n        <div class=\"grid grid-cols-3 gap-2\">\n          <button type=\"button\" data-status-filter=\"BUY ZONE\" class=\"status-seg rounded-2xl p-2.5 text-left transition-all active:scale-95\"\n                  style=\"background-color: var(--surface-2); border: 1px solid transparent;\">\n            <div class=\"flex items-center justify-between gap-1\">\n              <span class=\"text-[10px] font-semibold\" style=\"color: var(--subtext);\">Buy Zone</span>\n              <span id=\"cntBuy\" class=\"font-mono-num text-sm font-bold\" style=\"color: var(--buy-ink);\">0</span>\n            </div>\n            <div class=\"w-full h-1.5 rounded-full overflow-hidden mt-2\" style=\"background-color: var(--surface-3);\">\n              <div id=\"barBuy\" class=\"h-full rounded-full transition-all duration-500\" style=\"width: 0%; background-color: var(--buy);\"></div>\n            </div>\n          </button>\n\n          <button type=\"button\" data-status-filter=\"PULLBACK\" class=\"status-seg rounded-2xl p-2.5 text-left transition-all active:scale-95\"\n                  style=\"background-color: var(--surface-2); border: 1px solid transparent;\">\n            <div class=\"flex items-center justify-between gap-1\">\n              <span class=\"text-[10px] font-semibold\" style=\"color: var(--subtext);\">Pullback</span>\n              <span id=\"cntWait\" class=\"font-mono-num text-sm font-bold\" style=\"color: var(--wait-ink);\">0</span>\n            </div>\n            <div class=\"w-full h-1.5 rounded-full overflow-hidden mt-2\" style=\"background-color: var(--surface-3);\">\n              <div id=\"barWait\" class=\"h-full rounded-full transition-all duration-500\" style=\"width: 0%; background-color: var(--wait);\"></div>\n            </div>\n          </button>\n\n          <button type=\"button\" data-status-filter=\"OVERVALUED\" class=\"status-seg rounded-2xl p-2.5 text-left transition-all active:scale-95\"\n                  style=\"background-color: var(--surface-2); border: 1px solid transparent;\">\n            <div class=\"flex items-center justify-between gap-1\">\n              <span class=\"text-[10px] font-semibold\" style=\"color: var(--subtext);\">Overvalued</span>\n              <span id=\"cntOver\" class=\"font-mono-num text-sm font-bold\" style=\"color: var(--over-ink);\">0</span>\n            </div>\n            <div class=\"w-full h-1.5 rounded-full overflow-hidden mt-2\" style=\"background-color: var(--surface-3);\">\n              <div id=\"barOver\" class=\"h-full rounded-full transition-all duration-500\" style=\"width: 0%; background-color: var(--over);\"></div>\n            </div>\n          </button>\n        </div>\n\n        <!-- Top AI Radar Highlight Row -->\n        <button id=\"topRadarBtn\" type=\"button\"\n                class=\"w-full rounded-2xl p-2.5 flex items-center justify-between gap-2.5 text-left transition-transform active:scale-[0.985]\"\n                style=\"background-color: var(--intel-soft); border: 1px solid rgba(217, 4, 22, 0.18);\">\n          <div class=\"flex items-center gap-2.5 min-w-0\">\n            <div id=\"topRadarLogo\" class=\"w-9 h-9 rounded-xl flex items-center justify-center font-bold text-xs shrink-0 shadow-sm\">TM</div>\n            <div class=\"min-w-0\">\n              <div class=\"flex items-center gap-1.5\">\n                <span class=\"text-[10px] font-bold uppercase tracking-wider\" style=\"color: var(--intel-ink);\">Top AI Radar</span>\n                <span id=\"topRadarBadge\" class=\"px-1.5 py-0.5 rounded text-[9px] font-bold leading-none\" style=\"background-color: var(--buy-soft); color: var(--buy-ink);\">S</span>\n              </div>\n              <p id=\"topRadarTitle\" class=\"font-mono-num text-xs font-bold truncate mt-0.5\">TM.KL • RM6.38</p>\n            </div>\n          </div>\n          <div class=\"text-right shrink-0\">\n            <span id=\"topRadarConv\" class=\"inline-block px-2 py-0.5 rounded-full font-mono-num text-[10px] font-bold\"\n                  style=\"background-color: var(--surface); color: var(--intel-ink);\">88%</span>\n            <p id=\"topRadarUpside\" class=\"font-mono-num text-[10px] font-bold mt-0.5\" style=\"color: var(--buy-ink);\">+6.6%</p>\n          </div>\n        </button>\n\n        <!-- Compact Telegram Alert Strip -->\n        <div class=\"rounded-2xl px-3 py-2 flex items-center justify-between gap-2\"\n             style=\"background-color: var(--surface-2); border: 1px solid var(--border);\">\n          <div class=\"flex items-center gap-2 min-w-0\">\n            <svg class=\"w-4 h-4 shrink-0\" style=\"color: var(--brand);\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\">\n              <path d=\"m22 2-7 20-4-9-9-4Z\"/><path d=\"M22 2 11 13\"/>\n            </svg>\n            <span class=\"text-[11px] font-medium truncate\" style=\"color: var(--subtext);\">Alert: <strong id=\"heroNextAlertLbl\" style=\"color: var(--text);\">8:30 AM MYT</strong></span>\n          </div>\n          <button id=\"stripTgBtn\" type=\"button\"\n                  class=\"px-2.5 py-1 rounded-full text-[10px] font-bold shrink-0 transition-transform active:scale-95\"\n                  style=\"background-color: var(--surface); color: var(--accent-ink); border: 1px solid var(--border);\">\n            Preview Alert\n          </button>\n        </div>\n      </section>\n\n      <!-- Search + List/2x2 View Switcher + Category Chips -->\n      <div class=\"space-y-2.5\">\n        <div class=\"flex items-center gap-2\">\n          <div class=\"relative flex-1\">\n            <svg class=\"w-4 h-4 absolute left-3 top-1/2 -translate-y-1/2 pointer-events-none\" style=\"color: var(--subtext);\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\">\n              <circle cx=\"11\" cy=\"11\" r=\"8\"/><path d=\"m21 21-4.3-4.3\"/>\n            </svg>\n            <input id=\"searchInput\" type=\"text\" placeholder=\"Search ticker, code or company...\"\n                   class=\"w-full rounded-xl py-2 pl-9 pr-8 text-xs font-medium focus:outline-none focus:ring-2\"\n                   style=\"background-color: var(--surface); color: var(--text); border: 1px solid var(--border); --tw-ring-color: var(--accent);\" />\n            <button id=\"clearSearchBtn\" type=\"button\" aria-label=\"Clear search\"\n                    class=\"hidden absolute right-2 top-1/2 -translate-y-1/2 w-5 h-5 rounded-full items-center justify-center text-[10px]\"\n                    style=\"background-color: var(--surface-2); color: var(--subtext);\">✕</button>\n          </div>\n\n          <div class=\"inline-flex p-0.5 rounded-xl shrink-0\" style=\"background-color: var(--surface); border: 1px solid var(--border);\">\n            <button type=\"button\" data-view=\"list\" class=\"view-btn px-2.5 h-7 rounded-[10px] text-[10px] font-bold transition-colors\">List</button>\n            <button type=\"button\" data-view=\"grid\" class=\"view-btn px-2.5 h-7 rounded-[10px] text-[10px] font-bold transition-colors\">2×2</button>\n          </div>\n        </div>\n\n        <div id=\"categoryChips\" class=\"flex items-center gap-1.5 overflow-x-auto no-scrollbar pb-0.5\"></div>\n        <div id=\"groupChips\" class=\"flex items-center gap-1.5 overflow-x-auto no-scrollbar pb-0.5\"></div>\n      </div>\n\n      <div class=\"flex items-center justify-between px-0.5\">\n        <div class=\"flex items-center gap-2\">\n          <h2 class=\"text-xs font-bold uppercase tracking-wider\" style=\"color: var(--subtext);\">Market Watch</h2>\n          <span id=\"listCountLbl\" class=\"font-mono-num text-[11px] font-semibold\" style=\"color: var(--subtext);\">16</span>\n        </div>\n        <button id=\"clearStatusBtn\" type=\"button\" class=\"hidden text-[11px] font-semibold\" style=\"color: var(--accent);\">Clear filter</button>\n      </div>\n\n      <div id=\"stockContainer\"></div>\n\n      <div id=\"screenerEmpty\" class=\"hidden bp-card rounded-[22px] p-8 text-center\">\n        <p class=\"text-sm font-bold\">No matching counters</p>\n        <p class=\"text-xs mt-1\" style=\"color: var(--subtext);\">Try resetting your search, category, or Shariah filter.</p>\n      </div>\n    </main>\n\n    <!-- ================= TAB 2: NEWS ================= -->\n    <section id=\"tab-news\" class=\"hidden space-y-3.5\">\n      <div class=\"flex items-center justify-between gap-2 px-0.5\">\n        <div>\n          <h2 class=\"font-display text-base font-bold tracking-tight\">Market News</h2>\n          <p class=\"text-[11px]\" style=\"color: var(--subtext);\">Bursa Malaysia headlines &amp; macro flow</p>\n        </div>\n        <span class=\"inline-flex items-center gap-1.5 px-2.5 py-1 rounded-full text-[10px] font-mono-num font-bold shrink-0\"\n              style=\"background-color: var(--surface); border: 1px solid var(--border); color: var(--text);\">\n          <span class=\"w-1.5 h-1.5 rounded-full pulse-dot\" style=\"background-color: var(--buy);\"></span>\n          MYT\n        </span>\n      </div>\n\n      <div class=\"bp-card rounded-[22px] p-3.5 flex items-center justify-between gap-3\">\n        <div class=\"flex items-center gap-3 min-w-0\">\n          <div class=\"w-10 h-10 rounded-xl flex items-center justify-center shrink-0 text-white\"\n               style=\"background: linear-gradient(135deg, #D90416 0%, #9F0310 100%);\">\n            <svg class=\"w-4 h-4\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2.2\" stroke-linecap=\"round\" stroke-linejoin=\"round\">\n              <path d=\"M6 8a6 6 0 0 1 12 0c0 7 3 9 3 9H3s3-2 3-9\"/>\n              <path d=\"M10.3 21a1.94 1.94 0 0 0 3.4 0\"/>\n            </svg>\n          </div>\n          <div class=\"min-w-0\">\n            <p class=\"text-xs font-bold leading-tight\">Daily Market News Alert</p>\n            <p class=\"text-[10px] mt-0.5 truncate\" style=\"color: var(--subtext);\">Telegram digest • 8:30 AM MYT daily</p>\n          </div>\n        </div>\n        <div class=\"flex items-center gap-2 shrink-0\">\n          <button id=\"newsTgPreviewBtn\" type=\"button\"\n                  class=\"px-2.5 py-1.5 rounded-lg text-[10px] font-bold transition-transform active:scale-95\"\n                  style=\"background-color: var(--accent-soft); color: var(--accent-ink);\">Preview</button>\n          <label class=\"relative inline-flex items-center cursor-pointer\" aria-label=\"Toggle Daily Market News Alert\">\n            <input id=\"newsDigestToggleMain\" type=\"checkbox\" checked class=\"sr-only peer\" />\n            <div class=\"w-9 h-5 rounded-full transition-colors peer-checked:bg-[#D90416]\" style=\"background-color: var(--surface-3);\"></div>\n            <div class=\"absolute left-0.5 top-0.5 w-4 h-4 rounded-full bg-white shadow transition-transform peer-checked:translate-x-4\"></div>\n          </label>\n        </div>\n      </div>\n\n      <div id=\"newsCategoryChips\" class=\"flex items-center gap-1.5 overflow-x-auto no-scrollbar pb-0.5\"></div>\n      <div id=\"newsContainer\" class=\"space-y-2.5\"></div>\n    </section>\n\n    <!-- ================= TAB 3: AI INTEL ================= -->\n    <section id=\"tab-intel\" class=\"hidden space-y-3.5\">\n      <div class=\"bp-card rounded-[24px] p-4 space-y-4\">\n        <div class=\"flex items-start justify-between gap-3\">\n          <div>\n            <div class=\"inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] font-bold mb-1.5\"\n                 style=\"background-color: var(--intel-soft); color: var(--intel-ink);\">\n              <svg class=\"w-3 h-3\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2.2\" stroke-linecap=\"round\" stroke-linejoin=\"round\">\n                <path d=\"M12 3l1.8 5.2L19 10l-5.2 1.8L12 17l-1.8-5.2L5 10l5.2-1.8L12 3z\"/>\n              </svg>\n              Model v2.3 • Continuous Adaptive Engine\n            </div>\n            <h2 class=\"font-display text-lg font-bold tracking-tight\">AI Learning Engine</h2>\n            <p id=\"modelTrainedLbl\" class=\"text-[11px] mt-0.5\" style=\"color: var(--subtext);\">Last cycle: Loading...</p>\n          </div>\n          <div class=\"text-right shrink-0\">\n            <p class=\"text-[10px] font-semibold uppercase\" style=\"color: var(--subtext);\">30d Win Rate</p>\n            <p id=\"modelWinRateLbl\" class=\"font-mono-num text-2xl font-bold leading-none mt-1\" style=\"color: var(--buy-ink);\">68.4%</p>\n          </div>\n        </div>\n\n        <div class=\"grid grid-cols-5 gap-1.5 pt-3 text-center\" style=\"border-top: 1px solid var(--border);\">\n          <div>\n            <p class=\"text-[9px]\" style=\"color: var(--subtext);\">Samples</p>\n            <p id=\"modelEvalLbl\" class=\"font-mono-num text-xs font-bold mt-0.5\">57</p>\n          </div>\n          <div>\n            <p class=\"text-[9px]\" style=\"color: var(--subtext);\">Avg Ret</p>\n            <p id=\"modelAvgRetLbl\" class=\"font-mono-num text-xs font-bold mt-0.5\" style=\"color: var(--buy-ink);\">+6.1%</p>\n          </div>\n          <div>\n            <p class=\"text-[9px]\" style=\"color: var(--subtext);\">Alpha KLCI</p>\n            <p id=\"modelAlphaLbl\" class=\"font-mono-num text-xs font-bold mt-0.5\" style=\"color: var(--buy-ink);\">—</p>\n          </div>\n          <div>\n            <p class=\"text-[9px]\" style=\"color: var(--subtext);\">Max DD</p>\n            <p id=\"modelMaxDdLbl\" class=\"font-mono-num text-xs font-bold mt-0.5\" style=\"color: var(--over-ink);\">0.0%</p>\n          </div>\n          <div>\n            <p class=\"text-[9px]\" style=\"color: var(--subtext);\">Open</p>\n            <p id=\"modelOpenLbl\" class=\"font-mono-num text-xs font-bold mt-0.5\" style=\"color: var(--accent);\">3</p>\n          </div>\n        </div>\n\n        <!-- Market Regime Filter (Separate from Win Rate) -->\n        <div id=\"regimeBox\" class=\"rounded-2xl p-3 flex items-center justify-between gap-2 text-[11px]\"\n             style=\"background-color: var(--surface-2); border: 1px solid var(--border);\">\n          <div>\n            <p class=\"text-[9px] font-bold uppercase tracking-wider\" style=\"color: var(--subtext);\">Market Regime (Filter Only)</p>\n            <p id=\"regimeLbl\" class=\"font-mono-num font-bold mt-0.5\">NEUTRAL / BALANCED</p>\n          </div>\n          <div class=\"text-right font-mono-num text-[10px]\" style=\"color: var(--subtext);\">\n            <span id=\"regimeMetaLbl\">RSI — · News —</span>\n          </div>\n        </div>\n\n        <div class=\"grid grid-cols-3 gap-2\">\n        <button id=\"runLearningBtn\" type=\"button\"\n                class=\"col-span-2 py-2.5 rounded-xl text-xs font-bold text-white inline-flex items-center justify-center gap-2 transition-transform active:scale-[0.98]\"\n                style=\"background: linear-gradient(135deg, #D90416 0%, #990410 100%);\">\n          <svg id=\"learnSpinSvg\" class=\"w-4 h-4\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2.2\" stroke-linecap=\"round\" stroke-linejoin=\"round\">\n            <path d=\"M21 12a9 9 0 0 0-9-9 9.75 9.75 0 0 0-6.74 2.74L3 8\"/><path d=\"M3 3v5h5\"/>\n            <path d=\"M3 12a9 9 0 0 0 9 9 9.75 9.75 0 0 0 6.74-2.74L21 16\"/><path d=\"M16 16h5v5\"/>\n          </svg>\n          <span>Run Learning Cycle</span>\n        </button>\n        <button id=\"rollbackLearningBtn\" type=\"button\"\n                class=\"py-2.5 rounded-xl text-xs font-bold transition-transform active:scale-[0.98]\"\n                style=\"background-color: var(--surface-2); color: var(--text); border: 1px solid var(--border);\">\n          Rollback\n        </button>\n        </div>\n      </div>\n\n      <div class=\"bp-card rounded-[22px] p-4 space-y-3\">\n        <div class=\"flex items-center justify-between\">\n          <h3 class=\"text-xs font-bold uppercase tracking-wider\" style=\"color: var(--subtext);\">Adaptive Factor Weights</h3>\n          <span class=\"font-mono-num text-[10px] font-semibold\" style=\"color: var(--subtext);\">100%</span>\n        </div>\n        <div id=\"factorWeightsContainer\" class=\"space-y-3\"></div>\n      </div>\n\n      <div class=\"bp-card rounded-[22px] p-4 space-y-3\">\n        <h3 class=\"text-xs font-bold uppercase tracking-wider\" style=\"color: var(--subtext);\">Category Accuracy (30d)</h3>\n        <div id=\"catAccuracyContainer\" class=\"space-y-2.5\"></div>\n      </div>\n\n      <div class=\"bp-card rounded-[22px] p-4 space-y-3\">\n        <div class=\"flex items-center justify-between gap-2 flex-wrap\">\n          <h3 class=\"text-xs font-bold uppercase tracking-wider\" style=\"color: var(--subtext);\">Signal Track Record</h3>\n          <div class=\"flex items-center gap-1\">\n            <button type=\"button\" data-sig=\"ALL\" class=\"sig-btn px-2.5 py-1 rounded-lg text-[10px] font-bold\">All</button>\n            <button type=\"button\" data-sig=\"WIN\" class=\"sig-btn px-2.5 py-1 rounded-lg text-[10px] font-bold\">Win</button>\n            <button type=\"button\" data-sig=\"LOSS\" class=\"sig-btn px-2.5 py-1 rounded-lg text-[10px] font-bold\">Loss</button>\n            <button type=\"button\" data-sig=\"OPEN\" class=\"sig-btn px-2.5 py-1 rounded-lg text-[10px] font-bold\">Open</button>\n          </div>\n        </div>\n        <div id=\"signalListContainer\" class=\"space-y-2\"></div>\n      </div>\n\n      <div class=\"bp-card rounded-[22px] p-4 space-y-2.5\">\n        <div class=\"flex items-center justify-between\">\n          <h3 class=\"text-xs font-bold uppercase tracking-wider\" style=\"color: var(--subtext);\">Learning Audit &amp; Closed Trades</h3>\n          <span id=\"auditSourceBadge\" class=\"text-[9px] font-mono-num font-bold\" style=\"color: var(--subtext);\">—</span>\n        </div>\n        <div id=\"auditListContainer\" class=\"space-y-1.5 text-[11px]\"></div>\n      </div>\n    </section>\n\n    <!-- ================= TAB 4: WATCHLIST ================= -->\n    <section id=\"tab-watchlist\" class=\"hidden space-y-3.5\">\n      <div class=\"flex items-center justify-between px-0.5\">\n        <div>\n          <h2 class=\"font-display text-base font-bold tracking-tight\">Watchlist</h2>\n          <p id=\"watchCountLbl\" class=\"text-[11px]\" style=\"color: var(--subtext);\">0 saved stocks</p>\n        </div>\n      </div>\n\n      <!-- Portfolio Builder & Paper Trade (Custom Capital, ALL/Shariah, 100-Lot) -->\n      <div class=\"bp-card rounded-[24px] p-4 space-y-3.5\" style=\"border: 1px solid rgba(217, 4, 22, 0.25);\">\n        <div class=\"flex items-center justify-between gap-2\">\n          <div>\n            <h3 class=\"font-display text-sm font-extrabold tracking-tight\">Portfolio Builder &amp; Paper Trade</h3>\n            <p class=\"text-[10px]\" style=\"color: var(--subtext);\">3 styles • Custom capital • 100-unit Bursa lots</p>\n          </div>\n          <span id=\"pfModeBadge\" class=\"px-2 py-0.5 rounded-full text-[9px] font-mono-num font-bold\" style=\"background-color: var(--brand-soft); color: var(--brand);\">ALL</span>\n        </div>\n\n        <!-- 3 Portfolio Styles -->\n        <div class=\"grid grid-cols-3 gap-1.5\">\n          <button type=\"button\" data-pfstyle=\"conservative\" class=\"pf-style-btn py-1.5 rounded-xl text-[10px] font-bold\">Conservative</button>\n          <button type=\"button\" data-pfstyle=\"balanced\" class=\"pf-style-btn py-1.5 rounded-xl text-[10px] font-bold\">Balanced</button>\n          <button type=\"button\" data-pfstyle=\"aggressive\" class=\"pf-style-btn py-1.5 rounded-xl text-[10px] font-bold\">Aggressive</button>\n        </div>\n\n        <!-- Custom Capital Input + Slider -->\n        <div class=\"rounded-2xl p-3 space-y-2\" style=\"background-color: var(--surface-2);\">\n          <div class=\"flex items-center justify-between gap-2\">\n            <label for=\"pfCapitalInput\" class=\"text-[10px] font-bold uppercase tracking-wider\" style=\"color: var(--subtext);\">Custom Capital (RM)</label>\n            <input id=\"pfCapitalInput\" type=\"number\" min=\"1000\" max=\"500000\" step=\"500\" value=\"10000\"\n                   class=\"w-28 rounded-xl px-2.5 py-1 text-xs font-mono-num font-bold text-right focus:outline-none\"\n                   style=\"background-color: var(--surface); color: var(--text); border: 1px solid var(--border);\" />\n          </div>\n          <input id=\"pfCapitalSlider\" type=\"range\" min=\"2000\" max=\"100000\" step=\"1000\" value=\"10000\" class=\"w-full accent-[#D90416]\" />\n        </div>\n\n        <!-- Donut + Value/Growth/Dividend Mix -->\n        <div class=\"flex items-center gap-3.5\">\n          <div id=\"pfDonutWrap\" class=\"w-24 h-24 shrink-0\"></div>\n          <div class=\"flex-1 space-y-1.5 text-[10px]\">\n            <div class=\"flex justify-between\"><span style=\"color: var(--subtext);\">Est. Yield</span><span id=\"pfYieldLbl\" class=\"font-mono-num font-bold\" style=\"color: var(--buy-ink);\">0.0%</span></div>\n            <div class=\"flex justify-between\"><span style=\"color: var(--subtext);\">Avg P/E</span><span id=\"pfPeLbl\" class=\"font-mono-num font-bold\">0.0x</span></div>\n            <div class=\"flex justify-between\"><span style=\"color: var(--subtext);\">Est. Cash</span><span id=\"pfCashLbl\" class=\"font-mono-num font-bold\" style=\"color: var(--wait-ink);\">RM 0</span></div>\n            <div id=\"pfMixLbl\" class=\"font-mono-num text-[9px] pt-1 border-t\" style=\"border-color: var(--border); color: var(--subtext);\">V 0% · G 0% · D 0%</div>\n          </div>\n        </div>\n\n        <!-- Suggested Picks -->\n        <div id=\"pfPicksList\" class=\"space-y-1.5\"></div>\n\n        <!-- Deploy & Paper Trade Controls -->\n        <div class=\"grid grid-cols-2 gap-2\">\n          <button id=\"pfDeployBtn\" type=\"button\" class=\"py-2.5 rounded-xl text-xs font-bold text-white\" style=\"background: linear-gradient(135deg, #D90416 0%, #9F0310 100%);\">Deploy Paper Trade</button>\n          <button id=\"pfTickBtn\" type=\"button\" class=\"py-2.5 rounded-xl text-xs font-bold\" style=\"background-color: var(--buy-soft); color: var(--buy-ink);\">+1 Day Tick</button>\n        </div>\n\n        <!-- Active Paper Trade Summary -->\n        <div id=\"pfPaperBox\" class=\"rounded-2xl p-3 space-y-2\" style=\"background-color: var(--surface-2);\">\n          <div class=\"flex items-center justify-between text-[10px]\">\n            <span class=\"font-bold uppercase tracking-wider\" style=\"color: var(--subtext);\">Paper Trade <span id=\"pfDayLbl\" class=\"font-mono-num\">Day 0</span></span>\n            <span id=\"pfPnlLbl\" class=\"font-mono-num font-bold\" style=\"color: var(--buy-ink);\">RM 0.00 (0.0%)</span>\n          </div>\n          <div class=\"flex items-center justify-between text-[9px] font-mono-num\" style=\"color: var(--subtext);\">\n            <span id=\"pfCashPaperLbl\">Cash: RM 0</span>\n            <span id=\"pfDriftLbl\">Drift: —</span>\n          </div>\n          <div id=\"pfPaperRows\" class=\"space-y-1.5 text-[11px]\"></div>\n        </div>\n      </div>\n\n      <div id=\"watchContainer\" class=\"space-y-2.5\"></div>\n\n      <div id=\"watchEmpty\" class=\"hidden bp-card rounded-[22px] p-8 text-center\">\n        <p class=\"text-sm font-bold\">Your watchlist is empty</p>\n        <p class=\"text-xs mt-1 mb-4\" style=\"color: var(--subtext);\">Tap the bookmark icon on any stock card to save it here.</p>\n        <button id=\"backToScreenerBtn\" type=\"button\" class=\"px-4 py-2 rounded-xl text-xs font-bold text-white\"\n                style=\"background-color: var(--accent);\">Browse Screener</button>\n      </div>\n    </section>\n\n    <!-- ================= TAB 5: INFO ================= -->\n    <section id=\"tab-info\" class=\"hidden space-y-3.5\">\n      <div class=\"bp-card rounded-[24px] p-5 flex items-center gap-3.5\">\n        <div class=\"w-14 h-14 rounded-2xl flex items-center justify-center shrink-0\" style=\"background-color: var(--brand-soft);\">\n          <img src=\"/logo.png\" alt=\"Bursa Pulse Logo\" class=\"w-12 h-12 object-contain\" />\n        </div>\n        <div>\n          <div class=\"flex items-center gap-2\">\n            <h2 class=\"font-display text-base font-extrabold tracking-tight\">Bursa Pulse</h2>\n            <span class=\"px-2 py-0.5 rounded-full text-[9px] font-mono-num font-bold\"\n                  style=\"background-color: var(--brand-soft); color: var(--brand);\">Beta v2.4.0</span>\n          </div>\n          <p class=\"text-[11px] mt-1 leading-snug\" style=\"color: var(--subtext);\">Bursa Malaysia stock screener, fair-value monitor, market news &amp; continuous-learning AI hub.</p>\n        </div>\n      </div>\n\n      <!-- Telegram Alert Schedule Summary (Live Config from App) -->\n      <div class=\"bp-card rounded-[22px] p-4 space-y-2.5\">\n        <div class=\"flex items-center justify-between gap-2\">\n          <h3 class=\"text-xs font-bold uppercase tracking-wider\" style=\"color: var(--subtext);\">Telegram Alert Schedule (MYT)</h3>\n          <button id=\"infoTgPreviewBtn\" type=\"button\" class=\"text-[11px] font-bold\" style=\"color: var(--brand);\">Setup / Edit</button>\n        </div>\n        <div class=\"flex items-center gap-1.5 flex-wrap text-[10px]\">\n          <span id=\"infoBotPill\" class=\"px-2 py-0.5 rounded-full font-bold\" style=\"background-color: var(--surface-2); color: var(--subtext);\">Bot: Checking...</span>\n          <span id=\"infoSchedPill\" class=\"px-2 py-0.5 rounded-full font-bold\" style=\"background-color: var(--surface-2); color: var(--subtext);\">Scheduler: ...</span>\n          <span id=\"infoVolPill\" class=\"px-2 py-0.5 rounded-full font-bold\" style=\"background-color: var(--surface-2); color: var(--subtext);\">Storage: ...</span>\n        </div>\n        <div class=\"space-y-1.5 text-xs\">\n          <div class=\"flex justify-between items-center rounded-xl px-3 py-2\" style=\"background-color: var(--surface-2);\">\n            <span class=\"font-semibold\">Pre-Market Picks</span>\n            <span id=\"infoSlotPre\" class=\"font-mono-num font-bold\" style=\"color: var(--buy-ink);\">08:30 • ON</span>\n          </div>\n          <div class=\"flex justify-between items-center rounded-xl px-3 py-2\" style=\"background-color: var(--surface-2);\">\n            <span class=\"font-semibold\">Midday Check</span>\n            <span id=\"infoSlotMid\" class=\"font-mono-num font-bold\" style=\"color: var(--subtext);\">12:45 • OFF</span>\n          </div>\n          <div class=\"flex justify-between items-center rounded-xl px-3 py-2\" style=\"background-color: var(--surface-2);\">\n            <span class=\"font-semibold\">Post-Market &amp; AI Retrain</span>\n            <span id=\"infoSlotPost\" class=\"font-mono-num font-bold\" style=\"color: var(--intel-ink);\">17:30 • ON</span>\n          </div>\n          <div class=\"flex justify-between items-center rounded-xl px-3 py-2\" style=\"background-color: var(--surface-2);\">\n            <span class=\"font-semibold\">Daily News Digest</span>\n            <span id=\"infoSlotNews\" class=\"font-mono-num font-bold\" style=\"color: var(--wait-ink);\">08:30 • ON</span>\n          </div>\n        </div>\n      </div>\n\n      <!-- Quick Data Actions (Includes Live Yahoo Sync + Full Bursa CSV Upload) -->\n      <div class=\"bp-card rounded-[22px] overflow-hidden divide-y\" style=\"border-color: var(--border);\">\n        <button id=\"infoSyncBtn\" type=\"button\" class=\"w-full px-4 py-3.5 flex items-center justify-between text-left transition-opacity hover:opacity-85\">\n          <div class=\"flex items-center gap-3\">\n            <div class=\"w-8 h-8 rounded-xl flex items-center justify-center\" style=\"background-color: var(--buy-soft); color: var(--buy-ink);\">\n              <svg class=\"w-4 h-4\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2.2\" stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M21 12a9 9 0 0 0-9-9 9.75 9.75 0 0 0-6.74 2.74L3 8\"/><path d=\"M3 3v5h5\"/><path d=\"M3 12a9 9 0 0 0 9 9 9.75 9.75 0 0 0 6.74-2.74L21 16\"/><path d=\"M16 16h5v5\"/></svg>\n            </div>\n            <div><p class=\"text-xs font-bold\">Sync Live Prices (.KL)</p><p class=\"text-[10px]\" style=\"color: var(--subtext);\">Pull real Bursa prices &amp; RSI via Yahoo Finance</p></div>\n          </div>\n          <svg class=\"w-4 h-4\" style=\"color: var(--subtext);\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\"><path d=\"m9 18 6-6-6-6\"/></svg>\n        </button>\n\n        <button id=\"autoFetchBtn\" type=\"button\" class=\"w-full px-4 py-3.5 flex items-center justify-between text-left transition-opacity hover:opacity-85\" style=\"border-color: var(--border);\">\n          <div class=\"flex items-center gap-3\">\n            <div class=\"w-8 h-8 rounded-xl flex items-center justify-center\" style=\"background-color: var(--intel-soft); color: var(--intel-ink);\">\n              <svg class=\"w-4 h-4\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2.2\" stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4\"/><polyline points=\"7 10 12 15 17 10\"/><line x1=\"12\" y1=\"15\" x2=\"12\" y2=\"3\"/></svg>\n            </div>\n            <div><p class=\"text-xs font-bold\">Auto-Fetch All Bursa Stocks</p><p class=\"text-[10px]\" style=\"color: var(--subtext);\">Pull full Malaysia stock directory via API/CSV URL</p></div>\n          </div>\n          <svg class=\"w-4 h-4\" style=\"color: var(--subtext);\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\"><path d=\"m9 18 6-6-6-6\"/></svg>\n        </button>\n\n        <button id=\"testTgBtn\" type=\"button\" class=\"w-full px-4 py-3.5 flex items-center justify-between text-left transition-opacity hover:opacity-85\" style=\"border-color: var(--border);\">\n          <div class=\"flex items-center gap-3\">\n            <div class=\"w-8 h-8 rounded-xl flex items-center justify-center\" style=\"background-color: var(--brand-soft); color: var(--brand);\">\n              <svg class=\"w-4 h-4\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2.2\" stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"m22 2-7 20-4-9-9-4Z\"/><path d=\"M22 2 11 13\"/></svg>\n            </div>\n            <div><p class=\"text-xs font-bold\">Send Test Telegram Alert</p><p class=\"text-[10px]\" style=\"color: var(--subtext);\">Verify saved Bot Token, Chat ID &amp; PIN</p></div>\n          </div>\n          <svg class=\"w-4 h-4\" style=\"color: var(--subtext);\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\"><path d=\"m9 18 6-6-6-6\"/></svg>\n        </button>\n\n        <label class=\"w-full px-4 py-3.5 flex items-center justify-between text-left cursor-pointer transition-opacity hover:opacity-85\" style=\"border-color: var(--border);\">\n          <div class=\"flex items-center gap-3\">\n            <div class=\"w-8 h-8 rounded-xl flex items-center justify-center\" style=\"background-color: var(--wait-soft); color: var(--wait-ink);\">\n              <svg class=\"w-4 h-4\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z\"/><polyline points=\"14 2 14 8 20 8\"/><line x1=\"12\" y1=\"18\" x2=\"12\" y2=\"12\"/><line x1=\"9\" y1=\"15\" x2=\"15\" y2=\"15\"/></svg>\n            </div>\n            <div><p class=\"text-xs font-bold\">Upload Full Bursa CSV</p><p class=\"text-[10px]\" style=\"color: var(--subtext);\">Load all Malaysia stocks (1,000+ counters)</p></div>\n          </div>\n          <input id=\"uploadCsvInput\" type=\"file\" accept=\".csv,text/csv\" class=\"hidden\" />\n          <svg class=\"w-4 h-4\" style=\"color: var(--subtext);\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\"><path d=\"m9 18 6-6-6-6\"/></svg>\n        </label>\n\n        <button id=\"openAddModalBtn\" type=\"button\" class=\"w-full px-4 py-3.5 flex items-center justify-between text-left transition-opacity hover:opacity-85\" style=\"border-color: var(--border);\">\n          <div class=\"flex items-center gap-3\">\n            <div class=\"w-8 h-8 rounded-xl flex items-center justify-center\" style=\"background-color: var(--accent-soft); color: var(--accent-ink);\">\n              <svg class=\"w-4 h-4\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2.2\" stroke-linecap=\"round\"><path d=\"M12 5v14M5 12h14\"/></svg>\n            </div>\n            <div><p class=\"text-xs font-bold\">Add Custom Stock</p><p class=\"text-[10px]\" style=\"color: var(--subtext);\">Track any additional .KL ticker</p></div>\n          </div>\n          <svg class=\"w-4 h-4\" style=\"color: var(--subtext);\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\"><path d=\"m9 18 6-6-6-6\"/></svg>\n        </button>\n\n        <button id=\"exportJsonBtn\" type=\"button\" class=\"w-full px-4 py-3.5 flex items-center justify-between text-left transition-opacity hover:opacity-85\" style=\"border-color: var(--border);\">\n          <div class=\"flex items-center gap-3\">\n            <div class=\"w-8 h-8 rounded-xl flex items-center justify-center\" style=\"background-color: var(--buy-soft); color: var(--buy-ink);\">\n              <svg class=\"w-4 h-4\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4\"/><polyline points=\"7 10 12 15 17 10\"/><line x1=\"12\" y1=\"15\" x2=\"12\" y2=\"3\"/></svg>\n            </div>\n            <div><p class=\"text-xs font-bold\">Export JSON</p><p class=\"text-[10px]\" style=\"color: var(--subtext);\">Backup saved watchlist locally</p></div>\n          </div>\n          <svg class=\"w-4 h-4\" style=\"color: var(--subtext);\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\"><path d=\"m9 18 6-6-6-6\"/></svg>\n        </button>\n\n        <label class=\"w-full px-4 py-3.5 flex items-center justify-between text-left cursor-pointer transition-opacity hover:opacity-85\" style=\"border-color: var(--border);\">\n          <div class=\"flex items-center gap-3\">\n            <div class=\"w-8 h-8 rounded-xl flex items-center justify-center\" style=\"background-color: var(--intel-soft); color: var(--intel-ink);\">\n              <svg class=\"w-4 h-4\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4\"/><polyline points=\"17 8 12 3 7 8\"/><line x1=\"12\" y1=\"3\" x2=\"12\" y2=\"15\"/></svg>\n            </div>\n            <div><p class=\"text-xs font-bold\">Import JSON</p><p class=\"text-[10px]\" style=\"color: var(--subtext);\">Restore saved watchlist from file</p></div>\n          </div>\n          <input id=\"importJsonInput\" type=\"file\" accept=\"application/json\" class=\"hidden\" />\n          <svg class=\"w-4 h-4\" style=\"color: var(--subtext);\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\"><path d=\"m9 18 6-6-6-6\"/></svg>\n        </label>\n\n        <button id=\"copyShareBtn\" type=\"button\" class=\"w-full px-4 py-3.5 flex items-center justify-between text-left transition-opacity hover:opacity-85\" style=\"border-color: var(--border);\">\n          <div class=\"flex items-center gap-3\">\n            <div class=\"w-8 h-8 rounded-xl flex items-center justify-center\" style=\"background-color: var(--surface-2); color: var(--text);\">\n              <svg class=\"w-4 h-4\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M10 13a5 5 0 0 0 7.54.54l3-3a5 5 0 0 0-7.07-7.07l-1.72 1.71\"/><path d=\"M14 11a5 5 0 0 0-7.54-.54l-3 3a5 5 0 0 0 7.07 7.07l1.71-1.71\"/></svg>\n            </div>\n            <div><p class=\"text-xs font-bold\">Copy Share Link</p><p class=\"text-[10px]\" style=\"color: var(--subtext);\">Copy this PWA link to clipboard</p></div>\n          </div>\n          <svg class=\"w-4 h-4\" style=\"color: var(--subtext);\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\"><path d=\"m9 18 6-6-6-6\"/></svg>\n        </button>\n\n        <button id=\"resetDemoBtn\" type=\"button\" class=\"w-full px-4 py-3.5 flex items-center justify-between text-left transition-opacity hover:opacity-85\" style=\"border-color: var(--border);\">\n          <div class=\"flex items-center gap-3\">\n            <div class=\"w-8 h-8 rounded-xl flex items-center justify-center\" style=\"background-color: var(--over-soft); color: var(--over-ink);\">\n              <svg class=\"w-4 h-4\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M3 12a9 9 0 1 0 9-9 9.75 9.75 0 0 0-6.74 2.74L3 8\"/><path d=\"M3 3v5h5\"/></svg>\n            </div>\n            <div><p class=\"text-xs font-bold\">Reset Demo Data</p><p class=\"text-[10px]\" style=\"color: var(--subtext);\">Restore default 19 Bursa & ETF/REIT stocks</p></div>\n          </div>\n          <svg class=\"w-4 h-4\" style=\"color: var(--subtext);\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\"><path d=\"m9 18 6-6-6-6\"/></svg>\n        </button>\n      </div>\n    </section>\n\n  </div>\n\n  <!-- 2. 5-TAB FLOATING PILL DOCK + INTEGRATED ALL/SHARIAH CHIP -->\n  <div class=\"fixed bottom-4 left-1/2 -translate-x-1/2 z-40 w-[calc(100%-20px)] max-w-[464px] flex items-center gap-1.5\">\n    <nav id=\"bottomNav\" class=\"bp-glass flex-1 rounded-full h-[58px] p-[5px] grid grid-cols-5 items-center relative\">\n      <div id=\"navSlider\" class=\"nav-slider\" aria-hidden=\"true\"></div>\n\n      <button type=\"button\" data-tab=\"screener\" class=\"nav-btn is-active h-full rounded-full flex flex-col items-center justify-center gap-0.5\">\n        <svg class=\"w-[17px] h-[17px]\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\">\n          <circle cx=\"12\" cy=\"12\" r=\"9\"/><path d=\"M12 12 16 8\"/><circle cx=\"12\" cy=\"12\" r=\"1.5\"/>\n        </svg>\n        <span class=\"text-[8.5px] font-bold leading-none\">Screener</span>\n      </button>\n\n      <button type=\"button\" data-tab=\"news\" class=\"nav-btn h-full rounded-full flex flex-col items-center justify-center gap-0.5\">\n        <svg class=\"w-[17px] h-[17px]\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\">\n          <path d=\"M4 22h16a2 2 0 0 0 2-2V4a2 2 0 0 0-2-2H8a2 2 0 0 0-2 2v16a2 2 0 0 1-2 2Zm0 0a2 2 0 0 1-2-2v-9c0-1.1.9-2 2-2h2\"/>\n          <path d=\"M18 14h-8M15 18h-5M10 6h8v4h-8V6Z\"/>\n        </svg>\n        <span class=\"text-[8.5px] font-bold leading-none\">News</span>\n      </button>\n\n      <button type=\"button\" data-tab=\"intel\" class=\"nav-btn h-full rounded-full flex flex-col items-center justify-center gap-0.5\">\n        <svg class=\"w-[17px] h-[17px]\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\">\n          <path d=\"M12 3l1.8 5.2L19 10l-5.2 1.8L12 17l-1.8-5.2L5 10l5.2-1.8L12 3z\"/>\n        </svg>\n        <span class=\"text-[8.5px] font-bold leading-none\">AI Intel</span>\n      </button>\n\n      <button type=\"button\" data-tab=\"watchlist\" class=\"nav-btn h-full rounded-full flex flex-col items-center justify-center gap-0.5 relative\">\n        <svg class=\"w-[17px] h-[17px]\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\">\n          <path d=\"m19 21-7-4-7 4V5a2 2 0 0 1 2-2h10a2 2 0 0 1 2 2v16z\"/>\n        </svg>\n        <span class=\"text-[8.5px] font-bold leading-none\">Watch</span>\n        <span id=\"navWatchCount\" class=\"hidden absolute top-1.5 right-2 min-w-[14px] h-[14px] px-1 rounded-full text-[8px] font-bold text-white flex items-center justify-center font-mono-num\" style=\"background-color: var(--accent);\">0</span>\n      </button>\n\n      <button type=\"button\" data-tab=\"info\" class=\"nav-btn h-full rounded-full flex flex-col items-center justify-center gap-0.5\">\n        <svg class=\"w-[17px] h-[17px]\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\">\n          <circle cx=\"12\" cy=\"12\" r=\"9\"/><path d=\"M12 16v-4M12 8h.01\"/>\n        </svg>\n        <span class=\"text-[8.5px] font-bold leading-none\">Info</span>\n      </button>\n    </nav>\n\n    <!-- ALL / SHARIAH Toggle Chip -->\n    <button id=\"shariahToggleBtn\" type=\"button\" aria-label=\"Toggle Shariah filter\"\n            class=\"shariah-chip bp-glass shrink-0 h-[58px] px-2.5 rounded-full flex flex-col items-center justify-center gap-0.5\"\n            style=\"color: var(--subtext);\">\n      <svg id=\"shariahIconOff\" class=\"w-[16px] h-[16px]\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\">\n        <circle cx=\"12\" cy=\"12\" r=\"9\"/><path d=\"M3 12h18\"/><path d=\"M12 3a14 14 0 0 1 0 18\"/><path d=\"M12 3a14 14 0 0 0 0 18\"/>\n      </svg>\n      <svg id=\"shariahIconOn\" class=\"w-[16px] h-[16px] hidden\" viewBox=\"0 0 24 24\" fill=\"currentColor\" aria-hidden=\"true\">\n        <path d=\"M17.5 14.4A6.5 6.5 0 0 1 9.6 6.5c0-1 .2-1.9.6-2.8a.6.6 0 0 0-.7-.8A9 9 0 1 0 21.1 14.5a.6.6 0 0 0-.8-.7c-.9.4-1.8.6-2.8.6Z\"/>\n      </svg>\n      <span id=\"shariahChipLbl\" class=\"text-[8px] font-extrabold uppercase tracking-wider leading-none\">ALL</span>\n    </button>\n  </div>\n\n  <!-- STOCK DETAIL BOTTOM SHEET -->\n  <div id=\"detailModal\" class=\"hidden fixed inset-0 z-50 flex items-end sm:items-center justify-center\">\n    <div id=\"detailBackdrop\" class=\"sheet-backdrop absolute inset-0 opacity-0\"></div>\n    <div id=\"detailPanel\" class=\"sheet-panel relative w-full sm:max-w-[460px] max-h-[88vh] overflow-y-auto rounded-t-[28px] sm:rounded-[28px] p-5 translate-y-full opacity-0\">\n      <div class=\"w-10 h-1 rounded-full mx-auto mb-4\" style=\"background-color: var(--surface-3);\"></div>\n      <div class=\"flex items-start justify-between gap-3 mb-4\">\n        <div class=\"flex items-center gap-3 min-w-0\">\n          <div id=\"dLogo\" class=\"w-11 h-11 rounded-2xl flex items-center justify-center font-bold text-xs shrink-0 shadow-sm\"></div>\n          <div class=\"min-w-0\">\n            <div class=\"flex items-center gap-1.5 flex-wrap mb-0.5\">\n              <span id=\"dCat\" class=\"px-2 py-0.5 rounded-md text-[10px] font-semibold\" style=\"background-color: var(--surface-2); color: var(--subtext);\"></span>\n              <span id=\"dShariah\" class=\"px-2 py-0.5 rounded-md text-[10px] font-bold\"></span>\n              <span id=\"dStatus\" class=\"px-2 py-0.5 rounded-md text-[10px] font-bold\"></span>\n            </div>\n            <h2 id=\"dTicker\" class=\"font-mono-num text-lg font-bold leading-tight\"></h2>\n            <p id=\"dName\" class=\"text-xs truncate\" style=\"color: var(--subtext);\"></p>\n          </div>\n        </div>\n        <div class=\"flex items-center gap-1.5 shrink-0\">\n          <button id=\"detailRefreshBtn\" type=\"button\" aria-label=\"Refresh Live Price\" title=\"Refresh Live Price (.KL)\" class=\"w-8 h-8 rounded-full flex items-center justify-center text-xs font-bold\" style=\"background-color: var(--surface-2); color: var(--text);\">↻</button>\n          <button id=\"closeDetailBtn\" type=\"button\" aria-label=\"Close\" class=\"w-8 h-8 rounded-full flex items-center justify-center text-xs font-bold\" style=\"background-color: var(--surface-2); color: var(--text);\">✕</button>\n        </div>\n      </div>\n\n      <div class=\"rounded-2xl p-4 mb-3\" style=\"background-color: var(--surface-2);\">\n        <div class=\"flex items-end justify-between mb-3\">\n          <div>\n            <p class=\"text-[10px] font-semibold uppercase\" style=\"color: var(--subtext);\">Current Price</p>\n            <p id=\"dPrice\" class=\"font-mono-num text-2xl font-bold leading-none mt-1\"></p>\n          </div>\n          <div class=\"text-right\">\n            <p class=\"text-[10px] font-semibold uppercase\" style=\"color: var(--subtext);\">Fair Value Range</p>\n            <p id=\"dFair\" class=\"font-mono-num text-xs font-bold mt-1\"></p>\n          </div>\n        </div>\n        <div id=\"dRangeBar\"></div>\n        <div class=\"flex justify-between font-mono-num text-[10px] mt-1.5\" style=\"color: var(--subtext);\">\n          <span id=\"dLowLbl\"></span>\n          <span id=\"dUpsideLbl\" class=\"font-bold\"></span>\n          <span id=\"dHighLbl\"></span>\n        </div>\n      </div>\n\n      <div class=\"grid grid-cols-5 gap-1.5 mb-3\">\n        <div class=\"rounded-xl p-2 text-center\" style=\"background-color: var(--intel-soft); color: var(--intel-ink);\">\n          <p class=\"text-[9px] font-semibold uppercase\">AI</p>\n          <p id=\"dConv\" class=\"font-mono-num text-xs font-bold mt-0.5\"></p>\n        </div>\n        <div class=\"rounded-xl p-2 text-center\" style=\"background-color: var(--surface-2);\">\n          <p class=\"text-[9px] font-semibold uppercase\" style=\"color: var(--subtext);\">P/E</p>\n          <p id=\"dPE\" class=\"font-mono-num text-xs font-bold mt-0.5\"></p>\n        </div>\n        <div class=\"rounded-xl p-2 text-center\" style=\"background-color: var(--surface-2);\">\n          <p class=\"text-[9px] font-semibold uppercase\" style=\"color: var(--subtext);\">P/B</p>\n          <p id=\"dPB\" class=\"font-mono-num text-xs font-bold mt-0.5\"></p>\n        </div>\n        <div class=\"rounded-xl p-2 text-center\" style=\"background-color: var(--surface-2);\">\n          <p class=\"text-[9px] font-semibold uppercase\" style=\"color: var(--subtext);\">Yield</p>\n          <p id=\"dYield\" class=\"font-mono-num text-xs font-bold mt-0.5\"></p>\n        </div>\n        <div class=\"rounded-xl p-2 text-center\" style=\"background-color: var(--surface-2);\">\n          <p class=\"text-[9px] font-semibold uppercase\" style=\"color: var(--subtext);\">RSI 14</p>\n          <p id=\"dRSI\" class=\"font-mono-num text-xs font-bold mt-0.5\"></p>\n        </div>\n      </div>\n\n      <div class=\"rounded-2xl p-3.5 mb-2.5 space-y-2.5\" style=\"background-color: var(--surface-2); color: var(--text);\">\n        <div class=\"flex items-center justify-between gap-2\">\n          <p class=\"text-[10px] font-bold uppercase tracking-wider\" style=\"color: var(--subtext);\">Company Info &amp; Brief</p>\n          <span id=\"dSourceTag\" class=\"px-1.5 py-0.5 rounded text-[9px] font-bold uppercase\" style=\"background-color: var(--surface); color: var(--subtext);\">CSV</span>\n        </div>\n        <p id=\"dBrief\" class=\"text-xs leading-relaxed\" style=\"color: var(--subtext);\"></p>\n        <div class=\"grid grid-cols-3 gap-1.5 pt-1 text-[10px]\">\n          <div class=\"rounded-xl p-2\" style=\"background-color: var(--surface);\">\n            <p class=\"text-[9px] uppercase\" style=\"color: var(--subtext);\">Code</p>\n            <p id=\"dCode\" class=\"font-mono-num font-bold mt-0.5\">—</p>\n          </div>\n          <div class=\"rounded-xl p-2\" style=\"background-color: var(--surface);\">\n            <p class=\"text-[9px] uppercase\" style=\"color: var(--subtext);\">Style</p>\n            <p id=\"dStyle\" class=\"font-bold mt-0.5\">—</p>\n          </div>\n          <div class=\"rounded-xl p-2\" style=\"background-color: var(--surface);\">\n            <p class=\"text-[9px] uppercase\" style=\"color: var(--subtext);\">RSI Signal</p>\n            <p id=\"dRsiSig\" class=\"font-bold mt-0.5\">—</p>\n          </div>\n        </div>\n      </div>\n\n      <!-- 4-PILLAR SEPARATION (Quality / Valuation / Timing / Confidence) -->\n      <div class=\"grid grid-cols-4 gap-1.5 mb-2.5 text-center\">\n        <div class=\"rounded-xl p-2\" style=\"background-color: var(--surface-2);\">\n          <p class=\"text-[8.5px] font-bold uppercase\" style=\"color: var(--subtext);\">Quality</p>\n          <p id=\"dPilQual\" class=\"font-mono-num text-xs font-extrabold mt-0.5\">—</p>\n        </div>\n        <div class=\"rounded-xl p-2\" style=\"background-color: var(--surface-2);\">\n          <p class=\"text-[8.5px] font-bold uppercase\" style=\"color: var(--subtext);\">Valuation</p>\n          <p id=\"dPilVal\" class=\"font-mono-num text-xs font-extrabold mt-0.5\">—</p>\n        </div>\n        <div class=\"rounded-xl p-2\" style=\"background-color: var(--surface-2);\">\n          <p class=\"text-[8.5px] font-bold uppercase\" style=\"color: var(--subtext);\">Timing</p>\n          <p id=\"dPilTime\" class=\"font-mono-num text-xs font-extrabold mt-0.5\">—</p>\n        </div>\n        <div class=\"rounded-xl p-2\" style=\"background-color: var(--surface-2);\">\n          <p class=\"text-[8.5px] font-bold uppercase\" style=\"color: var(--subtext);\">Data Conf.</p>\n          <p id=\"dPilConf\" class=\"font-mono-num text-[10px] font-extrabold mt-0.5\">—</p>\n        </div>\n      </div>\n\n      <!-- BUSINESS & SECTOR-ROUTED FINANCIAL PERFORMANCE -->\n      <div class=\"rounded-2xl p-3.5 mb-2.5 space-y-2\" style=\"background-color: var(--surface-2); color: var(--text);\">\n        <div class=\"flex items-center justify-between gap-2\">\n          <div class=\"flex items-center gap-1.5\">\n            <p class=\"text-[10px] font-bold uppercase tracking-wider\" style=\"color: var(--subtext);\">Business &amp; Financial Performance</p>\n            <span id=\"dSectorModelBadge\" class=\"px-1.5 py-0.5 rounded text-[8.5px] font-mono-num font-bold uppercase\" style=\"background-color: var(--intel-soft); color: var(--intel-ink);\">GENERAL</span>\n          </div>\n          <div class=\"flex items-center gap-1.5\">\n            <span id=\"dFundUpdated\" class=\"text-[9px] font-mono-num\" style=\"color: var(--subtext);\">Loading...</span>\n            <button id=\"dFundRefreshBtn\" type=\"button\" class=\"px-1.5 py-0.5 rounded text-[9px] font-bold\" style=\"background-color: var(--surface); color: var(--text); border: 1px solid var(--border);\">↻</button>\n          </div>\n        </div>\n        <p id=\"dFundSummary\" class=\"text-[11px] leading-relaxed\" style=\"color: var(--subtext);\">Fetching company business profile from Yahoo Finance...</p>\n        <div class=\"grid grid-cols-2 gap-1.5 text-[10px]\">\n          <div class=\"rounded-xl p-2\" style=\"background-color: var(--surface);\"><p id=\"dFundLbl1\" class=\"text-[9px] uppercase\" style=\"color: var(--subtext);\">ROIC Median</p><p id=\"dFundVal1\" class=\"font-mono-num font-bold mt-0.5\">—</p></div>\n          <div class=\"rounded-xl p-2\" style=\"background-color: var(--surface);\"><p id=\"dFundLbl2\" class=\"text-[9px] uppercase\" style=\"color: var(--subtext);\">CFO / Net Income</p><p id=\"dFundVal2\" class=\"font-mono-num font-bold mt-0.5\">—</p></div>\n          <div class=\"rounded-xl p-2\" style=\"background-color: var(--surface);\"><p id=\"dFundLbl3\" class=\"text-[9px] uppercase\" style=\"color: var(--subtext);\">Free Cash Flow</p><p id=\"dFundVal3\" class=\"font-mono-num font-bold mt-0.5\">—</p></div>\n          <div class=\"rounded-xl p-2\" style=\"background-color: var(--surface);\"><p id=\"dFundLbl4\" class=\"text-[9px] uppercase\" style=\"color: var(--subtext);\">Interest Coverage</p><p id=\"dFundVal4\" class=\"font-mono-num font-bold mt-0.5\">—</p></div>\n          <div class=\"rounded-xl p-2\" style=\"background-color: var(--surface);\"><p id=\"dFundLbl5\" class=\"text-[9px] uppercase\" style=\"color: var(--subtext);\">Revenue</p><p id=\"dFundVal5\" class=\"font-mono-num font-bold mt-0.5\">—</p></div>\n          <div class=\"rounded-xl p-2\" style=\"background-color: var(--surface);\"><p id=\"dFundLbl6\" class=\"text-[9px] uppercase\" style=\"color: var(--subtext);\">Op. Margin</p><p id=\"dFundVal6\" class=\"font-mono-num font-bold mt-0.5\">—</p></div>\n        </div>\n        <div class=\"pt-2 mt-1 border-t space-y-1.5\" style=\"border-color: var(--border);\">\n          <div class=\"flex items-center justify-between gap-2\">\n            <span class=\"text-[9.5px] font-bold uppercase tracking-wider\" style=\"color: var(--subtext);\">Bursa QR PDF Footnotes</span>\n            <label class=\"px-2 py-1 rounded-lg text-[9.5px] font-bold cursor-pointer text-white\" style=\"background-color: var(--brand);\">\n              Upload QR PDF\n              <input id=\"dQrPdfInput\" type=\"file\" accept=\"application/pdf,.pdf\" class=\"hidden\" />\n            </label>\n          </div>\n          <div id=\"dQrBox\" class=\"hidden rounded-xl p-2.5 text-[10px] space-y-1\" style=\"background-color: var(--surface);\">\n            <p class=\"font-mono-num text-[9px]\" style=\"color: var(--subtext);\" id=\"dQrMeta\">—</p>\n            <p><strong>Order Book:</strong> <span id=\"dQrOrder\">—</span></p>\n            <p><strong>Dividend:</strong> <span id=\"dQrDiv\">—</span></p>\n            <p><strong>Borrowings:</strong> <span id=\"dQrDebt\">—</span></p>\n            <p><strong>Outlook:</strong> <span id=\"dQrOut\">—</span></p>\n          </div>\n        </div>\n      </div>\n\n      <!-- 4-PART STRUCTURED AI ASSESSMENT -->\n      <div class=\"rounded-2xl p-3.5 mb-4 space-y-2\" style=\"background-color: var(--accent-soft); color: var(--accent-ink);\">\n        <div class=\"flex items-center justify-between gap-2\">\n          <p class=\"text-[10px] font-bold uppercase tracking-wider opacity-85\">AI Structured Assessment</p>\n          <span id=\"dVerdictBadge\" class=\"px-2 py-0.5 rounded-full text-[9px] font-bold\" style=\"background-color: var(--surface); color: var(--text);\">Analyzing...</span>\n        </div>\n        <div class=\"space-y-1.5 text-[11px] leading-snug\">\n          <p><strong class=\"opacity-90\">Improving:</strong> <span id=\"dImp\">—</span></p>\n          <p><strong class=\"opacity-90\">Risk / Weakening:</strong> <span id=\"dWeak\">—</span></p>\n          <p><strong class=\"opacity-90\">Evidence:</strong> <span id=\"dEvid\" class=\"font-mono-num text-[10px]\">—</span></p>\n          <p><strong class=\"opacity-90\">Monitor Next:</strong> <span id=\"dMon\">—</span></p>\n        </div>\n        <p id=\"dNote\" class=\"hidden\"></p>\n      </div>\n\n      <button id=\"dWatchBtn\" type=\"button\" class=\"w-full py-3 rounded-xl text-xs font-bold text-white flex items-center justify-center gap-1.5\" style=\"background-color: var(--accent);\">\n        <svg class=\"w-4 h-4\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"m19 21-7-4-7 4V5a2 2 0 0 1 2-2h10a2 2 0 0 1 2 2v16z\"/></svg>\n        <span id=\"dWatchBtnLbl\">Save to Watchlist</span>\n      </button>\n    </div>\n  </div>\n\n  <!-- NEWS READER BOTTOM SHEET -->\n  <div id=\"newsModal\" class=\"hidden fixed inset-0 z-50 flex items-end sm:items-center justify-center\">\n    <div id=\"newsBackdrop\" class=\"sheet-backdrop absolute inset-0 opacity-0\"></div>\n    <div id=\"newsPanel\" class=\"sheet-panel relative w-full sm:max-w-[460px] max-h-[88vh] overflow-y-auto rounded-t-[28px] sm:rounded-[28px] p-5 translate-y-full opacity-0\">\n      <div class=\"w-10 h-1 rounded-full mx-auto mb-4\" style=\"background-color: var(--surface-3);\"></div>\n      <div class=\"flex items-start justify-between gap-3 mb-3\">\n        <div class=\"flex items-center gap-1.5 flex-wrap\">\n          <span id=\"nmSentiment\" class=\"px-2 py-0.5 rounded-md text-[10px] font-bold\"></span>\n          <span id=\"nmCategory\" class=\"px-2 py-0.5 rounded-md text-[10px] font-semibold\" style=\"background-color: var(--surface-2); color: var(--subtext);\"></span>\n        </div>\n        <button id=\"closeNewsBtn\" type=\"button\" aria-label=\"Close\" class=\"w-8 h-8 rounded-full flex items-center justify-center text-xs font-bold shrink-0\" style=\"background-color: var(--surface-2); color: var(--text);\">✕</button>\n      </div>\n      <h2 id=\"nmHeadline\" class=\"font-display text-base font-bold leading-snug tracking-tight\"></h2>\n      <p id=\"nmMeta\" class=\"text-[11px] font-medium mt-1.5 mb-3\" style=\"color: var(--subtext);\"></p>\n      <p id=\"nmBody\" class=\"text-xs leading-relaxed mb-3.5\"></p>\n      <div class=\"rounded-2xl p-3.5 mb-3\" style=\"background-color: var(--intel-soft); color: var(--intel-ink);\">\n        <p class=\"text-[10px] font-bold uppercase tracking-wider mb-1 opacity-85\">AI Market Impact</p>\n        <p id=\"nmImpact\" class=\"text-xs leading-relaxed\"></p>\n      </div>\n      <div id=\"nmTickers\" class=\"flex items-center gap-1.5 flex-wrap\"></div>\n    </div>\n  </div>\n\n  <!-- TELEGRAM ALERT PREVIEW & IN-APP BOT SETUP MODAL -->\n  <div id=\"tgModal\" class=\"hidden fixed inset-0 z-50 flex items-end sm:items-center justify-center\">\n    <div id=\"tgBackdrop\" class=\"sheet-backdrop absolute inset-0 opacity-0\"></div>\n    <div id=\"tgPanel\" class=\"sheet-panel relative w-full sm:max-w-[460px] max-h-[90vh] overflow-y-auto rounded-t-[28px] sm:rounded-[28px] p-5 translate-y-full opacity-0\">\n      <div class=\"w-10 h-1 rounded-full mx-auto mb-4\" style=\"background-color: var(--surface-3);\"></div>\n      <div class=\"flex items-center justify-between mb-3\">\n        <div class=\"flex items-center gap-2.5\">\n          <div class=\"w-9 h-9 rounded-xl flex items-center justify-center text-white\" style=\"background-color: var(--brand);\">\n            <svg class=\"w-4 h-4\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"m22 2-7 20-4-9-9-4Z\"/><path d=\"M22 2 11 13\"/></svg>\n          </div>\n          <div>\n            <h2 class=\"text-sm font-bold leading-tight\">Telegram Bot &amp; Alerts</h2>\n            <p class=\"text-[10px]\" style=\"color: var(--subtext);\">Bursa Pulse Bot • Beta v2.4.0</p>\n          </div>\n        </div>\n        <button id=\"closeTgBtn\" type=\"button\" aria-label=\"Close\" class=\"w-8 h-8 rounded-full flex items-center justify-center text-xs font-bold\" style=\"background-color: var(--surface-2); color: var(--text);\">✕</button>\n      </div>\n\n      <!-- Status Summary Badges -->\n      <div class=\"flex items-center gap-1.5 flex-wrap mb-3 text-[10px]\">\n        <span id=\"tgStatusToken\" class=\"px-2 py-0.5 rounded-full font-bold\" style=\"background-color: var(--surface-2); color: var(--subtext);\">Token: —</span>\n        <span id=\"tgStatusChat\" class=\"px-2 py-0.5 rounded-full font-bold\" style=\"background-color: var(--surface-2); color: var(--subtext);\">Chat ID: —</span>\n        <span id=\"tgStatusVol\" class=\"px-2 py-0.5 rounded-full font-bold\" style=\"background-color: var(--surface-2); color: var(--subtext);\">Storage: —</span>\n      </div>\n\n      <!-- 3-Way Switch: Preview Picks / News Digest / Bot Setup -->\n      <div class=\"grid grid-cols-3 p-1 rounded-xl mb-3\" style=\"background-color: var(--surface-2);\">\n        <button id=\"tgTabPicks\" type=\"button\" class=\"py-1.5 rounded-lg text-[10px] font-bold transition-colors\">Picks Preview</button>\n        <button id=\"tgTabNews\" type=\"button\" class=\"py-1.5 rounded-lg text-[10px] font-bold transition-colors\">News Digest</button>\n        <button id=\"tgTabSetup\" type=\"button\" class=\"py-1.5 rounded-lg text-[10px] font-bold transition-colors\">Bot Setup</button>\n      </div>\n\n      <div id=\"tgMsgBox\" class=\"rounded-2xl p-3.5 mb-3.5 font-mono-num text-[11px] leading-relaxed whitespace-pre-wrap\" style=\"background-color: var(--surface-2); border: 1px solid var(--border); color: var(--text);\"></div>\n\n      <!-- Alert Language Selector (EN / BM / BOTH) -->\n      <div class=\"rounded-2xl p-3 mb-3 space-y-1.5\" style=\"background-color: var(--surface-2); border: 1px solid var(--border);\">\n        <div class=\"flex items-center justify-between\">\n          <span class=\"text-[10px] font-bold uppercase tracking-wider\" style=\"color: var(--subtext);\">Alert Language</span>\n          <span id=\"tgLangBadge\" class=\"text-[9px] font-mono-num font-bold\" style=\"color: var(--brand);\">EN + BM</span>\n        </div>\n        <div class=\"grid grid-cols-3 gap-1.5\">\n          <button type=\"button\" data-tglang=\"en\" class=\"tg-lang-btn py-1.5 rounded-xl text-[10px] font-bold transition-colors\">EN</button>\n          <button type=\"button\" data-tglang=\"bm\" class=\"tg-lang-btn py-1.5 rounded-xl text-[10px] font-bold transition-colors\">BM</button>\n          <button type=\"button\" data-tglang=\"both\" class=\"tg-lang-btn py-1.5 rounded-xl text-[10px] font-bold transition-colors\">EN + BM</button>\n        </div>\n      </div>\n\n      <!-- Auto-Schedule (Mon-Fri MYT, Built-in Scheduler) -->\n      <div class=\"space-y-2 mb-3.5\">\n        <div class=\"flex items-center justify-between px-0.5\">\n          <span class=\"text-[10px] font-bold uppercase tracking-wider\" style=\"color: var(--subtext);\">Auto Schedule (Mon–Fri MYT)</span>\n          <label class=\"inline-flex items-center gap-1.5 cursor-pointer text-[10px] font-bold\">\n            <input id=\"tgMasterEnabled\" type=\"checkbox\" checked class=\"w-3.5 h-3.5 accent-[#D90416]\" />\n            <span>Enabled</span>\n          </label>\n        </div>\n\n        <div class=\"flex items-center justify-between gap-2 rounded-xl px-3 py-2\" style=\"background-color: var(--surface-2);\">\n          <label class=\"flex items-center gap-2 cursor-pointer min-w-0 flex-1\">\n            <input id=\"tgSlotPre\" type=\"checkbox\" checked class=\"w-4 h-4 accent-[#D90416] shrink-0\" />\n            <div class=\"min-w-0\"><p class=\"text-xs font-bold leading-tight\">Pre-Market Picks</p><p class=\"text-[10px] truncate\" style=\"color: var(--subtext);\">Top Buy Zone setups</p></div>\n          </label>\n          <input id=\"tgTimePre\" type=\"time\" value=\"08:30\" class=\"rounded-lg px-2 py-1 text-[11px] font-mono-num font-bold focus:outline-none\" style=\"background-color: var(--surface); color: var(--text); border: 1px solid var(--border);\" />\n        </div>\n\n        <div class=\"flex items-center justify-between gap-2 rounded-xl px-3 py-2\" style=\"background-color: var(--surface-2);\">\n          <label class=\"flex items-center gap-2 cursor-pointer min-w-0 flex-1\">\n            <input id=\"tgSlotMid\" type=\"checkbox\" class=\"w-4 h-4 accent-[#D90416] shrink-0\" />\n            <div class=\"min-w-0\"><p class=\"text-xs font-bold leading-tight\">Midday Pulse</p><p class=\"text-[10px] truncate\" style=\"color: var(--subtext);\">Breakout &amp; volume check</p></div>\n          </label>\n          <input id=\"tgTimeMid\" type=\"time\" value=\"12:45\" class=\"rounded-lg px-2 py-1 text-[11px] font-mono-num font-bold focus:outline-none\" style=\"background-color: var(--surface); color: var(--text); border: 1px solid var(--border);\" />\n        </div>\n\n        <div class=\"flex items-center justify-between gap-2 rounded-xl px-3 py-2\" style=\"background-color: var(--surface-2);\">\n          <label class=\"flex items-center gap-2 cursor-pointer min-w-0 flex-1\">\n            <input id=\"tgSlotPost\" type=\"checkbox\" checked class=\"w-4 h-4 accent-[#D90416] shrink-0\" />\n            <div class=\"min-w-0\"><p class=\"text-xs font-bold leading-tight\">Post-Market &amp; AI</p><p class=\"text-[10px] truncate\" style=\"color: var(--subtext);\">Close log &amp; AI retrain</p></div>\n          </label>\n          <input id=\"tgTimePost\" type=\"time\" value=\"17:30\" class=\"rounded-lg px-2 py-1 text-[11px] font-mono-num font-bold focus:outline-none\" style=\"background-color: var(--surface); color: var(--text); border: 1px solid var(--border);\" />\n        </div>\n\n        <div class=\"flex items-center justify-between gap-2 rounded-xl px-3 py-2\" style=\"background-color: var(--surface-2);\">\n          <label class=\"flex items-center gap-2 cursor-pointer min-w-0 flex-1\">\n            <input id=\"tgSlotNews\" type=\"checkbox\" checked class=\"w-4 h-4 accent-[#D90416] shrink-0\" />\n            <div class=\"min-w-0\"><p class=\"text-xs font-bold leading-tight\">Daily News Digest</p><p class=\"text-[10px] truncate\" style=\"color: var(--subtext);\">Daily Bursa news roundup</p></div>\n          </label>\n          <input id=\"tgTimeNews\" type=\"time\" value=\"08:30\" class=\"rounded-lg px-2 py-1 text-[11px] font-mono-num font-bold focus:outline-none\" style=\"background-color: var(--surface); color: var(--text); border: 1px solid var(--border);\" />\n        </div>\n      </div>\n\n      <!-- In-App Token, Chat ID & Security PIN Form -->\n      <div class=\"rounded-2xl p-3 space-y-2.5 mb-3.5\" style=\"background-color: var(--surface-2); border: 1px solid var(--border);\">\n        <div class=\"flex items-center justify-between\">\n          <span class=\"text-[10px] font-bold uppercase tracking-wider\" style=\"color: var(--subtext);\">Bot Settings (Saved In App)</span>\n          <span id=\"tgPinHint\" class=\"text-[9px] font-bold\" style=\"color: var(--brand);\">No PIN needed</span>\n        </div>\n        <div>\n          <label class=\"block text-[10px] font-semibold mb-1\" style=\"color: var(--subtext);\">Bot Token (@BotFather)</label>\n          <input id=\"tgInToken\" type=\"password\" autocomplete=\"off\" placeholder=\"e.g. 123456:ABC-DEF... (leave blank to keep current)\" class=\"w-full rounded-xl px-3 py-2 text-xs font-mono-num focus:outline-none\" style=\"background-color: var(--surface); color: var(--text); border: 1px solid var(--border);\" />\n        </div>\n        <div>\n          <label class=\"block text-[10px] font-semibold mb-1\" style=\"color: var(--subtext);\">Chat ID (@userinfobot / Group ID)</label>\n          <input id=\"tgInChatId\" type=\"text\" autocomplete=\"off\" placeholder=\"e.g. 123456789 or -100... (leave blank to keep)\" class=\"w-full rounded-xl px-3 py-2 text-xs font-mono-num focus:outline-none\" style=\"background-color: var(--surface); color: var(--text); border: 1px solid var(--border);\" />\n        </div>\n        <div>\n          <label class=\"block text-[10px] font-semibold mb-1\" style=\"color: var(--subtext);\">Security PIN (min 4 chars)</label>\n          <input id=\"tgInPin\" type=\"password\" autocomplete=\"off\" placeholder=\"Optional (not required)\" class=\"w-full rounded-xl px-3 py-2 text-xs font-mono-num focus:outline-none\" style=\"background-color: var(--surface); color: var(--text); border: 1px solid var(--border);\" />\n        </div>\n        <button id=\"saveTgConfigBtn\" type=\"button\" class=\"w-full py-2.5 rounded-xl text-xs font-bold text-white\" style=\"background-color: #111827;\">Save Settings &amp; Schedule</button>\n      </div>\n\n      <div id=\"tgInlineStatus\" class=\"hidden rounded-xl px-3 py-2.5 mb-3 text-[11px] font-semibold leading-snug break-words\"></div>\n\n      <div class=\"grid grid-cols-2 gap-2\">\n        <button id=\"copyTgBtn\" type=\"button\" class=\"w-full py-2.5 rounded-xl text-xs font-bold\" style=\"background-color: var(--surface-2); color: var(--text); border: 1px solid var(--border);\">Copy Message</button>\n        <button id=\"modalSendTgBtn\" type=\"button\" class=\"w-full py-2.5 rounded-xl text-xs font-bold text-white\" style=\"background-color: var(--brand);\">Send Test Alert</button>\n      </div>\n      <p id=\"tgVolWarn\" class=\"hidden text-[10px] mt-2 leading-snug text-center\" style=\"color: var(--wait-ink);\">Warning: No Railway Volume mounted at /app/data — settings may reset on redeploy.</p>\n    </div>\n  </div>\n\n  <!-- ADD CUSTOM STOCK MODAL -->\n  <div id=\"addModal\" class=\"hidden fixed inset-0 z-50 flex items-end sm:items-center justify-center\">\n    <div id=\"addBackdrop\" class=\"sheet-backdrop absolute inset-0 opacity-0\"></div>\n    <div id=\"addPanel\" class=\"sheet-panel relative w-full sm:max-w-[460px] max-h-[88vh] overflow-y-auto rounded-t-[28px] sm:rounded-[28px] p-5 translate-y-full opacity-0\">\n      <div class=\"w-10 h-1 rounded-full mx-auto mb-4\" style=\"background-color: var(--surface-3);\"></div>\n      <div class=\"flex items-center justify-between mb-4\">\n        <h2 class=\"text-sm font-bold\">Add Custom Stock</h2>\n        <button id=\"closeAddBtn\" type=\"button\" aria-label=\"Close\" class=\"w-8 h-8 rounded-full flex items-center justify-center text-xs font-bold\" style=\"background-color: var(--surface-2); color: var(--text);\">✕</button>\n      </div>\n      <form id=\"addStockForm\" class=\"space-y-3\">\n        <div class=\"grid grid-cols-2 gap-2.5\">\n          <div><label class=\"block text-[10px] font-semibold uppercase mb-1\" style=\"color: var(--subtext);\">Ticker</label><input id=\"inTicker\" required placeholder=\"AEON.KL\" class=\"w-full rounded-xl px-3 py-2 text-xs font-mono-num focus:outline-none\" style=\"background-color: var(--surface-2); color: var(--text);\" /></div>\n          <div><label class=\"block text-[10px] font-semibold uppercase mb-1\" style=\"color: var(--subtext);\">Sector</label><select id=\"inCat\" class=\"w-full rounded-xl px-3 py-2 text-xs font-semibold focus:outline-none\" style=\"background-color: var(--surface-2); color: var(--text);\"><option>Banking</option><option>Utilities</option><option>Tech</option><option>Construction</option><option>Healthcare</option><option>Plantation</option><option>Energy</option><option>Telco</option></select></div>\n        </div>\n        <div><label class=\"block text-[10px] font-semibold uppercase mb-1\" style=\"color: var(--subtext);\">Company Name</label><input id=\"inName\" required placeholder=\"AEON Co. (M) Bhd\" class=\"w-full rounded-xl px-3 py-2 text-xs focus:outline-none\" style=\"background-color: var(--surface-2); color: var(--text);\" /></div>\n        <div class=\"grid grid-cols-3 gap-2\">\n          <div><label class=\"block text-[10px] font-semibold uppercase mb-1\" style=\"color: var(--subtext);\">Price</label><input id=\"inPrice\" type=\"number\" step=\"0.01\" required placeholder=\"1.45\" class=\"w-full rounded-xl px-3 py-2 text-xs font-mono-num focus:outline-none\" style=\"background-color: var(--surface-2); color: var(--text);\" /></div>\n          <div><label class=\"block text-[10px] font-semibold uppercase mb-1\" style=\"color: var(--subtext);\">Fair Low</label><input id=\"inLow\" type=\"number\" step=\"0.01\" required placeholder=\"1.40\" class=\"w-full rounded-xl px-3 py-2 text-xs font-mono-num focus:outline-none\" style=\"background-color: var(--surface-2); color: var(--text);\" /></div>\n          <div><label class=\"block text-[10px] font-semibold uppercase mb-1\" style=\"color: var(--subtext);\">Fair High</label><input id=\"inHigh\" type=\"number\" step=\"0.01\" required placeholder=\"1.75\" class=\"w-full rounded-xl px-3 py-2 text-xs font-mono-num focus:outline-none\" style=\"background-color: var(--surface-2); color: var(--text);\" /></div>\n        </div>\n        <label class=\"flex items-center justify-between rounded-xl px-3 py-2.5 cursor-pointer\" style=\"background-color: var(--surface-2);\">\n          <span class=\"text-xs font-semibold\">Shariah Compliant</span>\n          <input id=\"inShariah\" type=\"checkbox\" checked class=\"w-4 h-4 accent-emerald-600\" />\n        </label>\n        <button type=\"submit\" class=\"w-full py-3 rounded-xl text-xs font-bold text-white\" style=\"background-color: var(--accent);\">Save Stock</button>\n      </form>\n    </div>\n  </div>\n\n  <!-- LUXURY REFRESH LOGO OVERLAY -->\n  <div id=\"syncOverlay\" class=\"hidden fixed inset-0 z-[70] pointer-events-none flex items-center justify-center\"\n       style=\"background: radial-gradient(circle, rgba(15,23,42,0.28) 0%, rgba(15,23,42,0.06) 70%); backdrop-filter: blur(2px);\">\n    <div class=\"px-5 py-4 rounded-3xl flex flex-col items-center gap-2.5 shadow-2xl\"\n         style=\"background: linear-gradient(145deg, rgba(22,18,20,0.94) 0%, rgba(159,3,16,0.94) 100%); border: 1px solid rgba(255,255,255,0.24);\">\n      <div id=\"overlayLogoWrap\" class=\"logo-ring is-syncing relative w-14 h-14 rounded-2xl bg-white flex items-center justify-center shadow-lg\">\n        <img src=\"/logo.png\" alt=\"Syncing Bursa Pulse\" class=\"w-11 h-11 object-contain\" />\n      </div>\n      <div class=\"text-center\">\n        <p class=\"font-display text-xs font-extrabold tracking-wide text-white\">SYNCING BURSA LIVE</p>\n        <p id=\"syncOverlaySub\" class=\"font-mono-num text-[10px] text-white/80 mt-0.5\">Updating .KL quotes...</p>\n      </div>\n    </div>\n  </div>\n\n  <!-- TOAST -->\n  <div id=\"toast\" class=\"fixed left-1/2 -translate-x-1/2 z-[80] pointer-events-none opacity-0 transition-opacity duration-200 w-max max-w-[92vw]\" style=\"bottom: 86px;\">\n    <div id=\"toastMsg\" class=\"px-4 py-2.5 rounded-2xl text-xs font-semibold text-white shadow-xl text-center leading-snug\" style=\"background-color: #0F172A;\"></div>\n  </div>\n\n  <script>\n    document.addEventListener('DOMContentLoaded', () => {\n      const LS_WATCH = 'bp_v100_watch';\n      const LS_NEWS_SAVED = 'bp_v100_news_saved';\n      const LS_THEME = 'bp_v100_theme';\n\n      const NEWS_CATS = ['All', 'Market', 'Sector', 'Shariah', 'Macro'];\n      const TAB_ORDER = ['screener', 'news', 'intel', 'watchlist', 'info'];\n\n      const NEWS_ITEMS = [\n        { id: 'n1', headline: 'Year-end window dressing cushions FBM KLCI near 1,516', summary: 'Domestic institutional buying supports blue chips during the holiday-shortened week ahead of Christmas.', body: 'Institutional funds are selectively accumulating defensive heavyweights ahead of year-end closing, keeping FBM KLCI supported around 1,500–1,520 despite light retail volume.', source: 'NST / Bernama', time: 'Dec 20, 2026 • 10:15 AM', category: 'Market', sentiment: 'Cautious', tickers: ['MAYBANK.KL', 'TENAGA.KL', 'PBBANK.KL'], impact: 'Favors high-yield defensive blue chips near Fair Value support.' },\n        { id: 'n2', headline: 'FBM KLCI expands 30 → 50 constituents effective Dec 21', summary: 'Historic benchmark expansion drives closing-auction rebalancing across mid- and large-cap counters.', body: 'Starting Dec 21, 2026, the benchmark FBM KLCI widens from 30 to 50 constituents, improving sector diversification across technology, healthcare, and utilities.', source: 'The Star', time: 'Dec 19, 2026 • 4:40 PM', category: 'Market', sentiment: 'Neutral', tickers: ['TM.KL', 'IHH.KL', 'GAMUDA.KL'], impact: 'Passive index rebalancing creates tactical Pullback entry points.' },\n        { id: 'n3', headline: 'CPO futures climb >3% supporting KLK & PPB outlook', summary: 'Tighter seasonal palm oil inventory forecasts lift plantation counters and steady the ringgit.', body: 'Stronger export pacing and monsoon-related output concerns pushed CPO futures more than 3% higher mid-week, lending support to local plantation earnings.', source: 'Bernama', time: 'Dec 18, 2026 • 2:20 PM', category: 'Sector', sentiment: 'Bullish', tickers: ['KLK.KL', 'PPB.KL'], impact: 'Constructive for integrated upstream planters trading near or below book value.' },\n        { id: 'n4', headline: 'Data-centre grid & fibre demand lifts utilities & telcos', summary: 'Tenaga, TM, and YTL Power remain core beneficiaries of hyperscale investments in Johor.', body: 'Analysts highlight sustained multi-year capital expenditure in power substations and high-capacity dark fibre networks across Malaysia.', source: 'The Edge', time: 'Dec 18, 2026 • 11:05 AM', category: 'Shariah', sentiment: 'Bullish', tickers: ['TENAGA.KL', 'TM.KL', 'YTLPOWR.KL'], impact: 'Reinforces high AI Conviction scores on TM.KL and TENAGA.KL.' },\n        { id: 'n5', headline: 'Foreign selling persists modestly as yields stay firm', summary: 'Net foreign outflows continue ahead of US GDP/PCE prints, though local funds absorb dips.', body: 'Global investors await clarity on US GDP and PCE inflation data before increasing emerging-market equity allocations.', source: 'FMT Business', time: 'Dec 17, 2026 • 5:50 PM', category: 'Macro', sentiment: 'Cautious', tickers: ['CIMB.KL', 'INARI.KL'], impact: 'Encourages staggered Buy Zone entries instead of chasing breakouts.' },\n        { id: 'n6', headline: 'Shariah tech update: Inari & MyEG draw dip-buying interest', summary: 'Neutral RSI readings and steady digital-services growth attract Shariah-compliant mandates.', body: 'Institutional Shariah funds are gradually building positions in tech leaders trading near lower Fair Value bands with improving 2027 visibility.', source: 'Bursa Digest', time: 'Dec 17, 2026 • 9:15 AM', category: 'Shariah', sentiment: 'Bullish', tickers: ['INARI.KL', 'MYEG.KL'], impact: 'Supports Buy Zone setups for patient Shariah growth watchlists.' }\n      ];\n\n      const SIGNALS = [\n        { ticker: 'TM.KL', date: 'Dec 12', entry: 6.22, exit: 6.38, ret: 2.6, status: 'OPEN', logo: 'TM', bg: '#2563EB', fg: '#FFFFFF' },\n        { ticker: 'INARI.KL', date: 'Nov 28', entry: 2.74, exit: 2.98, ret: 8.8, status: 'WIN', logo: 'IN', bg: '#4338CA', fg: '#FFFFFF' },\n        { ticker: 'PBBANK.KL', date: 'Nov 15', entry: 4.18, exit: 4.46, ret: 6.7, status: 'WIN', logo: 'PB', bg: '#BE123C', fg: '#FFFFFF' },\n        { ticker: 'MYEG.KL', date: 'Nov 10', entry: 0.90, exit: 0.94, ret: 4.4, status: 'OPEN', logo: 'MY', bg: '#0EA5E9', fg: '#FFFFFF' },\n        { ticker: 'SUNWAY.KL', date: 'Nov 08', entry: 4.62, exit: 4.41, ret: -4.5, status: 'LOSS', logo: 'SW', bg: '#EA580C', fg: '#FFFFFF' },\n        { ticker: 'TENAGA.KL', date: 'Nov 02', entry: 13.40, exit: 13.86, ret: 3.4, status: 'OPEN', logo: 'TN', bg: '#1D4ED8', fg: '#FFFFFF' }\n      ];\n\n      let stocks = [];\n      let watchlist = ['TM.KL', 'INARI.KL', 'GAMUDA.KL'];\n      let savedNews = [];\n      try {\n        const w = JSON.parse(localStorage.getItem(LS_WATCH));\n        if (Array.isArray(w)) watchlist = w;\n        const n = JSON.parse(localStorage.getItem(LS_NEWS_SAVED));\n        if (Array.isArray(n)) savedNews = n;\n      } catch {}\n\n      let activeTab = 'screener', shariahOnly = false, activeCat = 'All', activeGroup = 'All', activeNewsCat = 'All';\n      let activeStatus = 'ALL', viewMode = 'list', searchQuery = '', sigFilter = 'ALL';\n      let selectedTicker = null, topRadarTicker = null, tgFormat = 'picks';\n\n      let model = {\n        winRate: 68.4, evaluated: 57, avgRet: 6.1, lastCycle: 'Today, 08:30 AM MYT',\n        weights: [\n          { label: 'Fair Value Gap', weight: 32, delta: 4.0 },\n          { label: 'EMA Trend', weight: 22, delta: 1.5 },\n          { label: 'RSI 14', weight: 18, delta: -2.0 },\n          { label: 'Volume Surge', weight: 15, delta: 2.0 },\n          { label: 'Fundamentals', weight: 13, delta: -0.5 }\n        ],\n        catAccuracy: [\n          { cat: 'Telco', rate: 76 }, { cat: 'Banking', rate: 72 },\n          { cat: 'Tech', rate: 67 }, { cat: 'Utilities', rate: 74 }, { cat: 'Plantation', rate: 65 }\n        ]\n      };\n\n      const saveLocal = () => {\n        try {\n          localStorage.setItem(LS_WATCH, JSON.stringify(watchlist));\n          localStorage.setItem(LS_NEWS_SAVED, JSON.stringify(savedNews));\n        } catch {}\n      };\n      const STYLE_GROUPS = ['All', 'Value', 'Growth', 'Dividend', 'Commodity', 'ETF', 'Defensive'];\n      function inferStyleGroup(s) {\n        if (s && s.styleGroup) return s.styleGroup;\n        const t = String(s?.ticker || '').toUpperCase();\n        const cat = String(s?.category || '').toLowerCase();\n        const yld = parseFloat(String(s?.yield || '0').replace('%', '')) || 0;\n        const pe = parseFloat(String(s?.pe || '0').replace('x', '')) || 0;\n        if (cat.includes('etf') || t.includes('ETF') || cat.includes('reit')) return 'ETF';\n        if (cat.includes('plantation') || cat.includes('energy') || cat.includes('commodity') || cat.includes('oil') || cat.includes('metal')) return 'Commodity';\n        if (cat.includes('utilities') || cat.includes('healthcare')) return 'Defensive';\n        if (cat.includes('tech') || cat.includes('telco') || (pe > 22 && yld < 3.5)) return 'Growth';\n        if (yld >= 4.5) return 'Dividend';\n        return 'Value';\n      }\n      const getPool = () => {\n        const base = shariahOnly ? stocks.filter(s => s.shariah) : stocks;\n        return base.map(s => ({ ...s, styleGroup: inferStyleGroup(s) }));\n      };\n      const calcUpside = s => s.price > 0 ? ((((s.fairLow + s.fairHigh) / 2) - s.price) / s.price) * 100 : 0;\n      const statusMeta = st => st === 'BUY ZONE' ? { bg: 'var(--buy-soft)', ink: 'var(--buy-ink)', dot: 'var(--buy)' } : st === 'PULLBACK' ? { bg: 'var(--wait-soft)', ink: 'var(--wait-ink)', dot: 'var(--wait)' } : { bg: 'var(--over-soft)', ink: 'var(--over-ink)', dot: 'var(--over)' };\n      const sentMeta = sn => sn === 'Bullish' ? { bg: 'var(--buy-soft)', ink: 'var(--buy-ink)' } : sn === 'Cautious' ? { bg: 'var(--wait-soft)', ink: 'var(--wait-ink)' } : { bg: 'var(--accent-soft)', ink: 'var(--accent-ink)' };\n\n      function setBtnBusy(el, busy, busyLabel) {\n        if (!el) return;\n        if (busy) {\n          if (!el.dataset.origHtml) el.dataset.origHtml = el.innerHTML;\n          el.disabled = true;\n          el.style.opacity = '0.78';\n          el.innerHTML = `<span class=\"btn-spinner\"></span><span>${busyLabel || 'Working...'}</span>`;\n        } else {\n          el.disabled = false;\n          el.style.opacity = '';\n          if (el.dataset.origHtml) {\n            el.innerHTML = el.dataset.origHtml;\n            delete el.dataset.origHtml;\n          }\n        }\n      }\n\n      function sourceMeta(src) {\n        const k = String(src || 'sample').toLowerCase();\n        if (k === 'yahoo') return { label: 'Yahoo', bg: 'var(--buy-soft)', ink: 'var(--buy-ink)' };\n        if (k === 'csv' || k === 'autofetch') return { label: 'CSV', bg: 'var(--wait-soft)', ink: 'var(--wait-ink)' };\n        if (k === 'custom') return { label: 'Custom', bg: 'var(--intel-soft)', ink: 'var(--intel-ink)' };\n        if (k === 'directory') return { label: 'Dir', bg: 'var(--surface-2)', ink: 'var(--subtext)' };\n        return { label: 'Sample', bg: 'var(--surface-2)', ink: 'var(--subtext)' };\n      }\n\n      let autoSyncTimer = null;\n      let autoSyncActive = false;\n\n      function updateSyncBadge(syncState) {\n        const badge = document.getElementById('syncProgressBadge');\n        const bar = document.getElementById('liveSyncBar');\n        const dot = document.getElementById('liveSyncDot');\n        const txt = document.getElementById('liveSyncText');\n        const meta = document.getElementById('liveSyncMeta');\n        const fill = document.getElementById('liveSyncFill');\n        const shimmer = document.getElementById('liveSyncShimmer');\n\n        const st = syncState || {};\n        const tot = Number(st.total || stocks.length || 0);\n        const cur = Number(st.cursor || 0);\n        const end = Number(st.batch_end || 0);\n        const shown = end > 0 ? end : cur;\n        const pct = tot > 0 ? Math.min(100, Math.round((shown / tot) * 100)) : 0;\n        const isRunning = Boolean(st.running || autoSyncActive);\n\n        if (badge) {\n          if (isRunning) {\n            badge.classList.remove('hidden');\n            badge.textContent = tot > 0 ? `Syncing ${shown}/${tot}` : 'Syncing...';\n          } else if (st.last_at) {\n            badge.classList.remove('hidden');\n            badge.textContent = `Synced ${shown || tot}/${tot}`;\n          } else {\n            badge.classList.add('hidden');\n          }\n        }\n\n        if (bar) {\n          if (isRunning || st.last_at || tot > 0) {\n            bar.classList.remove('hidden');\n            if (isRunning) {\n              if (dot) dot.style.backgroundColor = 'var(--brand)';\n              if (txt) txt.textContent = `Syncing .KL prices (${pct}%)...`;\n              if (meta) meta.textContent = `${shown}/${tot}`;\n              if (fill) fill.style.width = `${Math.max(8, pct)}%`;\n              if (shimmer) shimmer.classList.remove('hidden');\n            } else if (st.last_at) {\n              if (dot) dot.style.backgroundColor = 'var(--buy)';\n              if (txt) txt.textContent = `Last sync: ${st.last_at}`;\n              if (meta) meta.textContent = `${shown || tot}/${tot}`;\n              if (fill) fill.style.width = `${Math.max(pct, 100 * (shown === 0 && end >= tot ? 1 : 0))}%`;\n              if (shimmer) shimmer.classList.add('hidden');\n            } else {\n              if (dot) dot.style.backgroundColor = 'var(--wait)';\n              if (txt) txt.textContent = 'Ready — tap sync icon to pull live .KL quotes';\n              if (meta) meta.textContent = `0/${tot}`;\n              if (fill) fill.style.width = '0%';\n              if (shimmer) shimmer.classList.add('hidden');\n            }\n          } else {\n            bar.classList.add('hidden');\n          }\n        }\n      }\n\n      async function pollAutoSyncUntilDone(manualTrigger = false) {\n        if (autoSyncTimer) { clearInterval(autoSyncTimer); autoSyncTimer = null; }\n        autoSyncActive = true;\n        let rounds = 0;\n        const maxRounds = 45;\n        autoSyncTimer = setInterval(async () => {\n          rounds += 1;\n          try {\n            const sr = await fetch('/api/sync/status');\n            const st = await sr.json();\n            updateSyncBadge(st);\n            if (!st.running) {\n              const tot = Number(st.total || stocks.length || 0);\n              const doneFullCycle = tot > 0 && Number(st.cursor || 0) === 0 && Number(st.batch_end || 0) >= tot;\n              await loadFromBackend(false);\n              setLogoSyncState(true, `Batch ${st.batch_end || st.cursor}/${tot} updated`);\n              if (doneFullCycle || rounds >= maxRounds) {\n                clearInterval(autoSyncTimer); autoSyncTimer = null; autoSyncActive = false;\n                setLogoSyncState(false);\n                updateSyncBadge(st);\n                if (manualTrigger) showToast(`Auto-sync complete (${tot} counters)`);\n              } else {\n                await fetch('/api/sync?batch_size=80', { method: 'POST' });\n              }\n            }\n          } catch {\n            clearInterval(autoSyncTimer); autoSyncTimer = null; autoSyncActive = false; setLogoSyncState(false);\n          }\n        }, 2600);\n      }\n\n      async function loadFromBackend(allowAutoStart = true) {\n        let syncInfo = null;\n        try {\n          const res = await fetch('/api/screener');\n          const data = await res.json();\n          if (Array.isArray(data.stocks) && data.stocks.length) {\n            stocks = data.stocks;\n            const validSet = new Set(stocks.map(x => String(x.ticker || '').toUpperCase()));\n            const pruned = watchlist.filter(t => validSet.has(String(t || '').toUpperCase()));\n            if (pruned.length !== watchlist.length) {\n              watchlist = pruned;\n              saveLocal();\n            }\n          }\n          if (data.model) model = data.model;\n          if (Array.isArray(data.stocks) && data.stocks.length && pfPaper && pfPaper.positions) {\n            const pMap = {};\n            data.stocks.forEach(x => { if (Number(x.price) > 0) pMap[String(x.ticker || '').toUpperCase()] = Number(x.price); });\n            let pChanged = false;\n            Object.values(pfPaper.positions).forEach(pos => {\n              const lp = pMap[String(pos.ticker || '').toUpperCase()];\n              if (lp && Number(pos.currPrice) !== lp) { pos.currPrice = lp; pChanged = true; }\n            });\n            if (pChanged) persistPaperTrade();\n          }\n          syncInfo = data.sync || null;\n          const liveCnt = stocks.filter(s => s.source === 'yahoo').length;\n          document.getElementById('klciBadge').textContent = liveCnt > 0 ? `Live Yahoo • ${liveCnt}/${stocks.length}` : `Bursa • ${stocks.length} Counters`;\n          updateSyncBadge(syncInfo);\n        } catch (e) {\n          showToast('Offline / server error');\n        }\n        renderChrome(); renderHero(); renderCategories(); renderStocks();\n        if (activeTab === 'intel') renderIntel();\n        if (activeTab === 'watchlist') { renderWatchlist(); renderPortfolioBuilder(); }\n        loadTgConfig();\n        const hasCachedPrices = stocks.some(s => Number(s.price) > 0);\n        if (allowAutoStart && stocks.length > 0 && !hasCachedPrices && !autoSyncActive && (!syncInfo || !syncInfo.last_at)) {\n          try {\n            const sr = await fetch('/api/sync?batch_size=80', { method: 'POST' });\n            const sd = await sr.json();\n            if (sd.status === 'started' || sd.status === 'running') {\n              pollAutoSyncUntilDone(false);\n            }\n          } catch {}\n        }\n      }\n\n      function setLogoSyncState(active, subText = '') {\n        const hLogo = document.getElementById('headerLogoWrap');\n        const ov = document.getElementById('syncOverlay');\n        const ovSub = document.getElementById('syncOverlaySub');\n        if (hLogo) {\n          hLogo.classList.toggle('is-syncing', Boolean(active));\n          if (!active) {\n            hLogo.classList.remove('is-pop');\n            void hLogo.offsetWidth;\n            hLogo.classList.add('is-pop');\n          }\n        }\n        if (ov) ov.classList.toggle('hidden', !active);\n        if (ovSub && subText) ovSub.textContent = subText;\n      }\n\n      async function syncLivePrices() {\n        const svg = document.getElementById('headerSyncSvg');\n        svg.classList.remove('spin-once'); void svg.offsetWidth; svg.classList.add('spin-once');\n        setLogoSyncState(true, 'Starting .KL batch sync...');\n        showToast('Auto-syncing all .KL prices in batches...');\n        try {\n          const res = await fetch('/api/sync?batch_size=80', { method: 'POST' });\n          const d = await res.json();\n          updateSyncBadge(d.sync);\n          pollAutoSyncUntilDone(true);\n        } catch {\n          setLogoSyncState(false);\n          showToast('Sync failed', true);\n        }\n      }\n\n      async function autoFetchStocks() {\n        showToast('Auto-fetching full Bursa list...');\n        try {\n          const res = await fetch('/api/autofetch', { method: 'POST' });\n          const d = await readJsonSafe(res);\n          if (!res.ok) {\n            showToast(d.detail || 'Auto-fetch failed', true);\n            return;\n          }\n          await hydratePaperTrade().then(() => loadFromBackend());\n          showToast(`Loaded ${d.count || 0} Bursa counters (${d.source || 'API'}) — batch sync running`);\n        } catch {\n          showToast('Auto-fetch connection error');\n        }\n      }\n\n      let tgConfig = {\n        has_token: false, token_masked: '', token_source: 'none',\n        has_chat_id: false, chat_id_masked: '', has_pin: false,\n        enabled: true,\n        lang: 'en',\n        slots: { pre: true, mid: false, post: true, news: true },\n        times: { pre: '08:30', mid: '12:45', post: '17:30', news: '08:30' },\n        last_sent: {}, scheduler_alive: false, volume_persistent: false\n      };\n\n      function fmt12(hhmm) {\n        if (!hhmm || !hhmm.includes(':')) return hhmm || '08:30';\n        const [hs, ms] = hhmm.split(':');\n        let h = parseInt(hs, 10);\n        const ap = h >= 12 ? 'PM' : 'AM';\n        h = h % 12 || 12;\n        return `${h}:${ms} ${ap}`;\n      }\n\n      function applyTgConfigUI() {\n        const c = tgConfig || {};\n        const sl = c.slots || {};\n        const tm = c.times || {};\n\n        // Modal inputs (never overwrite PIN or Token password boxes)\n        const mEn = document.getElementById('tgMasterEnabled');\n        if (mEn) mEn.checked = Boolean(c.enabled);\n        ['pre', 'mid', 'post', 'news'].forEach(k => {\n          const cap = k[0].toUpperCase() + k.slice(1);\n          const cb = document.getElementById('tgSlot' + cap);\n          const ti = document.getElementById('tgTime' + cap);\n          if (cb) cb.checked = Boolean(sl[k]);\n          if (ti && tm[k]) ti.value = tm[k];\n        });\n\n        const newsMain = document.getElementById('newsDigestToggleMain');\n        if (newsMain) newsMain.checked = Boolean(c.enabled && sl.news);\n\n        // Status badges inside modal\n        const stTok = document.getElementById('tgStatusToken');\n        if (stTok) {\n          stTok.textContent = c.has_token ? `Token: ${c.token_masked || 'Set'} (${c.token_source})` : 'Token: Not Set';\n          stTok.style.backgroundColor = c.has_token ? 'var(--buy-soft)' : 'var(--over-soft)';\n          stTok.style.color = c.has_token ? 'var(--buy-ink)' : 'var(--over-ink)';\n        }\n        const stChat = document.getElementById('tgStatusChat');\n        if (stChat) {\n          stChat.textContent = c.has_chat_id ? `Chat: ${c.chat_id_masked || 'Set'}` : 'Chat ID: Not Set';\n          stChat.style.backgroundColor = c.has_chat_id ? 'var(--buy-soft)' : 'var(--over-soft)';\n          stChat.style.color = c.has_chat_id ? 'var(--buy-ink)' : 'var(--over-ink)';\n        }\n        const stVol = document.getElementById('tgStatusVol');\n        if (stVol) {\n          stVol.textContent = c.volume_persistent ? 'Volume: Persistent' : 'Volume: Ephemeral';\n          stVol.style.backgroundColor = c.volume_persistent ? 'var(--buy-soft)' : 'var(--wait-soft)';\n          stVol.style.color = c.volume_persistent ? 'var(--buy-ink)' : 'var(--wait-ink)';\n        }\n        const warnVol = document.getElementById('tgVolWarn');\n        if (warnVol) warnVol.classList.toggle('hidden', Boolean(c.volume_persistent));\n        if (c.last_error) setTgStatus('error', `Last scheduled alert error: ${c.last_error}`);\n\n        const pinHint = document.getElementById('tgPinHint');\n        if (pinHint) pinHint.textContent = c.has_pin ? 'PIN locked' : 'Create new PIN';\n\n        // Info tab live summary card\n        const ib = document.getElementById('infoBotPill');\n        if (ib) {\n          ib.textContent = (c.has_token && c.has_chat_id) ? `Bot: Ready (${c.token_source})` : 'Bot: Not Set';\n          ib.style.backgroundColor = (c.has_token && c.has_chat_id) ? 'var(--buy-soft)' : 'var(--over-soft)';\n          ib.style.color = (c.has_token && c.has_chat_id) ? 'var(--buy-ink)' : 'var(--over-ink)';\n        }\n        const isch = document.getElementById('infoSchedPill');\n        if (isch) {\n          const activeOn = Boolean(c.enabled && c.scheduler_alive);\n          isch.textContent = activeOn ? 'Auto-Alert: ON' : (c.enabled ? 'Auto-Alert: Standby' : 'Auto-Alert: PAUSED');\n          isch.style.backgroundColor = activeOn ? 'var(--buy-soft)' : 'var(--wait-soft)';\n          isch.style.color = activeOn ? 'var(--buy-ink)' : 'var(--wait-ink)';\n        }\n        const ivol = document.getElementById('infoVolPill');\n        if (ivol) {\n          ivol.textContent = c.volume_persistent ? 'Storage: /app/data' : 'Storage: Ephemeral';\n          ivol.style.backgroundColor = c.volume_persistent ? 'var(--buy-soft)' : 'var(--wait-soft)';\n          ivol.style.color = c.volume_persistent ? 'var(--buy-ink)' : 'var(--wait-ink)';\n        }\n        [['Pre', 'pre', 'var(--buy-ink)'], ['Mid', 'mid', 'var(--accent-ink)'], ['Post', 'post', 'var(--intel-ink)'], ['News', 'news', 'var(--wait-ink)']].forEach(([cap, k, col]) => {\n          const el = document.getElementById('infoSlot' + cap);\n          if (!el) return;\n          const on = Boolean(c.enabled && sl[k]);\n          el.textContent = `${fmt12(tm[k] || '08:30')} • ${on ? 'ON' : 'OFF'}`;\n          el.style.color = on ? col : 'var(--subtext)';\n        });\n\n        const curLang = ['en', 'bm', 'both'].includes(String(c.lang || '').toLowerCase()) ? String(c.lang).toLowerCase() : 'both';\n        const lBadge = document.getElementById('tgLangBadge');\n        if (lBadge) lBadge.textContent = curLang === 'both' ? 'EN + BM' : curLang.toUpperCase();\n        document.querySelectorAll('.tg-lang-btn').forEach(b => {\n          const on = b.dataset.tglang === curLang;\n          b.style.backgroundColor = on ? 'var(--brand)' : 'var(--surface)';\n          b.style.color = on ? '#FFFFFF' : 'var(--subtext)';\n          b.style.border = on ? '1px solid var(--brand)' : '1px solid var(--border)';\n        });\n\n        // Screener Hero strip label\n        const heroNext = document.getElementById('heroNextAlertLbl');\n        if (heroNext) {\n          const activeTimes = ['pre', 'mid', 'post', 'news'].filter(k => c.enabled && sl[k]).map(k => tm[k] || '08:30').sort();\n          heroNext.textContent = activeTimes.length ? `${fmt12(activeTimes[0])} MYT (${activeTimes.length} slot)` : 'Paused';\n        }\n      }\n\n      async function loadTgConfig() {\n        try {\n          const r = await fetch('/api/telegram/config', { cache: 'no-store' });\n          if (r.ok) {\n            tgConfig = await r.json();\n            applyTgConfigUI();\n          }\n        } catch {}\n      }\n\n      async function readJsonSafe(res) {\n        const txt = await res.text();\n        try { return JSON.parse(txt); }\n        catch { return { detail: txt ? txt.slice(0, 180) : `HTTP ${res.status}` }; }\n      }\n\n      function setTgStatus(kind, msg) {\n        const box = document.getElementById('tgInlineStatus');\n        if (!box) return;\n        if (!msg) { box.classList.add('hidden'); box.textContent = ''; return; }\n        box.classList.remove('hidden');\n        box.textContent = msg;\n        if (kind === 'ok') {\n          box.style.backgroundColor = 'var(--buy-soft)';\n          box.style.color = 'var(--buy-ink)';\n          box.style.border = '1px solid rgba(16,185,129,0.28)';\n        } else if (kind === 'warn') {\n          box.style.backgroundColor = 'var(--wait-soft)';\n          box.style.color = 'var(--wait-ink)';\n          box.style.border = '1px solid rgba(217,119,6,0.28)';\n        } else {\n          box.style.backgroundColor = 'var(--over-soft)';\n          box.style.color = 'var(--over-ink)';\n          box.style.border = '1px solid rgba(225,29,72,0.28)';\n        }\n      }\n\n      async function saveTgConfig() {\n        const tokVal = ((document.getElementById('tgInToken')?.value || '') || ('')).trim();\n        const chatVal = ((document.getElementById('tgInChatId')?.value || '') || ('')).trim();\n        const payload = {\n          bot_token: tokVal,\n          chat_id: chatVal,\n          enabled: document.getElementById('tgMasterEnabled')?.checked ?? true,\n          lang: tgConfig?.lang || 'both',\n          slots: {\n            pre: document.getElementById('tgSlotPre')?.checked ?? true,\n            mid: document.getElementById('tgSlotMid')?.checked ?? false,\n            post: document.getElementById('tgSlotPost')?.checked ?? true,\n            news: document.getElementById('tgSlotNews')?.checked ?? true,\n          },\n          times: {\n            pre: document.getElementById('tgTimePre')?.value || '08:30',\n            mid: document.getElementById('tgTimeMid')?.value || '12:45',\n            post: document.getElementById('tgTimePost')?.value || '17:30',\n            news: document.getElementById('tgTimeNews')?.value || '08:30',\n          }\n        };\n        const sBtn1 = document.getElementById('saveTgConfigBtn');\n        const sBtn2 = document.getElementById('infoSaveTgBtn');\n        setBtnBusy(sBtn1, true, 'Saving...');\n        \n        setTgStatus('warn', 'Saving Telegram settings...');\n        showToast('Saving Telegram settings...');\n        try {\n          const r = await fetch('/api/telegram/config', {\n            method: 'POST',\n            headers: { 'Content-Type': 'application/json' },\n            body: JSON.stringify(payload)\n          });\n          const d = await readJsonSafe(r);\n          if (!r.ok) {\n            const err = d.detail || `Failed to save settings (HTTP ${r.status})`;\n            setTgStatus('error', err);\n            showToast(err, true);\n            return;\n          }\n          tgConfig = d.config || tgConfig;\n          document.getElementById('tgInToken').value = '';\n          document.getElementById('tgInChatId').value = '';\n          applyTgConfigUI();\n          const okMsg = 'Telegram settings & schedule saved.';\n          setTgStatus('ok', okMsg);\n          showToast(okMsg);\n        } catch (err) {\n          const m = `Network error while saving: ${err?.message || err}`;\n          setTgStatus('error', m);\n          showToast(m, true);\n        } finally {\n          setBtnBusy(document.getElementById('saveTgConfigBtn'), false);\n          \n        }\n      }\n\n      async function sendTestTelegram(overrideTok = '', overrideChat = '') {\n        const modalTok = (document.getElementById('tgInToken')?.value || '').trim();\n        const modalChat = (document.getElementById('tgInChatId')?.value || '').trim();\n        const infoTok = ('').trim();\n        const infoChat = ('').trim();\n        const tok = (overrideTok || modalTok || infoTok || '').trim();\n        const chat = (overrideChat || modalChat || infoChat || '').trim();\n        const infoSt = document.getElementById('infoTgStatus');\n        const tBtn1 = document.getElementById('modalSendTgBtn');\n        const tBtn2 = document.getElementById('infoSendTgBtn');\n        setBtnBusy(tBtn1, true, 'Sending...');\n        \n        setTgStatus('warn', 'Sending test alert to Telegram...');\n        if (infoSt) infoSt.textContent = 'Sending test alert...';\n        showToast('Sending test to Telegram...');\n        try {\n          if (tok || chat) {\n            const sr = await fetch('/api/telegram/config', {\n              method: 'POST',\n              headers: { 'Content-Type': 'application/json' },\n              body: JSON.stringify({ bot_token: tok, chat_id: chat, enabled: true })\n            });\n            const sd = await readJsonSafe(sr);\n            if (!sr.ok) {\n              const err = sd.detail || `Failed to save settings (HTTP ${sr.status})`;\n              setTgStatus('error', err);\n              if (infoSt) infoSt.textContent = err;\n              showToast(err, true);\n              return;\n            }\n            tgConfig = sd.config || tgConfig;\n            if (document.getElementById('tgInToken')) document.getElementById('tgInToken').value = '';\n            if (document.getElementById('tgInChatId')) document.getElementById('tgInChatId').value = '';\n            if (document.getElementById('infoTgToken')) document.getElementById('infoTgToken').value = '';\n            if (document.getElementById('infoTgChatId')) document.getElementById('infoTgChatId').value = '';\n            applyTgConfigUI();\n          }\n          const res = await fetch('/api/telegram/test', {\n            method: 'POST',\n            headers: { 'Content-Type': 'application/json' },\n            body: JSON.stringify({ bot_token: tok, chat_id: chat })\n          });\n          const d = await readJsonSafe(res);\n          if (!res.ok || !d.sent) {\n            const m = d.detail || `Telegram test failed (HTTP ${res.status})`;\n            setTgStatus('error', m);\n            if (infoSt) infoSt.textContent = m;\n            showToast(m, true);\n            return;\n          }\n          const okMsg = d.detail || 'Telegram test alert sent!';\n          setTgStatus('ok', okMsg);\n          if (infoSt) infoSt.textContent = okMsg;\n          showToast(okMsg);\n        } catch (err) {\n          const m = `Telegram test request failed: ${err?.message || err}`;\n          setTgStatus('error', m);\n          if (infoSt) infoSt.textContent = m;\n          showToast(m, true);\n        } finally {\n          setBtnBusy(document.getElementById('modalSendTgBtn'), false);\n          \n        }\n      }\n\n      async function refreshSingleQuote(ticker) {\n        if (!ticker) return;\n        showToast(`Refreshing ${ticker}...`);\n        try {\n          const res = await fetch(`/api/quote/${encodeURIComponent(ticker)}`, { method: 'POST' });\n          const d = await res.json();\n          if (d.ok && d.stock) {\n            await loadFromBackend();\n            openDetail(d.stock.ticker);\n            showToast(`${ticker}: RM${Number(d.stock.price).toFixed(2)} (RSI ${d.stock.rsi})`);\n          } else {\n            showToast(d.detail || 'Quote unavailable');\n          }\n        } catch {\n          showToast('Quote refresh failed');\n        }\n      }\n\n      function updateSession() {\n        const now = new Date();\n        const myt = new Date(now.toLocaleString('en-US', { timeZone: 'Asia/Kuala_Lumpur' }));\n        const day = myt.getDay(), mins = myt.getHours() * 60 + myt.getMinutes();\n        const wk = day >= 1 && day <= 5;\n        let lbl = 'Market Closed', col = '#94A3B8';\n        if (wk && mins >= 510 && mins < 540) { lbl = 'Pre-Market • 9:00 AM'; col = 'var(--wait)'; }\n        else if (wk && ((mins >= 540 && mins < 750) || (mins >= 870 && mins < 1020))) { lbl = 'Market Open'; col = 'var(--buy)'; }\n        else if (wk && mins >= 750 && mins < 870) { lbl = 'Midday Break'; col = 'var(--accent)'; }\n        else if (wk && mins >= 1020 && mins < 1080) { lbl = 'Post-Market'; col = 'var(--brand)'; }\n        document.getElementById('sessionLabel').textContent = lbl;\n        document.getElementById('sessionDot').style.backgroundColor = col;\n      }\n\n\n      function guessDomainClient(s) {\n        if (s && s.domain) return String(s.domain).trim();\n        const raw = String(s?.name || '').toLowerCase()\n          .replace(/\\b(berhad|bhd|sdn|sendirian|group|holdings|holding|malaysia|industries|industrial|corporation|corp|resources|enterprises|technologies|technology|solutions|services|properties|property|plantation|plantations|bank|banking|finance|financial|reit)\\b/g, ' ')\n          .replace(/[^a-z0-9 ]+/g, ' ').trim();\n        const parts = raw.split(/\\s+/).filter(w => w.length >= 3);\n        if (!parts.length) return '';\n        const slug = parts.length > 1 ? (parts[0] + parts[1]) : parts[0];\n        return slug.length >= 3 ? `${slug}.com.my` : '';\n      }\n\n      function avatarHTML(s, sizeCls) {\n        const cls = sizeCls || 'w-10 h-10 rounded-xl';\n        const rawLogo = String(s.logo || s.ticker || 'KL').replace('.KL', '').trim();\n        const label = /^\\d+$/.test(rawLogo) ? String(s.name || rawLogo).replace(/[^A-Za-z]/g, '').slice(0, 2).toUpperCase() || rawLogo.slice(0, 2) : rawLogo.slice(0, 2).toUpperCase();\n        const dom = guessDomainClient(s);\n        if (!dom) {\n          return `<div class=\"${cls} relative flex items-center justify-center font-bold text-xs shrink-0 shadow-sm overflow-hidden\" style=\"background-color:${s.bg}; color:${s.fg};\">\n            <span>${label}</span>\n            <img src=\"/logo.png\" alt=\"${s.ticker}\" loading=\"lazy\" class=\"absolute inset-0 w-full h-full object-contain p-1.5 bg-white opacity-90\" onerror=\"this.remove()\" />\n          </div>`;\n        }\n        const clearbit = `https://logo.clearbit.com/${encodeURIComponent(dom)}`;\n        const googleFav = `https://www.google.com/s2/favicons?domain=${encodeURIComponent(dom)}&sz=128`;\n        const onErr = `if(!this.dataset.f1){this.dataset.f1='1';this.src='${googleFav}';}else if(!this.dataset.f2){this.dataset.f2='1';this.src='/logo.png';}else{this.remove();}`;\n        return `<div class=\"${cls} relative flex items-center justify-center font-bold text-xs shrink-0 shadow-sm overflow-hidden\" style=\"background-color:${s.bg}; color:${s.fg};\">\n          <span>${label}</span>\n          <img src=\"${clearbit}\" alt=\"${s.ticker}\" loading=\"lazy\" class=\"absolute inset-0 w-full h-full object-contain p-1.5 bg-white\" onerror=\"${onErr}\" />\n        </div>`;\n      }\n\n      function sparkSVG(pts, st) {\n        const arr = (Array.isArray(pts) && pts.length >= 2) ? pts : [1, 1];\n        const min = Math.min(...arr), max = Math.max(...arr), rng = max - min || 1;\n        const w = 60, h = 22;\n        const poly = arr.map((v, i) => `${((i / (arr.length - 1)) * w).toFixed(1)},${(h - 3 - ((v - min) / rng) * (h - 6)).toFixed(1)}`).join(' ');\n        const col = st === 'BUY ZONE' ? '#10B981' : st === 'PULLBACK' ? '#F59E0B' : '#F43F5E';\n        return `<svg viewBox=\"0 0 ${w} ${h}\" class=\"w-[60px] h-[22px] shrink-0 overflow-visible\"><polyline fill=\"none\" stroke=\"${col}\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\" points=\"${poly}\"/></svg>`;\n      }\n\n      function rangeBarHTML(s) {\n        const span = Math.max(s.fairHigh - s.fairLow, s.fairLow * 0.14 || 0.2);\n        const minS = s.fairLow - span * 0.55, maxS = s.fairHigh + span * 0.55, tot = maxS - minS || 1;\n        const cl = v => Math.max(4, Math.min(96, v));\n        const zL = cl(((s.fairLow - minS) / tot) * 100), zR = cl(((s.fairHigh - minS) / tot) * 100), dot = cl(((s.price - minS) / tot) * 100);\n        const st = statusMeta(s.status);\n        return `<div class=\"relative h-3 flex items-center\"><div class=\"w-full h-1.5 rounded-full\" style=\"background-color: var(--surface-3);\"></div><div class=\"absolute h-1.5 rounded-full\" style=\"left:${zL}%; width:${Math.max(12, zR - zL)}%; background-color: var(--buy); opacity: 0.35;\"></div><div class=\"absolute top-1/2 -translate-y-1/2 -translate-x-1/2 w-2.5 h-2.5 rounded-full border-2\" style=\"left:${dot}%; background-color:${st.dot}; border-color: var(--surface);\"></div></div>`;\n      }\n\n      function renderTheme(mode) {\n        const dark = mode === 'dark';\n        document.documentElement.classList.toggle('dark', dark);\n        document.getElementById('iconSun').classList.toggle('hidden', !dark);\n        document.getElementById('iconMoon').classList.toggle('hidden', dark);\n        document.getElementById('metaThemeColor').setAttribute('content', dark ? '#0D0B0C' : '#F8F7F6');\n        try { localStorage.setItem(LS_THEME, mode); } catch {}\n      }\n\n      function renderChrome() {\n        const idx = Math.max(0, TAB_ORDER.indexOf(activeTab));\n        document.getElementById('navSlider').style.transform = `translateX(${idx * 100}%)`;\n        document.querySelectorAll('.nav-btn').forEach(b => b.classList.toggle('is-active', b.dataset.tab === activeTab));\n\n        const chip = document.getElementById('shariahToggleBtn');\n        chip.classList.toggle('is-active', shariahOnly);\n        document.getElementById('shariahIconOff').classList.toggle('hidden', shariahOnly);\n        document.getElementById('shariahIconOn').classList.toggle('hidden', !shariahOnly);\n        document.getElementById('shariahChipLbl').textContent = shariahOnly ? 'SHARIAH' : 'ALL';\n\n        document.querySelectorAll('.view-btn').forEach(b => {\n          const on = b.dataset.view === viewMode;\n          b.style.backgroundColor = on ? 'var(--surface-2)' : 'transparent';\n          b.style.color = on ? 'var(--text)' : 'var(--subtext)';\n        });\n\n        const watchPool = getPool().filter(s => watchlist.includes(s.ticker));\n        const watchCnt = watchPool.length;\n        const badge = document.getElementById('navWatchCount');\n        if (badge) {\n          badge.textContent = watchCnt;\n          badge.classList.toggle('hidden', watchCnt === 0);\n        }\n      }\n\n      function renderHero() {\n        updateSession();\n        const pool = getPool(), tot = pool.length || 1;\n        const buy = pool.filter(s => s.status === 'BUY ZONE').length;\n        const wait = pool.filter(s => s.status === 'PULLBACK').length;\n        const over = pool.filter(s => s.status === 'OVERVALUED').length;\n        document.getElementById('cntBuy').textContent = buy;\n        document.getElementById('cntWait').textContent = wait;\n        document.getElementById('cntOver').textContent = over;\n        document.getElementById('barBuy').style.width = `${Math.round((buy / tot) * 100)}%`;\n        document.getElementById('barWait').style.width = `${Math.round((wait / tot) * 100)}%`;\n        document.getElementById('barOver').style.width = `${Math.round((over / tot) * 100)}%`;\n\n        document.querySelectorAll('.status-seg').forEach(b => {\n          const on = b.dataset.statusFilter === activeStatus;\n          b.style.borderColor = on ? 'var(--accent)' : 'transparent';\n          b.style.backgroundColor = on ? 'var(--surface)' : 'var(--surface-2)';\n        });\n\n        const top = [...pool].filter(s => s.status === 'BUY ZONE').sort((a, b) => b.conv - a.conv)[0] || [...pool].sort((a, b) => b.conv - a.conv)[0];\n        if (top) {\n          topRadarTicker = top.ticker;\n          const up = calcUpside(top);\n          const lEl = document.getElementById('topRadarLogo');\n          lEl.style.backgroundColor = top.bg; lEl.style.color = top.fg;\n          lEl.className = 'w-9 h-9 rounded-xl relative flex items-center justify-center font-bold text-xs shrink-0 shadow-sm overflow-hidden';\n          lEl.innerHTML = top.domain\n            ? `<span>${top.logo}</span><img src=\"https://www.google.com/s2/favicons?domain=${encodeURIComponent(top.domain)}&sz=128\" alt=\"${top.ticker}\" class=\"absolute inset-0 w-full h-full object-contain p-1 bg-white\" onerror=\"this.remove()\" />`\n            : top.logo;\n          const bEl = document.getElementById('topRadarBadge');\n          if (top.shariah) {\n            bEl.innerHTML = `<svg class=\"w-3 h-3 inline-block\" viewBox=\"0 0 24 24\" fill=\"currentColor\"><path d=\"M17.5 14.4A6.5 6.5 0 0 1 9.6 6.5c0-1 .2-1.9.6-2.8a.6.6 0 0 0-.7-.8A9 9 0 1 0 21.1 14.5a.6.6 0 0 0-.8-.7c-.9.4-1.8.6-2.8.6Z\"/></svg>`;\n            bEl.style.backgroundColor = 'var(--buy-soft)';\n            bEl.style.color = 'var(--buy-ink)';\n            bEl.classList.remove('hidden');\n          } else {\n            bEl.innerHTML = '';\n            bEl.classList.add('hidden');\n          }\n          document.getElementById('topRadarTitle').textContent = `${top.ticker} • RM${Number(top.price).toFixed(2)}`;\n          document.getElementById('topRadarConv').textContent = `${top.conv}%`;\n          document.getElementById('topRadarUpside').textContent = `${up >= 0 ? '+' : ''}${up.toFixed(1)}%`;\n          document.getElementById('topRadarUpside').style.color = up >= 0 ? 'var(--buy-ink)' : 'var(--over-ink)';\n        }\n      }\n\n      function renderCategories() {\n        const cats = ['All', ...Array.from(new Set(stocks.map(s => s.category).filter(Boolean)))];\n        const el = document.getElementById('categoryChips');\n        el.innerHTML = cats.map(cat => `<button type=\"button\" data-cat=\"${cat}\" class=\"shrink-0 px-3 py-1.5 rounded-full text-[11px] font-semibold transition-all active:scale-95\" style=\"background-color:${cat === activeCat ? 'var(--nav-pill)' : 'var(--surface)'}; color:${cat === activeCat ? '#FFFFFF' : 'var(--subtext)'}; border: 1px solid var(--border);\">${cat}</button>`).join('');\n        el.querySelectorAll('button[data-cat]').forEach(b => b.addEventListener('click', () => { activeCat = b.dataset.cat; renderCategories(); renderStocks(); }));\n\n        const gEl = document.getElementById('groupChips');\n        if (gEl) {\n          gEl.innerHTML = STYLE_GROUPS.map(grp => `<button type=\"button\" data-grp=\"${grp}\" class=\"shrink-0 px-2.5 py-1 rounded-full text-[10px] font-bold transition-all active:scale-95\" style=\"background-color:${grp === activeGroup ? '#111827' : 'var(--surface-2)'}; color:${grp === activeGroup ? '#FFFFFF' : 'var(--subtext)'}; border: 1px solid var(--border);\">${grp === 'All' ? 'Group: All' : grp}</button>`).join('');\n          gEl.querySelectorAll('button[data-grp]').forEach(b => b.addEventListener('click', () => { activeGroup = b.dataset.grp; renderCategories(); renderStocks(); }));\n        }\n      }\n\n      function stockCardHTML(s, i, isGrid) {\n        const st = statusMeta(s.status), fav = watchlist.includes(s.ticker);\n        const chgCol = s.changePct >= 0 ? 'var(--buy-ink)' : 'var(--over-ink)';\n        const sc = s.shariah ? `<span class=\"inline-flex items-center px-1.5 py-0.5 rounded leading-none\" style=\"background-color: var(--buy-soft); color: var(--buy-ink);\" title=\"Shariah\"><svg class=\"w-3 h-3\" viewBox=\"0 0 24 24\" fill=\"currentColor\"><path d=\"M17.5 14.4A6.5 6.5 0 0 1 9.6 6.5c0-1 .2-1.9.6-2.8a.6.6 0 0 0-.7-.8A9 9 0 1 0 21.1 14.5a.6.6 0 0 0-.8-.7c-.9.4-1.8.6-2.8.6Z\"/></svg></span>` : '';\n        const star = `<button type=\"button\" data-fav=\"${s.ticker}\" aria-label=\"Bookmark\" class=\"w-7 h-7 rounded-lg flex items-center justify-center shrink-0 transition-transform active:scale-75\" style=\"color:${fav ? '#F59E0B' : 'var(--subtext)'};\"><svg class=\"w-4 h-4\" viewBox=\"0 0 24 24\" fill=\"${fav ? 'currentColor' : 'none'}\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"m19 21-7-4-7 4V5a2 2 0 0 1 2-2h10a2 2 0 0 1 2 2v16z\"/></svg></button>`;\n\n        if (isGrid) {\n          return `<article data-open=\"${s.ticker}\" class=\"bp-card bp-card-tap card-in rounded-2xl p-3 cursor-pointer flex flex-col gap-2\" style=\"animation-delay:${Math.min(i * 18, 180)}ms;\">\n            <div class=\"flex items-center justify-between\">${avatarHTML(s, 'w-9 h-9 rounded-xl')}${star}</div>\n            <div><div class=\"flex items-center gap-1 flex-wrap\"><span class=\"font-mono-num text-xs font-bold truncate\">${s.ticker.replace('.KL', '')}</span>${sc}<span class=\"px-1 py-0.5 rounded text-[8px] font-bold uppercase\" style=\"background-color:${sourceMeta(s.source).bg}; color:${sourceMeta(s.source).ink};\">${sourceMeta(s.source).label}</span></div><p class=\"text-[10px] truncate\" style=\"color: var(--subtext);\">AI ${s.conv}% • RSI ${s.rsi}</p></div>\n            <div class=\"flex items-end justify-between\"><span class=\"font-mono-num text-sm font-bold\">RM${Number(s.price).toFixed(2)}</span><span class=\"font-mono-num text-[10px] font-bold\" style=\"color:${chgCol};\">${s.changePct >= 0 ? '+' : ''}${Number(s.changePct).toFixed(1)}%</span></div>\n            ${rangeBarHTML(s)}\n          </article>`;\n        }\n\n        return `<article data-open=\"${s.ticker}\" class=\"bp-card bp-card-tap card-in rounded-2xl p-3.5 cursor-pointer flex flex-col gap-2.5\" style=\"animation-delay:${Math.min(i * 18, 180)}ms;\">\n          <div class=\"flex items-center justify-between gap-2\">\n            <div class=\"flex items-center gap-2.5 min-w-0\">\n              ${avatarHTML(s, 'w-10 h-10 rounded-xl')}\n              <div class=\"min-w-0\">\n                <div class=\"flex items-center gap-1.5 flex-wrap\"><h3 class=\"font-mono-num text-xs font-bold truncate\">${s.ticker}</h3>${sc}<span class=\"px-1.5 py-0.5 rounded text-[9px] font-mono-num font-bold\" style=\"background-color: var(--intel-soft); color: var(--intel-ink);\">${s.conv}%</span>${s.riskExcluded ? `<span class=\"px-1.5 py-0.5 rounded text-[8px] font-bold uppercase\" style=\"background-color: var(--over-soft); color: var(--over-ink);\">${s.riskFlag || 'RISK'}</span>` : ''}<span class=\"px-1.5 py-0.5 rounded text-[8px] font-bold uppercase\" style=\"background-color:${sourceMeta(s.source).bg}; color:${sourceMeta(s.source).ink};\">${sourceMeta(s.source).label}</span></div>\n                <p class=\"text-[11px] truncate mt-0.5\" style=\"color: var(--subtext);\">${s.name} • ${s.styleGroup || 'Value'} • RSI ${s.rsi}</p>\n              </div>\n            </div>\n            <div class=\"flex items-center gap-1 shrink-0\">\n              <div class=\"text-right\"><p class=\"font-mono-num text-sm font-bold leading-none\">RM${Number(s.price).toFixed(2)}</p><p class=\"font-mono-num text-[10px] font-bold mt-1\" style=\"color:${chgCol};\">${s.changePct >= 0 ? '+' : ''}${Number(s.changePct).toFixed(1)}%</p></div>\n              ${star}\n            </div>\n          </div>\n          <div class=\"flex items-center gap-3\">\n            <div class=\"flex-1\">${rangeBarHTML(s)}<div class=\"flex justify-between font-mono-num text-[9px] mt-0.5\" style=\"color: var(--subtext);\"><span>RM${Number(s.fairLow).toFixed(2)}</span><span style=\"color:${st.ink}; font-family: Inter, sans-serif; font-weight: 700;\">${s.status}</span><span>RM${Number(s.fairHigh).toFixed(2)}</span></div></div>\n            ${sparkSVG(s.spark, s.status)}\n          </div>\n        </article>`;\n      }\n\n      function bindStockCards(el) {\n        el.querySelectorAll('article[data-open]').forEach(c => c.addEventListener('click', e => { if (!e.target.closest('button[data-fav]')) openDetail(c.dataset.open); }));\n        el.querySelectorAll('button[data-fav]').forEach(b => b.addEventListener('click', e => { e.stopPropagation(); toggleWatchlist(b.dataset.fav); }));\n      }\n\n      function renderStocks() {\n        const q = searchQuery.trim().toLowerCase();\n        const list = getPool().filter(s => (activeCat === 'All' || s.category === activeCat) && (activeGroup === 'All' || s.styleGroup === activeGroup) && (activeStatus === 'ALL' || s.status === activeStatus) && (!q || s.ticker.toLowerCase().includes(q) || (s.code || '').toLowerCase().includes(q) || s.name.toLowerCase().includes(q) || s.category.toLowerCase().includes(q) || (s.styleGroup || '').toLowerCase().includes(q)));\n        document.getElementById('listCountLbl').textContent = list.length;\n        document.getElementById('clearStatusBtn').classList.toggle('hidden', activeStatus === 'ALL');\n        const el = document.getElementById('stockContainer'), empty = document.getElementById('screenerEmpty');\n        if (!list.length) { el.innerHTML = ''; empty.classList.remove('hidden'); return; }\n        empty.classList.add('hidden');\n        const grid = viewMode === 'grid';\n        el.className = grid ? 'grid grid-cols-2 gap-2.5' : 'space-y-2.5';\n        el.innerHTML = list.slice(0, 120).map((s, i) => stockCardHTML(s, i, grid)).join('');\n        bindStockCards(el);\n      }\n\n      function renderNews() {\n        const cEl = document.getElementById('newsCategoryChips');\n        cEl.innerHTML = NEWS_CATS.map(c => `<button type=\"button\" data-ncat=\"${c}\" class=\"shrink-0 px-3 py-1.5 rounded-full text-[11px] font-semibold transition-all\" style=\"background-color:${c === activeNewsCat ? 'var(--nav-pill)' : 'var(--surface)'}; color:${c === activeNewsCat ? '#FFFFFF' : 'var(--subtext)'}; border: 1px solid var(--border);\">${c}</button>`).join('');\n        cEl.querySelectorAll('button[data-ncat]').forEach(b => b.addEventListener('click', () => { activeNewsCat = b.dataset.ncat; renderNews(); }));\n\n        const list = activeNewsCat === 'All' ? NEWS_ITEMS : NEWS_ITEMS.filter(n => n.category === activeNewsCat);\n        const fEl = document.getElementById('newsContainer');\n        fEl.innerHTML = list.map((n, i) => {\n          const sm = sentMeta(n.sentiment);\n          const isSaved = savedNews.includes(n.id);\n          return `<article data-nid=\"${n.id}\" class=\"bp-card bp-card-tap card-in rounded-2xl p-3.5 cursor-pointer space-y-2\" style=\"animation-delay:${Math.min(i * 20, 160)}ms;\">\n            <div class=\"flex items-start justify-between gap-2\">\n              <div class=\"flex items-center gap-1.5\"><span class=\"px-2 py-0.5 rounded-md text-[9px] font-bold\" style=\"background-color:${sm.bg}; color:${sm.ink};\">${n.sentiment}</span><span class=\"px-2 py-0.5 rounded-md text-[9px] font-semibold\" style=\"background-color: var(--surface-2); color: var(--subtext);\">${n.category}</span></div>\n              <button type=\"button\" data-nsave=\"${n.id}\" aria-label=\"Bookmark article\" class=\"w-7 h-7 rounded-lg flex items-center justify-center shrink-0 transition-transform active:scale-75\" style=\"color:${isSaved ? '#F59E0B' : 'var(--subtext)'};\"><svg class=\"w-4 h-4\" viewBox=\"0 0 24 24\" fill=\"${isSaved ? 'currentColor' : 'none'}\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"m19 21-7-4-7 4V5a2 2 0 0 1 2-2h10a2 2 0 0 1 2 2v16z\"/></svg></button>\n            </div>\n            <h3 class=\"text-[13px] font-bold leading-snug\">${n.headline}</h3>\n            <p class=\"text-[11px] leading-relaxed\" style=\"color: var(--subtext);\">${n.summary}</p>\n            <div class=\"flex items-center justify-between gap-2 pt-0.5\">\n              <div class=\"flex items-center gap-1 flex-wrap\">${n.tickers.map(t => `<button type=\"button\" data-nt=\"${t}\" class=\"px-2 py-0.5 rounded-md font-mono-num text-[10px] font-bold\" style=\"background-color: var(--surface-2); color: var(--accent-ink);\">${t.replace('.KL', '')}</button>`).join('')}</div>\n              <span class=\"text-[9px] font-medium shrink-0\" style=\"color: var(--subtext);\">${n.source}</span>\n            </div>\n          </article>`;\n        }).join('');\n        fEl.querySelectorAll('article[data-nid]').forEach(c => c.addEventListener('click', e => { if (!e.target.closest('button[data-nt]') && !e.target.closest('button[data-nsave]')) openNews(c.dataset.nid); }));\n        fEl.querySelectorAll('button[data-nt]').forEach(b => b.addEventListener('click', e => { e.stopPropagation(); openDetail(b.dataset.nt); }));\n        fEl.querySelectorAll('button[data-nsave]').forEach(b => b.addEventListener('click', e => {\n          e.stopPropagation();\n          const id = b.dataset.nsave;\n          if (savedNews.includes(id)) { savedNews = savedNews.filter(x => x !== id); showToast('Article removed'); }\n          else { savedNews.push(id); showToast('Article saved'); }\n          saveLocal(); renderNews();\n        }));\n      }\n\n      function renderIntel() {\n        document.getElementById('modelTrainedLbl').textContent = `Last cycle: ${model.lastCycle}`;\n        document.getElementById('modelWinRateLbl').textContent = `${Number(model.winRate).toFixed(1)}%`;\n        document.getElementById('modelEvalLbl').textContent = model.evaluated;\n        document.getElementById('modelAvgRetLbl').textContent = `+${Number(model.avgRet).toFixed(1)}%`;\n        document.getElementById('modelOpenLbl').textContent = SIGNALS.filter(x => x.status === 'OPEN').length;\n        const aEl = document.getElementById('modelAlphaLbl');\n        if (aEl) {\n          const av = Number(model.alphaVsKlci ?? 0);\n          aEl.textContent = `${av >= 0 ? '+' : ''}${av.toFixed(1)}%`;\n          aEl.style.color = av >= 0 ? 'var(--buy-ink)' : 'var(--over-ink)';\n        }\n        const ddEl = document.getElementById('modelMaxDdLbl');\n        if (ddEl) ddEl.textContent = `${Number(model.maxDrawdown ?? 0).toFixed(1)}%`;\n\n        document.getElementById('factorWeightsContainer').innerHTML = (model.weights || []).map(w => `\n          <div class=\"space-y-1\">\n            <div class=\"flex items-center justify-between text-xs\"><span class=\"font-semibold\">${w.label}</span><div class=\"flex items-center gap-2 font-mono-num\"><span class=\"text-[10px] font-bold\" style=\"color:${w.delta >= 0 ? 'var(--buy-ink)' : 'var(--over-ink)'};\">${w.delta >= 0 ? '+' : ''}${Number(w.delta).toFixed(1)}%</span><span class=\"font-bold\">${w.weight}%</span></div></div>\n            <div class=\"w-full h-2 rounded-full overflow-hidden\" style=\"background-color: var(--surface-3);\"><div class=\"h-full rounded-full transition-all duration-500\" style=\"width:${Math.min(100, w.weight * 2.5)}%; background: linear-gradient(90deg, #D90416 0%, #FF4D5E 100%);\"></div></div>\n          </div>`).join('');\n\n        document.getElementById('catAccuracyContainer').innerHTML = (model.catAccuracy || []).map(c => `\n          <div class=\"flex items-center gap-3 text-xs\"><span class=\"w-24 font-semibold shrink-0\">${c.cat}</span><div class=\"flex-1 h-2 rounded-full overflow-hidden\" style=\"background-color: var(--surface-3);\"><div class=\"h-full rounded-full\" style=\"width:${c.rate}%; background-color:${c.rate >= 70 ? '#10B981' : '#D90416'};\"></div></div><span class=\"font-mono-num font-bold w-9 text-right\">${c.rate}%</span></div>`).join('');\n\n        document.querySelectorAll('.sig-btn').forEach(b => {\n          const on = b.dataset.sig === sigFilter;\n          b.style.backgroundColor = on ? 'var(--nav-pill)' : 'var(--surface-2)';\n          b.style.color = on ? '#FFFFFF' : 'var(--subtext)';\n        });\n\n        const list = sigFilter === 'ALL' ? SIGNALS : SIGNALS.filter(s => s.status === sigFilter);\n        const reg = model.regime || {};\n        const rLbl = document.getElementById('regimeLbl');\n        if (rLbl) rLbl.textContent = reg.regime || 'NEUTRAL / BALANCED';\n        const rMeta = document.getElementById('regimeMetaLbl');\n        if (rMeta) rMeta.textContent = `RSI ${reg.avg_rsi ?? '—'} · News ${reg.news_sentiment_avg ?? '—'}`;\n        const aSrc = document.getElementById('auditSourceBadge');\n        if (aSrc) aSrc.textContent = `Src: ${model.sourceUsed || 'baseline'} · Snaps: ${model.snapshotsLogged ?? 0}`;\n        fetch('/api/learning/audit', { cache: 'no-store' }).then(r => r.ok ? r.json() : null).then(ad => {\n          const box = document.getElementById('auditListContainer');\n          if (!box || !ad) return;\n          const rows = (ad.audit || []).slice(0, 5);\n          if (!rows.length) {\n            box.innerHTML = `<p class=\"text-[10px]\" style=\"color: var(--subtext);\">No learning cycles logged yet.</p>`;\n            return;\n          }\n          box.innerHTML = rows.map(x => `<div class=\"flex items-center justify-between gap-2 rounded-xl px-2.5 py-1.5\" style=\"background-color: var(--surface-2);\">\n            <span class=\"font-mono-num text-[10px] truncate\">${x.at} · ${x.trigger} (${x.guard || 'ok'})</span>\n            <span class=\"font-mono-num text-[10px] font-bold shrink-0\" style=\"color: var(--buy-ink);\">${Number(x.win_rate || 0).toFixed(1)}% · n=${x.samples ?? 0}</span>\n          </div>`).join('');\n        }).catch(() => {});\n\n        document.getElementById('signalListContainer').innerHTML = list.map(sig => {\n          const badge = sig.status === 'WIN' ? 'background-color: var(--buy-soft); color: var(--buy-ink);' : sig.status === 'LOSS' ? 'background-color: var(--over-soft); color: var(--over-ink);' : 'background-color: var(--accent-soft); color: var(--accent-ink);';\n          return `<div class=\"flex items-center justify-between gap-2 p-2.5 rounded-xl\" style=\"background-color: var(--surface-2);\">\n            <div class=\"flex items-center gap-2.5 min-w-0\"><div class=\"w-8 h-8 rounded-lg flex items-center justify-center font-bold text-[10px] shrink-0\" style=\"background-color:${sig.bg}; color:${sig.fg};\">${sig.logo}</div><div class=\"min-w-0\"><p class=\"font-mono-num text-xs font-bold leading-tight\">${sig.ticker}</p><p class=\"text-[10px] truncate\" style=\"color: var(--subtext);\">${sig.date} • RM${sig.entry.toFixed(2)} → RM${sig.exit.toFixed(2)}</p></div></div>\n            <div class=\"text-right shrink-0 flex flex-col items-end gap-0.5\"><span class=\"px-2 py-0.5 rounded text-[9px] font-bold\" style=\"${badge}\">${sig.status}</span><span class=\"font-mono-num text-[10px] font-bold\" style=\"color:${sig.ret > 0 ? 'var(--buy-ink)' : 'var(--over-ink)'};\">${sig.ret > 0 ? '+' : ''}${sig.ret.toFixed(1)}%</span></div>\n          </div>`;\n        }).join('');\n      }\n\n      function renderWatchlist() {\n        const list = getPool().filter(s => watchlist.includes(s.ticker));\n        document.getElementById('watchCountLbl').textContent = `${list.length} saved stock${list.length === 1 ? '' : 's'}`;\n        const el = document.getElementById('watchContainer'), empty = document.getElementById('watchEmpty');\n        if (!list.length) { el.innerHTML = ''; empty.classList.remove('hidden'); return; }\n        empty.classList.add('hidden');\n        el.innerHTML = list.map((s, i) => stockCardHTML(s, i, false)).join('');\n        bindStockCards(el);\n      }\n\n      function switchTab(next) {\n        if (next === activeTab) return;\n        const anim = TAB_ORDER.indexOf(next) > TAB_ORDER.indexOf(activeTab) ? 'tab-slide-right' : 'tab-slide-left';\n        activeTab = next;\n        TAB_ORDER.forEach(t => {\n          const p = document.getElementById(`tab-${t}`);\n          p.classList.remove('tab-slide-right', 'tab-slide-left');\n          if (t === next) { p.classList.remove('hidden'); void p.offsetWidth; p.classList.add(anim); }\n          else p.classList.add('hidden');\n        });\n        renderChrome();\n        if (next === 'news') renderNews();\n        if (next === 'intel') renderIntel();\n        if (next === 'watchlist') renderWatchlist();\n        window.scrollTo({ top: 0, behavior: 'smooth' });\n      }\n\n      function toggleWatchlist(t) {\n        if (watchlist.includes(t)) { watchlist = watchlist.filter(x => x !== t); showToast(`${t} removed`); }\n        else { watchlist.push(t); showToast(`${t} saved to Watchlist`); }\n        saveLocal(); renderChrome(); renderStocks();\n        if (activeTab === 'watchlist') { renderWatchlist(); renderPortfolioBuilder(); }\n        if (selectedTicker === t) updateDetailBtn();\n      }\n\n      function openSheet(m, b, p) {\n        document.getElementById(m).classList.remove('hidden');\n        document.body.style.overflow = 'hidden';\n        requestAnimationFrame(() => {\n          document.getElementById(b).classList.remove('opacity-0');\n          document.getElementById(p).classList.remove('translate-y-full', 'opacity-0');\n        });\n      }\n\n      function closeSheet(m, b, p) {\n        document.getElementById(b).classList.add('opacity-0');\n        document.getElementById(p).classList.add('translate-y-full', 'opacity-0');\n        document.body.style.overflow = '';\n        setTimeout(() => document.getElementById(m).classList.add('hidden'), 240);\n      }\n\n      function updateDetailBtn() {\n        const fav = watchlist.includes(selectedTicker);\n        document.getElementById('dWatchBtnLbl').textContent = fav ? 'Saved in Watchlist' : 'Save to Watchlist';\n        document.getElementById('dWatchBtn').style.backgroundColor = fav ? '#047857' : 'var(--brand)';\n      }\n\n      function openDetail(ticker) {\n        const s = stocks.find(x => x.ticker === ticker);\n        if (!s) return;\n        selectedTicker = ticker;\n        const st = statusMeta(s.status), up = calcUpside(s);\n        const l = document.getElementById('dLogo');\n        l.style.backgroundColor = s.bg; l.style.color = s.fg;\n        l.className = 'w-11 h-11 rounded-2xl relative flex items-center justify-center font-bold text-xs shrink-0 shadow-sm overflow-hidden';\n        l.innerHTML = s.domain\n          ? `<span>${s.logo}</span><img src=\"https://www.google.com/s2/favicons?domain=${encodeURIComponent(s.domain)}&sz=128\" alt=\"${s.ticker}\" class=\"absolute inset-0 w-full h-full object-contain p-1.5 bg-white\" onerror=\"this.remove()\" />`\n          : s.logo;\n        document.getElementById('dCat').textContent = s.category;\n        const sh = document.getElementById('dShariah');\n        if (s.shariah) {\n          sh.innerHTML = `<span class=\"inline-flex items-center gap-1\"><svg class=\"w-3 h-3\" viewBox=\"0 0 24 24\" fill=\"currentColor\"><path d=\"M17.5 14.4A6.5 6.5 0 0 1 9.6 6.5c0-1 .2-1.9.6-2.8a.6.6 0 0 0-.7-.8A9 9 0 1 0 21.1 14.5a.6.6 0 0 0-.8-.7c-.9.4-1.8.6-2.8.6Z\"/></svg>Shariah</span>`;\n          sh.style.backgroundColor = 'var(--buy-soft)';\n          sh.style.color = 'var(--buy-ink)';\n          sh.classList.remove('hidden');\n        } else {\n          sh.innerHTML = '';\n          sh.classList.add('hidden');\n        }\n        const stEl = document.getElementById('dStatus');\n        stEl.textContent = s.status; stEl.style.backgroundColor = st.bg; stEl.style.color = st.ink;\n        document.getElementById('dTicker').textContent = s.ticker;\n        document.getElementById('dName').textContent = s.name;\n        document.getElementById('dPrice').textContent = `RM${Number(s.price).toFixed(2)}`;\n        document.getElementById('dFair').textContent = `RM${Number(s.fairLow).toFixed(2)} – RM${Number(s.fairHigh).toFixed(2)}`;\n        document.getElementById('dRangeBar').innerHTML = rangeBarHTML(s);\n        document.getElementById('dLowLbl').textContent = `RM${Number(s.fairLow).toFixed(2)}`;\n        document.getElementById('dHighLbl').textContent = `RM${Number(s.fairHigh).toFixed(2)}`;\n        document.getElementById('dUpsideLbl').textContent = `${up >= 0 ? '+' : ''}${up.toFixed(1)}% upside`;\n        document.getElementById('dUpsideLbl').style.color = up >= 0 ? 'var(--buy-ink)' : 'var(--over-ink)';\n        document.getElementById('dConv').textContent = `${s.conv}%`;\n        document.getElementById('dPE').textContent = s.pe || '—';\n        document.getElementById('dPB').textContent = s.pb || '—';\n        document.getElementById('dYield').textContent = s.yield || '—';\n        document.getElementById('dRSI').textContent = s.rsi;\n        const briefFallback = `${s.name} (${s.category || 'Main'} • ${s.shariah ? 'Shariah' : 'Conventional'}). P/E ${s.pe || '—'}, P/B ${s.pb || '—'}, Yield ${s.yield || '—'}.`;\n        document.getElementById('dBrief').textContent = s.brief || briefFallback;\n        const dCode = document.getElementById('dCode');\n        if (dCode) dCode.textContent = s.code || s.ticker.replace('.KL', '');\n        const dStyle = document.getElementById('dStyle');\n        if (dStyle) dStyle.textContent = s.styleGroup || inferStyleGroup(s);\n        const dRsiSig = document.getElementById('dRsiSig');\n        if (dRsiSig) {\n          const rv = Number(s.rsi || 50);\n          dRsiSig.textContent = rv <= 35 ? 'Oversold' : (rv >= 70 ? 'Overbought' : 'Neutral');\n          dRsiSig.style.color = rv <= 35 ? 'var(--buy-ink)' : (rv >= 70 ? 'var(--over-ink)' : 'var(--text)');\n        }\n        const srcEl = document.getElementById('dSourceTag');\n        if (srcEl) {\n          const sm = sourceMeta(s.source);\n          srcEl.textContent = sm.label;\n          srcEl.style.backgroundColor = sm.bg;\n          srcEl.style.color = sm.ink;\n        }\n        document.getElementById('dNote').textContent = s.note || 'Bursa Malaysia counter.';\n        function renderFundamentalsPayload(f) {\n          const fUp = document.getElementById('dFundUpdated');\n          const fSum = document.getElementById('dFundSummary');\n          const smBadge = document.getElementById('dSectorModelBadge');\n          const pil = f.pillars || {};\n          const sm = f.sectorModel || pil.sectorModel || 'GENERAL';\n          if (fUp) fUp.textContent = (f.yahooSymbol ? f.yahooSymbol + ' · ' : '') + (f.updatedAt || 'Cached');\n          if (smBadge) smBadge.textContent = sm.replace('_', ' ');\n          if (fSum) fSum.textContent = f.summary || `${s.name} — ${f.sector || s.category} (${f.industry || 'Bursa Malaysia'}).`;\n\n          const pq = document.getElementById('dPilQual');\n          const pv = document.getElementById('dPilVal');\n          const pt = document.getElementById('dPilTime');\n          const pc = document.getElementById('dPilConf');\n          if (pq) { pq.textContent = pil.qualityScore != null ? `${pil.qualityScore}%${pil.peerPercentile != null ? ' (P' + pil.peerPercentile + ')' : ''}` : 'N/A'; pq.style.color = pil.qualityScore >= 70 ? 'var(--buy-ink)' : (pil.qualityScore != null && pil.qualityScore < 50 ? 'var(--over-ink)' : 'var(--text)'); }\n          if (pv) { pv.textContent = pil.valuationScore != null ? `${pil.valuationScore}%` : '—'; pv.style.color = pil.valuationScore >= 65 ? 'var(--buy-ink)' : (pil.valuationScore < 45 ? 'var(--over-ink)' : 'var(--text)'); }\n          if (pt) { pt.textContent = pil.timingScore != null ? `${pil.timingScore}%` : '—'; pt.style.color = pil.timingScore >= 65 ? 'var(--buy-ink)' : (pil.timingScore < 45 ? 'var(--over-ink)' : 'var(--text)'); }\n          if (pc) { pc.textContent = pil.dataConfidence || '—'; pc.style.color = pil.dataConfidence === 'HIGH' ? 'var(--buy-ink)' : (pil.dataConfidence === 'PARTIAL' ? 'var(--wait-ink)' : 'var(--over-ink)'); }\n\n          const setMetric = (idx, lbl, val) => {\n            const lEl = document.getElementById(`dFundLbl${idx}`);\n            const vEl = document.getElementById(`dFundVal${idx}`);\n            if (lEl) lEl.textContent = lbl;\n            if (vEl) vEl.textContent = val || '—';\n          };\n          if (sm === 'BANK') {\n            setMetric(1, 'ROE', f.roe || '—');\n            setMetric(2, 'Profit Margin', f.profitMargin || '—');\n            setMetric(3, 'Revenue', (f.revenue || '—') + (f.revenueGrowth && f.revenueGrowth !== '—' ? ` (${f.revenueGrowth})` : ''));\n            setMetric(4, 'Net Income', f.netIncome || '—');\n            setMetric(5, 'P/B Ratio', s.pb || '—');\n            setMetric(6, 'Div. Yield', s.yield || '—');\n          } else if (sm === 'REIT') {\n            setMetric(1, 'Div. Yield', s.yield || '—');\n            setMetric(2, 'Gearing (D/A)', f.gearing || '—');\n            setMetric(3, 'P/B Ratio', s.pb || '—');\n            setMetric(4, 'Op. Cash Flow', f.operatingCashflow || '—');\n            setMetric(5, 'Revenue', f.revenue || '—');\n            setMetric(6, 'Net Income', f.netIncome || '—');\n          } else {\n            const icTxt = f.interestCoverage && f.interestCoverage !== '—'\n              ? `${f.interestCoverage}${f.stress30Pass === true ? ' ✓-30%' : (f.stress30Pass === false ? ' ⚠-30%' : '')}`\n              : '—';\n            const cfoTxt = f.cfoToNi === 'Neg NI'\n              ? `CFO ${f.cfoTotal || '—'} / NI ${f.niTotal || '—'}`\n              : (f.cfoToNi || '—');\n            setMetric(1, 'ROIC Median', f.roicMedian || '—');\n            setMetric(2, 'CFO / Net Inc', cfoTxt);\n            setMetric(3, 'Free Cash Flow', f.fcf || '—');\n            setMetric(4, 'Int. Coverage', icTxt);\n            setMetric(5, 'Revenue', (f.revenue || '—') + (f.revenueGrowth && f.revenueGrowth !== '—' ? ` (${f.revenueGrowth})` : ''));\n            setMetric(6, 'Op. Margin', f.opMargin || f.profitMargin || '—');\n          }\n\n          if (document.getElementById('dVerdictBadge')) document.getElementById('dVerdictBadge').textContent = pil.verdict || 'Evaluated';\n          if (document.getElementById('dImp')) document.getElementById('dImp').textContent = pil.improving || '—';\n          if (document.getElementById('dWeak')) document.getElementById('dWeak').textContent = pil.weakening || '—';\n          if (document.getElementById('dEvid')) document.getElementById('dEvid').textContent = pil.evidence || '—';\n          if (document.getElementById('dMon')) document.getElementById('dMon').textContent = pil.monitorNext || '—';\n          const qrBox = document.getElementById('dQrBox');\n          if (qrBox) {\n            if (f.qrExtract && f.qrExtract.ok) {\n              qrBox.classList.remove('hidden');\n              document.getElementById('dQrMeta').textContent = `${f.qrExtract.filename} (${f.qrExtract.pagesRead}/${f.qrExtract.totalPages}p · ${f.qrExtract.uploadedAt})`;\n              document.getElementById('dQrOrder').textContent = f.qrExtract.orderBook || '—';\n              document.getElementById('dQrDiv').textContent = f.qrExtract.dividend || '—';\n              document.getElementById('dQrDebt').textContent = f.qrExtract.borrowings || '—';\n              document.getElementById('dQrOut').textContent = f.qrExtract.outlook || '—';\n            } else {\n              qrBox.classList.add('hidden');\n            }\n          }\n        }\n\n        function loadFundamentalsFor(tk, forceRefresh = false) {\n          const fUp = document.getElementById('dFundUpdated');\n          const fSum = document.getElementById('dFundSummary');\n          if (fUp) fUp.textContent = 'Syncing...';\n          if (fSum) fSum.textContent = 'Analyzing multi-year statements & 4 pillars...';\n          ['dPilQual','dPilVal','dPilTime','dPilConf','dFundVal1','dFundVal2','dFundVal3','dFundVal4','dFundVal5','dFundVal6'].forEach(id => {\n            const el = document.getElementById(id); if (el) el.textContent = '—';\n          });\n          fetch(`/api/fundamentals/${encodeURIComponent(tk)}${forceRefresh ? '?refresh=true' : ''}`, { cache: 'no-store' })\n            .then(r => r.ok ? r.json() : null)\n            .then(d => {\n              if (selectedTicker !== tk) return;\n              if (d && d.ok && d.fundamentals) {\n                renderFundamentalsPayload(d.fundamentals);\n              } else {\n                if (fUp) fUp.textContent = 'Unavailable';\n                if (fSum) fSum.textContent = 'Insufficient evidence from Yahoo Finance for this counter.';\n              }\n            }).catch(() => {\n              if (selectedTicker !== tk) return;\n              if (fUp) fUp.textContent = 'Offline';\n              if (fSum) fSum.textContent = 'Could not load fundamentals right now.';\n            });\n        }\n        window.__refreshFundCurrent = () => { if (selectedTicker) loadFundamentalsFor(selectedTicker, true); };\n        loadFundamentalsFor(s.ticker, false);\n        updateDetailBtn();\n        openSheet('detailModal', 'detailBackdrop', 'detailPanel');\n      }\n\n      function openNews(id) {\n        const n = NEWS_ITEMS.find(x => x.id === id);\n        if (!n) return;\n        const sm = sentMeta(n.sentiment);\n        const sEl = document.getElementById('nmSentiment');\n        sEl.textContent = n.sentiment; sEl.style.backgroundColor = sm.bg; sEl.style.color = sm.ink;\n        document.getElementById('nmCategory').textContent = n.category;\n        document.getElementById('nmHeadline').textContent = n.headline;\n        document.getElementById('nmMeta').textContent = `${n.source} • ${n.time}`;\n        document.getElementById('nmBody').textContent = n.body;\n        document.getElementById('nmImpact').textContent = n.impact;\n        document.getElementById('nmTickers').innerHTML = n.tickers.map(t => `<button type=\"button\" data-ot=\"${t}\" class=\"px-3 py-1.5 rounded-xl font-mono-num text-[11px] font-bold\" style=\"background-color: var(--accent-soft); color: var(--accent-ink);\">${t} →</button>`).join('');\n        document.querySelectorAll('#nmTickers button[data-ot]').forEach(b => b.addEventListener('click', () => { closeSheet('newsModal', 'newsBackdrop', 'newsPanel'); setTimeout(() => openDetail(b.dataset.ot), 250); }));\n        openSheet('newsModal', 'newsBackdrop', 'newsPanel');\n      }\n\n      function renderTgContent() {\n        const bP = document.getElementById('tgTabPicks'), bN = document.getElementById('tgTabNews'), bS = document.getElementById('tgTabSetup');\n        const box = document.getElementById('tgMsgBox');\n        [[bP, 'picks'], [bN, 'news'], [bS, 'setup']].forEach(([el, k]) => {\n          if (!el) return;\n          const on = tgFormat === k;\n          el.style.backgroundColor = on ? 'var(--surface)' : 'transparent';\n          el.style.color = on ? 'var(--text)' : 'var(--subtext)';\n        });\n        if (tgFormat === 'setup') {\n          box.classList.add('hidden');\n          return;\n        }\n        box.classList.remove('hidden');\n        if (tgFormat === 'picks') {\n          const allPool = stocks.map(s => ({ ...s, styleGroup: inferStyleGroup(s) }));\n          const shPool = allPool.filter(s => s.shariah);\n          const pickTop = (arr, n = 3) => {\n            const bz = [...arr].filter(s => s.status === 'BUY ZONE' && Number(s.price) > 0).sort((a, b) => b.conv - a.conv);\n            return (bz.length ? bz : [...arr].filter(s => Number(s.price) > 0).sort((a, b) => b.conv - a.conv)).slice(0, n);\n          };\n          const allocStr = (arr) => {\n            const catMap = {};\n            arr.forEach(s => {\n              const c = s.category || 'Other';\n              catMap[c] = (catMap[c] || 0) + (s.status === 'BUY ZONE' ? 2 : 1);\n            });\n            const entries = Object.entries(catMap).sort((a, b) => b[1] - a[1]).slice(0, 4);\n            const sumW = entries.reduce((acc, [, v]) => acc + v, 0) || 1;\n            return entries.map(([c, v]) => `${c} ${Math.round((v / sumW) * 100)}%`).join(' · ');\n          };\n          const allPicks = pickTop(allPool, 3);\n          const shPicks = pickTop(shPool, 3);\n          const lg = 'en';\n          const parts = [];\n          if (lg === 'en' || lg === 'both') {\n            const linesEn = [\n              `📈 BURSA PULSE • MORNING BRIEF (${fmt12(tgConfig?.times?.pre || '08:30')} MYT)`,\n              `🏷️ ${APP_VERSION} | 🤖 Win ${Number(model.winRate).toFixed(1)}%`,\n              ``,\n              `🌐 ALL COUNTERS (Top Picks):`\n            ];\n            allPicks.forEach((p, idx) => linesEn.push(`  ${idx + 1}. ${p.ticker}${p.code ? ' (' + p.code + ')' : ''} — ${p.name || ''} (${p.shariah ? '🕌' : '🏦'}) | RM${Number(p.price).toFixed(2)} | AI ${p.conv}% | RSI ${p.rsi}`));\n            const allAlloc = allocStr(allPool);\n            if (allAlloc) linesEn.push(`  🥧 Alloc: ${allAlloc}`);\n            linesEn.push(``, `🕌 SHARIAH ONLY (Top Picks):`);\n            shPicks.forEach((p, idx) => linesEn.push(`  ${idx + 1}. ${p.ticker} — RM${Number(p.price).toFixed(2)} | AI ${p.conv}% | RSI ${p.rsi}`));\n            const shAlloc = allocStr(shPool);\n            if (shAlloc) linesEn.push(`  🥧 Alloc: ${shAlloc}`);\n            linesEn.push(``, `⚠️ Educational screener only — not financial advice.`);\n            parts.push(linesEn.join('\\n'));\n          }\n          if (lg === 'bm' || lg === 'both') {\n            const linesBm = [\n              `📈 BURSA PULSE • RADAR PAGI (${fmt12(tgConfig?.times?.pre || '08:30')} MYT)`,\n              `🏷️ ${APP_VERSION} | 🤖 Kadar Menang ${Number(model.winRate).toFixed(1)}%`,\n              ``,\n              `🌐 SEMUA KAUNTER (Pilihan Utama):`\n            ];\n            allPicks.forEach((p, idx) => linesBm.push(`  ${idx + 1}. ${p.ticker}${p.code ? ' (' + p.code + ')' : ''} — ${p.name || ''} (${p.shariah ? '🕌' : '🏦'}) | RM${Number(p.price).toFixed(2)} | AI ${p.conv}% | RSI ${p.rsi}`));\n            const allAllocBm = allocStr(allPool);\n            if (allAllocBm) linesBm.push(`  🥧 Agihan: ${allAllocBm}`);\n            linesBm.push(``, `🕌 PATUH SYARIAH SAHAJA:`);\n            shPicks.forEach((p, idx) => linesBm.push(`  ${idx + 1}. ${p.ticker} — RM${Number(p.price).toFixed(2)} | AI ${p.conv}% | RSI ${p.rsi}`));\n            const shAllocBm = allocStr(shPool);\n            if (shAllocBm) linesBm.push(`  🥧 Agihan: ${shAllocBm}`);\n            linesBm.push(``, `⚠️ Saringan pendidikan sahaja — bukan nasihat kewangan.`);\n            parts.push(linesBm.join('\\n'));\n          }\n          box.textContent = parts.join('\\n\\n---\\n\\n');\n        } else {\n          box.textContent = `📰 BURSA PULSE • DAILY NEWS DIGEST\\n⏰ ${fmt12(tgConfig?.times?.news || '08:30')} MYT\\n\\n🟡 [CAUTIOUS] Year-end window dressing cushions KLCI near 1,516.\\n⚪ [NEUTRAL] FBM KLCI expands 30 → 50 constituents effective Dec 21.\\n🟢 [BULLISH] CPO futures climb >3%, supporting KLK & PPB.\\n🟢 [BULLISH] Data-centre demand lifts TENAGA, TM & YTLPOWR.\\n\\n⚠️ Educational screener only — not financial advice.`;\n        }\n      }\n\n      const openTg = (fmt = 'picks') => {\n        tgFormat = fmt;\n        setTgStatus('', '');\n        renderTgContent();\n        openSheet('tgModal', 'tgBackdrop', 'tgPanel');\n        loadTgConfig().then(() => { if (tgFormat !== 'setup') renderTgContent(); });\n      };\n\n      let tmr = null;\n      const showToast = (msg, isError = false) => {\n        const el = document.getElementById('toast');\n        const box = document.getElementById('toastMsg');\n        box.textContent = msg;\n        box.style.backgroundColor = isError ? '#9F1239' : '#0F172A';\n        el.classList.remove('opacity-0');\n        clearTimeout(tmr); tmr = setTimeout(() => el.classList.add('opacity-0'), isError ? 5200 : 2600);\n      };\n\n      // Wire Listeners\n      document.getElementById('headerSyncBtn').addEventListener('click', syncLivePrices);\n      document.getElementById('infoSyncBtn').addEventListener('click', syncLivePrices);\n      document.getElementById('autoFetchBtn').addEventListener('click', autoFetchStocks);\n      document.getElementById('testTgBtn').addEventListener('click', () => sendTestTelegram());\n      document.getElementById('modalSendTgBtn').addEventListener('click', () => sendTestTelegram());\n      document.getElementById('detailRefreshBtn').addEventListener('click', () => { if (selectedTicker) refreshSingleQuote(selectedTicker); });\n      document.getElementById('dFundRefreshBtn')?.addEventListener('click', () => { if (window.__refreshFundCurrent) window.__refreshFundCurrent(); });\n      document.getElementById('dQrPdfInput')?.addEventListener('change', async e => {\n        const f = e.target.files[0]; if (!f || !selectedTicker) return;\n        const fd = new FormData(); fd.append('file', f);\n        showToast('Reading Bursa QR PDF...');\n        try {\n          const r = await fetch(`/api/fundamentals/${encodeURIComponent(selectedTicker)}/upload-qr`, { method: 'POST', body: fd });\n          const d = await readJsonSafe(r);\n          if (!r.ok) { showToast(d.detail || 'QR PDF parse failed', true); e.target.value = ''; return; }\n          showToast('QR PDF footnotes extracted!');\n          if (window.__refreshFundCurrent) window.__refreshFundCurrent();\n        } catch { showToast('QR upload failed', true); }\n        e.target.value = '';\n      });\n      document.getElementById('themeToggleBtn').addEventListener('click', () => renderTheme(document.documentElement.classList.contains('dark') ? 'light' : 'dark'));\n      document.getElementById('shariahToggleBtn').addEventListener('click', () => {\n        shariahOnly = !shariahOnly; renderChrome(); renderHero(); renderStocks();\n        if (activeTab === 'watchlist') { renderWatchlist(); renderPortfolioBuilder(); }\n        showToast(shariahOnly ? 'Shariah Only mode ON' : 'Showing All counters');\n      });\n\n      document.querySelectorAll('.nav-btn').forEach(b => b.addEventListener('click', () => switchTab(b.dataset.tab)));\n      document.getElementById('backToScreenerBtn').addEventListener('click', () => switchTab('screener'));\n      document.querySelectorAll('.status-seg').forEach(b => b.addEventListener('click', () => { activeStatus = activeStatus === b.dataset.statusFilter ? 'ALL' : b.dataset.statusFilter; renderHero(); renderStocks(); }));\n      document.getElementById('clearStatusBtn').addEventListener('click', () => { activeStatus = 'ALL'; renderHero(); renderStocks(); });\n      document.getElementById('topRadarBtn').addEventListener('click', () => { if (topRadarTicker) openDetail(topRadarTicker); });\n      document.querySelectorAll('.view-btn').forEach(b => b.addEventListener('click', () => { viewMode = b.dataset.view; renderChrome(); renderStocks(); }));\n\n      const sIn = document.getElementById('searchInput'), sClr = document.getElementById('clearSearchBtn');\n      sIn.addEventListener('input', e => { searchQuery = e.target.value; sClr.classList.toggle('hidden', !searchQuery); sClr.classList.toggle('flex', Boolean(searchQuery)); renderStocks(); });\n      sClr.addEventListener('click', () => { searchQuery = ''; sIn.value = ''; sClr.classList.add('hidden'); sClr.classList.remove('flex'); renderStocks(); });\n\n      document.getElementById('newsDigestToggleMain').addEventListener('change', e => {\n        document.getElementById('tgSlotNews').checked = e.target.checked;\n        openTg('setup');\n        showToast('Enter your PIN and tap Save Settings to apply');\n      });\n      document.querySelectorAll('.sig-btn').forEach(b => b.addEventListener('click', () => { sigFilter = b.dataset.sig; renderIntel(); }));\n\n      document.getElementById('runLearningBtn').addEventListener('click', async () => {\n        const svg = document.getElementById('learnSpinSvg');\n        svg.classList.remove('spin-once'); void svg.offsetWidth; svg.classList.add('spin-once');\n        try {\n          const r = await fetch('/api/learn', { method: 'POST' });\n          const d = await r.json();\n          if (d.model) model = d.model;\n          renderIntel();\n          showToast(`Model retrained • ${Number(model.winRate).toFixed(1)}% Win Rate`);\n        } catch {\n          showToast('Learning cycle failed');\n        }\n      });\n\n      document.getElementById('rollbackLearningBtn')?.addEventListener('click', async () => {\n        try {\n          const r = await fetch('/api/learning/rollback', { method: 'POST' });\n          const d = await r.json();\n          if (r.ok && d.model) {\n            model = d.model;\n            renderIntel();\n            showToast('Rolled back to baseline model');\n          } else {\n            showToast(d.detail || 'Rollback failed', true);\n          }\n        } catch {\n          showToast('Rollback failed', true);\n        }\n      });\n\n      document.getElementById('uploadCsvInput').addEventListener('change', async e => {\n        const f = e.target.files[0]; if (!f) return;\n        const fd = new FormData(); fd.append('file', f);\n        showToast('Uploading Bursa CSV...');\n        try {\n          const r = await fetch('/api/upload-csv', { method: 'POST', body: fd });\n          const d = await readJsonSafe(r);\n          if (!r.ok) { showToast(d.detail || 'CSV upload failed', true); e.target.value = ''; return; }\n          await loadFromBackend();\n          showToast(`Loaded ${d.count || 0} counters from CSV`);\n        } catch {\n          showToast('CSV upload failed');\n        }\n        e.target.value = '';\n      });\n\n      document.getElementById('closeDetailBtn').addEventListener('click', () => closeSheet('detailModal', 'detailBackdrop', 'detailPanel'));\n      document.getElementById('detailBackdrop').addEventListener('click', () => closeSheet('detailModal', 'detailBackdrop', 'detailPanel'));\n      document.getElementById('dWatchBtn').addEventListener('click', () => { if (selectedTicker) toggleWatchlist(selectedTicker); });\n      document.getElementById('closeNewsBtn').addEventListener('click', () => closeSheet('newsModal', 'newsBackdrop', 'newsPanel'));\n      document.getElementById('newsBackdrop').addEventListener('click', () => closeSheet('newsModal', 'newsBackdrop', 'newsPanel'));\n\n      \n      document.getElementById('stripTgBtn').addEventListener('click', () => openTg('picks'));\n      document.getElementById('infoTgPreviewBtn').addEventListener('click', () => openTg('setup'));\n      document.getElementById('newsTgPreviewBtn').addEventListener('click', () => openTg('news'));\n      document.getElementById('tgTabPicks').addEventListener('click', () => { tgFormat = 'picks'; renderTgContent(); });\n      document.getElementById('tgTabNews').addEventListener('click', () => { tgFormat = 'news'; renderTgContent(); });\n      document.getElementById('tgTabSetup').addEventListener('click', () => { tgFormat = 'setup'; renderTgContent(); });\n      document.querySelectorAll('.tg-lang-btn').forEach(b => b.addEventListener('click', () => {\n        tgConfig.lang = b.dataset.tglang;\n        applyTgConfigUI();\n        renderTgContent();\n        saveTgConfig();\n      }));\n      document.getElementById('saveTgConfigBtn').addEventListener('click', saveTgConfig);\n      document.getElementById('closeTgBtn').addEventListener('click', () => closeSheet('tgModal', 'tgBackdrop', 'tgPanel'));\n      document.getElementById('tgBackdrop').addEventListener('click', () => closeSheet('tgModal', 'tgBackdrop', 'tgPanel'));\n      document.getElementById('copyTgBtn').addEventListener('click', () => {\n        const ta = document.createElement('textarea');\n        ta.value = document.getElementById('tgMsgBox').textContent;\n        ta.style.position = 'fixed'; ta.style.opacity = '0';\n        document.body.appendChild(ta); ta.select();\n        try { document.execCommand('copy'); showToast('Telegram message copied'); } catch { showToast('Copy unavailable'); }\n        document.body.removeChild(ta);\n      });\n\n      document.getElementById('openAddModalBtn').addEventListener('click', () => openSheet('addModal', 'addBackdrop', 'addPanel'));\n      document.getElementById('closeAddBtn').addEventListener('click', () => closeSheet('addModal', 'addBackdrop', 'addPanel'));\n      document.getElementById('addBackdrop').addEventListener('click', () => closeSheet('addModal', 'addBackdrop', 'addPanel'));\n      document.getElementById('addStockForm').addEventListener('submit', async e => {\n        e.preventDefault();\n        const t = document.getElementById('inTicker').value.trim().toUpperCase();\n        const n = document.getElementById('inName').value.trim();\n        const c = document.getElementById('inCat').value;\n        const p = parseFloat(document.getElementById('inPrice').value);\n        const lo = parseFloat(document.getElementById('inLow').value);\n        const hi = parseFloat(document.getElementById('inHigh').value);\n        const sh = document.getElementById('inShariah').checked;\n        if (!t || !n || isNaN(p) || isNaN(lo) || isNaN(hi)) return;\n        const res = await fetch('/api/add-stock', {\n          method: 'POST',\n          headers: { 'Content-Type': 'application/json' },\n          body: JSON.stringify({ ticker: t, name: n, category: c, price: p, fairLow: lo, fairHigh: hi, shariah: sh })\n        });\n        if (res.ok) {\n          e.target.reset(); closeSheet('addModal', 'addBackdrop', 'addPanel');\n          await loadFromBackend();\n          showToast(`${t} added`);\n        }\n      });\n\n      document.getElementById('exportJsonBtn').addEventListener('click', () => {\n        const blob = new Blob([JSON.stringify({ watchlist, savedNews, app: 'Bursa Pulse Beta v2.4.0' }, null, 2)], { type: 'application/json' });\n        const url = URL.createObjectURL(blob), a = document.createElement('a');\n        a.href = url; a.download = 'bursa_pulse_backup.json'; a.click(); URL.revokeObjectURL(url);\n        showToast('Backup JSON exported');\n      });\n\n      document.getElementById('importJsonInput').addEventListener('change', e => {\n        const f = e.target.files[0]; if (!f) return;\n        const r = new FileReader();\n        r.onload = () => {\n          try {\n            const p = JSON.parse(r.result);\n            if (Array.isArray(p.watchlist)) watchlist = p.watchlist;\n            if (Array.isArray(p.savedNews)) savedNews = p.savedNews;\n            saveLocal(); renderChrome();\n            if (activeTab === 'watchlist') { renderWatchlist(); renderPortfolioBuilder(); }\n            if (activeTab === 'news') renderNews();\n            showToast('JSON imported successfully');\n          } catch { showToast('Invalid JSON file'); }\n        };\n        r.readAsText(f); e.target.value = '';\n      });\n\n      document.getElementById('copyShareBtn').addEventListener('click', () => {\n        const ta = document.createElement('textarea');\n        ta.value = window.location.href;\n        ta.style.position = 'fixed'; ta.style.opacity = '0';\n        document.body.appendChild(ta); ta.select();\n        try { document.execCommand('copy'); showToast('Share link copied'); } catch { showToast('Copy unavailable'); }\n        document.body.removeChild(ta);\n      });\n\n      document.getElementById('resetDemoBtn').addEventListener('click', async () => {\n        await fetch('/api/reset', { method: 'POST' });\n        watchlist = ['TM.KL', 'INARI.KL', 'GAMUDA.KL']; savedNews = [];\n        activeCat = 'All'; activeGroup = 'All'; activeNewsCat = 'All'; activeStatus = 'ALL'; shariahOnly = false;\n        saveLocal();\n        await loadFromBackend();\n        showToast('Demo data reset');\n      });\n\n      \n      // Portfolio Builder & Paper Trade (Custom Capital + Shariah/ALL + 100-Lot)\n      const LS_PF = 'bp_v216_paper_v1';\n      let pfStyle = 'balanced';\n      let pfCapital = 10000;\n      let pfPaper = { cash: 10000, day: 0, positions: {} };\n      try {\n        const rawPf = JSON.parse(localStorage.getItem(LS_PF));\n        if (rawPf && rawPf.positions) pfPaper = rawPf;\n      } catch {}\n\n      const PF_MIX = {\n        conservative: { Dividend: 60, Value: 30, Growth: 10 },\n        balanced:     { Dividend: 35, Value: 35, Growth: 30 },\n        aggressive:   { Dividend: 15, Value: 25, Growth: 60 },\n      };\n\n      function classifyStyle3(s) {\n        const sg = String(s.styleGroup || inferStyleGroup(s)).toLowerCase();\n        const yld = parseFloat(String(s.yield || '0').replace('%', '')) || 0;\n        if (sg.includes('growth') || sg.includes('tech') || sg.includes('construct')) return 'Growth';\n        if (sg.includes('div') || sg.includes('etf') || sg.includes('reit') || yld >= 4.5) return 'Dividend';\n        return 'Value';\n      }\n\n      function buildPortfolioPlan() {\n        const badSectors = new Set(((model.catAccuracy || []).filter(c => Number(c.rate) < 45)).map(c => String(c.cat || '').toLowerCase()));\n        const pool = getPool().filter(s => {\n          const p = Number(s.price) || 0;\n          const rsi = Number(s.rsi) || 50;\n          if (p <= 0 || p < 0.10) return false;          // penny/distress guard\n          if (s.adtvRm != null && Number(s.adtvRm) > 0 && Number(s.adtvRm) < 500000) return false; // ADTV liquidity guard (<RM500k)\n          if (s.riskExcluded) return false;              // legal/debt blacklist guard\n          if (rsi >= 75) return false;                   // overbought guard\n          if (badSectors.has(String(s.category || '').toLowerCase())) return false; // underperforming sector guard\n          return true;\n        });\n        const mix = PF_MIX[pfStyle] || PF_MIX.balanced;\n        const picks = [];\n        const used = new Set();\n\n        Object.entries(mix).forEach(([grp, pct]) => {\n          const budget = pfCapital * (pct / 100);\n          const cands = pool\n            .filter(s => !used.has(s.ticker) && classifyStyle3(s) === grp)\n            .sort((a, b) => (Number(b.conv) || 70) - (Number(a.conv) || 70))\n            .slice(0, grp === 'Growth' && pfStyle === 'aggressive' ? 3 : 2);\n          if (!cands.length) return;\n          const per = budget / cands.length;\n          cands.forEach(s => {\n            const lotCost = Number(s.price) * 100;\n            const lots = Math.floor(per / lotCost);\n            if (lots > 0) {\n              used.add(s.ticker);\n              picks.push({ ...s, grp, lots, cost: lots * lotCost });\n            }\n          });\n        });\n\n        const invested = picks.reduce((a, x) => a + x.cost, 0);\n        const cash = Math.max(0, pfCapital - invested);\n        const ySum = picks.reduce((a, x) => a + (parseFloat(String(x.yield || '0').replace('%', '')) || 0) * x.cost, 0);\n        const peItems = picks.filter(x => (parseFloat(String(x.pe || '').replace('x', '')) || 0) > 0);\n        const peSum = peItems.reduce((a, x) => a + parseFloat(String(x.pe).replace('x', '')) * x.cost, 0);\n        const peDen = peItems.reduce((a, x) => a + x.cost, 0);\n        const avgYield = invested > 0 ? ySum / invested : 0;\n        const avgPe = peDen > 0 ? peSum / peDen : 0;\n\n        const grpCost = { Value: 0, Growth: 0, Dividend: 0 };\n        picks.forEach(x => { grpCost[x.grp] += x.cost; });\n        const vPct = invested > 0 ? Math.round((grpCost.Value / invested) * 100) : 0;\n        const gPct = invested > 0 ? Math.round((grpCost.Growth / invested) * 100) : 0;\n        const dPct = invested > 0 ? Math.round((grpCost.Dividend / invested) * 100) : 0;\n        return { picks, invested, cash, avgYield, avgPe, vPct, gPct, dPct };\n      }\n\n      function renderPortfolioBuilder() {\n        const modeBadge = document.getElementById('pfModeBadge');\n        if (modeBadge) modeBadge.textContent = shariahOnly ? 'SHARIAH' : 'ALL';\n\n        document.querySelectorAll('.pf-style-btn').forEach(b => {\n          const on = b.dataset.pfstyle === pfStyle;\n          b.style.backgroundColor = on ? 'var(--brand)' : 'var(--surface-2)';\n          b.style.color = on ? '#FFFFFF' : 'var(--subtext)';\n        });\n\n        const capIn = document.getElementById('pfCapitalInput');\n        const capSl = document.getElementById('pfCapitalSlider');\n        if (capIn && document.activeElement !== capIn) capIn.value = pfCapital;\n        if (capSl) capSl.value = Math.min(100000, Math.max(2000, pfCapital));\n\n        const plan = buildPortfolioPlan();\n        document.getElementById('pfYieldLbl').textContent = `${plan.avgYield.toFixed(2)}%`;\n        document.getElementById('pfPeLbl').textContent = plan.avgPe > 0 ? `${plan.avgPe.toFixed(1)}x` : '—';\n        document.getElementById('pfCashLbl').textContent = `RM ${Math.round(plan.cash).toLocaleString()}`;\n        document.getElementById('pfMixLbl').textContent = `V ${plan.vPct}% · G ${plan.gPct}% · D ${plan.dPct}%`;\n\n        const r = 36, c = 2 * Math.PI * r;\n        const vL = (plan.vPct / 100) * c, gL = (plan.gPct / 100) * c, dL = (plan.dPct / 100) * c;\n        document.getElementById('pfDonutWrap').innerHTML = `<svg viewBox=\"0 0 100 100\" class=\"w-full h-full -rotate-90\">\n          <circle cx=\"50\" cy=\"50\" r=\"${r}\" fill=\"none\" stroke=\"var(--surface-3)\" stroke-width=\"12\"/>\n          <circle cx=\"50\" cy=\"50\" r=\"${r}\" fill=\"none\" stroke=\"#38BDF8\" stroke-width=\"12\" stroke-dasharray=\"${vL} ${c}\" stroke-dashoffset=\"0\"/>\n          <circle cx=\"50\" cy=\"50\" r=\"${r}\" fill=\"none\" stroke=\"#FB7185\" stroke-width=\"12\" stroke-dasharray=\"${gL} ${c}\" stroke-dashoffset=\"${-vL}\"/>\n          <circle cx=\"50\" cy=\"50\" r=\"${r}\" fill=\"none\" stroke=\"#10B981\" stroke-width=\"12\" stroke-dasharray=\"${dL} ${c}\" stroke-dashoffset=\"${-(vL + gL)}\"/>\n        </svg>`;\n\n        const moon = `<svg class=\"w-3 h-3 inline-block\" style=\"color: var(--buy-ink);\" viewBox=\"0 0 24 24\" fill=\"currentColor\"><path d=\"M17.5 14.4A6.5 6.5 0 0 1 9.6 6.5c0-1 .2-1.9.6-2.8a.6.6 0 0 0-.7-.8A9 9 0 1 0 21.1 14.5a.6.6 0 0 0-.8-.7c-.9.4-1.8.6-2.8.6Z\"/></svg>`;\n        document.getElementById('pfPicksList').innerHTML = plan.picks.map(p => `\n          <div class=\"rounded-xl px-3 py-2 flex items-center justify-between gap-2 text-xs\" style=\"background-color: var(--surface-2);\">\n            <div class=\"min-w-0\">\n              <span class=\"font-mono-num font-bold\">${p.ticker.replace('.KL', '')}</span> ${p.shariah ? moon : ''}\n              <span class=\"text-[10px] ml-1\" style=\"color: var(--subtext);\">${p.grp} · RM${Number(p.price).toFixed(2)}</span>\n            </div>\n            <span class=\"font-mono-num font-bold shrink-0\" style=\"color: var(--buy-ink);\">${p.lots} lot (RM${Math.round(p.cost)})</span>\n          </div>\n        `).join('') || `<p class=\"text-[11px] text-center py-2\" style=\"color: var(--subtext);\">Capital too small for 100-unit lots in this filter.</p>`;\n\n        const posArr = Object.values(pfPaper.positions || {}).filter(x => x.lots > 0);\n        const mktVal = posArr.reduce((a, x) => a + x.lots * 100 * x.currPrice, 0);\n        const costVal = posArr.reduce((a, x) => a + x.lots * 100 * x.avgPrice, 0);\n        const pnl = mktVal - costVal;\n        const pnlPct = costVal > 0 ? (pnl / costVal) * 100 : 0;\n        document.getElementById('pfDayLbl').textContent = `Day ${pfPaper.day || 0}`;\n        const pnlEl = document.getElementById('pfPnlLbl');\n        pnlEl.textContent = `${pnl >= 0 ? '+' : ''}RM ${pnl.toFixed(2)} (${pnl >= 0 ? '+' : ''}${pnlPct.toFixed(2)}%)`;\n        pnlEl.style.color = pnl >= 0 ? 'var(--buy-ink)' : 'var(--over-ink)';\n        const cashLbl = document.getElementById('pfCashPaperLbl');\n        if (cashLbl) cashLbl.textContent = `Cash: RM ${Number(pfPaper.cash || 0).toFixed(0)} · Fees: RM ${Number(pfPaper.totalFees || 0).toFixed(2)}`;\n        const driftLbl = document.getElementById('pfDriftLbl');\n        if (driftLbl) {\n          const mix = PF_MIX[pfStyle] || PF_MIX.balanced;\n          const actG = { Value: 0, Growth: 0, Dividend: 0 };\n          posArr.forEach(x => {\n            const stObj = stocks.find(s => s.ticker === x.ticker) || { styleGroup: 'Value', yield: '0' };\n            actG[classifyStyle3(stObj)] += x.lots * 100 * x.currPrice;\n          });\n          const totM = mktVal || 1;\n          const dVal = posArr.length ? (\n            Math.abs(Math.round((actG.Value / totM) * 100) - mix.Value) +\n            Math.abs(Math.round((actG.Growth / totM) * 100) - mix.Growth) +\n            Math.abs(Math.round((actG.Dividend / totM) * 100) - mix.Dividend)\n          ) / 2 : 0;\n          driftLbl.textContent = posArr.length ? `Drift: ${dVal.toFixed(0)}%` : 'Drift: —';\n        }\n        renderPaperRowsWithLots(posArr, moon);\n      }\n\n      document.querySelectorAll('.pf-style-btn').forEach(b => b.addEventListener('click', () => {\n        pfStyle = b.dataset.pfstyle;\n        renderPortfolioBuilder();\n      }));\n      document.getElementById('pfCapitalInput')?.addEventListener('input', e => {\n        const v = parseFloat(e.target.value);\n        if (!isNaN(v) && v >= 500) { pfCapital = v; renderPortfolioBuilder(); }\n      });\n      document.getElementById('pfCapitalSlider')?.addEventListener('input', e => {\n        pfCapital = parseInt(e.target.value, 10) || 10000;\n        renderPortfolioBuilder();\n      });\n      function calcBursaFee(val) {\n        if (!val || val <= 0) return 0;\n        const clearing = +(val * 0.0003).toFixed(2);\n        const stamp = Math.ceil(val / 1000) * 1.0;\n        return +(3.0 + clearing + stamp).toFixed(2);\n      }\n      document.getElementById('pfDeployBtn')?.addEventListener('click', () => {\n        const plan = buildPortfolioPlan();\n        const positions = {};\n        let totalFees = 0;\n        plan.picks.forEach(p => {\n          totalFees += calcBursaFee(p.cost);\n          positions[p.ticker] = { ticker: p.ticker, shariah: p.shariah, lots: p.lots, avgPrice: p.price, currPrice: p.price };\n        });\n        pfPaper = { cash: Math.max(0, +(plan.cash - totalFees).toFixed(2)), day: 0, totalFees: +totalFees.toFixed(2), positions };\n        persistPaperTrade();\n        renderPortfolioBuilder();\n        showToast(`Deployed ${plan.picks.length} counters (Bursa fees RM${totalFees.toFixed(2)} deducted)`);\n      });\n      async function persistPaperTrade() {\n        try { localStorage.setItem(LS_PF, JSON.stringify(pfPaper)); } catch {}\n        try {\n          await fetch('/api/paper-trade', {\n            method: 'POST',\n            headers: { 'Content-Type': 'application/json' },\n            body: JSON.stringify(pfPaper),\n          });\n        } catch {}\n      }\n\n      async function hydratePaperTrade() {\n        try {\n          const r = await fetch('/api/paper-trade', { cache: 'no-store' });\n          if (r.ok) {\n            const d = await r.json();\n            if (d && d.paper && typeof d.paper.positions === 'object') {\n              const hasServerPos = Object.keys(d.paper.positions).length > 0;\n              const hasLocalPos = Object.keys(pfPaper.positions || {}).length > 0;\n              if (hasServerPos || !hasLocalPos) pfPaper = d.paper;\n            }\n          }\n        } catch {}\n      }\n\n      function renderPaperRowsWithLots(posArr, moon) {\n        const box = document.getElementById('pfPaperRows');\n        if (!box) return;\n        if (!posArr.length) {\n          box.innerHTML = `<p class=\"text-[10px]\" style=\"color: var(--subtext);\">No active paper positions yet.</p>`;\n          return;\n        }\n        box.innerHTML = posArr.map(x => {\n          const up = (x.currPrice - x.avgPrice) * x.lots * 100;\n          return `<div class=\"flex items-center justify-between gap-2 rounded-xl px-2.5 py-1.5\" style=\"background-color: var(--surface);\">\n            <div class=\"min-w-0\">\n              <span class=\"font-mono-num font-bold\">${x.ticker.replace('.KL', '')}</span> ${x.shariah ? moon : ''}\n              <span class=\"text-[10px] font-mono-num\" style=\"color: var(--subtext);\"> ${x.lots}L · RM${(x.lots * 100 * x.currPrice).toFixed(0)}</span>\n            </div>\n            <div class=\"flex items-center gap-1 shrink-0\">\n              <span class=\"font-mono-num text-[10px] mr-1\" style=\"color:${up >= 0 ? 'var(--buy-ink)' : 'var(--over-ink)'};\">${up >= 0 ? '+' : ''}${up.toFixed(0)}</span>\n              <button type=\"button\" data-pf-sell=\"${x.ticker}\" class=\"px-1.5 py-0.5 rounded text-[10px] font-bold\" style=\"background-color: var(--over-soft); color: var(--over-ink);\">-1L</button>\n              <button type=\"button\" data-pf-buy=\"${x.ticker}\" class=\"px-1.5 py-0.5 rounded text-[10px] font-bold\" style=\"background-color: var(--buy-soft); color: var(--buy-ink);\">+1L</button>\n            </div>\n          </div>`;\n        }).join('');\n\n        box.querySelectorAll('button[data-pf-buy]').forEach(b => b.addEventListener('click', async () => {\n          const t = b.dataset.pfBuy;\n          const pos = pfPaper.positions[t];\n          if (!pos) return;\n          const cost = Number(pos.currPrice) * 100;\n          if ((pfPaper.cash || 0) < cost) { showToast('Not enough cash for +1 lot', true); return; }\n          const prevCost = pos.lots * 100 * pos.avgPrice;\n          pos.lots += 1;\n          pos.avgPrice = (prevCost + cost) / (pos.lots * 100);\n          pfPaper.cash = +(pfPaper.cash - cost).toFixed(2);\n          await persistPaperTrade();\n          renderPortfolioBuilder();\n        }));\n        box.querySelectorAll('button[data-pf-sell]').forEach(b => b.addEventListener('click', async () => {\n          const t = b.dataset.pfSell;\n          const pos = pfPaper.positions[t];\n          if (!pos || pos.lots <= 0) return;\n          pos.lots -= 1;\n          pfPaper.cash = +(pfPaper.cash + Number(pos.currPrice) * 100).toFixed(2);\n          if (pos.lots === 0) delete pfPaper.positions[t];\n          await persistPaperTrade();\n          renderPortfolioBuilder();\n        }));\n      }\n\n      document.getElementById('pfTickBtn')?.addEventListener('click', async () => {\n        pfPaper.day = (pfPaper.day || 0) + 1;\n        Object.values(pfPaper.positions || {}).forEach(x => {\n          const chg = (Math.random() - 0.46) * 0.04;\n          x.currPrice = Math.max(0.05, +(x.currPrice * (1 + chg)).toFixed(3));\n        });\n        await persistPaperTrade();\n        renderPortfolioBuilder();\n        showToast(`Paper tick Day ${pfPaper.day} updated`);\n      });\n\n      // Boot\n      let theme = 'light';\n      try { theme = localStorage.getItem(LS_THEME) || 'light'; } catch {}\n      renderTheme(theme === 'dark' ? 'dark' : 'light');\n      loadFromBackend();\n      setInterval(async () => {\n        if (autoSyncActive) return;\n        try {\n          const r = await fetch('/api/sync/status');\n          if (!r.ok) return;\n          const st = await r.json();\n          updateSyncBadge(st);\n          if (st.running) pollAutoSyncUntilDone(false);\n        } catch {}\n      }, 6000);\n    });\n  </script>\n</body>\n</html>\n"

SYNC_STATE_FILE = DATA_DIR / "sync_state.json"


def load_sync_state() -> dict:
    base = {
        "running": False,
        "cursor": 0,
        "batch_end": 0,
        "updated": 0,
        "total": 0,
        "last_at": None,
    }
    if SYNC_STATE_FILE.exists():
        try:
            d = json.loads(SYNC_STATE_FILE.read_text(encoding="utf-8"))
            if isinstance(d, dict):
                base["cursor"] = int(d.get("cursor") or 0)
                base["batch_end"] = int(d.get("batch_end") or 0)
                base["updated"] = int(d.get("updated") or 0)
                base["total"] = int(d.get("total") or 0)
                base["last_at"] = d.get("last_at")
        except Exception:
            pass
    return base


def save_sync_state() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    snap = {
        "running": False,
        "cursor": int(SYNC_STATE.get("cursor") or 0),
        "batch_end": int(SYNC_STATE.get("batch_end") or 0),
        "updated": int(SYNC_STATE.get("updated") or 0),
        "total": int(SYNC_STATE.get("total") or 0),
        "last_at": SYNC_STATE.get("last_at"),
    }
    SYNC_STATE_FILE.write_text(json.dumps(snap, indent=2), encoding="utf-8")

SYNC_STATE = load_sync_state()


SCHEDULER_STATE = {
    "alive": False,
    "last_tick_myt": None,
    "last_error": None,
}

_SCHED_RETRIES: dict[tuple[str, str], int] = {}


def _now_myt_dt() -> datetime:
    return datetime.now(MYT)


def _now_myt() -> str:
    return _now_myt_dt().strftime("%Y-%m-%d %H:%M MYT")


def _to_bool(v) -> bool:
    return str(v).strip().lower() in ("1", "true", "yes", "y", "s", "shariah", "syariah", "compliant")


def _safe_float(v, default: float = 0.0) -> float:
    try:
        s = str(v or "").replace("%", "").replace("RM", "").replace(",", "").strip()
        return float(s) if s and s not in ("-", "—", "N/A", "nan", "None") else default
    except Exception:
        return default


def _valid_hhmm(val: str, fallback: str) -> str:
    s = str(val or "").strip()
    if len(s) == 5 and s[2] == ":" and s[:2].isdigit() and s[3:].isdigit():
        hh, mm = int(s[:2]), int(s[3:])
        if 0 <= hh <= 23 and 0 <= mm <= 59:
            return f"{hh:02d}:{mm:02d}"
    return fallback


def _hash_pin(pin: str) -> str:
    salt = secrets.token_hex(16)
    digest = hashlib.sha256(f"{salt}:{pin}".encode("utf-8")).hexdigest()
    return f"{salt}:{digest}"


def _verify_pin(pin: str, stored_hash: str) -> bool:
    if not stored_hash or ":" not in stored_hash:
        return False
    salt, expected = stored_hash.split(":", 1)
    actual = hashlib.sha256(f"{salt}:{pin}".encode("utf-8")).hexdigest()
    return hmac.compare_digest(actual, expected)


def _mask_secret(val: str, keep_tail: int = 4) -> str:
    if not val:
        return ""
    if len(val) <= keep_tail:
        return "*" * len(val)
    return "****" + val[-keep_tail:]


def _clean_bot_token(raw: str) -> str:
    t = str(raw or "").strip().strip('"').strip("'").replace(" ", "")
    if t.lower().startswith("bot") and ":" in t:
        t = t[3:]
    return t


def _clean_chat_id(raw: str) -> str:
    return str(raw or "").strip().strip('"').strip("'").replace(" ", "")


def _format_tg_api_error(status_code: int, body_text: str) -> str:
    desc = ""
    try:
        j = json.loads(body_text)
        desc = str(j.get("description") or "").strip()
    except Exception:
        desc = (body_text or "").strip()[:140]
    low = desc.lower()
    hint = ""
    if status_code == 401 or "unauthorized" in low:
        hint = "Check your Bot Token from @BotFather (copy the full token without extra characters)."
    elif status_code == 404 or "not found" in low and "chat" not in low:
        hint = "Bot Token format looks invalid. Paste only digits:letters without a leading 'bot'."
    elif "chat not found" in low:
        hint = "Open your bot in Telegram, tap Start and send 'hi' once, then verify your numeric Chat ID (or Group ID starting with -100...)."
    elif status_code == 403 or "blocked" in low or "can't initiate" in low:
        hint = "Open your bot in Telegram and tap Start (or make sure the bot is not blocked/removed from your group)."
    elif status_code == 429:
        hint = "Telegram rate limit hit. Wait a minute and try again."
    base = f"Telegram error ({status_code})"
    if desc:
        base += f": {desc}"
    if hint:
        base += f" — {hint}"
    return base


def load_tg_config() -> dict:
    cfg = json.loads(json.dumps(DEFAULT_TG_CONFIG))
    if TG_CONFIG_FILE.exists():
        try:
            saved = json.loads(TG_CONFIG_FILE.read_text(encoding="utf-8"))
            if isinstance(saved, dict):
                cfg["bot_token"] = str(saved.get("bot_token") or "")
                cfg["chat_id"] = str(saved.get("chat_id") or "")
                cfg["pin_hash"] = str(saved.get("pin_hash") or "")
                cfg["enabled"] = bool(saved.get("enabled", True))
                lg = str(saved.get("lang") or "both").strip().lower()
                cfg["lang"] = lg if lg in ("en", "bm", "both") else "both"
                if isinstance(saved.get("slots"), dict):
                    for k in ("pre", "mid", "post", "news"):
                        cfg["slots"][k] = bool(saved["slots"].get(k, cfg["slots"][k]))
                if isinstance(saved.get("times"), dict):
                    for k in ("pre", "mid", "post", "news"):
                        cfg["times"][k] = _valid_hhmm(saved["times"].get(k), cfg["times"][k])
                if isinstance(saved.get("last_sent"), dict):
                    cfg["last_sent"] = {str(k): str(v) for k, v in saved["last_sent"].items()}
        except Exception:
            pass
    return cfg


def save_tg_config(cfg: dict) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    TG_CONFIG_FILE.write_text(json.dumps(cfg, indent=2), encoding="utf-8")


def _get_effective_tg_credentials(cfg: dict | None = None) -> tuple[str, str, str]:
    c = cfg if cfg is not None else load_tg_config()
    tok_app = _clean_bot_token(c.get("bot_token", ""))
    chat_app = _clean_chat_id(c.get("chat_id", ""))
    tok_env = _clean_bot_token(os.getenv("TELEGRAM_BOT_TOKEN", ""))
    chat_env = _clean_chat_id(os.getenv("TELEGRAM_CHAT_ID", ""))
    if tok_app and chat_app:
        return tok_app, chat_app, "app"
    tok = tok_app or tok_env
    chat = chat_app or chat_env
    src = "app" if tok_app else ("env" if tok_env else "none")
    return tok, chat, src


def public_tg_config(cfg: dict | None = None) -> dict:
    c = cfg if cfg is not None else load_tg_config()
    tok, chat, src = _get_effective_tg_credentials(c)
    return {
        "has_token": bool(tok),
        "token_masked": _mask_secret(tok, 4) if src == "app" else ("ENV" if src == "env" else ""),
        "token_source": src,
        "has_chat_id": bool(chat),
        "chat_id_masked": _mask_secret(chat, 4) if chat else "",
        "has_pin": bool(c.get("pin_hash")),
        "enabled": bool(c.get("enabled", True)),
        "lang": c.get("lang", "both") if c.get("lang", "both") in ("en", "bm", "both") else "both",
        "slots": c["slots"],
        "times": c["times"],
        "last_sent": c.get("last_sent", {}),
        "scheduler_alive": bool(SCHEDULER_STATE["alive"]),
        "last_tick_myt": SCHEDULER_STATE["last_tick_myt"],
        "last_error": SCHEDULER_STATE["last_error"],
        "volume_persistent": VOLUME_MOUNTED,
    }


def _infer_domain_from_name(name: str) -> str:
    s = str(name or "").lower()
    for word in (
        "berhad", "bhd", "sendirian", "sdn", "group", "holdings", "holding",
        "malaysia", "industries", "industrial", "corporation", "corp",
        "resources", "enterprises", "enterprise", "technologies", "technology",
        "solutions", "services", "properties", "property", "plantation", "plantations",
        "bank", "banking", "finance", "financial", "insurance", "takaful", "reit",
    ):
        s = s.replace(word, " ")
    tokens = [t for t in "".join(ch if ch.isalnum() or ch.isspace() else " " for ch in s).split() if len(t) >= 3]
    if not tokens:
        return ""
    slug = "".join(tokens[:2]) if len(tokens) > 1 else tokens[0]
    if len(slug) < 3:
        return ""
    return f"{slug}.com.my"


def _lookup_domain(ticker: str, explicit_domain: str = "", company_name: str = "") -> str:
    if explicit_domain:
        return explicit_domain.strip()
    base = ticker.upper().replace(".KL", "").strip()
    if base in DOMAIN_MAP:
        return DOMAIN_MAP[base]
    return _infer_domain_from_name(company_name)


MAX_REASONABLE_PRICE = 500.0

def _sanitize_price(val: float) -> float:
    try:
        v = float(val)
    except Exception:
        return 0.0
    if v <= 0 or v > MAX_REASONABLE_PRICE:
        return 0.0
    return round(v, 3)

def _calc_status(price: float, low: float, high: float) -> str:
    if price <= 0:
        return "UNPRICED"
    if low > 0 and price <= low * 1.02:
        return "BUY ZONE"
    if high > 0 and price > high:
        return "OVERVALUED"
    return "PULLBACK"


def _calc_rsi(closes: list[float], period: int = 14) -> int:
    if len(closes) < period + 1:
        return 50
    gains, losses = [], []
    for i in range(-period, 0):
        diff = closes[i] - closes[i - 1]
        gains.append(max(diff, 0.0))
        losses.append(max(-diff, 0.0))
    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period
    if avg_loss == 0:
        return 100
    rs = avg_gain / avg_loss
    return int(round(100 - (100 / (1 + rs))))


def _infer_style_group(s: dict) -> str:
    cat = str(s.get("category") or "").strip().lower()
    ticker = str(s.get("ticker") or "").strip().upper()
    yld_str = str(s.get("yield") or "0").replace("%", "").strip()
    pe_str = str(s.get("pe") or "0").replace("x", "").strip()
    try:
        yld = float(yld_str)
    except Exception:
        yld = 0.0
    try:
        pe = float(pe_str)
    except Exception:
        pe = 0.0
    if "etf" in cat or "ETF" in ticker or "reit" in cat:
        return "ETF"
    if any(k in cat for k in ("plantation", "energy", "commodity", "oil", "gas", "metal", "mining")):
        return "Commodity"
    if any(k in cat for k in ("utilities", "healthcare", "consumer")):
        return "Defensive"
    if any(k in cat for k in ("tech", "telco")) or (pe > 22 and yld < 3.5):
        return "Growth"
    if yld >= 4.5:
        return "Dividend"
    return "Value"


def _build_company_brief(s: dict) -> str:
    name = str(s.get("name") or s.get("ticker") or "Counter").strip()
    code = str(s.get("code") or "").strip()
    code_str = f" ({code})" if code else ""
    cat = str(s.get("category") or "Main").strip()
    sg = str(s.get("styleGroup") or _infer_style_group(s)).strip()
    sh_txt = "Patuh Syariah" if s.get("shariah") else "Konvensional"
    pe = s.get("pe") or "—"
    pb = s.get("pb") or "—"
    yld = s.get("yield") or "—"
    rsi = s.get("rsi", 50)
    lo = float(s.get("fairLow") or 0)
    hi = float(s.get("fairHigh") or 0)
    fv_txt = f"RM{lo:.2f}–RM{hi:.2f}" if (lo > 0 and hi > 0) else "—"
    return f"{name}{code_str} — sektor {cat} ({sg}, {sh_txt}). Julat nilai saksama: {fv_txt}. Metrik: P/E {pe}, P/B {pb}, Hasil {yld}, RSI {rsi}."


def _enrich_stock(s: dict) -> dict:
    if not s.get("domain"):
        s["domain"] = _lookup_domain(str(s.get("ticker", "")), company_name=str(s.get("name", "")))
    if not s.get("styleGroup"):
        s["styleGroup"] = _infer_style_group(s)
    if not s.get("brief"):
        s["brief"] = _build_company_brief(s)
    return s


CSV_SEED_FILE = BASE_DIR / "scores.csv"
CSV_SYNC_STATE = {
    "last_seed_at": None,
    "last_pull_at": None,
    "last_source": None,
    "last_hash": None,
    "last_error": None,
    "count": 0,
}


def _seed_stocks_from_local_csv() -> list[dict] | None:
    if not CSV_SEED_FILE.exists():
        return None
    try:
        raw = CSV_SEED_FILE.read_text(encoding="utf-8-sig", errors="ignore")
        rows = _parse_csv_text(raw, source_tag="csv")
        if rows:
            save_stocks(rows)
            CSV_SYNC_STATE["last_seed_at"] = _now_myt()
            CSV_SYNC_STATE["last_source"] = str(CSV_SEED_FILE.name)
            CSV_SYNC_STATE["last_hash"] = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
            CSV_SYNC_STATE["last_error"] = None
            CSV_SYNC_STATE["count"] = len(rows)
            return rows
    except Exception as e:
        CSV_SYNC_STATE["last_error"] = str(e)
    return None


async def _auto_pull_csv_url(force: bool = False) -> dict:
    urls = []
    env_url = os.getenv("BURSA_CSV_URL", "").strip()
    if env_url:
        urls.append(env_url)
    urls.extend(DEFAULT_AUTOFETCH_URLS)
    async with httpx.AsyncClient(timeout=20, follow_redirects=True) as client:
        for u in urls:
            try:
                r = await client.get(u, headers={"User-Agent": "BursaPulse/2.4.0"})
                if r.status_code == 200 and len(r.text) > 100:
                    h = hashlib.sha256(r.text.encode("utf-8")).hexdigest()[:16]
                    if not force and CSV_SYNC_STATE.get("last_hash") == h and STOCKS_FILE.exists():
                        CSV_SYNC_STATE["last_pull_at"] = _now_myt()
                        CSV_SYNC_STATE["last_source"] = u
                        return {"ok": True, "updated": False, "count": CSV_SYNC_STATE.get("count", 0), "source": u}
                    rows = _parse_csv_text(r.text, source_tag="csv")
                    if rows:
                        # Preserve Yahoo live prices where already synced unless price is 0
                        existing_map = {str(x.get("ticker", "")).upper(): x for x in load_stocks()}
                        for row in rows:
                            prev = existing_map.get(row["ticker"].upper())
                            if prev and prev.get("source") == "yahoo" and float(prev.get("price") or 0) > 0:
                                row["price"] = prev["price"]
                                row["changePct"] = prev.get("changePct", row["changePct"])
                                row["rsi"] = prev.get("rsi", row["rsi"])
                                row["spark"] = prev.get("spark", row["spark"])
                                row["status"] = _calc_status(float(row["price"]), float(row["fairLow"]), float(row["fairHigh"]))
                                row["source"] = "yahoo"
                        save_stocks(rows)
                        CSV_SYNC_STATE["last_pull_at"] = _now_myt()
                        CSV_SYNC_STATE["last_source"] = u
                        CSV_SYNC_STATE["last_hash"] = h
                        CSV_SYNC_STATE["last_error"] = None
                        CSV_SYNC_STATE["count"] = len(rows)
                        return {"ok": True, "updated": True, "count": len(rows), "source": u}
            except Exception as e:
                CSV_SYNC_STATE["last_error"] = str(e)
                continue
    return {"ok": False, "detail": CSV_SYNC_STATE.get("last_error") or "CSV auto-pull failed"}


def load_stocks() -> list[dict]:
    if STOCKS_FILE.exists():
        try:
            data = json.loads(STOCKS_FILE.read_text(encoding="utf-8"))
            if isinstance(data, list) and data and "ticker" in data[0]:
                rf_map = load_risk_flags()
                out_rows = []
                for x in data:
                    ex = _enrich_stock(x)
                    rg = _risk_guard_for(ex, rf_map)
                    if rg:
                        ex["riskFlag"] = rg.get("flag", "RISK")
                        ex["riskExcluded"] = bool(rg.get("exclude", True))
                        ex["riskReason"] = rg.get("reason", "")
                    else:
                        ex["riskFlag"] = ""
                        ex["riskExcluded"] = False
                        ex["riskReason"] = ""
                    out_rows.append(ex)
                return out_rows
        except Exception:
            pass
    seeded = _seed_stocks_from_local_csv()
    if seeded:
        return [_enrich_stock(x) for x in seeded]
    return [_enrich_stock(dict(x)) for x in DEFAULT_STOCKS]







BENCHMARK_FILE = DATA_DIR / "benchmark_cache.json"
ADTV_MIN_RM = 500_000.0


def load_benchmark() -> dict:
    default = {"symbol": "^KLSE", "name": "FBM KLCI", "price": 1516.0, "ret30d": 1.2, "updatedAt": None}
    if BENCHMARK_FILE.exists():
        try:
            d = json.loads(BENCHMARK_FILE.read_text(encoding="utf-8"))
            if isinstance(d, dict) and "ret30d" in d:
                return d
        except Exception:
            pass
    return default


def save_benchmark(b: dict) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    BENCHMARK_FILE.write_text(json.dumps(b, indent=2), encoding="utf-8")


def _sync_klci_benchmark() -> dict:
    cur = load_benchmark()
    if yf is None:
        return cur
    try:
        hist = yf.Ticker("^KLSE").history(period="1mo")
        if hist is not None and not hist.empty and len(hist["Close"]) >= 2:
            closes = [float(x) for x in hist["Close"].dropna().tolist()]
            if len(closes) >= 2 and closes[0] > 0:
                ret30 = round(((closes[-1] - closes[0]) / closes[0]) * 100.0, 2)
                cur = {
                    "symbol": "^KLSE",
                    "name": "FBM KLCI",
                    "price": round(closes[-1], 2),
                    "ret30d": ret30,
                    "updatedAt": _now_myt(),
                }
                save_benchmark(cur)
    except Exception:
        pass
    return cur


def _calc_bursa_fee_rm(trade_val: float) -> float:
    """Real Bursa Malaysia retail transaction cost: RM3 platform + 0.03% clearing + RM1 stamp per RM1,000 block."""
    if trade_val <= 0:
        return 0.0
    platform = 3.00
    clearing = round(trade_val * 0.0003, 2)
    stamp = float(int((trade_val + 999.999) // 1000)) * 1.00
    return round(platform + clearing + stamp, 2)


def _extract_qr_pdf_metrics(pdf_bytes: bytes, filename: str = "qr.pdf") -> dict:
    """Extract key Bursa Quarterly Report (QR) footnote & headline signals from raw PDF."""
    if PdfReader is None:
        return {"ok": False, "detail": "pypdf is not installed on server."}
    try:
        reader = PdfReader(io.BytesIO(pdf_bytes))
        pages_text = []
        for pg in reader.pages[:20]:
            try:
                t = pg.extract_text() or ""
                if t:
                    pages_text.append(t)
            except Exception:
                continue
        full_text = "\n".join(pages_text)
        compact = " ".join(full_text.split())
        if not compact:
            return {"ok": False, "detail": "PDF contains no selectable text (scanned image PDF)."}

        import re as _re

        def _find_snippet(patterns: list[str]) -> str:
            for pat in patterns:
                m = _re.search(pat, compact, flags=_re.I)
                if m:
                    s_idx = max(0, m.start() - 10)
                    e_idx = min(len(compact), m.end() + 70)
                    return compact[s_idx:e_idx].strip()
            return "—"

        orderbook = _find_snippet([
            r"(?:outstanding|total|unbilled)\s+(?:order\s*book|orderbook|sales)\s*(?:of|stood\s+at|was|is|:)?\s*(?:RM|MYR)?\s*[\d,\.]+\s*(?:billion|million|bil|mil|bn|mn|b|m)?",
            r"order\s*book[^\.]{0,60}(?:RM|MYR)\s*[\d,\.]+",
        ])
        dividend = _find_snippet([
            r"(?:interim|final|special|single[- ]tier)\s+dividend\s+of\s+(?:RM)?\s*[\d\.]+\s*(?:sen|cent|per\s+share)",
            r"dividend\s+per\s+share[^\.]{0,45}[\d\.]+\s*(?:sen|RM)?",
        ])
        borrowings = _find_snippet([
            r"(?:total\s+borrowings|loans\s+and\s+borrowings|group\s+borrowings)[^\.]{0,55}[\d,\.]+",
        ])
        receivables = _find_snippet([
            r"(?:trade\s+receivables|contract\s+assets)[^\.]{0,55}[\d,\.]+",
        ])
        outlook = _find_snippet([
            r"(?:prospects|outlook|moving\s+forward|barring\s+unforeseen\s+circumstances)[^\.]{0,90}\.",
        ])

        return {
            "ok": True,
            "filename": filename,
            "pagesRead": min(len(reader.pages), 20),
            "totalPages": len(reader.pages),
            "orderBook": orderbook,
            "dividend": dividend,
            "borrowings": borrowings,
            "receivables": receivables,
            "outlook": outlook,
            "uploadedAt": _now_myt(),
        }
    except Exception as e:
        return {"ok": False, "detail": f"PDF parse error: {str(e)[:120]}"}


def _compute_peer_percentile(stock: dict | None, quality_score: int | None, cache: dict) -> int | None:
    if quality_score is None or not stock:
        return None
    cat = str(stock.get("category") or "").strip().lower()
    if not cat:
        return None
    peer_scores = []
    for f in cache.values():
        if not isinstance(f, dict):
            continue
        p = f.get("pillars") or {}
        qs = p.get("qualityScore")
        f_cat = str(f.get("sector") or "").strip().lower()
        if qs is not None and (cat in f_cat or f_cat in cat or p.get("sectorModel") == _route_sector_model(cat)):
            peer_scores.append(float(qs))
    if len(peer_scores) < 2:
        return None
    below_or_eq = sum(1 for x in peer_scores if x <= float(quality_score))
    return int(round((below_or_eq / len(peer_scores)) * 100.0))


FUNDAMENTALS_FILE = DATA_DIR / "fundamentals_cache.json"
EVAL_LOG_FILE = DATA_DIR / "evaluation_log.json"


def load_fundamentals_cache() -> dict:
    if FUNDAMENTALS_FILE.exists():
        try:
            d = json.loads(FUNDAMENTALS_FILE.read_text(encoding="utf-8"))
            if isinstance(d, dict):
                return d
        except Exception:
            pass
    return {}


def save_fundamentals_cache(cache: dict) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    FUNDAMENTALS_FILE.write_text(json.dumps(cache, indent=2), encoding="utf-8")


def load_eval_log() -> list[dict]:
    if EVAL_LOG_FILE.exists():
        try:
            d = json.loads(EVAL_LOG_FILE.read_text(encoding="utf-8"))
            if isinstance(d, list):
                return d
        except Exception:
            pass
    return []


def save_eval_log(rows: list[dict]) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    EVAL_LOG_FILE.write_text(json.dumps(rows[:1000], indent=2), encoding="utf-8")


def _fmt_rm_big(val) -> str:
    try:
        v = float(val)
    except Exception:
        return "—"
    if v == 0:
        return "—"
    sign = "-" if v < 0 else ""
    av = abs(v)
    if av >= 1e9:
        return f"{sign}RM{av/1e9:.2f}B"
    if av >= 1e6:
        return f"{sign}RM{av/1e6:.1f}M"
    return f"{sign}RM{av:,.0f}"


def _fmt_pct_val(val) -> str:
    try:
        v = float(val)
    except Exception:
        return "—"
    return f"{v*100:.1f}%"


def _median(vals: list[float]) -> float | None:
    clean = sorted([float(x) for x in vals if x is not None])
    if not clean:
        return None
    n = len(clean)
    mid = n // 2
    return clean[mid] if n % 2 == 1 else (clean[mid - 1] + clean[mid]) / 2.0


def _df_row_vals(df, candidates: list[str], limit: int = 4) -> list[float]:
    if df is None or getattr(df, "empty", True):
        return []
    idx_map = {str(k).strip().lower(): k for k in df.index}
    for name in candidates:
        key = idx_map.get(name.lower())
        if key is not None:
            row = df.loc[key]
            out = []
            for v in list(row)[:limit]:
                try:
                    fv = float(v)
                    if fv == fv:  # not NaN
                        out.append(fv)
                except Exception:
                    continue
            if out:
                return out
    return []


def _route_sector_model(category: str, yf_sector: str = "", yf_industry: str = "", ticker: str = "") -> str:
    c = f"{category} {yf_sector} {yf_industry} {ticker}".lower()
    if "etf" in c or ticker.upper().startswith("FBMM"):
        return "ETF"
    if "reit" in c or "real estate investment" in c:
        return "REIT"
    if any(k in c for k in ("bank", "financial services", "finance", "insurance", "takaful")):
        return "BANK"
    if any(k in c for k in ("construction", "engineering", "infrastructure", "property", "real estate")):
        return "CONSTRUCTION"
    if any(k in c for k in ("tech", "semiconductor", "software", "electronic")):
        return "TECH"
    if any(k in c for k in ("utilities", "utility", "telco", "telecom", "communication")):
        return "UTILITIES_TELCO"
    if any(k in c for k in ("plantation", "energy", "oil", "gas", "palm", "commodity", "metal", "mining", "aluminium")):
        return "PLANTATION_ENERGY"
    if any(k in c for k in ("healthcare", "hospital", "medical", "pharma", "glove")):
        return "HEALTHCARE"
    if any(k in c for k in ("consumer", "retail", "food", "beverage", "manufacturing", "industrial")):
        return "CONSUMER_MFG"
    return "GENERAL"


def _evaluate_four_pillars(stock: dict | None, fund: dict) -> dict:
    s = stock or {}
    sector_model = fund.get("sectorModel") or _route_sector_model(
        str(s.get("category") or ""), str(fund.get("sector") or ""), str(fund.get("industry") or ""), str(fund.get("ticker") or "")
    )
    price = float(s.get("price") or 0.0)
    lo = float(s.get("fairLow") or 0.0)
    hi = float(s.get("fairHigh") or 0.0)
    rsi = int(s.get("rsi") or 50)
    chg = float(s.get("changePct") or 0.0)
    pe = _safe_float(s.get("pe"), 0.0)
    pb = _safe_float(s.get("pb"), 0.0)
    yld = _safe_float(s.get("yield"), 0.0)

    roic_med = fund.get("roicMedianNum")
    roic_yrs = int(fund.get("roicYears") or 0)
    cfo_tot = fund.get("cfoTotalNum")
    ni_tot = fund.get("niTotalNum")
    cfo_ni = fund.get("cfoToNiNum")
    fcf_num = fund.get("fcfNum")
    ic_num = fund.get("interestCoverageNum")
    stress_ok = fund.get("stress30Pass")
    op_margin = fund.get("opMarginNum")
    roe_num = fund.get("roeNum")
    rev_g = fund.get("revGrowthNum")
    gearing = fund.get("gearingNum")
    de_num = fund.get("debtToEquityNum")

    # 1. Data Confidence Pillar
    checks = 0
    if price > 0:
        checks += 1
    if fund.get("summary"):
        checks += 1
    if sector_model == "ETF":
        conf_score = 85 if price > 0 else 30
        conf_label = "HIGH" if price > 0 else "INSUFFICIENT"
    elif sector_model == "BANK":
        bank_margin = op_margin if op_margin is not None else fund.get("profitMarginNum")
        for v in (roe_num, bank_margin, pb if pb > 0 else None, yld if yld > 0 else None):
            if v is not None:
                checks += 1
        conf_score = min(100, int(round((checks / 6.0) * 100)))
        conf_label = "HIGH" if checks >= 5 else ("PARTIAL" if checks >= 3 else "INSUFFICIENT")
    elif sector_model == "REIT":
        for v in (yld if yld > 0 else None, pb if pb > 0 else None, gearing, cfo_tot):
            if v is not None:
                checks += 1
        conf_score = min(100, int(round((checks / 6.0) * 100)))
        conf_label = "HIGH" if checks >= 5 else ("PARTIAL" if checks >= 3 else "INSUFFICIENT")
    else:
        for v in (roic_med, cfo_tot, ni_tot, ic_num, op_margin):
            if v is not None:
                checks += 1
        conf_score = min(100, int(round((checks / 7.0) * 100)))
        conf_label = "HIGH" if checks >= 5 else ("PARTIAL" if checks >= 3 else "INSUFFICIENT")

    # 2. Business Quality Pillar (strictly independent of price / RSI)
    improving: list[str] = []
    weakening: list[str] = []
    evidence: list[str] = []
    monitor: list[str] = []
    quality_score: int | None = None
    cashflow_score: int = 50

    if sector_model == "ETF":
        quality_score = 72
        cashflow_score = 70
        improving.append("Broad benchmark diversification reduces single-company risk.")
        if yld >= 3.0:
            improving.append(f"Steady distribution yield ({yld:.1f}%).")
        evidence.append(f"ETF Model · Yield {yld:.1f}%, Price RM{price:.2f} (updated {fund.get('updatedAt', 'N/A')}).")
        monitor.append("Track benchmark index flow, expense ratio, and rebalancing dates.")
    elif conf_label == "INSUFFICIENT":
        quality_score = None
        cashflow_score = 50
        weakening.append("Key multi-year financial statements are missing or incomplete.")
        evidence.append(f"Data Confidence: {conf_score}% ({conf_label}) as of {fund.get('updatedAt', 'N/A')}.")
        monitor.append("Verify latest Bursa quarterly report (QR) for operating margin, CFO, and debt maturity before acting.")
    elif sector_model == "BANK":
        q = 50
        if roe_num is not None:
            if roe_num >= 0.12:
                q += 25
                improving.append(f"Strong banking ROE at {roe_num*100:.1f}% (above 12% benchmark).")
            elif roe_num >= 0.09:
                q += 12
                improving.append(f"Healthy banking ROE at {roe_num*100:.1f}%.")
            else:
                q -= 10
                weakening.append(f"Subdued ROE at {roe_num*100:.1f}% vs top Malaysian peers.")
            evidence.append(f"ROE {roe_num*100:.1f}%")
        if yld >= 4.5:
            q += 12
            improving.append(f"Attractive bank dividend yield ({yld:.1f}%).")
        if rev_g is not None:
            if rev_g > 0.04:
                q += 8
                improving.append(f"Top-line income growing {rev_g*100:.1f}% YoY.")
            elif rev_g < 0:
                q -= 8
                weakening.append(f"Revenue contracted {rev_g*100:.1f}% YoY.")
        quality_score = max(15, min(98, q))
        cashflow_score = quality_score
        evidence.append(f"Bank Model · P/B {pb:.2f}x, Yield {yld:.1f}% (as of {fund.get('updatedAt', 'N/A')}).")
        monitor.append("Watch Net Interest Margin (NIM), Gross Impaired Loan (GIL) ratio, and CET1 capital in next QR.")
    elif sector_model == "REIT":
        q = 50
        if yld >= 5.0:
            q += 18
            improving.append(f"Solid REIT distribution yield at {yld:.1f}%.")
        elif yld > 0:
            q += 8
        if gearing is not None:
            if gearing <= 0.38:
                q += 18
                improving.append(f"Conservative gearing at {gearing*100:.1f}% (well below 50% SC limit).")
            elif gearing <= 0.45:
                q += 6
            else:
                q -= 14
                weakening.append(f"Elevated REIT gearing at {gearing*100:.1f}% increases refinancing sensitivity.")
            evidence.append(f"Gearing {gearing*100:.1f}%")
        if cfo_tot is not None and cfo_tot > 0:
            q += 10
            cashflow_score = 78
            improving.append(f"Positive operating cash flow ({_fmt_rm_big(cfo_tot)}).")
        elif cfo_tot is not None:
            cashflow_score = 35
            weakening.append("Operating cash flow is weak or negative.")
        quality_score = max(15, min(98, q))
        evidence.append(f"REIT Model · Yield {yld:.1f}%, P/B {pb:.2f}x (as of {fund.get('updatedAt', 'N/A')}).")
        monitor.append("Watch occupancy rate, WALE (weighted average lease expiry), and upcoming debt refinancing rates.")
    else:
        # Non-Financial Core 3 + 1 Sector Model
        q = 45
        cf_s = 50
        # Core 1: ROIC Median
        if roic_med is not None:
            if roic_med >= 0.12:
                q += 24
                improving.append(f"Consistent capital efficiency: {roic_yrs}Y median ROIC at {roic_med*100:.1f}%.")
            elif roic_med >= 0.07:
                q += 12
                improving.append(f"Moderate capital return: {roic_yrs}Y median ROIC at {roic_med*100:.1f}%.")
            else:
                q -= 12
                weakening.append(f"Low capital return: {roic_yrs}Y median ROIC is only {roic_med*100:.1f}%.")
            evidence.append(f"ROIC ({roic_yrs}Y Med) {roic_med*100:.1f}%")

        # Core 2: Earnings Quality (CFO vs Net Income + FCF)
        if cfo_tot is not None and ni_tot is not None:
            if ni_tot <= 0:
                q -= 12
                cf_s = 35 if cfo_tot <= 0 else 55
                weakening.append(f"Cumulative net income is negative ({_fmt_rm_big(ni_tot)}); CFO is {_fmt_rm_big(cfo_tot)}.")
                evidence.append(f"Cum. CFO {_fmt_rm_big(cfo_tot)} vs Net Income {_fmt_rm_big(ni_tot)}")
            else:
                ratio = cfo_tot / ni_tot
                if ratio >= 0.9:
                    q += 16
                    cf_s += 25
                    improving.append(f"High earnings-to-cash conversion (CFO/Net Income {ratio:.2f}x).")
                elif ratio >= 0.6:
                    q += 6
                    cf_s += 8
                else:
                    q -= 10
                    cf_s -= 18
                    weakening.append(f"Cash lags paper profit (CFO/Net Income {ratio:.2f}x) — check receivables/contract assets.")
                evidence.append(f"CFO/NI {ratio:.2f}x")
        if fcf_num is not None:
            if fcf_num > 0:
                q += 6
                cf_s += 12
                improving.append(f"Positive Free Cash Flow ({_fmt_rm_big(fcf_num)}).")
            else:
                cf_s -= 10
                weakening.append(f"Negative Free Cash Flow ({_fmt_rm_big(fcf_num)}) due to capex or working capital.")
            evidence.append(f"FCF {_fmt_rm_big(fcf_num)}")

        # Core 3: Financial Resilience (Interest Coverage + 30% EBIT Stress Test)
        if ic_num is not None:
            if ic_num >= 5.0:
                q += 12
                cf_s += 12
                improving.append(f"Strong debt service buffer (Interest Coverage {ic_num:.1f}x; passes -30% EBIT stress test).")
            elif ic_num >= 2.5:
                q += 5
                if stress_ok:
                    improving.append(f"Manageable interest coverage ({ic_num:.1f}x; survives -30% EBIT stress).")
            else:
                q -= 14
                cf_s -= 18
                weakening.append(f"Tight debt service buffer (Interest Coverage {ic_num:.1f}x; vulnerable if EBIT drops 30%).")
            evidence.append(f"Int. Cov {ic_num:.1f}x")

        # Core 4: Sector-Specific Metric
        if op_margin is not None:
            if sector_model == "CONSTRUCTION":
                if op_margin < 0.05:
                    q -= 8
                    weakening.append(f"Thin operating margin ({op_margin*100:.1f}%) leaves little buffer for material cost inflation.")
                else:
                    q += 6
                    improving.append(f"Healthy construction/property operating margin ({op_margin*100:.1f}%).")
                monitor.append("Verify awarded order book vs tender book, contract assets billing speed, and project margin expansion.")
            elif sector_model == "TECH":
                if op_margin >= 0.12:
                    q += 8
                    improving.append(f"Resilient tech operating margin ({op_margin*100:.1f}%).")
                monitor.append("Track YoY revenue growth, utilization rate, and net cash buffer across semiconductor cycles.")
            elif sector_model == "UTILITIES_TELCO":
                monitor.append("Check whether Free Cash Flow comfortably covers dividends and capex funding.")
            elif sector_model == "PLANTATION_ENERGY":
                monitor.append("Evaluate earnings at mid-cycle commodity prices rather than peak-cycle P/E.")
            else:
                if op_margin >= 0.10:
                    q += 6
                    improving.append(f"Solid operating margin ({op_margin*100:.1f}%).")
                monitor.append("Track 4-quarter operating margin stability, inventory turnover, and cash collection.")
            evidence.append(f"Op. Margin {op_margin*100:.1f}%")

        if rev_g is not None:
            if rev_g >= 0.08:
                improving.append(f"Revenue growing {rev_g*100:.1f}% YoY.")
            elif rev_g <= -0.08:
                weakening.append(f"Revenue declined {rev_g*100:.1f}% YoY.")
        if fund.get("receivablesAlert"):
            q -= 6
            weakening.append(f"Forensic watch: Receivables grew {fund.get('receivablesGrowth', 'fast')} faster than revenue.")

        quality_score = max(10, min(98, q))
        cashflow_score = max(10, min(98, cf_s))
        evidence.append(f"Source: Yahoo Finance ({fund.get('updatedAt', 'N/A')}).")

    # 3. Valuation Pillar (Fair Value Gap + P/E / P/B)
    mid_fv = (lo + hi) / 2.0 if (lo > 0 and hi > 0) else 0.0
    upside = ((mid_fv - price) / price * 100.0) if (price > 0 and mid_fv > 0) else 0.0
    val_score = 50
    if mid_fv > 0 and price > 0:
        if price <= lo * 1.02:
            val_score = 82
        elif price <= mid_fv:
            val_score = 68
        elif price <= hi:
            val_score = 52
        else:
            val_score = 28
    if sector_model in ("BANK", "REIT") and pb > 0:
        if pb <= 1.05:
            val_score = min(96, val_score + 10)
        elif pb >= 2.0:
            val_score = max(15, val_score - 10)

    # 4. Timing Pillar (RSI 14 + Momentum)
    timing_score = 50
    if 32 <= rsi <= 48:
        timing_score = 78
    elif rsi < 32:
        timing_score = 68
    elif rsi <= 60:
        timing_score = 58
    elif rsi <= 70:
        timing_score = 38
    else:
        timing_score = 22
    trend_score = max(20, min(90, int(round(55 + chg * 5))))

    if not improving:
        improving.append("No standout positive catalyst verified from current financial cache.")
    if not weakening:
        weakening.append("No major balance-sheet red flag detected in cached statements.")
    if not monitor:
        monitor.append("Review next quarterly earnings announcement on Bursa Malaysia for margin and cash-flow continuity.")

    if conf_label == "INSUFFICIENT" or quality_score is None:
        verdict = "Insufficient Evidence (Bukti belum cukup)"
    elif quality_score >= 75 and val_score >= 65:
        verdict = "High Quality • Attractive Valuation"
    elif quality_score >= 75:
        verdict = "High Quality • Wait for Better Entry"
    elif quality_score >= 55:
        verdict = "Monitor Recovery / Mixed Quality"
    else:
        verdict = "Caution • Weak Operating / Cash Quality"

    return {
        "sectorModel": sector_model,
        "qualityScore": quality_score,
        "cashflowScore": cashflow_score,
        "valuationScore": val_score,
        "timingScore": timing_score,
        "trendScore": trend_score,
        "dataConfidence": conf_label,
        "confidenceScore": conf_score,
        "verdict": verdict,
        "improving": " ".join(improving[:2]),
        "weakening": " ".join(weakening[:2]),
        "evidence": " · ".join(evidence),
        "monitorNext": " ".join(monitor[:2]),
    }


def _fetch_fundamentals_yahoo(ticker: str, stock: dict | None = None) -> dict | None:
    if yf is None:
        return None
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"

    # Yahoo Finance uses 4-digit Bursa stock codes (e.g. 1155.KL for MAYBANK.KL)
    candidates: list[str] = []
    if stock:
        yf_code_sym = _ticker_for_yahoo(stock)
        if yf_code_sym:
            candidates.append(yf_code_sym)
    if tk not in candidates:
        candidates.append(tk)

    try:
        info = {}
        inc = bs = cf = None
        used_sym = candidates[0]

        for sym in candidates:
            tkr = yf.Ticker(sym)
            try:
                cand_info = tkr.info or {}
                if not isinstance(cand_info, dict):
                    cand_info = {}
            except Exception:
                cand_info = {}
            try:
                cand_inc = tkr.income_stmt
            except Exception:
                cand_inc = None
            try:
                cand_bs = tkr.balance_sheet
            except Exception:
                cand_bs = None
            try:
                cand_cf = tkr.cashflow
            except Exception:
                cand_cf = None

            has_fin = any(
                df is not None and not getattr(df, "empty", True)
                for df in (cand_inc, cand_bs, cand_cf)
            )
            has_info = bool(
                cand_info.get("longBusinessSummary")
                or cand_info.get("totalRevenue")
                or cand_info.get("returnOnEquity")
                or cand_info.get("marketCap")
            )
            if has_fin or has_info:
                info, inc, bs, cf, used_sym = cand_info, cand_inc, cand_bs, cand_cf, sym
                break

        if not info and inc is None and bs is None and cf is None:
            return None

        summary = str(info.get("longBusinessSummary") or "").strip()
        if len(summary) > 520:
            summary = summary[:517].rsplit(" ", 1)[0] + "..."
        sector = str(info.get("sector") or "")
        industry = str(info.get("industry") or "")
        cat = str((stock or {}).get("category") or sector or "Main")
        sector_model = _route_sector_model(cat, sector, industry, tk)

        # Multi-year annual arrays (up to 4 years from yfinance)
        ebit_vals = _df_row_vals(inc, ["EBIT", "Operating Income", "Total Operating Income As Reported"], 4)
        tax_vals = _df_row_vals(inc, ["Tax Provision"], 4)
        pretax_vals = _df_row_vals(inc, ["Pretax Income"], 4)
        int_vals = _df_row_vals(inc, ["Interest Expense", "Interest Expense Non Operating"], 4)
        ni_vals = _df_row_vals(inc, ["Net Income", "Net Income Common Stockholders"], 4)
        rev_vals = _df_row_vals(inc, ["Total Revenue", "Operating Revenue"], 4)

        debt_vals = _df_row_vals(bs, ["Total Debt"], 4)
        eq_vals = _df_row_vals(bs, ["Stockholders Equity", "Total Equity Gross Minority Interest", "Common Stock Equity"], 4)
        cash_vals = _df_row_vals(bs, ["Cash And Cash Equivalents", "Cash Cash Equivalents And Short Term Investments"], 4)
        assets_vals = _df_row_vals(bs, ["Total Assets"], 4)
        st_debt_vals = _df_row_vals(bs, ["Current Debt", "Current Debt And Capital Lease Obligation"], 4)
        rec_vals = _df_row_vals(bs, ["Accounts Receivable", "Receivables", "Net Receivables"], 4)

        cfo_vals = _df_row_vals(cf, ["Operating Cash Flow", "Cash Flow From Continuing Operating Activities"], 4)
        capex_vals = _df_row_vals(cf, ["Capital Expenditure"], 4)

        # ROIC per year: NOPAT / Invested Capital (Debt + Equity - Cash)
        roics = []
        n_yrs = min(len(ebit_vals), len(eq_vals))
        for i in range(n_yrs):
            ebit = ebit_vals[i]
            eq = eq_vals[i]
            debt = debt_vals[i] if i < len(debt_vals) else 0.0
            cash = cash_vals[i] if i < len(cash_vals) else 0.0
            inv_cap = debt + eq - cash
            if inv_cap <= 0:
                inv_cap = eq
            if inv_cap > 0:
                tax_rate = 0.24
                if i < len(tax_vals) and i < len(pretax_vals) and pretax_vals[i] > 0:
                    tax_rate = max(0.0, min(0.35, tax_vals[i] / pretax_vals[i]))
                nopat = ebit * (1.0 - tax_rate)
                roics.append(nopat / inv_cap)
        roic_med = _median(roics)

        cfo_tot = sum(cfo_vals) if cfo_vals else info.get("operatingCashflow")
        ni_tot = sum(ni_vals) if ni_vals else info.get("netIncomeToCommon")
        cfo_to_ni = (float(cfo_tot) / float(ni_tot)) if (cfo_tot is not None and ni_tot is not None and float(ni_tot) > 0) else None

        fcf_num = None
        if cfo_vals and capex_vals:
            fcf_num = cfo_vals[0] - abs(capex_vals[0])
        elif info.get("freeCashflow") is not None:
            fcf_num = float(info.get("freeCashflow"))

        ic_num = None
        stress_ok = None
        if ebit_vals and int_vals and abs(int_vals[0]) > 0:
            ic_num = ebit_vals[0] / abs(int_vals[0])
            stress_ok = (ebit_vals[0] * 0.70) >= abs(int_vals[0])

        op_margin = info.get("operatingMargins")
        if op_margin is None and ebit_vals and rev_vals and rev_vals[0] > 0:
            op_margin = ebit_vals[0] / rev_vals[0]
        gearing = (debt_vals[0] / assets_vals[0]) if (debt_vals and assets_vals and assets_vals[0] > 0) else None
        rec_growth = ((rec_vals[0] - rec_vals[1]) / abs(rec_vals[1])) if (len(rec_vals) >= 2 and abs(rec_vals[1]) > 0) else None
        rev_yoy = ((rev_vals[0] - rev_vals[1]) / abs(rev_vals[1])) if (len(rev_vals) >= 2 and abs(rev_vals[1]) > 0) else info.get("revenueGrowth")
        rec_alert = bool(rec_growth is not None and rev_yoy is not None and rec_growth > max(0.15, float(rev_yoy) + 0.15))

        rev = info.get("totalRevenue") or (rev_vals[0] if rev_vals else None)
        rev_g = info.get("revenueGrowth")
        ni = info.get("netIncomeToCommon") or (ni_vals[0] if ni_vals else None)
        pm = info.get("profitMargins")
        roe = info.get("returnOnEquity")
        de = info.get("debtToEquity")
        ocf = info.get("operatingCashflow") or (cfo_vals[0] if cfo_vals else None)
        mcap = info.get("marketCap")

        result = {
            "ticker": tk,
            "yahooSymbol": used_sym,
            "sectorModel": sector_model,
            "summary": summary or "",
            "sector": sector,
            "industry": industry,
            "marketCap": _fmt_rm_big(mcap),
            "revenue": _fmt_rm_big(rev),
            "revenueGrowth": _fmt_pct_val(rev_g) if rev_g is not None else "—",
            "revGrowthNum": float(rev_g) if rev_g is not None else None,
            "netIncome": _fmt_rm_big(ni),
            "profitMargin": _fmt_pct_val(pm) if pm is not None else "—",
            "profitMarginNum": float(pm) if pm is not None else None,
            "opMargin": _fmt_pct_val(op_margin) if op_margin is not None else "—",
            "opMarginNum": float(op_margin) if op_margin is not None else None,
            "roe": _fmt_pct_val(roe) if roe is not None else "—",
            "roeNum": float(roe) if roe is not None else None,
            "debtToEquity": f"{float(de):.1f}%" if de is not None else "—",
            "debtToEquityNum": float(de) if de is not None else None,
            "gearing": _fmt_pct_val(gearing) if gearing is not None else "—",
            "gearingNum": float(gearing) if gearing is not None else None,
            "operatingCashflow": _fmt_rm_big(ocf),
            "roicMedian": f"{roic_med*100:.1f}% ({len(roics)}Y)" if roic_med is not None else "—",
            "roicMedianNum": round(roic_med, 4) if roic_med is not None else None,
            "roicYears": len(roics),
            "cfoTotal": _fmt_rm_big(cfo_tot),
            "cfoTotalNum": float(cfo_tot) if cfo_tot is not None else None,
            "niTotal": _fmt_rm_big(ni_tot),
            "niTotalNum": float(ni_tot) if ni_tot is not None else None,
            "cfoToNi": f"{cfo_to_ni:.2f}x" if cfo_to_ni is not None else ("Neg NI" if (ni_tot is not None and float(ni_tot) <= 0) else "—"),
            "cfoToNiNum": round(cfo_to_ni, 3) if cfo_to_ni is not None else None,
            "fcf": _fmt_rm_big(fcf_num),
            "fcfNum": float(fcf_num) if fcf_num is not None else None,
            "interestCoverage": f"{ic_num:.1f}x" if ic_num is not None else "—",
            "interestCoverageNum": round(ic_num, 2) if ic_num is not None else None,
            "stress30Pass": stress_ok,
            "cash": _fmt_rm_big(cash_vals[0]) if cash_vals else "—",
            "shortTermDebt": _fmt_rm_big(st_debt_vals[0]) if st_debt_vals else "—",
            "receivablesGrowth": _fmt_pct_val(rec_growth) if rec_growth is not None else "—",
            "receivablesAlert": rec_alert,
            "updatedAt": _now_myt(),
        }
        result["pillars"] = _evaluate_four_pillars(stock, result)
        return result
    except Exception:
        return None


def _log_evaluation_snapshot(stock: dict, fund: dict | None = None) -> None:
    if not stock or float(stock.get("price") or 0.0) <= 0:
        return
    tk = str(stock.get("ticker") or "").upper()
    today = _now_myt_dt().strftime("%Y-%m-%d")
    rows = load_eval_log()
    if any(r.get("ticker") == tk and r.get("date") == today for r in rows[:120]):
        return
    pil = (fund or {}).get("pillars") or _evaluate_four_pillars(stock, fund or {"ticker": tk, "updatedAt": _now_myt()})
    rows.insert(0, {
        "ticker": tk,
        "date": today,
        "loggedAt": _now_myt(),
        "price": float(stock.get("price") or 0.0),
        "category": str(stock.get("category") or "Other"),
        "sectorModel": pil.get("sectorModel", "GENERAL"),
        "qualityScore": pil.get("qualityScore"),
        "cashflowScore": pil.get("cashflowScore", 50),
        "valuationScore": pil.get("valuationScore", 50),
        "trendScore": pil.get("trendScore", 50),
        "timingScore": pil.get("timingScore", 50),
        "dataConfidence": pil.get("dataConfidence", "INSUFFICIENT"),
        "verdict": pil.get("verdict", ""),
    })
    save_eval_log(rows)


RISK_FLAGS_FILE = DATA_DIR / "risk_flags.json"

DEFAULT_RISK_FLAGS = {
    "MYEG.KL": {"flag": "LEGAL/DEBT", "exclude": True, "reason": "Bursa legal proceedings / sukuk & JPJ issues (example red-flag guard)"},
    "0138.KL": {"flag": "LEGAL/DEBT", "exclude": True, "reason": "Zetrix AI / MyEG legal & debt red-flag guard"},
}


def load_risk_flags() -> dict:
    if RISK_FLAGS_FILE.exists():
        try:
            d = json.loads(RISK_FLAGS_FILE.read_text(encoding="utf-8"))
            if isinstance(d, dict):
                return d
        except Exception:
            pass
    return json.loads(json.dumps(DEFAULT_RISK_FLAGS))


def save_risk_flags(flags: dict) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    RISK_FLAGS_FILE.write_text(json.dumps(flags, indent=2), encoding="utf-8")


def _risk_guard_for(s: dict, flags: dict | None = None) -> dict | None:
    rf = flags if flags is not None else load_risk_flags()
    tk = str(s.get("ticker") or "").upper()
    code = str(s.get("code") or "").strip()
    if tk in rf:
        return rf[tk]
    if code and f"{code}.KL" in rf:
        return rf[f"{code}.KL"]
    # Dynamic penny/distress guard: price < RM0.10 or extreme RSI >= 78
    p = float(s.get("price") or 0.0)
    if 0 < p < 0.10:
        return {"flag": "PENNY/DISTRESSED", "exclude": True, "reason": f"Price below RM0.10 (RM{p:.3f})"}
    return None

CLOSED_TRADES_FILE = DATA_DIR / "closed_trades.json"
LEARNING_AUDIT_FILE = DATA_DIR / "learning_audit.json"
BASELINE_MODEL_FILE = DATA_DIR / "model_baseline.json"


def load_closed_trades() -> list[dict]:
    if CLOSED_TRADES_FILE.exists():
        try:
            d = json.loads(CLOSED_TRADES_FILE.read_text(encoding="utf-8"))
            if isinstance(d, list):
                return d
        except Exception:
            pass
    return []


def save_closed_trades(rows: list[dict]) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    CLOSED_TRADES_FILE.write_text(json.dumps(rows[-500:], indent=2), encoding="utf-8")


def load_learning_audit() -> list[dict]:
    if LEARNING_AUDIT_FILE.exists():
        try:
            d = json.loads(LEARNING_AUDIT_FILE.read_text(encoding="utf-8"))
            if isinstance(d, list):
                return d
        except Exception:
            pass
    return []


def append_learning_audit(entry: dict) -> list[dict]:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    rows = load_learning_audit()
    rows.insert(0, entry)
    rows = rows[:100]
    LEARNING_AUDIT_FILE.write_text(json.dumps(rows, indent=2), encoding="utf-8")
    return rows


def ensure_baseline_model(m: dict) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    if not BASELINE_MODEL_FILE.exists():
        BASELINE_MODEL_FILE.write_text(json.dumps(m, indent=2), encoding="utf-8")


def compute_market_regime(stocks: list[dict]) -> dict:
    valid = [s for s in (stocks or []) if isinstance(s, dict) and float(s.get("price") or 0) > 0]
    tot = len(valid) or 1
    buy_n = sum(1 for s in valid if s.get("status") == "BUY ZONE")
    over_n = sum(1 for s in valid if s.get("status") == "OVERVALUED")
    avg_rsi = round(sum(float(s.get("rsi") or 50) for s in valid) / tot, 1) if valid else 50.0
    breadth_score = ((buy_n - over_n) / tot) * 100.0
    news_scores = []
    for line in NEWS_DIGEST_LINES:
        u = line.upper()
        if "[BULLISH]" in u:
            news_scores.append(1.0)
        elif "[CAUTIOUS]" in u:
            news_scores.append(-1.0)
        else:
            news_scores.append(0.0)
    news_avg = round(sum(news_scores) / (len(news_scores) or 1), 2)
    if avg_rsi >= 65 or over_n > buy_n * 1.6:
        regime = "GREED / OVEREXTENDED"
        lot_cap_mult = 0.7
    elif avg_rsi <= 38 or buy_n > over_n * 1.8:
        regime = "FEAR / ACCUMULATE"
        lot_cap_mult = 1.15
    else:
        regime = "NEUTRAL / BALANCED"
        lot_cap_mult = 1.0
    return {
        "regime": regime,
        "lot_cap_mult": lot_cap_mult,
        "avg_rsi": avg_rsi,
        "buy_zone_pct": round((buy_n / tot) * 100.0, 1),
        "overvalued_pct": round((over_n / tot) * 100.0, 1),
        "news_sentiment_avg": news_avg,
    }

SIGNALS_FILE = DATA_DIR / "signals_history.json"

DEFAULT_SIGNALS_HISTORY = [
    {"ticker": "TM.KL", "date": "Dec 12", "entry": 6.22, "exit": 6.38, "ret": 2.6, "status": "OPEN", "logo": "TM", "bg": "#2563EB", "fg": "#FFFFFF"},
    {"ticker": "INARI.KL", "date": "Nov 28", "entry": 2.74, "exit": 2.98, "ret": 8.8, "status": "WIN", "logo": "IN", "bg": "#4338CA", "fg": "#FFFFFF"},
    {"ticker": "PBBANK.KL", "date": "Nov 15", "entry": 4.18, "exit": 4.46, "ret": 6.7, "status": "WIN", "logo": "PB", "bg": "#BE123C", "fg": "#FFFFFF"},
    {"ticker": "MYEG.KL", "date": "Nov 10", "entry": 0.90, "exit": 0.94, "ret": 4.4, "status": "OPEN", "logo": "MY", "bg": "#0EA5E9", "fg": "#FFFFFF"},
    {"ticker": "SUNWAY.KL", "date": "Nov 08", "entry": 4.62, "exit": 4.41, "ret": -4.5, "status": "LOSS", "logo": "SW", "bg": "#EA580C", "fg": "#FFFFFF"},
    {"ticker": "TENAGA.KL", "date": "Nov 02", "entry": 13.40, "exit": 13.86, "ret": 3.4, "status": "OPEN", "logo": "TN", "bg": "#1D4ED8", "fg": "#FFFFFF"},
]


def load_signals_history() -> list[dict]:
    if SIGNALS_FILE.exists():
        try:
            data = json.loads(SIGNALS_FILE.read_text(encoding="utf-8"))
            if isinstance(data, list) and data:
                return data
        except Exception:
            pass
    return json.loads(json.dumps(DEFAULT_SIGNALS_HISTORY))


def save_signals_history(rows: list[dict]) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    SIGNALS_FILE.write_text(json.dumps(rows, indent=2), encoding="utf-8")

PAPER_FILE = DATA_DIR / "paper_trade.json"


def load_paper_trade() -> dict:
    default = {"cash": 10000.0, "day": 0, "positions": {}}
    if PAPER_FILE.exists():
        try:
            d = json.loads(PAPER_FILE.read_text(encoding="utf-8"))
            if isinstance(d, dict) and isinstance(d.get("positions"), dict):
                return {
                    "cash": float(d.get("cash") or 0.0),
                    "day": int(d.get("day") or 0),
                    "positions": d["positions"],
                }
        except Exception:
            pass
    return default


def save_paper_trade(pt: dict) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    PAPER_FILE.write_text(json.dumps(pt, indent=2), encoding="utf-8")


def save_stocks(rows: list[dict]) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    STOCKS_FILE.write_text(json.dumps(rows, indent=2), encoding="utf-8")


def load_model() -> dict:
    if STATE_FILE.exists():
        try:
            data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict) and "weights" in data and isinstance(data["weights"], list):
                return data
        except Exception:
            pass
    return json.loads(json.dumps(DEFAULT_MODEL))


def _score_stock_with_weights(stock: dict, fund: dict | None, weights: list[dict]) -> int:
    pil = (fund or {}).get("pillars") or _evaluate_four_pillars(stock, fund or {"ticker": stock.get("ticker", ""), "updatedAt": _now_myt()})
    w_map = {str(w.get("key") or ""): float(w.get("weight") or 0.0) for w in weights}
    q_s = float(pil.get("qualityScore")) if pil.get("qualityScore") is not None else 50.0
    cf_s = float(pil.get("cashflowScore") or 50.0)
    v_s = float(pil.get("valuationScore") or 50.0)
    tr_s = float(pil.get("trendScore") or 50.0)
    ti_s = float(pil.get("timingScore") or 50.0)
    total_w = (w_map.get("quality", 30) + w_map.get("cashflow", 22) + w_map.get("valuation", 22) + w_map.get("trend", 14) + w_map.get("timing", 12)) or 100.0
    score = (
        q_s * w_map.get("quality", 30)
        + cf_s * w_map.get("cashflow", 22)
        + v_s * w_map.get("valuation", 22)
        + tr_s * w_map.get("trend", 14)
        + ti_s * w_map.get("timing", 12)
    ) / total_w
    # Cap conviction if data confidence is insufficient
    if pil.get("dataConfidence") == "INSUFFICIENT":
        score = min(score, 62.0)
    return int(round(max(15, min(98, score))))


def run_learning_cycle(signals: list[dict] | None = None, trigger: str = "manual", horizon_days: int = 30) -> dict:
    m = load_model()
    # Migrate legacy weight schema cleanly
    if not m.get("weights") or "key" not in m["weights"][0]:
        m["weights"] = json.loads(json.dumps(DEFAULT_MODEL["weights"]))
    ensure_baseline_model(m)
    stocks = load_stocks()
    fund_cache = load_fundamentals_cache()
    stock_map = {str(s.get("ticker", "")).upper(): s for s in stocks}
    closed_trades = load_closed_trades()
    paper = load_paper_trade()
    positions = paper.get("positions") if isinstance(paper, dict) else {}
    eval_log = load_eval_log()

    # Auto-log fresh snapshots for top active priced counters
    for s in stocks[:25]:
        if float(s.get("price") or 0.0) > 0:
            tk = str(s.get("ticker") or "").upper()
            _log_evaluation_snapshot(s, fund_cache.get(tk))
    eval_log = load_eval_log()

    samples: list[dict] = []
    source_used = "none"
    stale_skipped = 0

    # Phase 1a: Realized closed trades
    if closed_trades:
        source_used = "closed_trades"
        for tr in closed_trades:
            tk = str(tr.get("ticker") or "").upper()
            ret_pct = float(tr.get("ret_pct") or 0.0)
            st = stock_map.get(tk, {})
            pil = (fund_cache.get(tk) or {}).get("pillars") or _evaluate_four_pillars(st, fund_cache.get(tk) or {})
            samples.append({"ticker": tk, "cat": str(tr.get("category") or st.get("category") or "Other"), "ret": ret_pct, "pil": pil})

    # Phase 1b: Forward-tracked evaluation snapshots (where price moved since logged)
    if not samples and eval_log:
        for snap in eval_log:
            tk = str(snap.get("ticker") or "").upper()
            ep = float(snap.get("price") or 0.0)
            cp = float(stock_map.get(tk, {}).get("price") or 0.0)
            if ep > 0 and cp > 0 and abs(cp - ep) / ep >= 0.002:
                ret_pct = ((cp - ep) / ep) * 100.0
                samples.append({
                    "ticker": tk,
                    "cat": str(snap.get("category") or "Other"),
                    "ret": ret_pct,
                    "pil": {
                        "qualityScore": snap.get("qualityScore"),
                        "cashflowScore": snap.get("cashflowScore", 50),
                        "valuationScore": snap.get("valuationScore", 50),
                        "trendScore": snap.get("trendScore", 50),
                        "timingScore": snap.get("timingScore", 50),
                    },
                })
        if samples:
            source_used = "evaluation_snapshots"

    # Phase 1c: Active paper positions
    if not samples and isinstance(positions, dict) and positions:
        source_used = "paper_positions"
        for tk_raw, pos in positions.items():
            tk = str(tk_raw).upper()
            lots = int(pos.get("lots") or 0)
            avg_p = float(pos.get("avgPrice") or 0.0)
            curr_p = float(pos.get("currPrice") or 0.0)
            if lots > 0 and avg_p > 0 and curr_p > 0:
                ret_pct = ((curr_p - avg_p) / avg_p) * 100.0
                st = stock_map.get(tk, {})
                pil = (fund_cache.get(tk) or {}).get("pillars") or _evaluate_four_pillars(st, fund_cache.get(tk) or {})
                samples.append({"ticker": tk, "cat": str(st.get("category") or "Other"), "ret": ret_pct, "pil": pil})
            else:
                stale_skipped += 1

    # Phase 1d: Closed signal history fallback
    sig_rows = signals if signals is not None else load_signals_history()
    if not samples and sig_rows:
        source_used = "signals_history"
        for s in sig_rows:
            if str(s.get("status", "")).upper() in ("WIN", "LOSS"):
                tk = str(s.get("ticker") or "").upper()
                st = stock_map.get(tk, {})
                pil = (fund_cache.get(tk) or {}).get("pillars") or _evaluate_four_pillars(st, fund_cache.get(tk) or {})
                samples.append({"ticker": tk, "cat": str(st.get("category") or "Other"), "ret": float(s.get("ret") or 0.0), "pil": pil})

    returns = [x["ret"] for x in samples]
    wins = sum(1 for r in returns if r > 0)
    bench = load_benchmark()
    klci_ret = float(bench.get("ret30d") or 0.0)
    if returns:
        n = len(returns)
        win_rate = round((wins / n) * 100.0, 1)
        avg_ret = round(sum(returns) / n, 1)
        eq = 100.0
        peak = 100.0
        max_dd = 0.0
        for r in returns:
            eq = eq * (1.0 + r / 100.0)
            if eq > peak:
                peak = eq
            dd = ((eq - peak) / peak) * 100.0
            if dd < max_dd:
                max_dd = dd
        m["evaluated"] = n
        m["winRate"] = win_rate
        m["avgRet"] = avg_ret
        m["klciRet30d"] = klci_ret
        m["alphaVsKlci"] = round(avg_ret - klci_ret, 2)
        m["maxDrawdown"] = round(max_dd, 2)
    else:
        win_rate = 0.0
        avg_ret = 0.0
        m["evaluated"] = 0
        m["winRate"] = 0.0
        m["avgRet"] = 0.0
        m["klciRet30d"] = klci_ret
        m["alphaVsKlci"] = 0.0
        m["maxDrawdown"] = 0.0

    # Phase 2: Dynamic sector accuracy
    cat_buckets: dict[str, list[float]] = {}
    for x in samples:
        cat_buckets.setdefault(x["cat"], []).append(x["ret"])
    if cat_buckets:
        dyn_cats = []
        for cat, rets in sorted(cat_buckets.items(), key=lambda kv: len(kv[1]), reverse=True)[:6]:
            w_cnt = sum(1 for r in rets if r > 0)
            dyn_cats.append({"cat": cat, "rate": int(round((w_cnt / len(rets)) * 100))})
        m["catAccuracy"] = dyn_cats

    # Phase 3: Factor-Attributed Bounded Adaptive Weight Learning (min 8%, max 40%, sum = 100%)
    weights = m["weights"]
    guard_status = "held_low_sample"
    if len(samples) >= 3:
        factor_keys = [
            ("quality", "qualityScore"),
            ("cashflow", "cashflowScore"),
            ("valuation", "valuationScore"),
            ("trend", "trendScore"),
            ("timing", "timingScore"),
        ]
        factor_edge: dict[str, float] = {}
        for fkey, pfield in factor_keys:
            high_rets = [x["ret"] for x in samples if (x["pil"].get(pfield) or 50) >= 65]
            low_rets = [x["ret"] for x in samples if (x["pil"].get(pfield) or 50) < 65]
            if high_rets:
                hr = sum(1 for r in high_rets if r > 0) / len(high_rets)
                lr = (sum(1 for r in low_rets if r > 0) / len(low_rets)) if low_rets else (wins / len(samples))
                factor_edge[fkey] = hr - lr
            else:
                factor_edge[fkey] = 0.0

        raw_new = []
        for w in weights:
            k = w.get("key", "")
            edge = factor_edge.get(k, 0.0)
            step = 1 if edge > 0.05 else (-1 if edge < -0.05 else 0)
            nw = max(8, min(40, int(w["weight"]) + step))
            raw_new.append((w, nw))

        # Normalize to exactly 100
        tot = sum(nw for _, nw in raw_new) or 100
        norm = [int(round(nw * 100.0 / tot)) for _, nw in raw_new]
        diff = 100 - sum(norm)
        if diff != 0:
            norm[0] = max(8, min(40, norm[0] + diff))
        deltas = []
        for (w, _), nw in zip(raw_new, norm):
            d = nw - int(w["weight"])
            w["delta"] = round(float(w.get("delta") or 0.0) + d, 1)
            w["weight"] = nw
            deltas.append(d)
        guard_status = "adapted" if any(d != 0 for d in deltas) else "stable"

        # Phase 4: Re-score stocks dynamically with learned weights (Quality stays isolated)
        changed_stocks = False
        for s in stocks:
            tk = str(s.get("ticker") or "").upper()
            f = fund_cache.get(tk)
            if f:
                new_conv = _score_stock_with_weights(s, f, weights)
                if int(s.get("conv") or 0) != new_conv:
                    s["conv"] = new_conv
                    changed_stocks = True
        if changed_stocks:
            save_stocks(stocks)

    regime_info = compute_market_regime(stocks)
    m["regime"] = regime_info
    m["horizonDays"] = int(horizon_days)
    m["sourceUsed"] = source_used
    m["snapshotsLogged"] = len(eval_log)
    m["lastCycle"] = _now_myt()

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(json.dumps(m, indent=2), encoding="utf-8")

    append_learning_audit({
        "at": m["lastCycle"],
        "trigger": trigger,
        "horizon_days": int(horizon_days),
        "source": source_used,
        "samples": m["evaluated"],
        "snapshots": len(eval_log),
        "stale_skipped": stale_skipped,
        "win_rate": m["winRate"],
        "avg_ret": m["avgRet"],
        "guard": guard_status,
        "regime": regime_info["regime"],
    })
    return m


def _parse_csv_text(raw: str, source_tag: str = "csv") -> list[dict]:
    rows = []
    reader = csv.DictReader(io.StringIO(raw))
    for r in reader:
        rl = {(k or "").strip().lower(): (v or "").strip() for k, v in r.items() if k}
        sym = (
            rl.get("ticker") or rl.get("sym") or rl.get("symbol")
            or rl.get("short_name") or rl.get("stock") or rl.get("name") or ""
        ).upper()
        if not sym:
            continue
        if not sym.endswith(".KL"):
            sym = f"{sym}.KL"
        code = rl.get("code") or rl.get("stock_code") or rl.get("stock code") or ""
        if code.isdigit() and len(code) < 4:
            code = code.zfill(4)
        has_price_rm = "price_rm" in rl and str(rl.get("price_rm") or "").strip() not in ("", "-", "—", "N/A", "nan", "None")
        if has_price_rm:
            p = _sanitize_price(_safe_float(rl.get("price_rm"), 0.0))
        else:
            raw_p = _safe_float(rl.get("close") or rl.get("last") or rl.get("last_price") or rl.get("price"), 0.0)
            p = _sanitize_price(raw_p)
        fv = _sanitize_price(_safe_float(rl.get("fv") or rl.get("fair_value") or rl.get("fair value"), 0.0))
        lo_raw = _safe_float(rl.get("fairlow") or rl.get("fair_low"), -1.0)
        hi_raw = _safe_float(rl.get("fairhigh") or rl.get("fair_high"), -1.0)
        if lo_raw > 0 and hi_raw > 0:
            lo, hi = lo_raw, hi_raw
        elif fv > 0:
            lo, hi = fv * 0.92, fv * 1.08
        elif p > 0:
            lo, hi = p * 0.92, p * 1.10
        else:
            lo, hi = 0.0, 0.0
        sh = _to_bool(rl.get("shariah") or rl.get("syariah") or rl.get("is_shariah") or "false")
        st = _calc_status(p, lo, hi)
        cat = rl.get("sector") or rl.get("category") or rl.get("board") or "Main"
        pe_raw = rl.get("pe") or rl.get("p/e") or rl.get("per") or ""
        pb_raw = rl.get("pb") or rl.get("p/b") or rl.get("pbr") or ""
        dy_raw = rl.get("yield") or rl.get("dy") or rl.get("dividend_yield_pct") or rl.get("dividend_yield") or ""
        pe_v = f"{_safe_float(pe_raw):.2f}x" if pe_raw and pe_raw not in ("-", "—", "N/A", "nan", "None") else "—"
        pb_v = f"{_safe_float(pb_raw):.2f}x" if pb_raw and pb_raw not in ("-", "—", "N/A", "nan", "None") else "—"
        dy_v = f"{_safe_float(dy_raw):.2f}%" if dy_raw and dy_raw not in ("-", "—", "N/A", "nan", "None") else "—"
        conv_v = int(round(_safe_float(rl.get("conv") or rl.get("ai") or rl.get("score") or rl.get("total_score"), 72)))
        if conv_v <= 10:
            conv_v = min(95, max(45, conv_v * 10))
        url_val = (rl.get("url") or "").strip()
        explicit_dom = (rl.get("domain") or "").strip()
        if not explicit_dom and url_val:
            try:
                host = (urlparse(url_val).hostname or "").lower()
                if host.startswith("www."):
                    host = host[4:]
                if host and host != "scoreyourstock.com":
                    explicit_dom = host
            except Exception:
                pass
        domain = _lookup_domain(sym, explicit_dom)
        short_sym = (rl.get("short_name") or "").strip().upper()
        badge_txt = (short_sym[:2] if short_sym else sym.replace(".KL", "")[:2]) or "KL"
        rows.append({
            "code": code,
            "ticker": sym,
            "name": rl.get("name") or rl.get("company") or rl.get("company_name") or sym.replace(".KL", ""),
            "category": cat,
            "shariah": sh,
            "price": round(p, 3),
            "changePct": round(_safe_float(rl.get("changepct") or rl.get("delta") or rl.get("change_pct"), 0.0), 2),
            "fairLow": round(lo, 2),
            "fairHigh": round(hi, 2),
            "status": st,
            "conv": min(99, max(30, conv_v)),
            "pe": pe_v if pe_v else "—",
            "pb": pb_v if pb_v else "—",
            "yield": dy_v if dy_v else "—",
            "rsi": int(round(_safe_float(rl.get("rsi"), 50))),
            "logo": badge_txt,
            "domain": domain,
            "bg": "#059669" if sh else "#334155",
            "fg": "#FFFFFF",
            "spark": [round(p * 0.98, 3), round(p * 0.99, 3), round(p, 3)] if p > 0 else [1, 1],
            "styleGroup": (rl.get("stylegroup") or rl.get("style_group") or "").strip() or _infer_style_group({"category": cat, "ticker": sym, "yield": dy_v, "pe": pe_v}),
            "note": rl.get("note") or f"Loaded from {source_tag.upper()} ({cat}).",
            "source": source_tag,
        })
    return rows


def _fetch_single_yahoo(s: dict) -> bool:
    if yf is None:
        return False
    code = str(s.get("code", "")).strip()
    ticker = f"{code}.KL" if code else str(s.get("ticker", "")).strip()
    if not ticker:
        return False
    if not ticker.endswith(".KL"):
        ticker = f"{ticker}.KL"
    try:
        hist = yf.Ticker(ticker).history(period="1mo")
        if hist is not None and not hist.empty and len(hist["Close"]) >= 2:
            closes = [round(float(x), 3) for x in hist["Close"].dropna().tolist()]
            last_p = _sanitize_price(closes[-1])
            prev_p = _sanitize_price(closes[-2])
            if last_p <= 0:
                return False
            delta = ((last_p - prev_p) / prev_p * 100.0) if prev_p else 0.0
            s["price"] = round(last_p, 3)
            s["changePct"] = round(delta, 2)
            s["rsi"] = _calc_rsi(closes)
            s["spark"] = closes[-6:] if len(closes) >= 6 else closes
            if float(s.get("fairLow", 0)) <= 0 or float(s.get("fairHigh", 0)) <= 0:
                s["fairLow"] = round(last_p * 0.92, 2)
                s["fairHigh"] = round(last_p * 1.10, 2)
            if "Volume" in hist:
                try:
                    vols = hist["Volume"].dropna().tolist()[-10:]
                    cls_t = hist["Close"].dropna().tolist()[-len(vols):]
                    if vols and cls_t:
                        adtv = sum(float(c) * float(v) for c, v in zip(cls_t, vols)) / len(vols)
                        s["adtvRm"] = round(adtv, 0)
                        s["liquidity"] = "LIQUID" if adtv >= ADTV_MIN_RM else "THIN"
                except Exception:
                    pass
            s["status"] = _calc_status(s["price"], float(s.get("fairLow", 0)), float(s.get("fairHigh", 0)))
            s["source"] = "yahoo"
            return True
    except Exception:
        return False
    return False


def _ticker_for_yahoo(s: dict) -> str:
    code = str(s.get("code", "")).strip()
    ticker = f"{code}.KL" if code else str(s.get("ticker", "")).strip()
    if ticker and not ticker.endswith(".KL"):
        ticker = f"{ticker}.KL"
    return ticker.upper()


def _apply_history_df(s: dict, hist) -> bool:
    try:
        if hist is None or hist.empty or "Close" not in hist:
            return False
        closes = [round(float(x), 3) for x in hist["Close"].dropna().tolist()]
        if len(closes) < 2:
            return False
        last_p = _sanitize_price(closes[-1])
        prev_p = _sanitize_price(closes[-2])
        if last_p <= 0:
            return False
        delta = ((last_p - prev_p) / prev_p * 100.0) if prev_p else 0.0
        s["price"] = round(last_p, 3)
        s["changePct"] = round(delta, 2)
        s["rsi"] = _calc_rsi(closes)
        s["spark"] = closes[-6:] if len(closes) >= 6 else closes
        if float(s.get("fairLow", 0)) <= 0 or float(s.get("fairHigh", 0)) <= 0:
            s["fairLow"] = round(last_p * 0.92, 2)
            s["fairHigh"] = round(last_p * 1.10, 2)
        if "Volume" in hist:
            try:
                vols = hist["Volume"].dropna().tolist()[-10:]
                cls_t = hist["Close"].dropna().tolist()[-len(vols):]
                if vols and cls_t:
                    adtv = sum(float(c) * float(v) for c, v in zip(cls_t, vols)) / len(vols)
                    s["adtvRm"] = round(adtv, 0)
                    s["liquidity"] = "LIQUID" if adtv >= ADTV_MIN_RM else "THIN"
            except Exception:
                pass
        s["status"] = _calc_status(s["price"], float(s.get("fairLow", 0)), float(s.get("fairHigh", 0)))
        s["source"] = "yahoo"
        return True
    except Exception:
        return False


def _run_batch_sync(batch_size: int = 80) -> None:
    SYNC_STATE["running"] = True
    try:
        stocks = load_stocks()
        total = len(stocks)
        SYNC_STATE["total"] = total
        if total == 0:
            return
        # Prioritize non-yahoo or high-conviction counters on first pass
        if SYNC_STATE["cursor"] == 0:
            stocks.sort(key=lambda x: (0 if x.get("source") != "yahoo" else 1, -int(x.get("conv") or 0)))
        start = SYNC_STATE["cursor"] % total
        end = min(total, start + batch_size)
        batch = stocks[start:end]
        updated = 0

        if yf is not None and len(batch) > 1:
            sym_map = {_ticker_for_yahoo(s): s for s in batch if _ticker_for_yahoo(s)}
            tickers = list(sym_map.keys())
            try:
                df = yf.download(
                    tickers=" ".join(tickers),
                    period="1mo",
                    group_by="ticker",
                    threads=True,
                    progress=False,
                    auto_adjust=False,
                )
                if df is not None and not df.empty:
                    if hasattr(df.columns, "levels") and len(df.columns.levels) > 1:
                        lvl0 = set(df.columns.get_level_values(0))
                        for t, s in sym_map.items():
                            if t in lvl0:
                                try:
                                    if _apply_history_df(s, df[t]):
                                        updated += 1
                                except Exception:
                                    pass
                    elif len(tickers) == 1:
                        if _apply_history_df(sym_map[tickers[0]], df):
                            updated += 1
            except Exception:
                pass

        # Fallback per-ticker only if batch download returned 0 updates
        if updated == 0:
            for s in batch:
                if _fetch_single_yahoo(s):
                    updated += 1

        save_stocks(stocks)
        pt = load_paper_trade()
        pos_map = pt.get("positions") or {}
        if pos_map:
            price_map = {str(x.get("ticker", "")).upper(): float(x.get("price") or 0.0) for x in stocks}
            changed = False
            for t, pos in pos_map.items():
                lp = price_map.get(str(t).upper(), 0.0)
                if lp > 0 and float(pos.get("currPrice") or 0.0) != lp:
                    pos["currPrice"] = lp
                    changed = True
            if changed:
                save_paper_trade(pt)
        SYNC_STATE["updated"] = updated
        SYNC_STATE["batch_end"] = end
        SYNC_STATE["cursor"] = 0 if end >= total else end
        SYNC_STATE["last_at"] = _now_myt()
        _sync_klci_benchmark()
        save_sync_state()
    finally:
        SYNC_STATE["running"] = False


CATEGORY_TARGET_WEIGHTS = {
    "Banking": 20,
    "Utilities": 20,
    "Telco": 15,
    "Tech": 15,
    "Plantation": 15,
    "Healthcare": 10,
    "Construction": 5,
}


def _suggest_category_allocation(stocks: list[dict]) -> list[tuple[str, int]]:
    if not stocks:
        return list(CATEGORY_TARGET_WEIGHTS.items())
    scores: dict[str, float] = {}
    for s in stocks:
        cat = str(s.get("category") or "Other").strip()
        base = float(CATEGORY_TARGET_WEIGHTS.get(cat, 8))
        status_boost = 1.35 if s.get("status") == "BUY ZONE" else (1.0 if s.get("status") == "PULLBACK" else 0.65)
        conv_factor = max(0.5, float(s.get("conv") or 70) / 75.0)
        scores[cat] = scores.get(cat, 0.0) + (base * 0.25 + status_boost * conv_factor)
    top_cats = sorted(scores.items(), key=lambda x: x[1], reverse=True)[:6]
    total = sum(v for _, v in top_cats) or 1.0
    alloc = [(cat, int(round(val / total * 100))) for cat, val in top_cats]
    diff = 100 - sum(pct for _, pct in alloc)
    if alloc and diff != 0:
        c0, p0 = alloc[0]
        alloc[0] = (c0, max(1, p0 + diff))
    return alloc


def _format_pool_section(title: str, pool: list[dict], limit: int = 3) -> list[str]:
    if not pool:
        return [f"{title}:", "  — No counters available in this filter."]
    candidates = sorted(
        [s for s in pool if s.get("status") == "BUY ZONE" and float(s.get("price") or 0) > 0 and not s.get("riskExcluded")],
        key=lambda x: (float(x.get("conv") or 0), -float(x.get("rsi") or 50)),
        reverse=True,
    )
    if not candidates:
        candidates = sorted(
            [s for s in pool if float(s.get("price") or 0) > 0],
            key=lambda x: float(x.get("conv") or 0),
            reverse=True,
        )[:limit]
    else:
        candidates = candidates[:limit]

    alloc = _suggest_category_allocation(pool)
    alloc_line = " · ".join(f"{cat} {pct}%" for cat, pct in alloc[:5])

    style_counts: dict[str, int] = {}
    for s in pool:
        sg = str(s.get("styleGroup") or _infer_style_group(s))
        style_counts[sg] = style_counts.get(sg, 0) + 1
    sg_total = sum(style_counts.values()) or 1
    style_line = " · ".join(
        f"{k} {int(round(v / sg_total * 100))}%"
        for k, v in sorted(style_counts.items(), key=lambda x: x[1], reverse=True)[:5]
    )

    out = [f"{title} ({len(pool)}):"]
    for i, p in enumerate(candidates, 1):
        tag = "🕌" if p.get("shariah") else "🏦"
        chg = float(p.get("changePct") or 0.0)
        chg_icon = "🟢" if chg >= 0 else "🔴"
        code_s = str(p.get("code") or "").strip()
        name_s = str(p.get("name") or p.get("ticker") or "").strip()
        code_part = f" ({code_s})" if code_s else ""
        sg_txt = str(p.get("styleGroup") or _infer_style_group(p))
        cat_txt = str(p.get("category") or "Main")
        out.append(
            f"  {i}. {p['ticker']}{code_part} — {name_s} {tag} | RM{float(p.get('price') or 0):.2f} ({chg_icon} {chg:+.1f}%) | AI {p.get('conv', 75)}% | RSI {p.get('rsi', 50)} | Group: {sg_txt} ({cat_txt})"
        )
    out.append(f"  🥧 Alloc: {alloc_line}")
    out.append(f"  🧭 Style: {style_line}")
    return out


def _style_label_bm(label: str) -> str:
    mapping = {
        "Value": "Nilai",
        "Growth": "Pertumbuhan",
        "Dividend": "Dividen",
        "Commodity": "Komoditi",
        "ETF": "ETF",
        "Defensive": "Defensif",
    }
    return mapping.get(label, label)


def _category_label_bm(cat: str) -> str:
    mapping = {
        "Banking": "Perbankan",
        "Utilities": "Utiliti",
        "Telco": "Telko",
        "Tech": "Teknologi",
        "Plantation": "Perladangan",
        "Energy": "Tenaga",
        "Construction": "Pembinaan",
        "Healthcare": "Kesihatan",
        "Consumer": "Pengguna",
        "Industrial": "Industri",
        "Finance": "Kewangan",
        "Logistics": "Logistik",
        "Aviation": "Penerbangan",
        "Gaming": "Permainan",
        "REIT": "REIT",
        "ETF": "ETF",
    }
    return mapping.get(cat, cat)


def _format_pool_section_lang(title: str, pool: list[dict], lang: str = "en", limit: int = 3) -> list[str]:
    is_bm = lang == "bm"
    if not pool:
        msg = "  — Tiada kaunter yang sepadan dalam saringan ini." if is_bm else "  — No counters available in this filter."
        return [f"{title}:", msg]

    candidates = sorted(
        [s for s in pool if s.get("status") == "BUY ZONE" and float(s.get("price") or 0) > 0 and not s.get("riskExcluded")],
        key=lambda x: (float(x.get("conv") or 0), -float(x.get("rsi") or 50)),
        reverse=True,
    )
    if not candidates:
        candidates = sorted(
            [s for s in pool if float(s.get("price") or 0) > 0],
            key=lambda x: float(x.get("conv") or 0),
            reverse=True,
        )[:limit]
    else:
        candidates = candidates[:limit]

    alloc = _suggest_category_allocation(pool)
    alloc_line = " · ".join(
        f"{_category_label_bm(cat) if is_bm else cat} {pct}%"
        for cat, pct in alloc[:5]
    )

    style_counts: dict[str, int] = {}
    for s in pool:
        sg = str(s.get("styleGroup") or _infer_style_group(s))
        style_counts[sg] = style_counts.get(sg, 0) + 1
    sg_total = sum(style_counts.values()) or 1
    style_line = " · ".join(
        f"{_style_label_bm(k) if is_bm else k} {int(round(v / sg_total * 100))}%"
        for k, v in sorted(style_counts.items(), key=lambda x: x[1], reverse=True)[:5]
    )

    grp_lbl = "Kumpulan" if is_bm else "Group"
    out = [f"{title} ({len(pool)}):"]
    for i, p in enumerate(candidates, 1):
        tag = "🕌" if p.get("shariah") else "🏦"
        chg = float(p.get("changePct") or 0.0)
        chg_icon = "🟢" if chg >= 0 else "🔴"
        sg_raw = str(p.get("styleGroup") or _infer_style_group(p))
        sg_txt = _style_label_bm(sg_raw) if is_bm else sg_raw
        cat_raw = str(p.get("category") or "Main")
        cat_txt = _category_label_bm(cat_raw) if is_bm else cat_raw
        code_s = str(p.get("code") or "").strip()
        name_s = str(p.get("name") or p.get("ticker") or "").strip()
        code_part = f" ({code_s})" if code_s else ""
        out.append(
            f"  {i}. {p['ticker']}{code_part} — {name_s} {tag} | RM{float(p.get('price') or 0):.2f} ({chg_icon} {chg:+.1f}%) | AI {p.get('conv', 75)}% | RSI {p.get('rsi', 50)} | {grp_lbl}: {sg_txt} ({cat_txt})"
        )
    out.append(f"  🥧 {'Agihan' if is_bm else 'Alloc'}: {alloc_line}")
    out.append(f"  🧭 {'Gaya' if is_bm else 'Style'}: {style_line}")
    return out


def _build_telegram_messages(slot: str, model: dict, stocks: list[dict], lang: str = "both") -> list[str]:
    model = model or {}
    stocks = [s for s in (stocks or []) if isinstance(s, dict)]
    shariah_stocks = [s for s in stocks if bool(s.get("shariah"))]

    if slot == "news":
        news_emojis = {"[CAUTIOUS]": "🟡", "[NEUTRAL]": "⚪", "[BULLISH]": "🟢"}
        formatted_news = []
        for line in NEWS_DIGEST_LINES:
            icon = "📌"
            for tag, em in news_emojis.items():
                if tag in line:
                    icon = em
                    break
            formatted_news.append(f"  {icon} {line}")
        msg_en = "\n".join([
            f"📰 BURSA PULSE • DAILY NEWS DIGEST ({APP_VERSION})",
            f"🕒 Updated: {_now_myt()}",
            "",
            *formatted_news,
            "",
            "⚠️ Educational screener only — not financial advice.",
        ])
        msg_bm = "\n".join([
            f"📰 BURSA PULSE • RINGKASAN BERITA HARIAN ({APP_VERSION})",
            f"🕒 Dikemas kini: {_now_myt()}",
            "",
            *formatted_news,
            "",
            "⚠️ Saringan pendidikan sahaja — bukan nasihat kewangan.",
        ])
        return [msg_en]

    header_en = {
        "pre": "📈 BURSA PULSE • MORNING BUY RADAR",
        "mid": "⏱️ BURSA PULSE • MIDDAY PULSE",
        "post": "📊 BURSA PULSE • POST-MARKET & AI RETRAIN",
        "test": "✅ BURSA PULSE • TELEGRAM ALERT READY",
    }.get(slot, f"📌 BURSA PULSE • {slot.upper()}")

    header_bm = {
        "pre": "📈 BURSA PULSE • RADAR BELIAN PAGI",
        "mid": "⏱️ BURSA PULSE • NADI TENGAH HARI",
        "post": "📊 BURSA PULSE • PENUTUP PASARAN & LATIHAN AI",
        "test": "✅ BURSA PULSE • MAKLUMAN TELEGRAM SEDIA",
    }.get(slot, f"📌 BURSA PULSE • {slot.upper()}")

    msg_en = "\n".join([
        f"{header_en} ({APP_VERSION})",
        f"🤖 Win Rate: {model.get('winRate', 68.4)}% (n={model.get('evaluated', 57)})",
        "",
        *_format_pool_section_lang("🌐 ALL COUNTERS", stocks, lang="en", limit=3),
        "",
        *_format_pool_section_lang("🕌 SHARIAH ONLY", shariah_stocks, lang="en", limit=3),
        "",
        f"🕒 {_now_myt()}",
        "⚠️ Educational screener only — not financial advice.",
    ])

    msg_bm = "\n".join([
        f"{header_bm} ({APP_VERSION})",
        f"🤖 Kadar Menang: {model.get('winRate', 68.4)}% (n={model.get('evaluated', 57)})",
        "",
        *_format_pool_section_lang("🌐 SEMUA KAUNTER", stocks, lang="bm", limit=3),
        "",
        *_format_pool_section_lang("🕌 PATUH SYARIAH SAHAJA", shariah_stocks, lang="bm", limit=3),
        "",
        f"🕒 {_now_myt()}",
        "⚠️ Saringan pendidikan sahaja — bukan nasihat kewangan.",
    ])
    return [msg_en]


def _build_telegram_text(slot: str, model: dict, stocks: list[dict]) -> str:
    return _build_telegram_messages(slot, model, stocks)[0]


async def _send_telegram_pair(messages: list[str], cfg: dict | None = None) -> tuple[bool, str]:
    ok_all = True
    details = []
    for idx, msg in enumerate(messages):
        sent, detail = await _send_telegram(msg, cfg)
        lang_tag = "MSG" if len(messages) == 1 else ("EN" if idx == 0 else "BM")
        details.append(f"{lang_tag}: {detail}")
        if not sent:
            ok_all = False
            if idx == 0:
                break
        if idx < len(messages) - 1:
            await asyncio.sleep(0.5)
    return ok_all, " | ".join(details)

def _build_telegram_text_legacy(slot: str, model: dict, stocks: list[dict]) -> str:
    if slot == "news":
        news_emojis = {
            "[CAUTIOUS]": "🟡",
            "[NEUTRAL]": "⚪",
            "[BULLISH]": "🟢",
        }
        formatted_news = []
        for line in NEWS_DIGEST_LINES:
            icon = "📌"
            for tag, em in news_emojis.items():
                if tag in line:
                    icon = em
                    break
            formatted_news.append(f"  {icon} {line}")
        lines = [
            f"📰 BURSA PULSE • DAILY NEWS DIGEST ({APP_VERSION})",
            f"🕒 Updated: {_now_myt()}",
            "",
            *formatted_news,
            "",
            "⚠️ Educational screener only — not financial advice.",
        ]
        return "\n".join(lines)

    header = {
        "pre": "📈 BURSA PULSE • MORNING BUY RADAR",
        "mid": "⏱️ BURSA PULSE • MIDDAY PULSE",
        "post": "📊 BURSA PULSE • POST-MARKET & AI RETRAIN",
        "test": "✅ BURSA PULSE • TELEGRAM ALERT READY",
    }.get(slot, f"📌 BURSA PULSE • {slot.upper()}")

    shariah_stocks = [s for s in stocks if bool(s.get("shariah"))]

    lines = [
        f"{header} ({APP_VERSION})",
        f"🤖 Win Rate: {model.get('winRate', 68.4)}% (n={model.get('evaluated', 57)})",
        "",
        *_format_pool_section("🌐 ALL COUNTERS", stocks, limit=3),
        "",
        *_format_pool_section("🕌 SHARIAH ONLY", shariah_stocks, limit=3),
        "",
        f"🕒 {_now_myt()}",
        "⚠️ Educational screener only — not financial advice.",
    ]
    return "\n".join(lines)


async def _send_telegram(text: str, cfg: dict | None = None) -> tuple[bool, str]:
    token, chat_id, _ = _get_effective_tg_credentials(cfg)
    if not token or not chat_id:
        return False, "Bot Token or Chat ID is missing. Open Bot Setup or set Railway Variables."
    if ":" not in token:
        return False, "Invalid Bot Token format — copy the full token from @BotFather (contains ':')."
    safe_text = str(text or "").encode("utf-16", "surrogatepass").decode("utf-16", "ignore")[:4000]
    try:
        async with httpx.AsyncClient(timeout=20) as client:
            r = await client.post(
                f"https://api.telegram.org/bot{token}/sendMessage",
                json={"chat_id": chat_id, "text": safe_text, "disable_web_page_preview": True},
            )
            if r.status_code == 200:
                SCHEDULER_STATE["last_error"] = None
                return True, "Sent OK"
            err_msg = _format_tg_api_error(r.status_code, r.text)
            SCHEDULER_STATE["last_error"] = err_msg
            return False, err_msg
    except Exception as e:
        safe_err = str(e).replace(token, "****")
        err_msg = f"Telegram connection failed: {safe_err}"
        SCHEDULER_STATE["last_error"] = err_msg
        return False, err_msg


def _slot_due(now_dt: datetime, target_hhmm: str) -> bool:
    hh, mm = int(target_hhmm[:2]), int(target_hhmm[3:])
    target_mins = hh * 60 + mm
    cur_mins = now_dt.hour * 60 + now_dt.minute
    return target_mins <= cur_mins <= target_mins + 2


async def _telegram_scheduler_loop() -> None:
    SCHEDULER_STATE["alive"] = True
    try:
        while True:
            try:
                now_dt = _now_myt_dt()
                SCHEDULER_STATE["last_tick_myt"] = now_dt.strftime("%Y-%m-%d %H:%M:%S MYT")
                if now_dt.weekday() < 5:  # Mon-Fri
                    mins_now = now_dt.hour * 60 + now_dt.minute
                    if 540 <= mins_now <= 1035 and (mins_now % 5 == 0) and not SYNC_STATE["running"]:
                        await asyncio.to_thread(_run_batch_sync, 80)
                    if mins_now in (545, 1050) and os.getenv("BURSA_CSV_URL", "").strip():
                        await _auto_pull_csv_url(force=False)
                    cfg = load_tg_config()
                    tok, chat, _ = _get_effective_tg_credentials(cfg)
                    if cfg.get("enabled") and tok and chat:
                        today_str = now_dt.strftime("%Y-%m-%d")
                        last_sent = cfg.setdefault("last_sent", {})
                        for slot in ("pre", "mid", "post", "news"):
                            if not cfg["slots"].get(slot):
                                continue
                            if last_sent.get(slot) == today_str:
                                continue
                            if not _slot_due(now_dt, cfg["times"].get(slot, "08:30")):
                                continue
                            key = (today_str, slot)
                            if _SCHED_RETRIES.get(key, 0) >= 2:
                                continue
                            if slot in ("pre", "mid", "post") and not SYNC_STATE["running"]:
                                await asyncio.to_thread(_run_batch_sync, 35)
                            model = run_learning_cycle() if slot == "post" else load_model()
                            last_sent[slot] = today_str
                            save_tg_config(cfg)
                            msgs = _build_telegram_messages(slot, model, load_stocks(), cfg.get("lang", "en"))
                            sent, detail = await _send_telegram_pair(msgs, cfg)
                            if sent:
                                SCHEDULER_STATE["last_error"] = None
                            else:
                                last_sent.pop(slot, None)
                                save_tg_config(cfg)
                                _SCHED_RETRIES[key] = _SCHED_RETRIES.get(key, 0) + 1
                                SCHEDULER_STATE["last_error"] = detail
            except Exception as e:
                SCHEDULER_STATE["last_error"] = str(e)
            await asyncio.sleep(25)
    finally:
        SCHEDULER_STATE["alive"] = False



RELEASE_ALERT_FILE = DATA_DIR / "release_alerts.json"


def _build_release_alert_text() -> str:
    return "\n".join([
        f"🚀 BURSA PULSE • APP UPDATE ({APP_VERSION})",
        f"🕒 Deployed: {_now_myt()}",
        "",
        "• ADTV Liquidity Filter (>=RM500k) + Real Bursa Fee Deduction in Paper Trade.",
        "• Alpha vs FBM KLCI (^KLSE) & Max Drawdown tracking in AI Intel.",
        "• Peer-Relative Quality Percentile + Receivables Forensic Check.",
        "• Upload Bursa Quarterly Report (QR) PDF in Detail Sheet for footnote extraction.",
        "",
        "⚠️ Educational screener only — not financial advice.",
    ])


async def _send_release_alert_once() -> None:
    cfg = load_tg_config()
    tok, chat, _ = _get_effective_tg_credentials(cfg)
    if not (cfg.get("enabled") and tok and chat):
        return
    sent_map = {}
    if RELEASE_ALERT_FILE.exists():
        try:
            sent_map = json.loads(RELEASE_ALERT_FILE.read_text(encoding="utf-8"))
        except Exception:
            sent_map = {}
    if sent_map.get(APP_VERSION):
        return
    sent_map[APP_VERSION] = _now_myt()
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    RELEASE_ALERT_FILE.write_text(json.dumps(sent_map, indent=2), encoding="utf-8")
    ok, detail = await _send_telegram(_build_release_alert_text(), cfg)
    if not ok:
        sent_map.pop(APP_VERSION, None)
        RELEASE_ALERT_FILE.write_text(json.dumps(sent_map, indent=2), encoding="utf-8")
        SCHEDULER_STATE["last_error"] = detail

@asynccontextmanager
async def lifespan(app: FastAPI):
    if not STOCKS_FILE.exists():
        await asyncio.to_thread(_seed_stocks_from_local_csv)
    stocks_now = load_stocks()
    if stocks_now and not SYNC_STATE.get("total"):
        SYNC_STATE["total"] = len(stocks_now)
        save_sync_state()
    task = asyncio.create_task(_telegram_scheduler_loop())
    asyncio.create_task(_send_release_alert_once())
    try:
        yield
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


app = FastAPI(title=f"Bursa Pulse {APP_VERSION}", lifespan=lifespan)


@app.exception_handler(Exception)
async def _unhandled_exception_handler(request, exc):
    err_id = secrets.token_hex(4)
    msg = f"[{err_id}] {type(exc).__name__}: {str(exc)[:200]}"
    SCHEDULER_STATE["last_error"] = msg
    return JSONResponse(status_code=500, content={"ok": False, "error_id": err_id, "detail": msg})


@app.get("/", response_class=HTMLResponse)
def home():
    safe_html = HTML_PAGE.encode("utf-16", "surrogatepass").decode("utf-16", "ignore")
    return HTMLResponse(
        content=safe_html,
        headers={
            "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0",
            "Pragma": "no-cache",
        },
    )


@app.get("/manifest.json")
def manifest():
    return JSONResponse(
        content=MANIFEST,
        headers={"Cache-Control": "no-store"},
    )


@app.get("/logo.png")
def logo_png():
    return Response(content=LOGO_PNG_BYTES, media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/health")
def health():
    return {
        "ok": True,
        "version": APP_VERSION,
        "time_myt": _now_myt(),
        "volume_persistent": VOLUME_MOUNTED,
        "scheduler": SCHEDULER_STATE,
        "sync": SYNC_STATE,
        "csv_sync": CSV_SYNC_STATE,
    }


@app.get("/api/screener")
def api_screener():
    return {"version": APP_VERSION, "stocks": load_stocks(), "model": load_model(), "sync": SYNC_STATE}


@app.post("/api/sync")
def api_sync(background_tasks: BackgroundTasks, batch_size: int = 80):
    bs = max(10, min(120, int(batch_size)))
    if SYNC_STATE["running"]:
        return {"status": "running", "sync": SYNC_STATE}
    background_tasks.add_task(_run_batch_sync, bs)
    return {"status": "started", "sync": SYNC_STATE}


@app.get("/api/sync/status")
def api_sync_status():
    return SYNC_STATE




@app.get("/api/fundamentals/{ticker}")
def api_get_fundamentals(ticker: str, refresh: bool = False):
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    stocks = load_stocks()
    stock = next((s for s in stocks if str(s.get("ticker") or "").upper() == tk or (s.get("code") and f"{str(s.get('code')).strip().upper()}.KL" == tk)), None)
    cache = load_fundamentals_cache()
    if not refresh and tk in cache and isinstance(cache[tk].get("pillars"), dict) and cache[tk].get("yahooSymbol"):
        fund = cache[tk]
        fund["pillars"] = _evaluate_four_pillars(stock, fund)
        if stock:
            _log_evaluation_snapshot(stock, fund)
        fund["pillars"]["peerPercentile"] = _compute_peer_percentile(stock, fund["pillars"].get("qualityScore"), cache)
        return {"ok": True, "cached": True, "fundamentals": fund}
    data = _fetch_fundamentals_yahoo(tk, stock)
    if data:
        cache[tk] = data
        save_fundamentals_cache(cache)
        if stock:
            _log_evaluation_snapshot(stock, data)
            m = load_model()
            if m.get("weights") and "key" in m["weights"][0]:
                stock["conv"] = _score_stock_with_weights(stock, data, m["weights"])
                save_stocks(stocks)
        data["pillars"]["peerPercentile"] = _compute_peer_percentile(stock, data["pillars"].get("qualityScore"), cache)
        return {"ok": True, "cached": False, "fundamentals": data}
    if tk in cache:
        fund = cache[tk]
        fund["pillars"] = _evaluate_four_pillars(stock, fund)
        return {"ok": True, "cached": True, "fundamentals": fund, "stale": True}
    fallback_pil = _evaluate_four_pillars(stock, {"ticker": tk, "updatedAt": _now_myt()})
    return {"ok": True, "cached": False, "fundamentals": {"ticker": tk, "sectorModel": fallback_pil["sectorModel"], "summary": "", "updatedAt": _now_myt(), "pillars": fallback_pil}}


@app.get("/api/benchmark")
def api_get_benchmark(refresh: bool = False):
    b = _sync_klci_benchmark() if refresh else load_benchmark()
    return {"ok": True, "benchmark": b}


@app.post("/api/fundamentals/{ticker}/upload-qr")
async def api_upload_qr_pdf(ticker: str, file: UploadFile = File(...)):
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    raw_bytes = await file.read()
    if not raw_bytes or len(raw_bytes) > 15 * 1024 * 1024:
        raise HTTPException(status_code=400, detail="PDF must be non-empty and under 15MB.")
    qr = _extract_qr_pdf_metrics(raw_bytes, filename=file.filename or "qr.pdf")
    if not qr.get("ok"):
        raise HTTPException(status_code=400, detail=qr.get("detail") or "Could not parse QR PDF.")
    cache = load_fundamentals_cache()
    entry = cache.get(tk) or {"ticker": tk, "updatedAt": _now_myt()}
    entry["qrExtract"] = qr
    cache[tk] = entry
    save_fundamentals_cache(cache)
    return {"ok": True, "ticker": tk, "qrExtract": qr}


@app.get("/api/learning/snapshots")
def api_learning_snapshots():
    rows = load_eval_log()
    return {"ok": True, "count": len(rows), "snapshots": rows[:50]}

@app.post("/api/quote/{ticker}")
def api_quote(ticker: str):
    stocks = load_stocks()
    target = ticker.strip().upper()
    if not target.endswith(".KL"):
        target = f"{target}.KL"
    for s in stocks:
        if s.get("ticker", "").upper() == target:
            ok = _fetch_single_yahoo(s)
            if ok:
                save_stocks(stocks)
                return {"ok": True, "stock": s}
            return {"ok": False, "detail": f"Yahoo quote unavailable for {target}"}
    raise HTTPException(status_code=404, detail="Ticker not found")


BURSA_CORE_DIRECTORY = [
    ("1155", "MAYBANK", "Malayan Banking Bhd", "Banking", False, "maybank.com"),
    ("1295", "PBBANK", "Public Bank Bhd", "Banking", False, "pbebank.com"),
    ("1023", "CIMB", "CIMB Group Holdings", "Banking", False, "cimb.com"),
    ("5819", "HLBANK", "Hong Leong Bank Bhd", "Banking", False, "hlb.com.my"),
    ("1066", "RHBBANK", "RHB Bank Bhd", "Banking", False, "rhbgroup.com"),
    ("1015", "AMBANK", "AMMB Holdings Bhd", "Banking", False, "ambank.com.my"),
    ("5258", "BIMB", "Bank Islam Malaysia Bhd", "Banking", True, "bankislam.com"),
    ("5347", "TENAGA", "Tenaga Nasional Bhd", "Utilities", True, "tnb.com.my"),
    ("5681", "PETGAS", "PETRONAS Gas Bhd", "Utilities", True, "petronas.com"),
    ("6742", "YTLPOWR", "YTL Power International", "Utilities", False, "ytlpowerinternational.com"),
    ("4677", "YTL", "YTL Corporation Bhd", "Utilities", True, "ytl.com"),
    ("4863", "TM", "Telekom Malaysia Bhd", "Telco", True, "tm.com.my"),
    ("6012", "MAXIS", "Maxis Bhd", "Telco", True, "maxis.com.my"),
    ("6888", "AXIATA", "Axiata Group Bhd", "Telco", True, "axiata.com"),
    ("6947", "CDB", "CelcomDigi Bhd", "Telco", True, "celcomdigi.com"),
    ("0166", "INARI", "Inari Amertron Bhd", "Tech", True, "inari-amertron.com"),
    ("0138", "MYEG", "Zetrix AI / MYEG", "Tech", True, "myeg.com.my"),
    ("7095", "FRONTKN", "Frontken Corporation Bhd", "Tech", True, "frontken.com"),
    ("0208", "GREATEC", "Greatech Technology Bhd", "Tech", True, "greatech-group.com"),
    ("0097", "VITROX", "ViTrox Corporation Bhd", "Tech", True, "vitrox.com"),
    ("7160", "PENTA", "Pentamaster Corporation Bhd", "Tech", True, "pentamaster.com.my"),
    ("3867", "MPI", "Malaysian Pacific Industries", "Tech", True, "mpind.my"),
    ("5005", "UNISEM", "Unisem (M) Bhd", "Tech", True, "unisemgroup.com"),
    ("5398", "GAMUDA", "Gamuda Bhd", "Construction", True, "gamuda.com.my"),
    ("5069", "SUNWAY", "Sunway Bhd", "Construction", True, "sunway.com.my"),
    ("3336", "IJM", "IJM Corporation Bhd", "Construction", True, "ijm.com"),
    ("5225", "IHH", "IHH Healthcare Bhd", "Healthcare", True, "ihhhealthcare.com"),
    ("5878", "KPJ", "KPJ Healthcare Bhd", "Healthcare", True, "kpjhealth.com.my"),
    ("7113", "TOPGLOV", "Top Glove Corporation Bhd", "Healthcare", True, "topglove.com"),
    ("5168", "HARTA", "Hartalega Holdings Bhd", "Healthcare", True, "hartalega.com.my"),
    ("7153", "KOSSAN", "Kossan Rubber Industries", "Healthcare", True, "kossan.com.my"),
    ("2445", "KLK", "Kuala Lumpur Kepong Bhd", "Plantation", True, "klk.com.my"),
    ("4065", "PPB", "PPB Group Bhd", "Plantation", True, "ppbgroup.com"),
    ("5285", "SDG", "SD Guthrie Bhd", "Plantation", True, "sdguthrie.com"),
    ("1961", "IOICORP", "IOI Corporation Bhd", "Plantation", True, "ioigroup.com"),
    ("3816", "MISC", "MISC Bhd", "Energy", True, "miscgroup.com"),
    ("5218", "DIALOG", "Dialog Group Bhd", "Energy", True, "dialogasia.com"),
    ("5183", "PETDAG", "PETRONAS Dagangan Bhd", "Energy", True, "petronas.com"),
    ("5293", "PCHEM", "Petronas Chemicals Group", "Energy", True, "petronas.com"),
    ("8869", "PMETAL", "Press Metal Aluminium", "Industrial", True, "pressmetal.com"),
    ("7084", "QL", "QL Resources Bhd", "Consumer", True, "ql.com.my"),
    ("6084", "NESTLE", "Nestle (Malaysia) Bhd", "Consumer", True, "nestle.com.my"),
    ("5199", "MRDIY", "MR D.I.Y. Group (M) Bhd", "Consumer", True, "mrdiy.com"),
    ("2747", "KLCC", "KLCC Property Holdings", "REIT", True, "klcc.com.my"),
    ("5123", "SUNREIT", "Sunway REIT", "REIT", False, "sunwayreit.com"),
    ("5106", "AXREIT", "Axis Real Estate REIT", "REIT", True, "axisreit.com.my"),
    ("1818", "BURSA", "Bursa Malaysia Bhd", "Finance", True, "bursamalaysia.com"),
    ("5263", "SUNCON", "Sunway Construction Group", "Construction", True, "sunway.com.my"),
    ("5247", "KCGC", "Kelington Group Bhd", "Tech", True, "kelington-group.com"),
    ("7204", "D&O", "D&O Green Technologies", "Tech", True, "drb-hicom.com"),
    ("5014", "MMCCORP", "MMC Corp", "Logistics", True, "mmc.com.my"),
    ("5246", "WPRTS", "Westports Holdings Bhd", "Logistics", True, "westportsmalaysia.com"),
    ("5099", "CAPITALA", "Capital A Bhd", "Aviation", False, "airasia.com"),
    ("3182", "GENTING", "Genting Bhd", "Gaming", False, "genting.com"),
    ("4715", "GENM", "Genting Malaysia Bhd", "Gaming", False, "gentingmalaysia.com"),
    ("5209", "AIRASIA", "AirAsia X Bhd", "Aviation", False, "airasia.com"),
]


def _build_directory_rows() -> list[dict]:
    existing = {str(s.get("ticker", "")).upper(): s for s in load_stocks()}
    palette = [
        ("#1D4ED8", "#FFFFFF"), ("#0F766E", "#FFFFFF"), ("#4338CA", "#FFFFFF"),
        ("#0369A1", "#FFFFFF"), ("#047857", "#FFFFFF"), ("#B91C1C", "#FFFFFF"),
    ]
    rows = []
    for idx, (code, sym, name, cat, sh, domain) in enumerate(BURSA_CORE_DIRECTORY):
        ticker = f"{sym}.KL"
        prev = existing.get(ticker, {})
        p = float(prev.get("price") or 0.0)
        lo = float(prev.get("fairLow") or (round(p * 0.92, 2) if p else 0.0))
        hi = float(prev.get("fairHigh") or (round(p * 1.12, 2) if p else 0.0))
        bg, fg = palette[idx % len(palette)]
        rows.append({
            "code": code,
            "ticker": ticker,
            "name": name,
            "category": cat,
            "shariah": sh,
            "price": p,
            "changePct": float(prev.get("changePct") or 0.0),
            "fairLow": lo,
            "fairHigh": hi,
            "status": prev.get("status") or ("BUY ZONE" if p and lo and p <= lo * 1.02 else "PULLBACK"),
            "conv": int(prev.get("conv") or (75 + (idx % 14))),
            "pe": prev.get("pe") or "—",
            "pb": prev.get("pb") or "—",
            "yield": prev.get("yield") or "—",
            "rsi": int(prev.get("rsi") or 50),
            "logo": sym[:2],
            "domain": domain,
            "bg": bg,
            "fg": fg,
            "spark": prev.get("spark") or ([p, p] if p else [1.0, 1.0]),
            "note": prev.get("note") or f"Bursa Malaysia {cat} counter ({code}). Tap refresh for live .KL quote.",
            "source": prev.get("source") or "directory",
        })
    return rows


@app.post("/api/autofetch")
async def api_autofetch(background_tasks: BackgroundTasks, payload: dict | None = None, x_cron_secret: str | None = Header(default=None)):
    urls = []
    if isinstance(payload, dict) and payload.get("url"):
        urls.append(str(payload["url"]).strip())
    env_url = os.getenv("BURSA_CSV_URL", "").strip()
    if env_url:
        urls.append(env_url)
    urls.extend(DEFAULT_AUTOFETCH_URLS)

    last_err = "No external CSV responded"
    async with httpx.AsyncClient(timeout=15, follow_redirects=True) as client:
        for u in urls:
            try:
                r = await client.get(u, headers={"User-Agent": "BursaPulse/2.4.0"})
                if r.status_code == 200 and len(r.text) > 100:
                    rows = _parse_csv_text(r.text, source_tag="autofetch")
                    if rows:
                        save_stocks(rows)
                        SYNC_STATE["cursor"] = 0
                        if not SYNC_STATE["running"]:
                            background_tasks.add_task(_run_batch_sync, 35)
                        return {"ok": True, "count": len(rows), "source": u, "sync_started": True}
            except Exception as e:
                last_err = str(e)
                continue

    # Built-in Bursa Malaysia Core Directory fallback (56 counters + background Yahoo batch sync)
    rows = _build_directory_rows()
    save_stocks(rows)
    SYNC_STATE["cursor"] = 0
    if not SYNC_STATE["running"]:
        background_tasks.add_task(_run_batch_sync, 35)
    return {
        "ok": True,
        "count": len(rows),
        "source": "bursa_core_directory",
        "sync_started": True,
        "note": f"External CSV unavailable ({last_err}); loaded {len(rows)} Bursa counters and started live batch sync.",
    }


@app.post("/api/learn")
def api_learn():
    return {"model": run_learning_cycle()}


@app.post("/api/add-stock")
def api_add_stock(payload: dict):
    stocks = load_stocks()
    t = str(payload.get("ticker", "")).strip().upper()
    if not t:
        raise HTTPException(status_code=400, detail="Ticker required")
    if not t.endswith(".KL"):
        t = f"{t}.KL"
    p = float(payload.get("price", 0))
    lo = float(payload.get("fairLow", p * 0.95))
    hi = float(payload.get("fairHigh", p * 1.15))
    sh = bool(payload.get("shariah", True))
    status = _calc_status(p, lo, hi)
    stocks.insert(0, {
        "code": str(payload.get("code", "")).strip(),
        "ticker": t,
        "name": str(payload.get("name", t)).strip(),
        "category": str(payload.get("category", "Main")).strip(),
        "shariah": sh,
        "price": p,
        "changePct": 0.0,
        "fairLow": lo,
        "fairHigh": hi,
        "status": status,
        "conv": 79 if status == "BUY ZONE" else 66,
        "pe": "—", "pb": "—", "yield": "—", "rsi": 50,
        "logo": t.replace(".KL", "")[:2],
        "domain": _lookup_domain(t),
        "bg": "#059669" if sh else "#334155", "fg": "#FFFFFF",
        "spark": [round(p * 0.98, 2), round(p * 0.99, 2), round(p * 1.01, 2), p],
        "note": "Custom counter added in Bursa Pulse.",
        "source": "custom",
    })
    save_stocks(stocks)
    return {"ok": True, "count": len(stocks)}


@app.post("/api/upload-csv")
async def api_upload_csv(file: UploadFile = File(...)):
    raw = (await file.read()).decode("utf-8-sig", errors="ignore")
    rows = _parse_csv_text(raw, source_tag="csv")
    if not rows:
        raise HTTPException(status_code=400, detail="CSV is empty or column headers do not match.")
    save_stocks(rows)
    SYNC_STATE["cursor"] = 0
    return {"ok": True, "count": len(rows)}


@app.get("/api/csv/status")
def api_csv_status():
    return {"ok": True, "local_seed_present": CSV_SEED_FILE.exists(), **CSV_SYNC_STATE}


@app.post("/api/csv/pull")
async def api_csv_pull(force: bool = True):
    res = await _auto_pull_csv_url(force=force)
    if not res.get("ok"):
        raise HTTPException(status_code=502, detail=res.get("detail") or "CSV pull failed")
    return res


@app.post("/api/reset")
def api_reset():
    save_stocks([_enrich_stock(dict(x)) for x in DEFAULT_STOCKS])
    SYNC_STATE["cursor"] = 0
    return {"ok": True}


@app.get("/api/telegram/config")
def api_telegram_get_config():
    return public_tg_config()


@app.post("/api/telegram/config")
def api_telegram_save_config(payload: dict):
    cfg = load_tg_config()

    new_tok = _clean_bot_token(payload.get("bot_token") or "")
    new_chat = _clean_chat_id(payload.get("chat_id") or "")
    if new_tok and ":" not in new_tok:
        raise HTTPException(status_code=400, detail="Invalid Bot Token format — copy the full token from @BotFather (must contain ':').")
    if new_chat and not (new_chat.lstrip("-").isdigit() or new_chat.startswith("@")):
        raise HTTPException(status_code=400, detail="Invalid Chat ID — use your numeric ID (e.g. 123456789), group ID (-100...), or @channel.")
    if new_tok:
        cfg["bot_token"] = new_tok
    if new_chat:
        cfg["chat_id"] = new_chat

    if "enabled" in payload:
        cfg["enabled"] = bool(payload["enabled"])
    if "lang" in payload:
        lg = str(payload.get("lang") or "both").strip().lower()
        if lg in ("en", "bm", "both"):
            cfg["lang"] = lg
    if isinstance(payload.get("slots"), dict):
        for k in ("pre", "mid", "post", "news"):
            if k in payload["slots"]:
                cfg["slots"][k] = bool(payload["slots"][k])
    if isinstance(payload.get("times"), dict):
        for k in ("pre", "mid", "post", "news"):
            if k in payload["times"]:
                cfg["times"][k] = _valid_hhmm(payload["times"][k], cfg["times"][k])

    save_tg_config(cfg)
    return {"ok": True, "config": public_tg_config(cfg)}


@app.get("/api/telegram/diag")
async def api_telegram_diag():
    cfg = load_tg_config()
    token, chat_id, src = _get_effective_tg_credentials(cfg)
    info = public_tg_config(cfg)
    if not token:
        return {"ok": False, "config": info, "detail": "No bot token configured."}
    try:
        async with httpx.AsyncClient(timeout=12) as client:
            me = await client.get(f"https://api.telegram.org/bot{token}/getMe")
            me_json = me.json() if me.headers.get("content-type", "").startswith("application/json") else {"raw": me.text[:160]}
            return {"ok": me.status_code == 200, "source": src, "has_chat_id": bool(chat_id), "getMe": me_json, "config": info}
    except Exception as e:
        return {"ok": False, "source": src, "detail": str(e).replace(token, "****"), "config": info}


@app.post("/api/telegram/test")
async def api_telegram_test(payload: dict | None = None):
    cfg = load_tg_config()
    if isinstance(payload, dict):
        ov_tok = _clean_bot_token(payload.get("bot_token") or "")
        ov_chat = _clean_chat_id(payload.get("chat_id") or "")
        if ov_tok:
            cfg["bot_token"] = ov_tok
        if ov_chat:
            cfg["chat_id"] = ov_chat
    msgs = _build_telegram_messages("test", load_model(), load_stocks(), cfg.get("lang", "en"))
    sent, detail = await _send_telegram_pair(msgs, cfg)
    return {"ok": sent, "sent": sent, "detail": detail}










@app.get("/api/risk-flags")
def api_get_risk_flags():
    return {"ok": True, "flags": load_risk_flags()}


@app.post("/api/risk-flags")
def api_set_risk_flag(payload: dict):
    ticker = str(payload.get("ticker") or "").strip().upper()
    if not ticker:
        raise HTTPException(status_code=400, detail="ticker required")
    if not ticker.endswith(".KL"):
        ticker = f"{ticker}.KL"
    flags = load_risk_flags()
    if payload.get("remove"):
        flags.pop(ticker, None)
    else:
        flags[ticker] = {
            "flag": str(payload.get("flag") or "ALERT"),
            "exclude": bool(payload.get("exclude", True)),
            "reason": str(payload.get("reason") or "Manual governance/risk exclusion"),
        }
    save_risk_flags(flags)
    return {"ok": True, "flags": flags}

@app.get("/api/learning/audit")
def api_learning_audit():
    stocks = load_stocks()
    return {
        "ok": True,
        "regime": compute_market_regime(stocks),
        "closed_trades": load_closed_trades()[:30],
        "audit": load_learning_audit()[:30],
        "has_baseline": BASELINE_MODEL_FILE.exists(),
    }


@app.post("/api/closed-trades")
def api_add_closed_trade(payload: dict):
    ticker = str(payload.get("ticker") or "").strip().upper()
    if not ticker:
        raise HTTPException(status_code=400, detail="ticker required")
    if not ticker.endswith(".KL"):
        ticker = f"{ticker}.KL"
    lots = max(1, int(payload.get("lots") or 1))
    entry = float(payload.get("entry") or 0.0)
    exit_p = float(payload.get("exit") or 0.0)
    if entry <= 0 or exit_p <= 0:
        raise HTTPException(status_code=400, detail="entry and exit must be > 0")
    ret_pct = round(((exit_p - entry) / entry) * 100.0, 2)
    pnl_rm = round((exit_p - entry) * lots * 100.0, 2)
    stocks = load_stocks()
    s_match = next((s for s in stocks if str(s.get("ticker") or "").upper() == ticker), {})
    row = {
        "ticker": ticker,
        "category": str(payload.get("category") or s_match.get("category") or "Other"),
        "lots": lots,
        "entry": entry,
        "exit": exit_p,
        "ret_pct": ret_pct,
        "pnl_rm": pnl_rm,
        "reason": str(payload.get("reason") or "manual_close"),
        "closed_at": _now_myt(),
    }
    rows = load_closed_trades()
    rows.insert(0, row)
    save_closed_trades(rows)
    model = run_learning_cycle(trigger="closed_trade")
    return {"ok": True, "trade": row, "count": len(rows), "model": model}


@app.post("/api/learning/rollback")
def api_learning_rollback():
    if not BASELINE_MODEL_FILE.exists():
        raise HTTPException(status_code=404, detail="No baseline model snapshot found")
    base = json.loads(BASELINE_MODEL_FILE.read_text(encoding="utf-8"))
    base["lastCycle"] = _now_myt()
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(json.dumps(base, indent=2), encoding="utf-8")
    append_learning_audit({
        "at": base["lastCycle"],
        "trigger": "rollback",
        "source": "model_baseline.json",
        "samples": base.get("evaluated", 0),
        "win_rate": base.get("winRate", 0.0),
        "avg_ret": base.get("avgRet", 0.0),
        "guard": "rolled_back",
    })
    return {"ok": True, "model": base}

@app.get("/api/signals")
def api_get_signals():
    return {"ok": True, "signals": load_signals_history()}


@app.post("/api/signals")
def api_save_signals(payload: dict):
    rows = payload.get("signals") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        raise HTTPException(status_code=400, detail="signals list required")
    save_signals_history(rows)
    return {"ok": True, "count": len(rows)}

@app.get("/api/paper-trade")
def api_get_paper_trade():
    return {"ok": True, "paper": load_paper_trade(), "volume_persistent": VOLUME_MOUNTED}


@app.post("/api/paper-trade")
def api_save_paper_trade(payload: dict):
    pt = {
        "cash": float(payload.get("cash") or 0.0),
        "day": int(payload.get("day") or 0),
        "positions": payload.get("positions") if isinstance(payload.get("positions"), dict) else {},
    }
    save_paper_trade(pt)
    return {"ok": True, "paper": pt, "volume_persistent": VOLUME_MOUNTED}

@app.post("/api/cron/alert")
async def cron_alert(
    background_tasks: BackgroundTasks,
    slot: str = "post",
    x_cron_secret: str | None = Header(default=None),
):
    expected = os.getenv("CRON_SECRET")
    if expected and x_cron_secret != expected:
        raise HTTPException(status_code=401, detail="Unauthorized")
    if slot in ("pre", "mid", "post") and not SYNC_STATE["running"]:
        background_tasks.add_task(_run_batch_sync, 35)
    model = run_learning_cycle() if slot == "post" else load_model()
    cfg = load_tg_config()
    msgs = _build_telegram_messages(slot, model, load_stocks(), cfg.get("lang", "en"))
    sent, detail = await _send_telegram_pair(msgs)
    return {"ok": True, "sent": sent, "detail": detail, "model": model}
