"""Bursa Pulse Beta v3.0.3 — Single-file flat deploy (zero static/ folder, SQLite WAL, fail-closed Risk Gate)."""
from __future__ import annotations

import asyncio
import base64
import csv
import io
import json
import math
import os
import re
import secrets
import sqlite3
import threading
import time
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
from fastapi import BackgroundTasks, FastAPI, File, HTTPException, UploadFile
from fastapi.responses import HTMLResponse, JSONResponse, Response

try:
    import yfinance as yf
except Exception:
    yf = None

try:
    from pypdf import PdfReader
except Exception:
    PdfReader = None



# ==============================================================================
# SECTION: CONFIG
# ==============================================================================

APP_VERSION = "Beta v3.0.3"
MYT = timezone(timedelta(hours=8))

BASE_DIR = Path(__file__).resolve().parent

_APP_DATA = Path("/app/data")
VOLUME_MOUNTED = _APP_DATA.is_dir() and os.access(_APP_DATA, os.W_OK)
DATA_DIR = _APP_DATA if VOLUME_MOUNTED else (BASE_DIR / "data")
DATA_DIR.mkdir(parents=True, exist_ok=True)

DB_PATH = DATA_DIR / "bursa_pulse.db"

ALLOW_EXTERNAL_CRON = os.getenv("ALLOW_EXTERNAL_CRON", "").strip().lower() in ("1", "true", "yes")
BURSA_CSV_URL = os.getenv("BURSA_CSV_URL", "").strip()

# Retail Bursa Malaysia fee defaults (Moomoo-style structure, editable in DB settings)
DEFAULT_FEE_CONFIG = {
    "platform_fee_rm": 3.00,
    "commission_pct": 0.0003,   # 0.03% post-promo brokerage
    "clearing_pct": 0.0003,     # 0.03% clearing fee
    "stamp_per_1k_rm": 1.00,    # RM1 per RM1,000 block (rounded up)
    "stamp_cap_rm": 1000.00,
}

# Unified Risk Gate thresholds (editable in DB settings)
DEFAULT_RISK_THRESHOLDS = {
    "min_price_rm": 0.20,           # Penny-stock hard block
    "min_adtv_rm": 500_000.0,       # 10D-20D avg daily trading value (fail-closed if null or below)
    "max_52w_drawdown_pct": 45.0,   # Hard block if >= 45% below 52W high
    "watch_52w_drawdown_pct": 30.0, # Watch flag if >= 30% below 52W high
    "max_daily_drop_pct": 8.0,      # Falling-knife block if single-day drop >= 8%
    "rsi_oversold_block": 25,       # Collapse / capitulation block
    "rsi_overbought_block": 78,     # Blow-off / extreme overbought block
}

# Adaptive AI learning lock — stays COLLECT_ONLY until real matured samples reach MIN_LEARNING_SAMPLES
MIN_LEARNING_SAMPLES = 30
LEARNING_HORIZON_DAYS = 30

# Default Telegram settings (English-only, single consolidated morning brief to eliminate collisions)
DEFAULT_TG_SETTINGS = {
    "bot_token": "",
    "chat_id": "",
    "enabled": True,
    "slots": {
        "morning": True,    # Consolidated Top Safe Picks + Risk/Market Summary
        "midday": False,    # Optional midday check
        "post": True,       # Optional post-market summary & learning cycle
    },
    "times": {
        "morning": "08:30",
        "midday": "12:45",
        "post": "17:30",
    },
}

# Initial manual governance/risk flags (user can add/remove any ticker in the Risk tab)
DEFAULT_MANUAL_RISK_FLAGS = {
    "0138.KL": {
        "flag": "LEGAL/DEBT",
        "exclude": True,
        "reason": "Zetrix AI / MyEG active Bursa litigation & sukuk payment default (Dec 2026).",
    },
    "MYEG.KL": {
        "flag": "LEGAL/DEBT",
        "exclude": True,
        "reason": "Alias for 0138.KL (Zetrix AI / MyEG) legal & sukuk default risk.",
    },
}

# Metadata-only seed universe (from prior Bursa Pulse v2.4.0 core list; ZERO hardcoded prices/valuations).
# Users can upload an official Bursa CSV or add/delete counters via UI/API.
BURSA_CORE_DIRECTORY: list[tuple[str, str, str, str, bool, str]] = [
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

# Clean badge color palette by sector
SECTOR_COLORS = {
    "Banking": ("#1E293B", "#FACC15"),
    "Utilities": ("#1D4ED8", "#FFFFFF"),
    "Telco": ("#2563EB", "#FFFFFF"),
    "Tech": ("#4338CA", "#FFFFFF"),
    "Construction": ("#0369A1", "#FFFFFF"),
    "Healthcare": ("#0D9488", "#FFFFFF"),
    "Plantation": ("#15803D", "#FFFFFF"),
    "Energy": ("#1E40AF", "#FFFFFF"),
    "Industrial": ("#334155", "#FFFFFF"),
    "Consumer": ("#B45309", "#FFFFFF"),
    "REIT": ("#047857", "#FFFFFF"),
    "ETF": ("#0F172A", "#FFFFFF"),
    "Finance": ("#9F1239", "#FFFFFF"),
    "Logistics": ("#0F766E", "#FFFFFF"),
    "Aviation": ("#DC2626", "#FFFFFF"),
    "Gaming": ("#7C2D12", "#FFFFFF"),
}


def now_myt_dt() -> datetime:
    return datetime.now(MYT)


def now_myt_str() -> str:
    return now_myt_dt().strftime("%Y-%m-%d %H:%M MYT")


def today_myt_str() -> str:
    return now_myt_dt().strftime("%Y-%m-%d")


# ==============================================================================
# EMBEDDED FRONTEND ASSETS (index.html, manifest.json, logo.png)
# Zero folders required — upload app.py (+ requirements.txt/Procfile/railway.json)
# ==============================================================================

MANIFEST = {
    "name": "Bursa Pulse Beta v3.0.3",
    "short_name": "BursaPulse",
    "version": "Beta v3.0.3",
    "start_url": "/",
    "display": "standalone",
    "background_color": "#F7F6F4",
    "theme_color": "#D90416",
    "icons": [
        {
            "src": "/logo.png",
            "sizes": "192x192",
            "type": "image/png"
        }
    ]
}

LOGO_PNG_BYTES = base64.b64decode(
    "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"
)

HTML_PAGE = base64.b64decode(
    "PCFET0NUWVBFIGh0bWw+CjxodG1sIGxhbmc9ImVuIj4KPGhlYWQ+CiAgPG1ldGEgY2hhcnNldD0iVVRGLTgiIC8+CiAgPG1ldGEg"
    "bmFtZT0idmlld3BvcnQiIGNvbnRlbnQ9IndpZHRoPWRldmljZS13aWR0aCwgaW5pdGlhbC1zY2FsZT0xLjAsIG1heGltdW0tc2Nh"
    "bGU9MS4wLCB1c2VyLXNjYWxhYmxlPW5vIiAvPgogIDx0aXRsZT5CdXJzYSBQdWxzZSBCZXRhIHYzLjAuMyDigJQgQ2xlYW4gUmlz"
    "ay1HYXRlZCBCdXJzYSBTY3JlZW5lcjwvdGl0bGU+CiAgPG1ldGEgbmFtZT0idGhlbWUtY29sb3IiIGNvbnRlbnQ9IiNGN0Y2RjQi"
    "IGlkPSJtZXRhVGhlbWVDb2xvciIgLz4KICA8bGluayByZWw9Im1hbmlmZXN0IiBocmVmPSIvbWFuaWZlc3QuanNvbiIgLz4KICA8"
    "bGluayByZWw9Imljb24iIHR5cGU9ImltYWdlL3BuZyIgaHJlZj0iL2xvZ28ucG5nIiAvPgogIDxsaW5rIHJlbD0iYXBwbGUtdG91"
    "Y2gtaWNvbiIgaHJlZj0iL2xvZ28ucG5nIiAvPgogIDxzY3JpcHQgc3JjPSJodHRwczovL2Nkbi50YWlsd2luZGNzcy5jb20iPjwv"
    "c2NyaXB0PgogIDxsaW5rIHJlbD0icHJlY29ubmVjdCIgaHJlZj0iaHR0cHM6Ly9mb250cy5nb29nbGVhcGlzLmNvbSIgLz4KICA8"
    "bGluayByZWw9InByZWNvbm5lY3QiIGhyZWY9Imh0dHBzOi8vZm9udHMuZ3N0YXRpYy5jb20iIGNyb3Nzb3JpZ2luIC8+CiAgPGxp"
    "bmsgaHJlZj0iaHR0cHM6Ly9mb250cy5nb29nbGVhcGlzLmNvbS9jc3MyP2ZhbWlseT1JbnRlcjp3Z2h0QDQwMDs1MDA7NjAwOzcw"
    "MDs4MDAmZmFtaWx5PUpldEJyYWlucytNb25vOndnaHRANTAwOzYwMDs3MDAmZmFtaWx5PVBsdXMrSmFrYXJ0YStTYW5zOndnaHRA"
    "NjAwOzcwMDs4MDAmZGlzcGxheT1zd2FwIiByZWw9InN0eWxlc2hlZXQiIC8+CiAgPHN0eWxlPgogICAgOnJvb3QgewogICAgICAt"
    "LWJnOiAjRjdGNkY0OwogICAgICAtLXN1cmZhY2U6ICNGRkZGRkY7CiAgICAgIC0tc3VyZmFjZS0yOiAjRjFFRkVBOwogICAgICAt"
    "LXN1cmZhY2UtMzogI0UzREZEOTsKICAgICAgLS1ib3JkZXI6IHJnYmEoMjgsIDI1LCAyMywgMC4wOCk7CiAgICAgIC0tdGV4dDog"
    "IzFDMTkxNzsKICAgICAgLS1zdWJ0ZXh0OiAjNkI2NTYwOwogICAgICAtLWJyYW5kOiAjRDkwNDE2OwogICAgICAtLWJyYW5kLXNv"
    "ZnQ6ICNGRkYxRjI7CiAgICAgIC0tYnJhbmQtaW5rOiAjQTMwMzEwOwogICAgICAtLW9rOiAjMDU5NjY5OwogICAgICAtLW9rLXNv"
    "ZnQ6ICNFQ0ZERjU7CiAgICAgIC0tb2staW5rOiAjMDQ3ODU3OwogICAgICAtLXdhdGNoOiAjRDk3NzA2OwogICAgICAtLXdhdGNo"
    "LXNvZnQ6ICNGRkZCRUI7CiAgICAgIC0td2F0Y2gtaW5rOiAjQjQ1MzA5OwogICAgICAtLWJsazogI0UxMUQ0ODsKICAgICAgLS1i"
    "bGstc29mdDogI0ZGRTRFNjsKICAgICAgLS1ibGstaW5rOiAjQkUxMjNDOwogICAgICAtLWRvY2stYmc6IHJnYmEoMjU1LCAyNTUs"
    "IDI1NSwgMC45Mik7CiAgICAgIC0tc2hhZG93LWNhcmQ6IDAgMXB4IDJweCByZ2JhKDI4LCAyNSwgMjMsIDAuMDQpLCAwIDhweCAy"
    "NHB4IC0xNHB4IHJnYmEoMjgsIDI1LCAyMywgMC4xMik7CiAgICAgIC0tc2hhZG93LWRvY2s6IDAgMThweCA0MHB4IC0xNHB4IHJn"
    "YmEoMjgsIDI1LCAyMywgMC4yMiksIDAgMnB4IDhweCByZ2JhKDI4LCAyNSwgMjMsIDAuMDYpOwogICAgICAtLXNwcmluZzogY3Vi"
    "aWMtYmV6aWVyKDAuMzQsIDEuNTYsIDAuNjQsIDEpOwogICAgICAtLWVhc2Utb3V0OiBjdWJpYy1iZXppZXIoMC4yMiwgMSwgMC4z"
    "NiwgMSk7CiAgICB9CiAgICBodG1sLmRhcmsgewogICAgICAtLWJnOiAjMEUwQzBEOwogICAgICAtLXN1cmZhY2U6ICMxNzE0MTU7"
    "CiAgICAgIC0tc3VyZmFjZS0yOiAjMjIxRDFGOwogICAgICAtLXN1cmZhY2UtMzogIzMwMjkyQzsKICAgICAgLS1ib3JkZXI6IHJn"
    "YmEoMjU1LCAyNTUsIDI1NSwgMC4wOSk7CiAgICAgIC0tdGV4dDogI0Y3RjZGNDsKICAgICAgLS1zdWJ0ZXh0OiAjQThBMjlFOwog"
    "ICAgICAtLWJyYW5kOiAjRkYzQjRFOwogICAgICAtLWJyYW5kLXNvZnQ6IHJnYmEoMjE3LCA0LCAyMiwgMC4xOCk7CiAgICAgIC0t"
    "YnJhbmQtaW5rOiAjRkY4Qzk3OwogICAgICAtLW9rOiAjMTBCOTgxOwogICAgICAtLW9rLXNvZnQ6IHJnYmEoMTYsIDE4NSwgMTI5"
    "LCAwLjE2KTsKICAgICAgLS1vay1pbms6ICMzNEQzOTk7CiAgICAgIC0td2F0Y2g6ICNGNTlFMEI7CiAgICAgIC0td2F0Y2gtc29m"
    "dDogcmdiYSgyNDUsIDE1OCwgMTEsIDAuMTYpOwogICAgICAtLXdhdGNoLWluazogI0ZCQkYyNDsKICAgICAgLS1ibGs6ICNGQjcx"
    "ODU7CiAgICAgIC0tYmxrLXNvZnQ6IHJnYmEoMjQ0LCA2MywgOTQsIDAuMTcpOwogICAgICAtLWJsay1pbms6ICNGREE0QUY7CiAg"
    "ICAgIC0tZG9jay1iZzogcmdiYSgyMywgMjAsIDIxLCAwLjkyKTsKICAgICAgLS1zaGFkb3ctY2FyZDogMCAxcHggMnB4IHJnYmEo"
    "MCwgMCwgMCwgMC41KSwgMCAxMnB4IDI4cHggLTE2cHggcmdiYSgwLCAwLCAwLCAwLjc4KTsKICAgICAgLS1zaGFkb3ctZG9jazog"
    "MCAxOHB4IDQ0cHggLTEwcHggcmdiYSgwLCAwLCAwLCAwLjg1KTsKICAgIH0KICAgICogeyBib3gtc2l6aW5nOiBib3JkZXItYm94"
    "OyAtd2Via2l0LXRhcC1oaWdobGlnaHQtY29sb3I6IHRyYW5zcGFyZW50OyB9CiAgICBodG1sLCBib2R5IHsKICAgICAgbWFyZ2lu"
    "OiAwOyBwYWRkaW5nOiAwOyBtaW4taGVpZ2h0OiAxMDB2aDsKICAgICAgZm9udC1mYW1pbHk6ICdJbnRlcicsIC1hcHBsZS1zeXN0"
    "ZW0sIEJsaW5rTWFjU3lzdGVtRm9udCwgc2Fucy1zZXJpZjsKICAgICAgYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tYmcpOyBjb2xv"
    "cjogdmFyKC0tdGV4dCk7CiAgICAgIHRyYW5zaXRpb246IGJhY2tncm91bmQtY29sb3IgMC4yMnMgZWFzZSwgY29sb3IgMC4yMnMg"
    "ZWFzZTsKICAgIH0KICAgIC5mb250LWRpc3BsYXkgeyBmb250LWZhbWlseTogJ1BsdXMgSmFrYXJ0YSBTYW5zJywgJ0ludGVyJywg"
    "c2Fucy1zZXJpZjsgfQogICAgLmZvbnQtbW9uby1udW0geyBmb250LWZhbWlseTogJ0pldEJyYWlucyBNb25vJywgdWktbW9ub3Nw"
    "YWNlLCBtb25vc3BhY2U7IGZvbnQtdmFyaWFudC1udW1lcmljOiB0YWJ1bGFyLW51bXM7IH0KICAgIC5uby1zY3JvbGxiYXI6Oi13"
    "ZWJraXQtc2Nyb2xsYmFyIHsgZGlzcGxheTogbm9uZTsgfQogICAgLm5vLXNjcm9sbGJhciB7IC1tcy1vdmVyZmxvdy1zdHlsZTog"
    "bm9uZTsgc2Nyb2xsYmFyLXdpZHRoOiBub25lOyB9CiAgICBAbWVkaWEgKG1pbi13aWR0aDogNTIwcHgpIHsKICAgICAgI2FwcEZy"
    "YW1lIHsgYm94LXNoYWRvdzogMCAwIDAgMXB4IHZhcigtLWJvcmRlciksIDAgMjhweCA3MHB4IC0yNHB4IHJnYmEoMCwwLDAsMC4y"
    "KTsgfQogICAgfQogICAgLmNhcmQgewogICAgICBiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlKTsKICAgICAgYm9yZGVy"
    "OiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsKICAgICAgYm94LXNoYWRvdzogdmFyKC0tc2hhZG93LWNhcmQpOwogICAgICB0cmFu"
    "c2l0aW9uOiB0cmFuc2Zvcm0gMC4xNnMgdmFyKC0tc3ByaW5nKSwgYmFja2dyb3VuZC1jb2xvciAwLjJzIGVhc2U7CiAgICB9CiAg"
    "ICAuY2FyZC10YXA6YWN0aXZlIHsgdHJhbnNmb3JtOiBzY2FsZSgwLjk4NSk7IH0KICAgIC5kb2NrIHsKICAgICAgYmFja2dyb3Vu"
    "ZC1jb2xvcjogdmFyKC0tZG9jay1iZyk7CiAgICAgIGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7CiAgICAgIGJveC1z"
    "aGFkb3c6IHZhcigtLXNoYWRvdy1kb2NrKTsKICAgICAgYmFja2Ryb3AtZmlsdGVyOiBibHVyKDIycHgpIHNhdHVyYXRlKDE4MCUp"
    "OwogICAgICAtd2Via2l0LWJhY2tkcm9wLWZpbHRlcjogYmx1cigyMnB4KSBzYXR1cmF0ZSgxODAlKTsKICAgIH0KICAgIC5uYXYt"
    "c2xpZGVyIHsKICAgICAgcG9zaXRpb246IGFic29sdXRlOyB0b3A6IDVweDsgYm90dG9tOiA1cHg7IGxlZnQ6IDVweDsKICAgICAg"
    "d2lkdGg6IGNhbGMoMjAlIC0gMnB4KTsgYm9yZGVyLXJhZGl1czogOTk5OXB4OwogICAgICBiYWNrZ3JvdW5kLWNvbG9yOiAjRDkw"
    "NDE2OwogICAgICBib3gtc2hhZG93OiAwIDZweCAxNnB4IC00cHggcmdiYSgyMTcsIDQsIDIyLCAwLjQyKTsKICAgICAgdHJhbnNp"
    "dGlvbjogdHJhbnNmb3JtIDAuMzZzIHZhcigtLXNwcmluZyk7CiAgICAgIHotaW5kZXg6IDA7IHBvaW50ZXItZXZlbnRzOiBub25l"
    "OwogICAgfQogICAgLm5hdi1idG4geyBwb3NpdGlvbjogcmVsYXRpdmU7IHotaW5kZXg6IDE7IHRyYW5zaXRpb246IGNvbG9yIDAu"
    "MnMgZWFzZSwgdHJhbnNmb3JtIDAuMTZzIHZhcigtLXNwcmluZyk7IH0KICAgIC5uYXYtYnRuOmFjdGl2ZSB7IHRyYW5zZm9ybTog"
    "c2NhbGUoMC45KTsgfQogICAgLm5hdi1idG4uaXMtYWN0aXZlIHsgY29sb3I6ICNGRkZGRkY7IH0KICAgIC5uYXYtYnRuOm5vdCgu"
    "aXMtYWN0aXZlKSB7IGNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsgfQogICAgLnNoYXJpYWgtY2hpcCB7IHRyYW5zaXRpb246IHRyYW5z"
    "Zm9ybSAwLjE4cyB2YXIoLS1zcHJpbmcpLCBiYWNrZ3JvdW5kLWNvbG9yIDAuMnMgZWFzZSwgY29sb3IgMC4ycyBlYXNlOyB9CiAg"
    "ICAuc2hhcmlhaC1jaGlwOmFjdGl2ZSB7IHRyYW5zZm9ybTogc2NhbGUoMC45KTsgfQogICAgLnNoYXJpYWgtY2hpcC5pcy1hY3Rp"
    "dmUgeyBiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1vay1zb2Z0KTsgY29sb3I6IHZhcigtLW9rLWluayk7IGJvcmRlci1jb2xvcjog"
    "cmdiYSg1LDE1MCwxMDUsMC4zNSk7IH0KICAgIEBrZXlmcmFtZXMgZmFkZVVwIHsgZnJvbSB7IG9wYWNpdHk6IDA7IHRyYW5zZm9y"
    "bTogdHJhbnNsYXRlWSg4cHgpOyB9IHRvIHsgb3BhY2l0eTogMTsgdHJhbnNmb3JtOiB0cmFuc2xhdGVZKDApOyB9IH0KICAgIC5m"
    "YWRlLXVwIHsgYW5pbWF0aW9uOiBmYWRlVXAgMC4yNHMgdmFyKC0tZWFzZS1vdXQpIGJvdGg7IH0KICAgIEBrZXlmcmFtZXMgc3Bp"
    "biB7IHRvIHsgdHJhbnNmb3JtOiByb3RhdGUoMzYwZGVnKTsgfSB9CiAgICAuc3BpbiB7IGFuaW1hdGlvbjogc3BpbiAwLjc1cyBs"
    "aW5lYXIgaW5maW5pdGU7IH0KICAgIC5zaGVldC1iZyB7IGJhY2tncm91bmQ6IHJnYmEoMTAsIDEwLCAxMiwgMC41Mik7IGJhY2tk"
    "cm9wLWZpbHRlcjogYmx1cig0cHgpOyB0cmFuc2l0aW9uOiBvcGFjaXR5IDAuMnMgZWFzZTsgfQogICAgLnNoZWV0LXBhbmVsIHsg"
    "YmFja2dyb3VuZDogdmFyKC0tc3VyZmFjZSk7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7IHRyYW5zaXRpb246IHRy"
    "YW5zZm9ybSAwLjNzIHZhcigtLWVhc2Utb3V0KSwgb3BhY2l0eSAwLjJzIGVhc2U7IH0KICAgIC5waWxsIHsgZGlzcGxheTogaW5s"
    "aW5lLWZsZXg7IGFsaWduLWl0ZW1zOiBjZW50ZXI7IGdhcDogNHB4OyBwYWRkaW5nOiAycHggN3B4OyBib3JkZXItcmFkaXVzOiA5"
    "OTk5cHg7IGZvbnQtc2l6ZTogOXB4OyBmb250LXdlaWdodDogNzAwOyBsZXR0ZXItc3BhY2luZzogMC4wMmVtOyB9CiAgICBpbnB1"
    "dCwgc2VsZWN0LCB0ZXh0YXJlYSB7IGZvbnQtZmFtaWx5OiBpbmhlcml0OyB9CiAgPC9zdHlsZT4KPC9oZWFkPgo8Ym9keSBjbGFz"
    "cz0iYW50aWFsaWFzZWQiPgogIDxkaXYgaWQ9ImFwcEZyYW1lIiBjbGFzcz0idy1mdWxsIG1heC13LVs0ODBweF0gbXgtYXV0byBt"
    "aW4taC1zY3JlZW4gcHgtMy41IHB0LTMgcGItMzYgcmVsYXRpdmUiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1iZyk7"
    "Ij4KCiAgICA8IS0tIEhFQURFUiBDQVBTVUxFIC0tPgogICAgPGhlYWRlciBjbGFzcz0icm91bmRlZC0yeGwgcHgtMyBweS0yIGZs"
    "ZXggaXRlbXMtY2VudGVyIGp1c3RpZnktYmV0d2VlbiBnYXAtMiBzdGlja3kgdG9wLTMgei00MCBtYi0zIHRleHQtd2hpdGUiCiAg"
    "ICAgICAgICAgIHN0eWxlPSJiYWNrZ3JvdW5kOiBsaW5lYXItZ3JhZGllbnQoMTM1ZGVnLCAjRDkwNDE2IDAlLCAjOUYwMzEwIDEw"
    "MCUpOyBib3gtc2hhZG93OiAwIDEycHggMjZweCAtMTBweCByZ2JhKDIxNyw0LDIyLDAuNDUpOyI+CiAgICAgIDxkaXYgY2xhc3M9"
    "ImZsZXggaXRlbXMtY2VudGVyIGdhcC0yIG1pbi13LTAiPgogICAgICAgIDxkaXYgY2xhc3M9InctOSBoLTkgcm91bmRlZC14bCBi"
    "Zy13aGl0ZSBmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWNlbnRlciBzaHJpbmstMCBzaGFkb3ctc20iPgogICAgICAgICAgPGlt"
    "ZyBzcmM9Ii9sb2dvLnBuZyIgYWx0PSJCdXJzYSBQdWxzZSIgY2xhc3M9InctOCBoLTggb2JqZWN0LWNvbnRhaW4iIC8+CiAgICAg"
    "ICAgPC9kaXY+CiAgICAgICAgPGRpdiBjbGFzcz0ibWluLXctMCI+CiAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNl"
    "bnRlciBnYXAtMS41Ij4KICAgICAgICAgICAgPGgxIGNsYXNzPSJmb250LWRpc3BsYXkgdGV4dC1bMTVweF0gZm9udC1leHRyYWJv"
    "bGQgdHJhY2tpbmctdGlnaHQgdHJ1bmNhdGUiPkJ1cnNhIFB1bHNlPC9oMT4KICAgICAgICAgICAgPHNwYW4gY2xhc3M9InB4LTEu"
    "NSBweS0wLjUgcm91bmRlZC1mdWxsIHRleHQtWzlweF0gZm9udC1tb25vLW51bSBmb250LWJvbGQgYmctd2hpdGUvMjAgYm9yZGVy"
    "IGJvcmRlci13aGl0ZS8yNSI+djMuMC4zPC9zcGFuPgogICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8cCBpZD0iaGVhZGVyU3Vi"
    "IiBjbGFzcz0idGV4dC1bOS41cHhdIHRleHQtd2hpdGUvODAgZm9udC1tb25vLW51bSB0cnVuY2F0ZSI+U1FMaXRlIOKAoiBGYWls"
    "LUNsb3NlZCBSaXNrIEdhdGU8L3A+CiAgICAgICAgPC9kaXY+CiAgICAgIDwvZGl2PgogICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0"
    "ZW1zLWNlbnRlciBnYXAtMS41IHNocmluay0wIj4KICAgICAgICA8YnV0dG9uIGlkPSJzeW5jQnRuIiB0eXBlPSJidXR0b24iIHRp"
    "dGxlPSJTeW5jIExpdmUgWWFob28gUHJpY2VzIiBjbGFzcz0idy04IGgtOCByb3VuZGVkLXhsIGJnLXdoaXRlLzE1IGJvcmRlciBi"
    "b3JkZXItd2hpdGUvMjUgZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1jZW50ZXIgYWN0aXZlOnNjYWxlLTkwIHRyYW5zaXRpb24t"
    "dHJhbnNmb3JtIj4KICAgICAgICAgIDxzdmcgaWQ9InN5bmNJY29uIiBjbGFzcz0idy00IGgtNCIgdmlld0JveD0iMCAwIDI0IDI0"
    "IiBmaWxsPSJub25lIiBzdHJva2U9ImN1cnJlbnRDb2xvciIgc3Ryb2tlLXdpZHRoPSIyLjEiIHN0cm9rZS1saW5lY2FwPSJyb3Vu"
    "ZCIgc3Ryb2tlLWxpbmVqb2luPSJyb3VuZCI+CiAgICAgICAgICAgIDxwYXRoIGQ9Ik0yMSAxMmE5IDkgMCAwIDAtOS05IDkuNzUg"
    "OS43NSAwIDAgMC02Ljc0IDIuNzRMMyA4Ii8+PHBhdGggZD0iTTMgM3Y1aDUiLz4KICAgICAgICAgICAgPHBhdGggZD0iTTMgMTJh"
    "OSA5IDAgMCAwIDkgOSA5Ljc1IDkuNzUgMCAwIDAgNi43NC0yLjc0TDIxIDE2Ii8+PHBhdGggZD0iTTE2IDE2aDV2NSIvPgogICAg"
    "ICAgICAgPC9zdmc+CiAgICAgICAgPC9idXR0b24+CiAgICAgICAgPGJ1dHRvbiBpZD0idGhlbWVCdG4iIHR5cGU9ImJ1dHRvbiIg"
    "dGl0bGU9IlRvZ2dsZSBUaGVtZSIgY2xhc3M9InctOCBoLTggcm91bmRlZC14bCBiZy13aGl0ZS8xNSBib3JkZXIgYm9yZGVyLXdo"
    "aXRlLzI1IGZsZXggaXRlbXMtY2VudGVyIGp1c3RpZnktY2VudGVyIGFjdGl2ZTpzY2FsZS05MCB0cmFuc2l0aW9uLXRyYW5zZm9y"
    "bSI+CiAgICAgICAgICA8c3ZnIGlkPSJpY29uU3VuIiBjbGFzcz0idy00IGgtNCBoaWRkZW4iIHZpZXdCb3g9IjAgMCAyNCAyNCIg"
    "ZmlsbD0ibm9uZSIgc3Ryb2tlPSJjdXJyZW50Q29sb3IiIHN0cm9rZS13aWR0aD0iMiI+PGNpcmNsZSBjeD0iMTIiIGN5PSIxMiIg"
    "cj0iNCIvPjxwYXRoIGQ9Ik0xMiAydjJNMTIgMjB2Mm0tNy4wNy0xNS4wNyAxLjQxIDEuNDFtMTEuMzIgMTEuMzIgMS40MSAxLjQx"
    "TTIgMTJoMm0xNiAwaDJtLTE1LjA3IDcuMDcgMS40MS0xLjQxbTExLjMyLTExLjMyIDEuNDEtMS40MSIvPjwvc3ZnPgogICAgICAg"
    "ICAgPHN2ZyBpZD0iaWNvbk1vb24iIGNsYXNzPSJ3LTQgaC00IiB2aWV3Qm94PSIwIDAgMjQgMjQiIGZpbGw9Im5vbmUiIHN0cm9r"
    "ZT0iY3VycmVudENvbG9yIiBzdHJva2Utd2lkdGg9IjIiPjxjaXJjbGUgY3g9IjEyIiBjeT0iMTIiIHI9IjkiLz48cGF0aCBkPSJN"
    "MTIgM2E5IDkgMCAwIDEgMCAxOFoiIGZpbGw9ImN1cnJlbnRDb2xvciIvPjwvc3ZnPgogICAgICAgIDwvYnV0dG9uPgogICAgICA8"
    "L2Rpdj4KICAgIDwvaGVhZGVyPgoKICAgIDwhLS0gU1lOQyBQUk9HUkVTUyBCQVIgLS0+CiAgICA8ZGl2IGlkPSJzeW5jQmFyIiBj"
    "bGFzcz0iaGlkZGVuIGNhcmQgcm91bmRlZC0yeGwgcHgtMyBweS0yIG1iLTMiPgogICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1z"
    "LWNlbnRlciBqdXN0aWZ5LWJldHdlZW4gZ2FwLTIgdGV4dC1bMTBweF0gZm9udC1zZW1pYm9sZCI+CiAgICAgICAgPHNwYW4gaWQ9"
    "InN5bmNCYXJUZXh0IiBjbGFzcz0idHJ1bmNhdGUiPkF1dG8tc3luY2luZy4uLjwvc3Bhbj4KICAgICAgICA8ZGl2IGNsYXNzPSJm"
    "bGV4IGl0ZW1zLWNlbnRlciBnYXAtMS41IHNocmluay0wIj4KICAgICAgICAgIDxidXR0b24gaWQ9InN5bmNCYXJSZXRyeUJ0biIg"
    "dHlwZT0iYnV0dG9uIiBjbGFzcz0iaGlkZGVuIHB4LTIgcHktMC41IHJvdW5kZWQtZnVsbCB0ZXh0LVs5cHhdIGZvbnQtYm9sZCB0"
    "ZXh0LXdoaXRlIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogI0Q5MDQxNjsiPlJldHJ5PC9idXR0b24+CiAgICAgICAgICA8c3Bh"
    "biBpZD0ic3luY0Jhck1ldGEiIGNsYXNzPSJmb250LW1vbm8tbnVtIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+MC8w"
    "PC9zcGFuPgogICAgICAgIDwvZGl2PgogICAgICA8L2Rpdj4KICAgICAgPGRpdiBjbGFzcz0idy1mdWxsIGgtMS41IHJvdW5kZWQt"
    "ZnVsbCBtdC0xLjUgb3ZlcmZsb3ctaGlkZGVuIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0zKTsiPgog"
    "ICAgICAgIDxkaXYgaWQ9InN5bmNCYXJGaWxsIiBjbGFzcz0iaC1mdWxsIHJvdW5kZWQtZnVsbCB0cmFuc2l0aW9uLWFsbCBkdXJh"
    "dGlvbi0zMDAiIHN0eWxlPSJ3aWR0aDogMCU7IGJhY2tncm91bmQtY29sb3I6ICNEOTA0MTY7Ij48L2Rpdj4KICAgICAgPC9kaXY+"
    "CiAgICAgIDxwIGlkPSJzeW5jQmFyU3ViIiBjbGFzcz0idGV4dC1bOS41cHhdIGZvbnQtbW9uby1udW0gbXQtMSB0cnVuY2F0ZSIg"
    "c3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPjwvcD4KICAgIDwvZGl2PgoKICAgIDwhLS0gPT09PT09PT09PT09PT09PT0g"
    "VEFCIDE6IFNDUkVFTkVSID09PT09PT09PT09PT09PT09IC0tPgogICAgPG1haW4gaWQ9InRhYi1zY3JlZW5lciIgY2xhc3M9InNw"
    "YWNlLXktMyI+CiAgICAgIDxzZWN0aW9uIGNsYXNzPSJjYXJkIHJvdW5kZWQtWzI0cHhdIHAtNCBzcGFjZS15LTMiPgogICAgICAg"
    "IDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGp1c3RpZnktYmV0d2VlbiBnYXAtMiBmbGV4LXdyYXAiPgogICAgICAgICAg"
    "PGRpdiBjbGFzcz0iaW5saW5lLWZsZXggaXRlbXMtY2VudGVyIGdhcC0xLjUgcHgtMi41IHB5LTEgcm91bmRlZC1mdWxsIHRleHQt"
    "WzEwLjVweF0gZm9udC1zZW1pYm9sZCIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UtMik7Ij4KICAgICAg"
    "ICAgICAgPHNwYW4gaWQ9InNlc3Npb25Eb3QiIGNsYXNzPSJ3LTIgaC0yIHJvdW5kZWQtZnVsbCI+PC9zcGFuPgogICAgICAgICAg"
    "ICA8c3BhbiBpZD0ic2Vzc2lvbkxibCI+Q2hlY2tpbmcgTVlULi4uPC9zcGFuPgogICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8"
    "c3BhbiBpZD0ia2xjaVBpbGwiIGNsYXNzPSJweC0yLjUgcHktMSByb3VuZGVkLWZ1bGwgdGV4dC1bMTBweF0gZm9udC1tb25vLW51"
    "bSBmb250LWJvbGQiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlLTIpOyBjb2xvcjogdmFyKC0tc3VidGV4"
    "dCk7Ij5LTENJOiBOL0E8L3NwYW4+CiAgICAgICAgPC9kaXY+CgogICAgICAgIDwhLS0gNCBSaXNrLUdhdGUgU2VnbWVudHMgLS0+"
    "CiAgICAgICAgPGRpdiBjbGFzcz0iZ3JpZCBncmlkLWNvbHMtNCBnYXAtMS41Ij4KICAgICAgICAgIDxidXR0b24gdHlwZT0iYnV0"
    "dG9uIiBkYXRhLWdmaWx0ZXI9IkVMSUdJQkxFIiBjbGFzcz0iZ3NlZyByb3VuZGVkLTJ4bCBwLTIgdGV4dC1sZWZ0IGFjdGl2ZTpz"
    "Y2FsZS05NSB0cmFuc2l0aW9uLXRyYW5zZm9ybSIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLW9rLXNvZnQpOyBib3Jk"
    "ZXI6IDEuNXB4IHNvbGlkIHRyYW5zcGFyZW50OyI+CiAgICAgICAgICAgIDxwIGNsYXNzPSJ0ZXh0LVs5cHhdIGZvbnQtYm9sZCB1"
    "cHBlcmNhc2UiIHN0eWxlPSJjb2xvcjogdmFyKC0tb2staW5rKTsiPkVsaWdpYmxlPC9wPgogICAgICAgICAgICA8cCBpZD0iY250"
    "T2siIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQtYmFzZSBmb250LWV4dHJhYm9sZCIgc3R5bGU9ImNvbG9yOiB2YXIoLS1vay1p"
    "bmspOyI+MDwvcD4KICAgICAgICAgIDwvYnV0dG9uPgogICAgICAgICAgPGJ1dHRvbiB0eXBlPSJidXR0b24iIGRhdGEtZ2ZpbHRl"
    "cj0iV0FUQ0giIGNsYXNzPSJnc2VnIHJvdW5kZWQtMnhsIHAtMiB0ZXh0LWxlZnQgYWN0aXZlOnNjYWxlLTk1IHRyYW5zaXRpb24t"
    "dHJhbnNmb3JtIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0td2F0Y2gtc29mdCk7IGJvcmRlcjogMS41cHggc29saWQg"
    "dHJhbnNwYXJlbnQ7Ij4KICAgICAgICAgICAgPHAgY2xhc3M9InRleHQtWzlweF0gZm9udC1ib2xkIHVwcGVyY2FzZSIgc3R5bGU9"
    "ImNvbG9yOiB2YXIoLS13YXRjaC1pbmspOyI+V2F0Y2g8L3A+CiAgICAgICAgICAgIDxwIGlkPSJjbnRXYXRjaCIgY2xhc3M9ImZv"
    "bnQtbW9uby1udW0gdGV4dC1iYXNlIGZvbnQtZXh0cmFib2xkIiBzdHlsZT0iY29sb3I6IHZhcigtLXdhdGNoLWluayk7Ij4wPC9w"
    "PgogICAgICAgICAgPC9idXR0b24+CiAgICAgICAgICA8YnV0dG9uIHR5cGU9ImJ1dHRvbiIgZGF0YS1nZmlsdGVyPSJCTE9DS0VE"
    "IiBjbGFzcz0iZ3NlZyByb3VuZGVkLTJ4bCBwLTIgdGV4dC1sZWZ0IGFjdGl2ZTpzY2FsZS05NSB0cmFuc2l0aW9uLXRyYW5zZm9y"
    "bSIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLWJsay1zb2Z0KTsgYm9yZGVyOiAxLjVweCBzb2xpZCB0cmFuc3BhcmVu"
    "dDsiPgogICAgICAgICAgICA8cCBjbGFzcz0idGV4dC1bOXB4XSBmb250LWJvbGQgdXBwZXJjYXNlIiBzdHlsZT0iY29sb3I6IHZh"
    "cigtLWJsay1pbmspOyI+QmxvY2tlZDwvcD4KICAgICAgICAgICAgPHAgaWQ9ImNudEJsayIgY2xhc3M9ImZvbnQtbW9uby1udW0g"
    "dGV4dC1iYXNlIGZvbnQtZXh0cmFib2xkIiBzdHlsZT0iY29sb3I6IHZhcigtLWJsay1pbmspOyI+MDwvcD4KICAgICAgICAgIDwv"
    "YnV0dG9uPgogICAgICAgICAgPGJ1dHRvbiB0eXBlPSJidXR0b24iIGRhdGEtZ2ZpbHRlcj0iVU5QUklDRUQiIGNsYXNzPSJnc2Vn"
    "IHJvdW5kZWQtMnhsIHAtMiB0ZXh0LWxlZnQgYWN0aXZlOnNjYWxlLTk1IHRyYW5zaXRpb24tdHJhbnNmb3JtIiBzdHlsZT0iYmFj"
    "a2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgYm9yZGVyOiAxLjVweCBzb2xpZCB0cmFuc3BhcmVudDsiPgogICAgICAg"
    "ICAgICA8cCBjbGFzcz0idGV4dC1bOXB4XSBmb250LWJvbGQgdXBwZXJjYXNlIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQp"
    "OyI+Tm8gUHJpY2U8L3A+CiAgICAgICAgICAgIDxwIGlkPSJjbnRVbnAiIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQtYmFzZSBm"
    "b250LWV4dHJhYm9sZCI+MDwvcD4KICAgICAgICAgIDwvYnV0dG9uPgogICAgICAgIDwvZGl2PgoKICAgICAgICA8IS0tIFRvcCBF"
    "bGlnaWJsZSBSYWRhciAoU1RSSUNUOiBSaXNrLUdhdGUgUGFzc2VkIE9ubHkpIC0tPgogICAgICAgIDxkaXYgaWQ9InRvcFJhZGFy"
    "V3JhcCIgY2xhc3M9InJvdW5kZWQtMnhsIHAtMyIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UtMik7IGJv"
    "cmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7Ij48L2Rpdj4KICAgICAgPC9zZWN0aW9uPgoKICAgICAgPCEtLSBTZWFyY2gg"
    "JiBWaWV3IFN3aXRjaCAtLT4KICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIgZ2FwLTIiPgogICAgICAgIDxkaXYg"
    "Y2xhc3M9InJlbGF0aXZlIGZsZXgtMSI+CiAgICAgICAgICA8c3ZnIGNsYXNzPSJ3LTQgaC00IGFic29sdXRlIGxlZnQtMyB0b3At"
    "MS8yIC10cmFuc2xhdGUteS0xLzIgcG9pbnRlci1ldmVudHMtbm9uZSIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiIHZp"
    "ZXdCb3g9IjAgMCAyNCAyNCIgZmlsbD0ibm9uZSIgc3Ryb2tlPSJjdXJyZW50Q29sb3IiIHN0cm9rZS13aWR0aD0iMiI+PGNpcmNs"
    "ZSBjeD0iMTEiIGN5PSIxMSIgcj0iOCIvPjxwYXRoIGQ9Im0yMSAyMS00LjMtNC4zIi8+PC9zdmc+CiAgICAgICAgICA8aW5wdXQg"
    "aWQ9InNlYXJjaElucHV0IiB0eXBlPSJ0ZXh0IiBwbGFjZWhvbGRlcj0iU2VhcmNoIHRpY2tlciwgNC1kaWdpdCBjb2RlLCBvciBu"
    "YW1lLi4uIiBjbGFzcz0idy1mdWxsIHJvdW5kZWQteGwgcHktMiBwbC05IHByLTggdGV4dC14cyBmb250LW1lZGl1bSBmb2N1czpv"
    "dXRsaW5lLW5vbmUiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlKTsgY29sb3I6IHZhcigtLXRleHQpOyBi"
    "b3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyIgLz4KICAgICAgICAgIDxidXR0b24gaWQ9ImNsZWFyU2VhcmNoQnRuIiB0"
    "eXBlPSJidXR0b24iIGNsYXNzPSJoaWRkZW4gYWJzb2x1dGUgcmlnaHQtMiB0b3AtMS8yIC10cmFuc2xhdGUteS0xLzIgdy01IGgt"
    "NSByb3VuZGVkLWZ1bGwgdGV4dC1bMTBweF0gaXRlbXMtY2VudGVyIGp1c3RpZnktY2VudGVyIiBzdHlsZT0iYmFja2dyb3VuZC1j"
    "b2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgY29sb3I6IHZhcigtLXN1YnRleHQpOyI+4pyVPC9idXR0b24+CiAgICAgICAgPC9kaXY+"
    "CiAgICAgICAgPGRpdiBjbGFzcz0iaW5saW5lLWZsZXggcC0wLjUgcm91bmRlZC14bCBzaHJpbmstMCIgc3R5bGU9ImJhY2tncm91"
    "bmQtY29sb3I6IHZhcigtLXN1cmZhY2UpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyI+CiAgICAgICAgICA8YnV0"
    "dG9uIHR5cGU9ImJ1dHRvbiIgZGF0YS12aWV3PSJsaXN0IiBjbGFzcz0idmlldy1idG4gcHgtMi41IGgtNyByb3VuZGVkLVsxMHB4"
    "XSB0ZXh0LVsxMHB4XSBmb250LWJvbGQiPkxpc3Q8L2J1dHRvbj4KICAgICAgICAgIDxidXR0b24gdHlwZT0iYnV0dG9uIiBkYXRh"
    "LXZpZXc9ImdyaWQiIGNsYXNzPSJ2aWV3LWJ0biBweC0yLjUgaC03IHJvdW5kZWQtWzEwcHhdIHRleHQtWzEwcHhdIGZvbnQtYm9s"
    "ZCI+MsOXMjwvYnV0dG9uPgogICAgICAgIDwvZGl2PgogICAgICA8L2Rpdj4KCiAgICAgIDxkaXYgaWQ9ImNhdENoaXBzIiBjbGFz"
    "cz0iZmxleCBpdGVtcy1jZW50ZXIgZ2FwLTEuNSBvdmVyZmxvdy14LWF1dG8gbm8tc2Nyb2xsYmFyIHBiLTAuNSI+PC9kaXY+Cgog"
    "ICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWJldHdlZW4gZ2FwLTIgcHgtMC41Ij4KICAgICAgICA8"
    "cCBjbGFzcz0idGV4dC1bMTAuNXB4XSBmb250LWJvbGQgdXBwZXJjYXNlIHRyYWNraW5nLXdpZGVyIHRydW5jYXRlIiBzdHlsZT0i"
    "Y29sb3I6IHZhcigtLXN1YnRleHQpOyI+Q291bnRlcnMgPHNwYW4gaWQ9Imxpc3RDb3VudCIgY2xhc3M9ImZvbnQtbW9uby1udW0g"
    "bWwtMSI+MDwvc3Bhbj4gPHNwYW4gaWQ9ImFjdGl2ZUZpbHRlck5vdGUiIGNsYXNzPSJub3JtYWwtY2FzZSBmb250LXNlbWlib2xk"
    "IG1sLTEiIHN0eWxlPSJjb2xvcjogdmFyKC0tYnJhbmQpOyI+PC9zcGFuPjwvcD4KICAgICAgICA8YnV0dG9uIGlkPSJjbGVhckdh"
    "dGVCdG4iIHR5cGU9ImJ1dHRvbiIgY2xhc3M9ImhpZGRlbiBzaHJpbmstMCB0ZXh0LVsxMC41cHhdIGZvbnQtYm9sZCIgc3R5bGU9"
    "ImNvbG9yOiB2YXIoLS1icmFuZCk7Ij5SZXNldCBmaWx0ZXJzPC9idXR0b24+CiAgICAgIDwvZGl2PgoKICAgICAgPGRpdiBpZD0i"
    "c3RvY2tDb250YWluZXIiPjwvZGl2PgogICAgICA8ZGl2IGlkPSJzY3JlZW5lckVtcHR5IiBjbGFzcz0iaGlkZGVuIGNhcmQgcm91"
    "bmRlZC0yeGwgcC02IHRleHQtY2VudGVyIHNwYWNlLXktMiI+CiAgICAgICAgPHAgY2xhc3M9InRleHQtc20gZm9udC1ib2xkIj5O"
    "byBtYXRjaGluZyBjb3VudGVyczwvcD4KICAgICAgICA8cCBjbGFzcz0idGV4dC1bMTFweF0iIHN0eWxlPSJjb2xvcjogdmFyKC0t"
    "c3VidGV4dCk7Ij5BZGp1c3QgZmlsdGVycyBvciB0YXAgU3luYyBMaXZlIHRvIHB1bGwgWWFob28gRmluYW5jZSAoLktMKSBxdW90"
    "ZXMuPC9wPgogICAgICA8L2Rpdj4KICAgIDwvbWFpbj4KCiAgICA8IS0tID09PT09PT09PT09PT09PT09IFRBQiAyOiBSSVNLICYg"
    "RkVFRCA9PT09PT09PT09PT09PT09PSAtLT4KICAgIDxzZWN0aW9uIGlkPSJ0YWItcmlzayIgY2xhc3M9ImhpZGRlbiBzcGFjZS15"
    "LTMiPgogICAgICA8ZGl2IGNsYXNzPSJjYXJkIHJvdW5kZWQtWzI0cHhdIHAtNCBzcGFjZS15LTMiPgogICAgICAgIDxkaXYgY2xh"
    "c3M9ImZsZXggaXRlbXMtY2VudGVyIGp1c3RpZnktYmV0d2VlbiI+CiAgICAgICAgICA8ZGl2PgogICAgICAgICAgICA8aDIgY2xh"
    "c3M9ImZvbnQtZGlzcGxheSB0ZXh0LWJhc2UgZm9udC1leHRyYWJvbGQgdHJhY2tpbmctdGlnaHQiPlJpc2sgR2F0ZSBNb25pdG9y"
    "PC9oMj4KICAgICAgICAgICAgPHAgY2xhc3M9InRleHQtWzEwLjVweF0iIHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5G"
    "YWlsLWNsb3NlZCBibG9ja3MgYXBwbGllZCB0byBSYWRhciwgUG9ydGZvbGlvICZhbXA7IFRlbGVncmFtPC9wPgogICAgICAgICAg"
    "PC9kaXY+CiAgICAgICAgICA8c3BhbiBpZD0icmlza1N1bW1hcnlQaWxsIiBjbGFzcz0icGlsbCBmb250LW1vbm8tbnVtIiBzdHls"
    "ZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tYmxrLXNvZnQpOyBjb2xvcjogdmFyKC0tYmxrLWluayk7Ij4wIEJsb2NrZWQ8L3Nw"
    "YW4+CiAgICAgICAgPC9kaXY+CgogICAgICAgIDwhLS0gQWRkIE1hbnVhbCBHb3Zlcm5hbmNlIEZsYWcgLS0+CiAgICAgICAgPGZv"
    "cm0gaWQ9Im1hbnVhbEZsYWdGb3JtIiBjbGFzcz0icm91bmRlZC0yeGwgcC0zIHNwYWNlLXktMiIgc3R5bGU9ImJhY2tncm91bmQt"
    "Y29sb3I6IHZhcigtLXN1cmZhY2UtMik7Ij4KICAgICAgICAgIDxwIGNsYXNzPSJ0ZXh0LVsxMHB4XSBmb250LWJvbGQgdXBwZXJj"
    "YXNlIHRyYWNraW5nLXdpZGVyIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+QWRkIE1hbnVhbCBHb3Zlcm5hbmNlIC8g"
    "TGVnYWwgRmxhZzwvcD4KICAgICAgICAgIDxkaXYgY2xhc3M9ImdyaWQgZ3JpZC1jb2xzLTMgZ2FwLTEuNSI+CiAgICAgICAgICAg"
    "IDxpbnB1dCBpZD0icmZUaWNrZXIiIHJlcXVpcmVkIHBsYWNlaG9sZGVyPSIwMTM4IG9yIE1ZRUcuS0wiIGNsYXNzPSJjb2wtc3Bh"
    "bi0yIHJvdW5kZWQteGwgcHgtMi41IHB5LTIgdGV4dC14cyBmb250LW1vbm8tbnVtIGZvY3VzOm91dGxpbmUtbm9uZSIgc3R5bGU9"
    "ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UpOyBjb2xvcjogdmFyKC0tdGV4dCk7IGJvcmRlcjogMXB4IHNvbGlkIHZh"
    "cigtLWJvcmRlcik7IiAvPgogICAgICAgICAgICA8c2VsZWN0IGlkPSJyZlR5cGUiIGNsYXNzPSJyb3VuZGVkLXhsIHB4LTIgcHkt"
    "MiB0ZXh0LVsxMXB4XSBmb250LWJvbGQgZm9jdXM6b3V0bGluZS1ub25lIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0t"
    "c3VyZmFjZSk7IGNvbG9yOiB2YXIoLS10ZXh0KTsgYm9yZGVyOiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsiPgogICAgICAgICAg"
    "ICAgIDxvcHRpb24+TEVHQUwvREVCVDwvb3B0aW9uPgogICAgICAgICAgICAgIDxvcHRpb24+UE4xNy9HTjM8L29wdGlvbj4KICAg"
    "ICAgICAgICAgICA8b3B0aW9uPkFVRElUPC9vcHRpb24+CiAgICAgICAgICAgICAgPG9wdGlvbj5ESUxVVElPTjwvb3B0aW9uPgog"
    "ICAgICAgICAgICAgIDxvcHRpb24+TUFOVUFMPC9vcHRpb24+CiAgICAgICAgICAgIDwvc2VsZWN0PgogICAgICAgICAgPC9kaXY+"
    "CiAgICAgICAgICA8aW5wdXQgaWQ9InJmUmVhc29uIiByZXF1aXJlZCBwbGFjZWhvbGRlcj0iUmVhc29uIChlLmcuIHN1a3VrIGRl"
    "ZmF1bHQsIEJ1cnNhIGxhd3N1aXQsIHdpbmRpbmctdXApIiBjbGFzcz0idy1mdWxsIHJvdW5kZWQteGwgcHgtMi41IHB5LTIgdGV4"
    "dC14cyBmb2N1czpvdXRsaW5lLW5vbmUiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlKTsgY29sb3I6IHZh"
    "cigtLXRleHQpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyIgLz4KICAgICAgICAgIDxidXR0b24gdHlwZT0ic3Vi"
    "bWl0IiBjbGFzcz0idy1mdWxsIHB5LTIgcm91bmRlZC14bCB0ZXh0LXhzIGZvbnQtYm9sZCB0ZXh0LXdoaXRlIiBzdHlsZT0iYmFj"
    "a2dyb3VuZC1jb2xvcjogI0Q5MDQxNjsiPkZsYWcgJmFtcDsgRXhjbHVkZSBDb3VudGVyPC9idXR0b24+CiAgICAgICAgPC9mb3Jt"
    "PgogICAgICA8L2Rpdj4KCiAgICAgIDxkaXYgY2xhc3M9ImNhcmQgcm91bmRlZC1bMjJweF0gcC00IHNwYWNlLXktMi41Ij4KICAg"
    "ICAgICA8aDMgY2xhc3M9InRleHQtWzEwLjVweF0gZm9udC1ib2xkIHVwcGVyY2FzZSB0cmFja2luZy13aWRlciIgc3R5bGU9ImNv"
    "bG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPk1hbnVhbCBCbGFja2xpc3Q8L2gzPgogICAgICAgIDxkaXYgaWQ9Im1hbnVhbEZsYWdzTGlz"
    "dCIgY2xhc3M9InNwYWNlLXktMiI+PC9kaXY+CiAgICAgIDwvZGl2PgoKICAgICAgPGRpdiBjbGFzcz0iY2FyZCByb3VuZGVkLVsy"
    "MnB4XSBwLTQgc3BhY2UteS0yLjUiPgogICAgICAgIDxoMyBjbGFzcz0idGV4dC1bMTAuNXB4XSBmb250LWJvbGQgdXBwZXJjYXNl"
    "IHRyYWNraW5nLXdpZGVyIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+QXV0by1CbG9ja2VkIENvdW50ZXJzICg1Mlcg"
    "REQgLyBLbmlmZSAvIExpcXVpZGl0eSAvIFFSKTwvaDM+CiAgICAgICAgPGRpdiBpZD0iYXV0b0Jsb2NrZWRMaXN0IiBjbGFzcz0i"
    "c3BhY2UteS0yIj48L2Rpdj4KICAgICAgPC9kaXY+CgogICAgICA8ZGl2IGNsYXNzPSJjYXJkIHJvdW5kZWQtWzIycHhdIHAtNCBz"
    "cGFjZS15LTIuNSI+CiAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1iZXR3ZWVuIj4KICAgICAg"
    "ICAgIDxkaXY+CiAgICAgICAgICAgIDxoMyBjbGFzcz0idGV4dC1bMTAuNXB4XSBmb250LWJvbGQgdXBwZXJjYXNlIHRyYWNraW5n"
    "LXdpZGVyIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+TGl2ZSBZYWhvbyBIZWFkbGluZXM8L2gzPgogICAgICAgICAg"
    "ICA8cCBjbGFzcz0idGV4dC1bMTBweF0iIHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5aZXJvIGhhcmRjb2RlZCBhcnRp"
    "Y2xlcyDigJQgZmV0Y2hlZCBsaXZlIG9uIGRlbWFuZDwvcD4KICAgICAgICAgIDwvZGl2PgogICAgICAgICAgPGJ1dHRvbiBpZD0i"
    "cmVmcmVzaE5ld3NCdG4iIHR5cGU9ImJ1dHRvbiIgY2xhc3M9InB4LTMgcHktMS41IHJvdW5kZWQteGwgdGV4dC1bMTBweF0gZm9u"
    "dC1ib2xkIHRleHQtd2hpdGUiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiAjMUMxOTE3OyI+RmV0Y2ggTGl2ZTwvYnV0dG9uPgog"
    "ICAgICAgIDwvZGl2PgogICAgICAgIDxkaXYgaWQ9ImxpdmVOZXdzTGlzdCIgY2xhc3M9InNwYWNlLXktMiI+PC9kaXY+CiAgICAg"
    "IDwvZGl2PgogICAgPC9zZWN0aW9uPgoKICAgIDwhLS0gPT09PT09PT09PT09PT09PT0gVEFCIDM6IEFJIElOVEVMID09PT09PT09"
    "PT09PT09PT09IC0tPgogICAgPHNlY3Rpb24gaWQ9InRhYi1pbnRlbCIgY2xhc3M9ImhpZGRlbiBzcGFjZS15LTMiPgogICAgICA8"
    "ZGl2IGNsYXNzPSJjYXJkIHJvdW5kZWQtWzI0cHhdIHAtNCBzcGFjZS15LTMuNSI+CiAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBp"
    "dGVtcy1zdGFydCBqdXN0aWZ5LWJldHdlZW4gZ2FwLTIiPgogICAgICAgICAgPGRpdj4KICAgICAgICAgICAgPHNwYW4gaWQ9ImFp"
    "TW9kZVBpbGwiIGNsYXNzPSJwaWxsIGZvbnQtbW9uby1udW0iIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS13YXRjaC1z"
    "b2Z0KTsgY29sb3I6IHZhcigtLXdhdGNoLWluayk7Ij5DT0xMRUNUIE9OTFk8L3NwYW4+CiAgICAgICAgICAgIDxoMiBjbGFzcz0i"
    "Zm9udC1kaXNwbGF5IHRleHQtbGcgZm9udC1leHRyYWJvbGQgdHJhY2tpbmctdGlnaHQgbXQtMS41Ij5BSSBMZWFybmluZyBFbmdp"
    "bmU8L2gyPgogICAgICAgICAgICA8cCBpZD0iYWlOb3RlTGJsIiBjbGFzcz0idGV4dC1bMTFweF0gbGVhZGluZy1zbnVnIG10LTAu"
    "NSIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPkxvYWRpbmcgc3RhdHVzLi4uPC9wPgogICAgICAgICAgPC9kaXY+CiAg"
    "ICAgICAgICA8ZGl2IGNsYXNzPSJ0ZXh0LXJpZ2h0IHNocmluay0wIj4KICAgICAgICAgICAgPHAgY2xhc3M9InRleHQtWzlweF0g"
    "Zm9udC1ib2xkIHVwcGVyY2FzZSIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPldpbiBSYXRlPC9wPgogICAgICAgICAg"
    "ICA8cCBpZD0iYWlXaW5MYmwiIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQtMnhsIGZvbnQtZXh0cmFib2xkIGxlYWRpbmctbm9u"
    "ZSBtdC0xIj5OL0E8L3A+CiAgICAgICAgICA8L2Rpdj4KICAgICAgICA8L2Rpdj4KCiAgICAgICAgPCEtLSBTYW1wbGUgY29sbGVj"
    "dGlvbiBwcm9ncmVzcyBiYXIgLS0+CiAgICAgICAgPGRpdj4KICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXgganVzdGlmeS1iZXR3"
    "ZWVuIHRleHQtWzEwcHhdIGZvbnQtbW9uby1udW0gZm9udC1ib2xkIG1iLTEiIHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7"
    "Ij4KICAgICAgICAgICAgPHNwYW4+T3V0LW9mLVNhbXBsZSBNYXR1cml0eTwvc3Bhbj4KICAgICAgICAgICAgPHNwYW4gaWQ9ImFp"
    "UHJvZ0xibCI+MCAvIDMwPC9zcGFuPgogICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8ZGl2IGNsYXNzPSJ3LWZ1bGwgaC0yIHJv"
    "dW5kZWQtZnVsbCBvdmVyZmxvdy1oaWRkZW4iIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlLTMpOyI+CiAg"
    "ICAgICAgICAgIDxkaXYgaWQ9ImFpUHJvZ0ZpbGwiIGNsYXNzPSJoLWZ1bGwgcm91bmRlZC1mdWxsIHRyYW5zaXRpb24tYWxsIGR1"
    "cmF0aW9uLTMwMCIgc3R5bGU9IndpZHRoOiAwJTsgYmFja2dyb3VuZC1jb2xvcjogI0Q5MDQxNjsiPjwvZGl2PgogICAgICAgICAg"
    "PC9kaXY+CiAgICAgICAgPC9kaXY+CgogICAgICAgIDxkaXYgY2xhc3M9ImdyaWQgZ3JpZC1jb2xzLTQgZ2FwLTEuNSBwdC0yLjUg"
    "dGV4dC1jZW50ZXIgYm9yZGVyLXQiIHN0eWxlPSJib3JkZXItY29sb3I6IHZhcigtLWJvcmRlcik7Ij4KICAgICAgICAgIDxkaXY+"
    "PHAgY2xhc3M9InRleHQtWzlweF0iIHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5BdmcgTmV0PC9wPjxwIGlkPSJhaUF2"
    "Z0xibCIgY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC14cyBmb250LWJvbGQgbXQtMC41Ij5OL0E8L3A+PC9kaXY+CiAgICAgICAg"
    "ICA8ZGl2PjxwIGNsYXNzPSJ0ZXh0LVs5cHhdIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+S0xDSSAzMGQ8L3A+PHAg"
    "aWQ9ImFpS2xjaUxibCIgY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC14cyBmb250LWJvbGQgbXQtMC41Ij5OL0E8L3A+PC9kaXY+"
    "CiAgICAgICAgICA8ZGl2PjxwIGNsYXNzPSJ0ZXh0LVs5cHhdIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+QWxwaGE8"
    "L3A+PHAgaWQ9ImFpQWxwaGFMYmwiIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQteHMgZm9udC1ib2xkIG10LTAuNSI+Ti9BPC9w"
    "PjwvZGl2PgogICAgICAgICAgPGRpdj48cCBjbGFzcz0idGV4dC1bOXB4XSIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsi"
    "Pk1heCBERDwvcD48cCBpZD0iYWlEZExibCIgY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC14cyBmb250LWJvbGQgbXQtMC41Ij5O"
    "L0E8L3A+PC9kaXY+CiAgICAgICAgPC9kaXY+CgogICAgICAgIDxkaXYgY2xhc3M9ImdyaWQgZ3JpZC1jb2xzLTMgZ2FwLTIiPgog"
    "ICAgICAgICAgPGJ1dHRvbiBpZD0icnVuTGVhcm5CdG4iIHR5cGU9ImJ1dHRvbiIgY2xhc3M9ImNvbC1zcGFuLTIgcHktMi41IHJv"
    "dW5kZWQteGwgdGV4dC14cyBmb250LWJvbGQgdGV4dC13aGl0ZSIgc3R5bGU9ImJhY2tncm91bmQ6IGxpbmVhci1ncmFkaWVudCgx"
    "MzVkZWcsI0Q5MDQxNiwjOUYwMzEwKTsiPlJ1biBTbmFwc2hvdCAmYW1wOyBDeWNsZTwvYnV0dG9uPgogICAgICAgICAgPGJ1dHRv"
    "biBpZD0icm9sbGJhY2tCdG4iIHR5cGU9ImJ1dHRvbiIgY2xhc3M9InB5LTIuNSByb3VuZGVkLXhsIHRleHQteHMgZm9udC1ib2xk"
    "IiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgYm9yZGVyOiAxcHggc29saWQgdmFyKC0tYm9yZGVy"
    "KTsiPlJvbGxiYWNrPC9idXR0b24+CiAgICAgICAgPC9kaXY+CiAgICAgIDwvZGl2PgoKICAgICAgPGRpdiBjbGFzcz0iY2FyZCBy"
    "b3VuZGVkLVsyMnB4XSBwLTQgc3BhY2UteS0yLjUiPgogICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGp1c3Rp"
    "ZnktYmV0d2VlbiI+CiAgICAgICAgICA8aDMgY2xhc3M9InRleHQtWzEwLjVweF0gZm9udC1ib2xkIHVwcGVyY2FzZSB0cmFja2lu"
    "Zy13aWRlciIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPkZhY3RvciBXZWlnaHRzPC9oMz4KICAgICAgICAgIDxzcGFu"
    "IGlkPSJhaUxvY2tIaW50IiBjbGFzcz0idGV4dC1bOS41cHhdIGZvbnQtYm9sZCIgc3R5bGU9ImNvbG9yOiB2YXIoLS13YXRjaC1p"
    "bmspOyI+TG9ja2VkIHVudGlsIG4mZ2U7MzA8L3NwYW4+CiAgICAgICAgPC9kaXY+CiAgICAgICAgPGRpdiBpZD0id2VpZ2h0c0Jv"
    "eCIgY2xhc3M9InNwYWNlLXktMi41Ij48L2Rpdj4KICAgICAgPC9kaXY+CgogICAgICA8ZGl2IGNsYXNzPSJjYXJkIHJvdW5kZWQt"
    "WzIycHhdIHAtNCBzcGFjZS15LTIuNSI+CiAgICAgICAgPGgzIGNsYXNzPSJ0ZXh0LVsxMC41cHhdIGZvbnQtYm9sZCB1cHBlcmNh"
    "c2UgdHJhY2tpbmctd2lkZXIiIHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5FdmFsdWF0aW9uIFNuYXBzaG90cyAoPHNw"
    "YW4gaWQ9InNuYXBDb3VudCI+MDwvc3Bhbj4pPC9oMz4KICAgICAgICA8ZGl2IGlkPSJzbmFwc0xpc3QiIGNsYXNzPSJzcGFjZS15"
    "LTEuNSB0ZXh0LVsxMC41cHhdIj48L2Rpdj4KICAgICAgPC9kaXY+CgogICAgICA8ZGl2IGNsYXNzPSJjYXJkIHJvdW5kZWQtWzIy"
    "cHhdIHAtNCBzcGFjZS15LTIuNSI+CiAgICAgICAgPGgzIGNsYXNzPSJ0ZXh0LVsxMC41cHhdIGZvbnQtYm9sZCB1cHBlcmNhc2Ug"
    "dHJhY2tpbmctd2lkZXIiIHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5XYWxrLUZvcndhcmQgQXVkaXQgTG9nPC9oMz4K"
    "ICAgICAgICA8ZGl2IGlkPSJhdWRpdExpc3QiIGNsYXNzPSJzcGFjZS15LTEuNSB0ZXh0LVsxMC41cHhdIj48L2Rpdj4KICAgICAg"
    "PC9kaXY+CiAgICA8L3NlY3Rpb24+CgogICAgPCEtLSA9PT09PT09PT09PT09PT09PSBUQUIgNDogUE9SVEZPTElPID09PT09PT09"
    "PT09PT09PT09IC0tPgogICAgPHNlY3Rpb24gaWQ9InRhYi1wb3J0Zm9saW8iIGNsYXNzPSJoaWRkZW4gc3BhY2UteS0zIj4KICAg"
    "ICAgPGRpdiBjbGFzcz0iY2FyZCByb3VuZGVkLVsyNHB4XSBwLTQgc3BhY2UteS0zIj4KICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4"
    "IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWJldHdlZW4iPgogICAgICAgICAgPGRpdj4KICAgICAgICAgICAgPGgyIGNsYXNzPSJmb250"
    "LWRpc3BsYXkgdGV4dC1iYXNlIGZvbnQtZXh0cmFib2xkIHRyYWNraW5nLXRpZ2h0Ij5Qb3J0Zm9saW8gJmFtcDsgUGFwZXIgVHJh"
    "ZGU8L2gyPgogICAgICAgICAgICA8cCBjbGFzcz0idGV4dC1bMTBweF0iIHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij4x"
    "MDAtdW5pdCBsb3RzIOKAoiBFeGFjdCBCdXJzYSBmZWVzIOKAoiBSZWFsIFlhaG9vIHByaWNlczwvcD4KICAgICAgICAgIDwvZGl2"
    "PgogICAgICAgICAgPHNwYW4gaWQ9InBmRmlsdGVyUGlsbCIgY2xhc3M9InBpbGwgZm9udC1tb25vLW51bSIgc3R5bGU9ImJhY2tn"
    "cm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UtMik7IGNvbG9yOiB2YXIoLS10ZXh0KTsiPkFMTDwvc3Bhbj4KICAgICAgICA8L2Rp"
    "dj4KCiAgICAgICAgPGRpdiBjbGFzcz0iZ3JpZCBncmlkLWNvbHMtMyBnYXAtMS41Ij4KICAgICAgICAgIDxidXR0b24gdHlwZT0i"
    "YnV0dG9uIiBkYXRhLXBzdHlsZT0iY29uc2VydmF0aXZlIiBjbGFzcz0icHN0eWxlLWJ0biBweS0xLjUgcm91bmRlZC14bCB0ZXh0"
    "LVsxMC41cHhdIGZvbnQtYm9sZCI+Q29uc2VydmF0aXZlPC9idXR0b24+CiAgICAgICAgICA8YnV0dG9uIHR5cGU9ImJ1dHRvbiIg"
    "ZGF0YS1wc3R5bGU9ImJhbGFuY2VkIiBjbGFzcz0icHN0eWxlLWJ0biBweS0xLjUgcm91bmRlZC14bCB0ZXh0LVsxMC41cHhdIGZv"
    "bnQtYm9sZCI+QmFsYW5jZWQ8L2J1dHRvbj4KICAgICAgICAgIDxidXR0b24gdHlwZT0iYnV0dG9uIiBkYXRhLXBzdHlsZT0iYWdn"
    "cmVzc2l2ZSIgY2xhc3M9InBzdHlsZS1idG4gcHktMS41IHJvdW5kZWQteGwgdGV4dC1bMTAuNXB4XSBmb250LWJvbGQiPkFnZ3Jl"
    "c3NpdmU8L2J1dHRvbj4KICAgICAgICA8L2Rpdj4KCiAgICAgICAgPGRpdiBjbGFzcz0icm91bmRlZC0yeGwgcC0zIHNwYWNlLXkt"
    "MiIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UtMik7Ij4KICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXgg"
    "aXRlbXMtY2VudGVyIGp1c3RpZnktYmV0d2VlbiI+CiAgICAgICAgICAgIDxsYWJlbCBmb3I9InBmQ2FwSW4iIGNsYXNzPSJ0ZXh0"
    "LVsxMHB4XSBmb250LWJvbGQgdXBwZXJjYXNlIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+Q2FwaXRhbCAoUk0pPC9s"
    "YWJlbD4KICAgICAgICAgICAgPGlucHV0IGlkPSJwZkNhcEluIiB0eXBlPSJudW1iZXIiIG1pbj0iMTAwMCIgbWF4PSI1MDAwMDAi"
    "IHN0ZXA9IjUwMCIgdmFsdWU9IjEwMDAwIiBjbGFzcz0idy0yOCByb3VuZGVkLXhsIHB4LTIuNSBweS0xIHRleHQteHMgZm9udC1t"
    "b25vLW51bSBmb250LWJvbGQgdGV4dC1yaWdodCIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UpOyBjb2xv"
    "cjogdmFyKC0tdGV4dCk7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7IiAvPgogICAgICAgICAgPC9kaXY+CiAgICAg"
    "ICAgICA8aW5wdXQgaWQ9InBmQ2FwU2xpZGUiIHR5cGU9InJhbmdlIiBtaW49IjEwMDAiIG1heD0iMTAwMDAwIiBzdGVwPSI1MDAi"
    "IHZhbHVlPSIxMDAwMCIgY2xhc3M9InctZnVsbCBhY2NlbnQtWyNEOTA0MTZdIiAvPgogICAgICAgIDwvZGl2PgoKICAgICAgICA8"
    "ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBnYXAtMyI+CiAgICAgICAgICA8ZGl2IGlkPSJwZkRvbnV0IiBjbGFzcz0idy0y"
    "MCBoLTIwIHNocmluay0wIj48L2Rpdj4KICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXgtMSB0ZXh0LVsxMC41cHhdIHNwYWNlLXkt"
    "MSI+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXgganVzdGlmeS1iZXR3ZWVuIj48c3BhbiBzdHlsZT0iY29sb3I6IHZhcigt"
    "LXN1YnRleHQpOyI+RWxpZ2libGUgUG9vbDwvc3Bhbj48c3BhbiBpZD0icGZQb29sQ250IiBjbGFzcz0iZm9udC1tb25vLW51bSBm"
    "b250LWJvbGQiPjA8L3NwYW4+PC9kaXY+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXgganVzdGlmeS1iZXR3ZWVuIj48c3Bh"
    "biBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+RXN0LiBCdXkgRmVlczwvc3Bhbj48c3BhbiBpZD0icGZFc3RGZWVzIiBj"
    "bGFzcz0iZm9udC1tb25vLW51bSBmb250LWJvbGQiIHN0eWxlPSJjb2xvcjogdmFyKC0td2F0Y2gtaW5rKTsiPlJNIDAuMDA8L3Nw"
    "YW4+PC9kaXY+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXgganVzdGlmeS1iZXR3ZWVuIj48c3BhbiBzdHlsZT0iY29sb3I6"
    "IHZhcigtLXN1YnRleHQpOyI+Q2FzaCBMZWZ0PC9zcGFuPjxzcGFuIGlkPSJwZkNhc2hMZWZ0IiBjbGFzcz0iZm9udC1tb25vLW51"
    "bSBmb250LWJvbGQiPlJNIDAuMDA8L3NwYW4+PC9kaXY+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXgganVzdGlmeS1iZXR3"
    "ZWVuIj48c3BhbiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+WWllbGQgLyBBdmcgUC9FPC9zcGFuPjxzcGFuIGlkPSJw"
    "ZlN0YXRzIiBjbGFzcz0iZm9udC1tb25vLW51bSBmb250LWJvbGQiPuKAlDwvc3Bhbj48L2Rpdj4KICAgICAgICAgIDwvZGl2Pgog"
    "ICAgICAgIDwvZGl2PgoKICAgICAgICA8ZGl2IGlkPSJwZlBsYW5MaXN0IiBjbGFzcz0ic3BhY2UteS0xLjUiPjwvZGl2PgoKICAg"
    "ICAgICA8ZGl2IGNsYXNzPSJncmlkIGdyaWQtY29scy0yIGdhcC0yIj4KICAgICAgICAgIDxidXR0b24gaWQ9InBmRGVwbG95QnRu"
    "IiB0eXBlPSJidXR0b24iIGNsYXNzPSJweS0yLjUgcm91bmRlZC14bCB0ZXh0LXhzIGZvbnQtYm9sZCB0ZXh0LXdoaXRlIiBzdHls"
    "ZT0iYmFja2dyb3VuZDogbGluZWFyLWdyYWRpZW50KDEzNWRlZywjRDkwNDE2LCM5RjAzMTApOyI+RGVwbG95IFBhcGVyIFBsYW48"
    "L2J1dHRvbj4KICAgICAgICAgIDxidXR0b24gaWQ9InBmTXRtQnRuIiB0eXBlPSJidXR0b24iIGNsYXNzPSJweS0yLjUgcm91bmRl"
    "ZC14bCB0ZXh0LXhzIGZvbnQtYm9sZCIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLW9rLXNvZnQpOyBjb2xvcjogdmFy"
    "KC0tb2staW5rKTsiPk1hcmstdG8tTWFya2V0PC9idXR0b24+CiAgICAgICAgPC9kaXY+CiAgICAgIDwvZGl2PgoKICAgICAgPCEt"
    "LSBBY3RpdmUgQWNjb3VudCAtLT4KICAgICAgPGRpdiBjbGFzcz0iY2FyZCByb3VuZGVkLVsyMnB4XSBwLTQgc3BhY2UteS0yLjUi"
    "PgogICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGp1c3RpZnktYmV0d2VlbiI+CiAgICAgICAgICA8ZGl2Pgog"
    "ICAgICAgICAgICA8cCBjbGFzcz0idGV4dC1bMTBweF0gZm9udC1ib2xkIHVwcGVyY2FzZSB0cmFja2luZy13aWRlciIgc3R5bGU9"
    "ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPlBhcGVyIEVxdWl0eTwvcD4KICAgICAgICAgICAgPHAgaWQ9ImFjY3RFcSIgY2xhc3M9"
    "ImZvbnQtbW9uby1udW0gdGV4dC14bCBmb250LWV4dHJhYm9sZCI+Uk0gMTAsMDAwLjAwPC9wPgogICAgICAgICAgPC9kaXY+CiAg"
    "ICAgICAgICA8ZGl2IGNsYXNzPSJ0ZXh0LXJpZ2h0Ij4KICAgICAgICAgICAgPHAgaWQ9ImFjY3RQbmwiIGNsYXNzPSJmb250LW1v"
    "bm8tbnVtIHRleHQteHMgZm9udC1ib2xkIj5STSAwLjAwICgwLjAwJSk8L3A+CiAgICAgICAgICAgIDxwIGlkPSJhY2N0TWV0YSIg"
    "Y2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC1bOS41cHhdIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+Q2FzaCBSTSAx"
    "MCwwMDAgwrcgRmVlcyBSTSAwLjAwPC9wPgogICAgICAgICAgPC9kaXY+CiAgICAgICAgPC9kaXY+CiAgICAgICAgPGRpdiBpZD0i"
    "ZXFDdXJ2ZUJveCIgY2xhc3M9InctZnVsbCBoLTEwIj48L2Rpdj4KICAgICAgICA8ZGl2IGlkPSJwb3NMaXN0IiBjbGFzcz0ic3Bh"
    "Y2UteS0xLjUiPjwvZGl2PgogICAgICA8L2Rpdj4KCiAgICAgIDwhLS0gUmVhbGl6ZWQgQ2xvc2VkIFRyYWRlcyAtLT4KICAgICAg"
    "PGRpdiBjbGFzcz0iY2FyZCByb3VuZGVkLVsyMnB4XSBwLTQgc3BhY2UteS0yIj4KICAgICAgICA8aDMgY2xhc3M9InRleHQtWzEw"
    "LjVweF0gZm9udC1ib2xkIHVwcGVyY2FzZSB0cmFja2luZy13aWRlciIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPlJl"
    "YWxpemVkIENsb3NlZCBUcmFkZXMgKE5ldCBvZiBGZWVzKTwvaDM+CiAgICAgICAgPGRpdiBpZD0iY2xvc2VkVHJhZGVzTGlzdCIg"
    "Y2xhc3M9InNwYWNlLXktMS41IHRleHQtWzEwLjVweF0iPjwvZGl2PgogICAgICA8L2Rpdj4KCiAgICAgIDwhLS0gV2F0Y2hsaXN0"
    "IC0tPgogICAgICA8ZGl2IGNsYXNzPSJjYXJkIHJvdW5kZWQtWzIycHhdIHAtNCBzcGFjZS15LTIuNSI+CiAgICAgICAgPGgzIGNs"
    "YXNzPSJ0ZXh0LVsxMC41cHhdIGZvbnQtYm9sZCB1cHBlcmNhc2UgdHJhY2tpbmctd2lkZXIiIHN0eWxlPSJjb2xvcjogdmFyKC0t"
    "c3VidGV4dCk7Ij5TYXZlZCBXYXRjaGxpc3QgKDxzcGFuIGlkPSJ3YXRjaENudCI+MDwvc3Bhbj4pPC9oMz4KICAgICAgICA8ZGl2"
    "IGlkPSJ3YXRjaExpc3QiIGNsYXNzPSJzcGFjZS15LTIiPjwvZGl2PgogICAgICA8L2Rpdj4KICAgIDwvc2VjdGlvbj4KCiAgICA8"
    "IS0tID09PT09PT09PT09PT09PT09IFRBQiA1OiBTRVRUSU5HUyA9PT09PT09PT09PT09PT09PSAtLT4KICAgIDxzZWN0aW9uIGlk"
    "PSJ0YWItc2V0dGluZ3MiIGNsYXNzPSJoaWRkZW4gc3BhY2UteS0zIj4KICAgICAgPGRpdiBjbGFzcz0iY2FyZCByb3VuZGVkLVsy"
    "NHB4XSBwLTQgc3BhY2UteS0yLjUiPgogICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGdhcC0zIj4KICAgICAg"
    "ICAgIDxkaXYgY2xhc3M9InctMTEgaC0xMSByb3VuZGVkLTJ4bCBmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWNlbnRlciBzaHJp"
    "bmstMCIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLWJyYW5kLXNvZnQpOyI+CiAgICAgICAgICAgIDxpbWcgc3JjPSIv"
    "bG9nby5wbmciIGFsdD0iTG9nbyIgY2xhc3M9InctOSBoLTkgb2JqZWN0LWNvbnRhaW4iIC8+CiAgICAgICAgICA8L2Rpdj4KICAg"
    "ICAgICAgIDxkaXY+CiAgICAgICAgICAgIDxoMiBjbGFzcz0iZm9udC1kaXNwbGF5IHRleHQtYmFzZSBmb250LWV4dHJhYm9sZCI+"
    "QnVyc2EgUHVsc2UgQmV0YSB2My4wLjM8L2gyPgogICAgICAgICAgICA8cCBjbGFzcz0idGV4dC1bMTAuNXB4XSIgc3R5bGU9ImNv"
    "bG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPkZhc3QgQXN5bmMgU3luYyB2My4wLjMg4oCiIFNpbmdsZS1maWxlIOKAoiBBdG9taWMgU1FM"
    "aXRlPC9wPgogICAgICAgICAgPC9kaXY+CiAgICAgICAgPC9kaXY+CiAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBmbGV4LXdyYXAg"
    "Z2FwLTEuNSB0ZXh0LVsxMHB4XSI+CiAgICAgICAgICA8c3BhbiBpZD0ic3RWb2xQaWxsIiBjbGFzcz0icGlsbCIgc3R5bGU9ImJh"
    "Y2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UtMik7IGNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPlN0b3JhZ2U6IC4uLjwvc3Bh"
    "bj4KICAgICAgICAgIDxzcGFuIGlkPSJzdFNjaGVkUGlsbCIgY2xhc3M9InBpbGwiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2"
    "YXIoLS1zdXJmYWNlLTIpOyBjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5TY2hlZHVsZXI6IC4uLjwvc3Bhbj4KICAgICAgICAgIDxz"
    "cGFuIGlkPSJzdEJvdFBpbGwiIGNsYXNzPSJwaWxsIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsg"
    "Y29sb3I6IHZhcigtLXN1YnRleHQpOyI+Qm90OiAuLi48L3NwYW4+CiAgICAgICAgPC9kaXY+CiAgICAgICAgPHAgaWQ9InZvbFdh"
    "cm4iIGNsYXNzPSJoaWRkZW4gdGV4dC1bMTAuNXB4XSByb3VuZGVkLXhsIHB4LTMgcHktMiBmb250LXNlbWlib2xkIiBzdHlsZT0i"
    "YmFja2dyb3VuZC1jb2xvcjogdmFyKC0td2F0Y2gtc29mdCk7IGNvbG9yOiB2YXIoLS13YXRjaC1pbmspOyI+CiAgICAgICAgICBX"
    "YXJuaW5nOiBSYWlsd2F5IFZvbHVtZSBpcyBOT1QgbW91bnRlZCBhdCAvYXBwL2RhdGEuIFNldHRpbmdzICZhbXA7IGFsZXJ0IGNs"
    "YWltcyB3aWxsIHJlc2V0IG9uIHJlZGVwbG95IChyZWxlYXNlIGFsZXJ0cyBzdXBwcmVzc2VkIHRvIHByZXZlbnQgc3BhbSkuCiAg"
    "ICAgICAgPC9wPgogICAgICA8L2Rpdj4KCiAgICAgIDwhLS0gSW4tQXBwIFRlbGVncmFtIEJvdCBTZXR1cCAoTk8gUElOLCBFbmds"
    "aXNoLW9ubHksIHNpbmdsZSBjb25zb2xpZGF0ZWQgbW9ybmluZyBicmllZikgLS0+CiAgICAgIDxkaXYgY2xhc3M9ImNhcmQgcm91"
    "bmRlZC1bMjJweF0gcC00IHNwYWNlLXktMyI+CiAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1i"
    "ZXR3ZWVuIj4KICAgICAgICAgIDxoMyBjbGFzcz0idGV4dC1bMTAuNXB4XSBmb250LWJvbGQgdXBwZXJjYXNlIHRyYWNraW5nLXdp"
    "ZGVyIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+VGVsZWdyYW0gQWxlcnRzIChFbmdsaXNoIE9ubHkpPC9oMz4KICAg"
    "ICAgICAgIDxsYWJlbCBjbGFzcz0iaW5saW5lLWZsZXggaXRlbXMtY2VudGVyIGdhcC0xLjUgdGV4dC1bMTAuNXB4XSBmb250LWJv"
    "bGQgY3Vyc29yLXBvaW50ZXIiPgogICAgICAgICAgICA8aW5wdXQgaWQ9InRnRW5hYmxlZCIgdHlwZT0iY2hlY2tib3giIGNsYXNz"
    "PSJhY2NlbnQtWyNEOTA0MTZdIiAvPiBFbmFibGVkCiAgICAgICAgICA8L2xhYmVsPgogICAgICAgIDwvZGl2PgoKICAgICAgICA8"
    "ZGl2IGNsYXNzPSJzcGFjZS15LTEuNSB0ZXh0LXhzIj4KICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGp1"
    "c3RpZnktYmV0d2VlbiByb3VuZGVkLXhsIHB4LTMgcHktMiIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2Ut"
    "Mik7Ij4KICAgICAgICAgICAgPGxhYmVsIGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBnYXAtMiBjdXJzb3ItcG9pbnRlciI+CiAg"
    "ICAgICAgICAgICAgPGlucHV0IGlkPSJ0Z1Nsb3RNb3JuaW5nIiB0eXBlPSJjaGVja2JveCIgY2xhc3M9ImFjY2VudC1bI0Q5MDQx"
    "Nl0iIC8+CiAgICAgICAgICAgICAgPGRpdj48cCBjbGFzcz0iZm9udC1ib2xkIGxlYWRpbmctdGlnaHQiPk1vcm5pbmcgQnJpZWYg"
    "KENvbnNvbGlkYXRlZCk8L3A+PHAgY2xhc3M9InRleHQtWzkuNXB4XSIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPlRv"
    "cCBzYWZlIHBpY2tzICsgUmlzayBHYXRlIHN1bW1hcnkgKDEgbXNnKTwvcD48L2Rpdj4KICAgICAgICAgICAgPC9sYWJlbD4KICAg"
    "ICAgICAgICAgPGlucHV0IGlkPSJ0Z1RpbWVNb3JuaW5nIiB0eXBlPSJ0aW1lIiB2YWx1ZT0iMDg6MzAiIGNsYXNzPSJyb3VuZGVk"
    "LWxnIHB4LTIgcHktMSB0ZXh0LVsxMXB4XSBmb250LW1vbm8tbnVtIGZvbnQtYm9sZCIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6"
    "IHZhcigtLXN1cmZhY2UpOyBjb2xvcjogdmFyKC0tdGV4dCk7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7IiAvPgog"
    "ICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWJldHdlZW4gcm91"
    "bmRlZC14bCBweC0zIHB5LTIiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlLTIpOyI+CiAgICAgICAgICAg"
    "IDxsYWJlbCBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIgZ2FwLTIgY3Vyc29yLXBvaW50ZXIiPgogICAgICAgICAgICAgIDxpbnB1"
    "dCBpZD0idGdTbG90TWlkZGF5IiB0eXBlPSJjaGVja2JveCIgY2xhc3M9ImFjY2VudC1bI0Q5MDQxNl0iIC8+CiAgICAgICAgICAg"
    "ICAgPGRpdj48cCBjbGFzcz0iZm9udC1ib2xkIGxlYWRpbmctdGlnaHQiPk1pZGRheSBDaGVjazwvcD48cCBjbGFzcz0idGV4dC1b"
    "OS41cHhdIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+T3B0aW9uYWwgbWlkZGF5IHNuYXBzaG90PC9wPjwvZGl2Pgog"
    "ICAgICAgICAgICA8L2xhYmVsPgogICAgICAgICAgICA8aW5wdXQgaWQ9InRnVGltZU1pZGRheSIgdHlwZT0idGltZSIgdmFsdWU9"
    "IjEyOjQ1IiBjbGFzcz0icm91bmRlZC1sZyBweC0yIHB5LTEgdGV4dC1bMTFweF0gZm9udC1tb25vLW51bSBmb250LWJvbGQiIHN0"
    "eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlKTsgY29sb3I6IHZhcigtLXRleHQpOyBib3JkZXI6IDFweCBzb2xp"
    "ZCB2YXIoLS1ib3JkZXIpOyIgLz4KICAgICAgICAgIDwvZGl2PgogICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50"
    "ZXIganVzdGlmeS1iZXR3ZWVuIHJvdW5kZWQteGwgcHgtMyBweS0yIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3Vy"
    "ZmFjZS0yKTsiPgogICAgICAgICAgICA8bGFiZWwgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGdhcC0yIGN1cnNvci1wb2ludGVy"
    "Ij4KICAgICAgICAgICAgICA8aW5wdXQgaWQ9InRnU2xvdFBvc3QiIHR5cGU9ImNoZWNrYm94IiBjbGFzcz0iYWNjZW50LVsjRDkw"
    "NDE2XSIgLz4KICAgICAgICAgICAgICA8ZGl2PjxwIGNsYXNzPSJmb250LWJvbGQgbGVhZGluZy10aWdodCI+UG9zdC1NYXJrZXQg"
    "JmFtcDsgU25hcHNob3Q8L3A+PHAgY2xhc3M9InRleHQtWzkuNXB4XSIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPkxv"
    "Z3MgZGFpbHkgc25hcHNob3QgKyBzdW1tYXJ5PC9wPjwvZGl2PgogICAgICAgICAgICA8L2xhYmVsPgogICAgICAgICAgICA8aW5w"
    "dXQgaWQ9InRnVGltZVBvc3QiIHR5cGU9InRpbWUiIHZhbHVlPSIxNzozMCIgY2xhc3M9InJvdW5kZWQtbGcgcHgtMiBweS0xIHRl"
    "eHQtWzExcHhdIGZvbnQtbW9uby1udW0gZm9udC1ib2xkIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZSk7"
    "IGNvbG9yOiB2YXIoLS10ZXh0KTsgYm9yZGVyOiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsiIC8+CiAgICAgICAgICA8L2Rpdj4K"
    "ICAgICAgICA8L2Rpdj4KCiAgICAgICAgPGRpdiBjbGFzcz0ic3BhY2UteS0yIj4KICAgICAgICAgIDxpbnB1dCBpZD0idGdUb2tl"
    "bkluIiB0eXBlPSJwYXNzd29yZCIgYXV0b2NvbXBsZXRlPSJvZmYiIHBsYWNlaG9sZGVyPSJCb3QgVG9rZW4gZnJvbSBAQm90RmF0"
    "aGVyIChsZWF2ZSBibGFuayB0byBrZWVwKSIgY2xhc3M9InctZnVsbCByb3VuZGVkLXhsIHB4LTMgcHktMiB0ZXh0LXhzIGZvbnQt"
    "bW9uby1udW0iIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlLTIpOyBjb2xvcjogdmFyKC0tdGV4dCk7IGJv"
    "cmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7IiAvPgogICAgICAgICAgPGlucHV0IGlkPSJ0Z0NoYXRJbiIgdHlwZT0idGV4"
    "dCIgYXV0b2NvbXBsZXRlPSJvZmYiIHBsYWNlaG9sZGVyPSJDaGF0IElEIChlLmcuIDEyMzQ1Njc4OSBvciAtMTAwLi4uKSIgY2xh"
    "c3M9InctZnVsbCByb3VuZGVkLXhsIHB4LTMgcHktMiB0ZXh0LXhzIGZvbnQtbW9uby1udW0iIHN0eWxlPSJiYWNrZ3JvdW5kLWNv"
    "bG9yOiB2YXIoLS1zdXJmYWNlLTIpOyBjb2xvcjogdmFyKC0tdGV4dCk7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7"
    "IiAvPgogICAgICAgIDwvZGl2PgogICAgICAgIDxkaXYgY2xhc3M9ImdyaWQgZ3JpZC1jb2xzLTMgZ2FwLTEuNSI+CiAgICAgICAg"
    "ICA8YnV0dG9uIGlkPSJ0Z1NhdmVCdG4iIHR5cGU9ImJ1dHRvbiIgY2xhc3M9InB5LTIgcm91bmRlZC14bCB0ZXh0LVsxMXB4XSBm"
    "b250LWJvbGQgdGV4dC13aGl0ZSIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6ICMxQzE5MTc7Ij5TYXZlPC9idXR0b24+CiAgICAg"
    "ICAgICA8YnV0dG9uIGlkPSJ0Z1ByZXZpZXdCdG4iIHR5cGU9ImJ1dHRvbiIgY2xhc3M9InB5LTIgcm91bmRlZC14bCB0ZXh0LVsx"
    "MXB4XSBmb250LWJvbGQiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlLTIpOyBib3JkZXI6IDFweCBzb2xp"
    "ZCB2YXIoLS1ib3JkZXIpOyI+UHJldmlldzwvYnV0dG9uPgogICAgICAgICAgPGJ1dHRvbiBpZD0idGdUZXN0QnRuIiB0eXBlPSJi"
    "dXR0b24iIGNsYXNzPSJweS0yIHJvdW5kZWQteGwgdGV4dC1bMTFweF0gZm9udC1ib2xkIHRleHQtd2hpdGUiIHN0eWxlPSJiYWNr"
    "Z3JvdW5kLWNvbG9yOiAjRDkwNDE2OyI+VGVzdDwvYnV0dG9uPgogICAgICAgIDwvZGl2PgogICAgICAgIDxwcmUgaWQ9InRnUHJl"
    "dmlld0JveCIgY2xhc3M9ImhpZGRlbiByb3VuZGVkLXhsIHAtMyB0ZXh0LVsxMHB4XSBmb250LW1vbm8tbnVtIHdoaXRlc3BhY2Ut"
    "cHJlLXdyYXAgb3ZlcmZsb3cteC1hdXRvIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgYm9yZGVy"
    "OiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsiPjwvcHJlPgogICAgICAgIDxkaXYgaWQ9InRnQ2xhaW1zQm94IiBjbGFzcz0ic3Bh"
    "Y2UteS0xIHRleHQtWzkuNXB4XSBmb250LW1vbm8tbnVtIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+PC9kaXY+CiAg"
    "ICAgIDwvZGl2PgoKICAgICAgPCEtLSBEYXRhIEFjdGlvbnMgLS0+CiAgICAgIDxkaXYgY2xhc3M9ImNhcmQgcm91bmRlZC1bMjJw"
    "eF0gcC00IHNwYWNlLXktMiI+CiAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1iZXR3ZWVuIj4K"
    "ICAgICAgICAgIDxoMyBjbGFzcz0idGV4dC1bMTAuNXB4XSBmb250LWJvbGQgdXBwZXJjYXNlIHRyYWNraW5nLXdpZGVyIiBzdHls"
    "ZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+RGF0YSBTeW5jICZhbXA7IFVuaXZlcnNlPC9oMz4KICAgICAgICAgIDxsYWJlbCBj"
    "bGFzcz0iaW5saW5lLWZsZXggaXRlbXMtY2VudGVyIGdhcC0xLjUgdGV4dC1bMTBweF0gZm9udC1ib2xkIGN1cnNvci1wb2ludGVy"
    "Ij4KICAgICAgICAgICAgPGlucHV0IGlkPSJhdXRvU3luY0NoayIgdHlwZT0iY2hlY2tib3giIGNoZWNrZWQgY2xhc3M9ImFjY2Vu"
    "dC1bI0Q5MDQxNl0iIC8+IEF1dG8tU3luYwogICAgICAgICAgPC9sYWJlbD4KICAgICAgICA8L2Rpdj4KICAgICAgICA8ZGl2IGlk"
    "PSJzeW5jRGlhZ0JveCIgY2xhc3M9InJvdW5kZWQteGwgcHgtMi41IHB5LTIgdGV4dC1bMTBweF0gZm9udC1tb25vLW51bSBzcGFj"
    "ZS15LTAuNSIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UtMik7IGNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsi"
    "PkNoZWNraW5nIGF1dG8tc3luYyBxdWV1ZS4uLjwvZGl2PgogICAgICAgIDxkaXYgY2xhc3M9ImdyaWQgZ3JpZC1jb2xzLTIgZ2Fw"
    "LTIiPgogICAgICAgICAgPGJ1dHRvbiBpZD0ic3RTeW5jUHJpY2VzQnRuIiB0eXBlPSJidXR0b24iIGNsYXNzPSJweS0yLjUgcm91"
    "bmRlZC14bCB0ZXh0LVsxMXB4XSBmb250LWJvbGQgdGV4dC13aGl0ZSIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6ICNEOTA0MTY7"
    "Ij5TeW5jIExpdmUgUHJpY2VzPC9idXR0b24+CiAgICAgICAgICA8YnV0dG9uIGlkPSJzdFN5bmNGdW5kc0J0biIgdHlwZT0iYnV0"
    "dG9uIiBjbGFzcz0icHktMi41IHJvdW5kZWQteGwgdGV4dC1bMTFweF0gZm9udC1ib2xkIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xv"
    "cjogdmFyKC0tb2stc29mdCk7IGNvbG9yOiB2YXIoLS1vay1pbmspOyI+U3luYyBGdW5kYW1lbnRhbHM8L2J1dHRvbj4KICAgICAg"
    "ICA8L2Rpdj4KICAgICAgICA8YnV0dG9uIGlkPSJzdFJldHJ5RmFpbGVkQnRuIiB0eXBlPSJidXR0b24iIGNsYXNzPSJ3LWZ1bGwg"
    "cHktMiByb3VuZGVkLXhsIHRleHQtWzEwLjVweF0gZm9udC1ib2xkIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0td2F0"
    "Y2gtc29mdCk7IGNvbG9yOiB2YXIoLS13YXRjaC1pbmspOyI+UmV0cnkgU2tpcHBlZCAvIENvb2xkb3duIENvdW50ZXJzPC9idXR0"
    "b24+CiAgICAgICAgPGxhYmVsIGNsYXNzPSJ3LWZ1bGwgcHktMi41IHB4LTMgcm91bmRlZC14bCB0ZXh0LVsxMXB4XSBmb250LWJv"
    "bGQgZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1iZXR3ZWVuIGN1cnNvci1wb2ludGVyIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xv"
    "cjogdmFyKC0tc3VyZmFjZS0yKTsgYm9yZGVyOiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsiPgogICAgICAgICAgPHNwYW4+VXBs"
    "b2FkIEJ1cnNhIENTViAobWVyZ2UgbWV0YWRhdGEgLyBvcHRpb25hbCBGVik8L3NwYW4+CiAgICAgICAgICA8c3BhbiBzdHlsZT0i"
    "Y29sb3I6IHZhcigtLWJyYW5kKTsiPkNob29zZTwvc3Bhbj4KICAgICAgICAgIDxpbnB1dCBpZD0iY3N2VXBsb2FkSW4iIHR5cGU9"
    "ImZpbGUiIGFjY2VwdD0iLmNzdix0ZXh0L2NzdiIgY2xhc3M9ImhpZGRlbiIgLz4KICAgICAgICA8L2xhYmVsPgogICAgICAgIDxm"
    "b3JtIGlkPSJhZGRTdG9ja0Zvcm0iIGNsYXNzPSJyb3VuZGVkLXhsIHAtMi41IHNwYWNlLXktMS41IiBzdHlsZT0iYmFja2dyb3Vu"
    "ZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsiPgogICAgICAgICAgPHAgY2xhc3M9InRleHQtWzkuNXB4XSBmb250LWJvbGQgdXBw"
    "ZXJjYXNlIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+QWRkIEN1c3RvbSBCdXJzYSBDb3VudGVyPC9wPgogICAgICAg"
    "ICAgPGRpdiBjbGFzcz0iZ3JpZCBncmlkLWNvbHMtMyBnYXAtMS41Ij4KICAgICAgICAgICAgPGlucHV0IGlkPSJhc1RpY2tlciIg"
    "cmVxdWlyZWQgcGxhY2Vob2xkZXI9IkFFT04uS0wiIGNsYXNzPSJyb3VuZGVkLWxnIHB4LTIgcHktMS41IHRleHQtWzExcHhdIGZv"
    "bnQtbW9uby1udW0iIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlKTsgY29sb3I6IHZhcigtLXRleHQpOyBi"
    "b3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyIgLz4KICAgICAgICAgICAgPGlucHV0IGlkPSJhc0NvZGUiIHBsYWNlaG9s"
    "ZGVyPSI2NTk5IiBjbGFzcz0icm91bmRlZC1sZyBweC0yIHB5LTEuNSB0ZXh0LVsxMXB4XSBmb250LW1vbm8tbnVtIiBzdHlsZT0i"
    "YmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZSk7IGNvbG9yOiB2YXIoLS10ZXh0KTsgYm9yZGVyOiAxcHggc29saWQgdmFy"
    "KC0tYm9yZGVyKTsiIC8+CiAgICAgICAgICAgIDxzZWxlY3QgaWQ9ImFzQ2F0IiBjbGFzcz0icm91bmRlZC1sZyBweC0xLjUgcHkt"
    "MS41IHRleHQtWzExcHhdIGZvbnQtc2VtaWJvbGQiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlKTsgY29s"
    "b3I6IHZhcigtLXRleHQpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyI+CiAgICAgICAgICAgICAgPG9wdGlvbj5C"
    "YW5raW5nPC9vcHRpb24+PG9wdGlvbj5VdGlsaXRpZXM8L29wdGlvbj48b3B0aW9uPlRlbGNvPC9vcHRpb24+PG9wdGlvbj5UZWNo"
    "PC9vcHRpb24+PG9wdGlvbj5Db25zdHJ1Y3Rpb248L29wdGlvbj48b3B0aW9uPkhlYWx0aGNhcmU8L29wdGlvbj48b3B0aW9uPlBs"
    "YW50YXRpb248L29wdGlvbj48b3B0aW9uPkVuZXJneTwvb3B0aW9uPjxvcHRpb24+Q29uc3VtZXI8L29wdGlvbj48b3B0aW9uPklu"
    "ZHVzdHJpYWw8L29wdGlvbj48b3B0aW9uPlJFSVQ8L29wdGlvbj48b3B0aW9uPkVURjwvb3B0aW9uPgogICAgICAgICAgICA8L3Nl"
    "bGVjdD4KICAgICAgICAgIDwvZGl2PgogICAgICAgICAgPGRpdiBjbGFzcz0iZ3JpZCBncmlkLWNvbHMtMyBnYXAtMS41Ij4KICAg"
    "ICAgICAgICAgPGlucHV0IGlkPSJhc05hbWUiIHJlcXVpcmVkIHBsYWNlaG9sZGVyPSJDb21wYW55IE5hbWUiIGNsYXNzPSJjb2wt"
    "c3Bhbi0yIHJvdW5kZWQtbGcgcHgtMiBweS0xLjUgdGV4dC1bMTFweF0iIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1z"
    "dXJmYWNlKTsgY29sb3I6IHZhcigtLXRleHQpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyIgLz4KICAgICAgICAg"
    "ICAgPGxhYmVsIGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWNlbnRlciBnYXAtMSB0ZXh0LVsxMHB4XSBmb250LWJv"
    "bGQiPjxpbnB1dCBpZD0iYXNTaGFyaWFoIiB0eXBlPSJjaGVja2JveCIgY2hlY2tlZCBjbGFzcz0iYWNjZW50LWVtZXJhbGQtNjAw"
    "IiAvPiBTaGFyaWFoPC9sYWJlbD4KICAgICAgICAgIDwvZGl2PgogICAgICAgICAgPGJ1dHRvbiB0eXBlPSJzdWJtaXQiIGNsYXNz"
    "PSJ3LWZ1bGwgcHktMS41IHJvdW5kZWQtbGcgdGV4dC1bMTFweF0gZm9udC1ib2xkIHRleHQtd2hpdGUiIHN0eWxlPSJiYWNrZ3Jv"
    "dW5kLWNvbG9yOiAjMUMxOTE3OyI+QWRkIENvdW50ZXI8L2J1dHRvbj4KICAgICAgICA8L2Zvcm0+CiAgICAgICAgPGJ1dHRvbiBp"
    "ZD0icmVzZXREYkJ0biIgdHlwZT0iYnV0dG9uIiBjbGFzcz0idy1mdWxsIHB5LTIgcm91bmRlZC14bCB0ZXh0LVsxMXB4XSBmb250"
    "LWJvbGQiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1ibGstc29mdCk7IGNvbG9yOiB2YXIoLS1ibGstaW5rKTsiPlJl"
    "c2V0IERhdGFiYXNlIHRvIENsZWFuIFNlZWQ8L2J1dHRvbj4KICAgICAgPC9kaXY+CgogICAgICA8IS0tIEVkaXRhYmxlIFJpc2sg"
    "VGhyZXNob2xkcyAtLT4KICAgICAgPGRpdiBjbGFzcz0iY2FyZCByb3VuZGVkLVsyMnB4XSBwLTQgc3BhY2UteS0yLjUiPgogICAg"
    "ICAgIDxoMyBjbGFzcz0idGV4dC1bMTAuNXB4XSBmb250LWJvbGQgdXBwZXJjYXNlIHRyYWNraW5nLXdpZGVyIiBzdHlsZT0iY29s"
    "b3I6IHZhcigtLXN1YnRleHQpOyI+UmlzayBHYXRlIFRocmVzaG9sZHM8L2gzPgogICAgICAgIDxkaXYgY2xhc3M9ImdyaWQgZ3Jp"
    "ZC1jb2xzLTIgZ2FwLTIgdGV4dC1bMTAuNXB4XSI+CiAgICAgICAgICA8bGFiZWwgY2xhc3M9InNwYWNlLXktMC41Ij48c3BhbiBz"
    "dHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+TWluIFByaWNlIChSTSk8L3NwYW4+PGlucHV0IGlkPSJ0aE1pblAiIHR5cGU9"
    "Im51bWJlciIgc3RlcD0iMC4wNSIgY2xhc3M9InctZnVsbCByb3VuZGVkLWxnIHB4LTIgcHktMS41IGZvbnQtbW9uby1udW0iIHN0"
    "eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlLTIpOyBjb2xvcjogdmFyKC0tdGV4dCk7IGJvcmRlcjogMXB4IHNv"
    "bGlkIHZhcigtLWJvcmRlcik7IiAvPjwvbGFiZWw+CiAgICAgICAgICA8bGFiZWwgY2xhc3M9InNwYWNlLXktMC41Ij48c3BhbiBz"
    "dHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+TWluIEFEVFYgKFJNKTwvc3Bhbj48aW5wdXQgaWQ9InRoTWluQWR0diIgdHlw"
    "ZT0ibnVtYmVyIiBzdGVwPSI1MDAwMCIgY2xhc3M9InctZnVsbCByb3VuZGVkLWxnIHB4LTIgcHktMS41IGZvbnQtbW9uby1udW0i"
    "IHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlLTIpOyBjb2xvcjogdmFyKC0tdGV4dCk7IGJvcmRlcjogMXB4"
    "IHNvbGlkIHZhcigtLWJvcmRlcik7IiAvPjwvbGFiZWw+CiAgICAgICAgICA8bGFiZWwgY2xhc3M9InNwYWNlLXktMC41Ij48c3Bh"
    "biBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+TWF4IDUyVyBERCAoJSk8L3NwYW4+PGlucHV0IGlkPSJ0aE1heERkIiB0"
    "eXBlPSJudW1iZXIiIHN0ZXA9IjEiIGNsYXNzPSJ3LWZ1bGwgcm91bmRlZC1sZyBweC0yIHB5LTEuNSBmb250LW1vbm8tbnVtIiBz"
    "dHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgY29sb3I6IHZhcigtLXRleHQpOyBib3JkZXI6IDFweCBz"
    "b2xpZCB2YXIoLS1ib3JkZXIpOyIgLz48L2xhYmVsPgogICAgICAgICAgPGxhYmVsIGNsYXNzPSJzcGFjZS15LTAuNSI+PHNwYW4g"
    "c3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPk1heCAxRCBEcm9wICglKTwvc3Bhbj48aW5wdXQgaWQ9InRoTWF4RHJvcCIg"
    "dHlwZT0ibnVtYmVyIiBzdGVwPSIwLjUiIGNsYXNzPSJ3LWZ1bGwgcm91bmRlZC1sZyBweC0yIHB5LTEuNSBmb250LW1vbm8tbnVt"
    "IiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgY29sb3I6IHZhcigtLXRleHQpOyBib3JkZXI6IDFw"
    "eCBzb2xpZCB2YXIoLS1ib3JkZXIpOyIgLz48L2xhYmVsPgogICAgICAgICAgPGxhYmVsIGNsYXNzPSJzcGFjZS15LTAuNSI+PHNw"
    "YW4gc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPlJTSSBCbG9jayBMb3c8L3NwYW4+PGlucHV0IGlkPSJ0aFJzaUxvIiB0"
    "eXBlPSJudW1iZXIiIHN0ZXA9IjEiIGNsYXNzPSJ3LWZ1bGwgcm91bmRlZC1sZyBweC0yIHB5LTEuNSBmb250LW1vbm8tbnVtIiBz"
    "dHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgY29sb3I6IHZhcigtLXRleHQpOyBib3JkZXI6IDFweCBz"
    "b2xpZCB2YXIoLS1ib3JkZXIpOyIgLz48L2xhYmVsPgogICAgICAgICAgPGxhYmVsIGNsYXNzPSJzcGFjZS15LTAuNSI+PHNwYW4g"
    "c3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPlJTSSBCbG9jayBIaWdoPC9zcGFuPjxpbnB1dCBpZD0idGhSc2lIaSIgdHlw"
    "ZT0ibnVtYmVyIiBzdGVwPSIxIiBjbGFzcz0idy1mdWxsIHJvdW5kZWQtbGcgcHgtMiBweS0xLjUgZm9udC1tb25vLW51bSIgc3R5"
    "bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UtMik7IGNvbG9yOiB2YXIoLS10ZXh0KTsgYm9yZGVyOiAxcHggc29s"
    "aWQgdmFyKC0tYm9yZGVyKTsiIC8+PC9sYWJlbD4KICAgICAgICA8L2Rpdj4KICAgICAgICA8YnV0dG9uIGlkPSJzYXZlVGhCdG4i"
    "IHR5cGU9ImJ1dHRvbiIgY2xhc3M9InctZnVsbCBweS0yIHJvdW5kZWQteGwgdGV4dC1bMTFweF0gZm9udC1ib2xkIHRleHQtd2hp"
    "dGUiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiAjMUMxOTE3OyI+U2F2ZSBUaHJlc2hvbGRzPC9idXR0b24+CiAgICAgIDwvZGl2"
    "PgogICAgPC9zZWN0aW9uPgogIDwvZGl2PgoKICA8IS0tIEJPVFRPTSBGTE9BVElORyBQSUxMIERPQ0sgLS0+CiAgPGRpdiBjbGFz"
    "cz0iZml4ZWQgYm90dG9tLTQgbGVmdC0xLzIgLXRyYW5zbGF0ZS14LTEvMiB6LTQwIHctW2NhbGMoMTAwJS0yMHB4KV0gbWF4LXct"
    "WzQ2NHB4XSBmbGV4IGl0ZW1zLWNlbnRlciBnYXAtMS41Ij4KICAgIDxuYXYgY2xhc3M9ImRvY2sgZmxleC0xIHJvdW5kZWQtZnVs"
    "bCBoLVs1OHB4XSBwLVs1cHhdIGdyaWQgZ3JpZC1jb2xzLTUgaXRlbXMtY2VudGVyIHJlbGF0aXZlIj4KICAgICAgPGRpdiBpZD0i"
    "bmF2U2xpZGVyIiBjbGFzcz0ibmF2LXNsaWRlciI+PC9kaXY+CiAgICAgIDxidXR0b24gdHlwZT0iYnV0dG9uIiBkYXRhLXRhYj0i"
    "c2NyZWVuZXIiIGNsYXNzPSJuYXYtYnRuIGlzLWFjdGl2ZSBoLWZ1bGwgcm91bmRlZC1mdWxsIGZsZXggZmxleC1jb2wgaXRlbXMt"
    "Y2VudGVyIGp1c3RpZnktY2VudGVyIGdhcC0wLjUiPgogICAgICAgIDxzdmcgY2xhc3M9InctWzE3cHhdIGgtWzE3cHhdIiB2aWV3"
    "Qm94PSIwIDAgMjQgMjQiIGZpbGw9Im5vbmUiIHN0cm9rZT0iY3VycmVudENvbG9yIiBzdHJva2Utd2lkdGg9IjIiPjxjaXJjbGUg"
    "Y3g9IjEyIiBjeT0iMTIiIHI9IjkiLz48cGF0aCBkPSJNMTIgMTIgMTYgOCIvPjwvc3ZnPgogICAgICAgIDxzcGFuIGNsYXNzPSJ0"
    "ZXh0LVs4LjVweF0gZm9udC1ib2xkIj5TY3JlZW5lcjwvc3Bhbj4KICAgICAgPC9idXR0b24+CiAgICAgIDxidXR0b24gdHlwZT0i"
    "YnV0dG9uIiBkYXRhLXRhYj0icmlzayIgY2xhc3M9Im5hdi1idG4gaC1mdWxsIHJvdW5kZWQtZnVsbCBmbGV4IGZsZXgtY29sIGl0"
    "ZW1zLWNlbnRlciBqdXN0aWZ5LWNlbnRlciBnYXAtMC41Ij4KICAgICAgICA8c3ZnIGNsYXNzPSJ3LVsxN3B4XSBoLVsxN3B4XSIg"
    "dmlld0JveD0iMCAwIDI0IDI0IiBmaWxsPSJub25lIiBzdHJva2U9ImN1cnJlbnRDb2xvciIgc3Ryb2tlLXdpZHRoPSIyIj48cGF0"
    "aCBkPSJNMTIgOXY0TTEyIDE3aC4wMSIvPjxwYXRoIGQ9Ik0xMC4zIDMuOSAxLjggMThhMiAyIDAgMCAwIDEuNyAzaDE3YTIgMiAw"
    "IDAgMCAxLjctM0wxMy43IDMuOWEyIDIgMCAwIDAtMy40IDBaIi8+PC9zdmc+CiAgICAgICAgPHNwYW4gY2xhc3M9InRleHQtWzgu"
    "NXB4XSBmb250LWJvbGQiPlJpc2s8L3NwYW4+CiAgICAgIDwvYnV0dG9uPgogICAgICA8YnV0dG9uIHR5cGU9ImJ1dHRvbiIgZGF0"
    "YS10YWI9ImludGVsIiBjbGFzcz0ibmF2LWJ0biBoLWZ1bGwgcm91bmRlZC1mdWxsIGZsZXggZmxleC1jb2wgaXRlbXMtY2VudGVy"
    "IGp1c3RpZnktY2VudGVyIGdhcC0wLjUiPgogICAgICAgIDxzdmcgY2xhc3M9InctWzE3cHhdIGgtWzE3cHhdIiB2aWV3Qm94PSIw"
    "IDAgMjQgMjQiIGZpbGw9Im5vbmUiIHN0cm9rZT0iY3VycmVudENvbG9yIiBzdHJva2Utd2lkdGg9IjIiPjxwYXRoIGQ9Ik0xMiAz"
    "bDEuOCA1LjJMMTkgMTBsLTUuMiAxLjhMMTIgMTdsLTEuOC01LjJMNSAxMGw1LjItMS44TDEyIDN6Ii8+PC9zdmc+CiAgICAgICAg"
    "PHNwYW4gY2xhc3M9InRleHQtWzguNXB4XSBmb250LWJvbGQiPkFJIEludGVsPC9zcGFuPgogICAgICA8L2J1dHRvbj4KICAgICAg"
    "PGJ1dHRvbiB0eXBlPSJidXR0b24iIGRhdGEtdGFiPSJwb3J0Zm9saW8iIGNsYXNzPSJuYXYtYnRuIGgtZnVsbCByb3VuZGVkLWZ1"
    "bGwgZmxleCBmbGV4LWNvbCBpdGVtcy1jZW50ZXIganVzdGlmeS1jZW50ZXIgZ2FwLTAuNSI+CiAgICAgICAgPHN2ZyBjbGFzcz0i"
    "dy1bMTdweF0gaC1bMTdweF0iIHZpZXdCb3g9IjAgMCAyNCAyNCIgZmlsbD0ibm9uZSIgc3Ryb2tlPSJjdXJyZW50Q29sb3IiIHN0"
    "cm9rZS13aWR0aD0iMiI+PHJlY3QgeD0iMyIgeT0iNyIgd2lkdGg9IjE4IiBoZWlnaHQ9IjEzIiByeD0iMiIvPjxwYXRoIGQ9Ik04"
    "IDdWNWEyIDIgMCAwIDEgMi0yaDRhMiAyIDAgMCAxIDIgMnYyIi8+PC9zdmc+CiAgICAgICAgPHNwYW4gY2xhc3M9InRleHQtWzgu"
    "NXB4XSBmb250LWJvbGQiPlBvcnRmb2xpbzwvc3Bhbj4KICAgICAgPC9idXR0b24+CiAgICAgIDxidXR0b24gdHlwZT0iYnV0dG9u"
    "IiBkYXRhLXRhYj0ic2V0dGluZ3MiIGNsYXNzPSJuYXYtYnRuIGgtZnVsbCByb3VuZGVkLWZ1bGwgZmxleCBmbGV4LWNvbCBpdGVt"
    "cy1jZW50ZXIganVzdGlmeS1jZW50ZXIgZ2FwLTAuNSI+CiAgICAgICAgPHN2ZyBjbGFzcz0idy1bMTdweF0gaC1bMTdweF0iIHZp"
    "ZXdCb3g9IjAgMCAyNCAyNCIgZmlsbD0ibm9uZSIgc3Ryb2tlPSJjdXJyZW50Q29sb3IiIHN0cm9rZS13aWR0aD0iMiI+PGNpcmNs"
    "ZSBjeD0iMTIiIGN5PSIxMiIgcj0iMyIvPjxwYXRoIGQ9Ik0xOS40IDE1YTEuNjUgMS42NSAwIDAgMCAuMzMgMS44MmwuMDYuMDZh"
    "MiAyIDAgMSAxLTIuODMgMi44M2wtLjA2LS4wNmExLjY1IDEuNjUgMCAwIDAtMS44Mi0uMzMgMS42NSAxLjY1IDAgMCAwLTEgMS41"
    "MVYyMWEyIDIgMCAxIDEtNCAwdi0uMDlhMS42NSAxLjY1IDAgMCAwLTEtMS41MSAxLjY1IDEuNjUgMCAwIDAtMS44Mi4zM2wtLjA2"
    "LjA2YTIgMiAwIDEgMS0yLjgzLTIuODNsLjA2LS4wNmExLjY1IDEuNjUgMCAwIDAgLjMzLTEuODIgMS42NSAxLjY1IDAgMCAwLTEu"
    "NTEtMUgzYTIgMiAwIDEgMSAwLTRoLjA5YTEuNjUgMS42NSAwIDAgMCAxLjUxLTEgMS42NSAxLjY1IDAgMCAwLS4zMy0xLjgybC0u"
    "MDYtLjA2YTIgMiAwIDEgMSAyLjgzLTIuODNsLjA2LjA2YTEuNjUgMS42NSAwIDAgMCAxLjgyLjMzaC4wOWExLjY1IDEuNjUgMCAw"
    "IDAgMS0xLjUxVjNhMiAyIDAgMSAxIDQgMHYuMDlhMS42NSAxLjY1IDAgMCAwIDEgMS41MSAxLjY1IDEuNjUgMCAwIDAgMS44Mi0u"
    "MzNsLjA2LS4wNmEyIDIgMCAxIDEgMi44MyAyLjgzbC0uMDYuMDZhMS42NSAxLjY1IDAgMCAwLS4zMyAxLjgydi4wOWExLjY1IDEu"
    "NjUgMCAwIDAgMS41MSAxSDIxYTIgMiAwIDEgMSAwIDRoLS4wOWExLjY1IDEuNjUgMCAwIDAtMS41MSAxWiIvPjwvc3ZnPgogICAg"
    "ICAgIDxzcGFuIGNsYXNzPSJ0ZXh0LVs4LjVweF0gZm9udC1ib2xkIj5TZXR0aW5nczwvc3Bhbj4KICAgICAgPC9idXR0b24+CiAg"
    "ICA8L25hdj4KICAgIDxidXR0b24gaWQ9InNoYXJpYWhCdG4iIHR5cGU9ImJ1dHRvbiIgY2xhc3M9InNoYXJpYWgtY2hpcCBkb2Nr"
    "IHNocmluay0wIGgtWzU4cHhdIHB4LTIuNSByb3VuZGVkLWZ1bGwgZmxleCBmbGV4LWNvbCBpdGVtcy1jZW50ZXIganVzdGlmeS1j"
    "ZW50ZXIgZ2FwLTAuNSIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPgogICAgICA8c3ZnIGNsYXNzPSJ3LTQgaC00IiB2"
    "aWV3Qm94PSIwIDAgMjQgMjQiIGZpbGw9ImN1cnJlbnRDb2xvciI+PHBhdGggZD0iTTE3LjUgMTQuNEE2LjUgNi41IDAgMCAxIDku"
    "NiA2LjVjMC0xIC4yLTEuOS42LTIuOGEuNi42IDAgMCAwLS43LS44QTkgOSAwIDEgMCAyMS4xIDE0LjVhLjYuNiAwIDAgMC0uOC0u"
    "N2MtLjkuNC0xLjguNi0yLjguNloiLz48L3N2Zz4KICAgICAgPHNwYW4gaWQ9InNoYXJpYWhMYmwiIGNsYXNzPSJ0ZXh0LVs4cHhd"
    "IGZvbnQtZXh0cmFib2xkIHVwcGVyY2FzZSI+QUxMPC9zcGFuPgogICAgPC9idXR0b24+CiAgPC9kaXY+CgogIDwhLS0gU1RPQ0sg"
    "REVUQUlMIEJPVFRPTSBTSEVFVCAtLT4KICA8ZGl2IGlkPSJkZXRhaWxNb2RhbCIgY2xhc3M9ImhpZGRlbiBmaXhlZCBpbnNldC0w"
    "IHotNTAgZmxleCBpdGVtcy1lbmQgc206aXRlbXMtY2VudGVyIGp1c3RpZnktY2VudGVyIj4KICAgIDxkaXYgaWQ9ImRldGFpbEJn"
    "IiBjbGFzcz0ic2hlZXQtYmcgYWJzb2x1dGUgaW5zZXQtMCBvcGFjaXR5LTAiPjwvZGl2PgogICAgPGRpdiBpZD0iZGV0YWlsUGFu"
    "ZWwiIGNsYXNzPSJzaGVldC1wYW5lbCByZWxhdGl2ZSB3LWZ1bGwgc206bWF4LXctWzQ2MHB4XSBtYXgtaC1bOTB2aF0gb3ZlcmZs"
    "b3cteS1hdXRvIHJvdW5kZWQtdC1bMjhweF0gc206cm91bmRlZC1bMjhweF0gcC00IHRyYW5zbGF0ZS15LWZ1bGwgb3BhY2l0eS0w"
    "IHNwYWNlLXktMyI+CiAgICAgIDxkaXYgY2xhc3M9InctMTAgaC0xIHJvdW5kZWQtZnVsbCBteC1hdXRvIiBzdHlsZT0iYmFja2dy"
    "b3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0zKTsiPjwvZGl2PgogICAgICA8ZGl2IGlkPSJkZXRhaWxCb2R5IiBjbGFzcz0ic3Bh"
    "Y2UteS0zIj48L2Rpdj4KICAgIDwvZGl2PgogIDwvZGl2PgoKICA8IS0tIFRPQVNUIC0tPgogIDxkaXYgaWQ9InRvYXN0IiBjbGFz"
    "cz0iZml4ZWQgbGVmdC0xLzIgLXRyYW5zbGF0ZS14LTEvMiB6LVs3MF0gcG9pbnRlci1ldmVudHMtbm9uZSBvcGFjaXR5LTAgdHJh"
    "bnNpdGlvbi1vcGFjaXR5IGR1cmF0aW9uLTIwMCBtYXgtdy1bOTJ2d10iIHN0eWxlPSJib3R0b206IDg0cHg7Ij4KICAgIDxkaXYg"
    "aWQ9InRvYXN0TXNnIiBjbGFzcz0icHgtNCBweS0yIHJvdW5kZWQtMnhsIHRleHQteHMgZm9udC1zZW1pYm9sZCB0ZXh0LXdoaXRl"
    "IHNoYWRvdy14bCB0ZXh0LWNlbnRlciIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6ICMxQzE5MTc7Ij48L2Rpdj4KICA8L2Rpdj4K"
    "CiAgPHNjcmlwdD4KICAgIGNvbnN0IGVzYyA9IHYgPT4gU3RyaW5nKHYgPz8gJycpLnJlcGxhY2UoL1smPD4iJ10vZywgYyA9PiAo"
    "eycmJzonJmFtcDsnLCc8JzonJmx0OycsJz4nOicmZ3Q7JywnIic6JyZxdW90OycsIiciOicmIzM5Oyd9W2NdKSk7CiAgICBjb25z"
    "dCBmbXRSbSA9ICh2LCBkPTIpID0+ICh2ID09PSBudWxsIHx8IHYgPT09IHVuZGVmaW5lZCB8fCBpc05hTih2KSkgPyAnTi9BJyA6"
    "IGBSTSR7TnVtYmVyKHYpLnRvRml4ZWQoZCl9YDsKICAgIGNvbnN0IGZtdFBjdCA9ICh2LCBkPTEsIHNpZ249ZmFsc2UpID0+ICh2"
    "ID09PSBudWxsIHx8IHYgPT09IHVuZGVmaW5lZCB8fCBpc05hTih2KSkgPyAnTi9BJyA6IGAke3NpZ24gJiYgTnVtYmVyKHYpPjA/"
    "JysnOicnfSR7TnVtYmVyKHYpLnRvRml4ZWQoZCl9JWA7CiAgICBjb25zdCBmbXRBZHR2ID0gdiA9PiAodiA9PT0gbnVsbCB8fCB2"
    "ID09PSB1bmRlZmluZWQgfHwgaXNOYU4odikgfHwgdiA8PSAwKSA/ICdOL0EnIDogKHYgPj0gMWU2ID8gYFJNJHsodi8xZTYpLnRv"
    "Rml4ZWQoMil9TWAgOiBgUk0ke01hdGgucm91bmQodi8xZTMpfWtgKTsKCiAgICBjb25zdCBUQUJTID0gWydzY3JlZW5lcicsJ3Jp"
    "c2snLCdpbnRlbCcsJ3BvcnRmb2xpbycsJ3NldHRpbmdzJ107CiAgICBsZXQgYWN0aXZlVGFiID0gJ3NjcmVlbmVyJywgc2hhcmlh"
    "aE9ubHkgPSBmYWxzZSwgYWN0aXZlQ2F0ID0gJ0FsbCcsIGdhdGVGaWx0ZXIgPSAnQUxMJywgdmlld01vZGUgPSAnbGlzdCcsIHNl"
    "YXJjaFEgPSAnJzsKICAgIGxldCBzdG9ja3MgPSBbXSwgbW9kZWwgPSB7fSwgYmVuY2htYXJrID0ge30sIHRocmVzaG9sZHMgPSB7"
    "fSwgc3luY1RpbWVyID0gbnVsbCwgY3VycmVudERldGFpbFRpY2tlciA9IG51bGw7CiAgICBsZXQgcGZTdHlsZSA9ICdiYWxhbmNl"
    "ZCcsIHBmQ2FwID0gMTAwMDA7CgogICAgbGV0IHRvYXN0VG1yID0gbnVsbDsKICAgIGNvbnN0IHRvYXN0ID0gKG1zZywgZXJyPWZh"
    "bHNlKSA9PiB7CiAgICAgIGNvbnN0IGVsID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RvYXN0JyksIGJveCA9IGRvY3VtZW50"
    "LmdldEVsZW1lbnRCeUlkKCd0b2FzdE1zZycpOwogICAgICBib3gudGV4dENvbnRlbnQgPSBtc2c7IGJveC5zdHlsZS5iYWNrZ3Jv"
    "dW5kQ29sb3IgPSBlcnIgPyAnI0JFMTIzQycgOiAnIzFDMTkxNyc7CiAgICAgIGVsLmNsYXNzTGlzdC5yZW1vdmUoJ29wYWNpdHkt"
    "MCcpOyBjbGVhclRpbWVvdXQodG9hc3RUbXIpOwogICAgICB0b2FzdFRtciA9IHNldFRpbWVvdXQoKCkgPT4gZWwuY2xhc3NMaXN0"
    "LmFkZCgnb3BhY2l0eS0wJyksIGVyciA/IDQyMDAgOiAyNTAwKTsKICAgIH07CgogICAgYXN5bmMgZnVuY3Rpb24gYXBpKHVybCwg"
    "b3B0cz17fSkgewogICAgICBjb25zdCByID0gYXdhaXQgZmV0Y2godXJsLCB7IGNhY2hlOiAnbm8tc3RvcmUnLCAuLi5vcHRzIH0p"
    "OwogICAgICBjb25zdCB0eHQgPSBhd2FpdCByLnRleHQoKTsKICAgICAgbGV0IGogPSB7fTsKICAgICAgdHJ5IHsgaiA9IEpTT04u"
    "cGFyc2UodHh0KTsgfSBjYXRjaCB7IGogPSB7IGRldGFpbDogdHh0LnNsaWNlKDAsIDE4MCkgfTsgfQogICAgICBpZiAoIXIub2sp"
    "IHRocm93IG5ldyBFcnJvcihqLmRldGFpbCB8fCBgSFRUUCAke3Iuc3RhdHVzfWApOwogICAgICByZXR1cm4gajsKICAgIH0KCiAg"
    "ICBmdW5jdGlvbiBhcHBseVRoZW1lKG1vZGUpIHsKICAgICAgY29uc3QgZCA9IG1vZGUgPT09ICdkYXJrJzsKICAgICAgZG9jdW1l"
    "bnQuZG9jdW1lbnRFbGVtZW50LmNsYXNzTGlzdC50b2dnbGUoJ2RhcmsnLCBkKTsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5"
    "SWQoJ2ljb25TdW4nKS5jbGFzc0xpc3QudG9nZ2xlKCdoaWRkZW4nLCAhZCk7CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlk"
    "KCdpY29uTW9vbicpLmNsYXNzTGlzdC50b2dnbGUoJ2hpZGRlbicsIGQpOwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgn"
    "bWV0YVRoZW1lQ29sb3InKS5zZXRBdHRyaWJ1dGUoJ2NvbnRlbnQnLCBkID8gJyMwRTBDMEQnIDogJyNGN0Y2RjQnKTsKICAgICAg"
    "dHJ5IHsgbG9jYWxTdG9yYWdlLnNldEl0ZW0oJ2JwM190aGVtZScsIG1vZGUpOyB9IGNhdGNoIHt9CiAgICB9CgogICAgZnVuY3Rp"
    "b24gdXBkYXRlU2Vzc2lvbigpIHsKICAgICAgY29uc3QgbXl0ID0gbmV3IERhdGUobmV3IERhdGUoKS50b0xvY2FsZVN0cmluZygn"
    "ZW4tVVMnLCB7IHRpbWVab25lOiAnQXNpYS9LdWFsYV9MdW1wdXInIH0pKTsKICAgICAgY29uc3Qgd2QgPSBteXQuZ2V0RGF5KCks"
    "IG0gPSBteXQuZ2V0SG91cnMoKSo2MCArIG15dC5nZXRNaW51dGVzKCk7CiAgICAgIGNvbnN0IHdrID0gd2QgPj0gMSAmJiB3ZCA8"
    "PSA1OwogICAgICBsZXQgbGJsID0gJ01hcmtldCBDbG9zZWQnLCBjb2wgPSAnIzk0QTNCOCc7CiAgICAgIGlmICh3ayAmJiBtID49"
    "IDUxMCAmJiBtIDwgNTQwKSB7IGxibCA9ICdQcmUtTWFya2V0IOKAoiA5OjAwIEFNJzsgY29sID0gJ3ZhcigtLXdhdGNoKSc7IH0K"
    "ICAgICAgZWxzZSBpZiAod2sgJiYgKChtID49IDU0MCAmJiBtIDwgNzUwKSB8fCAobSA+PSA4NzAgJiYgbSA8IDEwMjApKSkgeyBs"
    "YmwgPSAnTWFya2V0IE9wZW4nOyBjb2wgPSAndmFyKC0tb2spJzsgfQogICAgICBlbHNlIGlmICh3ayAmJiBtID49IDc1MCAmJiBt"
    "IDwgODcwKSB7IGxibCA9ICdNaWRkYXkgQnJlYWsnOyBjb2wgPSAndmFyKC0tYnJhbmQpJzsgfQogICAgICBlbHNlIGlmICh3ayAm"
    "JiBtID49IDEwMjAgJiYgbSA8IDEwODApIHsgbGJsID0gJ1Bvc3QtTWFya2V0JzsgY29sID0gJ3ZhcigtLXdhdGNoKSc7IH0KICAg"
    "ICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3Nlc3Npb25MYmwnKS50ZXh0Q29udGVudCA9IGxibDsKICAgICAgZG9jdW1lbnQu"
    "Z2V0RWxlbWVudEJ5SWQoJ3Nlc3Npb25Eb3QnKS5zdHlsZS5iYWNrZ3JvdW5kQ29sb3IgPSBjb2w7CiAgICB9CgogICAgZnVuY3Rp"
    "b24gc3BhcmtTVkcocHRzLCBsZXZlbCkgewogICAgICBpZiAoIUFycmF5LmlzQXJyYXkocHRzKSB8fCBwdHMubGVuZ3RoIDwgMikg"
    "cmV0dXJuIGA8c3BhbiBjbGFzcz0idGV4dC1bOXB4XSBmb250LW1vbm8tbnVtIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7"
    "Ij5ubyBjaGFydDwvc3Bhbj5gOwogICAgICBjb25zdCBtaW4gPSBNYXRoLm1pbiguLi5wdHMpLCBtYXggPSBNYXRoLm1heCguLi5w"
    "dHMpLCBybmcgPSBtYXggLSBtaW4gfHwgMTsKICAgICAgY29uc3QgcG9seSA9IHB0cy5tYXAoKHYsaSk9PmAkeygoaS8ocHRzLmxl"
    "bmd0aC0xKSkqNjApLnRvRml4ZWQoMSl9LCR7KDIwLTItKCh2LW1pbikvcm5nKSoxNikudG9GaXhlZCgxKX1gKS5qb2luKCcgJyk7"
    "CiAgICAgIGNvbnN0IGNvbCA9IGxldmVsID09PSAnT0snID8gJyMwNTk2NjknIDogKGxldmVsID09PSAnV0FUQ0gnID8gJyNEOTc3"
    "MDYnIDogJyNFMTFENDgnKTsKICAgICAgcmV0dXJuIGA8c3ZnIHZpZXdCb3g9IjAgMCA2MCAyMiIgY2xhc3M9InctWzYwcHhdIGgt"
    "WzIycHhdIHNocmluay0wIj48cG9seWxpbmUgZmlsbD0ibm9uZSIgc3Ryb2tlPSIke2NvbH0iIHN0cm9rZS13aWR0aD0iMiIgc3Ry"
    "b2tlLWxpbmVjYXA9InJvdW5kIiBzdHJva2UtbGluZWpvaW49InJvdW5kIiBwb2ludHM9IiR7cG9seX0iLz48L3N2Zz5gOwogICAg"
    "fQoKICAgIGZ1bmN0aW9uIGdhdGVCYWRnZShsZXZlbCkgewogICAgICBpZiAobGV2ZWwgPT09ICdPSycpIHJldHVybiBgPHNwYW4g"
    "Y2xhc3M9InBpbGwiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOnZhcigtLW9rLXNvZnQpO2NvbG9yOnZhcigtLW9rLWluayk7Ij5P"
    "Szwvc3Bhbj5gOwogICAgICBpZiAobGV2ZWwgPT09ICdXQVRDSCcpIHJldHVybiBgPHNwYW4gY2xhc3M9InBpbGwiIHN0eWxlPSJi"
    "YWNrZ3JvdW5kLWNvbG9yOnZhcigtLXdhdGNoLXNvZnQpO2NvbG9yOnZhcigtLXdhdGNoLWluayk7Ij5XQVRDSDwvc3Bhbj5gOwog"
    "ICAgICByZXR1cm4gYDxzcGFuIGNsYXNzPSJwaWxsIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjp2YXIoLS1ibGstc29mdCk7Y29s"
    "b3I6dmFyKC0tYmxrLWluayk7Ij5CTE9DS0VEPC9zcGFuPmA7CiAgICB9CgogICAgY29uc3QgZ2V0UG9vbCA9ICgpID0+IHNoYXJp"
    "YWhPbmx5ID8gc3RvY2tzLmZpbHRlcihzID0+IHMuc2hhcmlhaCkgOiBzdG9ja3M7CgogICAgbGV0IGxhc3RRdWV1ZSA9IHt9LCBs"
    "YXN0U3luY09iaiA9IHt9LCBsYXN0RnVuZE9iaiA9IHt9LCBwb2xsVGlja3MgPSAwOwoKICAgIGZ1bmN0aW9uIGZtdEV0YShzZWNz"
    "KSB7CiAgICAgIGlmICghc2VjcyB8fCAhaXNGaW5pdGUoc2VjcykgfHwgc2VjcyA8PSAwKSByZXR1cm4gJyc7CiAgICAgIGlmIChz"
    "ZWNzIDwgNjApIHJldHVybiBgfiR7TWF0aC5tYXgoNSwgTWF0aC5yb3VuZChzZWNzKSl9c2A7CiAgICAgIGNvbnN0IG0gPSBNYXRo"
    "LmZsb29yKHNlY3MgLyA2MCksIHMgPSBNYXRoLnJvdW5kKHNlY3MgJSA2MCk7CiAgICAgIHJldHVybiBgfiR7bX1tJHtzID8gJyAn"
    "ICsgcyArICdzJyA6ICcnfWA7CiAgICB9CgogICAgZnVuY3Rpb24gdXBkYXRlU3luY0JhcihzdCwgZnN0LCBxKSB7CiAgICAgIGxh"
    "c3RTeW5jT2JqID0gc3QgfHwge307IGxhc3RGdW5kT2JqID0gZnN0IHx8IHt9OyBsYXN0UXVldWUgPSBxIHx8IGxhc3RRdWV1ZSB8"
    "fCB7fTsKICAgICAgY29uc3QgYmFyID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3N5bmNCYXInKTsKICAgICAgY29uc3QgdG90"
    "ID0gTnVtYmVyKGxhc3RRdWV1ZS50b3RhbCA/PyBzdD8udG90YWwgPz8gc3RvY2tzLmxlbmd0aCA/PyAwKTsKICAgICAgY29uc3Qg"
    "cHJpY2VkID0gTnVtYmVyKGxhc3RRdWV1ZS5wcmljZWRfY291bnQgPz8gMCk7CiAgICAgIGNvbnN0IHBlbmRQID0gTnVtYmVyKGxh"
    "c3RRdWV1ZS51bnByaWNlZF9wZW5kaW5nID8/IDApOwogICAgICBjb25zdCBjb29sUCA9IE51bWJlcihsYXN0UXVldWUudW5wcmlj"
    "ZWRfY29vbGRvd24gPz8gMCk7CiAgICAgIGNvbnN0IGZ1bmRDID0gTnVtYmVyKGxhc3RRdWV1ZS5mdW5kX2NhY2hlZF9jb3VudCA/"
    "PyAwKTsKICAgICAgY29uc3QgZnVuZFBlbmQgPSBOdW1iZXIobGFzdFF1ZXVlLmZ1bmRfY2FuZGlkYXRlc19wZW5kaW5nID8/IDAp"
    "OwogICAgICBjb25zdCBmdW5kQ29vbCA9IE51bWJlcihsYXN0UXVldWUuZnVuZF9jb29sZG93biA/PyAwKTsKICAgICAgY29uc3Qg"
    "YXV0b09uID0gbGFzdFF1ZXVlLmF1dG9fZW5hYmxlZCAhPT0gZmFsc2U7CiAgICAgIGNvbnN0IGlzQnVzeSA9IEJvb2xlYW4oc3Q/"
    "LnJ1bm5pbmcgfHwgZnN0Py5ydW5uaW5nKTsKICAgICAgY29uc3QgcmF0ZSA9IE51bWJlcihzdD8ucmF0ZV90cHMgPz8gMCk7CiAg"
    "ICAgIGNvbnN0IHJldHJ5QnRuID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3N5bmNCYXJSZXRyeUJ0bicpOwogICAgICBjb25z"
    "dCBlcnJNc2cgPSBzdD8ubGFzdF9lcnJvciB8fCBmc3Q/Lmxhc3RfZXJyb3IgfHwgJyc7CiAgICAgIGNvbnN0IGJhY2tvZmZTID0g"
    "TnVtYmVyKHN0Py5iYWNrb2ZmX3NlY3MgPz8gMCk7CiAgICAgIGNvbnN0IG5lZWRzQXV0byA9IGF1dG9PbiAmJiAocGVuZFAgPiAw"
    "IHx8IGZ1bmRQZW5kID4gMCk7CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzeW5jSWNvbicpLmNsYXNzTGlzdC50b2dn"
    "bGUoJ3NwaW4nLCBpc0J1c3kpOwoKICAgICAgaWYgKHJldHJ5QnRuKSB7CiAgICAgICAgcmV0cnlCdG4uY2xhc3NMaXN0LnRvZ2ds"
    "ZSgnaGlkZGVuJywgY29vbFAgPD0gMCAmJiBmdW5kQ29vbCA8PSAwKTsKICAgICAgICByZXRyeUJ0bi50ZXh0Q29udGVudCA9IGNv"
    "b2xQID4gMCA/IGBSZXRyeSAoJHtjb29sUH0pYCA6IGBSZXRyeSBGdW5kICgke2Z1bmRDb29sfSlgOwogICAgICB9CgogICAgICBp"
    "ZiAoaXNCdXN5IHx8IG5lZWRzQXV0byB8fCBlcnJNc2cgfHwgY29vbFAgPiAwKSB7CiAgICAgICAgYmFyLmNsYXNzTGlzdC5yZW1v"
    "dmUoJ2hpZGRlbicpOwogICAgICAgIGNvbnN0IHBjdCA9IHRvdCA+IDAgPyBNYXRoLm1pbigxMDAsIE1hdGgucm91bmQoKHByaWNl"
    "ZCAvIHRvdCkgKiAxMDApKSA6IDA7CiAgICAgICAgaWYgKGJhY2tvZmZTID4gMCAmJiBwZW5kUCA+IDApIHsKICAgICAgICAgIGRv"
    "Y3VtZW50LmdldEVsZW1lbnRCeUlkKCdzeW5jQmFyVGV4dCcpLnRleHRDb250ZW50ID0gYFlhaG9vIHJhdGUtbGltaXQg4oCUIHJl"
    "dHJ5aW5nIGluICR7YmFja29mZlN9c2A7CiAgICAgICAgfSBlbHNlIGlmIChzdD8ucnVubmluZyAmJiBwZW5kUCA+IDApIHsKICAg"
    "ICAgICAgIGNvbnN0IGV0YSA9IHJhdGUgPiAwLjIgPyBmbXRFdGEocGVuZFAgLyByYXRlKSA6ICcnOwogICAgICAgICAgZG9jdW1l"
    "bnQuZ2V0RWxlbWVudEJ5SWQoJ3N5bmNCYXJUZXh0JykudGV4dENvbnRlbnQgPSBgRmFzdC1zeW5jaW5nIFlhaG9vIHByaWNlcyR7"
    "ZXRhID8gJyAoJyArIGV0YSArICcpJyA6ICcnfS4uLmA7CiAgICAgICAgfSBlbHNlIGlmIChwZW5kUCA+IDAgJiYgYXV0b09uKSB7"
    "CiAgICAgICAgICBjb25zdCBldGEgPSByYXRlID4gMC4yID8gZm10RXRhKHBlbmRQIC8gcmF0ZSkgOiAnJzsKICAgICAgICAgIGRv"
    "Y3VtZW50LmdldEVsZW1lbnRCeUlkKCdzeW5jQmFyVGV4dCcpLnRleHRDb250ZW50ID0gYEF1dG8tc3luY2luZyAke3BlbmRQfSBx"
    "dWV1ZWQgcHJpY2VzJHtldGEgPyAnICgnICsgZXRhICsgJyknIDogJyd9Li4uYDsKICAgICAgICB9IGVsc2UgaWYgKGZzdD8ucnVu"
    "bmluZyB8fCAoZnVuZFBlbmQgPiAwICYmIGF1dG9PbikpIHsKICAgICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzeW5j"
    "QmFyVGV4dCcpLnRleHRDb250ZW50ID0gYEF1dG8tc3luY2luZyBmdW5kYW1lbnRhbHMgKCR7ZnVuZFBlbmR9IHF1ZXVlZCkuLi5g"
    "OwogICAgICAgIH0gZWxzZSBpZiAoZXJyTXNnKSB7CiAgICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnc3luY0JhclRl"
    "eHQnKS50ZXh0Q29udGVudCA9ICdTeW5jIHdhcm5pbmcnOwogICAgICAgIH0gZWxzZSB7CiAgICAgICAgICBkb2N1bWVudC5nZXRF"
    "bGVtZW50QnlJZCgnc3luY0JhclRleHQnKS50ZXh0Q29udGVudCA9IGBTeW5jIGRvbmUgwrcgJHtjb29sUH0gbm8tWWFob28vNDA0"
    "YDsKICAgICAgICB9CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3N5bmNCYXJNZXRhJykudGV4dENvbnRlbnQgPSBg"
    "JHtwcmljZWQudG9Mb2NhbGVTdHJpbmcoKX0vJHt0b3QudG9Mb2NhbGVTdHJpbmcoKX1gOwogICAgICAgIGRvY3VtZW50LmdldEVs"
    "ZW1lbnRCeUlkKCdzeW5jQmFyRmlsbCcpLnN0eWxlLndpZHRoID0gYCR7TWF0aC5tYXgoNCwgcGN0KX0lYDsKCiAgICAgICAgY29u"
    "c3Qgc3ViUGFydHMgPSBbYEZ1bmQ6ICR7ZnVuZEN9YF07CiAgICAgICAgaWYgKHBlbmRQID4gMCkgc3ViUGFydHMucHVzaChgUXVl"
    "dWU6ICR7cGVuZFB9YCk7CiAgICAgICAgaWYgKGNvb2xQID4gMCkgc3ViUGFydHMucHVzaChgNDA0L1NraXA6ICR7Y29vbFB9YCk7"
    "CiAgICAgICAgaWYgKHJhdGUgPiAwKSBzdWJQYXJ0cy5wdXNoKGAke3JhdGUudG9GaXhlZCgxKX0vc2ApOwogICAgICAgIGlmIChz"
    "dD8ubW9kZSkgc3ViUGFydHMucHVzaChzdC5tb2RlKTsKICAgICAgICBpZiAoc3Q/Lmxhc3RfYXQpIHN1YlBhcnRzLnB1c2goYExh"
    "c3Q6ICR7c3QubGFzdF9hdC5yZXBsYWNlKCcgTVlUJywnJyl9YCk7CiAgICAgICAgaWYgKGVyck1zZykgc3ViUGFydHMucHVzaChl"
    "cnJNc2cpOwogICAgICAgIGNvbnN0IHN1YkVsID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3N5bmNCYXJTdWInKTsKICAgICAg"
    "ICBzdWJFbC50ZXh0Q29udGVudCA9IHN1YlBhcnRzLmpvaW4oJyDCtyAnKTsKICAgICAgICBzdWJFbC5zdHlsZS5jb2xvciA9IChl"
    "cnJNc2cgfHwgYmFja29mZlMgPiAwKSA/ICd2YXIoLS1ibGstaW5rKScgOiAndmFyKC0tc3VidGV4dCknOwogICAgICB9IGVsc2Ug"
    "ewogICAgICAgIGJhci5jbGFzc0xpc3QuYWRkKCdoaWRkZW4nKTsKICAgICAgfQoKICAgICAgY29uc3QgZGlhZyA9IGRvY3VtZW50"
    "LmdldEVsZW1lbnRCeUlkKCdzeW5jRGlhZ0JveCcpOwogICAgICBpZiAoZGlhZykgewogICAgICAgIGNvbnN0IGxpbmVzID0gWwog"
    "ICAgICAgICAgYFByaWNlczogJHtwcmljZWQudG9Mb2NhbGVTdHJpbmcoKX0vJHt0b3QudG9Mb2NhbGVTdHJpbmcoKX0gKHF1ZXVl"
    "ZDogJHtwZW5kUH0sIDQwNC9za2lwOiAke2Nvb2xQfSlgLAogICAgICAgICAgYEZ1bmRhbWVudGFsczogJHtmdW5kQ30gY2FjaGVk"
    "IChsaXF1aWQgcXVldWVkOiAke2Z1bmRQZW5kfSwgc2tpcDogJHtmdW5kQ29vbH0pYCwKICAgICAgICAgIGBTcGVlZDogJHtyYXRl"
    "ID4gMCA/IHJhdGUudG9GaXhlZCgxKSArICcgdC9zJyA6ICdpZGxlJ30gwrcgRW5naW5lOiAke3N0Py5tb2RlIHx8ICd2OC1odHRw"
    "J30gwrcgQXV0bzogJHthdXRvT24gPyAnT04nIDogJ1BBVVNFRCd9YCwKICAgICAgICAgIGBMYXN0IHByaWNlOiAke3N0Py5sYXN0"
    "X2F0IHx8ICduZXZlcid9IMK3IExhc3QgZnVuZDogJHtmc3Q/Lmxhc3RfYXQgfHwgJ25ldmVyJ31gLAogICAgICAgIF07CiAgICAg"
    "ICAgaWYgKGJhY2tvZmZTID4gMCkgbGluZXMucHVzaChgQmFja29mZiBhY3RpdmU6ICR7YmFja29mZlN9cyAodHJhbnNpZW50IDQy"
    "OSDigJQgcm93cyBOT1Qgc2tpcHBlZClgKTsKICAgICAgICBpZiAoZXJyTXNnKSBsaW5lcy5wdXNoKGBTdGF0dXM6ICR7ZXJyTXNn"
    "fWApOwogICAgICAgIGRpYWcuaW5uZXJIVE1MID0gbGluZXMubWFwKGwgPT4gYDxkaXY+JHtlc2MobCl9PC9kaXY+YCkuam9pbign"
    "Jyk7CiAgICAgIH0KICAgICAgY29uc3QgY2hrID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2F1dG9TeW5jQ2hrJyk7CiAgICAg"
    "IGlmIChjaGspIGNoay5jaGVja2VkID0gYXV0b09uOwogICAgICBpZiAodG90ID4gMCkgewogICAgICAgIGRvY3VtZW50LmdldEVs"
    "ZW1lbnRCeUlkKCdoZWFkZXJTdWInKS50ZXh0Q29udGVudCA9IGAke3RvdC50b0xvY2FsZVN0cmluZygpfSBjb3VudGVycyDigKIg"
    "JHtwcmljZWQudG9Mb2NhbGVTdHJpbmcoKX0gcHJpY2VkYDsKICAgICAgfQogICAgfQoKICAgIGZ1bmN0aW9uIHBvbGxTeW5jKCkg"
    "ewogICAgICBpZiAoc3luY1RpbWVyKSByZXR1cm47CiAgICAgIHBvbGxUaWNrcyA9IDA7CiAgICAgIHN5bmNUaW1lciA9IHNldElu"
    "dGVydmFsKGFzeW5jICgpID0+IHsKICAgICAgICB0cnkgewogICAgICAgICAgcG9sbFRpY2tzKys7CiAgICAgICAgICBjb25zdCBw"
    "cmV2UHJpY2VkID0gTnVtYmVyKGxhc3RRdWV1ZS5wcmljZWRfY291bnQgPz8gLTEpOwogICAgICAgICAgY29uc3QgcHJldkZ1bmQg"
    "PSBOdW1iZXIobGFzdFF1ZXVlLmZ1bmRfY2FjaGVkX2NvdW50ID8/IC0xKTsKICAgICAgICAgIGNvbnN0IGQgPSBhd2FpdCBhcGko"
    "Jy9hcGkvc3luYy9zdGF0dXMnKTsKICAgICAgICAgIHVwZGF0ZVN5bmNCYXIoZC5zeW5jLCBkLmZ1bmRfc3luYywgZC5xdWV1ZSk7"
    "CiAgICAgICAgICBpZiAoZC5iZW5jaG1hcmsgJiYgZC5iZW5jaG1hcmsucHJpY2UgIT0gbnVsbCkgewogICAgICAgICAgICBiZW5j"
    "aG1hcmsgPSBkLmJlbmNobWFyazsKICAgICAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2tsY2lQaWxsJykudGV4dENv"
    "bnRlbnQgPSBgS0xDSSAke051bWJlcihiZW5jaG1hcmsucHJpY2UpLnRvRml4ZWQoMSl9ICgke2ZtdFBjdChiZW5jaG1hcmsucmV0"
    "MzBkLCAxLCB0cnVlKX0gMzBkKWA7CiAgICAgICAgICB9CiAgICAgICAgICBjb25zdCBuZXdQcmljZWQgPSBOdW1iZXIoZC5xdWV1"
    "ZT8ucHJpY2VkX2NvdW50ID8/IDApOwogICAgICAgICAgY29uc3QgbmV3RnVuZCA9IE51bWJlcihkLnF1ZXVlPy5mdW5kX2NhY2hl"
    "ZF9jb3VudCA/PyAwKTsKICAgICAgICAgIGNvbnN0IHBEZWx0YSA9IHByZXZQcmljZWQgPj0gMCA/IChuZXdQcmljZWQgLSBwcmV2"
    "UHJpY2VkKSA6IDA7CiAgICAgICAgICBjb25zdCBmRGVsdGEgPSBwcmV2RnVuZCA+PSAwID8gKG5ld0Z1bmQgLSBwcmV2RnVuZCkg"
    "OiAwOwogICAgICAgICAgY29uc3QgYWN0aXZlID0gQm9vbGVhbigKICAgICAgICAgICAgZC5zeW5jPy5ydW5uaW5nIHx8IGQuZnVu"
    "ZF9zeW5jPy5ydW5uaW5nIHx8CiAgICAgICAgICAgIChkLnF1ZXVlPy5hdXRvX2VuYWJsZWQgJiYgKGQucXVldWU/LnVucHJpY2Vk"
    "X3BlbmRpbmcgPiAwIHx8IGQucXVldWU/LmZ1bmRfY2FuZGlkYXRlc19wZW5kaW5nID4gMCkpCiAgICAgICAgICApOwogICAgICAg"
    "ICAgaWYgKChwRGVsdGEgPiAwIHx8IGZEZWx0YSA+IDApICYmIChwRGVsdGEgPj0gMTAgfHwgZkRlbHRhID4gMCB8fCBwb2xsVGlj"
    "a3MgJSAyID09PSAwIHx8ICFhY3RpdmUpKSB7CiAgICAgICAgICAgIGF3YWl0IGxvYWRTY3JlZW5lcih0cnVlKTsKICAgICAgICAg"
    "ICAgaWYgKGFjdGl2ZVRhYiA9PT0gJ3Jpc2snKSByZW5kZXJSaXNrKCk7CiAgICAgICAgICAgIGlmIChhY3RpdmVUYWIgPT09ICdw"
    "b3J0Zm9saW8nKSBhd2FpdCBsb2FkUG9ydGZvbGlvKCk7CiAgICAgICAgICB9CiAgICAgICAgICBpZiAoIWFjdGl2ZSkgewogICAg"
    "ICAgICAgICBjbGVhckludGVydmFsKHN5bmNUaW1lcik7IHN5bmNUaW1lciA9IG51bGw7CiAgICAgICAgICAgIGF3YWl0IGxvYWRT"
    "Y3JlZW5lcih0cnVlKTsKICAgICAgICAgIH0KICAgICAgICB9IGNhdGNoIHsgY2xlYXJJbnRlcnZhbChzeW5jVGltZXIpOyBzeW5j"
    "VGltZXIgPSBudWxsOyB9CiAgICAgIH0sIDE4MDApOwogICAgfQoKICAgIGFzeW5jIGZ1bmN0aW9uIHJldHJ5RmFpbGVkU3luYygp"
    "IHsKICAgICAgdHJ5IHsKICAgICAgICBjb25zdCByID0gYXdhaXQgYXBpKCcvYXBpL3N5bmMvcmV0cnktZmFpbGVkJywgeyBtZXRo"
    "b2Q6ICdQT1NUJyB9KTsKICAgICAgICB0b2FzdChgUmUtcXVldWVkICR7ci5yZXNldF9wcmljZXMgfHwgMH0gcHJpY2VzICYgJHty"
    "LnJlc2V0X2Z1bmRzIHx8IDB9IGZ1bmRhbWVudGFscyFgKTsKICAgICAgICB1cGRhdGVTeW5jQmFyKGxhc3RTeW5jT2JqLCBsYXN0"
    "RnVuZE9iaiwgci5xdWV1ZSk7CiAgICAgICAgcG9sbFN5bmMoKTsKICAgICAgfSBjYXRjaCAoZSkgeyB0b2FzdChlLm1lc3NhZ2Us"
    "IHRydWUpOyB9CiAgICB9CgogICAgYXN5bmMgZnVuY3Rpb24gbG9hZFNjcmVlbmVyKGZyb21Qb2xsPWZhbHNlKSB7CiAgICAgIHRy"
    "eSB7CiAgICAgICAgY29uc3QgZCA9IGF3YWl0IGFwaSgnL2FwaS9zY3JlZW5lcicpOwogICAgICAgIHN0b2NrcyA9IGQuc3RvY2tz"
    "IHx8IFtdOwogICAgICAgIG1vZGVsID0gZC5tb2RlbCB8fCB7fTsKICAgICAgICBiZW5jaG1hcmsgPSBkLmJlbmNobWFyayB8fCB7"
    "fTsKICAgICAgICB0aHJlc2hvbGRzID0gZC50aHJlc2hvbGRzIHx8IHt9OwogICAgICAgIHVwZGF0ZVN5bmNCYXIoZC5zeW5jLCBk"
    "LmZ1bmRfc3luYywgZC5xdWV1ZSk7CiAgICAgICAgY29uc3Qga2VlcFBvbGxpbmcgPSBCb29sZWFuKAogICAgICAgICAgZC5zeW5j"
    "Py5ydW5uaW5nIHx8IGQuZnVuZF9zeW5jPy5ydW5uaW5nIHx8CiAgICAgICAgICAoZC5xdWV1ZT8uYXV0b19lbmFibGVkICYmIChk"
    "LnF1ZXVlPy51bnByaWNlZF9wZW5kaW5nID4gMCB8fCBkLnF1ZXVlPy5mdW5kX2NhbmRpZGF0ZXNfcGVuZGluZyA+IDApKQogICAg"
    "ICAgICk7CiAgICAgICAgaWYgKGtlZXBQb2xsaW5nICYmICFmcm9tUG9sbCkgcG9sbFN5bmMoKTsKICAgICAgICBkb2N1bWVudC5n"
    "ZXRFbGVtZW50QnlJZCgna2xjaVBpbGwnKS50ZXh0Q29udGVudCA9IChiZW5jaG1hcmsucHJpY2UgIT0gbnVsbCkKICAgICAgICAg"
    "ID8gYEtMQ0kgJHtOdW1iZXIoYmVuY2htYXJrLnByaWNlKS50b0ZpeGVkKDEpfSAoJHtmbXRQY3QoYmVuY2htYXJrLnJldDMwZCwg"
    "MSwgdHJ1ZSl9IDMwZClgCiAgICAgICAgICA6ICdLTENJOiBOb3Qgc3luY2VkJzsKICAgICAgICByZW5kZXJTY3JlZW5lcigpOwog"
    "ICAgICAgIGlmIChhY3RpdmVUYWIgPT09ICdyaXNrJyAmJiAhZnJvbVBvbGwpIHJlbmRlclJpc2soKTsKICAgICAgICBpZiAoYWN0"
    "aXZlVGFiID09PSAnaW50ZWwnICYmICFmcm9tUG9sbCkgbG9hZExlYXJuaW5nKCk7CiAgICAgIH0gY2F0Y2ggKGUpIHsgdG9hc3Qo"
    "ZS5tZXNzYWdlLCB0cnVlKTsgfQogICAgfQoKICAgIGZ1bmN0aW9uIHJlbmRlclNjcmVlbmVyKCkgewogICAgICB1cGRhdGVTZXNz"
    "aW9uKCk7CiAgICAgIGNvbnN0IHBvb2wgPSBnZXRQb29sKCk7CiAgICAgIGNvbnN0IHVwID0gcG9vbC5maWx0ZXIocyA9PiBzLnBy"
    "aWNlID09PSBudWxsIHx8IHMucHJpY2UgPD0gMCkubGVuZ3RoOwogICAgICBjb25zdCBvayA9IHBvb2wuZmlsdGVyKHMgPT4gcy5w"
    "cmljZSA+IDAgJiYgcy5yaXNrLmxldmVsID09PSAnT0snKS5sZW5ndGg7CiAgICAgIGNvbnN0IHdhID0gcG9vbC5maWx0ZXIocyA9"
    "PiBzLnByaWNlID4gMCAmJiBzLnJpc2subGV2ZWwgPT09ICdXQVRDSCcpLmxlbmd0aDsKICAgICAgY29uc3QgYmsgPSBwb29sLmZp"
    "bHRlcihzID0+IHMucHJpY2UgPiAwICYmIHMucmlzay5ibG9ja2VkKS5sZW5ndGg7CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRC"
    "eUlkKCdjbnRPaycpLnRleHRDb250ZW50ID0gb2s7CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdjbnRXYXRjaCcpLnRl"
    "eHRDb250ZW50ID0gd2E7CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdjbnRCbGsnKS50ZXh0Q29udGVudCA9IGJrOwog"
    "ICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnY250VW5wJykudGV4dENvbnRlbnQgPSB1cDsKICAgICAgZG9jdW1lbnQucXVl"
    "cnlTZWxlY3RvckFsbCgnLmdzZWcnKS5mb3JFYWNoKGIgPT4gYi5zdHlsZS5ib3JkZXJDb2xvciA9IGIuZGF0YXNldC5nZmlsdGVy"
    "ID09PSBnYXRlRmlsdGVyID8gJ3ZhcigtLWJyYW5kKScgOiAndHJhbnNwYXJlbnQnKTsKCiAgICAgIC8vIFNUUklDVCBUb3AgUmFk"
    "YXI6IE9OTFkgUmlzay1HYXRlIHBhc3NlZCBjb3VudGVycyB3aXRoIHJlYWwgY29udmljdGlvbgogICAgICBjb25zdCB0b3AgPSBb"
    "Li4ucG9vbF0uZmlsdGVyKHMgPT4gcy5lbGlnaWJsZSAmJiBzLmNvbnYgIT09IG51bGwgJiYgcy5wcmljZSA+IDApCiAgICAgICAg"
    "LnNvcnQoKGEsYikgPT4gKGIuc3RhdHVzPT09J0JVWSBaT05FJz8xOjApLShhLnN0YXR1cz09PSdCVVkgWk9ORSc/MTowKSB8fCAo"
    "Yi5jb252fHwwKS0oYS5jb252fHwwKSlbMF07CiAgICAgIGNvbnN0IHRyRWwgPSBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndG9w"
    "UmFkYXJXcmFwJyk7CiAgICAgIGlmICh0b3ApIHsKICAgICAgICB0ckVsLmlubmVySFRNTCA9IGA8YnV0dG9uIHR5cGU9ImJ1dHRv"
    "biIgZGF0YS1vcGVuPSIke2VzYyh0b3AudGlja2VyKX0iIGNsYXNzPSJ3LWZ1bGwgZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1i"
    "ZXR3ZWVuIGdhcC0yIHRleHQtbGVmdCI+CiAgICAgICAgICA8ZGl2IGNsYXNzPSJtaW4tdy0wIj4KICAgICAgICAgICAgPGRpdiBj"
    "bGFzcz0iZmxleCBpdGVtcy1jZW50ZXIgZ2FwLTEuNSI+CiAgICAgICAgICAgICAgPHNwYW4gY2xhc3M9InRleHQtWzkuNXB4XSBm"
    "b250LWJvbGQgdXBwZXJjYXNlIHRyYWNraW5nLXdpZGVyIiBzdHlsZT0iY29sb3I6dmFyKC0tb2staW5rKTsiPlRvcCBFbGlnaWJs"
    "ZSBSYWRhcjwvc3Bhbj4KICAgICAgICAgICAgICAke3RvcC5zaGFyaWFoID8gYDxzcGFuIGNsYXNzPSJwaWxsIiBzdHlsZT0iYmFj"
    "a2dyb3VuZDp2YXIoLS1vay1zb2Z0KTtjb2xvcjp2YXIoLS1vay1pbmspOyI+Uzwvc3Bhbj5gIDogJyd9CiAgICAgICAgICAgIDwv"
    "ZGl2PgogICAgICAgICAgICA8cCBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LXhzIGZvbnQtZXh0cmFib2xkIHRydW5jYXRlIG10"
    "LTAuNSI+JHtlc2ModG9wLnRpY2tlcil9ICgke2VzYyh0b3AuY29kZSl9KSDigKIgJHtmbXRSbSh0b3AucHJpY2UpfTwvcD4KICAg"
    "ICAgICAgICAgPHAgY2xhc3M9InRleHQtWzEwcHhdIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5BRFRWICR7Zm10QWR0"
    "dih0b3AuYWR0dlJtKX0g4oCiIDUyVyBERCAke3RvcC5kcmF3ZG93bjUyd1BjdCE9bnVsbD8nLScrdG9wLmRyYXdkb3duNTJ3UGN0"
    "LnRvRml4ZWQoMSkrJyUnOidOL0EnfTwvcD4KICAgICAgICAgIDwvZGl2PgogICAgICAgICAgPGRpdiBjbGFzcz0idGV4dC1yaWdo"
    "dCBzaHJpbmstMCI+CiAgICAgICAgICAgIDxzcGFuIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQtc20gZm9udC1leHRyYWJvbGQi"
    "IHN0eWxlPSJjb2xvcjp2YXIoLS1vay1pbmspOyI+JHt0b3AuY29udn0lPC9zcGFuPgogICAgICAgICAgICA8cCBjbGFzcz0idGV4"
    "dC1bOS41cHhdIGZvbnQtYm9sZCIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+JHtlc2ModG9wLnN0YXR1cyl9PC9wPgog"
    "ICAgICAgICAgPC9kaXY+CiAgICAgICAgPC9idXR0b24+YDsKICAgICAgICB0ckVsLnF1ZXJ5U2VsZWN0b3IoJ2J1dHRvbicpLm9u"
    "Y2xpY2sgPSAoKSA9PiBvcGVuRGV0YWlsKHRvcC50aWNrZXIpOwogICAgICB9IGVsc2UgewogICAgICAgIHRyRWwuaW5uZXJIVE1M"
    "ID0gYDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGp1c3RpZnktYmV0d2VlbiBnYXAtMiI+CiAgICAgICAgICA8ZGl2Pgog"
    "ICAgICAgICAgICA8cCBjbGFzcz0idGV4dC1bMTAuNXB4XSBmb250LWJvbGQiPk5vIGNvdW50ZXJzIHBhc3MgdGhlIFJpc2sgR2F0"
    "ZSB5ZXQ8L3A+CiAgICAgICAgICAgIDxwIGNsYXNzPSJ0ZXh0LVs5LjVweF0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsi"
    "PkF1dG8tc3luYyBwdWxscyBZYWhvbyBwcmljZXMgJmFtcDsgbGlxdWlkIGZ1bmRhbWVudGFscyBpbiBiYWNrZ3JvdW5kIOKAlCB0"
    "YXAgU3luYyB0byBraWNrIGltbWVkaWF0ZWx5LjwvcD4KICAgICAgICAgIDwvZGl2PgogICAgICAgICAgPGJ1dHRvbiBpZD0icmFk"
    "YXJTeW5jQ3RhIiB0eXBlPSJidXR0b24iIGNsYXNzPSJweC0zIHB5LTEuNSByb3VuZGVkLXhsIHRleHQtWzEwcHhdIGZvbnQtYm9s"
    "ZCB0ZXh0LXdoaXRlIHNocmluay0wIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjojRDkwNDE2OyI+U3luYzwvYnV0dG9uPgogICAg"
    "ICAgIDwvZGl2PmA7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3JhZGFyU3luY0N0YScpLm9uY2xpY2sgPSB0cmln"
    "Z2VyRnVsbFN5bmM7CiAgICAgIH0KCiAgICAgIC8vIENhdGVnb3JpZXMKICAgICAgY29uc3QgY2F0cyA9IFsnQWxsJywgLi4uQXJy"
    "YXkuZnJvbShuZXcgU2V0KHN0b2Nrcy5tYXAocyA9PiBzLmNhdGVnb3J5KSkpXTsKICAgICAgY29uc3QgY0JveCA9IGRvY3VtZW50"
    "LmdldEVsZW1lbnRCeUlkKCdjYXRDaGlwcycpOwogICAgICBjQm94LmlubmVySFRNTCA9IGNhdHMubWFwKGMgPT4gYDxidXR0b24g"
    "dHlwZT0iYnV0dG9uIiBkYXRhLWNhdD0iJHtlc2MoYyl9IiBjbGFzcz0ic2hyaW5rLTAgcHgtMyBweS0xIHJvdW5kZWQtZnVsbCB0"
    "ZXh0LVsxMC41cHhdIGZvbnQtc2VtaWJvbGQiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiR7Yz09PWFjdGl2ZUNhdD8nI0Q5MDQx"
    "Nic6J3ZhcigtLXN1cmZhY2UpJ307Y29sb3I6JHtjPT09YWN0aXZlQ2F0PycjRkZGJzondmFyKC0tc3VidGV4dCknfTtib3JkZXI6"
    "MXB4IHNvbGlkIHZhcigtLWJvcmRlcik7Ij4ke2VzYyhjKX08L2J1dHRvbj5gKS5qb2luKCcnKTsKICAgICAgY0JveC5xdWVyeVNl"
    "bGVjdG9yQWxsKCdidXR0b24nKS5mb3JFYWNoKGIgPT4gYi5vbmNsaWNrID0gKCkgPT4geyBhY3RpdmVDYXQgPSBiLmRhdGFzZXQu"
    "Y2F0OyByZW5kZXJTY3JlZW5lcigpOyB9KTsKCiAgICAgIC8vIFZpZXcgYnRucwogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9y"
    "QWxsKCcudmlldy1idG4nKS5mb3JFYWNoKGIgPT4gewogICAgICAgIGIuc3R5bGUuYmFja2dyb3VuZENvbG9yID0gYi5kYXRhc2V0"
    "LnZpZXcgPT09IHZpZXdNb2RlID8gJ3ZhcigtLXN1cmZhY2UtMiknIDogJ3RyYW5zcGFyZW50JzsKICAgICAgICBiLnN0eWxlLmNv"
    "bG9yID0gYi5kYXRhc2V0LnZpZXcgPT09IHZpZXdNb2RlID8gJ3ZhcigtLXRleHQpJyA6ICd2YXIoLS1zdWJ0ZXh0KSc7CiAgICAg"
    "IH0pOwoKICAgICAgY29uc3QgcSA9IHNlYXJjaFEudHJpbSgpLnRvTG93ZXJDYXNlKCk7CiAgICAgIGNvbnN0IGZpbHRlcmVkID0g"
    "cG9vbC5maWx0ZXIocyA9PiB7CiAgICAgICAgaWYgKGFjdGl2ZUNhdCAhPT0gJ0FsbCcgJiYgcy5jYXRlZ29yeSAhPT0gYWN0aXZl"
    "Q2F0KSByZXR1cm4gZmFsc2U7CiAgICAgICAgaWYgKGdhdGVGaWx0ZXIgPT09ICdFTElHSUJMRScgJiYgIShzLnByaWNlID4gMCAm"
    "JiBzLnJpc2subGV2ZWwgPT09ICdPSycpKSByZXR1cm4gZmFsc2U7CiAgICAgICAgaWYgKGdhdGVGaWx0ZXIgPT09ICdXQVRDSCcg"
    "JiYgIShzLnByaWNlID4gMCAmJiBzLnJpc2subGV2ZWwgPT09ICdXQVRDSCcpKSByZXR1cm4gZmFsc2U7CiAgICAgICAgaWYgKGdh"
    "dGVGaWx0ZXIgPT09ICdCTE9DS0VEJyAmJiAhKHMucHJpY2UgPiAwICYmIHMucmlzay5ibG9ja2VkKSkgcmV0dXJuIGZhbHNlOwog"
    "ICAgICAgIGlmIChnYXRlRmlsdGVyID09PSAnVU5QUklDRUQnICYmIHMucHJpY2UgIT09IG51bGwgJiYgcy5wcmljZSA+IDApIHJl"
    "dHVybiBmYWxzZTsKICAgICAgICBpZiAocSAmJiAhKGAke3MudGlja2VyfSAke3MuY29kZX0gJHtzLm5hbWV9ICR7cy5jYXRlZ29y"
    "eX1gKS50b0xvd2VyQ2FzZSgpLmluY2x1ZGVzKHEpKSByZXR1cm4gZmFsc2U7CiAgICAgICAgcmV0dXJuIHRydWU7CiAgICAgIH0p"
    "OwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnbGlzdENvdW50JykudGV4dENvbnRlbnQgPSBmaWx0ZXJlZC5sZW5ndGg7"
    "CiAgICAgIGNvbnN0IGZQYXJ0cyA9IFtdOwogICAgICBpZiAoc2hhcmlhaE9ubHkpIGZQYXJ0cy5wdXNoKCdTaGFyaWFoJyk7CiAg"
    "ICAgIGlmIChnYXRlRmlsdGVyICE9PSAnQUxMJykgZlBhcnRzLnB1c2goZ2F0ZUZpbHRlciA9PT0gJ1VOUFJJQ0VEJyA/ICdObyBQ"
    "cmljZScgOiBnYXRlRmlsdGVyKTsKICAgICAgaWYgKGFjdGl2ZUNhdCAhPT0gJ0FsbCcpIGZQYXJ0cy5wdXNoKGFjdGl2ZUNhdCk7"
    "CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdhY3RpdmVGaWx0ZXJOb3RlJykudGV4dENvbnRlbnQgPSBmUGFydHMubGVu"
    "Z3RoID8gYMK3ICR7ZlBhcnRzLmpvaW4oJyDCtyAnKX1gIDogJyc7CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdjbGVh"
    "ckdhdGVCdG4nKS5jbGFzc0xpc3QudG9nZ2xlKCdoaWRkZW4nLCBnYXRlRmlsdGVyID09PSAnQUxMJyAmJiBhY3RpdmVDYXQgPT09"
    "ICdBbGwnKTsKCiAgICAgIGNvbnN0IGNvbnQgPSBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnc3RvY2tDb250YWluZXInKSwgZW1w"
    "ID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3NjcmVlbmVyRW1wdHknKTsKICAgICAgaWYgKCFmaWx0ZXJlZC5sZW5ndGgpIHsg"
    "Y29udC5pbm5lckhUTUwgPSAnJzsgZW1wLmNsYXNzTGlzdC5yZW1vdmUoJ2hpZGRlbicpOyByZXR1cm47IH0KICAgICAgZW1wLmNs"
    "YXNzTGlzdC5hZGQoJ2hpZGRlbicpOwogICAgICBjb25zdCBpc0dyaWQgPSB2aWV3TW9kZSA9PT0gJ2dyaWQnOwogICAgICBjb250"
    "LmNsYXNzTmFtZSA9IGlzR3JpZCA/ICdncmlkIGdyaWQtY29scy0yIGdhcC0yJyA6ICdzcGFjZS15LTInOwogICAgICBjb250Lmlu"
    "bmVySFRNTCA9IGZpbHRlcmVkLm1hcChzID0+IHsKICAgICAgICBjb25zdCBjaGdDb2wgPSAocy5jaGFuZ2VQY3QgPz8gMCkgPj0g"
    "MCA/ICd2YXIoLS1vay1pbmspJyA6ICd2YXIoLS1ibGstaW5rKSc7CiAgICAgICAgY29uc3Qgc2hQaWxsID0gcy5zaGFyaWFoID8g"
    "YDxzcGFuIGNsYXNzPSJwaWxsIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1vay1zb2Z0KTtjb2xvcjp2YXIoLS1vay1pbmspOyI+"
    "Uzwvc3Bhbj5gIDogJyc7CiAgICAgICAgY29uc3QgZGRUeHQgPSBzLmRyYXdkb3duNTJ3UGN0ICE9IG51bGwgPyBgREQgLSR7cy5k"
    "cmF3ZG93bjUyd1BjdC50b0ZpeGVkKDApfSVgIDogJzUyVyDigJQnOwogICAgICAgIGlmIChpc0dyaWQpIHsKICAgICAgICAgIHJl"
    "dHVybiBgPGFydGljbGUgZGF0YS1vcGVuPSIke2VzYyhzLnRpY2tlcil9IiBjbGFzcz0iY2FyZCBjYXJkLXRhcCBmYWRlLXVwIHJv"
    "dW5kZWQtMnhsIHAtMyBjdXJzb3ItcG9pbnRlciBzcGFjZS15LTEuNSI+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRl"
    "bXMtY2VudGVyIGp1c3RpZnktYmV0d2VlbiI+CiAgICAgICAgICAgICAgPGRpdiBjbGFzcz0idy04IGgtOCByb3VuZGVkLXhsIGZs"
    "ZXggaXRlbXMtY2VudGVyIGp1c3RpZnktY2VudGVyIGZvbnQtYm9sZCB0ZXh0LVsxMHB4XSIgc3R5bGU9ImJhY2tncm91bmQ6JHtl"
    "c2Mocy5iZyl9O2NvbG9yOiR7ZXNjKHMuZmcpfTsiPiR7ZXNjKHMubG9nbyl9PC9kaXY+CiAgICAgICAgICAgICAgJHtnYXRlQmFk"
    "Z2Uocy5yaXNrLmxldmVsKX0KICAgICAgICAgICAgPC9kaXY+CiAgICAgICAgICAgIDxwIGNsYXNzPSJmb250LW1vbm8tbnVtIHRl"
    "eHQteHMgZm9udC1leHRyYWJvbGQgdHJ1bmNhdGUiPiR7ZXNjKHMudGlja2VyLnJlcGxhY2UoJy5LTCcsJycpKX0gJHtzaFBpbGx9"
    "PC9wPgogICAgICAgICAgICA8cCBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LXNtIGZvbnQtYm9sZCI+JHtmbXRSbShzLnByaWNl"
    "KX0gPHNwYW4gY2xhc3M9InRleHQtWzkuNXB4XSIgc3R5bGU9ImNvbG9yOiR7Y2hnQ29sfTsiPiR7Zm10UGN0KHMuY2hhbmdlUGN0"
    "LDEsdHJ1ZSl9PC9zcGFuPjwvcD4KICAgICAgICAgICAgPHAgY2xhc3M9InRleHQtWzkuNXB4XSBmb250LW1vbm8tbnVtIHRydW5j"
    "YXRlIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij4ke2RkVHh0fSDigKIgJHtzLmNvbnYhPT1udWxsPydDb252ICcrcy5j"
    "b252KyclJzonTi9BJ308L3A+CiAgICAgICAgICA8L2FydGljbGU+YDsKICAgICAgICB9CiAgICAgICAgcmV0dXJuIGA8YXJ0aWNs"
    "ZSBkYXRhLW9wZW49IiR7ZXNjKHMudGlja2VyKX0iIGNsYXNzPSJjYXJkIGNhcmQtdGFwIGZhZGUtdXAgcm91bmRlZC0yeGwgcC0z"
    "IGN1cnNvci1wb2ludGVyIHNwYWNlLXktMiI+CiAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5"
    "LWJldHdlZW4gZ2FwLTIiPgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBnYXAtMi41IG1pbi13LTAi"
    "PgogICAgICAgICAgICAgIDxkaXYgY2xhc3M9InctMTAgaC0xMCByb3VuZGVkLXhsIGZsZXggaXRlbXMtY2VudGVyIGp1c3RpZnkt"
    "Y2VudGVyIGZvbnQtYm9sZCB0ZXh0LXhzIHNocmluay0wIiBzdHlsZT0iYmFja2dyb3VuZDoke2VzYyhzLmJnKX07Y29sb3I6JHtl"
    "c2Mocy5mZyl9OyI+JHtlc2Mocy5sb2dvKX08L2Rpdj4KICAgICAgICAgICAgICA8ZGl2IGNsYXNzPSJtaW4tdy0wIj4KICAgICAg"
    "ICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGdhcC0xIGZsZXgtd3JhcCI+CiAgICAgICAgICAgICAgICAg"
    "IDxzcGFuIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQteHMgZm9udC1leHRyYWJvbGQiPiR7ZXNjKHMudGlja2VyKX08L3NwYW4+"
    "CiAgICAgICAgICAgICAgICAgICR7cy5jb2RlICYmIHMudGlja2VyLnJlcGxhY2UoJy5LTCcsJycpICE9PSBzLmNvZGUgPyBgPHNw"
    "YW4gY2xhc3M9InRleHQtWzkuNXB4XSBmb250LW1vbm8tbnVtIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij4ke2VzYyhz"
    "LmNvZGUpfTwvc3Bhbj5gIDogJyd9CiAgICAgICAgICAgICAgICAgICR7c2hQaWxsfQogICAgICAgICAgICAgICAgICAke2dhdGVC"
    "YWRnZShzLnJpc2subGV2ZWwpfQogICAgICAgICAgICAgICAgPC9kaXY+CiAgICAgICAgICAgICAgICA8cCBjbGFzcz0idGV4dC1b"
    "MTFweF0gdHJ1bmNhdGUiIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPiR7ZXNjKHMubmFtZSl9IOKAoiAke2VzYyhzLmNh"
    "dGVnb3J5KX08L3A+CiAgICAgICAgICAgICAgPC9kaXY+CiAgICAgICAgICAgIDwvZGl2PgogICAgICAgICAgICA8ZGl2IGNsYXNz"
    "PSJ0ZXh0LXJpZ2h0IHNocmluay0wIj4KICAgICAgICAgICAgICA8cCBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LXNtIGZvbnQt"
    "ZXh0cmFib2xkIj4ke2ZtdFJtKHMucHJpY2UpfTwvcD4KICAgICAgICAgICAgICA8cCBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0"
    "LVsxMHB4XSBmb250LWJvbGQiIHN0eWxlPSJjb2xvcjoke2NoZ0NvbH07Ij4ke2ZtdFBjdChzLmNoYW5nZVBjdCwxLHRydWUpfTwv"
    "cD4KICAgICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8L2Rpdj4KICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2Vu"
    "dGVyIGp1c3RpZnktYmV0d2VlbiBnYXAtMiBwdC0xLjUgYm9yZGVyLXQiIHN0eWxlPSJib3JkZXItY29sb3I6dmFyKC0tYm9yZGVy"
    "KTsiPgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJ0ZXh0LVs5LjVweF0gZm9udC1tb25vLW51bSB0cnVuY2F0ZSIgc3R5bGU9ImNv"
    "bG9yOnZhcigtLXN1YnRleHQpOyI+CiAgICAgICAgICAgICAgJHtzLnJpc2suYmxvY2tlZCA/IGA8c3BhbiBzdHlsZT0iY29sb3I6"
    "dmFyKC0tYmxrLWluayk7Zm9udC13ZWlnaHQ6NzAwOyI+JHtlc2Mocy5yaXNrLnByaW1hcnlSZWFzb24pfTwvc3Bhbj5gIDogYCR7"
    "ZGRUeHR9IMK3IEFEVFYgJHtmbXRBZHR2KHMuYWR0dlJtKX0gwrcgUlNJICR7cy5yc2kxND8/J+KAlCd9IMK3ICR7cy5jb252IT09"
    "bnVsbD8nQ29udiAnK3MuY29udisnJSc6J04vQSd9YH0KICAgICAgICAgICAgPC9kaXY+CiAgICAgICAgICAgICR7c3BhcmtTVkco"
    "cy5zcGFyaywgcy5yaXNrLmxldmVsKX0KICAgICAgICAgIDwvZGl2PgogICAgICAgIDwvYXJ0aWNsZT5gOwogICAgICB9KS5qb2lu"
    "KCcnKTsKICAgICAgY29udC5xdWVyeVNlbGVjdG9yQWxsKCdhcnRpY2xlW2RhdGEtb3Blbl0nKS5mb3JFYWNoKGVsID0+IGVsLm9u"
    "Y2xpY2sgPSAoKSA9PiBvcGVuRGV0YWlsKGVsLmRhdGFzZXQub3BlbikpOwogICAgfQoKICAgIGFzeW5jIGZ1bmN0aW9uIG9wZW5E"
    "ZXRhaWwodGlja2VyLCBmb3JjZVJlZnJlc2g9ZmFsc2UpIHsKICAgICAgY3VycmVudERldGFpbFRpY2tlciA9IHRpY2tlcjsKICAg"
    "ICAgY29uc3QgbW9kYWwgPSBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnZGV0YWlsTW9kYWwnKSwgYmcgPSBkb2N1bWVudC5nZXRF"
    "bGVtZW50QnlJZCgnZGV0YWlsQmcnKSwgcGFuID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2RldGFpbFBhbmVsJyk7CiAgICAg"
    "IG1vZGFsLmNsYXNzTGlzdC5yZW1vdmUoJ2hpZGRlbicpOyBkb2N1bWVudC5ib2R5LnN0eWxlLm92ZXJmbG93ID0gJ2hpZGRlbic7"
    "CiAgICAgIHJlcXVlc3RBbmltYXRpb25GcmFtZSgoKSA9PiB7IGJnLmNsYXNzTGlzdC5yZW1vdmUoJ29wYWNpdHktMCcpOyBwYW4u"
    "Y2xhc3NMaXN0LnJlbW92ZSgndHJhbnNsYXRlLXktZnVsbCcsJ29wYWNpdHktMCcpOyB9KTsKICAgICAgZG9jdW1lbnQuZ2V0RWxl"
    "bWVudEJ5SWQoJ2RldGFpbEJvZHknKS5pbm5lckhUTUwgPSBgPHAgY2xhc3M9InRleHQteHMgcHktOCB0ZXh0LWNlbnRlciIgc3R5"
    "bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+TG9hZGluZyByZWFsIG1ldHJpY3MgJmFtcDsgUmlzayBHYXRlIGZvciAke2VzYyh0"
    "aWNrZXIpfS4uLjwvcD5gOwogICAgICB0cnkgewogICAgICAgIGNvbnN0IGQgPSBhd2FpdCBhcGkoYC9hcGkvZnVuZGFtZW50YWxz"
    "LyR7ZW5jb2RlVVJJQ29tcG9uZW50KHRpY2tlcil9JHtmb3JjZVJlZnJlc2g/Jz9yZWZyZXNoPXRydWUnOicnfWApOwogICAgICAg"
    "IGlmIChjdXJyZW50RGV0YWlsVGlja2VyICE9PSB0aWNrZXIpIHJldHVybjsKICAgICAgICBjb25zdCBzID0gZC5zdG9jaywgZiA9"
    "IGQuZnVuZGFtZW50YWxzLCBxciA9IGQucXIsIHBpbCA9IHMucGlsbGFycywgcmF3ID0gZj8ucmF3IHx8IHt9OwogICAgICAgIGNv"
    "bnN0IGZ2VGV4dCA9IChzLmZhaXJMb3cgJiYgcy5mYWlySGlnaCAmJiBzLmZhaXJWYWx1ZVNvdXJjZSAhPT0gJ25vbmUnKQogICAg"
    "ICAgICAgPyBgJHtmbXRSbShzLmZhaXJMb3cpfeKAkyR7Zm10Um0ocy5mYWlySGlnaCl9ICgke3MuZmFpclZhbHVlU291cmNlPT09"
    "J3lhaG9vX2NvbnNlbnN1cyc/J0FuYWx5c3QnOidDU1YnfSlgCiAgICAgICAgICA6ICdOL0EgKG5vIGNvbnNlbnN1cy9DU1YgRlYp"
    "JzsKCiAgICAgICAgY29uc3QgY2hlY2tzSHRtbCA9IChzLnJpc2suY2hlY2tzIHx8IFtdKS5tYXAoYyA9PiB7CiAgICAgICAgICBj"
    "b25zdCBjb2wgPSBjLnN0YXR1cz09PSdQQVNTJz8ndmFyKC0tb2staW5rKSc6KGMuc3RhdHVzPT09J1dBVENIJz8ndmFyKC0td2F0"
    "Y2gtaW5rKSc6J3ZhcigtLWJsay1pbmspJyk7CiAgICAgICAgICBjb25zdCBiZ2MgPSBjLnN0YXR1cz09PSdQQVNTJz8ndmFyKC0t"
    "b2stc29mdCknOihjLnN0YXR1cz09PSdXQVRDSCc/J3ZhcigtLXdhdGNoLXNvZnQpJzondmFyKC0tYmxrLXNvZnQpJyk7CiAgICAg"
    "ICAgICByZXR1cm4gYDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtc3RhcnQganVzdGlmeS1iZXR3ZWVuIGdhcC0yIHRleHQtWzEwLjVw"
    "eF0gcHktMSI+CiAgICAgICAgICAgIDxzcGFuIGNsYXNzPSJmb250LXNlbWlib2xkIj4ke2VzYyhjLnJ1bGUpfTwvc3Bhbj4KICAg"
    "ICAgICAgICAgPGRpdiBjbGFzcz0idGV4dC1yaWdodCI+PHNwYW4gY2xhc3M9InBpbGwiIHN0eWxlPSJiYWNrZ3JvdW5kOiR7Ymdj"
    "fTtjb2xvcjoke2NvbH07Ij4ke2VzYyhjLnN0YXR1cyl9PC9zcGFuPiA8c3BhbiBjbGFzcz0idGV4dC1bMTBweF0gbWwtMSIgc3R5"
    "bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+JHtlc2MoYy5kZXRhaWwpfTwvc3Bhbj48L2Rpdj4KICAgICAgICAgIDwvZGl2PmA7"
    "CiAgICAgICAgfSkuam9pbignJyk7CgogICAgICAgIGNvbnN0IHFyUmZIdG1sID0gKHFyICYmIHFyLnJlZEZsYWdzICYmIHFyLnJl"
    "ZEZsYWdzLmxlbmd0aCkKICAgICAgICAgID8gYDxkaXYgY2xhc3M9InJvdW5kZWQteGwgcC0yLjUgc3BhY2UteS0xIHRleHQtWzEw"
    "cHhdIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1ibGstc29mdCk7Y29sb3I6dmFyKC0tYmxrLWluayk7Ij4KICAgICAgICAgICAg"
    "ICA8cCBjbGFzcz0iZm9udC1leHRyYWJvbGQgdXBwZXJjYXNlIj5RUiBEaXN0cmVzcyBSZWQgRmxhZ3MgRGV0ZWN0ZWQgKCR7cXIu"
    "cmVkRmxhZ3MubGVuZ3RofSk8L3A+CiAgICAgICAgICAgICAgJHtxci5yZWRGbGFncy5tYXAoeD0+YDxwPjxzdHJvbmc+JHtlc2Mo"
    "eC5jb2RlKX06PC9zdHJvbmc+ICR7ZXNjKHguc25pcHBldCl9PC9wPmApLmpvaW4oJycpfQogICAgICAgICAgICA8L2Rpdj5gIDog"
    "Jyc7CgogICAgICAgIGNvbnN0IHFyRXh0SHRtbCA9IHFyID8gYDxkaXYgY2xhc3M9InJvdW5kZWQteGwgcC0yLjUgc3BhY2UteS0x"
    "IHRleHQtWzEwcHhdIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNlKTsiPgogICAgICAgICAgICA8cCBjbGFzcz0iZm9u"
    "dC1tb25vLW51bSB0ZXh0LVs5cHhdIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij4ke2VzYyhxci5maWxlbmFtZSl9IOKA"
    "oiAke3FyLnBhZ2VzUmVhZH0vJHtxci50b3RhbFBhZ2VzfXAg4oCiICR7ZXNjKHFyLnVwbG9hZGVkQXQpfTwvcD4KICAgICAgICAg"
    "ICAgPHA+PHN0cm9uZz5PcmRlciBCb29rOjwvc3Ryb25nPiAke2VzYyhxci5leHRyYWN0Py5vcmRlckJvb2sgfHwgJ+KAlCcpfTwv"
    "cD4KICAgICAgICAgICAgPHA+PHN0cm9uZz5EaXZpZGVuZDo8L3N0cm9uZz4gJHtlc2MocXIuZXh0cmFjdD8uZGl2aWRlbmQgfHwg"
    "J+KAlCcpfTwvcD4KICAgICAgICAgICAgPHA+PHN0cm9uZz5Cb3Jyb3dpbmdzOjwvc3Ryb25nPiAke2VzYyhxci5leHRyYWN0Py5i"
    "b3Jyb3dpbmdzIHx8ICfigJQnKX08L3A+CiAgICAgICAgICAgIDxwPjxzdHJvbmc+T3V0bG9vazo8L3N0cm9uZz4gJHtlc2MocXIu"
    "ZXh0cmFjdD8ub3V0bG9vayB8fCAn4oCUJyl9PC9wPgogICAgICAgICAgPC9kaXY+YCA6IGA8cCBjbGFzcz0idGV4dC1bMTBweF0i"
    "IHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPlVwbG9hZCBvZmZpY2lhbCBCdXJzYSBQREYgUVIgdG8gc2NhbiBQTjE3L2xp"
    "dGlnYXRpb24vc3VrdWsgZGVmYXVsdHMgJmFtcDsgZXh0cmFjdCBvcmRlciBib29rLjwvcD5gOwoKICAgICAgICBjb25zdCBzbSA9"
    "IHBpbC5zZWN0b3JNb2RlbDsKICAgICAgICBjb25zdCBmdW5kR3JpZCA9IHNtID09PSAnQkFOSycgPyBbCiAgICAgICAgICBbJ1JP"
    "RScsIHJhdy5yb2VdLCBbJ1Byb2ZpdCBNYXJnaW4nLCByYXcucHJvZml0TWFyZ2luXSwgWydSZXZlbnVlJywgcmF3LnJldmVudWVd"
    "LAogICAgICAgICAgWydOZXQgSW5jb21lJywgcmF3Lm5ldEluY29tZV0sIFsnUC9CIFJhdGlvJywgcy5wYiE9bnVsbD9zLnBiLnRv"
    "Rml4ZWQoMikrJ3gnOidOL0EnXSwgWydEaXYuIFlpZWxkJywgZm10UGN0KHMuZGl2WWllbGRQY3QsMildLAogICAgICAgIF0gOiBz"
    "bSA9PT0gJ1JFSVQnID8gWwogICAgICAgICAgWydEaXYuIFlpZWxkJywgZm10UGN0KHMuZGl2WWllbGRQY3QsMildLCBbJ0dlYXJp"
    "bmcgKEQvQSknLCByYXcuZ2VhcmluZ10sIFsnUC9CIFJhdGlvJywgcy5wYiE9bnVsbD9zLnBiLnRvRml4ZWQoMikrJ3gnOidOL0En"
    "XSwKICAgICAgICAgIFsnT3AuIENhc2ggRmxvdycsIHJhdy5vcGVyYXRpbmdDYXNoZmxvd10sIFsnUmV2ZW51ZScsIHJhdy5yZXZl"
    "bnVlXSwgWydOZXQgSW5jb21lJywgcmF3Lm5ldEluY29tZV0sCiAgICAgICAgXSA6IFsKICAgICAgICAgIFsnUk9JQyBNZWRpYW4n"
    "LCByYXcucm9pY01lZGlhbl0sIFsnQ0ZPIC8gTmV0IEluYycsIHJhdy5jZm9Ub05pXSwgWydGcmVlIENhc2ggRmxvdycsIHJhdy5m"
    "Y2ZdLAogICAgICAgICAgWydJbnQuIENvdiAoLTMwJSknLCByYXcuaW50ZXJlc3RDb3ZlcmFnZSA/IGAke3Jhdy5pbnRlcmVzdENv"
    "dmVyYWdlfSAke3Jhdy5zdHJlc3MzMFBhc3M9PT10cnVlPyfinJMnOihyYXcuc3RyZXNzMzBQYXNzPT09ZmFsc2U/J+KaoCc6Jycp"
    "fWAgOiAn4oCUJ10sCiAgICAgICAgICBbJ1JlY2VpdmFibGVzIFlvWScsIHJhdy5yZWNlaXZhYmxlc0FsZXJ0ID8gYCR7cmF3LnJl"
    "Y2VpdmFibGVzR3Jvd3RofSDimqBgIDogKHJhdy5yZWNlaXZhYmxlc0dyb3d0aCB8fCAn4oCUJyldLAogICAgICAgICAgWydPcC4g"
    "TWFyZ2luJywgcmF3Lm9wTWFyZ2luIHx8IHJhdy5wcm9maXRNYXJnaW4gfHwgJ+KAlCddLAogICAgICAgIF07CgogICAgICAgIGRv"
    "Y3VtZW50LmdldEVsZW1lbnRCeUlkKCdkZXRhaWxCb2R5JykuaW5uZXJIVE1MID0gYAogICAgICAgICAgPGRpdiBjbGFzcz0iZmxl"
    "eCBpdGVtcy1zdGFydCBqdXN0aWZ5LWJldHdlZW4gZ2FwLTIiPgogICAgICAgICAgICA8ZGl2PgogICAgICAgICAgICAgIDxkaXYg"
    "Y2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGdhcC0xLjUgZmxleC13cmFwIj4KICAgICAgICAgICAgICAgICR7Z2F0ZUJhZGdlKHMu"
    "cmlzay5sZXZlbCl9CiAgICAgICAgICAgICAgICAke3Muc2hhcmlhaCA/IGA8c3BhbiBjbGFzcz0icGlsbCIgc3R5bGU9ImJhY2tn"
    "cm91bmQ6dmFyKC0tb2stc29mdCk7Y29sb3I6dmFyKC0tb2staW5rKTsiPlNIQVJJQUg8L3NwYW4+YCA6ICcnfQogICAgICAgICAg"
    "ICAgICAgPHNwYW4gY2xhc3M9InBpbGwiIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UtMik7Y29sb3I6dmFyKC0tc3Vi"
    "dGV4dCk7Ij4ke2VzYyhzbSl9PC9zcGFuPgogICAgICAgICAgICAgIDwvZGl2PgogICAgICAgICAgICAgIDxoMiBjbGFzcz0iZm9u"
    "dC1tb25vLW51bSB0ZXh0LWxnIGZvbnQtZXh0cmFib2xkIG10LTEiPiR7ZXNjKHMudGlja2VyKX0gPHNwYW4gY2xhc3M9InRleHQt"
    "eHMgZm9udC1zZW1pYm9sZCIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+KCR7ZXNjKHMuY29kZSl9KTwvc3Bhbj48L2gy"
    "PgogICAgICAgICAgICAgIDxwIGNsYXNzPSJ0ZXh0LXhzIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij4ke2VzYyhzLm5h"
    "bWUpfSDigKIgJHtlc2Mocy5jYXRlZ29yeSl9PC9wPgogICAgICAgICAgICA8L2Rpdj4KICAgICAgICAgICAgPGJ1dHRvbiBpZD0i"
    "Y2xvc2VEZXRCdG4iIHR5cGU9ImJ1dHRvbiIgY2xhc3M9InctOCBoLTggcm91bmRlZC1mdWxsIGZvbnQtYm9sZCB0ZXh0LXhzIiBz"
    "dHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNlLTIpOyI+4pyVPC9idXR0b24+CiAgICAgICAgICA8L2Rpdj4KCiAgICAgICAg"
    "ICA8ZGl2IGNsYXNzPSJyb3VuZGVkLTJ4bCBwLTMgZ3JpZCBncmlkLWNvbHMtMyBnYXAtMiB0ZXh0LWNlbnRlciIgc3R5bGU9ImJh"
    "Y2tncm91bmQ6dmFyKC0tc3VyZmFjZS0yKTsiPgogICAgICAgICAgICA8ZGl2PjxwIGNsYXNzPSJ0ZXh0LVs5cHhdIHVwcGVyY2Fz"
    "ZSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+UHJpY2U8L3A+PHAgY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC1zbSBm"
    "b250LWV4dHJhYm9sZCI+JHtmbXRSbShzLnByaWNlKX08L3A+PHAgY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC1bOS41cHhdIiBz"
    "dHlsZT0iY29sb3I6JHsocy5jaGFuZ2VQY3Q/PzApPj0wPyd2YXIoLS1vay1pbmspJzondmFyKC0tYmxrLWluayknfTsiPiR7Zm10"
    "UGN0KHMuY2hhbmdlUGN0LDEsdHJ1ZSl9PC9wPjwvZGl2PgogICAgICAgICAgICA8ZGl2PjxwIGNsYXNzPSJ0ZXh0LVs5cHhdIHVw"
    "cGVyY2FzZSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+NTJXIEREPC9wPjxwIGNsYXNzPSJmb250LW1vbm8tbnVtIHRl"
    "eHQtc20gZm9udC1leHRyYWJvbGQiPiR7cy5kcmF3ZG93bjUyd1BjdCE9bnVsbD8nLScrcy5kcmF3ZG93bjUyd1BjdC50b0ZpeGVk"
    "KDEpKyclJzonTi9BJ308L3A+PHAgY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC1bOXB4XSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1"
    "YnRleHQpOyI+JHtmbXRSbShzLmxvdzUydyl94oCTJHtmbXRSbShzLmhpZ2g1MncpfTwvcD48L2Rpdj4KICAgICAgICAgICAgPGRp"
    "dj48cCBjbGFzcz0idGV4dC1bOXB4XSB1cHBlcmNhc2UiIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPkFEVFYgKDIwRCk8"
    "L3A+PHAgY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC1zbSBmb250LWV4dHJhYm9sZCI+JHtmbXRBZHR2KHMuYWR0dlJtKX08L3A+"
    "PHAgY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC1bOXB4XSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+UlNJICR7cy5y"
    "c2kxND8/J04vQSd9PC9wPjwvZGl2PgogICAgICAgICAgPC9kaXY+CgogICAgICAgICAgPGRpdiBjbGFzcz0icm91bmRlZC0yeGwg"
    "cC0zIHNwYWNlLXktMSB0ZXh0LVsxMC41cHhdIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNlLTIpOyI+CiAgICAgICAg"
    "ICAgIDxkaXYgY2xhc3M9ImZsZXgganVzdGlmeS1iZXR3ZWVuIj48c3BhbiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5Q"
    "L0Ug4oCiIFAvQiDigKIgWWllbGQ8L3NwYW4+PHNwYW4gY2xhc3M9ImZvbnQtbW9uby1udW0gZm9udC1ib2xkIj4ke3MucGUhPW51"
    "bGw/cy5wZS50b0ZpeGVkKDEpKyd4JzonTi9BJ30g4oCiICR7cy5wYiE9bnVsbD9zLnBiLnRvRml4ZWQoMikrJ3gnOidOL0EnfSDi"
    "gKIgJHtmbXRQY3Qocy5kaXZZaWVsZFBjdCwyKX08L3NwYW4+PC9kaXY+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXgganVz"
    "dGlmeS1iZXR3ZWVuIj48c3BhbiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5GYWlyIFZhbHVlIEJhbmQ8L3NwYW4+PHNw"
    "YW4gY2xhc3M9ImZvbnQtbW9uby1udW0gZm9udC1ib2xkIj4ke2VzYyhmdlRleHQpfTwvc3Bhbj48L2Rpdj4KICAgICAgICAgICAg"
    "PGRpdiBjbGFzcz0iZmxleCBqdXN0aWZ5LWJldHdlZW4iPjxzcGFuIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPkVNQTIw"
    "IC8gRU1BNTA8L3NwYW4+PHNwYW4gY2xhc3M9ImZvbnQtbW9uby1udW0gZm9udC1ib2xkIj4ke2ZtdFJtKHMuZW1hMjApfSAvICR7"
    "Zm10Um0ocy5lbWE1MCl9PC9zcGFuPjwvZGl2PgogICAgICAgICAgPC9kaXY+CgogICAgICAgICAgPGRpdiBjbGFzcz0icm91bmRl"
    "ZC0yeGwgcC0zIHNwYWNlLXktMSIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFjZS0yKTsiPgogICAgICAgICAgICA8cCBj"
    "bGFzcz0idGV4dC1bOS41cHhdIGZvbnQtYm9sZCB1cHBlcmNhc2UgdHJhY2tpbmctd2lkZXIiIHN0eWxlPSJjb2xvcjp2YXIoLS1z"
    "dWJ0ZXh0KTsiPlJpc2sgR2F0ZSBBdWRpdDwvcD4KICAgICAgICAgICAgPGRpdiBjbGFzcz0iZGl2aWRlLXkiIHN0eWxlPSJib3Jk"
    "ZXItY29sb3I6dmFyKC0tYm9yZGVyKTsiPiR7Y2hlY2tzSHRtbH08L2Rpdj4KICAgICAgICAgIDwvZGl2PgoKICAgICAgICAgIDxk"
    "aXYgY2xhc3M9ImdyaWQgZ3JpZC1jb2xzLTQgZ2FwLTEuNSB0ZXh0LWNlbnRlciI+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9InJv"
    "dW5kZWQteGwgcC0yIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNlLTIpOyI+PHAgY2xhc3M9InRleHQtWzguNXB4XSB1"
    "cHBlcmNhc2UgZm9udC1ib2xkIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5RdWFsaXR5PC9wPjxwIGNsYXNzPSJmb250"
    "LW1vbm8tbnVtIHRleHQteHMgZm9udC1leHRyYWJvbGQiPiR7cGlsLnF1YWxpdHlTY29yZSE9bnVsbD9waWwucXVhbGl0eVNjb3Jl"
    "KyclJysocGlsLnBlZXJQZXJjZW50aWxlIT1udWxsPycgKFAnK3BpbC5wZWVyUGVyY2VudGlsZSsnKSc6JycpOidOL0EnfTwvcD48"
    "L2Rpdj4KICAgICAgICAgICAgPGRpdiBjbGFzcz0icm91bmRlZC14bCBwLTIiIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZh"
    "Y2UtMik7Ij48cCBjbGFzcz0idGV4dC1bOC41cHhdIHVwcGVyY2FzZSBmb250LWJvbGQiIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0"
    "ZXh0KTsiPlZhbHVhdGlvbjwvcD48cCBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LXhzIGZvbnQtZXh0cmFib2xkIj4ke3BpbC52"
    "YWx1YXRpb25TY29yZSE9bnVsbD9waWwudmFsdWF0aW9uU2NvcmUrJyUnOidOL0EnfTwvcD48L2Rpdj4KICAgICAgICAgICAgPGRp"
    "diBjbGFzcz0icm91bmRlZC14bCBwLTIiIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UtMik7Ij48cCBjbGFzcz0idGV4"
    "dC1bOC41cHhdIHVwcGVyY2FzZSBmb250LWJvbGQiIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPlRpbWluZzwvcD48cCBj"
    "bGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LXhzIGZvbnQtZXh0cmFib2xkIj4ke3BpbC50aW1pbmdTY29yZSE9bnVsbD9waWwudGlt"
    "aW5nU2NvcmUrJyUnOidOL0EnfTwvcD48L2Rpdj4KICAgICAgICAgICAgPGRpdiBjbGFzcz0icm91bmRlZC14bCBwLTIiIHN0eWxl"
    "PSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UtMik7Ij48cCBjbGFzcz0idGV4dC1bOC41cHhdIHVwcGVyY2FzZSBmb250LWJvbGQi"
    "IHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPkNvbmYuPC9wPjxwIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQtWzkuNXB4"
    "XSBmb250LWV4dHJhYm9sZCI+JHtlc2MocGlsLmRhdGFDb25maWRlbmNlKX08L3A+PC9kaXY+CiAgICAgICAgICA8L2Rpdj4KCiAg"
    "ICAgICAgICA8ZGl2IGNsYXNzPSJyb3VuZGVkLTJ4bCBwLTMgc3BhY2UteS0yIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJm"
    "YWNlLTIpOyI+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGp1c3RpZnktYmV0d2VlbiI+CiAgICAg"
    "ICAgICAgICAgPHAgY2xhc3M9InRleHQtWzkuNXB4XSBmb250LWJvbGQgdXBwZXJjYXNlIHRyYWNraW5nLXdpZGVyIiBzdHlsZT0i"
    "Y29sb3I6dmFyKC0tc3VidGV4dCk7Ij5CdXNpbmVzcyAmYW1wOyBTdGF0ZW1lbnRzPC9wPgogICAgICAgICAgICAgIDxzcGFuIGNs"
    "YXNzPSJmb250LW1vbm8tbnVtIHRleHQtWzlweF0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPiR7ZXNjKGY/LnlhaG9v"
    "X3N5bWJvbCB8fCAnJyl9ICR7ZXNjKGY/LnVwZGF0ZWRfYXQgfHwgJ05vdCBmZXRjaGVkJyl9PC9zcGFuPgogICAgICAgICAgICA8"
    "L2Rpdj4KICAgICAgICAgICAgPHAgY2xhc3M9InRleHQtWzExcHhdIGxlYWRpbmctc251ZyIgc3R5bGU9ImNvbG9yOnZhcigtLXN1"
    "YnRleHQpOyI+JHtlc2MoZj8uc3VtbWFyeSB8fCAnTm8gWWFob28gRmluYW5jZSBidXNpbmVzcyBwcm9maWxlIGNhY2hlZC4nKX08"
    "L3A+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImdyaWQgZ3JpZC1jb2xzLTIgZ2FwLTEuNSB0ZXh0LVsxMHB4XSI+CiAgICAgICAg"
    "ICAgICAgJHtmdW5kR3JpZC5tYXAoKFtsYmwsdmFsXSk9PmA8ZGl2IGNsYXNzPSJyb3VuZGVkLXhsIHAtMiIgc3R5bGU9ImJhY2tn"
    "cm91bmQ6dmFyKC0tc3VyZmFjZSk7Ij48cCBjbGFzcz0idGV4dC1bOC41cHhdIHVwcGVyY2FzZSIgc3R5bGU9ImNvbG9yOnZhcigt"
    "LXN1YnRleHQpOyI+JHtlc2MobGJsKX08L3A+PHAgY2xhc3M9ImZvbnQtbW9uby1udW0gZm9udC1ib2xkIG10LTAuNSI+JHtlc2Mo"
    "dmFsfHwn4oCUJyl9PC9wPjwvZGl2PmApLmpvaW4oJycpfQogICAgICAgICAgICA8L2Rpdj4KICAgICAgICAgIDwvZGl2PgoKICAg"
    "ICAgICAgIDxkaXYgY2xhc3M9InJvdW5kZWQtMnhsIHAtMyBzcGFjZS15LTIiIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZh"
    "Y2UtMik7Ij4KICAgICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1iZXR3ZWVuIGdhcC0yIj4K"
    "ICAgICAgICAgICAgICA8cCBjbGFzcz0idGV4dC1bOS41cHhdIGZvbnQtYm9sZCB1cHBlcmNhc2UgdHJhY2tpbmctd2lkZXIiIHN0"
    "eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPkJ1cnNhIFFSIFBERiBGb290bm90ZSAmYW1wOyBSZWQtRmxhZyBTY2FuPC9wPgog"
    "ICAgICAgICAgICAgIDxsYWJlbCBjbGFzcz0icHgtMi41IHB5LTEgcm91bmRlZC1sZyB0ZXh0LVsxMHB4XSBmb250LWJvbGQgdGV4"
    "dC13aGl0ZSBjdXJzb3ItcG9pbnRlciIgc3R5bGU9ImJhY2tncm91bmQ6I0Q5MDQxNjsiPgogICAgICAgICAgICAgICAgVXBsb2Fk"
    "IFFSIFBERiA8aW5wdXQgaWQ9InFyUGRmSW4iIHR5cGU9ImZpbGUiIGFjY2VwdD0iYXBwbGljYXRpb24vcGRmLC5wZGYiIGNsYXNz"
    "PSJoaWRkZW4iIC8+CiAgICAgICAgICAgICAgPC9sYWJlbD4KICAgICAgICAgICAgPC9kaXY+CiAgICAgICAgICAgICR7cXJSZkh0"
    "bWx9CiAgICAgICAgICAgICR7cXJFeHRIdG1sfQogICAgICAgICAgPC9kaXY+CgogICAgICAgICAgPGRpdiBjbGFzcz0icm91bmRl"
    "ZC0yeGwgcC0zIHNwYWNlLXktMSB0ZXh0LVsxMXB4XSIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tYnJhbmQtc29mdCk7Y29sb3I6"
    "dmFyKC0tYnJhbmQtaW5rKTsiPgogICAgICAgICAgICA8cCBjbGFzcz0idGV4dC1bOS41cHhdIGZvbnQtZXh0cmFib2xkIHVwcGVy"
    "Y2FzZSI+JHtlc2MocGlsLnZlcmRpY3QpfTwvcD4KICAgICAgICAgICAgPHA+PHN0cm9uZz5JbXByb3Zpbmc6PC9zdHJvbmc+ICR7"
    "ZXNjKHBpbC5pbXByb3ZpbmcpfTwvcD4KICAgICAgICAgICAgPHA+PHN0cm9uZz5SaXNrIC8gV2Vha2VuaW5nOjwvc3Ryb25nPiAk"
    "e2VzYyhwaWwud2Vha2VuaW5nKX08L3A+CiAgICAgICAgICAgIDxwPjxzdHJvbmc+RXZpZGVuY2U6PC9zdHJvbmc+IDxzcGFuIGNs"
    "YXNzPSJmb250LW1vbm8tbnVtIHRleHQtWzEwcHhdIj4ke2VzYyhwaWwuZXZpZGVuY2UpfTwvc3Bhbj48L3A+CiAgICAgICAgICAg"
    "IDxwPjxzdHJvbmc+TW9uaXRvciBOZXh0Ojwvc3Ryb25nPiAke2VzYyhwaWwubW9uaXRvck5leHQpfTwvcD4KICAgICAgICAgIDwv"
    "ZGl2PgoKICAgICAgICAgIDxkaXYgY2xhc3M9ImdyaWQgZ3JpZC1jb2xzLTIgZ2FwLTIiPgogICAgICAgICAgICA8YnV0dG9uIGlk"
    "PSJkZXRXYXRjaEJ0biIgdHlwZT0iYnV0dG9uIiBjbGFzcz0icHktMi41IHJvdW5kZWQteGwgdGV4dC14cyBmb250LWJvbGQgdGV4"
    "dC13aGl0ZSIgc3R5bGU9ImJhY2tncm91bmQ6JHtzLnNhdmVkPycjMDQ3ODU3JzonI0Q5MDQxNid9OyI+JHtzLnNhdmVkPydTYXZl"
    "ZCBpbiBXYXRjaGxpc3QnOidTYXZlIHRvIFdhdGNobGlzdCd9PC9idXR0b24+CiAgICAgICAgICAgIDxidXR0b24gaWQ9ImRldFJl"
    "ZkJ0biIgdHlwZT0iYnV0dG9uIiBjbGFzcz0icHktMi41IHJvdW5kZWQteGwgdGV4dC14cyBmb250LWJvbGQiIHN0eWxlPSJiYWNr"
    "Z3JvdW5kOnZhcigtLXN1cmZhY2UtMik7Ym9yZGVyOjFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyI+UmVmcmVzaCBRdW90ZSAmYW1w"
    "OyBGdW5kLjwvYnV0dG9uPgogICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8ZGl2IGNsYXNzPSJncmlkIGdyaWQtY29scy0yIGdh"
    "cC0yIj4KICAgICAgICAgICAgPGJ1dHRvbiBpZD0iZGV0RmxhZ0J0biIgdHlwZT0iYnV0dG9uIiBjbGFzcz0icHktMiByb3VuZGVk"
    "LXhsIHRleHQtWzExcHhdIGZvbnQtYm9sZCIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tYmxrLXNvZnQpO2NvbG9yOnZhcigtLWJs"
    "ay1pbmspOyI+RmxhZyBhcyBSaXNrPC9idXR0b24+CiAgICAgICAgICAgIDxidXR0b24gaWQ9ImRldERlbEJ0biIgdHlwZT0iYnV0"
    "dG9uIiBjbGFzcz0icHktMiByb3VuZGVkLXhsIHRleHQtWzExcHhdIGZvbnQtYm9sZCIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0t"
    "c3VyZmFjZS0yKTtjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPkRlbGV0ZSBDb3VudGVyPC9idXR0b24+CiAgICAgICAgICA8L2Rpdj4K"
    "ICAgICAgICBgOwoKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnY2xvc2VEZXRCdG4nKS5vbmNsaWNrID0gY2xvc2VE"
    "ZXRhaWw7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2RldFdhdGNoQnRuJykub25jbGljayA9IGFzeW5jICgpID0+"
    "IHsKICAgICAgICAgIGF3YWl0IGFwaSgnL2FwaS93YXRjaGxpc3QvdG9nZ2xlJywgeyBtZXRob2Q6J1BPU1QnLCBoZWFkZXJzOnsn"
    "Q29udGVudC1UeXBlJzonYXBwbGljYXRpb24vanNvbid9LCBib2R5OkpTT04uc3RyaW5naWZ5KHt0aWNrZXJ9KSB9KTsKICAgICAg"
    "ICAgIGF3YWl0IGxvYWRTY3JlZW5lcigpOyBvcGVuRGV0YWlsKHRpY2tlcik7CiAgICAgICAgfTsKICAgICAgICBkb2N1bWVudC5n"
    "ZXRFbGVtZW50QnlJZCgnZGV0UmVmQnRuJykub25jbGljayA9IGFzeW5jICgpID0+IHsKICAgICAgICAgIHRvYXN0KGBSZWZyZXNo"
    "aW5nICR7dGlja2VyfS4uLmApOwogICAgICAgICAgdHJ5IHsgYXdhaXQgYXBpKGAvYXBpL3F1b3RlLyR7ZW5jb2RlVVJJQ29tcG9u"
    "ZW50KHRpY2tlcil9YCwgeyBtZXRob2Q6J1BPU1QnIH0pOyB9IGNhdGNoIHt9CiAgICAgICAgICBhd2FpdCBvcGVuRGV0YWlsKHRp"
    "Y2tlciwgdHJ1ZSk7IGF3YWl0IGxvYWRTY3JlZW5lcigpOwogICAgICAgIH07CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5"
    "SWQoJ2RldEZsYWdCdG4nKS5vbmNsaWNrID0gYXN5bmMgKCkgPT4gewogICAgICAgICAgY29uc3QgcmVhc29uID0gcHJvbXB0KGBS"
    "ZWFzb24gdG8gZXhjbHVkZSAke3RpY2tlcn06YCwgJ0xlZ2FsL2RlYnQvZ292ZXJuYW5jZSBpc3N1ZScpOwogICAgICAgICAgaWYg"
    "KCFyZWFzb24pIHJldHVybjsKICAgICAgICAgIGF3YWl0IGFwaSgnL2FwaS9yaXNrLWZsYWdzJywgeyBtZXRob2Q6J1BPU1QnLCBo"
    "ZWFkZXJzOnsnQ29udGVudC1UeXBlJzonYXBwbGljYXRpb24vanNvbid9LCBib2R5OkpTT04uc3RyaW5naWZ5KHt0aWNrZXIsIGZs"
    "YWc6J01BTlVBTCcsIHJlYXNvbiwgZXhjbHVkZTp0cnVlfSkgfSk7CiAgICAgICAgICB0b2FzdChgJHt0aWNrZXJ9IGZsYWdnZWQg"
    "JiBibG9ja2VkYCk7IGF3YWl0IGxvYWRTY3JlZW5lcigpOyBvcGVuRGV0YWlsKHRpY2tlcik7CiAgICAgICAgfTsKICAgICAgICBk"
    "b2N1bWVudC5nZXRFbGVtZW50QnlJZCgnZGV0RGVsQnRuJykub25jbGljayA9IGFzeW5jICgpID0+IHsKICAgICAgICAgIGlmICgh"
    "Y29uZmlybShgUmVtb3ZlICR7dGlja2VyfSBmcm9tIHVuaXZlcnNlP2ApKSByZXR1cm47CiAgICAgICAgICBhd2FpdCBhcGkoYC9h"
    "cGkvc3RvY2tzLyR7ZW5jb2RlVVJJQ29tcG9uZW50KHRpY2tlcil9YCwgeyBtZXRob2Q6J0RFTEVURScgfSk7CiAgICAgICAgICBj"
    "bG9zZURldGFpbCgpOyBhd2FpdCBsb2FkU2NyZWVuZXIoKTsgdG9hc3QoYCR7dGlja2VyfSBkZWxldGVkYCk7CiAgICAgICAgfTsK"
    "ICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgncXJQZGZJbicpLm9uY2hhbmdlID0gYXN5bmMgZSA9PiB7CiAgICAgICAg"
    "ICBjb25zdCBmaWxlID0gZS50YXJnZXQuZmlsZXNbMF07IGlmICghZmlsZSkgcmV0dXJuOwogICAgICAgICAgY29uc3QgZmQgPSBu"
    "ZXcgRm9ybURhdGEoKTsgZmQuYXBwZW5kKCdmaWxlJywgZmlsZSk7CiAgICAgICAgICB0b2FzdCgnU2Nhbm5pbmcgUVIgUERGIGZv"
    "ciBmb290bm90ZXMgJiByZWQgZmxhZ3MuLi4nKTsKICAgICAgICAgIHRyeSB7CiAgICAgICAgICAgIGNvbnN0IHJlcyA9IGF3YWl0"
    "IGFwaShgL2FwaS9mdW5kYW1lbnRhbHMvJHtlbmNvZGVVUklDb21wb25lbnQodGlja2VyKX0vdXBsb2FkLXFyYCwgeyBtZXRob2Q6"
    "J1BPU1QnLCBib2R5OiBmZCB9KTsKICAgICAgICAgICAgY29uc3QgcmZjID0gcmVzLnFyPy5yZWRGbGFncz8ubGVuZ3RoIHx8IDA7"
    "CiAgICAgICAgICAgIHRvYXN0KHJmYyA/IGBRUiBzY2FubmVkOiAke3JmY30gUkVEIEZMQUcocykgZGV0ZWN0ZWQhYCA6ICdRUiBQ"
    "REYgZXh0cmFjdGVkIGNsZWFubHknLCByZmMgPiAwKTsKICAgICAgICAgICAgYXdhaXQgbG9hZFNjcmVlbmVyKCk7IG9wZW5EZXRh"
    "aWwodGlja2VyKTsKICAgICAgICAgIH0gY2F0Y2ggKGVycikgeyB0b2FzdChlcnIubWVzc2FnZSwgdHJ1ZSk7IH0KICAgICAgICB9"
    "OwogICAgICB9IGNhdGNoIChlKSB7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2RldGFpbEJvZHknKS5pbm5lckhU"
    "TUwgPSBgPHAgY2xhc3M9InRleHQteHMgcHktNiB0ZXh0LWNlbnRlciIgc3R5bGU9ImNvbG9yOnZhcigtLWJsay1pbmspOyI+JHtl"
    "c2MoZS5tZXNzYWdlKX08L3A+PGJ1dHRvbiBpZD0iY2xvc2VEZXRFcnIiIGNsYXNzPSJ3LWZ1bGwgcHktMiByb3VuZGVkLXhsIHRl"
    "eHQteHMgZm9udC1ib2xkIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNlLTIpOyI+Q2xvc2U8L2J1dHRvbj5gOwogICAg"
    "ICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdjbG9zZURldEVycicpLm9uY2xpY2sgPSBjbG9zZURldGFpbDsKICAgICAgfQog"
    "ICAgfQoKICAgIGZ1bmN0aW9uIGNsb3NlRGV0YWlsKCkgewogICAgICBjb25zdCBtb2RhbCA9IGRvY3VtZW50LmdldEVsZW1lbnRC"
    "eUlkKCdkZXRhaWxNb2RhbCcpLCBiZyA9IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdkZXRhaWxCZycpLCBwYW4gPSBkb2N1bWVu"
    "dC5nZXRFbGVtZW50QnlJZCgnZGV0YWlsUGFuZWwnKTsKICAgICAgYmcuY2xhc3NMaXN0LmFkZCgnb3BhY2l0eS0wJyk7IHBhbi5j"
    "bGFzc0xpc3QuYWRkKCd0cmFuc2xhdGUteS1mdWxsJywnb3BhY2l0eS0wJyk7CiAgICAgIGRvY3VtZW50LmJvZHkuc3R5bGUub3Zl"
    "cmZsb3cgPSAnJzsKICAgICAgc2V0VGltZW91dCgoKSA9PiBtb2RhbC5jbGFzc0xpc3QuYWRkKCdoaWRkZW4nKSwgMjIwKTsKICAg"
    "IH0KCiAgICBhc3luYyBmdW5jdGlvbiByZW5kZXJSaXNrKCkgewogICAgICB0cnkgewogICAgICAgIGNvbnN0IGQgPSBhd2FpdCBh"
    "cGkoJy9hcGkvcmlzaycpOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdyaXNrU3VtbWFyeVBpbGwnKS50ZXh0Q29u"
    "dGVudCA9IGAke2QuYmxvY2tlZC5sZW5ndGh9IEJsb2NrZWQg4oCiICR7ZC53YXRjaGVkLmxlbmd0aH0gV2F0Y2hgOwogICAgICAg"
    "IGNvbnN0IG1mID0gZC5tYW51YWxGbGFncyB8fCBbXTsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnbWFudWFsRmxh"
    "Z3NMaXN0JykuaW5uZXJIVE1MID0gbWYubGVuZ3RoID8gbWYubWFwKHggPT4gYAogICAgICAgICAgPGRpdiBjbGFzcz0icm91bmRl"
    "ZC14bCBwLTIuNSBmbGV4IGl0ZW1zLXN0YXJ0IGp1c3RpZnktYmV0d2VlbiBnYXAtMiB0ZXh0LVsxMXB4XSIgc3R5bGU9ImJhY2tn"
    "cm91bmQ6dmFyKC0tc3VyZmFjZS0yKTsiPgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJtaW4tdy0wIj4KICAgICAgICAgICAgICA8"
    "cCBjbGFzcz0iZm9udC1tb25vLW51bSBmb250LWJvbGQiPiR7ZXNjKHgudGlja2VyKX0gPHNwYW4gY2xhc3M9InBpbGwiIHN0eWxl"
    "PSJiYWNrZ3JvdW5kOnZhcigtLWJsay1zb2Z0KTtjb2xvcjp2YXIoLS1ibGstaW5rKTsiPiR7ZXNjKHguZmxhZyl9PC9zcGFuPjwv"
    "cD4KICAgICAgICAgICAgICA8cCBjbGFzcz0idGV4dC1bMTBweF0gbXQtMC41IiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7"
    "Ij4ke2VzYyh4LnJlYXNvbil9PC9wPgogICAgICAgICAgICA8L2Rpdj4KICAgICAgICAgICAgPGJ1dHRvbiB0eXBlPSJidXR0b24i"
    "IGRhdGEtdW5mbGFnPSIke2VzYyh4LnRpY2tlcil9IiBjbGFzcz0icHgtMiBweS0xIHJvdW5kZWQtbGcgdGV4dC1bOS41cHhdIGZv"
    "bnQtYm9sZCBzaHJpbmstMCIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFjZSk7Ym9yZGVyOjFweCBzb2xpZCB2YXIoLS1i"
    "b3JkZXIpOyI+UmVtb3ZlPC9idXR0b24+CiAgICAgICAgICA8L2Rpdj5gKS5qb2luKCcnKSA6IGA8cCBjbGFzcz0idGV4dC1bMTFw"
    "eF0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPk5vIG1hbnVhbCBmbGFncyBhY3RpdmUuPC9wPmA7CiAgICAgICAgZG9j"
    "dW1lbnQucXVlcnlTZWxlY3RvckFsbCgnW2RhdGEtdW5mbGFnXScpLmZvckVhY2goYiA9PiBiLm9uY2xpY2sgPSBhc3luYyAoKSA9"
    "PiB7CiAgICAgICAgICBhd2FpdCBhcGkoJy9hcGkvcmlzay1mbGFncycsIHsgbWV0aG9kOidQT1NUJywgaGVhZGVyczp7J0NvbnRl"
    "bnQtVHlwZSc6J2FwcGxpY2F0aW9uL2pzb24nfSwgYm9keTpKU09OLnN0cmluZ2lmeSh7dGlja2VyOmIuZGF0YXNldC51bmZsYWcs"
    "IHJlbW92ZTp0cnVlfSkgfSk7CiAgICAgICAgICB0b2FzdCgnRmxhZyByZW1vdmVkJyk7IGF3YWl0IGxvYWRTY3JlZW5lcigpOyBy"
    "ZW5kZXJSaXNrKCk7CiAgICAgICAgfSk7CgogICAgICAgIGNvbnN0IGF1dG9CbGsgPSAoZC5ibG9ja2VkIHx8IFtdKS5maWx0ZXIo"
    "cyA9PiBzLnJpc2suYmxvY2tGbGFncy5zb21lKGYgPT4gZiAhPT0gJ1VOUFJJQ0VEJyAmJiBmICE9PSAnSU5TVUZGSUNJRU5UX0RB"
    "VEEnKSk7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2F1dG9CbG9ja2VkTGlzdCcpLmlubmVySFRNTCA9IGF1dG9C"
    "bGsubGVuZ3RoID8gYXV0b0Jsay5tYXAocyA9PiBgCiAgICAgICAgICA8ZGl2IGRhdGEtb3Blbj0iJHtlc2Mocy50aWNrZXIpfSIg"
    "Y2xhc3M9InJvdW5kZWQteGwgcC0yLjUgY3Vyc29yLXBvaW50ZXIgdGV4dC1bMTFweF0iIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigt"
    "LXN1cmZhY2UtMik7Ij4KICAgICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBqdXN0aWZ5LWJldHdlZW4gZ2FwLTIiPgogICAgICAg"
    "ICAgICAgIDxzcGFuIGNsYXNzPSJmb250LW1vbm8tbnVtIGZvbnQtYm9sZCI+JHtlc2Mocy50aWNrZXIpfSAoJHtlc2Mocy5jb2Rl"
    "KX0pPC9zcGFuPgogICAgICAgICAgICAgIDxzcGFuIGNsYXNzPSJmb250LW1vbm8tbnVtIGZvbnQtYm9sZCIgc3R5bGU9ImNvbG9y"
    "OnZhcigtLWJsay1pbmspOyI+JHtmbXRSbShzLnByaWNlKX08L3NwYW4+CiAgICAgICAgICAgIDwvZGl2PgogICAgICAgICAgICA8"
    "cCBjbGFzcz0idGV4dC1bMTBweF0gbXQtMC41IiBzdHlsZT0iY29sb3I6dmFyKC0tYmxrLWluayk7Ij4ke2VzYyhzLnJpc2sucmVh"
    "c29ucy5qb2luKCcgwrcgJykpfTwvcD4KICAgICAgICAgIDwvZGl2PmApLmpvaW4oJycpIDogYDxwIGNsYXNzPSJ0ZXh0LVsxMXB4"
    "XSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+Tm8gZHluYW1pYyByaXNrIGJsb2NrcyB0cmlnZ2VyZWQgeWV0IChzeW5j"
    "IGxpdmUgcHJpY2VzICZhbXA7IGZ1bmRhbWVudGFscyBmaXJzdCkuPC9wPmA7CiAgICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3Rv"
    "ckFsbCgnI2F1dG9CbG9ja2VkTGlzdCBbZGF0YS1vcGVuXScpLmZvckVhY2goZWwgPT4gZWwub25jbGljayA9ICgpID0+IG9wZW5E"
    "ZXRhaWwoZWwuZGF0YXNldC5vcGVuKSk7CgogICAgICAgIGNvbnN0IG5yID0gYXdhaXQgYXBpKCcvYXBpL25ld3MnKTsKICAgICAg"
    "ICByZW5kZXJOZXdzSXRlbXMobnIuaXRlbXMgfHwgW10pOwogICAgICB9IGNhdGNoIChlKSB7IHRvYXN0KGUubWVzc2FnZSwgdHJ1"
    "ZSk7IH0KICAgIH0KCiAgICBmdW5jdGlvbiByZW5kZXJOZXdzSXRlbXMoaXRlbXMpIHsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVu"
    "dEJ5SWQoJ2xpdmVOZXdzTGlzdCcpLmlubmVySFRNTCA9IGl0ZW1zLmxlbmd0aCA/IGl0ZW1zLm1hcChuID0+IGAKICAgICAgICA8"
    "YSBocmVmPSIke2VzYyhuLmxpbmsgfHwgJyMnKX0iIHRhcmdldD0iX2JsYW5rIiByZWw9Im5vb3BlbmVyIiBjbGFzcz0iYmxvY2sg"
    "cm91bmRlZC14bCBwLTIuNSB0ZXh0LVsxMXB4XSIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFjZS0yKTsiPgogICAgICAg"
    "ICAgPHAgY2xhc3M9ImZvbnQtYm9sZCBsZWFkaW5nLXNudWciPiR7ZXNjKG4udGl0bGUpfTwvcD4KICAgICAgICAgIDxwIGNsYXNz"
    "PSJ0ZXh0LVs5LjVweF0gZm9udC1tb25vLW51bSBtdC0xIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij4ke2VzYyhuLnRp"
    "Y2tlcil9IOKAoiAke2VzYyhuLnB1Ymxpc2hlciB8fCAnWWFob28gRmluYW5jZScpfTwvcD4KICAgICAgICA8L2E+YCkuam9pbign"
    "JykgOiBgPHAgY2xhc3M9InRleHQtWzExcHhdIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5ObyBsaXZlIGhlYWRsaW5l"
    "cyBjYWNoZWQgeWV0LiBUYXAgRmV0Y2ggTGl2ZSBhYm92ZS48L3A+YDsKICAgIH0KCiAgICBhc3luYyBmdW5jdGlvbiBsb2FkTGVh"
    "cm5pbmcoKSB7CiAgICAgIHRyeSB7CiAgICAgICAgY29uc3QgZCA9IGF3YWl0IGFwaSgnL2FwaS9sZWFybmluZycpOwogICAgICAg"
    "IGNvbnN0IG0gPSBkLm1vZGVsIHx8IHt9OwogICAgICAgIGNvbnN0IGlzQWN0ID0gbS5tb2RlID09PSAnQURBUFRJVkVfQUNUSVZF"
    "JzsKICAgICAgICBjb25zdCBwaWxsID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2FpTW9kZVBpbGwnKTsKICAgICAgICBwaWxs"
    "LnRleHRDb250ZW50ID0gaXNBY3QgPyAnQURBUFRJVkUgQUNUSVZFJyA6ICdDT0xMRUNUIE9OTFknOwogICAgICAgIHBpbGwuc3R5"
    "bGUuYmFja2dyb3VuZENvbG9yID0gaXNBY3QgPyAndmFyKC0tb2stc29mdCknIDogJ3ZhcigtLXdhdGNoLXNvZnQpJzsKICAgICAg"
    "ICBwaWxsLnN0eWxlLmNvbG9yID0gaXNBY3QgPyAndmFyKC0tb2staW5rKScgOiAndmFyKC0td2F0Y2gtaW5rKSc7CiAgICAgICAg"
    "ZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2FpTm90ZUxibCcpLnRleHRDb250ZW50ID0gbS5ub3RlIHx8ICdDb2xsZWN0aW5nIHJl"
    "YWwgb3V0LW9mLXNhbXBsZSBzbmFwc2hvdHMuJzsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYWlXaW5MYmwnKS50"
    "ZXh0Q29udGVudCA9IG0ud2luX3JhdGUgIT0gbnVsbCA/IGAke051bWJlcihtLndpbl9yYXRlKS50b0ZpeGVkKDEpfSVgIDogJ04v"
    "QSc7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2FpQXZnTGJsJykudGV4dENvbnRlbnQgPSBmbXRQY3QobS5hdmdf"
    "cmV0LCAyLCB0cnVlKTsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYWlLbGNpTGJsJykudGV4dENvbnRlbnQgPSBm"
    "bXRQY3QobS5rbGNpX3JldF8zMGQsIDIsIHRydWUpOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdhaUFscGhhTGJs"
    "JykudGV4dENvbnRlbnQgPSBmbXRQY3QobS5hbHBoYV92c19rbGNpLCAyLCB0cnVlKTsKICAgICAgICBkb2N1bWVudC5nZXRFbGVt"
    "ZW50QnlJZCgnYWlEZExibCcpLnRleHRDb250ZW50ID0gZm10UGN0KG0ubWF4X2RyYXdkb3duLCAyLCBmYWxzZSk7CiAgICAgICAg"
    "Y29uc3QgbWluUyA9IE51bWJlcihtLm1pbl9zYW1wbGVzIHx8IDMwKSwgZXYgPSBOdW1iZXIobS5ldmFsdWF0ZWQgfHwgMCk7CiAg"
    "ICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2FpUHJvZ0xibCcpLnRleHRDb250ZW50ID0gYCR7ZXZ9IC8gJHttaW5TfSAo"
    "c25hcHM6ICR7bS5zbmFwc2hvdHNfdG90YWwgfHwgMH0pYDsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYWlQcm9n"
    "RmlsbCcpLnN0eWxlLndpZHRoID0gYCR7TWF0aC5taW4oMTAwLCBNYXRoLnJvdW5kKChldiAvIG1pblMpICogMTAwKSl9JWA7CiAg"
    "ICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2FpTG9ja0hpbnQnKS50ZXh0Q29udGVudCA9IGlzQWN0ID8gJ1dhbGstRm9y"
    "d2FyZCBHdWFyZCBBY3RpdmUnIDogYExvY2tlZCB1bnRpbCBuIOKJpSAke21pblN9YDsKCiAgICAgICAgZG9jdW1lbnQuZ2V0RWxl"
    "bWVudEJ5SWQoJ3dlaWdodHNCb3gnKS5pbm5lckhUTUwgPSAobS53ZWlnaHRzIHx8IFtdKS5tYXAodyA9PiBgCiAgICAgICAgICA8"
    "ZGl2IGNsYXNzPSJzcGFjZS15LTEgdGV4dC1bMTFweF0iPgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGp1c3RpZnktYmV0"
    "d2VlbiBmb250LXNlbWlib2xkIj48c3Bhbj4ke2VzYyh3LmxhYmVsKX08L3NwYW4+PHNwYW4gY2xhc3M9ImZvbnQtbW9uby1udW0i"
    "PiR7dy53ZWlnaHR9JSAoJHt3LmRlbHRhPj0wPycrJzonJ30ke051bWJlcih3LmRlbHRhfHwwKS50b0ZpeGVkKDEpfSk8L3NwYW4+"
    "PC9kaXY+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9InctZnVsbCBoLTEuNSByb3VuZGVkLWZ1bGwgb3ZlcmZsb3ctaGlkZGVuIiBz"
    "dHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNlLTMpOyI+PGRpdiBjbGFzcz0iaC1mdWxsIHJvdW5kZWQtZnVsbCIgc3R5bGU9"
    "IndpZHRoOiR7TWF0aC5taW4oMTAwLHcud2VpZ2h0KjIuNSl9JTtiYWNrZ3JvdW5kOiNEOTA0MTY7Ij48L2Rpdj48L2Rpdj4KICAg"
    "ICAgICAgIDwvZGl2PmApLmpvaW4oJycpOwoKICAgICAgICBjb25zdCBzbmFwcyA9IGQuc25hcHNob3RzIHx8IFtdOwogICAgICAg"
    "IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzbmFwQ291bnQnKS50ZXh0Q29udGVudCA9IG0uc25hcHNob3RzX3RvdGFsIHx8IHNu"
    "YXBzLmxlbmd0aDsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnc25hcHNMaXN0JykuaW5uZXJIVE1MID0gc25hcHMu"
    "bGVuZ3RoID8gc25hcHMuc2xpY2UoMCwgMTApLm1hcCh4ID0+IGAKICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXgganVzdGlmeS1i"
    "ZXR3ZWVuIGdhcC0yIHJvdW5kZWQtbGcgcHgtMi41IHB5LTEuNSIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFjZS0yKTsi"
    "PgogICAgICAgICAgICA8c3BhbiBjbGFzcz0iZm9udC1tb25vLW51bSB0cnVuY2F0ZSI+JHtlc2MoeC5zbmFwX2RhdGUpfSDigKIg"
    "JHtlc2MoeC50aWNrZXIpfSAoJHtmbXRSbSh4LmVudHJ5X3ByaWNlKX0pPC9zcGFuPgogICAgICAgICAgICA8c3BhbiBjbGFzcz0i"
    "Zm9udC1tb25vLW51bSBzaHJpbmstMCBmb250LWJvbGQiIHN0eWxlPSJjb2xvcjoke3gubWF0dXJlZD8ndmFyKC0tb2staW5rKSc6"
    "J3ZhcigtLXN1YnRleHQpJ307Ij4ke3gubWF0dXJlZCA/IGZtdFBjdCh4LmZvcndhcmRfcmV0X3BjdCwxLHRydWUpIDogJ09QRU4n"
    "fTwvc3Bhbj4KICAgICAgICAgIDwvZGl2PmApLmpvaW4oJycpIDogYDxwIGNsYXNzPSJ0ZXh0LVsxMC41cHhdIiBzdHlsZT0iY29s"
    "b3I6dmFyKC0tc3VidGV4dCk7Ij5ObyBzbmFwc2hvdHMgcmVjb3JkZWQgeWV0LiBTeW5jIGxpdmUgcHJpY2VzICZhbXA7IGZ1bmRh"
    "bWVudGFscywgdGhlbiBydW4gYSBjeWNsZS48L3A+YDsKCiAgICAgICAgY29uc3QgYXVkaXQgPSBkLmF1ZGl0IHx8IFtdOwogICAg"
    "ICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdhdWRpdExpc3QnKS5pbm5lckhUTUwgPSBhdWRpdC5sZW5ndGggPyBhdWRpdC5z"
    "bGljZSgwLCA4KS5tYXAoYSA9PiBgCiAgICAgICAgICA8ZGl2IGNsYXNzPSJyb3VuZGVkLWxnIHB4LTIuNSBweS0xLjUiIHN0eWxl"
    "PSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UtMik7Ij4KICAgICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBqdXN0aWZ5LWJldHdl"
    "ZW4gZm9udC1tb25vLW51bSB0ZXh0LVs5LjVweF0gZm9udC1ib2xkIj48c3Bhbj4ke2VzYyhhLnJhbl9hdCl9IOKAoiAke2VzYyhh"
    "LnRyaWdnZXIpfTwvc3Bhbj48c3Bhbj4ke2VzYyhhLmd1YXJkKX08L3NwYW4+PC9kaXY+CiAgICAgICAgICAgIDxwIGNsYXNzPSJ0"
    "ZXh0LVs5LjVweF0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPiR7ZXNjKGEubm90ZSl9PC9wPgogICAgICAgICAgPC9k"
    "aXY+YCkuam9pbignJykgOiBgPHAgY2xhc3M9InRleHQtWzEwLjVweF0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPk5v"
    "IGxlYXJuaW5nIGN5Y2xlcyBsb2dnZWQgeWV0LjwvcD5gOwogICAgICB9IGNhdGNoIChlKSB7IHRvYXN0KGUubWVzc2FnZSwgdHJ1"
    "ZSk7IH0KICAgIH0KCiAgICBhc3luYyBmdW5jdGlvbiBsb2FkUG9ydGZvbGlvKCkgewogICAgICB0cnkgewogICAgICAgIGRvY3Vt"
    "ZW50LmdldEVsZW1lbnRCeUlkKCdwZkZpbHRlclBpbGwnKS50ZXh0Q29udGVudCA9IHNoYXJpYWhPbmx5ID8gJ1NIQVJJQUgnIDog"
    "J0FMTCc7CiAgICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnLnBzdHlsZS1idG4nKS5mb3JFYWNoKGIgPT4gewogICAg"
    "ICAgICAgY29uc3Qgb24gPSBiLmRhdGFzZXQucHN0eWxlID09PSBwZlN0eWxlOwogICAgICAgICAgYi5zdHlsZS5iYWNrZ3JvdW5k"
    "Q29sb3IgPSBvbiA/ICcjRDkwNDE2JyA6ICd2YXIoLS1zdXJmYWNlLTIpJzsKICAgICAgICAgIGIuc3R5bGUuY29sb3IgPSBvbiA/"
    "ICcjRkZGJyA6ICd2YXIoLS1zdWJ0ZXh0KSc7CiAgICAgICAgfSk7CiAgICAgICAgY29uc3QgW3BsUmVzLCBwdFJlc10gPSBhd2Fp"
    "dCBQcm9taXNlLmFsbChbCiAgICAgICAgICBhcGkoYC9hcGkvcG9ydGZvbGlvL3BsYW4/Y2FwaXRhbD0ke2VuY29kZVVSSUNvbXBv"
    "bmVudChwZkNhcCl9JnN0eWxlPSR7ZW5jb2RlVVJJQ29tcG9uZW50KHBmU3R5bGUpfSZzaGFyaWFoPSR7c2hhcmlhaE9ubHl9YCks"
    "CiAgICAgICAgICBhcGkoJy9hcGkvcGFwZXItdHJhZGUnKSwKICAgICAgICBdKTsKICAgICAgICBjb25zdCBwbGFuID0gcGxSZXMu"
    "cGxhbiwgcHQgPSBwdFJlcy5wb3J0Zm9saW87CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3BmUG9vbENudCcpLnRl"
    "eHRDb250ZW50ID0gcGxhbi5lbGlnaWJsZVBvb2xDb3VudDsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgncGZFc3RG"
    "ZWVzJykudGV4dENvbnRlbnQgPSBmbXRSbShwbGFuLmVzdEZlZXNSbSk7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQo"
    "J3BmQ2FzaExlZnQnKS50ZXh0Q29udGVudCA9IGZtdFJtKHBsYW4uY2FzaExlZnRSbSk7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxl"
    "bWVudEJ5SWQoJ3BmU3RhdHMnKS50ZXh0Q29udGVudCA9IGAke3BsYW4uYXZnWWllbGRQY3QhPW51bGw/cGxhbi5hdmdZaWVsZFBj"
    "dCsnJSc6J04vQSd9IC8gJHtwbGFuLmF2Z1BlIT1udWxsP3BsYW4uYXZnUGUrJ3gnOidOL0EnfWA7CgogICAgICAgIGNvbnN0IHI9"
    "MzIsIGM9MipNYXRoLlBJKnIsIG1wPXBsYW4ubWl4UGN0fHx7VmFsdWU6MCxHcm93dGg6MCxEaXZpZGVuZDowfTsKICAgICAgICBj"
    "b25zdCB2TD0obXAuVmFsdWUvMTAwKSpjLCBnTD0obXAuR3Jvd3RoLzEwMCkqYywgZEw9KG1wLkRpdmlkZW5kLzEwMCkqYzsKICAg"
    "ICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgncGZEb251dCcpLmlubmVySFRNTCA9IGA8c3ZnIHZpZXdCb3g9IjAgMCA4MCA4"
    "MCIgY2xhc3M9InctZnVsbCBoLWZ1bGwgLXJvdGF0ZS05MCI+CiAgICAgICAgICA8Y2lyY2xlIGN4PSI0MCIgY3k9IjQwIiByPSIk"
    "e3J9IiBmaWxsPSJub25lIiBzdHJva2U9InZhcigtLXN1cmZhY2UtMykiIHN0cm9rZS13aWR0aD0iMTAiLz4KICAgICAgICAgIDxj"
    "aXJjbGUgY3g9IjQwIiBjeT0iNDAiIHI9IiR7cn0iIGZpbGw9Im5vbmUiIHN0cm9rZT0iIzM4QkRGOCIgc3Ryb2tlLXdpZHRoPSIx"
    "MCIgc3Ryb2tlLWRhc2hhcnJheT0iJHt2TH0gJHtjfSIvPgogICAgICAgICAgPGNpcmNsZSBjeD0iNDAiIGN5PSI0MCIgcj0iJHty"
    "fSIgZmlsbD0ibm9uZSIgc3Ryb2tlPSIjRkI3MTg1IiBzdHJva2Utd2lkdGg9IjEwIiBzdHJva2UtZGFzaGFycmF5PSIke2dMfSAk"
    "e2N9IiBzdHJva2UtZGFzaG9mZnNldD0iJHstdkx9Ii8+CiAgICAgICAgICA8Y2lyY2xlIGN4PSI0MCIgY3k9IjQwIiByPSIke3J9"
    "IiBmaWxsPSJub25lIiBzdHJva2U9IiMxMEI5ODEiIHN0cm9rZS13aWR0aD0iMTAiIHN0cm9rZS1kYXNoYXJyYXk9IiR7ZEx9ICR7"
    "Y30iIHN0cm9rZS1kYXNob2Zmc2V0PSIkey0odkwrZ0wpfSIvPgogICAgICAgIDwvc3ZnPmA7CgogICAgICAgIGRvY3VtZW50Lmdl"
    "dEVsZW1lbnRCeUlkKCdwZlBsYW5MaXN0JykuaW5uZXJIVE1MID0gKHBsYW4ucGlja3MgfHwgW10pLmxlbmd0aCA/IHBsYW4ucGlj"
    "a3MubWFwKHAgPT4gYAogICAgICAgICAgPGRpdiBjbGFzcz0icm91bmRlZC14bCBweC0zIHB5LTIgZmxleCBpdGVtcy1jZW50ZXIg"
    "anVzdGlmeS1iZXR3ZWVuIHRleHQtWzExcHhdIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNlLTIpOyI+CiAgICAgICAg"
    "ICAgIDxkaXYgY2xhc3M9Im1pbi13LTAiPjxzcGFuIGNsYXNzPSJmb250LW1vbm8tbnVtIGZvbnQtYm9sZCI+JHtlc2MocC50aWNr"
    "ZXIpfTwvc3Bhbj4gPHNwYW4gY2xhc3M9InRleHQtWzkuNXB4XSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+JHtlc2Mo"
    "cC5ncm91cCl9IMK3ICR7Zm10Um0ocC5wcmljZSl9PC9zcGFuPjwvZGl2PgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJ0ZXh0LXJp"
    "Z2h0IGZvbnQtbW9uby1udW0iPjxwIGNsYXNzPSJmb250LWJvbGQiIHN0eWxlPSJjb2xvcjp2YXIoLS1vay1pbmspOyI+JHtwLmxv"
    "dHN9TCAoJHtmbXRSbShwLmNvc3QsMCl9KTwvcD48cCBjbGFzcz0idGV4dC1bOXB4XSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRl"
    "eHQpOyI+ZmVlICR7Zm10Um0ocC5mZWUpfTwvcD48L2Rpdj4KICAgICAgICAgIDwvZGl2PmApLmpvaW4oJycpIDogYDxwIGNsYXNz"
    "PSJ0ZXh0LVsxMXB4XSB0ZXh0LWNlbnRlciBweS0yIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5ObyBlbGlnaWJsZSBj"
    "b3VudGVycyBmaXQgdGhpcyBjYXBpdGFsICsgZmVlIHN0cnVjdHVyZSB5ZXQuPC9wPmA7CgogICAgICAgIGRvY3VtZW50LmdldEVs"
    "ZW1lbnRCeUlkKCdhY2N0RXEnKS50ZXh0Q29udGVudCA9IGZtdFJtKHB0LnRvdGFsRXF1aXR5Um0pOwogICAgICAgIGNvbnN0IHBD"
    "b2wgPSBwdC50b3RhbFBubFJtID49IDAgPyAndmFyKC0tb2staW5rKScgOiAndmFyKC0tYmxrLWluayknOwogICAgICAgIGNvbnN0"
    "IHBFbCA9IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdhY2N0UG5sJyk7CiAgICAgICAgcEVsLnRleHRDb250ZW50ID0gYCR7cHQu"
    "dG90YWxQbmxSbT49MD8nKyc6Jyd9JHtmbXRSbShwdC50b3RhbFBubFJtKX0gKCR7Zm10UGN0KHB0LnRvdGFsUmV0UGN0LDIsdHJ1"
    "ZSl9KWA7CiAgICAgICAgcEVsLnN0eWxlLmNvbG9yID0gcENvbDsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYWNj"
    "dE1ldGEnKS50ZXh0Q29udGVudCA9IGBDYXNoICR7Zm10Um0ocHQuY2FzaFJtLDApfSDCtyBUb3RhbCBGZWVzICR7Zm10Um0ocHQu"
    "dG90YWxGZWVzUm0pfWA7CgogICAgICAgIC8vIEVxdWl0eSBjdXJ2ZSBTVkcKICAgICAgICBjb25zdCBjdXJ2ZSA9IHB0LmVxdWl0"
    "eUN1cnZlIHx8IFtdOwogICAgICAgIGlmIChjdXJ2ZS5sZW5ndGggPj0gMikgewogICAgICAgICAgY29uc3QgdmFscyA9IGN1cnZl"
    "Lm1hcCh4ID0+IE51bWJlcih4LmVxdWl0eV9ybSkpOwogICAgICAgICAgY29uc3QgbWluID0gTWF0aC5taW4oLi4udmFscyksIG1h"
    "eCA9IE1hdGgubWF4KC4uLnZhbHMpLCBybmcgPSBtYXggLSBtaW4gfHwgMTsKICAgICAgICAgIGNvbnN0IHB0cyA9IHZhbHMubWFw"
    "KCh2LGkpPT5gJHsoKGkvKHZhbHMubGVuZ3RoLTEpKSozMDApLnRvRml4ZWQoMSl9LCR7KDM0LSgodi1taW4pL3JuZykqMjgpLnRv"
    "Rml4ZWQoMSl9YCkuam9pbignICcpOwogICAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2VxQ3VydmVCb3gnKS5pbm5l"
    "ckhUTUwgPSBgPHN2ZyB2aWV3Qm94PSIwIDAgMzAwIDM4IiBjbGFzcz0idy1mdWxsIGgtZnVsbCI+PHBvbHlsaW5lIGZpbGw9Im5v"
    "bmUiIHN0cm9rZT0iIzA1OTY2OSIgc3Ryb2tlLXdpZHRoPSIyIiBwb2ludHM9IiR7cHRzfSIvPjwvc3ZnPmA7CiAgICAgICAgfSBl"
    "bHNlIHsKICAgICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdlcUN1cnZlQm94JykuaW5uZXJIVE1MID0gYDxwIGNsYXNz"
    "PSJ0ZXh0LVs5LjVweF0gZm9udC1tb25vLW51bSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+RXF1aXR5IGN1cnZlIGJ1"
    "aWxkcyBhcyB5b3UgbWFyay10by1tYXJrZXQgZGFpbHkuPC9wPmA7CiAgICAgICAgfQoKICAgICAgICBjb25zdCBwb3NzID0gcHQu"
    "cG9zaXRpb25zIHx8IFtdOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdwb3NMaXN0JykuaW5uZXJIVE1MID0gcG9z"
    "cy5sZW5ndGggPyBwb3NzLm1hcChwID0+IGAKICAgICAgICAgIDxkaXYgY2xhc3M9InJvdW5kZWQteGwgcHgtMi41IHB5LTIgZmxl"
    "eCBpdGVtcy1jZW50ZXIganVzdGlmeS1iZXR3ZWVuIGdhcC0yIHRleHQtWzExcHhdIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1z"
    "dXJmYWNlLTIpOyI+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9Im1pbi13LTAiPgogICAgICAgICAgICAgIDxwIGNsYXNzPSJmb250"
    "LW1vbm8tbnVtIGZvbnQtYm9sZCI+JHtlc2MocC50aWNrZXIpfSA8c3BhbiBjbGFzcz0idGV4dC1bOS41cHhdIiBzdHlsZT0iY29s"
    "b3I6dmFyKC0tc3VidGV4dCk7Ij4ke3AubG90c31MIEAgJHtmbXRSbShwLmF2Z1ByaWNlKX08L3NwYW4+PC9wPgogICAgICAgICAg"
    "ICAgIDxwIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQtWzkuNXB4XSIgc3R5bGU9ImNvbG9yOiR7cC5uZXRVbnJlYWxpemVkUm0+"
    "PTA/J3ZhcigtLW9rLWluayknOid2YXIoLS1ibGstaW5rKSd9OyI+Tm93ICR7Zm10Um0ocC5jdXJyUHJpY2UpfSDigKIgTmV0ICR7"
    "cC5uZXRVbnJlYWxpemVkUm0+PTA/JysnOicnfSR7Zm10Um0ocC5uZXRVbnJlYWxpemVkUm0pfTwvcD4KICAgICAgICAgICAgPC9k"
    "aXY+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGdhcC0xIHNocmluay0wIj4KICAgICAgICAgICAg"
    "ICA8YnV0dG9uIHR5cGU9ImJ1dHRvbiIgZGF0YS1vcmQ9IiR7ZXNjKHAudGlja2VyKX0iIGRhdGEtZD0iLTEiIGNsYXNzPSJweC0y"
    "IHB5LTEgcm91bmRlZC1sZyB0ZXh0LVsxMHB4XSBmb250LWJvbGQiIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLWJsay1zb2Z0KTtj"
    "b2xvcjp2YXIoLS1ibGstaW5rKTsiPi0xTDwvYnV0dG9uPgogICAgICAgICAgICAgIDxidXR0b24gdHlwZT0iYnV0dG9uIiBkYXRh"
    "LW9yZD0iJHtlc2MocC50aWNrZXIpfSIgZGF0YS1kPSIxIiBjbGFzcz0icHgtMiBweS0xIHJvdW5kZWQtbGcgdGV4dC1bMTBweF0g"
    "Zm9udC1ib2xkIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1vay1zb2Z0KTtjb2xvcjp2YXIoLS1vay1pbmspOyI+KzFMPC9idXR0"
    "b24+CiAgICAgICAgICAgIDwvZGl2PgogICAgICAgICAgPC9kaXY+YCkuam9pbignJykgOiBgPHAgY2xhc3M9InRleHQtWzExcHhd"
    "IiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5ObyBhY3RpdmUgcGFwZXIgcG9zaXRpb25zLjwvcD5gOwoKICAgICAgICBk"
    "b2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCdbZGF0YS1vcmRdJykuZm9yRWFjaChiID0+IGIub25jbGljayA9IGFzeW5jICgpID0+"
    "IHsKICAgICAgICAgIHRyeSB7CiAgICAgICAgICAgIGF3YWl0IGFwaSgnL2FwaS9wYXBlci10cmFkZS9vcmRlcicsIHsgbWV0aG9k"
    "OidQT1NUJywgaGVhZGVyczp7J0NvbnRlbnQtVHlwZSc6J2FwcGxpY2F0aW9uL2pzb24nfSwgYm9keTpKU09OLnN0cmluZ2lmeSh7"
    "dGlja2VyOmIuZGF0YXNldC5vcmQsIGRlbHRhX2xvdHM6TnVtYmVyKGIuZGF0YXNldC5kKX0pIH0pOwogICAgICAgICAgICB0b2Fz"
    "dCgnT3JkZXIgZmlsbGVkIChmZWVzIGRlZHVjdGVkKScpOyBhd2FpdCBsb2FkUG9ydGZvbGlvKCk7CiAgICAgICAgICB9IGNhdGNo"
    "IChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9CiAgICAgICAgfSk7CgogICAgICAgIGNvbnN0IGN0ID0gcHQuY2xv"
    "c2VkVHJhZGVzIHx8IFtdOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdjbG9zZWRUcmFkZXNMaXN0JykuaW5uZXJI"
    "VE1MID0gY3QubGVuZ3RoID8gY3Quc2xpY2UoMCwgMTApLm1hcCh0ID0+IGAKICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXgganVz"
    "dGlmeS1iZXR3ZWVuIHJvdW5kZWQtbGcgcHgtMi41IHB5LTEuNSIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFjZS0yKTsi"
    "PgogICAgICAgICAgICA8c3BhbiBjbGFzcz0iZm9udC1tb25vLW51bSI+JHtlc2ModC50aWNrZXIpfSAke3QubG90c31MICgke2Zt"
    "dFJtKHQuZW50cnlfcHJpY2UpfeKGkiR7Zm10Um0odC5leGl0X3ByaWNlKX0pPC9zcGFuPgogICAgICAgICAgICA8c3BhbiBjbGFz"
    "cz0iZm9udC1tb25vLW51bSBmb250LWJvbGQiIHN0eWxlPSJjb2xvcjoke3QubmV0X3BubF9ybT49MD8ndmFyKC0tb2staW5rKSc6"
    "J3ZhcigtLWJsay1pbmspJ307Ij4ke3QubmV0X3BubF9ybT49MD8nKyc6Jyd9JHtmbXRSbSh0Lm5ldF9wbmxfcm0pfSAoZmVlICR7"
    "Zm10Um0odC5mZWVzX3JtKX0pPC9zcGFuPgogICAgICAgICAgPC9kaXY+YCkuam9pbignJykgOiBgPHAgY2xhc3M9InRleHQtWzEw"
    "LjVweF0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPk5vIGNsb3NlZCB0cmFkZXMgeWV0LjwvcD5gOwoKICAgICAgICBj"
    "b25zdCB3cyA9IGdldFBvb2woKS5maWx0ZXIocyA9PiBzLnNhdmVkKTsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgn"
    "d2F0Y2hDbnQnKS50ZXh0Q29udGVudCA9IHdzLmxlbmd0aDsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnd2F0Y2hM"
    "aXN0JykuaW5uZXJIVE1MID0gd3MubGVuZ3RoID8gd3MubWFwKHMgPT4gYAogICAgICAgICAgPGRpdiBkYXRhLW9wZW49IiR7ZXNj"
    "KHMudGlja2VyKX0iIGNsYXNzPSJyb3VuZGVkLXhsIHB4LTMgcHktMiBmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWJldHdlZW4g"
    "Y3Vyc29yLXBvaW50ZXIgdGV4dC1bMTFweF0iIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UtMik7Ij4KICAgICAgICAg"
    "ICAgPGRpdj48c3BhbiBjbGFzcz0iZm9udC1tb25vLW51bSBmb250LWJvbGQiPiR7ZXNjKHMudGlja2VyKX08L3NwYW4+ICR7Z2F0"
    "ZUJhZGdlKHMucmlzay5sZXZlbCl9PHAgY2xhc3M9InRleHQtWzkuNXB4XSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+"
    "JHtlc2Mocy5uYW1lKX08L3A+PC9kaXY+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC1yaWdodCI+"
    "PHAgY2xhc3M9ImZvbnQtYm9sZCI+JHtmbXRSbShzLnByaWNlKX08L3A+PHAgY2xhc3M9InRleHQtWzkuNXB4XSIgc3R5bGU9ImNv"
    "bG9yOiR7KHMuY2hhbmdlUGN0Pz8wKT49MD8ndmFyKC0tb2staW5rKSc6J3ZhcigtLWJsay1pbmspJ307Ij4ke2ZtdFBjdChzLmNo"
    "YW5nZVBjdCwxLHRydWUpfTwvcD48L2Rpdj4KICAgICAgICAgIDwvZGl2PmApLmpvaW4oJycpIDogYDxwIGNsYXNzPSJ0ZXh0LVsx"
    "MXB4XSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+VGFwIGFueSBjb3VudGVyIGluIFNjcmVlbmVyIHRvIGJvb2ttYXJr"
    "IGl0LjwvcD5gOwogICAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJyN3YXRjaExpc3QgW2RhdGEtb3Blbl0nKS5mb3JF"
    "YWNoKGVsID0+IGVsLm9uY2xpY2sgPSAoKSA9PiBvcGVuRGV0YWlsKGVsLmRhdGFzZXQub3BlbikpOwogICAgICB9IGNhdGNoIChl"
    "KSB7IHRvYXN0KGUubWVzc2FnZSwgdHJ1ZSk7IH0KICAgIH0KCiAgICBhc3luYyBmdW5jdGlvbiBsb2FkU2V0dGluZ3MoKSB7CiAg"
    "ICAgIHRyeSB7CiAgICAgICAgY29uc3QgYyA9IGF3YWl0IGFwaSgnL2FwaS90ZWxlZ3JhbS9jb25maWcnKTsKICAgICAgICBkb2N1"
    "bWVudC5nZXRFbGVtZW50QnlJZCgndGdFbmFibGVkJykuY2hlY2tlZCA9IEJvb2xlYW4oYy5lbmFibGVkKTsKICAgICAgICBkb2N1"
    "bWVudC5nZXRFbGVtZW50QnlJZCgndGdTbG90TW9ybmluZycpLmNoZWNrZWQgPSBCb29sZWFuKGMuc2xvdHM/Lm1vcm5pbmcpOwog"
    "ICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0Z1Nsb3RNaWRkYXknKS5jaGVja2VkID0gQm9vbGVhbihjLnNsb3RzPy5t"
    "aWRkYXkpOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0Z1Nsb3RQb3N0JykuY2hlY2tlZCA9IEJvb2xlYW4oYy5z"
    "bG90cz8ucG9zdCk7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnVGltZU1vcm5pbmcnKS52YWx1ZSA9IGMudGlt"
    "ZXM/Lm1vcm5pbmcgfHwgJzA4OjMwJzsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdUaW1lTWlkZGF5JykudmFs"
    "dWUgPSBjLnRpbWVzPy5taWRkYXkgfHwgJzEyOjQ1JzsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdUaW1lUG9z"
    "dCcpLnZhbHVlID0gYy50aW1lcz8ucG9zdCB8fCAnMTc6MzAnOwoKICAgICAgICBjb25zdCB2cCA9IGRvY3VtZW50LmdldEVsZW1l"
    "bnRCeUlkKCdzdFZvbFBpbGwnKTsKICAgICAgICB2cC50ZXh0Q29udGVudCA9IGMudm9sdW1lX3BlcnNpc3RlbnQgPyAnVm9sdW1l"
    "OiAvYXBwL2RhdGEgT0snIDogJ1ZvbHVtZTogRXBoZW1lcmFsISc7CiAgICAgICAgdnAuc3R5bGUuYmFja2dyb3VuZENvbG9yID0g"
    "Yy52b2x1bWVfcGVyc2lzdGVudCA/ICd2YXIoLS1vay1zb2Z0KScgOiAndmFyKC0td2F0Y2gtc29mdCknOwogICAgICAgIHZwLnN0"
    "eWxlLmNvbG9yID0gYy52b2x1bWVfcGVyc2lzdGVudCA/ICd2YXIoLS1vay1pbmspJyA6ICd2YXIoLS13YXRjaC1pbmspJzsKICAg"
    "ICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndm9sV2FybicpLmNsYXNzTGlzdC50b2dnbGUoJ2hpZGRlbicsIEJvb2xlYW4o"
    "Yy52b2x1bWVfcGVyc2lzdGVudCkpOwoKICAgICAgICBjb25zdCBzcCA9IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzdFNjaGVk"
    "UGlsbCcpOwogICAgICAgIHNwLnRleHRDb250ZW50ID0gYy5zY2hlZHVsZXJfYWxpdmUgPyAnU2NoZWR1bGVyOiBBbGl2ZScgOiAn"
    "U2NoZWR1bGVyOiBEb3duJzsKICAgICAgICBzcC5zdHlsZS5iYWNrZ3JvdW5kQ29sb3IgPSBjLnNjaGVkdWxlcl9hbGl2ZSA/ICd2"
    "YXIoLS1vay1zb2Z0KScgOiAndmFyKC0tYmxrLXNvZnQpJzsKICAgICAgICBzcC5zdHlsZS5jb2xvciA9IGMuc2NoZWR1bGVyX2Fs"
    "aXZlID8gJ3ZhcigtLW9rLWluayknIDogJ3ZhcigtLWJsay1pbmspJzsKCiAgICAgICAgY29uc3QgYnAgPSBkb2N1bWVudC5nZXRF"
    "bGVtZW50QnlJZCgnc3RCb3RQaWxsJyk7CiAgICAgICAgYnAudGV4dENvbnRlbnQgPSAoYy5oYXNfdG9rZW4gJiYgYy5oYXNfY2hh"
    "dF9pZCkgPyBgQm90IFJlYWR5ICgke2MudG9rZW5fc291cmNlfSlgIDogJ0JvdCBOb3QgQ29uZmlndXJlZCc7CiAgICAgICAgYnAu"
    "c3R5bGUuYmFja2dyb3VuZENvbG9yID0gKGMuaGFzX3Rva2VuICYmIGMuaGFzX2NoYXRfaWQpID8gJ3ZhcigtLW9rLXNvZnQpJyA6"
    "ICd2YXIoLS1ibGstc29mdCknOwogICAgICAgIGJwLnN0eWxlLmNvbG9yID0gKGMuaGFzX3Rva2VuICYmIGMuaGFzX2NoYXRfaWQp"
    "ID8gJ3ZhcigtLW9rLWluayknIDogJ3ZhcigtLWJsay1pbmspJzsKCiAgICAgICAgY29uc3QgY2xhaW1zID0gYy5yZWNlbnRfY2xh"
    "aW1zIHx8IFtdOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0Z0NsYWltc0JveCcpLmlubmVySFRNTCA9IGNsYWlt"
    "cy5sZW5ndGgKICAgICAgICAgID8gYDxwIGNsYXNzPSJmb250LWJvbGQgdXBwZXJjYXNlIHRleHQtWzlweF0gbXQtMSI+UmVjZW50"
    "IEFsZXJ0IENsYWltcyAoQXRvbWljIExvY2spPC9wPmAgKyBjbGFpbXMuc2xpY2UoMCwgNikubWFwKHggPT4gYDxkaXY+JHtlc2Mo"
    "eC5jbGFpbV9kYXRlKX0gwrcgJHtlc2MoeC5zbG90KX0g4oaSIDxzdHJvbmc+JHtlc2MoeC5zdGF0dXMpfTwvc3Ryb25nPiAoJHtl"
    "c2MoeC51cGRhdGVkX2F0KX0pPC9kaXY+YCkuam9pbignJykKICAgICAgICAgIDogYDxkaXY+Tm8gc2NoZWR1bGVkIGFsZXJ0cyBz"
    "ZW50IHlldC48L2Rpdj5gOwoKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGhNaW5QJykudmFsdWUgPSB0aHJlc2hv"
    "bGRzLm1pbl9wcmljZV9ybSA/PyAwLjI7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RoTWluQWR0dicpLnZhbHVl"
    "ID0gdGhyZXNob2xkcy5taW5fYWR0dl9ybSA/PyA1MDAwMDA7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RoTWF4"
    "RGQnKS52YWx1ZSA9IHRocmVzaG9sZHMubWF4XzUyd19kcmF3ZG93bl9wY3QgPz8gNDU7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxl"
    "bWVudEJ5SWQoJ3RoTWF4RHJvcCcpLnZhbHVlID0gdGhyZXNob2xkcy5tYXhfZGFpbHlfZHJvcF9wY3QgPz8gODsKICAgICAgICBk"
    "b2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGhSc2lMbycpLnZhbHVlID0gdGhyZXNob2xkcy5yc2lfb3ZlcnNvbGRfYmxvY2sgPz8g"
    "MjU7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RoUnNpSGknKS52YWx1ZSA9IHRocmVzaG9sZHMucnNpX292ZXJi"
    "b3VnaHRfYmxvY2sgPz8gNzg7CiAgICAgICAgdHJ5IHsKICAgICAgICAgIGNvbnN0IHNkID0gYXdhaXQgYXBpKCcvYXBpL3N5bmMv"
    "c3RhdHVzJyk7CiAgICAgICAgICB1cGRhdGVTeW5jQmFyKHNkLnN5bmMsIHNkLmZ1bmRfc3luYywgc2QucXVldWUpOwogICAgICAg"
    "IH0gY2F0Y2gge30KICAgICAgfSBjYXRjaCAoZSkgeyB0b2FzdChlLm1lc3NhZ2UsIHRydWUpOyB9CiAgICB9CgogICAgZnVuY3Rp"
    "b24gc3dpdGNoVGFiKG5leHQpIHsKICAgICAgYWN0aXZlVGFiID0gbmV4dDsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQo"
    "J25hdlNsaWRlcicpLnN0eWxlLnRyYW5zZm9ybSA9IGB0cmFuc2xhdGVYKCR7VEFCUy5pbmRleE9mKG5leHQpKjEwMH0lKWA7CiAg"
    "ICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJy5uYXYtYnRuJykuZm9yRWFjaChiID0+IGIuY2xhc3NMaXN0LnRvZ2dsZSgn"
    "aXMtYWN0aXZlJywgYi5kYXRhc2V0LnRhYiA9PT0gbmV4dCkpOwogICAgICBUQUJTLmZvckVhY2godCA9PiBkb2N1bWVudC5nZXRF"
    "bGVtZW50QnlJZChgdGFiLSR7dH1gKS5jbGFzc0xpc3QudG9nZ2xlKCdoaWRkZW4nLCB0ICE9PSBuZXh0KSk7CiAgICAgIGlmIChu"
    "ZXh0ID09PSAncmlzaycpIHJlbmRlclJpc2soKTsKICAgICAgaWYgKG5leHQgPT09ICdpbnRlbCcpIGxvYWRMZWFybmluZygpOwog"
    "ICAgICBpZiAobmV4dCA9PT0gJ3BvcnRmb2xpbycpIGxvYWRQb3J0Zm9saW8oKTsKICAgICAgaWYgKG5leHQgPT09ICdzZXR0aW5n"
    "cycpIGxvYWRTZXR0aW5ncygpOwogICAgICB3aW5kb3cuc2Nyb2xsVG8oeyB0b3A6IDAsIGJlaGF2aW9yOiAnc21vb3RoJyB9KTsK"
    "ICAgIH0KCiAgICBhc3luYyBmdW5jdGlvbiB0cmlnZ2VyRnVsbFN5bmMoKSB7CiAgICAgIHRyeSB7CiAgICAgICAgYXdhaXQgYXBp"
    "KCcvYXBpL3N5bmM/YmF0Y2hfc2l6ZT0yNCZraWNrX2Z1bmRhbWVudGFscz10cnVlJywgeyBtZXRob2Q6ICdQT1NUJyB9KTsKICAg"
    "ICAgICB0b2FzdCgnRmFzdCBhc3luYyBzeW5jIHRyaWdnZXJlZC4uLicpOwogICAgICAgIHBvbGxTeW5jKCk7CiAgICAgIH0gY2F0"
    "Y2ggKGUpIHsgdG9hc3QoZS5tZXNzYWdlLCB0cnVlKTsgfQogICAgfQoKICAgIGRvY3VtZW50LmFkZEV2ZW50TGlzdGVuZXIoJ0RP"
    "TUNvbnRlbnRMb2FkZWQnLCAoKSA9PiB7CiAgICAgIGxldCB0aGVtZSA9ICdsaWdodCc7CiAgICAgIHRyeSB7IHRoZW1lID0gbG9j"
    "YWxTdG9yYWdlLmdldEl0ZW0oJ2JwM190aGVtZScpIHx8ICdsaWdodCc7IH0gY2F0Y2gge30KICAgICAgYXBwbHlUaGVtZSh0aGVt"
    "ZSk7CgogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGhlbWVCdG4nKS5vbmNsaWNrID0gKCkgPT4gYXBwbHlUaGVtZShk"
    "b2N1bWVudC5kb2N1bWVudEVsZW1lbnQuY2xhc3NMaXN0LmNvbnRhaW5zKCdkYXJrJykgPyAnbGlnaHQnIDogJ2RhcmsnKTsKICAg"
    "ICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3N5bmNCdG4nKS5vbmNsaWNrID0gdHJpZ2dlckZ1bGxTeW5jOwogICAgICBkb2N1"
    "bWVudC5nZXRFbGVtZW50QnlJZCgnc2hhcmlhaEJ0bicpLm9uY2xpY2sgPSAoKSA9PiB7CiAgICAgICAgc2hhcmlhaE9ubHkgPSAh"
    "c2hhcmlhaE9ubHk7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3NoYXJpYWhCdG4nKS5jbGFzc0xpc3QudG9nZ2xl"
    "KCdpcy1hY3RpdmUnLCBzaGFyaWFoT25seSk7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3NoYXJpYWhMYmwnKS50"
    "ZXh0Q29udGVudCA9IHNoYXJpYWhPbmx5ID8gJ1NIQVJJQUgnIDogJ0FMTCc7CiAgICAgICAgcmVuZGVyU2NyZWVuZXIoKTsKICAg"
    "ICAgICBpZiAoYWN0aXZlVGFiID09PSAncG9ydGZvbGlvJykgbG9hZFBvcnRmb2xpbygpOwogICAgICB9OwogICAgICBkb2N1bWVu"
    "dC5xdWVyeVNlbGVjdG9yQWxsKCcubmF2LWJ0bicpLmZvckVhY2goYiA9PiBiLm9uY2xpY2sgPSAoKSA9PiBzd2l0Y2hUYWIoYi5k"
    "YXRhc2V0LnRhYikpOwogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCcuZ3NlZycpLmZvckVhY2goYiA9PiBiLm9uY2xp"
    "Y2sgPSAoKSA9PiB7CiAgICAgICAgZ2F0ZUZpbHRlciA9IGdhdGVGaWx0ZXIgPT09IGIuZGF0YXNldC5nZmlsdGVyID8gJ0FMTCcg"
    "OiBiLmRhdGFzZXQuZ2ZpbHRlcjsKICAgICAgICByZW5kZXJTY3JlZW5lcigpOwogICAgICB9KTsKICAgICAgZG9jdW1lbnQuZ2V0"
    "RWxlbWVudEJ5SWQoJ2NsZWFyR2F0ZUJ0bicpLm9uY2xpY2sgPSAoKSA9PiB7IGdhdGVGaWx0ZXIgPSAnQUxMJzsgYWN0aXZlQ2F0"
    "ID0gJ0FsbCc7IHJlbmRlclNjcmVlbmVyKCk7IH07CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJy52aWV3LWJ0bicp"
    "LmZvckVhY2goYiA9PiBiLm9uY2xpY2sgPSAoKSA9PiB7IHZpZXdNb2RlID0gYi5kYXRhc2V0LnZpZXc7IHJlbmRlclNjcmVlbmVy"
    "KCk7IH0pOwoKICAgICAgY29uc3Qgc0luID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3NlYXJjaElucHV0JyksIHNDbHIgPSBk"
    "b2N1bWVudC5nZXRFbGVtZW50QnlJZCgnY2xlYXJTZWFyY2hCdG4nKTsKICAgICAgc0luLm9uaW5wdXQgPSBlID0+IHsgc2VhcmNo"
    "USA9IGUudGFyZ2V0LnZhbHVlOyBzQ2xyLmNsYXNzTGlzdC50b2dnbGUoJ2hpZGRlbicsICFzZWFyY2hRKTsgc0Nsci5jbGFzc0xp"
    "c3QudG9nZ2xlKCdmbGV4JywgQm9vbGVhbihzZWFyY2hRKSk7IHJlbmRlclNjcmVlbmVyKCk7IH07CiAgICAgIHNDbHIub25jbGlj"
    "ayA9ICgpID0+IHsgc2VhcmNoUT0nJzsgc0luLnZhbHVlPScnOyBzQ2xyLmNsYXNzTGlzdC5hZGQoJ2hpZGRlbicpOyBzQ2xyLmNs"
    "YXNzTGlzdC5yZW1vdmUoJ2ZsZXgnKTsgcmVuZGVyU2NyZWVuZXIoKTsgfTsKCiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlk"
    "KCdkZXRhaWxCZycpLm9uY2xpY2sgPSBjbG9zZURldGFpbDsKCiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdtYW51YWxG"
    "bGFnRm9ybScpLm9uc3VibWl0ID0gYXN5bmMgZSA9PiB7CiAgICAgICAgZS5wcmV2ZW50RGVmYXVsdCgpOwogICAgICAgIHRyeSB7"
    "CiAgICAgICAgICBhd2FpdCBhcGkoJy9hcGkvcmlzay1mbGFncycsIHsKICAgICAgICAgICAgbWV0aG9kOidQT1NUJywgaGVhZGVy"
    "czp7J0NvbnRlbnQtVHlwZSc6J2FwcGxpY2F0aW9uL2pzb24nfSwKICAgICAgICAgICAgYm9keTogSlNPTi5zdHJpbmdpZnkoeyB0"
    "aWNrZXI6IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdyZlRpY2tlcicpLnZhbHVlLCBmbGFnOiBkb2N1bWVudC5nZXRFbGVtZW50"
    "QnlJZCgncmZUeXBlJykudmFsdWUsIHJlYXNvbjogZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3JmUmVhc29uJykudmFsdWUsIGV4"
    "Y2x1ZGU6IHRydWUgfSksCiAgICAgICAgICB9KTsKICAgICAgICAgIGUudGFyZ2V0LnJlc2V0KCk7IHRvYXN0KCdDb3VudGVyIGZs"
    "YWdnZWQgJiBleGNsdWRlZCcpOyBhd2FpdCBsb2FkU2NyZWVuZXIoKTsgcmVuZGVyUmlzaygpOwogICAgICAgIH0gY2F0Y2ggKGVy"
    "cikgeyB0b2FzdChlcnIubWVzc2FnZSwgdHJ1ZSk7IH0KICAgICAgfTsKCiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdy"
    "ZWZyZXNoTmV3c0J0bicpLm9uY2xpY2sgPSBhc3luYyAoKSA9PiB7CiAgICAgICAgdG9hc3QoJ0ZldGNoaW5nIGxpdmUgWWFob28g"
    "aGVhZGxpbmVzLi4uJyk7CiAgICAgICAgdHJ5IHsgY29uc3QgciA9IGF3YWl0IGFwaSgnL2FwaS9uZXdzL3JlZnJlc2gnLCB7IG1l"
    "dGhvZDonUE9TVCcgfSk7IHJlbmRlck5ld3NJdGVtcyhyLml0ZW1zIHx8IFtdKTsgdG9hc3QoYEZldGNoZWQgJHtyLmNvdW50fSBo"
    "ZWFkbGluZXNgKTsgfQogICAgICAgIGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9CiAgICAgIH07Cgog"
    "ICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgncnVuTGVhcm5CdG4nKS5vbmNsaWNrID0gYXN5bmMgKCkgPT4gewogICAgICAg"
    "IHRyeSB7IGF3YWl0IGFwaSgnL2FwaS9sZWFybicsIHsgbWV0aG9kOidQT1NUJyB9KTsgdG9hc3QoJ0xlYXJuaW5nIGN5Y2xlIGxv"
    "Z2dlZCcpOyBsb2FkTGVhcm5pbmcoKTsgfQogICAgICAgIGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9"
    "CiAgICAgIH07CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdyb2xsYmFja0J0bicpLm9uY2xpY2sgPSBhc3luYyAoKSA9"
    "PiB7CiAgICAgICAgdHJ5IHsgYXdhaXQgYXBpKCcvYXBpL2xlYXJuaW5nL3JvbGxiYWNrJywgeyBtZXRob2Q6J1BPU1QnIH0pOyB0"
    "b2FzdCgnUm9sbGVkIGJhY2sgdG8gYmFzZWxpbmUnKTsgbG9hZExlYXJuaW5nKCk7IH0KICAgICAgICBjYXRjaCAoZXJyKSB7IHRv"
    "YXN0KGVyci5tZXNzYWdlLCB0cnVlKTsgfQogICAgICB9OwoKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnLnBzdHls"
    "ZS1idG4nKS5mb3JFYWNoKGIgPT4gYi5vbmNsaWNrID0gKCkgPT4geyBwZlN0eWxlID0gYi5kYXRhc2V0LnBzdHlsZTsgbG9hZFBv"
    "cnRmb2xpbygpOyB9KTsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3BmQ2FwSW4nKS5vbmNoYW5nZSA9IGUgPT4geyBw"
    "ZkNhcCA9IE1hdGgubWF4KDEwMDAsIE51bWJlcihlLnRhcmdldC52YWx1ZSl8fDEwMDAwKTsgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5"
    "SWQoJ3BmQ2FwU2xpZGUnKS52YWx1ZSA9IE1hdGgubWluKDEwMDAwMCwgcGZDYXApOyBsb2FkUG9ydGZvbGlvKCk7IH07CiAgICAg"
    "IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdwZkNhcFNsaWRlJykub25pbnB1dCA9IGUgPT4geyBwZkNhcCA9IE51bWJlcihlLnRh"
    "cmdldC52YWx1ZSl8fDEwMDAwOyBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgncGZDYXBJbicpLnZhbHVlID0gcGZDYXA7IH07CiAg"
    "ICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdwZkNhcFNsaWRlJykub25jaGFuZ2UgPSAoKSA9PiBsb2FkUG9ydGZvbGlvKCk7"
    "CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdwZkRlcGxveUJ0bicpLm9uY2xpY2sgPSBhc3luYyAoKSA9PiB7CiAgICAg"
    "ICAgdHJ5IHsgYXdhaXQgYXBpKCcvYXBpL3BhcGVyLXRyYWRlL2RlcGxveScsIHsgbWV0aG9kOidQT1NUJywgaGVhZGVyczp7J0Nv"
    "bnRlbnQtVHlwZSc6J2FwcGxpY2F0aW9uL2pzb24nfSwgYm9keTogSlNPTi5zdHJpbmdpZnkoe2NhcGl0YWw6cGZDYXAsIHN0eWxl"
    "OnBmU3R5bGUsIHNoYXJpYWg6c2hhcmlhaE9ubHl9KSB9KTsgdG9hc3QoJ1BhcGVyIHBvcnRmb2xpbyBkZXBsb3llZCB3aXRoIGZl"
    "ZXMnKTsgbG9hZFBvcnRmb2xpbygpOyB9CiAgICAgICAgY2F0Y2ggKGVycikgeyB0b2FzdChlcnIubWVzc2FnZSwgdHJ1ZSk7IH0K"
    "ICAgICAgfTsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3BmTXRtQnRuJykub25jbGljayA9IGFzeW5jICgpID0+IHsK"
    "ICAgICAgICB0cnkgeyBhd2FpdCBhcGkoJy9hcGkvcGFwZXItdHJhZGUvbXRtJywgeyBtZXRob2Q6J1BPU1QnIH0pOyB0b2FzdCgn"
    "TWFya2VkIHRvIHJlYWwgWWFob28gcHJpY2VzJyk7IGxvYWRQb3J0Zm9saW8oKTsgfQogICAgICAgIGNhdGNoIChlcnIpIHsgdG9h"
    "c3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9CiAgICAgIH07CgogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdTYXZlQnRu"
    "Jykub25jbGljayA9IGFzeW5jICgpID0+IHsKICAgICAgICB0cnkgewogICAgICAgICAgYXdhaXQgYXBpKCcvYXBpL3RlbGVncmFt"
    "L2NvbmZpZycsIHsKICAgICAgICAgICAgbWV0aG9kOidQT1NUJywgaGVhZGVyczp7J0NvbnRlbnQtVHlwZSc6J2FwcGxpY2F0aW9u"
    "L2pzb24nfSwKICAgICAgICAgICAgYm9keTogSlNPTi5zdHJpbmdpZnkoewogICAgICAgICAgICAgIGJvdF90b2tlbjogZG9jdW1l"
    "bnQuZ2V0RWxlbWVudEJ5SWQoJ3RnVG9rZW5JbicpLnZhbHVlLnRyaW0oKSwKICAgICAgICAgICAgICBjaGF0X2lkOiBkb2N1bWVu"
    "dC5nZXRFbGVtZW50QnlJZCgndGdDaGF0SW4nKS52YWx1ZS50cmltKCksCiAgICAgICAgICAgICAgZW5hYmxlZDogZG9jdW1lbnQu"
    "Z2V0RWxlbWVudEJ5SWQoJ3RnRW5hYmxlZCcpLmNoZWNrZWQsCiAgICAgICAgICAgICAgc2xvdHM6IHsgbW9ybmluZzogZG9jdW1l"
    "bnQuZ2V0RWxlbWVudEJ5SWQoJ3RnU2xvdE1vcm5pbmcnKS5jaGVja2VkLCBtaWRkYXk6IGRvY3VtZW50LmdldEVsZW1lbnRCeUlk"
    "KCd0Z1Nsb3RNaWRkYXknKS5jaGVja2VkLCBwb3N0OiBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdTbG90UG9zdCcpLmNoZWNr"
    "ZWQgfSwKICAgICAgICAgICAgICB0aW1lczogeyBtb3JuaW5nOiBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdUaW1lTW9ybmlu"
    "ZycpLnZhbHVlLCBtaWRkYXk6IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0Z1RpbWVNaWRkYXknKS52YWx1ZSwgcG9zdDogZG9j"
    "dW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnVGltZVBvc3QnKS52YWx1ZSB9LAogICAgICAgICAgICB9KSwKICAgICAgICAgIH0pOwog"
    "ICAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnVG9rZW5JbicpLnZhbHVlID0gJyc7IGRvY3VtZW50LmdldEVsZW1l"
    "bnRCeUlkKCd0Z0NoYXRJbicpLnZhbHVlID0gJyc7CiAgICAgICAgICB0b2FzdCgnVGVsZWdyYW0gc2V0dGluZ3Mgc2F2ZWQnKTsg"
    "bG9hZFNldHRpbmdzKCk7CiAgICAgICAgfSBjYXRjaCAoZXJyKSB7IHRvYXN0KGVyci5tZXNzYWdlLCB0cnVlKTsgfQogICAgICB9"
    "OwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdQcmV2aWV3QnRuJykub25jbGljayA9IGFzeW5jICgpID0+IHsKICAg"
    "ICAgICBjb25zdCBib3ggPSBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdQcmV2aWV3Qm94Jyk7CiAgICAgICAgdHJ5IHsgY29u"
    "c3QgciA9IGF3YWl0IGFwaSgnL2FwaS90ZWxlZ3JhbS9wcmV2aWV3P3Nsb3Q9bW9ybmluZycpOyBib3gudGV4dENvbnRlbnQgPSBy"
    "LnRleHQ7IGJveC5jbGFzc0xpc3QucmVtb3ZlKCdoaWRkZW4nKTsgfQogICAgICAgIGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1l"
    "c3NhZ2UsIHRydWUpOyB9CiAgICAgIH07CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0Z1Rlc3RCdG4nKS5vbmNsaWNr"
    "ID0gYXN5bmMgKCkgPT4gewogICAgICAgIHRyeSB7CiAgICAgICAgICBjb25zdCByID0gYXdhaXQgYXBpKCcvYXBpL3RlbGVncmFt"
    "L3Rlc3QnLCB7IG1ldGhvZDonUE9TVCcsIGhlYWRlcnM6eydDb250ZW50LVR5cGUnOidhcHBsaWNhdGlvbi9qc29uJ30sIGJvZHk6"
    "IEpTT04uc3RyaW5naWZ5KHtib3RfdG9rZW46ZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnVG9rZW5JbicpLnZhbHVlLnRyaW0o"
    "KSwgY2hhdF9pZDpkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdDaGF0SW4nKS52YWx1ZS50cmltKCl9KSB9KTsKICAgICAgICAg"
    "IHRvYXN0KHIub2sgPyAnVGVzdCBhbGVydCBzZW50IScgOiByLmRldGFpbCwgIXIub2spOwogICAgICAgIH0gY2F0Y2ggKGVycikg"
    "eyB0b2FzdChlcnIubWVzc2FnZSwgdHJ1ZSk7IH0KICAgICAgfTsKCiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzdFN5"
    "bmNQcmljZXNCdG4nKS5vbmNsaWNrID0gdHJpZ2dlckZ1bGxTeW5jOwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnc3RS"
    "ZXRyeUZhaWxlZEJ0bicpLm9uY2xpY2sgPSByZXRyeUZhaWxlZFN5bmM7CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdz"
    "eW5jQmFyUmV0cnlCdG4nKS5vbmNsaWNrID0gcmV0cnlGYWlsZWRTeW5jOwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgn"
    "YXV0b1N5bmNDaGsnKS5vbmNoYW5nZSA9IGFzeW5jIGUgPT4gewogICAgICAgIHRyeSB7CiAgICAgICAgICBjb25zdCByID0gYXdh"
    "aXQgYXBpKCcvYXBpL3N5bmMvYXV0bycsIHsgbWV0aG9kOidQT1NUJywgaGVhZGVyczp7J0NvbnRlbnQtVHlwZSc6J2FwcGxpY2F0"
    "aW9uL2pzb24nfSwgYm9keTogSlNPTi5zdHJpbmdpZnkoe2VuYWJsZWQ6IGUudGFyZ2V0LmNoZWNrZWR9KSB9KTsKICAgICAgICAg"
    "IHRvYXN0KHIuZW5hYmxlZCA/ICdBdXRvLVN5bmMgcmVzdW1lZCcgOiAnQXV0by1TeW5jIHBhdXNlZCcpOwogICAgICAgICAgdXBk"
    "YXRlU3luY0JhcihsYXN0U3luY09iaiwgbGFzdEZ1bmRPYmosIHIucXVldWUpOwogICAgICAgICAgaWYgKHIuZW5hYmxlZCkgcG9s"
    "bFN5bmMoKTsKICAgICAgICB9IGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9CiAgICAgIH07CiAgICAg"
    "IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzdFN5bmNGdW5kc0J0bicpLm9uY2xpY2sgPSBhc3luYyAoKSA9PiB7CiAgICAgICAg"
    "dHJ5IHsgYXdhaXQgYXBpKCcvYXBpL3N5bmMvZnVuZGFtZW50YWxzP2xpbWl0PTMwJm9ubHlfbWlzc2luZz10cnVlJywgeyBtZXRo"
    "b2Q6J1BPU1QnIH0pOyB0b2FzdCgnU3luY2luZyBmdW5kYW1lbnRhbHMgYmF0Y2ggKDMwKS4uLicpOyBwb2xsU3luYygpOyB9CiAg"
    "ICAgICAgY2F0Y2ggKGVycikgeyB0b2FzdChlcnIubWVzc2FnZSwgdHJ1ZSk7IH0KICAgICAgfTsKICAgICAgZG9jdW1lbnQuZ2V0"
    "RWxlbWVudEJ5SWQoJ2NzdlVwbG9hZEluJykub25jaGFuZ2UgPSBhc3luYyBlID0+IHsKICAgICAgICBjb25zdCBmID0gZS50YXJn"
    "ZXQuZmlsZXNbMF07IGlmICghZikgcmV0dXJuOwogICAgICAgIGNvbnN0IGZkID0gbmV3IEZvcm1EYXRhKCk7IGZkLmFwcGVuZCgn"
    "ZmlsZScsIGYpOwogICAgICAgIHRyeSB7IGNvbnN0IHIgPSBhd2FpdCBhcGkoJy9hcGkvdXBsb2FkLWNzdj9yZXBsYWNlPWZhbHNl"
    "JywgeyBtZXRob2Q6J1BPU1QnLCBib2R5OiBmZCB9KTsgdG9hc3QoYEltcG9ydGVkICR7ci5jb3VudH0gcm93c2ApOyBhd2FpdCBs"
    "b2FkU2NyZWVuZXIoKTsgfQogICAgICAgIGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9CiAgICAgICAg"
    "ZS50YXJnZXQudmFsdWUgPSAnJzsKICAgICAgfTsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2FkZFN0b2NrRm9ybScp"
    "Lm9uc3VibWl0ID0gYXN5bmMgZSA9PiB7CiAgICAgICAgZS5wcmV2ZW50RGVmYXVsdCgpOwogICAgICAgIHRyeSB7CiAgICAgICAg"
    "ICBhd2FpdCBhcGkoJy9hcGkvc3RvY2tzJywgeyBtZXRob2Q6J1BPU1QnLCBoZWFkZXJzOnsnQ29udGVudC1UeXBlJzonYXBwbGlj"
    "YXRpb24vanNvbid9LCBib2R5OiBKU09OLnN0cmluZ2lmeSh7IHRpY2tlcjpkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYXNUaWNr"
    "ZXInKS52YWx1ZSwgY29kZTpkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYXNDb2RlJykudmFsdWUsIGNhdGVnb3J5OmRvY3VtZW50"
    "LmdldEVsZW1lbnRCeUlkKCdhc0NhdCcpLnZhbHVlLCBuYW1lOmRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdhc05hbWUnKS52YWx1"
    "ZSwgc2hhcmlhaDpkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYXNTaGFyaWFoJykuY2hlY2tlZCB9KSB9KTsKICAgICAgICAgIGUu"
    "dGFyZ2V0LnJlc2V0KCk7IHRvYXN0KCdDb3VudGVyIGFkZGVkJyk7IGxvYWRTY3JlZW5lcigpOwogICAgICAgIH0gY2F0Y2ggKGVy"
    "cikgeyB0b2FzdChlcnIubWVzc2FnZSwgdHJ1ZSk7IH0KICAgICAgfTsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3Jl"
    "c2V0RGJCdG4nKS5vbmNsaWNrID0gYXN5bmMgKCkgPT4gewogICAgICAgIGlmICghY29uZmlybSgnUmVzZXQgU1FMaXRlIGRhdGFi"
    "YXNlIHRvIGNsZWFuIHNlZWQgbWV0YWRhdGEgKHJlbW92ZXMgY2FjaGVkIHF1b3Rlcy90cmFkZXMpPycpKSByZXR1cm47CiAgICAg"
    "ICAgYXdhaXQgYXBpKCcvYXBpL3Jlc2V0JywgeyBtZXRob2Q6J1BPU1QnIH0pOyB0b2FzdCgnRGF0YWJhc2UgcmVzZXQnKTsgYXdh"
    "aXQgbG9hZFNjcmVlbmVyKCk7IGxvYWRTZXR0aW5ncygpOwogICAgICB9OwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgn"
    "c2F2ZVRoQnRuJykub25jbGljayA9IGFzeW5jICgpID0+IHsKICAgICAgICB0cnkgewogICAgICAgICAgYXdhaXQgYXBpKCcvYXBp"
    "L3Jpc2stdGhyZXNob2xkcycsIHsgbWV0aG9kOidQT1NUJywgaGVhZGVyczp7J0NvbnRlbnQtVHlwZSc6J2FwcGxpY2F0aW9uL2pz"
    "b24nfSwgYm9keTogSlNPTi5zdHJpbmdpZnkoeyBtaW5fcHJpY2Vfcm06ZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RoTWluUCcp"
    "LnZhbHVlLCBtaW5fYWR0dl9ybTpkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGhNaW5BZHR2JykudmFsdWUsIG1heF81MndfZHJh"
    "d2Rvd25fcGN0OmRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0aE1heERkJykudmFsdWUsIG1heF9kYWlseV9kcm9wX3BjdDpkb2N1"
    "bWVudC5nZXRFbGVtZW50QnlJZCgndGhNYXhEcm9wJykudmFsdWUsIHJzaV9vdmVyc29sZF9ibG9jazpkb2N1bWVudC5nZXRFbGVt"
    "ZW50QnlJZCgndGhSc2lMbycpLnZhbHVlLCByc2lfb3ZlcmJvdWdodF9ibG9jazpkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGhS"
    "c2lIaScpLnZhbHVlIH0pIH0pOwogICAgICAgICAgdG9hc3QoJ1Jpc2sgdGhyZXNob2xkcyBzYXZlZCcpOyBhd2FpdCBsb2FkU2Ny"
    "ZWVuZXIoKTsKICAgICAgICB9IGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9CiAgICAgIH07CgogICAg"
    "ICBsb2FkU2NyZWVuZXIoKTsKICAgIH0pOwogIDwvc2NyaXB0Pgo8L2JvZHk+CjwvaHRtbD4K"
).decode("utf-8")



# ==============================================================================
# SECTION: DB
# ==============================================================================

_LOCK = threading.RLock()


def _connect(db_path=None) -> sqlite3.Connection:
    path = str(db_path or DB_PATH)
    conn = sqlite3.connect(path, timeout=30.0, isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    conn.execute("PRAGMA busy_timeout=15000;")
    return conn


@contextmanager
def tx(immediate: bool = False):
    with _LOCK:
        conn = _connect()
        try:
            conn.execute("BEGIN IMMEDIATE;" if immediate else "BEGIN;")
            yield conn
            if conn.in_transaction:
                conn.execute("COMMIT;")
        except Exception:
            try:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
            except Exception:
                pass
            raise
        finally:
            conn.close()


def query_all(sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    with _LOCK:
        conn = _connect()
        try:
            rows = conn.execute(sql, params).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()


def query_one(sql: str, params: tuple = ()) -> dict[str, Any] | None:
    with _LOCK:
        conn = _connect()
        try:
            row = conn.execute(sql, params).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()


def init_db(seed_universe: bool = True) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with _LOCK:
        schema_conn = _connect()
        try:
            schema_conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value_json TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS stocks (
                ticker TEXT PRIMARY KEY,
                code TEXT NOT NULL DEFAULT '',
                name TEXT NOT NULL,
                category TEXT NOT NULL DEFAULT 'Main',
                style_group TEXT NOT NULL DEFAULT 'Value',
                shariah INTEGER NOT NULL DEFAULT 0,
                domain TEXT NOT NULL DEFAULT '',
                logo TEXT NOT NULL DEFAULT 'KL',
                bg TEXT NOT NULL DEFAULT '#334155',
                fg TEXT NOT NULL DEFAULT '#FFFFFF',
                price REAL,
                change_pct REAL,
                high_52w REAL,
                low_52w REAL,
                drawdown_52w_pct REAL,
                ema20 REAL,
                ema50 REAL,
                rsi14 INTEGER,
                adtv_rm REAL,
                pe REAL,
                pb REAL,
                div_yield_pct REAL,
                fair_low REAL,
                fair_high REAL,
                fair_value_source TEXT NOT NULL DEFAULT 'none',
                spark_json TEXT NOT NULL DEFAULT '[]',
                price_source TEXT NOT NULL DEFAULT 'none',
                price_updated_at TEXT,
                meta_source TEXT NOT NULL DEFAULT 'directory',
                note TEXT NOT NULL DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS fundamentals (
                ticker TEXT PRIMARY KEY,
                yahoo_symbol TEXT NOT NULL DEFAULT '',
                sector_model TEXT NOT NULL DEFAULT 'GENERAL',
                sector TEXT NOT NULL DEFAULT '',
                industry TEXT NOT NULL DEFAULT '',
                summary TEXT NOT NULL DEFAULT '',
                raw_json TEXT NOT NULL DEFAULT '{}',
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS qr_extracts (
                ticker TEXT PRIMARY KEY,
                filename TEXT NOT NULL,
                pages_read INTEGER NOT NULL DEFAULT 0,
                total_pages INTEGER NOT NULL DEFAULT 0,
                extract_json TEXT NOT NULL DEFAULT '{}',
                red_flags_json TEXT NOT NULL DEFAULT '[]',
                uploaded_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS manual_risk_flags (
                ticker TEXT PRIMARY KEY,
                flag TEXT NOT NULL,
                exclude INTEGER NOT NULL DEFAULT 1,
                reason TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS alert_claims (
                claim_date TEXT NOT NULL,
                slot TEXT NOT NULL,
                status TEXT NOT NULL,
                retries INTEGER NOT NULL DEFAULT 0,
                detail TEXT NOT NULL DEFAULT '',
                claimed_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (claim_date, slot)
            );

            CREATE TABLE IF NOT EXISTS eval_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ticker TEXT NOT NULL,
                snap_date TEXT NOT NULL,
                logged_at TEXT NOT NULL,
                entry_price REAL NOT NULL,
                category TEXT NOT NULL DEFAULT 'Other',
                sector_model TEXT NOT NULL DEFAULT 'GENERAL',
                quality_score REAL,
                cashflow_score REAL,
                valuation_score REAL,
                trend_score REAL,
                timing_score REAL,
                data_confidence TEXT NOT NULL DEFAULT 'INSUFFICIENT',
                risk_blocked INTEGER NOT NULL DEFAULT 0,
                verdict TEXT NOT NULL DEFAULT '',
                klci_entry REAL,
                matured INTEGER NOT NULL DEFAULT 0,
                exit_price REAL,
                forward_ret_pct REAL,
                klci_ret_pct REAL,
                matured_at TEXT,
                UNIQUE (ticker, snap_date)
            );

            CREATE TABLE IF NOT EXISTS paper_account (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                capital_rm REAL NOT NULL DEFAULT 10000.0,
                cash_rm REAL NOT NULL DEFAULT 10000.0,
                total_fees_rm REAL NOT NULL DEFAULT 0.0,
                style TEXT NOT NULL DEFAULT 'balanced',
                shariah_only INTEGER NOT NULL DEFAULT 0,
                deployed_at TEXT
            );

            CREATE TABLE IF NOT EXISTS paper_positions (
                ticker TEXT PRIMARY KEY,
                lots INTEGER NOT NULL,
                avg_price REAL NOT NULL,
                curr_price REAL NOT NULL,
                entry_fees_rm REAL NOT NULL DEFAULT 0.0,
                shariah INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS closed_trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ticker TEXT NOT NULL,
                category TEXT NOT NULL DEFAULT 'Other',
                lots INTEGER NOT NULL,
                entry_price REAL NOT NULL,
                exit_price REAL NOT NULL,
                gross_pnl_rm REAL NOT NULL,
                fees_rm REAL NOT NULL,
                net_pnl_rm REAL NOT NULL,
                net_ret_pct REAL NOT NULL,
                reason TEXT NOT NULL DEFAULT 'manual_sell',
                closed_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS equity_curve (
                snap_date TEXT PRIMARY KEY,
                equity_rm REAL NOT NULL,
                cash_rm REAL NOT NULL,
                market_val_rm REAL NOT NULL,
                klci_price REAL,
                recorded_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS learning_audit (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ran_at TEXT NOT NULL,
                trigger TEXT NOT NULL,
                mode TEXT NOT NULL,
                source TEXT NOT NULL,
                samples INTEGER NOT NULL,
                guard TEXT NOT NULL,
                win_rate REAL,
                avg_ret REAL,
                klci_ret REAL,
                alpha_pct REAL,
                max_dd_pct REAL,
                note TEXT NOT NULL DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS news_cache (
                id TEXT PRIMARY KEY,
                ticker TEXT NOT NULL,
                title TEXT NOT NULL,
                publisher TEXT NOT NULL DEFAULT '',
                link TEXT NOT NULL DEFAULT '',
                published_at TEXT NOT NULL DEFAULT '',
                fetched_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS watchlist (
                ticker TEXT PRIMARY KEY,
                added_at TEXT NOT NULL
            );
            """
            )
        finally:
            schema_conn.close()

    # Safe schema migrations for existing v3.0.x SQLite volumes (never wipes data!)
    with tx(immediate=True) as conn:
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(stocks)").fetchall()}
        migrations = [
            ("price_attempted_at", "TEXT"),
            ("price_fail_count", "INTEGER NOT NULL DEFAULT 0"),
            ("fund_attempted_at", "TEXT"),
            ("fund_fail_count", "INTEGER NOT NULL DEFAULT 0"),
        ]
        for col_name, col_def in migrations:
            if col_name not in cols:
                conn.execute(f"ALTER TABLE stocks ADD COLUMN {col_name} {col_def}")
        # Backfill numeric-only avatars (e.g. '00') into readable company initials
        num_logos = conn.execute("SELECT ticker, name, logo FROM stocks").fetchall()
        for r in num_logos:
            lg = str(r["logo"] or "")
            if lg.isdigit() or len(lg) < 2:
                new_lg = _smart_logo(r["ticker"], r["name"])
                if new_lg != lg:
                    conn.execute("UPDATE stocks SET logo = ? WHERE ticker = ?", (new_lg, r["ticker"]))
        # One-time v3.0.3 recovery: un-quarantine counters falsely hit by v3.0.2 yf.download burst misses
        mig_303 = conn.execute("SELECT 1 FROM settings WHERE key = '_migrated_v303_reset_cooldown'").fetchone()
        if not mig_303:
            conn.execute("UPDATE stocks SET price_fail_count = 0, price_attempted_at = NULL WHERE price IS NULL OR price <= 0")
            conn.execute(
                "UPDATE stocks SET fund_fail_count = 0, fund_attempted_at = NULL "
                "WHERE NOT EXISTS (SELECT 1 FROM fundamentals f WHERE f.ticker = stocks.ticker)"
            )
            conn.execute(
                "INSERT INTO settings (key, value_json, updated_at) VALUES ('_migrated_v303_reset_cooldown', 'true', ?)",
                (now_myt_str(),),
            )

    with tx(immediate=True) as conn:
        # Ensure singleton paper account row
        conn.execute(
            "INSERT OR IGNORE INTO paper_account (id, capital_rm, cash_rm, total_fees_rm, style, shariah_only) "
            "VALUES (1, 10000.0, 10000.0, 0.0, 'balanced', 0)"
        )

        # Seed default settings if missing
        now = now_myt_str()
        defaults = {
            "telegram": DEFAULT_TG_SETTINGS,
            "risk_thresholds": DEFAULT_RISK_THRESHOLDS,
            "fee_config": DEFAULT_FEE_CONFIG,
            "benchmark": {"symbol": "^KLSE", "name": "FBM KLCI", "price": None, "ret30d": None, "updated_at": None},
            "sync_state": {"running": False, "cursor": 0, "batch_end": 0, "updated": 0, "total": 0, "last_at": None, "last_error": None},
            "auto_sync_enabled": True,
            "model_baseline": {
                "weights": [
                    {"key": "quality", "label": "Business Quality (ROIC/ROE)", "weight": 30, "delta": 0.0},
                    {"key": "cashflow", "label": "Cash Flow & Resilience", "weight": 22, "delta": 0.0},
                    {"key": "valuation", "label": "Valuation (Real FV / P/B)", "weight": 20, "delta": 0.0},
                    {"key": "trend", "label": "EMA Trend", "weight": 15, "delta": 0.0},
                    {"key": "timing", "label": "RSI 14 Timing", "weight": 13, "delta": 0.0},
                ],
                "mode": "COLLECT_ONLY",
            },
            "model_state": {
                "mode": "COLLECT_ONLY",
                "win_rate": None,
                "avg_ret": None,
                "evaluated": 0,
                "snapshots_total": 0,
                "matured_count": 0,
                "min_samples": MIN_LEARNING_SAMPLES,
                "klci_ret_30d": None,
                "alpha_vs_klci": None,
                "max_drawdown": None,
                "last_cycle": None,
                "source_used": "none",
                "cat_accuracy": [],
                "weights": [
                    {"key": "quality", "label": "Business Quality (ROIC/ROE)", "weight": 30, "delta": 0.0},
                    {"key": "cashflow", "label": "Cash Flow & Resilience", "weight": 22, "delta": 0.0},
                    {"key": "valuation", "label": "Valuation (Real FV / P/B)", "weight": 20, "delta": 0.0},
                    {"key": "trend", "label": "EMA Trend", "weight": 15, "delta": 0.0},
                    {"key": "timing", "label": "RSI 14 Timing", "weight": 13, "delta": 0.0},
                ],
            },
        }
        for k, v in defaults.items():
            conn.execute(
                "INSERT OR IGNORE INTO settings (key, value_json, updated_at) VALUES (?, ?, ?)",
                (k, json.dumps(v), now),
            )

        # Seed manual risk flags once (track seeded marker so user removals stick)
        seeded_rf = conn.execute("SELECT 1 FROM settings WHERE key = '_seeded_risk_flags'").fetchone()
        if not seeded_rf:
            for tk, info in DEFAULT_MANUAL_RISK_FLAGS.items():
                conn.execute(
                    "INSERT OR IGNORE INTO manual_risk_flags (ticker, flag, exclude, reason, updated_at) VALUES (?, ?, ?, ?, ?)",
                    (tk, info["flag"], 1 if info["exclude"] else 0, info["reason"], now),
                )
            conn.execute(
                "INSERT INTO settings (key, value_json, updated_at) VALUES ('_seeded_risk_flags', 'true', ?)",
                (now,),
            )

        # Seed metadata-only Bursa core universe ONLY if stocks table is empty
        if seed_universe:
            cnt = conn.execute("SELECT COUNT(*) AS c FROM stocks").fetchone()["c"]
            if cnt == 0:
                for code, sym, name, cat, sh, domain in BURSA_CORE_DIRECTORY:
                    ticker = f"{sym}.KL".upper()
                    bg, fg = SECTOR_COLORS.get(cat, ("#334155", "#FFFFFF"))
                    style_grp = _infer_style_meta(cat, ticker)
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO stocks
                        (ticker, code, name, category, style_group, shariah, domain, logo, bg, fg, meta_source)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'directory')
                        """,
                        (ticker, code, name, cat, style_grp, 1 if sh else 0, domain, sym[:2].upper(), bg, fg),
                    )


def _smart_logo(ticker_sym: str, name: str = "") -> str:
    """Derive readable 2-letter avatar; avoid '00' for 4-digit Bursa numeric tickers."""
    base = re.sub(r"\.KL$", "", str(ticker_sym or "").upper()).strip()
    if base and not base.isdigit():
        letters = re.sub(r"[^A-Z0-9]", "", base)
        if len(letters) >= 2:
            return letters[:2]
    # Build from company name (skip generic suffixes like BERHAD/BHD/HOLDINGS)
    clean_n = re.sub(r"[^A-Za-z\s]", " ", str(name or "").upper())
    skip = {"BERHAD", "BHD", "HOLDINGS", "HOLDING", "GROUP", "MALAYSIA", "MALAYSIAN", "SDN", "THE", "OF", "AND", "TBK", "LTD", "INC"}
    words = [w for w in clean_n.split() if w and w not in skip]
    if len(words) >= 2:
        return (words[0][0] + words[1][0]).upper()
    if words:
        return words[0][:2].upper()
    return (base[:2] or "KL").upper()


def _infer_style_meta(category: str, ticker: str, div_yield: float | None = None, pe: float | None = None) -> str:
    c = (category or "").lower()
    t = (ticker or "").upper()
    if "etf" in c or "ETF" in t or "reit" in c:
        return "ETF/REIT"
    if any(k in c for k in ("plantation", "energy", "commodity", "oil", "gas", "metal", "mining")):
        return "Commodity"
    if any(k in c for k in ("utilities", "healthcare", "consumer")):
        return "Defensive"
    if any(k in c for k in ("tech", "telco")) or (pe is not None and pe > 22 and (div_yield or 0) < 3.5):
        return "Growth"
    if div_yield is not None and div_yield >= 4.5:
        return "Dividend"
    return "Value"


def get_setting(key: str, default: Any = None) -> Any:
    row = query_one("SELECT value_json FROM settings WHERE key = ?", (key,))
    if not row:
        return default
    try:
        return json.loads(row["value_json"])
    except Exception:
        return default


def set_setting(key: str, value: Any) -> None:
    with tx(immediate=True) as conn:
        conn.execute(
            "INSERT INTO settings (key, value_json, updated_at) VALUES (?, ?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at",
            (key, json.dumps(value), now_myt_str()),
        )


def get_manual_risk_flags() -> dict[str, dict[str, Any]]:
    rows = query_all("SELECT ticker, flag, exclude, reason, updated_at FROM manual_risk_flags ORDER BY ticker")
    return {
        r["ticker"]: {
            "ticker": r["ticker"],
            "flag": r["flag"],
            "exclude": bool(r["exclude"]),
            "reason": r["reason"],
            "updatedAt": r["updated_at"],
        }
        for r in rows
    }


def upsert_manual_risk_flag(ticker: str, flag: str, reason: str, exclude: bool = True) -> None:
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    with tx(immediate=True) as conn:
        conn.execute(
            "INSERT INTO manual_risk_flags (ticker, flag, exclude, reason, updated_at) VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(ticker) DO UPDATE SET flag = excluded.flag, exclude = excluded.exclude, "
            "reason = excluded.reason, updated_at = excluded.updated_at",
            (tk, flag.strip().upper() or "MANUAL", 1 if exclude else 0, reason.strip(), now_myt_str()),
        )


def delete_manual_risk_flag(ticker: str) -> None:
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    with tx(immediate=True) as conn:
        conn.execute("DELETE FROM manual_risk_flags WHERE ticker = ?", (tk,))


def claim_alert_slot(claim_date: str, slot: str, max_retries: int = 2) -> bool:
    """
    Atomically claim (claim_date, slot) BEFORE sending Telegram.
    Returns True ONLY for the single caller allowed to send.
    Eliminates duplicate sends across overlap deploys, multiple workers, or external crons.
    """
    now = now_myt_str()
    with tx(immediate=True) as conn:
        cur = conn.execute(
            "INSERT OR IGNORE INTO alert_claims (claim_date, slot, status, retries, detail, claimed_at, updated_at) "
            "VALUES (?, ?, 'sending', 0, '', ?, ?)",
            (claim_date, slot, now, now),
        )
        if cur.rowcount == 1:
            return True
        # Allow retry ONLY if previous attempt explicitly failed and hasn't exhausted max_retries
        cur2 = conn.execute(
            "UPDATE alert_claims SET status = 'sending', retries = retries + 1, updated_at = ? "
            "WHERE claim_date = ? AND slot = ? AND status = 'failed' AND retries < ?",
            (now, claim_date, slot, max_retries),
        )
        return cur2.rowcount == 1


def finish_alert_claim(claim_date: str, slot: str, sent: bool, detail: str) -> None:
    status = "sent" if sent else "failed"
    with tx(immediate=True) as conn:
        conn.execute(
            "UPDATE alert_claims SET status = ?, detail = ?, updated_at = ? WHERE claim_date = ? AND slot = ?",
            (status, str(detail)[:300], now_myt_str(), claim_date, slot),
        )


def list_alert_claims(limit: int = 20) -> list[dict[str, Any]]:
    return query_all(
        "SELECT claim_date, slot, status, retries, detail, claimed_at, updated_at "
        "FROM alert_claims ORDER BY claimed_at DESC, claim_date DESC LIMIT ?",
        (int(limit),),
    )


def reset_database_to_defaults() -> None:
    with tx(immediate=True) as conn:
        for tbl in (
            "stocks", "fundamentals", "qr_extracts", "manual_risk_flags",
            "eval_snapshots", "paper_positions", "closed_trades",
            "equity_curve", "learning_audit", "news_cache", "watchlist",
        ):
            conn.execute(f"DELETE FROM {tbl}")
        conn.execute("DELETE FROM settings WHERE key IN ('_seeded_risk_flags', 'model_state', 'model_baseline', 'benchmark', 'sync_state')")
        conn.execute(
            "UPDATE paper_account SET capital_rm = 10000.0, cash_rm = 10000.0, total_fees_rm = 0.0, "
            "style = 'balanced', shariah_only = 0, deployed_at = NULL WHERE id = 1"
        )
    init_db(seed_universe=True)


# ==============================================================================
# SECTION: RISK_GATE
# ==============================================================================

# Critical Bursa Malaysia distress / legal / default keywords for raw QR PDF scanning
QR_RED_FLAG_PATTERNS: list[tuple[str, str]] = [
    ("PN17_GN3", r"\b(?:pn\s*17|gn\s*3|practice\s+note\s+17|guidance\s+note\s+3)\b"),
    ("EVENT_OF_DEFAULT", r"\b(?:event(?:s)?\s+of\s+default|default\s+in\s+payment|cross[-\s]default|sukuk\s+default|missed\s+payment)\b"),
    ("UNPAID_DIVIDEND", r"\b(?:unpaid\s+dividend|overdue\s+dividend|dividend.{0,30}(?:remain(?:s|ed)?\s+unpaid|overdue|failed\s+to\s+pay))\b"),
    ("GOING_CONCERN", r"\b(?:material\s+uncertainty.{0,35}going\s+concern|going\s+concern\s+(?:doubt|uncertainty|issue)|disclaimer\s+of\s+opinion|adverse\s+opinion)\b"),
    ("LITIGATION", r"\b(?:material\s+litigation|winding[-\s]up\s+petition|injunction|receivership|judicial\s+management|sued\s+by\s+bursa|lawsuit.{0,30}(?:filed|served))\b"),
    ("TRADING_SUSPENSION", r"\b(?:suspension\s+of\s+trading|suspended\s+from\s+trading)\b"),
]

_NEGATION_RE = re.compile(
    r"\b(?:no|not|nil|none|neither|free\s+of|without|no\s+material|does\s+not\s+trigger|not\s+triggered|no\s+pending|no\s+instance(?:s)?\s+of)\b",
    re.I,
)


def scan_qr_red_flags(compact_text: str) -> list[dict[str, str]]:
    """Scan compact extracted QR PDF text for critical distress flags with simple negation guard."""
    hits: list[dict[str, str]] = []
    seen_codes: set[str] = set()
    for code, pat in QR_RED_FLAG_PATTERNS:
        for m in re.finditer(pat, compact_text, flags=re.I):
            lookback = compact_text[max(0, m.start() - 42):m.start()]
            # Skip obvious negations like "no material litigation" or "not classified as PN17"
            if _NEGATION_RE.search(lookback[-32:]):
                continue
            if code in seen_codes:
                continue
            seen_codes.add(code)
            s_idx = max(0, m.start() - 35)
            e_idx = min(len(compact_text), m.end() + 105)
            hits.append({
                "code": code,
                "snippet": compact_text[s_idx:e_idx].strip(),
            })
    return hits


def evaluate_risk_gate(
    stock: dict[str, Any],
    fund: dict[str, Any] | None,
    qr_red_flags: list[dict[str, str]] | None,
    manual_flags: dict[str, dict[str, Any]],
    thresholds: dict[str, Any],
) -> dict[str, Any]:
    """
    Fail-closed unified Risk Gate used across Screener, Top Radar, Portfolio Builder, Paper Trade, and Telegram.
    Returns level: 'OK' | 'WATCH' | 'BLOCKED' and full per-rule audit list.
    """
    tk = str(stock.get("ticker") or "").upper()
    code_s = str(stock.get("code") or "").strip().upper()
    price = stock.get("price")
    change_pct = stock.get("change_pct")
    dd_52w = stock.get("drawdown_52w_pct")
    rsi = stock.get("rsi14")
    adtv = stock.get("adtv_rm")

    min_price = float(thresholds.get("min_price_rm", 0.20))
    min_adtv = float(thresholds.get("min_adtv_rm", 500_000.0))
    max_dd = float(thresholds.get("max_52w_drawdown_pct", 45.0))
    watch_dd = float(thresholds.get("watch_52w_drawdown_pct", 30.0))
    max_drop = float(thresholds.get("max_daily_drop_pct", 8.0))
    rsi_lo = int(thresholds.get("rsi_oversold_block", 25))
    rsi_hi = int(thresholds.get("rsi_overbought_block", 78))

    checks: list[dict[str, str]] = []
    block_flags: list[str] = []
    watch_flags: list[str] = []
    reasons: list[str] = []

    # 1. Manual / Governance Blacklist (match ticker OR 4-digit Bursa code)
    mf = manual_flags.get(tk) or (manual_flags.get(f"{code_s}.KL") if code_s else None)
    if mf and mf.get("exclude"):
        flag_name = f"MANUAL:{mf.get('flag', 'RISK')}"
        block_flags.append(flag_name)
        msg = mf.get("reason") or f"Manually flagged ({mf.get('flag', 'RISK')})."
        reasons.append(msg)
        checks.append({"rule": "Manual Blacklist", "status": "BLOCKED", "detail": msg})
    elif mf:
        watch_flags.append(f"MANUAL:{mf.get('flag', 'WATCH')}")
        checks.append({"rule": "Manual Watch", "status": "WATCH", "detail": mf.get("reason") or "Watched manually."})
    else:
        checks.append({"rule": "Manual Blacklist", "status": "PASS", "detail": "No manual exclusion."})

    # 2. QR PDF Red-Flag Scan
    qr_flags = qr_red_flags or []
    if qr_flags:
        codes = ", ".join(x.get("code", "FLAG") for x in qr_flags[:4])
        block_flags.append("QR_RED_FLAG")
        msg = f"QR PDF flagged: {codes}."
        reasons.append(msg)
        checks.append({"rule": "QR PDF Red Flags", "status": "BLOCKED", "detail": msg})
    else:
        checks.append({"rule": "QR PDF Red Flags", "status": "PASS", "detail": "No distress keyword detected (or no QR uploaded)."})

    # 3. Price Sync & Penny Floor (fail-closed)
    if price is None or float(price) <= 0:
        block_flags.append("UNPRICED")
        reasons.append("No live Yahoo price synced yet.")
        checks.append({"rule": "Live Price", "status": "BLOCKED", "detail": "Not synced from Yahoo Finance."})
    elif float(price) < min_price:
        block_flags.append("PENNY_RISK")
        msg = f"Price RM{float(price):.3f} below RM{min_price:.2f} floor."
        reasons.append(msg)
        checks.append({"rule": "Price Floor", "status": "BLOCKED", "detail": msg})
    else:
        checks.append({"rule": "Price Floor", "status": "PASS", "detail": f"RM{float(price):.2f} >= RM{min_price:.2f}."})

    # 4. 52-Week Drawdown Gate (catches slow-motion collapses like RM0.91 -> RM0.45 early!)
    if dd_52w is None:
        watch_flags.append("NO_52W_DATA")
        checks.append({"rule": "52W Drawdown", "status": "WATCH", "detail": "52-week history not yet synced."})
    elif float(dd_52w) >= max_dd:
        block_flags.append("DRAWDOWN_52W")
        msg = f"Down {float(dd_52w):.1f}% from 52W high (>= {max_dd:.0f}% block)."
        reasons.append(msg)
        checks.append({"rule": "52W Drawdown", "status": "BLOCKED", "detail": msg})
    elif float(dd_52w) >= watch_dd:
        watch_flags.append("DEEP_PULLBACK")
        checks.append({"rule": "52W Drawdown", "status": "WATCH", "detail": f"Down {float(dd_52w):.1f}% from 52W high (>= {watch_dd:.0f}% watch)."})
    else:
        checks.append({"rule": "52W Drawdown", "status": "PASS", "detail": f"Down {float(dd_52w):.1f}% from 52W high."})

    # 5. Falling-Knife Daily Shock
    if change_pct is not None and float(change_pct) <= -max_drop:
        block_flags.append("FALLING_KNIFE")
        msg = f"Sharp daily drop {float(change_pct):.1f}% (<= -{max_drop:.0f}%)."
        reasons.append(msg)
        checks.append({"rule": "Daily Shock", "status": "BLOCKED", "detail": msg})
    elif change_pct is not None:
        checks.append({"rule": "Daily Shock", "status": "PASS", "detail": f"Daily move {float(change_pct):+.1f}%."})

    # 6. RSI Extremes (both collapse < 25 and blow-off >= 78 now enforced!)
    if rsi is None:
        checks.append({"rule": "RSI 14 Band", "status": "WATCH", "detail": "RSI not synced."})
    elif int(rsi) <= rsi_lo:
        block_flags.append("RSI_COLLAPSE")
        msg = f"Extreme weak RSI {int(rsi)} (<= {rsi_lo} collapse guard)."
        reasons.append(msg)
        checks.append({"rule": "RSI 14 Band", "status": "BLOCKED", "detail": msg})
    elif int(rsi) >= rsi_hi:
        block_flags.append("RSI_OVERBOUGHT")
        msg = f"Extreme overbought RSI {int(rsi)} (>= {rsi_hi} overheat guard)."
        reasons.append(msg)
        checks.append({"rule": "RSI 14 Band", "status": "BLOCKED", "detail": msg})
    else:
        checks.append({"rule": "RSI 14 Band", "status": "PASS", "detail": f"RSI {int(rsi)} within {rsi_lo + 1}–{rsi_hi - 1}."})

    # 7. Liquidity ADTV (STRICT FAIL-CLOSED: missing volume is BLOCKED!)
    if adtv is None or float(adtv) <= 0:
        block_flags.append("NO_LIQUIDITY_DATA")
        msg = "No ADTV volume data available (fail-closed)."
        reasons.append(msg)
        checks.append({"rule": "Liquidity (ADTV)", "status": "BLOCKED", "detail": msg})
    elif float(adtv) < min_adtv:
        block_flags.append("LOW_LIQUIDITY")
        msg = f"ADTV RM{float(adtv):,.0f} < RM{min_adtv:,.0f}."
        reasons.append(msg)
        checks.append({"rule": "Liquidity (ADTV)", "status": "BLOCKED", "detail": msg})
    else:
        checks.append({"rule": "Liquidity (ADTV)", "status": "PASS", "detail": f"ADTV RM{float(adtv):,.0f}."})

    # 8. Fundamental Confidence & Balance-Sheet Distress
    pil = (fund or {}).get("pillars") or {}
    conf = str(pil.get("dataConfidence") or "INSUFFICIENT").upper()
    sector_model = str(pil.get("sectorModel") or (fund or {}).get("sector_model") or "GENERAL")
    raw_f = (fund or {}).get("raw") or {}

    if conf == "INSUFFICIENT":
        block_flags.append("INSUFFICIENT_DATA")
        msg = "Fundamental statements incomplete / not fetched."
        reasons.append(msg)
        checks.append({"rule": "Data Confidence", "status": "BLOCKED", "detail": msg})
    elif conf == "PARTIAL":
        watch_flags.append("PARTIAL_DATA")
        checks.append({"rule": "Data Confidence", "status": "WATCH", "detail": "Partial fundamental coverage."})
    else:
        checks.append({"rule": "Data Confidence", "status": "PASS", "detail": "HIGH confidence statements."})

    if sector_model not in ("BANK", "REIT", "ETF"):
        if raw_f.get("stress30Pass") is False:
            block_flags.append("DEBT_STRESS_FAIL")
            msg = "Fails -30% EBIT interest-coverage stress test."
            reasons.append(msg)
            checks.append({"rule": "Debt Stress (-30% EBIT)", "status": "BLOCKED", "detail": msg})
        elif raw_f.get("stress30Pass") is True:
            checks.append({"rule": "Debt Stress (-30% EBIT)", "status": "PASS", "detail": f"Int. Cov {raw_f.get('interestCoverage', '—')}."})

        cfo_n = raw_f.get("cfoTotalNum")
        ni_n = raw_f.get("niTotalNum")
        if cfo_n is not None and ni_n is not None and cfo_n <= 0 and ni_n <= 0:
            block_flags.append("CASH_BURN")
            msg = "Cumulative Net Income & Operating Cash Flow both negative."
            reasons.append(msg)
            checks.append({"rule": "Cash Burn Check", "status": "BLOCKED", "detail": msg})

        if raw_f.get("receivablesAlert"):
            watch_flags.append("RECEIVABLES_SPIKE")
            checks.append({
                "rule": "Receivables Forensic",
                "status": "WATCH",
                "detail": f"Receivables grew {raw_f.get('receivablesGrowth', 'fast')} vs revenue.",
            })

    if block_flags:
        level = "BLOCKED"
        blocked = True
    elif watch_flags:
        level = "WATCH"
        blocked = False
    else:
        level = "OK"
        blocked = False

    return {
        "blocked": blocked,
        "level": level,
        "flags": block_flags + watch_flags,
        "blockFlags": block_flags,
        "watchFlags": watch_flags,
        "reasons": reasons,
        "primaryReason": reasons[0] if reasons else ("Watch flags active" if watch_flags else "Passes all gates"),
        "checks": checks,
    }


# ==============================================================================
# SECTION: FETCHER
# ==============================================================================

MAX_REASONABLE_PRICE = 500.0


def _sanitize_price(val: Any) -> float | None:
    try:
        v = float(val)
    except Exception:
        return None
    if v != v or v <= 0 or v > MAX_REASONABLE_PRICE:
        return None
    return round(v, 3)


def _safe_float(val: Any) -> float | None:
    try:
        s = str(val or "").replace("%", "").replace("RM", "").replace("x", "").replace(",", "").strip()
        if not s or s.lower() in ("-", "—", "n/a", "nan", "none", "null"):
            return None
        v = float(s)
        return v if v == v else None
    except Exception:
        return None


def _to_bool(val: Any) -> bool:
    return str(val or "").strip().lower() in ("1", "true", "yes", "y", "s", "shariah", "syariah", "compliant")


def ticker_for_yahoo(stock: dict[str, Any]) -> str:
    """Yahoo Finance requires 4-digit Bursa Malaysia stock codes (e.g. 0001.KL, 1155.KL)."""
    code = str(stock.get("code") or "").strip().upper()
    if code:
        raw_c = re.sub(r"\.KL$", "", code)
        if raw_c.isdigit() and len(raw_c) < 4:
            raw_c = raw_c.zfill(4)
        return f"{raw_c}.KL"
    tk = str(stock.get("ticker") or "").strip().upper()
    raw_t = re.sub(r"\.KL$", "", tk)
    if raw_t.isdigit() and len(raw_t) < 4:
        raw_t = raw_t.zfill(4)
    return f"{raw_t}.KL" if raw_t else ""


def _calc_rsi(closes: list[float], period: int = 14) -> int | None:
    if len(closes) < period + 1:
        return None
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


def _calc_ema(closes: list[float], period: int) -> float | None:
    if len(closes) < period:
        return None
    k = 2.0 / (period + 1.0)
    ema = sum(closes[:period]) / period
    for p in closes[period:]:
        ema = p * k + ema * (1.0 - k)
    return round(ema, 3)


def _fmt_rm_big(val: Any) -> str:
    try:
        v = float(val)
    except Exception:
        return "—"
    if v != v or v == 0:
        return "—"
    sign = "-" if v < 0 else ""
    av = abs(v)
    if av >= 1e9:
        return f"{sign}RM{av/1e9:.2f}B"
    if av >= 1e6:
        return f"{sign}RM{av/1e6:.1f}M"
    return f"{sign}RM{av:,.0f}"


def _fmt_pct_val(val: Any) -> str:
    try:
        v = float(val)
    except Exception:
        return "—"
    if v != v:
        return "—"
    return f"{v*100:.1f}%"


def _median(vals: list[float]) -> float | None:
    clean = sorted(float(x) for x in vals if x is not None and x == x)
    if not clean:
        return None
    mid = len(clean) // 2
    return clean[mid] if len(clean) % 2 == 1 else (clean[mid - 1] + clean[mid]) / 2.0


def _df_row_vals(df: Any, candidates: list[str], limit: int = 4) -> list[float]:
    if df is None or getattr(df, "empty", True):
        return []
    idx_map = {str(k).strip().lower(): k for k in df.index}
    for name in candidates:
        key = idx_map.get(name.lower())
        if key is not None:
            out = []
            for v in list(df.loc[key])[:limit]:
                try:
                    fv = float(v)
                    if fv == fv:
                        out.append(fv)
                except Exception:
                    continue
            if out:
                return out
    return []


def route_sector_model(category: str, yf_sector: str = "", yf_industry: str = "", ticker: str = "") -> str:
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


def extract_history_metrics(hist: Any) -> dict[str, Any] | None:
    """Compute honest price, daily %, 52W high/low/drawdown, EMA20/EMA50, RSI14 & 20D ADTV (RM)."""
    try:
        if hist is None or getattr(hist, "empty", True) or "Close" not in hist:
            return None
        closes = [float(x) for x in hist["Close"].dropna().tolist() if float(x) > 0]
        if len(closes) < 2:
            return None
        last_p = _sanitize_price(closes[-1])
        prev_p = _sanitize_price(closes[-2])
        if last_p is None:
            return None
        chg_pct = round(((last_p - prev_p) / prev_p) * 100.0, 2) if prev_p else None

        high_52w = None
        low_52w = None
        if "High" in hist:
            hs = [float(x) for x in hist["High"].dropna().tolist() if float(x) > 0]
            if hs:
                high_52w = round(max(hs), 3)
        if "Low" in hist:
            ls = [float(x) for x in hist["Low"].dropna().tolist() if float(x) > 0]
            if ls:
                low_52w = round(min(ls), 3)
        if high_52w is None:
            high_52w = round(max(closes), 3)
        if low_52w is None:
            low_52w = round(min(closes), 3)

        # Positive percentage drop from 52W high (e.g. 45.2 means down 45.2%)
        dd_52w = round(max(0.0, ((high_52w - last_p) / high_52w) * 100.0), 2) if high_52w and high_52w > 0 else None

        adtv_rm = None
        if "Volume" in hist:
            tail = hist[["Close", "Volume"]].dropna().tail(20)
            dv_vals = []
            for _, row in tail.iterrows():
                c_val = float(row["Close"])
                v_val = float(row["Volume"])
                if c_val > 0 and v_val > 0:
                    dv_vals.append(c_val * v_val)
            if dv_vals:
                adtv_rm = round(sum(dv_vals) / len(dv_vals), 0)

        spark = [round(x, 3) for x in (closes[-12:] if len(closes) >= 12 else closes)]

        return {
            "price": last_p,
            "change_pct": chg_pct,
            "high_52w": high_52w,
            "low_52w": low_52w,
            "drawdown_52w_pct": dd_52w,
            "ema20": _calc_ema(closes, 20),
            "ema50": _calc_ema(closes, 50),
            "rsi14": _calc_rsi(closes, 14),
            "adtv_rm": adtv_rm,
            "spark": spark,
        }
    except Exception:
        return None


_PRICE_SYNC_LOCK = threading.Lock()
_FUND_SYNC_LOCK = threading.Lock()
_PRICE_WAKE_EVENT: asyncio.Event | None = None
_FUND_WAKE_EVENT: asyncio.Event | None = None
_PRICE_BACKOFF_UNTIL: float = 0.0
_FUND_BACKOFF_UNTIL: float = 0.0

_YAHOO_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36",
    "Accept": "application/json,text/plain,*/*",
    "Accept-Language": "en-US,en;q=0.9",
}
_YAHOO_HOSTS = ("query1.finance.yahoo.com", "query2.finance.yahoo.com")

PRICE_SYNC_RT: dict[str, Any] = {
    "running": False,
    "rate_tps": 0.0,
    "mode": "v8-http",
    "backoff_secs": 0,
    "last_batch_ok": 0,
    "last_batch_404": 0,
    "last_batch_429": 0,
}


def _now_iso_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _cutoff_iso_utc(hours_ago: float) -> str:
    return (datetime.now(timezone.utc) - timedelta(hours=hours_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _merged_sync_state() -> dict[str, Any]:
    st = dict(get_setting("sync_state", {}) or {})
    st["running"] = bool(PRICE_SYNC_RT["running"] or st.get("running"))
    st["rate_tps"] = round(float(PRICE_SYNC_RT.get("rate_tps") or 0.0), 2)
    st["mode"] = PRICE_SYNC_RT.get("mode", "v8-http")
    rem = max(0, int(round(_PRICE_BACKOFF_UNTIL - time.monotonic())))
    st["backoff_secs"] = rem
    st["last_batch_ok"] = int(PRICE_SYNC_RT.get("last_batch_ok") or 0)
    st["last_batch_404"] = int(PRICE_SYNC_RT.get("last_batch_404") or 0)
    st["last_batch_429"] = int(PRICE_SYNC_RT.get("last_batch_429") or 0)
    return st


def get_sync_queue_stats() -> dict[str, Any]:
    """Real SQLite queue metrics so UI & workers show exact progress (no lies!)."""
    price_cool = _cutoff_iso_utc(12.0)
    fund_cool = _cutoff_iso_utc(24.0)
    fund_fresh = _cutoff_iso_utc(24.0 * 7.0)
    th = get_setting("risk_thresholds", DEFAULT_RISK_THRESHOLDS)
    min_p = float(th.get("min_price_rm", 0.20))
    min_adtv = float(th.get("min_adtv_rm", 500_000.0))
    max_dd = float(th.get("max_52w_drawdown_pct", 45.0))

    row = query_one(
        """
        SELECT
            COUNT(*) AS total,
            SUM(CASE WHEN price IS NOT NULL AND price > 0 THEN 1 ELSE 0 END) AS priced_count,
            SUM(CASE WHEN (price IS NULL OR price <= 0)
                      AND (price_fail_count < 3 OR price_attempted_at IS NULL OR price_attempted_at < ?)
                     THEN 1 ELSE 0 END) AS unpriced_pending,
            SUM(CASE WHEN (price IS NULL OR price <= 0)
                      AND price_fail_count >= 3 AND price_attempted_at >= ?
                     THEN 1 ELSE 0 END) AS unpriced_cooldown
        FROM stocks
        """,
        (price_cool, price_cool),
    ) or {}
    fund_cached = (query_one("SELECT COUNT(*) AS c FROM fundamentals") or {"c": 0})["c"]
    manual_flags = get_manual_risk_flags()
    excl_tks = [tk for tk, v in manual_flags.items() if v.get("exclude")]
    excl_sql = f" AND s.ticker NOT IN ({','.join('?' for _ in excl_tks)})" if excl_tks else ""
    params: list[Any] = [min_p, min_adtv, max_dd, fund_fresh, fund_cool, *excl_tks]
    cand_row = query_one(
        f"""
        SELECT COUNT(*) AS c
        FROM stocks s
        LEFT JOIN fundamentals f ON f.ticker = s.ticker
        WHERE s.price IS NOT NULL AND s.price >= ?
          AND s.adtv_rm IS NOT NULL AND s.adtv_rm >= ?
          AND (s.drawdown_52w_pct IS NULL OR s.drawdown_52w_pct < ?)
          AND (f.ticker IS NULL OR s.fund_attempted_at IS NULL OR s.fund_attempted_at < ?)
          AND (s.fund_fail_count < 3 OR s.fund_attempted_at IS NULL OR s.fund_attempted_at < ?)
          {excl_sql}
        """,
        tuple(params),
    ) or {"c": 0}
    fcool_row = query_one(
        """
        SELECT COUNT(*) AS c
        FROM stocks s
        WHERE NOT EXISTS (SELECT 1 FROM fundamentals f WHERE f.ticker = s.ticker)
          AND s.fund_fail_count >= 3 AND s.fund_attempted_at >= ?
        """,
        (fund_cool,),
    ) or {"c": 0}
    return {
        "total": int(row.get("total") or 0),
        "priced_count": int(row.get("priced_count") or 0),
        "unpriced_pending": int(row.get("unpriced_pending") or 0),
        "unpriced_cooldown": int(row.get("unpriced_cooldown") or 0),
        "fund_cached_count": int(fund_cached or 0),
        "fund_candidates_pending": int(cand_row.get("c") or 0),
        "fund_cooldown": int(fcool_row.get("c") or 0),
        "auto_enabled": bool(get_setting("auto_sync_enabled", True)),
    }


def reset_failed_sync_cooldowns() -> dict[str, Any]:
    """Immediately unlock all unpriced / missing-fund counters stuck in cooldown."""
    global _PRICE_BACKOFF_UNTIL, _FUND_BACKOFF_UNTIL
    with tx(immediate=True) as conn:
        c1 = conn.execute(
            "UPDATE stocks SET price_fail_count = 0, price_attempted_at = NULL "
            "WHERE (price IS NULL OR price <= 0) AND price_fail_count > 0"
        ).rowcount
        c2 = conn.execute(
            "UPDATE stocks SET fund_fail_count = 0, fund_attempted_at = NULL "
            "WHERE NOT EXISTS (SELECT 1 FROM fundamentals f WHERE f.ticker = stocks.ticker) AND fund_fail_count > 0"
        ).rowcount
    _PRICE_BACKOFF_UNTIL = 0.0
    _FUND_BACKOFF_UNTIL = 0.0
    st = get_setting("sync_state", {}) or {}
    st["last_error"] = None
    set_setting("sync_state", st)
    FUND_SYNC_STATE["last_error"] = None
    return {"reset_prices": int(c1 or 0), "reset_funds": int(c2 or 0), "queue": get_sync_queue_stats()}


def _mark_price_attempt(tickers: list[str], failed: bool = True, hard_404: bool = False) -> None:
    if not tickers:
        return
    ts = _now_iso_utc()
    with tx(immediate=True) as conn:
        if hard_404:
            conn.executemany(
                "UPDATE stocks SET price_attempted_at = ?, price_fail_count = 3 WHERE ticker = ?",
                [(ts, tk) for tk in tickers],
            )
        elif failed:
            conn.executemany(
                "UPDATE stocks SET price_attempted_at = ?, price_fail_count = price_fail_count + 1 WHERE ticker = ?",
                [(ts, tk) for tk in tickers],
            )
        else:
            conn.executemany(
                "UPDATE stocks SET price_attempted_at = ?, price_fail_count = 0 WHERE ticker = ?",
                [(ts, tk) for tk in tickers],
            )


def _persist_price_metrics(ticker: str, metrics: dict[str, Any]) -> None:
    _persist_price_metrics_bulk([(ticker, metrics)])


def _persist_price_metrics_bulk(items: list[tuple[str, dict[str, Any]]]) -> None:
    if not items:
        return
    now = now_myt_str()
    ts_iso = _now_iso_utc()
    with tx(immediate=True) as conn:
        stock_params = [
            (
                m["price"], m["change_pct"], m["high_52w"], m["low_52w"], m["drawdown_52w_pct"],
                m["ema20"], m["ema50"], m["rsi14"], m["adtv_rm"], json.dumps(m["spark"]),
                now, ts_iso, tk,
            )
            for tk, m in items
        ]
        conn.executemany(
            """
            UPDATE stocks SET
                price = ?,
                change_pct = ?,
                high_52w = ?,
                low_52w = ?,
                drawdown_52w_pct = ?,
                ema20 = ?,
                ema50 = ?,
                rsi14 = ?,
                adtv_rm = ?,
                spark_json = ?,
                price_source = 'yahoo',
                price_updated_at = ?,
                price_attempted_at = ?,
                price_fail_count = 0
            WHERE ticker = ?
            """,
            stock_params,
        )
        pos_params = [(m["price"], now, tk) for tk, m in items]
        conn.executemany(
            "UPDATE paper_positions SET curr_price = ?, updated_at = ? WHERE ticker = ?",
            pos_params,
        )


def extract_chart_json_metrics(payload: dict[str, Any]) -> dict[str, Any] | None:
    """
    Pure-Python parser for Yahoo v8/finance/chart JSON (10x faster than pandas/yfinance, tiny RAM).
    Computes exact price, daily %, 52W H/L/DD, EMA20/50, RSI14, 20D ADTV (RM), and 12-pt sparkline.
    """
    try:
        chart = (payload or {}).get("chart") or {}
        results = chart.get("result") or []
        if not results:
            return None
        res = results[0] or {}
        meta = res.get("meta") or {}
        timestamps = res.get("timestamp") or []
        quotes = ((res.get("indicators") or {}).get("quote") or [{}])[0] or {}
        raw_c = quotes.get("close") or []
        raw_h = quotes.get("high") or []
        raw_l = quotes.get("low") or []
        raw_v = quotes.get("volume") or []

        closes: list[float] = []
        highs: list[float] = []
        lows: list[float] = []
        dv_pairs: list[float] = []
        last_ts = 0

        for i, c in enumerate(raw_c):
            if c is None:
                continue
            try:
                cf = float(c)
            except Exception:
                continue
            if cf != cf or cf <= 0:
                continue
            closes.append(cf)
            if i < len(timestamps) and timestamps[i] is not None:
                try:
                    last_ts = int(timestamps[i])
                except Exception:
                    pass
            if i < len(raw_h) and raw_h[i] is not None:
                try:
                    hf = float(raw_h[i])
                    if hf == hf and hf > 0:
                        highs.append(hf)
                except Exception:
                    pass
            if i < len(raw_l) and raw_l[i] is not None:
                try:
                    lf = float(raw_l[i])
                    if lf == lf and lf > 0:
                        lows.append(lf)
                except Exception:
                    pass
            if i < len(raw_v) and raw_v[i] is not None:
                try:
                    vf = float(raw_v[i])
                    if vf == vf and vf > 0:
                        dv_pairs.append(cf * vf)
                except Exception:
                    pass

        rm_p = _sanitize_price(meta.get("regularMarketPrice"))
        rm_t = 0
        try:
            rm_t = int(meta.get("regularMarketTime") or 0)
        except Exception:
            rm_t = 0
        if rm_p is not None and rm_t > last_ts + 3600:
            closes.append(rm_p)
            highs.append(rm_p)
            lows.append(rm_p)
        elif rm_p is not None and closes and abs(rm_t - last_ts) <= 3600:
            closes[-1] = rm_p

        if len(closes) < 2:
            prev_meta = _sanitize_price(meta.get("previousClose") or meta.get("chartPreviousClose"))
            if rm_p is not None and prev_meta is not None:
                closes = [prev_meta, rm_p]
            else:
                return None

        last_p = _sanitize_price(closes[-1])
        prev_p = _sanitize_price(closes[-2])
        if last_p is None:
            return None
        chg_pct = round(((last_p - prev_p) / prev_p) * 100.0, 2) if prev_p else None
        high_52w = round(max(highs) if highs else max(closes), 3)
        low_52w = round(min(lows) if lows else min(closes), 3)
        dd_52w = round(max(0.0, ((high_52w - last_p) / high_52w) * 100.0), 2) if high_52w > 0 else None
        adtv_tail = dv_pairs[-20:]
        adtv_rm = round(sum(adtv_tail) / len(adtv_tail), 0) if adtv_tail else None
        spark = [round(x, 3) for x in (closes[-12:] if len(closes) >= 12 else closes)]

        return {
            "price": last_p,
            "change_pct": chg_pct,
            "high_52w": high_52w,
            "low_52w": low_52w,
            "drawdown_52w_pct": dd_52w,
            "ema20": _calc_ema(closes, 20),
            "ema50": _calc_ema(closes, 50),
            "rsi14": _calc_rsi(closes, 14),
            "adtv_rm": adtv_rm,
            "spark": spark,
        }
    except Exception:
        return None


async def _fetch_chart_v8_one(
    client: httpx.AsyncClient,
    sym: str,
    host_idx: int = 0,
    range_str: str = "1y",
) -> tuple[str, dict[str, Any] | None, str]:
    """
    Returns (status, payload_or_metrics, detail) where status is one of:
      'ok' | 'not_found' | 'empty' | 'rate_limit' | 'blocked' | 'transient'
    CRITICAL: ONLY 'not_found' (404) and 'empty' (200 with no bars) advance fail_count!
    """
    host = _YAHOO_HOSTS[host_idx % len(_YAHOO_HOSTS)]
    url = f"https://{host}/v8/finance/chart/{sym}?range={range_str}&interval=1d"
    try:
        r = await client.get(url, headers=_YAHOO_HEADERS)
        sc = r.status_code
        if sc == 429:
            return "rate_limit", None, "Yahoo 429 rate-limit"
        if sc in (401, 403):
            return "blocked", None, f"Yahoo HTTP {sc}"
        if sc == 404:
            return "not_found", None, f"404 {sym}"
        if sc >= 500:
            return "transient", None, f"Yahoo HTTP {sc}"
        if sc != 200:
            return "transient", None, f"HTTP {sc}"
        data = r.json()
        err = (data.get("chart") or {}).get("error")
        if err:
            code_s = str(err.get("code") or "").lower()
            desc_s = str(err.get("description") or "").lower()
            if "not found" in code_s or "no data found" in desc_s or "delisted" in desc_s:
                return "not_found", None, desc_s[:80] or "Not Found"
            return "empty", None, desc_s[:80] or "chart error"
        if range_str == "1y":
            m = extract_chart_json_metrics(data)
            if not m:
                return "empty", None, f"Empty 1Y history for {sym}"
            return "ok", m, ""
        return "ok", data, ""
    except httpx.TimeoutException:
        return "transient", None, f"Timeout {sym}"
    except Exception as e:
        return "transient", None, str(e)[:80]


async def run_fast_price_batch_async(
    batch_size: int = 24,
    concurrency: int = 5,
    refresh_klci: bool = False,
) -> dict[str, Any]:
    """
    Fast, honest, zero-poison-pill async price batch sync:
    - Direct Yahoo v8/finance/chart HTTP keep-alive pool (NO yfinance 40-thread burst, NO pandas overhead!)
    - ONLY genuine 404 ('not_found') or clean empty 200 responses increment price_fail_count!
    - 429 / 401 / 403 / 5xx / timeouts trigger backoff and NEVER quarantine valid counters!
    - Falls back gently to yf.Ticker(sym).history(period='1y') ONLY if v8 HTTP hits 401/403 across the batch.
    """
    global _PRICE_BACKOFF_UNTIL
    if not _PRICE_SYNC_LOCK.acquire(blocking=False):
        return _merged_sync_state()

    t0 = time.monotonic()
    state = get_setting("sync_state", {"running": False, "cursor": 0, "batch_end": 0, "updated": 0, "total": 0, "last_at": None, "last_error": None})
    PRICE_SYNC_RT["running"] = True
    try:
        bs = max(5, min(40, int(batch_size)))
        conc = max(2, min(8, int(concurrency)))
        price_cool = _cutoff_iso_utc(12.0)

        batch = query_all(
            """
            SELECT * FROM stocks
            WHERE (price IS NULL OR price <= 0)
              AND (price_fail_count < 3 OR price_attempted_at IS NULL OR price_attempted_at < ?)
            ORDER BY CASE WHEN price_attempted_at IS NULL THEN 0 ELSE 1 END,
                     COALESCE(price_attempted_at, '') ASC,
                     ticker ASC
            LIMIT ?
            """,
            (price_cool, bs),
        )
        is_catchup = bool(batch)
        if not batch:
            batch = query_all(
                """
                SELECT * FROM stocks
                WHERE price IS NOT NULL AND price > 0
                ORDER BY COALESCE(price_attempted_at, '') ASC, ticker ASC
                LIMIT ?
                """,
                (bs,),
            )

        if not batch:
            state["updated"] = 0
            state["last_at"] = now_myt_str()
            return state

        state["running"] = True
        set_setting("sync_state", state)

        sem = asyncio.Semaphore(conc)
        ok_items: list[tuple[str, dict[str, Any]]] = []
        not_found_tks: list[str] = []
        empty_tks: list[str] = []
        rate_limited = 0
        blocked_cnt = 0
        transient_cnt = 0
        last_err_msg: str | None = None

        async def _worker(idx: int, st_row: dict[str, Any]) -> None:
            nonlocal rate_limited, blocked_cnt, transient_cnt, last_err_msg
            sym = ticker_for_yahoo(st_row)
            if not sym:
                not_found_tks.append(st_row["ticker"])
                return
            async with sem:
                await asyncio.sleep(0.06 * (idx % conc))
                status, m, detail = await _fetch_chart_v8_one(client, sym, host_idx=idx, range_str="1y")
                if status == "ok" and m:
                    ok_items.append((st_row["ticker"], m))
                elif status == "not_found":
                    not_found_tks.append(st_row["ticker"])
                elif status == "empty":
                    empty_tks.append(st_row["ticker"])
                elif status == "rate_limit":
                    rate_limited += 1
                    last_err_msg = "Yahoo 429 rate-limit — backing off (rows NOT skipped)"
                elif status == "blocked":
                    blocked_cnt += 1
                    last_err_msg = f"{detail} — trying yfinance fallback"
                else:
                    transient_cnt += 1
                    last_err_msg = detail

        limits = httpx.Limits(max_connections=conc + 2, max_keepalive_connections=conc + 1)
        async with httpx.AsyncClient(timeout=httpx.Timeout(12.0, connect=6.0), limits=limits, follow_redirects=True) as client:
            await asyncio.gather(*(_worker(i, r) for i, r in enumerate(batch)))

        mode_used = "v8-http"

        if not ok_items and blocked_cnt > 0 and yf is not None:
            mode_used = "yf-fallback"
            for st_row in batch[:6]:
                res = await asyncio.to_thread(sync_single_quote, st_row["ticker"])
                if res.get("ok"):
                    ok_items.append((st_row["ticker"], res["metrics"]))
                    last_err_msg = None
                await asyncio.sleep(0.35)

        if ok_items:
            _persist_price_metrics_bulk(ok_items)
        if not_found_tks:
            _mark_price_attempt(not_found_tks, hard_404=True)
        if empty_tks:
            _mark_price_attempt(empty_tks, failed=True)

        if rate_limited > 0:
            _PRICE_BACKOFF_UNTIL = time.monotonic() + (35.0 if len(ok_items) == 0 else 18.0)
        elif blocked_cnt >= len(batch) and len(ok_items) == 0:
            _PRICE_BACKOFF_UNTIL = time.monotonic() + 30.0
        elif transient_cnt >= max(4, len(batch) // 2) and len(ok_items) == 0:
            _PRICE_BACKOFF_UNTIL = time.monotonic() + 20.0
        else:
            _PRICE_BACKOFF_UNTIL = 0.0

        if refresh_klci or (get_setting("benchmark", {}) or {}).get("price") is None:
            await asyncio.to_thread(sync_klci_benchmark)

        elapsed = max(0.2, time.monotonic() - t0)
        settled = len(ok_items) + len(not_found_tks) + len(empty_tks)
        tps = round(settled / elapsed, 2) if settled > 0 else 0.0

        q = get_sync_queue_stats()
        PRICE_SYNC_RT["rate_tps"] = tps
        PRICE_SYNC_RT["mode"] = mode_used
        PRICE_SYNC_RT["last_batch_ok"] = len(ok_items)
        PRICE_SYNC_RT["last_batch_404"] = len(not_found_tks) + len(empty_tks)
        PRICE_SYNC_RT["last_batch_429"] = rate_limited

        state["updated"] = len(ok_items)
        state["batch_end"] = q["priced_count"]
        state["cursor"] = q["priced_count"]
        state["total"] = q["total"]
        state["last_at"] = now_myt_str()
        state["last_error"] = last_err_msg if (rate_limited > 0 or (len(ok_items) == 0 and last_err_msg)) else None
        state["is_catchup"] = is_catchup
        return state
    except Exception as e:
        state["last_error"] = str(e)[:160]
        return state
    finally:
        state["running"] = False
        PRICE_SYNC_RT["running"] = False
        set_setting("sync_state", state)
        _PRICE_SYNC_LOCK.release()


def run_batch_price_sync(batch_size: int = 24, refresh_klci: bool = False) -> dict[str, Any]:
    """Sync wrapper kept for compatibility; delegates to fast async v8 HTTP engine."""
    return asyncio.run(run_fast_price_batch_async(batch_size=batch_size, concurrency=5, refresh_klci=refresh_klci))


def sync_single_quote(ticker: str) -> dict[str, Any]:
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    row = query_one("SELECT * FROM stocks WHERE ticker = ?", (tk,))
    if not row:
        return {"ok": False, "detail": f"Ticker {tk} not found."}
    sym = ticker_for_yahoo(row)

    try:
        with httpx.Client(timeout=12.0, headers=_YAHOO_HEADERS, follow_redirects=True) as client:
            r = client.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{sym}?range=1y&interval=1d")
            if r.status_code == 200:
                m = extract_chart_json_metrics(r.json())
                if m:
                    _persist_price_metrics(tk, m)
                    return {"ok": True, "yahoo_symbol": sym, "metrics": m}
                _mark_price_attempt([tk], failed=True)
                return {"ok": False, "detail": f"No Yahoo 1y history returned for {sym}."}
            if r.status_code == 404:
                _mark_price_attempt([tk], hard_404=True)
                return {"ok": False, "detail": f"Symbol {sym} not found on Yahoo (404)."}
    except Exception:
        pass

    if yf is None:
        return {"ok": False, "detail": f"Yahoo unreachable for {sym}."}
    try:
        hist = yf.Ticker(sym).history(period="1y")
        metrics = extract_history_metrics(hist)
        if not metrics:
            return {"ok": False, "detail": f"No Yahoo 1y history returned for {sym}."}
        _persist_price_metrics(tk, metrics)
        return {"ok": True, "yahoo_symbol": sym, "metrics": metrics}
    except Exception as e:
        return {"ok": False, "detail": f"Yahoo error for {sym}: {str(e)[:120]}"}


def sync_klci_benchmark() -> dict[str, Any]:
    cur = get_setting("benchmark", {"symbol": "^KLSE", "name": "FBM KLCI", "price": None, "ret30d": None, "updated_at": None})
    try:
        with httpx.Client(timeout=10.0, headers=_YAHOO_HEADERS, follow_redirects=True) as client:
            r = client.get("https://query1.finance.yahoo.com/v8/finance/chart/%5EKLSE?range=3mo&interval=1d")
            if r.status_code == 200:
                res = ((r.json().get("chart") or {}).get("result") or [None])[0] or {}
                raw_c = (((res.get("indicators") or {}).get("quote") or [{}])[0] or {}).get("close") or []
                closes = [float(x) for x in raw_c if x is not None and float(x) > 0]
                if len(closes) >= 2:
                    ref = closes[-22] if len(closes) >= 22 and closes[-22] > 0 else closes[0]
                    ret30 = round(((closes[-1] - ref) / ref) * 100.0, 2)
                    cur = {"symbol": "^KLSE", "name": "FBM KLCI", "price": round(closes[-1], 2), "ret30d": ret30, "updated_at": now_myt_str()}
                    set_setting("benchmark", cur)
                    return cur
    except Exception:
        pass

    if yf is None:
        return cur
    try:
        hist = yf.Ticker("^KLSE").history(period="3mo")
        if hist is not None and not getattr(hist, "empty", True) and "Close" in hist:
            closes = [float(x) for x in hist["Close"].dropna().tolist() if float(x) > 0]
            if len(closes) >= 2:
                ref = closes[-22] if len(closes) >= 22 and closes[-22] > 0 else closes[0]
                ret30 = round(((closes[-1] - ref) / ref) * 100.0, 2)
                cur = {"symbol": "^KLSE", "name": "FBM KLCI", "price": round(closes[-1], 2), "ret30d": ret30, "updated_at": now_myt_str()}
                set_setting("benchmark", cur)
    except Exception:
        pass
    return cur


def fetch_fundamentals_yahoo(ticker: str) -> dict[str, Any] | None:
    """Fetch honest multi-year fundamentals from Yahoo Finance using 4-digit Bursa code first."""
    if yf is None:
        return None
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    stock = query_one("SELECT * FROM stocks WHERE ticker = ?", (tk,))
    if not stock:
        return None

    candidates: list[str] = []
    yf_code = ticker_for_yahoo(stock)
    if yf_code:
        candidates.append(yf_code)
    if tk not in candidates:
        candidates.append(tk)

    info: dict[str, Any] = {}
    inc = bs = cf = None
    used_sym = candidates[0]

    saw_transient_err = False
    last_err_txt = ""
    for sym in candidates:
        tkr = yf.Ticker(sym)
        try:
            ci = tkr.info or {}
            if not isinstance(ci, dict):
                ci = {}
        except Exception as e:
            ci = {}
            saw_transient_err = True
            last_err_txt = str(e)[:100]
        try:
            c_inc = tkr.income_stmt
        except Exception as e:
            c_inc = None
            saw_transient_err = True
            last_err_txt = last_err_txt or str(e)[:100]
        try:
            c_bs = tkr.balance_sheet
        except Exception as e:
            c_bs = None
            saw_transient_err = True
            last_err_txt = last_err_txt or str(e)[:100]
        try:
            c_cf = tkr.cashflow
        except Exception as e:
            c_cf = None
            saw_transient_err = True
            last_err_txt = last_err_txt or str(e)[:100]

        has_fin = any(df is not None and not getattr(df, "empty", True) for df in (c_inc, c_bs, c_cf))
        has_info = bool(ci.get("longBusinessSummary") or ci.get("totalRevenue") or ci.get("returnOnEquity") or ci.get("marketCap"))
        if has_fin or has_info:
            info, inc, bs, cf, used_sym = ci, c_inc, c_bs, c_cf, sym
            break

    if not info and inc is None and bs is None and cf is None:
        if saw_transient_err:
            FUND_SYNC_STATE["last_error"] = f"Yahoo fund transient: {last_err_txt[:90]}"
        else:
            with tx(immediate=True) as conn:
                conn.execute(
                    "UPDATE stocks SET fund_attempted_at = ?, fund_fail_count = fund_fail_count + 1 WHERE ticker = ?",
                    (_now_iso_utc(), tk),
                )
        return None

    summary = str(info.get("longBusinessSummary") or "").strip()
    if len(summary) > 520:
        summary = summary[:517].rsplit(" ", 1)[0] + "..."
    sector = str(info.get("sector") or "")
    industry = str(info.get("industry") or "")
    sector_model = route_sector_model(str(stock.get("category") or sector), sector, industry, tk)

    # Update stock valuation metrics from Yahoo info ONLY when real values exist (never fabricate FV!)
    pe_real = _safe_float(info.get("trailingPE") or info.get("forwardPE"))
    pb_real = _safe_float(info.get("priceToBook"))
    dy_raw = _safe_float(info.get("dividendYield"))
    dy_pct = None
    if dy_raw is not None and dy_raw > 0:
        # yfinance dividendYield can be either fraction (0.05) or pct (5.0) depending on endpoint
        dy_pct = round(dy_raw * 100.0, 2) if dy_raw <= 0.35 else round(dy_raw, 2)

    # Only adopt Yahoo consensus Fair Value band when >= 2 analysts exist and current FV isn't manual CSV
    cur_fv_src = str(stock.get("fair_value_source") or "none")
    new_fl = stock.get("fair_low")
    new_fh = stock.get("fair_high")
    new_fv_src = cur_fv_src
    if cur_fv_src != "csv_manual":
        n_op = int(info.get("numberOfAnalystOpinions") or 0)
        tl = _sanitize_price(info.get("targetLowPrice"))
        th = _sanitize_price(info.get("targetHighPrice"))
        if n_op >= 2 and tl and th and th >= tl:
            new_fl, new_fh, new_fv_src = tl, th, "yahoo_consensus"

    # Multi-year arrays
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
    rec_vals = _df_row_vals(bs, ["Accounts Receivable", "Receivables", "Net Receivables"], 4)

    cfo_vals = _df_row_vals(cf, ["Operating Cash Flow", "Cash Flow From Continuing Operating Activities"], 4)
    capex_vals = _df_row_vals(cf, ["Capital Expenditure"], 4)

    roics: list[float] = []
    for i in range(min(len(ebit_vals), len(eq_vals))):
        eq = eq_vals[i]
        debt = debt_vals[i] if i < len(debt_vals) else 0.0
        cash = cash_vals[i] if i < len(cash_vals) else 0.0
        inv_cap = (debt + eq - cash) if (debt + eq - cash) > 0 else eq
        if inv_cap > 0:
            tax_rate = 0.24
            if i < len(tax_vals) and i < len(pretax_vals) and pretax_vals[i] > 0:
                tax_rate = max(0.0, min(0.35, tax_vals[i] / pretax_vals[i]))
            roics.append((ebit_vals[i] * (1.0 - tax_rate)) / inv_cap)
    roic_med = _median(roics)

    cfo_tot = sum(cfo_vals) if cfo_vals else _safe_float(info.get("operatingCashflow"))
    ni_tot = sum(ni_vals) if ni_vals else _safe_float(info.get("netIncomeToCommon"))
    cfo_to_ni = (float(cfo_tot) / float(ni_tot)) if (cfo_tot is not None and ni_tot is not None and float(ni_tot) > 0) else None

    fcf_num = None
    if cfo_vals and capex_vals:
        fcf_num = cfo_vals[0] - abs(capex_vals[0])
    elif info.get("freeCashflow") is not None:
        fcf_num = _safe_float(info.get("freeCashflow"))

    ic_num = None
    stress_ok = None
    if ebit_vals and int_vals and abs(int_vals[0]) > 0:
        ic_num = ebit_vals[0] / abs(int_vals[0])
        stress_ok = (ebit_vals[0] * 0.70) >= abs(int_vals[0])

    op_margin = _safe_float(info.get("operatingMargins"))
    if op_margin is None and ebit_vals and rev_vals and rev_vals[0] > 0:
        op_margin = ebit_vals[0] / rev_vals[0]
    pm_num = _safe_float(info.get("profitMargins"))
    roe_num = _safe_float(info.get("returnOnEquity"))
    gearing = (debt_vals[0] / assets_vals[0]) if (debt_vals and assets_vals and assets_vals[0] > 0) else None

    rec_growth = ((rec_vals[0] - rec_vals[1]) / abs(rec_vals[1])) if (len(rec_vals) >= 2 and abs(rec_vals[1]) > 0) else None
    rev_yoy = ((rev_vals[0] - rev_vals[1]) / abs(rev_vals[1])) if (len(rev_vals) >= 2 and abs(rev_vals[1]) > 0) else _safe_float(info.get("revenueGrowth"))
    rec_alert = bool(rec_growth is not None and rev_yoy is not None and rec_growth > max(0.15, float(rev_yoy) + 0.15))

    rev = _safe_float(info.get("totalRevenue")) or (rev_vals[0] if rev_vals else None)
    ni = _safe_float(info.get("netIncomeToCommon")) or (ni_vals[0] if ni_vals else None)
    ocf = _safe_float(info.get("operatingCashflow")) or (cfo_vals[0] if cfo_vals else None)
    mcap = _safe_float(info.get("marketCap"))
    now = now_myt_str()

    raw = {
        "marketCap": _fmt_rm_big(mcap),
        "revenue": _fmt_rm_big(rev),
        "revenueGrowth": _fmt_pct_val(rev_yoy) if rev_yoy is not None else "—",
        "revGrowthNum": rev_yoy,
        "netIncome": _fmt_rm_big(ni),
        "profitMargin": _fmt_pct_val(pm_num) if pm_num is not None else "—",
        "profitMarginNum": pm_num,
        "opMargin": _fmt_pct_val(op_margin) if op_margin is not None else "—",
        "opMarginNum": op_margin,
        "roe": _fmt_pct_val(roe_num) if roe_num is not None else "—",
        "roeNum": roe_num,
        "gearing": _fmt_pct_val(gearing) if gearing is not None else "—",
        "gearingNum": gearing,
        "operatingCashflow": _fmt_rm_big(ocf),
        "roicMedian": f"{roic_med*100:.1f}% ({len(roics)}Y)" if roic_med is not None else "—",
        "roicMedianNum": round(roic_med, 4) if roic_med is not None else None,
        "roicYears": len(roics),
        "cfoTotal": _fmt_rm_big(cfo_tot),
        "cfoTotalNum": cfo_tot,
        "niTotal": _fmt_rm_big(ni_tot),
        "niTotalNum": ni_tot,
        "cfoToNi": f"{cfo_to_ni:.2f}x" if cfo_to_ni is not None else ("Neg NI" if (ni_tot is not None and ni_tot <= 0) else "—"),
        "cfoToNiNum": round(cfo_to_ni, 3) if cfo_to_ni is not None else None,
        "fcf": _fmt_rm_big(fcf_num),
        "fcfNum": fcf_num,
        "interestCoverage": f"{ic_num:.1f}x" if ic_num is not None else "—",
        "interestCoverageNum": round(ic_num, 2) if ic_num is not None else None,
        "stress30Pass": stress_ok,
        "receivablesGrowth": _fmt_pct_val(rec_growth) if rec_growth is not None else "—",
        "receivablesAlert": rec_alert,
        "cash": _fmt_rm_big(cash_vals[0]) if cash_vals else "—",
    }

    with tx(immediate=True) as conn:
        conn.execute(
            """
            INSERT INTO fundamentals (ticker, yahoo_symbol, sector_model, sector, industry, summary, raw_json, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(ticker) DO UPDATE SET
                yahoo_symbol = excluded.yahoo_symbol,
                sector_model = excluded.sector_model,
                sector = excluded.sector,
                industry = excluded.industry,
                summary = excluded.summary,
                raw_json = excluded.raw_json,
                updated_at = excluded.updated_at
            """,
            (tk, used_sym, sector_model, sector, industry, summary, json.dumps(raw), now),
        )
        style_grp = _infer_style_meta(str(stock.get("category") or ""), tk, dy_pct, pe_real)
        conn.execute(
            """
            UPDATE stocks SET
                pe = COALESCE(?, pe),
                pb = COALESCE(?, pb),
                div_yield_pct = COALESCE(?, div_yield_pct),
                fair_low = ?,
                fair_high = ?,
                fair_value_source = ?,
                style_group = ?,
                fund_attempted_at = ?,
                fund_fail_count = 0
            WHERE ticker = ?
            """,
            (pe_real, pb_real, dy_pct, new_fl, new_fh, new_fv_src, style_grp, _now_iso_utc(), tk),
        )

    return {
        "ticker": tk,
        "yahoo_symbol": used_sym,
        "sector_model": sector_model,
        "sector": sector,
        "industry": industry,
        "summary": summary,
        "raw": raw,
        "updated_at": now,
    }


def extract_qr_pdf_metrics(pdf_bytes: bytes, filename: str = "qr.pdf") -> dict[str, Any]:
    """Extract positive operational footnotes AND critical distress red flags from raw Bursa QR PDF."""
    if PdfReader is None:
        return {"ok": False, "detail": "pypdf is not installed on server."}
    try:
        reader = PdfReader(io.BytesIO(pdf_bytes))
        pages_text = []
        max_pages = min(len(reader.pages), 25)
        for pg in reader.pages[:max_pages]:
            try:
                t = pg.extract_text() or ""
                if t:
                    pages_text.append(t)
            except Exception:
                continue
        compact = " ".join("\n".join(pages_text).split())
        if not compact:
            return {"ok": False, "detail": "PDF contains no selectable text (scanned image PDF)."}

        def _find_snippet(patterns: list[str]) -> str:
            for pat in patterns:
                m = re.search(pat, compact, flags=re.I)
                if m:
                    s_idx = max(0, m.start() - 10)
                    e_idx = min(len(compact), m.end() + 75)
                    return compact[s_idx:e_idx].strip()
            return "—"

        red_flags = scan_qr_red_flags(compact)
        extract = {
            "orderBook": _find_snippet([
                r"(?:outstanding|total|unbilled)\s+(?:order\s*book|orderbook|sales)\s*(?:of|stood\s+at|was|is|:)?\s*(?:RM|MYR)?\s*[\d,\.]+\s*(?:billion|million|bil|mil|bn|mn|b|m)?",
                r"order\s*book[^\.]{0,60}(?:RM|MYR)\s*[\d,\.]+",
            ]),
            "dividend": _find_snippet([
                r"(?:interim|final|special|single[- ]tier)\s+dividend\s+of\s+(?:RM)?\s*[\d\.]+\s*(?:sen|cent|per\s+share)",
                r"dividend\s+per\s+share[^\.]{0,45}[\d\.]+\s*(?:sen|RM)?",
            ]),
            "borrowings": _find_snippet([
                r"(?:total\s+borrowings|loans\s+and\s+borrowings|group\s+borrowings)[^\.]{0,60}[\d,\.]+",
            ]),
            "receivables": _find_snippet([
                r"(?:trade\s+receivables|contract\s+assets)[^\.]{0,60}[\d,\.]+",
            ]),
            "outlook": _find_snippet([
                r"(?:prospects|outlook|moving\s+forward|barring\s+unforeseen\s+circumstances)[^\.]{0,95}\.",
            ]),
        }
        return {
            "ok": True,
            "filename": filename,
            "pagesRead": max_pages,
            "totalPages": len(reader.pages),
            "extract": extract,
            "redFlags": red_flags,
            "uploadedAt": now_myt_str(),
        }
    except Exception as e:
        return {"ok": False, "detail": f"PDF parse error: {str(e)[:120]}"}


def refresh_live_news(tickers: list[str] | None = None, limit_tickers: int = 8) -> dict[str, Any]:
    """Fetch real ticker headlines from Yahoo Finance (no fake/hardcoded articles ever)."""
    if yf is None:
        return {"ok": False, "count": 0, "detail": "yfinance not available."}
    rows = (
        query_all("SELECT ticker, code FROM stocks WHERE price IS NOT NULL ORDER BY ticker LIMIT ?", (limit_tickers,))
        if not tickers
        else query_all(
            f"SELECT ticker, code FROM stocks WHERE ticker IN ({','.join('?' for _ in tickers)})",
            tuple(t.upper() for t in tickers),
        )
    )
    fetched = 0
    now = now_myt_str()
    with tx(immediate=True) as conn:
        for r in rows:
            sym = ticker_for_yahoo(r)
            try:
                news_list = yf.Ticker(sym).news or []
            except Exception:
                continue
            for item in news_list[:4]:
                content = item.get("content") if isinstance(item.get("content"), dict) else item
                title = str(content.get("title") or "").strip()
                link = str(
                    (content.get("canonicalUrl") or {}).get("url")
                    if isinstance(content.get("canonicalUrl"), dict)
                    else content.get("link") or ""
                ).strip()
                pub = str(
                    (content.get("provider") or {}).get("displayName")
                    if isinstance(content.get("provider"), dict)
                    else content.get("publisher") or ""
                ).strip()
                pub_at = str(content.get("pubDate") or content.get("providerPublishTime") or "")
                nid = str(item.get("id") or item.get("uuid") or f"{r['ticker']}:{title[:40]}")
                if not title:
                    continue
                conn.execute(
                    """
                    INSERT OR REPLACE INTO news_cache (id, ticker, title, publisher, link, published_at, fetched_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (nid, r["ticker"], title, pub, link, pub_at, now),
                )
                fetched += 1
    return {"ok": True, "count": fetched, "fetched_at": now}


def import_csv_text(raw: str, replace_universe: bool = False) -> dict[str, Any]:
    """
    Import Bursa stock metadata CSV (and optional manual Fair Value / Shariah / ratios).
    NEVER fabricates Fair Value bands or prices; preserves live Yahoo quotes when merging.
    """
    reader = csv.DictReader(io.StringIO(raw))
    parsed: list[dict[str, Any]] = []
    for r in reader:
        rl = {(k or "").strip().lower(): (v or "").strip() for k, v in r.items() if k}
        sym = (
            rl.get("ticker") or rl.get("sym") or rl.get("symbol")
            or rl.get("short_name") or rl.get("stock") or ""
        ).upper().strip()
        if not sym:
            continue
        if not sym.endswith(".KL"):
            sym = f"{sym}.KL"
        code = (rl.get("code") or rl.get("stock_code") or rl.get("stock code") or "").strip()
        if code.isdigit() and len(code) < 4:
            code = code.zfill(4)
        name = (rl.get("name") or rl.get("company") or rl.get("company_name") or sym.replace(".KL", "")).strip()
        cat = (rl.get("sector") or rl.get("category") or rl.get("board") or "Main").strip()
        sh = _to_bool(rl.get("shariah") or rl.get("syariah") or rl.get("is_shariah") or "")

        fv = _safe_float(rl.get("fv") or rl.get("fair_value") or rl.get("fair value"))
        lo = _safe_float(rl.get("fairlow") or rl.get("fair_low"))
        hi = _safe_float(rl.get("fairhigh") or rl.get("fair_high"))
        if lo and hi and lo > 0 and hi >= lo:
            fl, fh, fv_src = round(lo, 3), round(hi, 3), "csv_manual"
        elif fv and fv > 0:
            fl, fh, fv_src = round(fv * 0.92, 3), round(fv * 1.08, 3), "csv_manual"
        else:
            fl, fh, fv_src = None, None, "none"

        pe = _safe_float(rl.get("pe") or rl.get("p/e") or rl.get("per"))
        pb = _safe_float(rl.get("pb") or rl.get("p/b") or rl.get("pbr"))
        dy = _safe_float(rl.get("yield") or rl.get("dy") or rl.get("dividend_yield_pct") or rl.get("dividend_yield"))
        bg, fg = SECTOR_COLORS.get(cat, ("#334155", "#FFFFFF"))
        style_grp = (rl.get("style_group") or rl.get("stylegroup") or "").strip() or _infer_style_meta(cat, sym, dy, pe)
        parsed.append({
            "ticker": sym, "code": code, "name": name, "category": cat,
            "style_group": style_grp, "shariah": 1 if sh else 0,
            "domain": (rl.get("domain") or "").strip(),
            "logo": _smart_logo(sym, name), "bg": bg, "fg": fg,
            "pe": pe, "pb": pb, "div_yield_pct": dy,
            "fair_low": fl, "fair_high": fh, "fair_value_source": fv_src,
            "note": (rl.get("note") or "").strip(),
        })

    if not parsed:
        return {"ok": False, "detail": "CSV is empty or missing ticker/symbol column."}

    with tx(immediate=True) as conn:
        if replace_universe:
            conn.execute("DELETE FROM stocks")
        for row in parsed:
            conn.execute(
                """
                INSERT INTO stocks (
                    ticker, code, name, category, style_group, shariah, domain, logo, bg, fg,
                    pe, pb, div_yield_pct, fair_low, fair_high, fair_value_source, meta_source, note
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'csv', ?)
                ON CONFLICT(ticker) DO UPDATE SET
                    code = CASE WHEN excluded.code != '' THEN excluded.code ELSE stocks.code END,
                    name = excluded.name,
                    category = excluded.category,
                    style_group = excluded.style_group,
                    shariah = excluded.shariah,
                    domain = CASE WHEN excluded.domain != '' THEN excluded.domain ELSE stocks.domain END,
                    logo = excluded.logo,
                    pe = COALESCE(excluded.pe, stocks.pe),
                    pb = COALESCE(excluded.pb, stocks.pb),
                    div_yield_pct = COALESCE(excluded.div_yield_pct, stocks.div_yield_pct),
                    fair_low = CASE WHEN excluded.fair_value_source = 'csv_manual' THEN excluded.fair_low ELSE stocks.fair_low END,
                    fair_high = CASE WHEN excluded.fair_value_source = 'csv_manual' THEN excluded.fair_high ELSE stocks.fair_high END,
                    fair_value_source = CASE WHEN excluded.fair_value_source = 'csv_manual' THEN 'csv_manual' ELSE stocks.fair_value_source END,
                    meta_source = 'csv',
                    note = CASE WHEN excluded.note != '' THEN excluded.note ELSE stocks.note END
                """,
                (
                    row["ticker"], row["code"], row["name"], row["category"], row["style_group"],
                    row["shariah"], row["domain"], row["logo"], row["bg"], row["fg"],
                    row["pe"], row["pb"], row["div_yield_pct"], row["fair_low"], row["fair_high"],
                    row["fair_value_source"], row["note"],
                ),
            )
    return {"ok": True, "count": len(parsed), "mode": "replace" if replace_universe else "merge"}


# ==============================================================================
# SECTION: SCORING
# ==============================================================================

def load_fundamentals_map() -> dict[str, dict[str, Any]]:
    rows = query_all("SELECT * FROM fundamentals")
    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        try:
            raw = json.loads(r.get("raw_json") or "{}")
        except Exception:
            raw = {}
        out[r["ticker"]] = {
            "ticker": r["ticker"],
            "yahoo_symbol": r["yahoo_symbol"],
            "sector_model": r["sector_model"],
            "sector": r["sector"],
            "industry": r["industry"],
            "summary": r["summary"],
            "raw": raw,
            "updated_at": r["updated_at"],
        }
    return out


def load_qr_map() -> dict[str, dict[str, Any]]:
    rows = query_all("SELECT * FROM qr_extracts")
    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        try:
            ext = json.loads(r.get("extract_json") or "{}")
        except Exception:
            ext = {}
        try:
            rfs = json.loads(r.get("red_flags_json") or "[]")
        except Exception:
            rfs = []
        out[r["ticker"]] = {
            "filename": r["filename"],
            "pagesRead": r["pages_read"],
            "totalPages": r["total_pages"],
            "extract": ext,
            "redFlags": rfs,
            "uploadedAt": r["uploaded_at"],
        }
    return out


def evaluate_four_pillars(stock: dict[str, Any], fund: dict[str, Any] | None) -> dict[str, Any]:
    """
    Strictly separates Business Quality, Valuation, Timing, and Data Confidence.
    NEVER fabricates Fair Value or fake quality scores when financial statements are missing.
    """
    f = fund or {}
    raw = f.get("raw") or {}
    sector_model = f.get("sector_model") or route_sector_model(
        str(stock.get("category") or ""), str(f.get("sector") or ""), str(f.get("industry") or ""), str(stock.get("ticker") or "")
    )
    price = stock.get("price")
    fl = stock.get("fair_low")
    fh = stock.get("fair_high")
    fv_src = str(stock.get("fair_value_source") or "none")
    rsi = stock.get("rsi14")
    ema20 = stock.get("ema20")
    ema50 = stock.get("ema50")
    pb = stock.get("pb")
    yld = stock.get("div_yield_pct")

    roic_med = raw.get("roicMedianNum")
    roic_yrs = int(raw.get("roicYears") or 0)
    cfo_tot = raw.get("cfoTotalNum")
    ni_tot = raw.get("niTotalNum")
    fcf_num = raw.get("fcfNum")
    ic_num = raw.get("interestCoverageNum")
    stress_ok = raw.get("stress30Pass")
    op_margin = raw.get("opMarginNum")
    pm_num = raw.get("profitMarginNum")
    roe_num = raw.get("roeNum")
    rev_g = raw.get("revGrowthNum")
    gearing = raw.get("gearingNum")

    # 1. Data Confidence Pillar
    checks = 0
    if price is not None and price > 0:
        checks += 1
    if f.get("summary"):
        checks += 1
    if sector_model == "ETF":
        conf_score = 80 if (price is not None and price > 0) else 25
        conf_label = "HIGH" if (price is not None and price > 0) else "INSUFFICIENT"
    elif sector_model == "BANK":
        bank_margin = op_margin if op_margin is not None else pm_num
        for v in (roe_num, bank_margin, pb, yld):
            if v is not None:
                checks += 1
        conf_score = min(100, int(round((checks / 6.0) * 100)))
        conf_label = "HIGH" if checks >= 5 else ("PARTIAL" if checks >= 3 else "INSUFFICIENT")
    elif sector_model == "REIT":
        for v in (yld, pb, gearing, cfo_tot):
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

    # 2. Business Quality Pillar (independent of price / RSI)
    improving: list[str] = []
    weakening: list[str] = []
    evidence: list[str] = []
    monitor: list[str] = []
    quality_score: int | None = None
    cashflow_score: int | None = None

    if sector_model == "ETF":
        quality_score = 72 if conf_label == "HIGH" else None
        cashflow_score = 70 if conf_label == "HIGH" else None
        improving.append("Broad benchmark basket diversifies single-issuer risk.")
        if yld is not None:
            evidence.append(f"Yield {yld:.2f}%")
        monitor.append("Review index rebalancing, tracking error, and distribution schedule.")
    elif conf_label == "INSUFFICIENT":
        quality_score = None
        cashflow_score = None
        weakening.append("Financial statements missing or incomplete — excluded from Top Picks.")
        evidence.append(f"Data Confidence {conf_score}% ({conf_label}).")
        monitor.append("Sync fundamentals or verify latest Bursa Quarterly Report (QR).")
    elif sector_model == "BANK":
        q = 50
        if roe_num is not None:
            if roe_num >= 0.12:
                q += 24
                improving.append(f"Strong ROE at {roe_num*100:.1f}% (>=12%).")
            elif roe_num >= 0.09:
                q += 12
                improving.append(f"Healthy ROE at {roe_num*100:.1f}%.")
            else:
                q -= 10
                weakening.append(f"Subdued ROE at {roe_num*100:.1f}%.")
            evidence.append(f"ROE {roe_num*100:.1f}%")
        if yld is not None and yld >= 4.5:
            q += 12
            improving.append(f"Dividend yield {yld:.2f}%.")
        if rev_g is not None:
            if rev_g > 0.04:
                q += 8
                improving.append(f"Income growing {rev_g*100:.1f}% YoY.")
            elif rev_g < 0:
                q -= 8
                weakening.append(f"Income contracted {rev_g*100:.1f}% YoY.")
        quality_score = max(15, min(98, q))
        cashflow_score = quality_score
        evidence.append(f"Bank Model · Updated {f.get('updated_at', 'N/A')}")
        monitor.append("Track NIM, GIL ratio, credit cost, and CET1 capital in next QR.")
    elif sector_model == "REIT":
        q = 50
        cf_s = 55
        if yld is not None and yld >= 5.0:
            q += 18
            improving.append(f"Solid distribution yield {yld:.2f}%.")
        if gearing is not None:
            if gearing <= 0.38:
                q += 18
                improving.append(f"Conservative gearing {gearing*100:.1f}% (below 50% limit).")
            elif gearing > 0.45:
                q -= 14
                weakening.append(f"Elevated gearing {gearing*100:.1f}% raises refinancing risk.")
            evidence.append(f"Gearing {gearing*100:.1f}%")
        if cfo_tot is not None and cfo_tot > 0:
            q += 10
            cf_s = 78
            improving.append(f"Positive CFO ({raw.get('operatingCashflow', '—')}).")
        elif cfo_tot is not None:
            cf_s = 32
            weakening.append("Weak or negative operating cash flow.")
        quality_score = max(15, min(98, q))
        cashflow_score = cf_s
        evidence.append(f"REIT Model · Updated {f.get('updated_at', 'N/A')}")
        monitor.append("Watch occupancy rate, WALE, and debt maturity profile.")
    else:
        q = 45
        cf_s = 50
        if roic_med is not None:
            if roic_med >= 0.12:
                q += 24
                improving.append(f"{roic_yrs}Y median ROIC strong at {roic_med*100:.1f}%.")
            elif roic_med >= 0.07:
                q += 12
                improving.append(f"{roic_yrs}Y median ROIC moderate at {roic_med*100:.1f}%.")
            else:
                q -= 12
                weakening.append(f"Low {roic_yrs}Y median ROIC at {roic_med*100:.1f}%.")
            evidence.append(f"ROIC {roic_med*100:.1f}% ({roic_yrs}Y)")

        if cfo_tot is not None and ni_tot is not None:
            if ni_tot <= 0:
                q -= 12
                cf_s = 28 if cfo_tot <= 0 else 52
                weakening.append(f"Cumulative net income negative ({raw.get('niTotal', '—')}).")
                evidence.append(f"CFO {raw.get('cfoTotal', '—')} / NI {raw.get('niTotal', '—')}")
            else:
                ratio = cfo_tot / ni_tot
                if ratio >= 0.9:
                    q += 16
                    cf_s += 24
                    improving.append(f"Strong cash conversion (CFO/NI {ratio:.2f}x).")
                elif ratio < 0.6:
                    q -= 10
                    cf_s -= 18
                    weakening.append(f"Weak cash conversion (CFO/NI {ratio:.2f}x).")
                else:
                    q += 6
                    cf_s += 8
                evidence.append(f"CFO/NI {ratio:.2f}x")

        if fcf_num is not None:
            if fcf_num > 0:
                q += 6
                cf_s += 12
                improving.append(f"Positive FCF ({raw.get('fcf', '—')}).")
            else:
                cf_s -= 10
                weakening.append(f"Negative FCF ({raw.get('fcf', '—')}).")
            evidence.append(f"FCF {raw.get('fcf', '—')}")

        if ic_num is not None:
            if ic_num >= 5.0:
                q += 12
                cf_s += 12
                improving.append(f"Solid interest coverage ({ic_num:.1f}x; passes -30% EBIT stress).")
            elif ic_num < 2.5 or stress_ok is False:
                q -= 14
                cf_s -= 20
                weakening.append(f"Tight debt service buffer (Int. Cov {ic_num:.1f}x).")
            evidence.append(f"Int. Cov {ic_num:.1f}x")

        if op_margin is not None:
            if sector_model == "CONSTRUCTION":
                if op_margin < 0.05:
                    q -= 8
                    weakening.append(f"Thin construction margin ({op_margin*100:.1f}%).")
                else:
                    q += 6
                    improving.append(f"Healthy construction margin ({op_margin*100:.1f}%).")
                monitor.append("Check order book, contract assets billing, and project margin trend in QR.")
            elif op_margin >= 0.12:
                q += 8
                improving.append(f"Strong operating margin ({op_margin*100:.1f}%).")
            evidence.append(f"Op. Margin {op_margin*100:.1f}%")

        if raw.get("receivablesAlert"):
            q -= 6
            weakening.append(f"Forensic watch: Receivables grew {raw.get('receivablesGrowth', 'fast')} vs revenue.")
            evidence.append(f"Receivables YoY {raw.get('receivablesGrowth', '—')}")

        quality_score = max(10, min(98, q))
        cashflow_score = max(10, min(98, cf_s))

    # 3. Valuation Pillar (HONEST: N/A when no real Fair Value band exists!)
    val_score: int | None = None
    upside_pct: float | None = None
    status = "UNVERIFIED"
    if price is not None and price > 0:
        if fl is not None and fh is not None and fl > 0 and fh >= fl and fv_src != "none":
            mid = (fl + fh) / 2.0
            upside_pct = round(((mid - price) / price) * 100.0, 1)
            if price <= fl * 1.02:
                val_score = 82
                status = "BUY ZONE"
            elif price <= mid:
                val_score = 68
                status = "PULLBACK"
            elif price <= fh:
                val_score = 52
                status = "FAIR VALUE"
            else:
                val_score = 28
                status = "OVERVALUED"
        else:
            # No real analyst consensus or CSV Fair Value -> DO NOT fabricate BUY ZONE!
            if sector_model in ("BANK", "REIT") and pb is not None and pb > 0:
                val_score = 78 if pb <= 1.0 else (62 if pb <= 1.4 else (45 if pb <= 1.9 else 30))
                status = "PULLBACK" if pb <= 1.3 else "NEUTRAL"
            else:
                val_score = None
                if ema20 is not None and ema50 is not None:
                    status = "UPTREND" if price >= ema20 >= ema50 else ("PULLBACK" if price < ema20 and price >= ema50 else "DOWNTREND")
                else:
                    status = "SYNCED"

    # 4. Timing & Trend Pillar (from real RSI14 & EMA20/EMA50)
    timing_score: int | None = None
    if rsi is not None:
        r = int(rsi)
        if 30 <= r <= 48:
            timing_score = 78
        elif r < 25:
            timing_score = 18  # Falling-knife penalty
        elif r < 30:
            timing_score = 55
        elif r <= 62:
            timing_score = 60
        elif r < 78:
            timing_score = 38
        else:
            timing_score = 15  # Extreme overbought

    trend_score: int | None = None
    if price is not None and ema20 is not None:
        if ema50 is not None:
            if price > ema20 > ema50:
                trend_score = 80
            elif price >= ema50:
                trend_score = 58
            else:
                trend_score = 30
        else:
            trend_score = 65 if price >= ema20 else 40

    if not improving:
        improving.append("No verified positive driver yet.")
    if not weakening:
        weakening.append("No balance-sheet red flag detected in cached statements.")
    if not monitor:
        monitor.append("Review next official Bursa Quarterly Report (QR) & announcements.")

    if conf_label == "INSUFFICIENT" or quality_score is None:
        verdict = "Unverified / Insufficient Data"
    elif quality_score >= 75 and (val_score is not None and val_score >= 65):
        verdict = "High Quality • Attractive"
    elif quality_score >= 75:
        verdict = "High Quality • No Margin-of-Safety FV" if val_score is None else "High Quality • Wait Entry"
    elif quality_score >= 55:
        verdict = "Mixed Quality • Monitor"
    else:
        verdict = "Caution • Weak Quality"

    return {
        "sectorModel": sector_model,
        "qualityScore": quality_score,
        "cashflowScore": cashflow_score,
        "valuationScore": val_score,
        "timingScore": timing_score,
        "trendScore": trend_score,
        "upsidePct": upside_pct,
        "status": status,
        "dataConfidence": conf_label,
        "confidenceScore": conf_score,
        "verdict": verdict,
        "improving": " ".join(improving[:2]),
        "weakening": " ".join(weakening[:2]),
        "evidence": " · ".join(evidence) if evidence else "No fundamental metrics cached yet.",
        "monitorNext": " ".join(monitor[:2]),
    }


def compute_conviction(pillars: dict[str, Any], weights: list[dict[str, Any]], blocked: bool) -> int | None:
    """Weighted conviction ONLY over pillars with real data; returns None if unverified."""
    if pillars.get("dataConfidence") == "INSUFFICIENT" or pillars.get("qualityScore") is None:
        return None
    w_map = {str(w.get("key") or ""): float(w.get("weight") or 0.0) for w in weights}
    pairs = [
        (pillars.get("qualityScore"), w_map.get("quality", 30.0)),
        (pillars.get("cashflowScore"), w_map.get("cashflow", 22.0)),
        (pillars.get("valuationScore"), w_map.get("valuation", 20.0)),
        (pillars.get("trendScore"), w_map.get("trend", 15.0)),
        (pillars.get("timingScore"), w_map.get("timing", 13.0)),
    ]
    num = 0.0
    den = 0.0
    for val, w in pairs:
        if val is not None and w > 0:
            num += float(val) * w
            den += w
    if den <= 0:
        return None
    score = num / den
    if blocked:
        score = min(score, 40.0)
    return int(round(max(1, min(98, score))))


def build_enriched_stocks() -> list[dict[str, Any]]:
    raw_stocks = query_all("SELECT * FROM stocks ORDER BY ticker")
    fund_map = load_fundamentals_map()
    qr_map = load_qr_map()
    manual_flags = get_manual_risk_flags()
    thresholds = get_setting("risk_thresholds", DEFAULT_RISK_THRESHOLDS)
    model_state = get_setting("model_state", {})
    weights = model_state.get("weights") or []
    watch_set = {r["ticker"] for r in query_all("SELECT ticker FROM watchlist")}

    # First pass: compute pillars for peer percentile
    temp: list[tuple[dict[str, Any], dict[str, Any] | None, dict[str, Any]]] = []
    sector_buckets: dict[str, list[float]] = {}
    for s in raw_stocks:
        tk = s["ticker"]
        f = fund_map.get(tk)
        pil = evaluate_four_pillars(s, f)
        if pil.get("qualityScore") is not None:
            sector_buckets.setdefault(pil["sectorModel"], []).append(float(pil["qualityScore"]))
        temp.append((s, f, pil))

    out: list[dict[str, Any]] = []
    for s, f, pil in temp:
        tk = s["ticker"]
        qr = qr_map.get(tk)
        if f is not None:
            f_view = {**f, "pillars": pil}
        else:
            f_view = {"sector_model": pil["sectorModel"], "pillars": pil, "raw": {}}

        rg = evaluate_risk_gate(
            stock=s,
            fund=f_view,
            qr_red_flags=(qr.get("redFlags") if qr else None),
            manual_flags=manual_flags,
            thresholds=thresholds,
        )
        # Peer percentile within same sector_model (requires >= 2 scored peers)
        peer_pct = None
        bucket = sector_buckets.get(pil["sectorModel"], [])
        if pil.get("qualityScore") is not None and len(bucket) >= 2:
            le = sum(1 for x in bucket if x <= float(pil["qualityScore"]))
            peer_pct = int(round((le / len(bucket)) * 100.0))
        pil["peerPercentile"] = peer_pct

        conv = compute_conviction(pil, weights, rg["blocked"])
        try:
            spark = json.loads(s.get("spark_json") or "[]")
        except Exception:
            spark = []

        out.append({
            "ticker": tk,
            "code": s["code"],
            "name": s["name"],
            "category": s["category"],
            "styleGroup": s["style_group"],
            "shariah": bool(s["shariah"]),
            "domain": s["domain"],
            "logo": s["logo"],
            "bg": s["bg"],
            "fg": s["fg"],
            "price": s["price"],
            "changePct": s["change_pct"],
            "high52w": s["high_52w"],
            "low52w": s["low_52w"],
            "drawdown52wPct": s["drawdown_52w_pct"],
            "ema20": s["ema20"],
            "ema50": s["ema50"],
            "rsi14": s["rsi14"],
            "adtvRm": s["adtv_rm"],
            "pe": s["pe"],
            "pb": s["pb"],
            "divYieldPct": s["div_yield_pct"],
            "fairLow": s["fair_low"],
            "fairHigh": s["fair_high"],
            "fairValueSource": s["fair_value_source"],
            "spark": spark,
            "priceSource": s["price_source"],
            "priceUpdatedAt": s["price_updated_at"],
            "metaSource": s["meta_source"],
            "note": s["note"],
            "status": pil["status"],
            "conv": conv,
            "pillars": pil,
            "risk": rg,
            "eligible": not rg["blocked"],
            "saved": tk in watch_set,
            "hasFundamentals": f is not None,
            "hasQr": qr is not None,
            "qrRedFlagCount": len(qr.get("redFlags", [])) if qr else 0,
        })
    return out


def get_eligible_top_picks(
    enriched_stocks: list[dict[str, Any]] | None = None,
    shariah_only: bool = False,
    limit: int = 3,
) -> list[dict[str, Any]]:
    """STRICT: zero fallback bypass! Returns ONLY stocks that pass the unified Risk Gate & have real conviction."""
    pool = enriched_stocks if enriched_stocks is not None else build_enriched_stocks()
    eligible = [
        s for s in pool
        if (not shariah_only or s["shariah"])
        and s["eligible"]
        and s["conv"] is not None
        and s["price"] is not None
        and s["price"] > 0
    ]
    eligible.sort(
        key=lambda x: (
            1 if x["status"] == "BUY ZONE" else 0,
            int(x["conv"] or 0),
            int((x["pillars"] or {}).get("qualityScore") or 0),
        ),
        reverse=True,
    )
    return eligible[:limit]


def log_daily_eval_snapshots(enriched_stocks: list[dict[str, Any]] | None = None) -> int:
    """Record immutable daily snapshot (UNIQUE ticker+snap_date) for real out-of-sample learning."""
    pool = enriched_stocks if enriched_stocks is not None else build_enriched_stocks()
    bench = get_setting("benchmark", {})
    klci_price = bench.get("price")
    today = today_myt_str()
    now = now_myt_str()
    logged = 0
    with tx(immediate=True) as conn:
        for s in pool:
            if s["price"] is None or s["price"] <= 0:
                continue
            pil = s["pillars"]
            if pil.get("dataConfidence") == "INSUFFICIENT":
                continue
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO eval_snapshots (
                    ticker, snap_date, logged_at, entry_price, category, sector_model,
                    quality_score, cashflow_score, valuation_score, trend_score, timing_score,
                    data_confidence, risk_blocked, verdict, klci_entry
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    s["ticker"], today, now, float(s["price"]), s["category"], pil["sectorModel"],
                    pil["qualityScore"], pil["cashflowScore"], pil["valuationScore"],
                    pil["trendScore"], pil["timingScore"], pil["dataConfidence"],
                    1 if s["risk"]["blocked"] else 0, pil["verdict"], klci_price,
                ),
            )
            if cur.rowcount == 1:
                logged += 1
    return logged


def _mature_old_snapshots() -> int:
    """Mark snapshots >= LEARNING_HORIZON_DAYS old as matured using latest real Yahoo price & KLCI."""
    rows = query_all("SELECT * FROM eval_snapshots WHERE matured = 0")
    if not rows:
        return 0
    today_dt = now_myt_dt().date()
    stocks_map = {r["ticker"]: r["price"] for r in query_all("SELECT ticker, price FROM stocks WHERE price IS NOT NULL")}
    klci_now = (get_setting("benchmark", {}) or {}).get("price")
    now = now_myt_str()
    matured_cnt = 0
    with tx(immediate=True) as conn:
        for snap in rows:
            try:
                sd = datetime.strptime(snap["snap_date"], "%Y-%m-%d").date()
            except Exception:
                continue
            if (today_dt - sd).days < LEARNING_HORIZON_DAYS:
                continue
            exit_p = stocks_map.get(snap["ticker"])
            if exit_p is None or exit_p <= 0 or float(snap["entry_price"]) <= 0:
                continue
            ret_pct = round(((exit_p - float(snap["entry_price"])) / float(snap["entry_price"])) * 100.0, 2)
            klci_ret = None
            if klci_now and snap.get("klci_entry") and float(snap["klci_entry"]) > 0:
                klci_ret = round(((float(klci_now) - float(snap["klci_entry"])) / float(snap["klci_entry"])) * 100.0, 2)
            conn.execute(
                "UPDATE eval_snapshots SET matured = 1, exit_price = ?, forward_ret_pct = ?, klci_ret_pct = ?, matured_at = ? WHERE id = ?",
                (exit_p, ret_pct, klci_ret, now, snap["id"]),
            )
            matured_cnt += 1
    return matured_cnt


def _compute_max_drawdown(returns: list[float]) -> float | None:
    if not returns:
        return None
    eq = 100.0
    peak = 100.0
    max_dd = 0.0
    for r in returns:
        eq *= (1.0 + r / 100.0)
        if eq > peak:
            peak = eq
        dd = ((eq - peak) / peak) * 100.0
        if dd < max_dd:
            max_dd = dd
    return round(max_dd, 2)


def run_learning_cycle(trigger: str = "manual") -> dict[str, Any]:
    """
    Honest Collect-Only / Walk-Forward Adaptive Engine:
    - Collects real evaluation snapshots (never uses fake hardcoded signals!)
    - Stays locked in COLLECT_ONLY mode until matured snapshots + real closed trades >= MIN_LEARNING_SAMPLES (30)
    - When unlocked, runs a 70/30 chronological walk-forward validation check before updating weights.
    """
    enriched = build_enriched_stocks()
    log_daily_eval_snapshots(enriched)
    _mature_old_snapshots()

    state = get_setting("model_state", {})
    baseline = get_setting("model_baseline", {})
    weights = state.get("weights") or baseline.get("weights") or []
    bench = get_setting("benchmark", {})
    klci_ret = bench.get("ret30d")

    snaps_total = (query_one("SELECT COUNT(*) AS c FROM eval_snapshots") or {"c": 0})["c"]
    matured_snaps = query_all("SELECT * FROM eval_snapshots WHERE matured = 1 ORDER BY snap_date ASC")
    closed_trades = query_all("SELECT * FROM closed_trades ORDER BY id ASC")

    # Prefer realized closed trades & matured out-of-sample snapshots; ZERO dummy fallbacks!
    samples: list[dict[str, Any]] = []
    source_used = "none"
    if matured_snaps:
        source_used = "matured_snapshots"
        for sp in matured_snaps:
            samples.append({
                "cat": sp["category"],
                "ret": float(sp["forward_ret_pct"] or 0.0),
                "scores": {
                    "quality": sp["quality_score"],
                    "cashflow": sp["cashflow_score"],
                    "valuation": sp["valuation_score"],
                    "trend": sp["trend_score"],
                    "timing": sp["timing_score"],
                },
            })
    if closed_trades:
        source_used = "matured+closed" if samples else "closed_trades"
        for tr in closed_trades:
            samples.append({
                "cat": tr["category"],
                "ret": float(tr["net_ret_pct"] or 0.0),
                "scores": {},
            })

    n = len(samples)
    rets = [x["ret"] for x in samples]
    win_rate = round((sum(1 for r in rets if r > 0) / n) * 100.0, 1) if n > 0 else None
    avg_ret = round(sum(rets) / n, 2) if n > 0 else None
    alpha = round(avg_ret - float(klci_ret), 2) if (avg_ret is not None and klci_ret is not None) else None
    max_dd = _compute_max_drawdown(rets)

    cat_buckets: dict[str, list[float]] = {}
    for x in samples:
        cat_buckets.setdefault(x["cat"], []).append(x["ret"])
    cat_acc = [
        {"cat": c, "rate": int(round((sum(1 for r in rs if r > 0) / len(rs)) * 100)), "n": len(rs)}
        for c, rs in sorted(cat_buckets.items(), key=lambda kv: len(kv[1]), reverse=True)[:6]
    ]

    min_n = int(MIN_LEARNING_SAMPLES)
    mode = "COLLECT_ONLY"
    guard = f"locked_{n}_of_{min_n}"
    note = f"Collecting real out-of-sample data ({n}/{min_n} matured/closed samples). Weights stay locked."

    # Walk-forward check unlocks only when matured snapshot samples with pillar scores reach min_n
    scored_samples = [x for x in samples if x["scores"]]
    if len(scored_samples) >= min_n:
        mode = "ADAPTIVE_ACTIVE"
        split = max(1, int(len(scored_samples) * 0.7))
        train = scored_samples[:split]
        val = scored_samples[split:]
        train_wins = sum(1 for x in train if x["ret"] > 0) / len(train)

        # Propose bounded weight adjustments from train split
        proposed = []
        for w in weights:
            k = w["key"]
            hi_r = [x["ret"] for x in train if (x["scores"].get(k) or 50) >= 65]
            lo_r = [x["ret"] for x in train if (x["scores"].get(k) or 50) < 65]
            edge = 0.0
            if hi_r:
                hr = sum(1 for r in hi_r if r > 0) / len(hi_r)
                lr = (sum(1 for r in lo_r if r > 0) / len(lo_r)) if lo_r else train_wins
                edge = hr - lr
            step = 1 if edge > 0.05 else (-1 if edge < -0.05 else 0)
            nw = max(8, min(40, int(w["weight"]) + step))
            proposed.append((w, nw))
        tot = sum(nw for _, nw in proposed) or 100
        norm = [int(round(nw * 100.0 / tot)) for _, nw in proposed]
        norm[0] = max(8, min(40, norm[0] + (100 - sum(norm))))

        def _val_avg(ws: list[tuple[str, float]]) -> float:
            picks = []
            for x in val:
                num = den = 0.0
                for k, wt in ws:
                    sv = x["scores"].get(k)
                    if sv is not None:
                        num += float(sv) * wt
                        den += wt
                if den > 0 and (num / den) >= 62.0:
                    picks.append(x["ret"])
            return (sum(picks) / len(picks)) if picks else 0.0

        base_val = _val_avg([(w["key"], float(w["weight"])) for w in weights])
        prop_val = _val_avg([(w["key"], float(nw)) for (w, _), nw in zip(proposed, norm)])

        if prop_val >= base_val:
            for (w, _), nw in zip(proposed, norm):
                d = nw - int(w["weight"])
                w["delta"] = round(float(w.get("delta") or 0.0) + d, 1)
                w["weight"] = nw
            guard = "wf_accepted"
            note = f"Walk-forward passed (val {prop_val:.2f}% >= base {base_val:.2f}%). Weights updated."
        else:
            guard = "wf_rejected"
            note = f"Walk-forward rejected update (val {prop_val:.2f}% < base {base_val:.2f}%). Kept previous weights."

    now = now_myt_str()
    new_state = {
        "mode": mode,
        "win_rate": win_rate,
        "avg_ret": avg_ret,
        "evaluated": n,
        "snapshots_total": snaps_total,
        "matured_count": len(matured_snaps),
        "closed_count": len(closed_trades),
        "min_samples": min_n,
        "klci_ret_30d": klci_ret,
        "alpha_vs_klci": alpha,
        "max_drawdown": max_dd,
        "last_cycle": now,
        "source_used": source_used,
        "cat_accuracy": cat_acc,
        "weights": weights,
        "note": note,
    }
    set_setting("model_state", new_state)

    with tx(immediate=True) as conn:
        conn.execute(
            """
            INSERT INTO learning_audit (
                ran_at, trigger, mode, source, samples, guard, win_rate, avg_ret, klci_ret, alpha_pct, max_dd_pct, note
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (now, trigger, mode, source_used, n, guard, win_rate, avg_ret, klci_ret, alpha, max_dd, note),
        )
    return new_state


def rollback_model() -> dict[str, Any]:
    base = get_setting("model_baseline")
    if not base:
        return {"ok": False, "detail": "No baseline model snapshot found."}
    now = now_myt_str()
    state = get_setting("model_state", {})
    state["weights"] = base["weights"]
    state["mode"] = "COLLECT_ONLY"
    state["last_cycle"] = now
    state["note"] = "Rolled back factor weights to baseline."
    set_setting("model_state", state)
    with tx(immediate=True) as conn:
        conn.execute(
            "INSERT INTO learning_audit (ran_at, trigger, mode, source, samples, guard, note) VALUES (?, 'rollback', 'COLLECT_ONLY', 'baseline', ?, 'rolled_back', ?)",
            (now, int(state.get("evaluated") or 0), state["note"]),
        )
    return {"ok": True, "model": state}


# ==============================================================================
# SECTION: PORTFOLIO
# ==============================================================================

PORTFOLIO_MIX = {
    "conservative": {"Dividend": 60, "Value": 30, "Growth": 10},
    "balanced": {"Dividend": 35, "Value": 35, "Growth": 30},
    "aggressive": {"Dividend": 15, "Value": 25, "Growth": 60},
}


def calc_bursa_fee_rm(trade_val_rm: float, fee_cfg: dict[str, Any] | None = None) -> float:
    """
    Exact Bursa Malaysia retail fee estimate per order:
    platform_fee + brokerage commission % + clearing fee % + stamp duty (RM1/RM1,000 block, rounded up, capped).
    """
    if trade_val_rm <= 0:
        return 0.0
    fc = fee_cfg or get_setting("fee_config", DEFAULT_FEE_CONFIG)
    platform = float(fc.get("platform_fee_rm", 3.00))
    comm = round(trade_val_rm * float(fc.get("commission_pct", 0.0003)), 2)
    clearing = round(trade_val_rm * float(fc.get("clearing_pct", 0.0003)), 2)
    blocks = math.ceil(trade_val_rm / 1000.0)
    stamp = min(float(fc.get("stamp_cap_rm", 1000.0)), blocks * float(fc.get("stamp_per_1k_rm", 1.00)))
    return round(platform + comm + clearing + stamp, 2)


def _classify_3(stock: dict[str, Any]) -> str:
    sg = str(stock.get("styleGroup") or "").lower()
    yld = stock.get("divYieldPct")
    if "growth" in sg:
        return "Growth"
    if "div" in sg or "etf" in sg or "reit" in sg or (yld is not None and float(yld) >= 4.5):
        return "Dividend"
    return "Value"


def build_plan(capital_rm: float, style: str = "balanced", shariah_only: bool = False) -> dict[str, Any]:
    """Build 100-unit Bursa lot allocation strictly from Risk-Gate-passed counters; reserves cash for exact fees."""
    cap = max(0.0, float(capital_rm or 0.0))
    st_key = style.lower().strip()
    if st_key not in PORTFOLIO_MIX:
        st_key = "balanced"
    mix = PORTFOLIO_MIX[st_key]
    fee_cfg = get_setting("fee_config", DEFAULT_FEE_CONFIG)

    eligible = [
        s for s in build_enriched_stocks()
        if s["eligible"]
        and (not shariah_only or s["shariah"])
        and s["price"] is not None and s["price"] > 0
        and s["conv"] is not None
    ]

    picks: list[dict[str, Any]] = []
    used: set[str] = set()
    total_cost = 0.0
    total_fees = 0.0

    for grp, pct in mix.items():
        budget = cap * (pct / 100.0)
        cands = sorted(
            [s for s in eligible if s["ticker"] not in used and _classify_3(s) == grp],
            key=lambda x: (int(x["conv"] or 0), int((x["pillars"] or {}).get("qualityScore") or 0)),
            reverse=True,
        )[: (3 if grp == "Growth" and st_key == "aggressive" else 2)]
        if not cands:
            continue
        per_pick = budget / len(cands)
        for s in cands:
            lot_cost = float(s["price"]) * 100.0
            lots = int(per_pick // lot_cost)
            while lots > 0:
                cost = round(lots * lot_cost, 2)
                fee = calc_bursa_fee_rm(cost, fee_cfg)
                if (total_cost + cost + total_fees + fee) <= cap:
                    used.add(s["ticker"])
                    total_cost = round(total_cost + cost, 2)
                    total_fees = round(total_fees + fee, 2)
                    picks.append({
                        "ticker": s["ticker"],
                        "code": s["code"],
                        "name": s["name"],
                        "group": grp,
                        "shariah": s["shariah"],
                        "price": float(s["price"]),
                        "lots": lots,
                        "cost": cost,
                        "fee": fee,
                        "conv": s["conv"],
                        "pe": s["pe"],
                        "divYieldPct": s["divYieldPct"],
                    })
                    break
                lots -= 1

    cash_left = round(max(0.0, cap - total_cost - total_fees), 2)
    y_num = sum((float(p["divYieldPct"]) * p["cost"]) for p in picks if p["divYieldPct"] is not None)
    y_den = sum(p["cost"] for p in picks if p["divYieldPct"] is not None)
    pe_num = sum((float(p["pe"]) * p["cost"]) for p in picks if p["pe"] is not None and p["pe"] > 0)
    pe_den = sum(p["cost"] for p in picks if p["pe"] is not None and p["pe"] > 0)

    grp_sum = {"Value": 0.0, "Growth": 0.0, "Dividend": 0.0}
    for p in picks:
        grp_sum[p["group"]] += p["cost"]
    inv = total_cost or 1.0

    return {
        "style": st_key,
        "shariahOnly": shariah_only,
        "capitalRm": round(cap, 2),
        "investedRm": total_cost,
        "estFeesRm": total_fees,
        "cashLeftRm": cash_left,
        "avgYieldPct": round(y_num / y_den, 2) if y_den > 0 else None,
        "avgPe": round(pe_num / pe_den, 1) if pe_den > 0 else None,
        "mixPct": {k: int(round((v / inv) * 100.0)) if total_cost > 0 else 0 for k, v in grp_sum.items()},
        "eligiblePoolCount": len(eligible),
        "picks": picks,
        "feeConfig": fee_cfg,
    }


def deploy_plan(capital_rm: float, style: str = "balanced", shariah_only: bool = False) -> dict[str, Any]:
    plan = build_plan(capital_rm, style, shariah_only)
    if not plan["picks"]:
        return {
            "ok": False,
            "detail": "No counters pass the Risk Gate (or capital is insufficient for 100-unit lots + Bursa fees). Sync live prices & fundamentals first.",
            "plan": plan,
        }
    now = now_myt_str()
    today = today_myt_str()
    klci_price = (get_setting("benchmark", {}) or {}).get("price")
    with tx(immediate=True) as conn:
        conn.execute("DELETE FROM paper_positions")
        conn.execute(
            "UPDATE paper_account SET capital_rm = ?, cash_rm = ?, total_fees_rm = ?, style = ?, shariah_only = ?, deployed_at = ? WHERE id = 1",
            (plan["capitalRm"], plan["cashLeftRm"], plan["estFeesRm"], plan["style"], 1 if shariah_only else 0, now),
        )
        for p in plan["picks"]:
            conn.execute(
                "INSERT INTO paper_positions (ticker, lots, avg_price, curr_price, entry_fees_rm, shariah, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (p["ticker"], p["lots"], p["price"], p["price"], p["fee"], 1 if p["shariah"] else 0, now),
            )
        equity = round(plan["cashLeftRm"] + plan["investedRm"], 2)
        conn.execute(
            "INSERT OR REPLACE INTO equity_curve (snap_date, equity_rm, cash_rm, market_val_rm, klci_price, recorded_at) VALUES (?, ?, ?, ?, ?, ?)",
            (today, equity, plan["cashLeftRm"], plan["investedRm"], klci_price, now),
        )
    return {"ok": True, "plan": plan, "portfolio": get_paper_state()}


def trade_lot(ticker: str, delta_lots: int) -> dict[str, Any]:
    """Buy (+N) or Sell (-N) 100-unit lots with exact Bursa fee checks; sells log real closed trades."""
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    if delta_lots == 0:
        return {"ok": False, "detail": "delta_lots cannot be 0."}

    stock = query_one("SELECT * FROM stocks WHERE ticker = ?", (tk,))
    if not stock or stock["price"] is None or float(stock["price"]) <= 0:
        return {"ok": False, "detail": f"No live Yahoo price available for {tk}."}
    price = float(stock["price"])
    fee_cfg = get_setting("fee_config", DEFAULT_FEE_CONFIG)
    now = now_myt_str()
    today = today_myt_str()

    if delta_lots > 0:
        # Enforce Risk Gate on new buys too!
        enriched_map = {s["ticker"]: s for s in build_enriched_stocks()}
        es = enriched_map.get(tk)
        if es and es["risk"]["blocked"]:
            return {"ok": False, "detail": f"Buy blocked by Risk Gate: {es['risk']['primaryReason']}"}
        val = round(price * 100.0 * delta_lots, 2)
        fee = calc_bursa_fee_rm(val, fee_cfg)
        total_req = round(val + fee, 2)
        with tx(immediate=True) as conn:
            acc = conn.execute("SELECT * FROM paper_account WHERE id = 1").fetchone()
            cash = float(acc["cash_rm"])
            if cash < total_req:
                return {"ok": False, "detail": f"Insufficient cash: need RM{total_req:.2f} (incl. RM{fee:.2f} fee), have RM{cash:.2f}."}
            pos = conn.execute("SELECT * FROM paper_positions WHERE ticker = ?", (tk,)).fetchone()
            if pos:
                old_lots = int(pos["lots"])
                new_lots = old_lots + delta_lots
                new_avg = round(((old_lots * 100.0 * float(pos["avg_price"])) + val) / (new_lots * 100.0), 4)
                new_efee = round(float(pos["entry_fees_rm"]) + fee, 2)
                conn.execute(
                    "UPDATE paper_positions SET lots = ?, avg_price = ?, curr_price = ?, entry_fees_rm = ?, updated_at = ? WHERE ticker = ?",
                    (new_lots, new_avg, price, new_efee, now, tk),
                )
            else:
                conn.execute(
                    "INSERT INTO paper_positions (ticker, lots, avg_price, curr_price, entry_fees_rm, shariah, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (tk, delta_lots, price, price, fee, int(stock["shariah"]), now),
                )
            conn.execute(
                "UPDATE paper_account SET cash_rm = ?, total_fees_rm = ? WHERE id = 1",
                (round(cash - total_req, 2), round(float(acc["total_fees_rm"]) + fee, 2)),
            )
    else:
        sell_lots = abs(delta_lots)
        with tx(immediate=True) as conn:
            acc = conn.execute("SELECT * FROM paper_account WHERE id = 1").fetchone()
            pos = conn.execute("SELECT * FROM paper_positions WHERE ticker = ?", (tk,)).fetchone()
            if not pos or int(pos["lots"]) < sell_lots:
                return {"ok": False, "detail": f"Insufficient lots held for {tk}."}
            old_lots = int(pos["lots"])
            avg_p = float(pos["avg_price"])
            proceeds = round(price * 100.0 * sell_lots, 2)
            exit_fee = calc_bursa_fee_rm(proceeds, fee_cfg)
            net_credit = round(proceeds - exit_fee, 2)
            prop_entry_fee = round(float(pos["entry_fees_rm"]) * (sell_lots / old_lots), 2)
            cost_basis = round(avg_p * 100.0 * sell_lots, 2)
            gross_pnl = round(proceeds - cost_basis, 2)
            total_trade_fees = round(prop_entry_fee + exit_fee, 2)
            net_pnl = round(gross_pnl - total_trade_fees, 2)
            net_ret_pct = round((net_pnl / (cost_basis + prop_entry_fee)) * 100.0, 2) if (cost_basis + prop_entry_fee) > 0 else 0.0

            rem_lots = old_lots - sell_lots
            if rem_lots == 0:
                conn.execute("DELETE FROM paper_positions WHERE ticker = ?", (tk,))
            else:
                conn.execute(
                    "UPDATE paper_positions SET lots = ?, curr_price = ?, entry_fees_rm = ?, updated_at = ? WHERE ticker = ?",
                    (rem_lots, price, round(float(pos["entry_fees_rm"]) - prop_entry_fee, 2), now, tk),
                )
            conn.execute(
                "UPDATE paper_account SET cash_rm = ?, total_fees_rm = ? WHERE id = 1",
                (round(float(acc["cash_rm"]) + net_credit, 2), round(float(acc["total_fees_rm"]) + exit_fee, 2)),
            )
            conn.execute(
                """
                INSERT INTO closed_trades (
                    ticker, category, lots, entry_price, exit_price, gross_pnl_rm, fees_rm, net_pnl_rm, net_ret_pct, reason, closed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'manual_sell', ?)
                """,
                (tk, stock["category"], sell_lots, avg_p, price, gross_pnl, total_trade_fees, net_pnl, net_ret_pct, now),
            )

    record_equity_point(today)
    return {"ok": True, "portfolio": get_paper_state()}


def record_equity_point(snap_date: str | None = None) -> None:
    st = get_paper_state()
    d = snap_date or today_myt_str()
    klci_p = (get_setting("benchmark", {}) or {}).get("price")
    with tx(immediate=True) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO equity_curve (snap_date, equity_rm, cash_rm, market_val_rm, klci_price, recorded_at) VALUES (?, ?, ?, ?, ?, ?)",
            (d, st["totalEquityRm"], st["cashRm"], st["marketValRm"], klci_p, now_myt_str()),
        )


def mark_to_market() -> dict[str, Any]:
    """Refresh curr_price of active positions strictly from real stored Yahoo prices (NO random simulation!)."""
    now = now_myt_str()
    with tx(immediate=True) as conn:
        rows = conn.execute("SELECT ticker FROM paper_positions").fetchall()
        for r in rows:
            sr = conn.execute("SELECT price FROM stocks WHERE ticker = ?", (r["ticker"],)).fetchone()
            if sr and sr["price"] is not None and float(sr["price"]) > 0:
                conn.execute("UPDATE paper_positions SET curr_price = ?, updated_at = ? WHERE ticker = ?", (float(sr["price"]), now, r["ticker"]))
    record_equity_point()
    return get_paper_state()


def get_paper_state() -> dict[str, Any]:
    acc = query_one("SELECT * FROM paper_account WHERE id = 1") or {"capital_rm": 10000.0, "cash_rm": 10000.0, "total_fees_rm": 0.0, "style": "balanced", "shariah_only": 0, "deployed_at": None}
    pos_rows = query_all("SELECT * FROM paper_positions ORDER BY ticker")
    mkt_val = 0.0
    cost_val = 0.0
    positions = []
    for p in pos_rows:
        lots = int(p["lots"])
        avg_p = float(p["avg_price"])
        cur_p = float(p["curr_price"])
        mv = round(lots * 100.0 * cur_p, 2)
        cv = round(lots * 100.0 * avg_p, 2)
        pnl = round(mv - cv - float(p["entry_fees_rm"] or 0.0), 2)
        mkt_val += mv
        cost_val += cv
        positions.append({
            "ticker": p["ticker"],
            "lots": lots,
            "avgPrice": avg_p,
            "currPrice": cur_p,
            "entryFeesRm": float(p["entry_fees_rm"] or 0.0),
            "marketValRm": mv,
            "netUnrealizedRm": pnl,
            "shariah": bool(p["shariah"]),
            "updatedAt": p["updated_at"],
        })
    cash = round(float(acc["cash_rm"]), 2)
    cap = round(float(acc["capital_rm"]), 2)
    eq = round(cash + mkt_val, 2)
    total_pnl = round(eq - cap, 2)
    total_ret_pct = round((total_pnl / cap) * 100.0, 2) if cap > 0 else 0.0

    curve = query_all("SELECT * FROM equity_curve ORDER BY snap_date ASC LIMIT 120")
    closed = query_all("SELECT * FROM closed_trades ORDER BY id DESC LIMIT 30")

    return {
        "capitalRm": cap,
        "cashRm": cash,
        "marketValRm": round(mkt_val, 2),
        "totalFeesRm": round(float(acc["total_fees_rm"]), 2),
        "totalEquityRm": eq,
        "totalPnlRm": total_pnl,
        "totalRetPct": total_ret_pct,
        "style": acc["style"],
        "shariahOnly": bool(acc["shariah_only"]),
        "deployedAt": acc["deployed_at"],
        "positions": positions,
        "equityCurve": curve,
        "closedTrades": closed,
        "feeConfig": get_setting("fee_config", DEFAULT_FEE_CONFIG),
    }


# ==============================================================================
# SECTION: TELEGRAM_BOT
# ==============================================================================

SCHEDULER_STATE: dict[str, Any] = {
    "alive": False,
    "last_tick_myt": None,
    "last_error": None,
}


def clean_bot_token(raw: str) -> str:
    t = str(raw or "").strip().strip('"').strip("'").replace(" ", "")
    if t.lower().startswith("bot") and ":" in t:
        t = t[3:]
    return t


def clean_chat_id(raw: str) -> str:
    return str(raw or "").strip().strip('"').strip("'").replace(" ", "")


def valid_hhmm(val: str, fallback: str) -> str:
    s = str(val or "").strip()
    if len(s) == 5 and s[2] == ":" and s[:2].isdigit() and s[3:].isdigit():
        hh, mm = int(s[:2]), int(s[3:])
        if 0 <= hh <= 23 and 0 <= mm <= 59:
            return f"{hh:02d}:{mm:02d}"
    return fallback


def mask_secret(val: str, keep_tail: int = 4) -> str:
    if not val:
        return ""
    return "*" * len(val) if len(val) <= keep_tail else "****" + val[-keep_tail:]


def get_credentials(cfg: dict[str, Any] | None = None) -> tuple[str, str, str]:
    c = cfg if cfg is not None else get_setting("telegram", DEFAULT_TG_SETTINGS)
    tok_app = clean_bot_token(c.get("bot_token", ""))
    chat_app = clean_chat_id(c.get("chat_id", ""))
    tok_env = clean_bot_token(os.getenv("TELEGRAM_BOT_TOKEN", ""))
    chat_env = clean_chat_id(os.getenv("TELEGRAM_CHAT_ID", ""))
    if tok_app and chat_app:
        return tok_app, chat_app, "app"
    tok = tok_app or tok_env
    chat = chat_app or chat_env
    src = "app" if tok_app else ("env" if tok_env else "none")
    return tok, chat, src


def public_config() -> dict[str, Any]:
    c = get_setting("telegram", DEFAULT_TG_SETTINGS)
    tok, chat, src = get_credentials(c)
    return {
        "has_token": bool(tok),
        "token_masked": mask_secret(tok, 4) if src == "app" else ("ENV" if src == "env" else ""),
        "token_source": src,
        "has_chat_id": bool(chat),
        "chat_id_masked": mask_secret(chat, 4) if chat else "",
        "enabled": bool(c.get("enabled", True)),
        "slots": c.get("slots", DEFAULT_TG_SETTINGS["slots"]),
        "times": c.get("times", DEFAULT_TG_SETTINGS["times"]),
        "scheduler_alive": bool(SCHEDULER_STATE["alive"]),
        "last_tick_myt": SCHEDULER_STATE["last_tick_myt"],
        "last_error": SCHEDULER_STATE["last_error"],
        "volume_persistent": VOLUME_MOUNTED,
        "allow_external_cron": ALLOW_EXTERNAL_CRON,
        "recent_claims": list_alert_claims(12),
    }


def _format_api_error(status_code: int, body: str) -> str:
    desc = ""
    try:
        desc = str(json.loads(body).get("description") or "").strip()
    except Exception:
        desc = (body or "")[:140]
    low = desc.lower()
    hint = ""
    if status_code == 401 or "unauthorized" in low:
        hint = "Verify Bot Token from @BotFather."
    elif "chat not found" in low:
        hint = "Send 'hi' to the bot first and verify your numeric Chat ID."
    elif status_code == 403 or "blocked" in low:
        hint = "Tap Start in Telegram or ensure bot is still inside the group/channel."
    return f"Telegram ({status_code}): {desc}" + (f" — {hint}" if hint else "")


def build_message(slot: str) -> str:
    """Single consolidated English message — strictly enforces Risk Gate (NO fallback bypass!)."""
    enriched = build_enriched_stocks()
    model = get_setting("model_state", {})
    bench = get_setting("benchmark", {})
    mode = model.get("mode", "COLLECT_ONLY")
    win_str = f"{float(model['win_rate']):.1f}% (n={model['evaluated']})" if model.get("win_rate") is not None else f"Collecting ({model.get('evaluated', 0)}/{model.get('min_samples', 30)})"
    klci_str = f"{bench['price']:.1f} ({bench['ret30d']:+.2f}% 30d)" if bench.get("price") is not None and bench.get("ret30d") is not None else "Not synced"

    all_picks = get_eligible_top_picks(enriched, shariah_only=False, limit=3)
    sh_picks = get_eligible_top_picks(enriched, shariah_only=True, limit=3)

    ok_cnt = sum(1 for s in enriched if s["eligible"])
    watch_cnt = sum(1 for s in enriched if s["risk"]["level"] == "WATCH")
    blk_cnt = sum(1 for s in enriched if s["risk"]["blocked"])

    header = {
        "morning": "BURSA PULSE • MORNING BRIEF",
        "midday": "BURSA PULSE • MIDDAY CHECK",
        "post": "BURSA PULSE • POST-MARKET SUMMARY",
        "test": "BURSA PULSE • TEST ALERT OK",
    }.get(slot, f"BURSA PULSE • {slot.upper()}")

    def _fmt_picks(title: str, picks: list[dict[str, Any]]) -> list[str]:
        if not picks:
            return [f"{title}:", "  — No counters currently pass the Risk & Data Confidence Gate."]
        out = [f"{title}:"]
        for i, p in enumerate(picks, 1):
            sc = "S" if p["shariah"] else "C"
            chg = f"{p['changePct']:+.1f}%" if p["changePct"] is not None else "—"
            adtv = f"RM{p['adtvRm']/1e6:.2f}M" if p["adtvRm"] is not None else "—"
            out.append(
                f"  {i}. {p['ticker']} ({p['code']}) [{sc}] | RM{p['price']:.2f} ({chg}) | Conv {p['conv']}% | RSI {p['rsi14'] or '—'} | ADTV {adtv}"
            )
        return out

    # List top newly/actively blocked risk alerts (up to 4)
    blocked_names = [
        f"  • {s['ticker']} ({s['code']}): {s['risk']['blockFlags'][0]}"
        for s in enriched
        if s["risk"]["blocked"] and "UNPRICED" not in s["risk"]["blockFlags"] and "INSUFFICIENT_DATA" not in s["risk"]["blockFlags"]
    ][:4]

    lines = [
        f"{header} ({APP_VERSION})",
        f"Time: {now_myt_str()}",
        f"FBM KLCI: {klci_str}",
        f"Gate Summary: {ok_cnt} Eligible · {watch_cnt} Watch · {blk_cnt} Blocked",
        f"AI Mode: {mode} | {win_str}",
        "",
        *_fmt_picks("ALL ELIGIBLE PICKS", all_picks),
        "",
        *_fmt_picks("SHARIAH ELIGIBLE PICKS", sh_picks),
    ]
    if blocked_names:
        lines += ["", "ACTIVE RISK BLOCKS (Excluded):", *blocked_names]

    lines += ["", "Educational screener only — not financial advice."]
    return "\n".join(lines)[:3950]


async def send_telegram_raw(text: str, cfg: dict[str, Any] | None = None) -> tuple[bool, str]:
    token, chat_id, _ = get_credentials(cfg)
    if not token or not chat_id:
        return False, "Bot Token or Chat ID missing."
    if ":" not in token:
        return False, "Invalid Bot Token format (must contain ':')."
    try:
        async with httpx.AsyncClient(timeout=20) as client:
            r = await client.post(
                f"https://api.telegram.org/bot{token}/sendMessage",
                json={"chat_id": chat_id, "text": str(text)[:3950], "disable_web_page_preview": True},
            )
            if r.status_code == 200:
                SCHEDULER_STATE["last_error"] = None
                return True, "Sent OK"
            err = _format_api_error(r.status_code, r.text)
            SCHEDULER_STATE["last_error"] = err
            return False, err
    except Exception as e:
        err = f"Connection failed: {str(e).replace(token, '****')}"
        SCHEDULER_STATE["last_error"] = err
        return False, err


async def dispatch_claimed_alert(claim_date: str, slot: str, text: str | None = None, bypass_claim: bool = False) -> dict[str, Any]:
    """
    Single atomic send path used by internal scheduler, optional external cron, and release alert.
    Guarantees AT-MOST-ONCE delivery per (claim_date, slot) in SQLite.
    """
    if not bypass_claim:
        if not claim_alert_slot(claim_date, slot, max_retries=2):
            return {"ok": True, "skipped": True, "detail": f"Already claimed/sent for {claim_date}:{slot}"}
    msg = text if text is not None else build_message(slot)
    sent, detail = await send_telegram_raw(msg)
    if not bypass_claim:
        finish_alert_claim(claim_date, slot, sent, detail)
    return {"ok": sent, "sent": sent, "skipped": False, "detail": detail}


def slot_due(now_dt: datetime, target_hhmm: str) -> bool:
    hh, mm = int(target_hhmm[:2]), int(target_hhmm[3:])
    target_m = hh * 60 + mm
    cur_m = now_dt.hour * 60 + now_dt.minute
    return target_m <= cur_m <= target_m + 3


async def send_release_alert_once() -> None:
    """Only send release alert when /app/data persistent volume is mounted (prevents deploy-loop spam)."""
    if not VOLUME_MOUNTED:
        return
    cfg = get_setting("telegram", DEFAULT_TG_SETTINGS)
    tok, chat, _ = get_credentials(cfg)
    if not (cfg.get("enabled") and tok and chat):
        return
    text = "\n".join([
        f"BURSA PULSE • CLEAN RESET DEPLOYED ({APP_VERSION})",
        f"Time: {now_myt_str()}",
        "",
        "• SQLite atomic database active (double alerts permanently locked).",
        "• Zero dummy prices/news/signals — unverified data stays honestly N/A.",
        "• Single fail-closed Risk Gate (52W DD, falling knife, ADTV, QR PDF red flags).",
        "• Consolidated English Morning Brief (no colliding 08:30 news slot).",
        "• Collect-Only AI Learning until 30 real out-of-sample samples exist.",
    ])
    await dispatch_claimed_alert("release", APP_VERSION, text=text)


# ==============================================================================
# SECTION: APP
# ==============================================================================

FUND_SYNC_STATE: dict[str, Any] = {
    "running": False,
    "done": 0,
    "total": 0,
    "last_at": None,
    "last_error": None,
}


def _run_batch_fundamentals_sync(limit: int = 12, only_missing: bool = True, smart_candidates: bool = False) -> dict[str, Any]:
    """Thread-safe fundamental sync. smart_candidates=True prioritizes liquid non-penny counters."""
    if not _FUND_SYNC_LOCK.acquire(blocking=False):
        return FUND_SYNC_STATE
    FUND_SYNC_STATE["running"] = True
    FUND_SYNC_STATE["last_error"] = None
    try:
        lim = max(1, min(60, int(limit)))
        if smart_candidates:
            fund_fresh = _cutoff_iso_utc(24.0 * 7.0)
            fund_cool = _cutoff_iso_utc(24.0)
            th = get_setting("risk_thresholds", DEFAULT_RISK_THRESHOLDS)
            min_p = float(th.get("min_price_rm", 0.20))
            min_adtv = float(th.get("min_adtv_rm", 500_000.0))
            max_dd = float(th.get("max_52w_drawdown_pct", 45.0))
            manual_flags = get_manual_risk_flags()
            excl_tks = [tk for tk, v in manual_flags.items() if v.get("exclude")]
            excl_sql = f" AND s.ticker NOT IN ({','.join('?' for _ in excl_tks)})" if excl_tks else ""
            params: list[Any] = [min_p, min_adtv, max_dd, fund_fresh, fund_cool, *excl_tks, lim]
            rows = query_all(
                f"""
                SELECT s.ticker
                FROM stocks s
                LEFT JOIN fundamentals f ON f.ticker = s.ticker
                WHERE s.price IS NOT NULL AND s.price >= ?
                  AND s.adtv_rm IS NOT NULL AND s.adtv_rm >= ?
                  AND (s.drawdown_52w_pct IS NULL OR s.drawdown_52w_pct < ?)
                  AND (f.ticker IS NULL OR s.fund_attempted_at IS NULL OR s.fund_attempted_at < ?)
                  AND (s.fund_fail_count < 3 OR s.fund_attempted_at IS NULL OR s.fund_attempted_at < ?)
                  {excl_sql}
                ORDER BY CASE WHEN f.ticker IS NULL THEN 0 ELSE 1 END,
                         s.adtv_rm DESC,
                         s.ticker ASC
                LIMIT ?
                """,
                tuple(params),
            )
        elif only_missing:
            rows = query_all(
                "SELECT ticker FROM stocks s WHERE NOT EXISTS (SELECT 1 FROM fundamentals f WHERE f.ticker = s.ticker) "
                "ORDER BY CASE WHEN s.price IS NOT NULL THEN 0 ELSE 1 END, COALESCE(s.adtv_rm, 0) DESC, s.ticker LIMIT ?",
                (lim,),
            )
        else:
            rows = query_all(
                "SELECT ticker FROM stocks ORDER BY CASE WHEN price IS NOT NULL THEN 0 ELSE 1 END, COALESCE(adtv_rm, 0) DESC, ticker LIMIT ?",
                (lim,),
            )
        FUND_SYNC_STATE["total"] = len(rows)
        done = 0
        for r in rows:
            try:
                res = fetch_fundamentals_yahoo(r["ticker"])
                if res:
                    done += 1
            except Exception as e:
                FUND_SYNC_STATE["last_error"] = str(e)[:140]
                with tx(immediate=True) as conn:
                    conn.execute(
                        "UPDATE stocks SET fund_attempted_at = ?, fund_fail_count = fund_fail_count + 1 WHERE ticker = ?",
                        (_now_iso_utc(), r["ticker"]),
                    )
            FUND_SYNC_STATE["done"] = done
            time.sleep(0.55)
        if rows:
            FUND_SYNC_STATE["last_at"] = now_myt_str()
            log_daily_eval_snapshots()
    finally:
        FUND_SYNC_STATE["running"] = False
        _FUND_SYNC_LOCK.release()
    return FUND_SYNC_STATE


async def _auto_price_worker() -> None:
    """
    Independent fast price worker:
    - Catch-up: drains unpriced Bursa queue in 24-ticker micro-batches (~2-3s each, ~1.8s pause) via HTTP v8 pool!
    - Market refresh: refreshes oldest priced counters every 5 mins during 08:55-17:20 MYT (Mon-Fri).
    - Honors transient 429 backoff without starving or skipping tickers!
    """
    global _PRICE_WAKE_EVENT
    _PRICE_WAKE_EVENT = asyncio.Event()
    await asyncio.sleep(2)
    last_refresh_ts = 0.0
    while True:
        try:
            if not bool(get_setting("auto_sync_enabled", True)):
                await asyncio.sleep(10)
                continue
            now_mono = time.monotonic()
            if now_mono < _PRICE_BACKOFF_UNTIL:
                wait_s = min(10.0, max(1.0, _PRICE_BACKOFF_UNTIL - now_mono))
                try:
                    await asyncio.wait_for(_PRICE_WAKE_EVENT.wait(), timeout=wait_s)
                    _PRICE_WAKE_EVENT.clear()
                except asyncio.TimeoutError:
                    pass
                continue

            now_dt = now_myt_dt()
            mins = now_dt.hour * 60 + now_dt.minute
            is_market_hours = (now_dt.weekday() < 5) and (535 <= mins <= 1040)
            q = await asyncio.to_thread(get_sync_queue_stats)

            sleep_s = 15.0
            if q["unpriced_pending"] > 0:
                st = await run_fast_price_batch_async(batch_size=24, concurrency=5, refresh_klci=False)
                sleep_s = 1.8 if int(st.get("updated") or 0) > 0 else 4.0
            elif is_market_hours and (now_mono - last_refresh_ts >= 300):
                await run_fast_price_batch_async(batch_size=30, concurrency=5, refresh_klci=True)
                last_refresh_ts = time.monotonic()
                sleep_s = 20.0
            elif (get_setting("benchmark", {}) or {}).get("price") is None:
                await asyncio.to_thread(sync_klci_benchmark)
                sleep_s = 30.0

            try:
                await asyncio.wait_for(_PRICE_WAKE_EVENT.wait(), timeout=sleep_s)
                _PRICE_WAKE_EVENT.clear()
            except asyncio.TimeoutError:
                pass
        except asyncio.CancelledError:
            raise
        except Exception as e:
            SCHEDULER_STATE["last_error"] = f"price_worker: {str(e)[:150]}"
            await asyncio.sleep(15)


async def _auto_fund_worker() -> None:
    """Independent gentle fundamentals worker — NEVER blocks or slows down price sync!"""
    global _FUND_WAKE_EVENT, _FUND_BACKOFF_UNTIL
    _FUND_WAKE_EVENT = asyncio.Event()
    await asyncio.sleep(6)
    while True:
        try:
            if not bool(get_setting("auto_sync_enabled", True)):
                await asyncio.sleep(15)
                continue
            now_mono = time.monotonic()
            if now_mono < _FUND_BACKOFF_UNTIL:
                try:
                    await asyncio.wait_for(_FUND_WAKE_EVENT.wait(), timeout=min(15.0, max(1.0, _FUND_BACKOFF_UNTIL - now_mono)))
                    _FUND_WAKE_EVENT.clear()
                except asyncio.TimeoutError:
                    pass
                continue

            q = await asyncio.to_thread(get_sync_queue_stats)
            sleep_s = 25.0
            if q["fund_candidates_pending"] > 0 and not FUND_SYNC_STATE["running"]:
                prev_err = FUND_SYNC_STATE.get("last_error")
                res = await asyncio.to_thread(_run_batch_fundamentals_sync, 2, True, True)
                if res.get("last_error") and "transient" in str(res.get("last_error")).lower() and res.get("last_error") != prev_err:
                    _FUND_BACKOFF_UNTIL = time.monotonic() + 45.0
                    sleep_s = 15.0
                else:
                    sleep_s = 5.0

            try:
                await asyncio.wait_for(_FUND_WAKE_EVENT.wait(), timeout=sleep_s)
                _FUND_WAKE_EVENT.clear()
            except asyncio.TimeoutError:
                pass
        except asyncio.CancelledError:
            raise
        except Exception as e:
            SCHEDULER_STATE["last_error"] = f"fund_worker: {str(e)[:150]}"
            await asyncio.sleep(20)


async def _scheduler_loop() -> None:
    SCHEDULER_STATE["alive"] = True
    try:
        while True:
            try:
                now_dt = now_myt_dt()
                SCHEDULER_STATE["last_tick_myt"] = now_dt.strftime("%Y-%m-%d %H:%M:%S MYT")
                if now_dt.weekday() < 5:  # Monday–Friday MYT
                    cfg = get_setting("telegram", DEFAULT_TG_SETTINGS)
                    tok, chat, _ = get_credentials(cfg)
                    if cfg.get("enabled") and tok and chat:
                        today_str = now_dt.strftime("%Y-%m-%d")
                        slots = cfg.get("slots", {})
                        times = cfg.get("times", {})
                        for slot in ("morning", "midday", "post"):
                            if not slots.get(slot):
                                continue
                            if not slot_due(now_dt, times.get(slot, "08:30")):
                                continue
                            # Atomic SQLite claim check BEFORE any side-effect or send
                            if not claim_alert_slot(today_str, slot, max_retries=2):
                                continue
                            if slot == "morning":
                                await asyncio.to_thread(sync_klci_benchmark)
                            if slot == "post":
                                await asyncio.to_thread(run_learning_cycle, "post_market_auto")
                            msg = await asyncio.to_thread(build_message, slot)
                            sent, detail = await send_telegram_raw(msg, cfg)
                            finish_alert_claim(today_str, slot, sent, detail)
            except Exception as e:
                SCHEDULER_STATE["last_error"] = str(e)[:200]
            await asyncio.sleep(25)
    finally:
        SCHEDULER_STATE["alive"] = False


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db(seed_universe=True)
    stocks_cnt = (query_one("SELECT COUNT(*) AS c FROM stocks") or {"c": 0})["c"]
    st = get_setting("sync_state", {})
    st["running"] = False
    st["total"] = stocks_cnt
    set_setting("sync_state", st)

    t_sched = asyncio.create_task(_scheduler_loop())
    t_price = asyncio.create_task(_auto_price_worker())
    t_fund = asyncio.create_task(_auto_fund_worker())
    asyncio.create_task(send_release_alert_once())
    try:
        yield
    finally:
        for t in (t_sched, t_price, t_fund):
            t.cancel()
        for t in (t_sched, t_price, t_fund):
            try:
                await t
            except asyncio.CancelledError:
                pass


app = FastAPI(title=f"Bursa Pulse {APP_VERSION}", lifespan=lifespan)


@app.exception_handler(Exception)
async def _unhandled_exc(request, exc):
    err_id = secrets.token_hex(4)
    msg = f"[{err_id}] {type(exc).__name__}: {str(exc)[:200]}"
    SCHEDULER_STATE["last_error"] = msg
    return JSONResponse(status_code=500, content={"ok": False, "error_id": err_id, "detail": msg})


# ---------- Static & PWA (Embedded — zero static/ folder required) ----------

@app.get("/", response_class=HTMLResponse)
def home():
    return HTMLResponse(
        content=HTML_PAGE,
        headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"},
    )


@app.get("/manifest.json")
def manifest():
    return JSONResponse(
        content=MANIFEST,
        headers={"Cache-Control": "no-store"},
    )


@app.get("/logo.png")
def logo_png():
    return Response(
        content=LOGO_PNG_BYTES,
        media_type="image/png",
        headers={"Cache-Control": "public, max-age=86400"},
    )


# ---------- Health & Screener ----------

@app.get("/health")
def health():
    return {
        "ok": True,
        "version": APP_VERSION,
        "time_myt": now_myt_str(),
        "storage": "sqlite",
        "db_path": str(DB_PATH),
        "volume_persistent": VOLUME_MOUNTED,
        "scheduler": SCHEDULER_STATE,
        "sync": _merged_sync_state(),
        "fund_sync": FUND_SYNC_STATE,
        "queue": get_sync_queue_stats(),
        "benchmark": get_setting("benchmark", {}),
        "allow_external_cron": ALLOW_EXTERNAL_CRON,
    }


@app.get("/api/screener")
def api_screener():
    enriched = build_enriched_stocks()
    return {
        "ok": True,
        "version": APP_VERSION,
        "stocks": enriched,
        "topRadarAll": get_eligible_top_picks(enriched, shariah_only=False, limit=1),
        "topRadarShariah": get_eligible_top_picks(enriched, shariah_only=True, limit=1),
        "model": get_setting("model_state", {}),
        "benchmark": get_setting("benchmark", {}),
        "sync": _merged_sync_state(),
        "fund_sync": FUND_SYNC_STATE,
        "queue": get_sync_queue_stats(),
        "thresholds": get_setting("risk_thresholds", DEFAULT_RISK_THRESHOLDS),
        "volume_persistent": VOLUME_MOUNTED,
    }


# ---------- Sync (Yahoo Finance) ----------

@app.post("/api/sync")
async def api_sync(background_tasks: BackgroundTasks, batch_size: int = 24, kick_fundamentals: bool = True):
    global _PRICE_BACKOFF_UNTIL
    set_setting("auto_sync_enabled", True)
    _PRICE_BACKOFF_UNTIL = 0.0
    if _PRICE_WAKE_EVENT is not None:
        _PRICE_WAKE_EVENT.set()
    if kick_fundamentals and _FUND_WAKE_EVENT is not None:
        _FUND_WAKE_EVENT.set()
    st = _merged_sync_state()
    if not _PRICE_SYNC_LOCK.locked():
        asyncio.create_task(run_fast_price_batch_async(max(5, min(40, int(batch_size))), 5, True))
    if kick_fundamentals and not _FUND_SYNC_LOCK.locked():
        background_tasks.add_task(_run_batch_fundamentals_sync, 4, True, True)
    return {"ok": True, "status": "started", "sync": st, "queue": get_sync_queue_stats()}


@app.post("/api/sync/retry-failed")
async def api_sync_retry_failed():
    set_setting("auto_sync_enabled", True)
    res = reset_failed_sync_cooldowns()
    if _PRICE_WAKE_EVENT is not None:
        _PRICE_WAKE_EVENT.set()
    if _FUND_WAKE_EVENT is not None:
        _FUND_WAKE_EVENT.set()
    if not _PRICE_SYNC_LOCK.locked():
        asyncio.create_task(run_fast_price_batch_async(24, 5, False))
    return {"ok": True, **res}


@app.post("/api/sync/auto")
def api_sync_auto(payload: dict):
    enabled = bool(payload.get("enabled", True))
    set_setting("auto_sync_enabled", enabled)
    if enabled:
        if _PRICE_WAKE_EVENT is not None:
            _PRICE_WAKE_EVENT.set()
        if _FUND_WAKE_EVENT is not None:
            _FUND_WAKE_EVENT.set()
    return {"ok": True, "enabled": enabled, "queue": get_sync_queue_stats()}


@app.get("/api/sync/status")
def api_sync_status():
    return {
        "sync": _merged_sync_state(),
        "fund_sync": FUND_SYNC_STATE,
        "queue": get_sync_queue_stats(),
        "benchmark": get_setting("benchmark", {}),
    }


@app.post("/api/sync/fundamentals")
def api_sync_fundamentals(background_tasks: BackgroundTasks, limit: int = 12, only_missing: bool = True):
    if FUND_SYNC_STATE["running"]:
        return {"ok": True, "status": "running", "fund_sync": FUND_SYNC_STATE}
    background_tasks.add_task(_run_batch_fundamentals_sync, limit, only_missing)
    return {"ok": True, "status": "started", "fund_sync": FUND_SYNC_STATE}


@app.post("/api/quote/{ticker}")
def api_quote(ticker: str):
    res = sync_single_quote(ticker)
    if not res.get("ok"):
        raise HTTPException(status_code=502, detail=res.get("detail") or "Quote fetch failed")
    return res


@app.get("/api/benchmark")
def api_benchmark(refresh: bool = False):
    b = sync_klci_benchmark() if refresh else get_setting("benchmark", {})
    return {"ok": True, "benchmark": b}


# ---------- Stock Detail, Fundamentals & QR PDF Scanner ----------

@app.get("/api/fundamentals/{ticker}")
def api_get_fundamentals(ticker: str, refresh: bool = False):
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    stock_row = query_one("SELECT * FROM stocks WHERE ticker = ?", (tk,))
    if not stock_row:
        raise HTTPException(status_code=404, detail=f"Ticker {tk} not found.")

    has_cache = query_one("SELECT ticker FROM fundamentals WHERE ticker = ?", (tk,)) is not None
    if refresh or not has_cache:
        fetch_fundamentals_yahoo(tk)

    enriched = build_enriched_stocks()
    es = next((x for x in enriched if x["ticker"] == tk), None)
    fund_map = load_fundamentals_map()
    qr_map = load_qr_map()
    f = fund_map.get(tk)
    qr = qr_map.get(tk)

    # Log immutable snapshot once daily ONLY when real data exists
    if es and es["price"] and es["pillars"]["dataConfidence"] != "INSUFFICIENT":
        log_daily_eval_snapshots([es])

    return {
        "ok": True,
        "ticker": tk,
        "stock": es,
        "fundamentals": f,
        "qr": qr,
    }


@app.post("/api/fundamentals/{ticker}/upload-qr")
async def api_upload_qr(ticker: str, file: UploadFile = File(...)):
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    if not query_one("SELECT ticker FROM stocks WHERE ticker = ?", (tk,)):
        raise HTTPException(status_code=404, detail=f"Ticker {tk} not found.")
    raw_bytes = await file.read()
    if not raw_bytes or len(raw_bytes) > 15 * 1024 * 1024:
        raise HTTPException(status_code=400, detail="PDF must be non-empty and <= 15MB.")
    parsed = extract_qr_pdf_metrics(raw_bytes, filename=file.filename or "qr.pdf")
    if not parsed.get("ok"):
        raise HTTPException(status_code=400, detail=parsed.get("detail") or "PDF parse failed.")

    with tx(immediate=True) as conn:
        conn.execute(
            """
            INSERT INTO qr_extracts (ticker, filename, pages_read, total_pages, extract_json, red_flags_json, uploaded_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(ticker) DO UPDATE SET
                filename = excluded.filename,
                pages_read = excluded.pages_read,
                total_pages = excluded.total_pages,
                extract_json = excluded.extract_json,
                red_flags_json = excluded.red_flags_json,
                uploaded_at = excluded.uploaded_at
            """,
            (
                tk, parsed["filename"], parsed["pagesRead"], parsed["totalPages"],
                json.dumps(parsed["extract"]), json.dumps(parsed["redFlags"]), parsed["uploadedAt"],
            ),
        )
    return {"ok": True, "ticker": tk, "qr": parsed}


# ---------- Risk Gate, Manual Flags & Live News ----------

@app.get("/api/risk")
def api_risk_overview():
    enriched = build_enriched_stocks()
    blocked = [s for s in enriched if s["risk"]["blocked"]]
    watched = [s for s in enriched if s["risk"]["level"] == "WATCH"]
    return {
        "ok": True,
        "thresholds": get_setting("risk_thresholds", DEFAULT_RISK_THRESHOLDS),
        "manualFlags": list(get_manual_risk_flags().values()),
        "blocked": blocked,
        "watched": watched,
    }


@app.post("/api/risk-thresholds")
def api_set_risk_thresholds(payload: dict):
    cur = get_setting("risk_thresholds", dict(DEFAULT_RISK_THRESHOLDS))
    for k in (
        "min_price_rm", "min_adtv_rm", "max_52w_drawdown_pct",
        "watch_52w_drawdown_pct", "max_daily_drop_pct",
        "rsi_oversold_block", "rsi_overbought_block",
    ):
        if k in payload:
            try:
                cur[k] = float(payload[k]) if "rsi" not in k else int(payload[k])
            except Exception:
                raise HTTPException(status_code=400, detail=f"Invalid numeric value for {k}")
    set_setting("risk_thresholds", cur)
    return {"ok": True, "thresholds": cur}


@app.post("/api/risk-flags")
def api_upsert_risk_flag(payload: dict):
    tk = str(payload.get("ticker") or "").strip().upper()
    if not tk:
        raise HTTPException(status_code=400, detail="Ticker is required.")
    if payload.get("remove"):
        delete_manual_risk_flag(tk)
    else:
        upsert_manual_risk_flag(
            ticker=tk,
            flag=str(payload.get("flag") or "LEGAL/DEBT"),
            reason=str(payload.get("reason") or "Manual governance/distress exclusion."),
            exclude=bool(payload.get("exclude", True)),
        )
    return {"ok": True, "flags": list(get_manual_risk_flags().values())}


@app.get("/api/news")
def api_get_news():
    rows = query_all("SELECT * FROM news_cache ORDER BY fetched_at DESC, published_at DESC LIMIT 40")
    return {"ok": True, "items": rows}


@app.post("/api/news/refresh")
def api_refresh_news():
    watch = [r["ticker"] for r in query_all("SELECT ticker FROM watchlist")]
    res = refresh_live_news(tickers=watch[:8] if watch else None, limit_tickers=8)
    rows = query_all("SELECT * FROM news_cache ORDER BY fetched_at DESC, published_at DESC LIMIT 40")
    return {**res, "items": rows}


# ---------- Watchlist, Stocks CRUD & CSV ----------

@app.post("/api/watchlist/toggle")
def api_toggle_watchlist(payload: dict):
    tk = str(payload.get("ticker") or "").strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    if not query_one("SELECT ticker FROM stocks WHERE ticker = ?", (tk,)):
        raise HTTPException(status_code=404, detail=f"Ticker {tk} not found.")
    exists = query_one("SELECT ticker FROM watchlist WHERE ticker = ?", (tk,))
    with tx(immediate=True) as conn:
        if exists:
            conn.execute("DELETE FROM watchlist WHERE ticker = ?", (tk,))
            saved = False
        else:
            conn.execute("INSERT INTO watchlist (ticker, added_at) VALUES (?, ?)", (tk, now_myt_str()))
            saved = True
    return {"ok": True, "ticker": tk, "saved": saved}


@app.post("/api/stocks")
def api_add_stock(payload: dict):
    tk = str(payload.get("ticker") or "").strip().upper()
    if not tk:
        raise HTTPException(status_code=400, detail="Ticker required.")
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    code = str(payload.get("code") or "").strip()
    if code.isdigit() and len(code) < 4:
        code = code.zfill(4)
    name = str(payload.get("name") or tk.replace(".KL", "")).strip()
    cat = str(payload.get("category") or "Main").strip()
    sh = 1 if payload.get("shariah") else 0
    fl = _safe_float(payload.get("fairLow"))
    fh = _safe_float(payload.get("fairHigh"))
    fv_src = "csv_manual" if (fl and fh and fl > 0 and fh >= fl) else "none"
    bg, fg = SECTOR_COLORS.get(cat, ("#334155", "#FFFFFF"))
    style_grp = _infer_style_meta(cat, tk)

    with tx(immediate=True) as conn:
        conn.execute(
            """
            INSERT INTO stocks (ticker, code, name, category, style_group, shariah, domain, logo, bg, fg, fair_low, fair_high, fair_value_source, meta_source)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'custom')
            ON CONFLICT(ticker) DO UPDATE SET
                code = CASE WHEN excluded.code != '' THEN excluded.code ELSE stocks.code END,
                name = excluded.name,
                category = excluded.category,
                style_group = excluded.style_group,
                shariah = excluded.shariah,
                fair_low = CASE WHEN excluded.fair_value_source = 'csv_manual' THEN excluded.fair_low ELSE stocks.fair_low END,
                fair_high = CASE WHEN excluded.fair_value_source = 'csv_manual' THEN excluded.fair_high ELSE stocks.fair_high END,
                fair_value_source = CASE WHEN excluded.fair_value_source = 'csv_manual' THEN 'csv_manual' ELSE stocks.fair_value_source END
            """,
            (tk, code, name, cat, style_grp, sh, str(payload.get("domain") or "").strip(), _smart_logo(tk, name), bg, fg, fl if fv_src != "none" else None, fh if fv_src != "none" else None, fv_src),
        )
    return {"ok": True, "ticker": tk}


@app.delete("/api/stocks/{ticker}")
def api_delete_stock(ticker: str):
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    with tx(immediate=True) as conn:
        conn.execute("DELETE FROM stocks WHERE ticker = ?", (tk,))
        conn.execute("DELETE FROM watchlist WHERE ticker = ?", (tk,))
    return {"ok": True, "deleted": tk}


@app.post("/api/upload-csv")
async def api_upload_csv(file: UploadFile = File(...), replace: bool = False):
    raw = (await file.read()).decode("utf-8-sig", errors="ignore")
    res = import_csv_text(raw, replace_universe=replace)
    if not res.get("ok"):
        raise HTTPException(status_code=400, detail=res.get("detail") or "Invalid CSV.")
    return res


# ---------- Portfolio Builder & Realistic Paper Trade ----------

@app.get("/api/portfolio/plan")
def api_portfolio_plan(capital: float = 10000.0, style: str = "balanced", shariah: bool = False):
    return {"ok": True, "plan": build_plan(capital, style, shariah)}


@app.get("/api/paper-trade")
def api_get_paper():
    return {"ok": True, "portfolio": get_paper_state()}


@app.post("/api/paper-trade/deploy")
def api_deploy_paper(payload: dict):
    res = deploy_plan(
        capital_rm=float(payload.get("capital") or 10000.0),
        style=str(payload.get("style") or "balanced"),
        shariah_only=bool(payload.get("shariah", False)),
    )
    if not res.get("ok"):
        raise HTTPException(status_code=400, detail=res.get("detail") or "Deploy failed.")
    return res


@app.post("/api/paper-trade/order")
def api_paper_order(payload: dict):
    res = trade_lot(
        ticker=str(payload.get("ticker") or ""),
        delta_lots=int(payload.get("delta_lots") or 0),
    )
    if not res.get("ok"):
        raise HTTPException(status_code=400, detail=res.get("detail") or "Order failed.")
    return res


@app.post("/api/paper-trade/mtm")
def api_paper_mtm():
    return {"ok": True, "portfolio": mark_to_market()}


@app.post("/api/settings/fees")
def api_set_fees(payload: dict):
    cur = get_setting("fee_config", dict(DEFAULT_FEE_CONFIG))
    for k in ("platform_fee_rm", "commission_pct", "clearing_pct", "stamp_per_1k_rm", "stamp_cap_rm"):
        if k in payload:
            try:
                cur[k] = float(payload[k])
            except Exception:
                raise HTTPException(status_code=400, detail=f"Invalid fee value for {k}")
    set_setting("fee_config", cur)
    return {"ok": True, "feeConfig": cur}


# ---------- AI Learning Engine (Collect-Only / Walk-Forward) ----------

@app.get("/api/learning")
def api_get_learning():
    return {
        "ok": True,
        "model": get_setting("model_state", {}),
        "snapshots": query_all("SELECT * FROM eval_snapshots ORDER BY id DESC LIMIT 30"),
        "closedTrades": query_all("SELECT * FROM closed_trades ORDER BY id DESC LIMIT 30"),
        "audit": query_all("SELECT * FROM learning_audit ORDER BY id DESC LIMIT 20"),
    }


@app.post("/api/learn")
def api_run_learn():
    m = run_learning_cycle(trigger="manual")
    return {"ok": True, "model": m}


@app.post("/api/learning/rollback")
def api_rollback():
    res = rollback_model()
    if not res.get("ok"):
        raise HTTPException(status_code=404, detail=res.get("detail") or "No baseline.")
    return res


# ---------- Telegram (In-App Setup, No PIN, Single Morning Slot, Atomic Lock) ----------

@app.get("/api/telegram/config")
def api_tg_get():
    return public_config()


@app.post("/api/telegram/config")
def api_tg_save(payload: dict):
    cur = get_setting("telegram", dict(DEFAULT_TG_SETTINGS))
    new_tok = clean_bot_token(payload.get("bot_token") or "")
    new_chat = clean_chat_id(payload.get("chat_id") or "")
    if new_tok and ":" not in new_tok:
        raise HTTPException(status_code=400, detail="Invalid Bot Token format (must contain ':').")
    if new_chat and not (new_chat.lstrip("-").isdigit() or new_chat.startswith("@")):
        raise HTTPException(status_code=400, detail="Invalid Chat ID (use numeric ID, -100..., or @channel).")
    if new_tok:
        cur["bot_token"] = new_tok
    if new_chat:
        cur["chat_id"] = new_chat
    if "enabled" in payload:
        cur["enabled"] = bool(payload["enabled"])
    if isinstance(payload.get("slots"), dict):
        cur_slots = cur.setdefault("slots", {})
        for k in ("morning", "midday", "post"):
            if k in payload["slots"]:
                cur_slots[k] = bool(payload["slots"][k])
    if isinstance(payload.get("times"), dict):
        cur_times = cur.setdefault("times", {})
        for k in ("morning", "midday", "post"):
            if k in payload["times"]:
                cur_times[k] = valid_hhmm(payload["times"][k], cur_times.get(k, "08:30"))
    set_setting("telegram", cur)
    return {"ok": True, "config": public_config()}


@app.get("/api/telegram/preview")
def api_tg_preview(slot: str = "morning"):
    return {"ok": True, "slot": slot, "text": build_message(slot)}


@app.post("/api/telegram/test")
async def api_tg_test(payload: dict | None = None):
    cfg = get_setting("telegram", dict(DEFAULT_TG_SETTINGS))
    if isinstance(payload, dict):
        ov_t = clean_bot_token(payload.get("bot_token") or "")
        ov_c = clean_chat_id(payload.get("chat_id") or "")
        if ov_t:
            cfg["bot_token"] = ov_t
        if ov_c:
            cfg["chat_id"] = ov_c
    msg = build_message("test")
    sent, detail = await send_telegram_raw(msg, cfg)
    return {"ok": sent, "sent": sent, "detail": detail}


@app.get("/api/telegram/diag")
async def api_tg_diag():
    info = public_config()
    tok, chat, src = get_credentials()
    if not tok:
        return {"ok": False, "config": info, "detail": "No Bot Token configured."}
    try:
        async with httpx.AsyncClient(timeout=12) as client:
            r = await client.get(f"https://api.telegram.org/bot{tok}/getMe")
            body = r.json() if "json" in (r.headers.get("content-type") or "") else {"raw": r.text[:160]}
            return {"ok": r.status_code == 200, "source": src, "has_chat_id": bool(chat), "getMe": body, "config": info}
    except Exception as e:
        return {"ok": False, "source": src, "detail": str(e).replace(tok, "****"), "config": info}


@app.post("/api/cron/alert")
async def api_legacy_cron_alert(slot: str = "morning"):
    """Disabled by default to prevent double alerts with internal scheduler."""
    if not ALLOW_EXTERNAL_CRON:
        return JSONResponse(
            status_code=410,
            content={
                "ok": False,
                "detail": "External cron disabled by default in Beta v3.0.3 because the internal scheduler owns alerts. Remove any external cron calling /api/cron/alert.",
            },
        )
    if slot not in ("morning", "midday", "post"):
        raise HTTPException(status_code=400, detail="slot must be morning, midday, or post")
    res = await dispatch_claimed_alert(today_myt_str(), slot)
    return res


@app.post("/api/reset")
def api_reset():
    reset_database_to_defaults()
    return {"ok": True, "version": APP_VERSION}
