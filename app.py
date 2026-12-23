"""Bursa Pulse Beta v3.0.1 — Single-file flat deploy (zero static/ folder, SQLite WAL, fail-closed Risk Gate)."""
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

APP_VERSION = "Beta v3.0.1"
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
    "name": "Bursa Pulse Beta v3.0.1",
    "short_name": "BursaPulse",
    "version": "Beta v3.0.1",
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
    "bGU9MS4wLCB1c2VyLXNjYWxhYmxlPW5vIiAvPgogIDx0aXRsZT5CdXJzYSBQdWxzZSBCZXRhIHYzLjAuMSDigJQgQ2xlYW4gUmlz"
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
    "aW4taC1zY3JlZW4gcHgtMy41IHB0LTMgcGItMjggcmVsYXRpdmUiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1iZyk7"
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
    "IGJvcmRlci13aGl0ZS8yNSI+djMuMC4xPC9zcGFuPgogICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8cCBpZD0iaGVhZGVyU3Vi"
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
    "ZT0iY3VycmVudENvbG9yIiBzdHJva2Utd2lkdGg9IjIiPjxwYXRoIGQ9Ik0xMiAzYTYgNiAwIDAgMCA5IDkgOSA5IDAgMSAxLTkt"
    "OVoiLz48L3N2Zz4KICAgICAgICA8L2J1dHRvbj4KICAgICAgPC9kaXY+CiAgICA8L2hlYWRlcj4KCiAgICA8IS0tIFNZTkMgUFJP"
    "R1JFU1MgQkFSIC0tPgogICAgPGRpdiBpZD0ic3luY0JhciIgY2xhc3M9ImhpZGRlbiBjYXJkIHJvdW5kZWQtMnhsIHB4LTMgcHkt"
    "MiBtYi0zIj4KICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1iZXR3ZWVuIHRleHQtWzEwcHhdIGZv"
    "bnQtc2VtaWJvbGQiPgogICAgICAgIDxzcGFuIGlkPSJzeW5jQmFyVGV4dCI+U3luY2luZy4uLjwvc3Bhbj4KICAgICAgICA8c3Bh"
    "biBpZD0ic3luY0Jhck1ldGEiIGNsYXNzPSJmb250LW1vbm8tbnVtIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+MC8w"
    "PC9zcGFuPgogICAgICA8L2Rpdj4KICAgICAgPGRpdiBjbGFzcz0idy1mdWxsIGgtMS41IHJvdW5kZWQtZnVsbCBtdC0xLjUgb3Zl"
    "cmZsb3ctaGlkZGVuIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0zKTsiPgogICAgICAgIDxkaXYgaWQ9"
    "InN5bmNCYXJGaWxsIiBjbGFzcz0iaC1mdWxsIHJvdW5kZWQtZnVsbCB0cmFuc2l0aW9uLWFsbCBkdXJhdGlvbi0zMDAiIHN0eWxl"
    "PSJ3aWR0aDogMCU7IGJhY2tncm91bmQtY29sb3I6ICNEOTA0MTY7Ij48L2Rpdj4KICAgICAgPC9kaXY+CiAgICA8L2Rpdj4KCiAg"
    "ICA8IS0tID09PT09PT09PT09PT09PT09IFRBQiAxOiBTQ1JFRU5FUiA9PT09PT09PT09PT09PT09PSAtLT4KICAgIDxtYWluIGlk"
    "PSJ0YWItc2NyZWVuZXIiIGNsYXNzPSJzcGFjZS15LTMiPgogICAgICA8c2VjdGlvbiBjbGFzcz0iY2FyZCByb3VuZGVkLVsyNHB4"
    "XSBwLTQgc3BhY2UteS0zIj4KICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWJldHdlZW4gZ2Fw"
    "LTIgZmxleC13cmFwIj4KICAgICAgICAgIDxkaXYgY2xhc3M9ImlubGluZS1mbGV4IGl0ZW1zLWNlbnRlciBnYXAtMS41IHB4LTIu"
    "NSBweS0xIHJvdW5kZWQtZnVsbCB0ZXh0LVsxMC41cHhdIGZvbnQtc2VtaWJvbGQiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2"
    "YXIoLS1zdXJmYWNlLTIpOyI+CiAgICAgICAgICAgIDxzcGFuIGlkPSJzZXNzaW9uRG90IiBjbGFzcz0idy0yIGgtMiByb3VuZGVk"
    "LWZ1bGwiPjwvc3Bhbj4KICAgICAgICAgICAgPHNwYW4gaWQ9InNlc3Npb25MYmwiPkNoZWNraW5nIE1ZVC4uLjwvc3Bhbj4KICAg"
    "ICAgICAgIDwvZGl2PgogICAgICAgICAgPHNwYW4gaWQ9ImtsY2lQaWxsIiBjbGFzcz0icHgtMi41IHB5LTEgcm91bmRlZC1mdWxs"
    "IHRleHQtWzEwcHhdIGZvbnQtbW9uby1udW0gZm9udC1ib2xkIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFj"
    "ZS0yKTsgY29sb3I6IHZhcigtLXN1YnRleHQpOyI+S0xDSTogTi9BPC9zcGFuPgogICAgICAgIDwvZGl2PgoKICAgICAgICA8IS0t"
    "IDQgUmlzay1HYXRlIFNlZ21lbnRzIC0tPgogICAgICAgIDxkaXYgY2xhc3M9ImdyaWQgZ3JpZC1jb2xzLTQgZ2FwLTEuNSI+CiAg"
    "ICAgICAgICA8YnV0dG9uIHR5cGU9ImJ1dHRvbiIgZGF0YS1nZmlsdGVyPSJFTElHSUJMRSIgY2xhc3M9ImdzZWcgcm91bmRlZC0y"
    "eGwgcC0yIHRleHQtbGVmdCBhY3RpdmU6c2NhbGUtOTUgdHJhbnNpdGlvbi10cmFuc2Zvcm0iIHN0eWxlPSJiYWNrZ3JvdW5kLWNv"
    "bG9yOiB2YXIoLS1vay1zb2Z0KTsgYm9yZGVyOiAxLjVweCBzb2xpZCB0cmFuc3BhcmVudDsiPgogICAgICAgICAgICA8cCBjbGFz"
    "cz0idGV4dC1bOXB4XSBmb250LWJvbGQgdXBwZXJjYXNlIiBzdHlsZT0iY29sb3I6IHZhcigtLW9rLWluayk7Ij5FbGlnaWJsZTwv"
    "cD4KICAgICAgICAgICAgPHAgaWQ9ImNudE9rIiBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LWJhc2UgZm9udC1leHRyYWJvbGQi"
    "IHN0eWxlPSJjb2xvcjogdmFyKC0tb2staW5rKTsiPjA8L3A+CiAgICAgICAgICA8L2J1dHRvbj4KICAgICAgICAgIDxidXR0b24g"
    "dHlwZT0iYnV0dG9uIiBkYXRhLWdmaWx0ZXI9IldBVENIIiBjbGFzcz0iZ3NlZyByb3VuZGVkLTJ4bCBwLTIgdGV4dC1sZWZ0IGFj"
    "dGl2ZTpzY2FsZS05NSB0cmFuc2l0aW9uLXRyYW5zZm9ybSIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXdhdGNoLXNv"
    "ZnQpOyBib3JkZXI6IDEuNXB4IHNvbGlkIHRyYW5zcGFyZW50OyI+CiAgICAgICAgICAgIDxwIGNsYXNzPSJ0ZXh0LVs5cHhdIGZv"
    "bnQtYm9sZCB1cHBlcmNhc2UiIHN0eWxlPSJjb2xvcjogdmFyKC0td2F0Y2gtaW5rKTsiPldhdGNoPC9wPgogICAgICAgICAgICA8"
    "cCBpZD0iY250V2F0Y2giIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQtYmFzZSBmb250LWV4dHJhYm9sZCIgc3R5bGU9ImNvbG9y"
    "OiB2YXIoLS13YXRjaC1pbmspOyI+MDwvcD4KICAgICAgICAgIDwvYnV0dG9uPgogICAgICAgICAgPGJ1dHRvbiB0eXBlPSJidXR0"
    "b24iIGRhdGEtZ2ZpbHRlcj0iQkxPQ0tFRCIgY2xhc3M9ImdzZWcgcm91bmRlZC0yeGwgcC0yIHRleHQtbGVmdCBhY3RpdmU6c2Nh"
    "bGUtOTUgdHJhbnNpdGlvbi10cmFuc2Zvcm0iIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1ibGstc29mdCk7IGJvcmRl"
    "cjogMS41cHggc29saWQgdHJhbnNwYXJlbnQ7Ij4KICAgICAgICAgICAgPHAgY2xhc3M9InRleHQtWzlweF0gZm9udC1ib2xkIHVw"
    "cGVyY2FzZSIgc3R5bGU9ImNvbG9yOiB2YXIoLS1ibGstaW5rKTsiPkJsb2NrZWQ8L3A+CiAgICAgICAgICAgIDxwIGlkPSJjbnRC"
    "bGsiIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQtYmFzZSBmb250LWV4dHJhYm9sZCIgc3R5bGU9ImNvbG9yOiB2YXIoLS1ibGst"
    "aW5rKTsiPjA8L3A+CiAgICAgICAgICA8L2J1dHRvbj4KICAgICAgICAgIDxidXR0b24gdHlwZT0iYnV0dG9uIiBkYXRhLWdmaWx0"
    "ZXI9IlVOUFJJQ0VEIiBjbGFzcz0iZ3NlZyByb3VuZGVkLTJ4bCBwLTIgdGV4dC1sZWZ0IGFjdGl2ZTpzY2FsZS05NSB0cmFuc2l0"
    "aW9uLXRyYW5zZm9ybSIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UtMik7IGJvcmRlcjogMS41cHggc29s"
    "aWQgdHJhbnNwYXJlbnQ7Ij4KICAgICAgICAgICAgPHAgY2xhc3M9InRleHQtWzlweF0gZm9udC1ib2xkIHVwcGVyY2FzZSIgc3R5"
    "bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPk5vIERhdGE8L3A+CiAgICAgICAgICAgIDxwIGlkPSJjbnRVbnAiIGNsYXNzPSJm"
    "b250LW1vbm8tbnVtIHRleHQtYmFzZSBmb250LWV4dHJhYm9sZCI+MDwvcD4KICAgICAgICAgIDwvYnV0dG9uPgogICAgICAgIDwv"
    "ZGl2PgoKICAgICAgICA8IS0tIFRvcCBFbGlnaWJsZSBSYWRhciAoU1RSSUNUOiBSaXNrLUdhdGUgUGFzc2VkIE9ubHkpIC0tPgog"
    "ICAgICAgIDxkaXYgaWQ9InRvcFJhZGFyV3JhcCIgY2xhc3M9InJvdW5kZWQtMnhsIHAtMyIgc3R5bGU9ImJhY2tncm91bmQtY29s"
    "b3I6IHZhcigtLXN1cmZhY2UtMik7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7Ij48L2Rpdj4KICAgICAgPC9zZWN0"
    "aW9uPgoKICAgICAgPCEtLSBTZWFyY2ggJiBWaWV3IFN3aXRjaCAtLT4KICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50"
    "ZXIgZ2FwLTIiPgogICAgICAgIDxkaXYgY2xhc3M9InJlbGF0aXZlIGZsZXgtMSI+CiAgICAgICAgICA8c3ZnIGNsYXNzPSJ3LTQg"
    "aC00IGFic29sdXRlIGxlZnQtMyB0b3AtMS8yIC10cmFuc2xhdGUteS0xLzIgcG9pbnRlci1ldmVudHMtbm9uZSIgc3R5bGU9ImNv"
    "bG9yOiB2YXIoLS1zdWJ0ZXh0KTsiIHZpZXdCb3g9IjAgMCAyNCAyNCIgZmlsbD0ibm9uZSIgc3Ryb2tlPSJjdXJyZW50Q29sb3Ii"
    "IHN0cm9rZS13aWR0aD0iMiI+PGNpcmNsZSBjeD0iMTEiIGN5PSIxMSIgcj0iOCIvPjxwYXRoIGQ9Im0yMSAyMS00LjMtNC4zIi8+"
    "PC9zdmc+CiAgICAgICAgICA8aW5wdXQgaWQ9InNlYXJjaElucHV0IiB0eXBlPSJ0ZXh0IiBwbGFjZWhvbGRlcj0iU2VhcmNoIHRp"
    "Y2tlciwgNC1kaWdpdCBjb2RlLCBvciBuYW1lLi4uIiBjbGFzcz0idy1mdWxsIHJvdW5kZWQteGwgcHktMiBwbC05IHByLTggdGV4"
    "dC14cyBmb250LW1lZGl1bSBmb2N1czpvdXRsaW5lLW5vbmUiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNl"
    "KTsgY29sb3I6IHZhcigtLXRleHQpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyIgLz4KICAgICAgICAgIDxidXR0"
    "b24gaWQ9ImNsZWFyU2VhcmNoQnRuIiB0eXBlPSJidXR0b24iIGNsYXNzPSJoaWRkZW4gYWJzb2x1dGUgcmlnaHQtMiB0b3AtMS8y"
    "IC10cmFuc2xhdGUteS0xLzIgdy01IGgtNSByb3VuZGVkLWZ1bGwgdGV4dC1bMTBweF0gaXRlbXMtY2VudGVyIGp1c3RpZnktY2Vu"
    "dGVyIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgY29sb3I6IHZhcigtLXN1YnRleHQpOyI+4pyV"
    "PC9idXR0b24+CiAgICAgICAgPC9kaXY+CiAgICAgICAgPGRpdiBjbGFzcz0iaW5saW5lLWZsZXggcC0wLjUgcm91bmRlZC14bCBz"
    "aHJpbmstMCIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1i"
    "b3JkZXIpOyI+CiAgICAgICAgICA8YnV0dG9uIHR5cGU9ImJ1dHRvbiIgZGF0YS12aWV3PSJsaXN0IiBjbGFzcz0idmlldy1idG4g"
    "cHgtMi41IGgtNyByb3VuZGVkLVsxMHB4XSB0ZXh0LVsxMHB4XSBmb250LWJvbGQiPkxpc3Q8L2J1dHRvbj4KICAgICAgICAgIDxi"
    "dXR0b24gdHlwZT0iYnV0dG9uIiBkYXRhLXZpZXc9ImdyaWQiIGNsYXNzPSJ2aWV3LWJ0biBweC0yLjUgaC03IHJvdW5kZWQtWzEw"
    "cHhdIHRleHQtWzEwcHhdIGZvbnQtYm9sZCI+MsOXMjwvYnV0dG9uPgogICAgICAgIDwvZGl2PgogICAgICA8L2Rpdj4KCiAgICAg"
    "IDxkaXYgaWQ9ImNhdENoaXBzIiBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIgZ2FwLTEuNSBvdmVyZmxvdy14LWF1dG8gbm8tc2Ny"
    "b2xsYmFyIHBiLTAuNSI+PC9kaXY+CgogICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWJldHdlZW4g"
    "cHgtMC41Ij4KICAgICAgICA8cCBjbGFzcz0idGV4dC1bMTAuNXB4XSBmb250LWJvbGQgdXBwZXJjYXNlIHRyYWNraW5nLXdpZGVy"
    "IiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+Q291bnRlcnMgPHNwYW4gaWQ9Imxpc3RDb3VudCIgY2xhc3M9ImZvbnQt"
    "bW9uby1udW0gbWwtMSI+MDwvc3Bhbj48L3A+CiAgICAgICAgPGJ1dHRvbiBpZD0iY2xlYXJHYXRlQnRuIiB0eXBlPSJidXR0b24i"
    "IGNsYXNzPSJoaWRkZW4gdGV4dC1bMTAuNXB4XSBmb250LWJvbGQiIHN0eWxlPSJjb2xvcjogdmFyKC0tYnJhbmQpOyI+U2hvdyBh"
    "bGw8L2J1dHRvbj4KICAgICAgPC9kaXY+CgogICAgICA8ZGl2IGlkPSJzdG9ja0NvbnRhaW5lciI+PC9kaXY+CiAgICAgIDxkaXYg"
    "aWQ9InNjcmVlbmVyRW1wdHkiIGNsYXNzPSJoaWRkZW4gY2FyZCByb3VuZGVkLTJ4bCBwLTYgdGV4dC1jZW50ZXIgc3BhY2UteS0y"
    "Ij4KICAgICAgICA8cCBjbGFzcz0idGV4dC1zbSBmb250LWJvbGQiPk5vIG1hdGNoaW5nIGNvdW50ZXJzPC9wPgogICAgICAgIDxw"
    "IGNsYXNzPSJ0ZXh0LVsxMXB4XSIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPkFkanVzdCBmaWx0ZXJzIG9yIHRhcCBT"
    "eW5jIExpdmUgdG8gcHVsbCBZYWhvbyBGaW5hbmNlICguS0wpIHF1b3Rlcy48L3A+CiAgICAgIDwvZGl2PgogICAgPC9tYWluPgoK"
    "ICAgIDwhLS0gPT09PT09PT09PT09PT09PT0gVEFCIDI6IFJJU0sgJiBGRUVEID09PT09PT09PT09PT09PT09IC0tPgogICAgPHNl"
    "Y3Rpb24gaWQ9InRhYi1yaXNrIiBjbGFzcz0iaGlkZGVuIHNwYWNlLXktMyI+CiAgICAgIDxkaXYgY2xhc3M9ImNhcmQgcm91bmRl"
    "ZC1bMjRweF0gcC00IHNwYWNlLXktMyI+CiAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1iZXR3"
    "ZWVuIj4KICAgICAgICAgIDxkaXY+CiAgICAgICAgICAgIDxoMiBjbGFzcz0iZm9udC1kaXNwbGF5IHRleHQtYmFzZSBmb250LWV4"
    "dHJhYm9sZCB0cmFja2luZy10aWdodCI+UmlzayBHYXRlIE1vbml0b3I8L2gyPgogICAgICAgICAgICA8cCBjbGFzcz0idGV4dC1b"
    "MTAuNXB4XSIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPkZhaWwtY2xvc2VkIGJsb2NrcyBhcHBsaWVkIHRvIFJhZGFy"
    "LCBQb3J0Zm9saW8gJmFtcDsgVGVsZWdyYW08L3A+CiAgICAgICAgICA8L2Rpdj4KICAgICAgICAgIDxzcGFuIGlkPSJyaXNrU3Vt"
    "bWFyeVBpbGwiIGNsYXNzPSJwaWxsIGZvbnQtbW9uby1udW0iIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1ibGstc29m"
    "dCk7IGNvbG9yOiB2YXIoLS1ibGstaW5rKTsiPjAgQmxvY2tlZDwvc3Bhbj4KICAgICAgICA8L2Rpdj4KCiAgICAgICAgPCEtLSBB"
    "ZGQgTWFudWFsIEdvdmVybmFuY2UgRmxhZyAtLT4KICAgICAgICA8Zm9ybSBpZD0ibWFudWFsRmxhZ0Zvcm0iIGNsYXNzPSJyb3Vu"
    "ZGVkLTJ4bCBwLTMgc3BhY2UteS0yIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsiPgogICAgICAg"
    "ICAgPHAgY2xhc3M9InRleHQtWzEwcHhdIGZvbnQtYm9sZCB1cHBlcmNhc2UgdHJhY2tpbmctd2lkZXIiIHN0eWxlPSJjb2xvcjog"
    "dmFyKC0tc3VidGV4dCk7Ij5BZGQgTWFudWFsIEdvdmVybmFuY2UgLyBMZWdhbCBGbGFnPC9wPgogICAgICAgICAgPGRpdiBjbGFz"
    "cz0iZ3JpZCBncmlkLWNvbHMtMyBnYXAtMS41Ij4KICAgICAgICAgICAgPGlucHV0IGlkPSJyZlRpY2tlciIgcmVxdWlyZWQgcGxh"
    "Y2Vob2xkZXI9IjAxMzggb3IgTVlFRy5LTCIgY2xhc3M9ImNvbC1zcGFuLTIgcm91bmRlZC14bCBweC0yLjUgcHktMiB0ZXh0LXhz"
    "IGZvbnQtbW9uby1udW0gZm9jdXM6b3V0bGluZS1ub25lIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZSk7"
    "IGNvbG9yOiB2YXIoLS10ZXh0KTsgYm9yZGVyOiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsiIC8+CiAgICAgICAgICAgIDxzZWxl"
    "Y3QgaWQ9InJmVHlwZSIgY2xhc3M9InJvdW5kZWQteGwgcHgtMiBweS0yIHRleHQtWzExcHhdIGZvbnQtYm9sZCBmb2N1czpvdXRs"
    "aW5lLW5vbmUiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlKTsgY29sb3I6IHZhcigtLXRleHQpOyBib3Jk"
    "ZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyI+CiAgICAgICAgICAgICAgPG9wdGlvbj5MRUdBTC9ERUJUPC9vcHRpb24+CiAg"
    "ICAgICAgICAgICAgPG9wdGlvbj5QTjE3L0dOMzwvb3B0aW9uPgogICAgICAgICAgICAgIDxvcHRpb24+QVVESVQ8L29wdGlvbj4K"
    "ICAgICAgICAgICAgICA8b3B0aW9uPkRJTFVUSU9OPC9vcHRpb24+CiAgICAgICAgICAgICAgPG9wdGlvbj5NQU5VQUw8L29wdGlv"
    "bj4KICAgICAgICAgICAgPC9zZWxlY3Q+CiAgICAgICAgICA8L2Rpdj4KICAgICAgICAgIDxpbnB1dCBpZD0icmZSZWFzb24iIHJl"
    "cXVpcmVkIHBsYWNlaG9sZGVyPSJSZWFzb24gKGUuZy4gc3VrdWsgZGVmYXVsdCwgQnVyc2EgbGF3c3VpdCwgd2luZGluZy11cCki"
    "IGNsYXNzPSJ3LWZ1bGwgcm91bmRlZC14bCBweC0yLjUgcHktMiB0ZXh0LXhzIGZvY3VzOm91dGxpbmUtbm9uZSIgc3R5bGU9ImJh"
    "Y2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UpOyBjb2xvcjogdmFyKC0tdGV4dCk7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigt"
    "LWJvcmRlcik7IiAvPgogICAgICAgICAgPGJ1dHRvbiB0eXBlPSJzdWJtaXQiIGNsYXNzPSJ3LWZ1bGwgcHktMiByb3VuZGVkLXhs"
    "IHRleHQteHMgZm9udC1ib2xkIHRleHQtd2hpdGUiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiAjRDkwNDE2OyI+RmxhZyAmYW1w"
    "OyBFeGNsdWRlIENvdW50ZXI8L2J1dHRvbj4KICAgICAgICA8L2Zvcm0+CiAgICAgIDwvZGl2PgoKICAgICAgPGRpdiBjbGFzcz0i"
    "Y2FyZCByb3VuZGVkLVsyMnB4XSBwLTQgc3BhY2UteS0yLjUiPgogICAgICAgIDxoMyBjbGFzcz0idGV4dC1bMTAuNXB4XSBmb250"
    "LWJvbGQgdXBwZXJjYXNlIHRyYWNraW5nLXdpZGVyIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+TWFudWFsIEJsYWNr"
    "bGlzdDwvaDM+CiAgICAgICAgPGRpdiBpZD0ibWFudWFsRmxhZ3NMaXN0IiBjbGFzcz0ic3BhY2UteS0yIj48L2Rpdj4KICAgICAg"
    "PC9kaXY+CgogICAgICA8ZGl2IGNsYXNzPSJjYXJkIHJvdW5kZWQtWzIycHhdIHAtNCBzcGFjZS15LTIuNSI+CiAgICAgICAgPGgz"
    "IGNsYXNzPSJ0ZXh0LVsxMC41cHhdIGZvbnQtYm9sZCB1cHBlcmNhc2UgdHJhY2tpbmctd2lkZXIiIHN0eWxlPSJjb2xvcjogdmFy"
    "KC0tc3VidGV4dCk7Ij5BdXRvLUJsb2NrZWQgQ291bnRlcnMgKDUyVyBERCAvIEtuaWZlIC8gTGlxdWlkaXR5IC8gUVIpPC9oMz4K"
    "ICAgICAgICA8ZGl2IGlkPSJhdXRvQmxvY2tlZExpc3QiIGNsYXNzPSJzcGFjZS15LTIiPjwvZGl2PgogICAgICA8L2Rpdj4KCiAg"
    "ICAgIDxkaXYgY2xhc3M9ImNhcmQgcm91bmRlZC1bMjJweF0gcC00IHNwYWNlLXktMi41Ij4KICAgICAgICA8ZGl2IGNsYXNzPSJm"
    "bGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWJldHdlZW4iPgogICAgICAgICAgPGRpdj4KICAgICAgICAgICAgPGgzIGNsYXNzPSJ0"
    "ZXh0LVsxMC41cHhdIGZvbnQtYm9sZCB1cHBlcmNhc2UgdHJhY2tpbmctd2lkZXIiIHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4"
    "dCk7Ij5MaXZlIFlhaG9vIEhlYWRsaW5lczwvaDM+CiAgICAgICAgICAgIDxwIGNsYXNzPSJ0ZXh0LVsxMHB4XSIgc3R5bGU9ImNv"
    "bG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPlplcm8gaGFyZGNvZGVkIGFydGljbGVzIOKAlCBmZXRjaGVkIGxpdmUgb24gZGVtYW5kPC9w"
    "PgogICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8YnV0dG9uIGlkPSJyZWZyZXNoTmV3c0J0biIgdHlwZT0iYnV0dG9uIiBjbGFz"
    "cz0icHgtMyBweS0xLjUgcm91bmRlZC14bCB0ZXh0LVsxMHB4XSBmb250LWJvbGQgdGV4dC13aGl0ZSIgc3R5bGU9ImJhY2tncm91"
    "bmQtY29sb3I6ICMxQzE5MTc7Ij5GZXRjaCBMaXZlPC9idXR0b24+CiAgICAgICAgPC9kaXY+CiAgICAgICAgPGRpdiBpZD0ibGl2"
    "ZU5ld3NMaXN0IiBjbGFzcz0ic3BhY2UteS0yIj48L2Rpdj4KICAgICAgPC9kaXY+CiAgICA8L3NlY3Rpb24+CgogICAgPCEtLSA9"
    "PT09PT09PT09PT09PT09PSBUQUIgMzogQUkgSU5URUwgPT09PT09PT09PT09PT09PT0gLS0+CiAgICA8c2VjdGlvbiBpZD0idGFi"
    "LWludGVsIiBjbGFzcz0iaGlkZGVuIHNwYWNlLXktMyI+CiAgICAgIDxkaXYgY2xhc3M9ImNhcmQgcm91bmRlZC1bMjRweF0gcC00"
    "IHNwYWNlLXktMy41Ij4KICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLXN0YXJ0IGp1c3RpZnktYmV0d2VlbiBnYXAtMiI+"
    "CiAgICAgICAgICA8ZGl2PgogICAgICAgICAgICA8c3BhbiBpZD0iYWlNb2RlUGlsbCIgY2xhc3M9InBpbGwgZm9udC1tb25vLW51"
    "bSIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXdhdGNoLXNvZnQpOyBjb2xvcjogdmFyKC0td2F0Y2gtaW5rKTsiPkNP"
    "TExFQ1QgT05MWTwvc3Bhbj4KICAgICAgICAgICAgPGgyIGNsYXNzPSJmb250LWRpc3BsYXkgdGV4dC1sZyBmb250LWV4dHJhYm9s"
    "ZCB0cmFja2luZy10aWdodCBtdC0xLjUiPkFJIExlYXJuaW5nIEVuZ2luZTwvaDI+CiAgICAgICAgICAgIDxwIGlkPSJhaU5vdGVM"
    "YmwiIGNsYXNzPSJ0ZXh0LVsxMXB4XSBsZWFkaW5nLXNudWcgbXQtMC41IiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+"
    "TG9hZGluZyBzdGF0dXMuLi48L3A+CiAgICAgICAgICA8L2Rpdj4KICAgICAgICAgIDxkaXYgY2xhc3M9InRleHQtcmlnaHQgc2hy"
    "aW5rLTAiPgogICAgICAgICAgICA8cCBjbGFzcz0idGV4dC1bOXB4XSBmb250LWJvbGQgdXBwZXJjYXNlIiBzdHlsZT0iY29sb3I6"
    "IHZhcigtLXN1YnRleHQpOyI+V2luIFJhdGU8L3A+CiAgICAgICAgICAgIDxwIGlkPSJhaVdpbkxibCIgY2xhc3M9ImZvbnQtbW9u"
    "by1udW0gdGV4dC0yeGwgZm9udC1leHRyYWJvbGQgbGVhZGluZy1ub25lIG10LTEiPk4vQTwvcD4KICAgICAgICAgIDwvZGl2Pgog"
    "ICAgICAgIDwvZGl2PgoKICAgICAgICA8IS0tIFNhbXBsZSBjb2xsZWN0aW9uIHByb2dyZXNzIGJhciAtLT4KICAgICAgICA8ZGl2"
    "PgogICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBqdXN0aWZ5LWJldHdlZW4gdGV4dC1bMTBweF0gZm9udC1tb25vLW51bSBmb250"
    "LWJvbGQgbWItMSIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPgogICAgICAgICAgICA8c3Bhbj5PdXQtb2YtU2FtcGxl"
    "IE1hdHVyaXR5PC9zcGFuPgogICAgICAgICAgICA8c3BhbiBpZD0iYWlQcm9nTGJsIj4wIC8gMzA8L3NwYW4+CiAgICAgICAgICA8"
    "L2Rpdj4KICAgICAgICAgIDxkaXYgY2xhc3M9InctZnVsbCBoLTIgcm91bmRlZC1mdWxsIG92ZXJmbG93LWhpZGRlbiIgc3R5bGU9"
    "ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UtMyk7Ij4KICAgICAgICAgICAgPGRpdiBpZD0iYWlQcm9nRmlsbCIgY2xh"
    "c3M9ImgtZnVsbCByb3VuZGVkLWZ1bGwgdHJhbnNpdGlvbi1hbGwgZHVyYXRpb24tMzAwIiBzdHlsZT0id2lkdGg6IDAlOyBiYWNr"
    "Z3JvdW5kLWNvbG9yOiAjRDkwNDE2OyI+PC9kaXY+CiAgICAgICAgICA8L2Rpdj4KICAgICAgICA8L2Rpdj4KCiAgICAgICAgPGRp"
    "diBjbGFzcz0iZ3JpZCBncmlkLWNvbHMtNCBnYXAtMS41IHB0LTIuNSB0ZXh0LWNlbnRlciBib3JkZXItdCIgc3R5bGU9ImJvcmRl"
    "ci1jb2xvcjogdmFyKC0tYm9yZGVyKTsiPgogICAgICAgICAgPGRpdj48cCBjbGFzcz0idGV4dC1bOXB4XSIgc3R5bGU9ImNvbG9y"
    "OiB2YXIoLS1zdWJ0ZXh0KTsiPkF2ZyBOZXQ8L3A+PHAgaWQ9ImFpQXZnTGJsIiBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LXhz"
    "IGZvbnQtYm9sZCBtdC0wLjUiPk4vQTwvcD48L2Rpdj4KICAgICAgICAgIDxkaXY+PHAgY2xhc3M9InRleHQtWzlweF0iIHN0eWxl"
    "PSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5LTENJIDMwZDwvcD48cCBpZD0iYWlLbGNpTGJsIiBjbGFzcz0iZm9udC1tb25vLW51"
    "bSB0ZXh0LXhzIGZvbnQtYm9sZCBtdC0wLjUiPk4vQTwvcD48L2Rpdj4KICAgICAgICAgIDxkaXY+PHAgY2xhc3M9InRleHQtWzlw"
    "eF0iIHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5BbHBoYTwvcD48cCBpZD0iYWlBbHBoYUxibCIgY2xhc3M9ImZvbnQt"
    "bW9uby1udW0gdGV4dC14cyBmb250LWJvbGQgbXQtMC41Ij5OL0E8L3A+PC9kaXY+CiAgICAgICAgICA8ZGl2PjxwIGNsYXNzPSJ0"
    "ZXh0LVs5cHhdIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+TWF4IEREPC9wPjxwIGlkPSJhaURkTGJsIiBjbGFzcz0i"
    "Zm9udC1tb25vLW51bSB0ZXh0LXhzIGZvbnQtYm9sZCBtdC0wLjUiPk4vQTwvcD48L2Rpdj4KICAgICAgICA8L2Rpdj4KCiAgICAg"
    "ICAgPGRpdiBjbGFzcz0iZ3JpZCBncmlkLWNvbHMtMyBnYXAtMiI+CiAgICAgICAgICA8YnV0dG9uIGlkPSJydW5MZWFybkJ0biIg"
    "dHlwZT0iYnV0dG9uIiBjbGFzcz0iY29sLXNwYW4tMiBweS0yLjUgcm91bmRlZC14bCB0ZXh0LXhzIGZvbnQtYm9sZCB0ZXh0LXdo"
    "aXRlIiBzdHlsZT0iYmFja2dyb3VuZDogbGluZWFyLWdyYWRpZW50KDEzNWRlZywjRDkwNDE2LCM5RjAzMTApOyI+UnVuIFNuYXBz"
    "aG90ICZhbXA7IEN5Y2xlPC9idXR0b24+CiAgICAgICAgICA8YnV0dG9uIGlkPSJyb2xsYmFja0J0biIgdHlwZT0iYnV0dG9uIiBj"
    "bGFzcz0icHktMi41IHJvdW5kZWQteGwgdGV4dC14cyBmb250LWJvbGQiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1z"
    "dXJmYWNlLTIpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyI+Um9sbGJhY2s8L2J1dHRvbj4KICAgICAgICA8L2Rp"
    "dj4KICAgICAgPC9kaXY+CgogICAgICA8ZGl2IGNsYXNzPSJjYXJkIHJvdW5kZWQtWzIycHhdIHAtNCBzcGFjZS15LTIuNSI+CiAg"
    "ICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1iZXR3ZWVuIj4KICAgICAgICAgIDxoMyBjbGFzcz0i"
    "dGV4dC1bMTAuNXB4XSBmb250LWJvbGQgdXBwZXJjYXNlIHRyYWNraW5nLXdpZGVyIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRl"
    "eHQpOyI+RmFjdG9yIFdlaWdodHM8L2gzPgogICAgICAgICAgPHNwYW4gaWQ9ImFpTG9ja0hpbnQiIGNsYXNzPSJ0ZXh0LVs5LjVw"
    "eF0gZm9udC1ib2xkIiBzdHlsZT0iY29sb3I6IHZhcigtLXdhdGNoLWluayk7Ij5Mb2NrZWQgdW50aWwgbiZnZTszMDwvc3Bhbj4K"
    "ICAgICAgICA8L2Rpdj4KICAgICAgICA8ZGl2IGlkPSJ3ZWlnaHRzQm94IiBjbGFzcz0ic3BhY2UteS0yLjUiPjwvZGl2PgogICAg"
    "ICA8L2Rpdj4KCiAgICAgIDxkaXYgY2xhc3M9ImNhcmQgcm91bmRlZC1bMjJweF0gcC00IHNwYWNlLXktMi41Ij4KICAgICAgICA8"
    "aDMgY2xhc3M9InRleHQtWzEwLjVweF0gZm9udC1ib2xkIHVwcGVyY2FzZSB0cmFja2luZy13aWRlciIgc3R5bGU9ImNvbG9yOiB2"
    "YXIoLS1zdWJ0ZXh0KTsiPkV2YWx1YXRpb24gU25hcHNob3RzICg8c3BhbiBpZD0ic25hcENvdW50Ij4wPC9zcGFuPik8L2gzPgog"
    "ICAgICAgIDxkaXYgaWQ9InNuYXBzTGlzdCIgY2xhc3M9InNwYWNlLXktMS41IHRleHQtWzEwLjVweF0iPjwvZGl2PgogICAgICA8"
    "L2Rpdj4KCiAgICAgIDxkaXYgY2xhc3M9ImNhcmQgcm91bmRlZC1bMjJweF0gcC00IHNwYWNlLXktMi41Ij4KICAgICAgICA8aDMg"
    "Y2xhc3M9InRleHQtWzEwLjVweF0gZm9udC1ib2xkIHVwcGVyY2FzZSB0cmFja2luZy13aWRlciIgc3R5bGU9ImNvbG9yOiB2YXIo"
    "LS1zdWJ0ZXh0KTsiPldhbGstRm9yd2FyZCBBdWRpdCBMb2c8L2gzPgogICAgICAgIDxkaXYgaWQ9ImF1ZGl0TGlzdCIgY2xhc3M9"
    "InNwYWNlLXktMS41IHRleHQtWzEwLjVweF0iPjwvZGl2PgogICAgICA8L2Rpdj4KICAgIDwvc2VjdGlvbj4KCiAgICA8IS0tID09"
    "PT09PT09PT09PT09PT09IFRBQiA0OiBQT1JURk9MSU8gPT09PT09PT09PT09PT09PT0gLS0+CiAgICA8c2VjdGlvbiBpZD0idGFi"
    "LXBvcnRmb2xpbyIgY2xhc3M9ImhpZGRlbiBzcGFjZS15LTMiPgogICAgICA8ZGl2IGNsYXNzPSJjYXJkIHJvdW5kZWQtWzI0cHhd"
    "IHAtNCBzcGFjZS15LTMiPgogICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGp1c3RpZnktYmV0d2VlbiI+CiAg"
    "ICAgICAgICA8ZGl2PgogICAgICAgICAgICA8aDIgY2xhc3M9ImZvbnQtZGlzcGxheSB0ZXh0LWJhc2UgZm9udC1leHRyYWJvbGQg"
    "dHJhY2tpbmctdGlnaHQiPlBvcnRmb2xpbyAmYW1wOyBQYXBlciBUcmFkZTwvaDI+CiAgICAgICAgICAgIDxwIGNsYXNzPSJ0ZXh0"
    "LVsxMHB4XSIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPjEwMC11bml0IGxvdHMg4oCiIEV4YWN0IEJ1cnNhIGZlZXMg"
    "4oCiIFJlYWwgWWFob28gcHJpY2VzPC9wPgogICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8c3BhbiBpZD0icGZGaWx0ZXJQaWxs"
    "IiBjbGFzcz0icGlsbCBmb250LW1vbm8tbnVtIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgY29s"
    "b3I6IHZhcigtLXRleHQpOyI+QUxMPC9zcGFuPgogICAgICAgIDwvZGl2PgoKICAgICAgICA8ZGl2IGNsYXNzPSJncmlkIGdyaWQt"
    "Y29scy0zIGdhcC0xLjUiPgogICAgICAgICAgPGJ1dHRvbiB0eXBlPSJidXR0b24iIGRhdGEtcHN0eWxlPSJjb25zZXJ2YXRpdmUi"
    "IGNsYXNzPSJwc3R5bGUtYnRuIHB5LTEuNSByb3VuZGVkLXhsIHRleHQtWzEwLjVweF0gZm9udC1ib2xkIj5Db25zZXJ2YXRpdmU8"
    "L2J1dHRvbj4KICAgICAgICAgIDxidXR0b24gdHlwZT0iYnV0dG9uIiBkYXRhLXBzdHlsZT0iYmFsYW5jZWQiIGNsYXNzPSJwc3R5"
    "bGUtYnRuIHB5LTEuNSByb3VuZGVkLXhsIHRleHQtWzEwLjVweF0gZm9udC1ib2xkIj5CYWxhbmNlZDwvYnV0dG9uPgogICAgICAg"
    "ICAgPGJ1dHRvbiB0eXBlPSJidXR0b24iIGRhdGEtcHN0eWxlPSJhZ2dyZXNzaXZlIiBjbGFzcz0icHN0eWxlLWJ0biBweS0xLjUg"
    "cm91bmRlZC14bCB0ZXh0LVsxMC41cHhdIGZvbnQtYm9sZCI+QWdncmVzc2l2ZTwvYnV0dG9uPgogICAgICAgIDwvZGl2PgoKICAg"
    "ICAgICA8ZGl2IGNsYXNzPSJyb3VuZGVkLTJ4bCBwLTMgc3BhY2UteS0yIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0t"
    "c3VyZmFjZS0yKTsiPgogICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1iZXR3ZWVuIj4KICAg"
    "ICAgICAgICAgPGxhYmVsIGZvcj0icGZDYXBJbiIgY2xhc3M9InRleHQtWzEwcHhdIGZvbnQtYm9sZCB1cHBlcmNhc2UiIHN0eWxl"
    "PSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5DYXBpdGFsIChSTSk8L2xhYmVsPgogICAgICAgICAgICA8aW5wdXQgaWQ9InBmQ2Fw"
    "SW4iIHR5cGU9Im51bWJlciIgbWluPSIxMDAwIiBtYXg9IjUwMDAwMCIgc3RlcD0iNTAwIiB2YWx1ZT0iMTAwMDAiIGNsYXNzPSJ3"
    "LTI4IHJvdW5kZWQteGwgcHgtMi41IHB5LTEgdGV4dC14cyBmb250LW1vbm8tbnVtIGZvbnQtYm9sZCB0ZXh0LXJpZ2h0IiBzdHls"
    "ZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZSk7IGNvbG9yOiB2YXIoLS10ZXh0KTsgYm9yZGVyOiAxcHggc29saWQg"
    "dmFyKC0tYm9yZGVyKTsiIC8+CiAgICAgICAgICA8L2Rpdj4KICAgICAgICAgIDxpbnB1dCBpZD0icGZDYXBTbGlkZSIgdHlwZT0i"
    "cmFuZ2UiIG1pbj0iMTAwMCIgbWF4PSIxMDAwMDAiIHN0ZXA9IjUwMCIgdmFsdWU9IjEwMDAwIiBjbGFzcz0idy1mdWxsIGFjY2Vu"
    "dC1bI0Q5MDQxNl0iIC8+CiAgICAgICAgPC9kaXY+CgogICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGdhcC0z"
    "Ij4KICAgICAgICAgIDxkaXYgaWQ9InBmRG9udXQiIGNsYXNzPSJ3LTIwIGgtMjAgc2hyaW5rLTAiPjwvZGl2PgogICAgICAgICAg"
    "PGRpdiBjbGFzcz0iZmxleC0xIHRleHQtWzEwLjVweF0gc3BhY2UteS0xIj4KICAgICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBq"
    "dXN0aWZ5LWJldHdlZW4iPjxzcGFuIHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5FbGlnaWJsZSBQb29sPC9zcGFuPjxz"
    "cGFuIGlkPSJwZlBvb2xDbnQiIGNsYXNzPSJmb250LW1vbm8tbnVtIGZvbnQtYm9sZCI+MDwvc3Bhbj48L2Rpdj4KICAgICAgICAg"
    "ICAgPGRpdiBjbGFzcz0iZmxleCBqdXN0aWZ5LWJldHdlZW4iPjxzcGFuIHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5F"
    "c3QuIEJ1eSBGZWVzPC9zcGFuPjxzcGFuIGlkPSJwZkVzdEZlZXMiIGNsYXNzPSJmb250LW1vbm8tbnVtIGZvbnQtYm9sZCIgc3R5"
    "bGU9ImNvbG9yOiB2YXIoLS13YXRjaC1pbmspOyI+Uk0gMC4wMDwvc3Bhbj48L2Rpdj4KICAgICAgICAgICAgPGRpdiBjbGFzcz0i"
    "ZmxleCBqdXN0aWZ5LWJldHdlZW4iPjxzcGFuIHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5DYXNoIExlZnQ8L3NwYW4+"
    "PHNwYW4gaWQ9InBmQ2FzaExlZnQiIGNsYXNzPSJmb250LW1vbm8tbnVtIGZvbnQtYm9sZCI+Uk0gMC4wMDwvc3Bhbj48L2Rpdj4K"
    "ICAgICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBqdXN0aWZ5LWJldHdlZW4iPjxzcGFuIHN0eWxlPSJjb2xvcjogdmFyKC0tc3Vi"
    "dGV4dCk7Ij5ZaWVsZCAvIEF2ZyBQL0U8L3NwYW4+PHNwYW4gaWQ9InBmU3RhdHMiIGNsYXNzPSJmb250LW1vbm8tbnVtIGZvbnQt"
    "Ym9sZCI+4oCUPC9zcGFuPjwvZGl2PgogICAgICAgICAgPC9kaXY+CiAgICAgICAgPC9kaXY+CgogICAgICAgIDxkaXYgaWQ9InBm"
    "UGxhbkxpc3QiIGNsYXNzPSJzcGFjZS15LTEuNSI+PC9kaXY+CgogICAgICAgIDxkaXYgY2xhc3M9ImdyaWQgZ3JpZC1jb2xzLTIg"
    "Z2FwLTIiPgogICAgICAgICAgPGJ1dHRvbiBpZD0icGZEZXBsb3lCdG4iIHR5cGU9ImJ1dHRvbiIgY2xhc3M9InB5LTIuNSByb3Vu"
    "ZGVkLXhsIHRleHQteHMgZm9udC1ib2xkIHRleHQtd2hpdGUiIHN0eWxlPSJiYWNrZ3JvdW5kOiBsaW5lYXItZ3JhZGllbnQoMTM1"
    "ZGVnLCNEOTA0MTYsIzlGMDMxMCk7Ij5EZXBsb3kgUGFwZXIgUGxhbjwvYnV0dG9uPgogICAgICAgICAgPGJ1dHRvbiBpZD0icGZN"
    "dG1CdG4iIHR5cGU9ImJ1dHRvbiIgY2xhc3M9InB5LTIuNSByb3VuZGVkLXhsIHRleHQteHMgZm9udC1ib2xkIiBzdHlsZT0iYmFj"
    "a2dyb3VuZC1jb2xvcjogdmFyKC0tb2stc29mdCk7IGNvbG9yOiB2YXIoLS1vay1pbmspOyI+TWFyay10by1NYXJrZXQ8L2J1dHRv"
    "bj4KICAgICAgICA8L2Rpdj4KICAgICAgPC9kaXY+CgogICAgICA8IS0tIEFjdGl2ZSBBY2NvdW50IC0tPgogICAgICA8ZGl2IGNs"
    "YXNzPSJjYXJkIHJvdW5kZWQtWzIycHhdIHAtNCBzcGFjZS15LTIuNSI+CiAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1j"
    "ZW50ZXIganVzdGlmeS1iZXR3ZWVuIj4KICAgICAgICAgIDxkaXY+CiAgICAgICAgICAgIDxwIGNsYXNzPSJ0ZXh0LVsxMHB4XSBm"
    "b250LWJvbGQgdXBwZXJjYXNlIHRyYWNraW5nLXdpZGVyIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+UGFwZXIgRXF1"
    "aXR5PC9wPgogICAgICAgICAgICA8cCBpZD0iYWNjdEVxIiBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LXhsIGZvbnQtZXh0cmFi"
    "b2xkIj5STSAxMCwwMDAuMDA8L3A+CiAgICAgICAgICA8L2Rpdj4KICAgICAgICAgIDxkaXYgY2xhc3M9InRleHQtcmlnaHQiPgog"
    "ICAgICAgICAgICA8cCBpZD0iYWNjdFBubCIgY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC14cyBmb250LWJvbGQiPlJNIDAuMDAg"
    "KDAuMDAlKTwvcD4KICAgICAgICAgICAgPHAgaWQ9ImFjY3RNZXRhIiBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LVs5LjVweF0i"
    "IHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5DYXNoIFJNIDEwLDAwMCDCtyBGZWVzIFJNIDAuMDA8L3A+CiAgICAgICAg"
    "ICA8L2Rpdj4KICAgICAgICA8L2Rpdj4KICAgICAgICA8ZGl2IGlkPSJlcUN1cnZlQm94IiBjbGFzcz0idy1mdWxsIGgtMTAiPjwv"
    "ZGl2PgogICAgICAgIDxkaXYgaWQ9InBvc0xpc3QiIGNsYXNzPSJzcGFjZS15LTEuNSI+PC9kaXY+CiAgICAgIDwvZGl2PgoKICAg"
    "ICAgPCEtLSBSZWFsaXplZCBDbG9zZWQgVHJhZGVzIC0tPgogICAgICA8ZGl2IGNsYXNzPSJjYXJkIHJvdW5kZWQtWzIycHhdIHAt"
    "NCBzcGFjZS15LTIiPgogICAgICAgIDxoMyBjbGFzcz0idGV4dC1bMTAuNXB4XSBmb250LWJvbGQgdXBwZXJjYXNlIHRyYWNraW5n"
    "LXdpZGVyIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+UmVhbGl6ZWQgQ2xvc2VkIFRyYWRlcyAoTmV0IG9mIEZlZXMp"
    "PC9oMz4KICAgICAgICA8ZGl2IGlkPSJjbG9zZWRUcmFkZXNMaXN0IiBjbGFzcz0ic3BhY2UteS0xLjUgdGV4dC1bMTAuNXB4XSI+"
    "PC9kaXY+CiAgICAgIDwvZGl2PgoKICAgICAgPCEtLSBXYXRjaGxpc3QgLS0+CiAgICAgIDxkaXYgY2xhc3M9ImNhcmQgcm91bmRl"
    "ZC1bMjJweF0gcC00IHNwYWNlLXktMi41Ij4KICAgICAgICA8aDMgY2xhc3M9InRleHQtWzEwLjVweF0gZm9udC1ib2xkIHVwcGVy"
    "Y2FzZSB0cmFja2luZy13aWRlciIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPlNhdmVkIFdhdGNobGlzdCAoPHNwYW4g"
    "aWQ9IndhdGNoQ250Ij4wPC9zcGFuPik8L2gzPgogICAgICAgIDxkaXYgaWQ9IndhdGNoTGlzdCIgY2xhc3M9InNwYWNlLXktMiI+"
    "PC9kaXY+CiAgICAgIDwvZGl2PgogICAgPC9zZWN0aW9uPgoKICAgIDwhLS0gPT09PT09PT09PT09PT09PT0gVEFCIDU6IFNFVFRJ"
    "TkdTID09PT09PT09PT09PT09PT09IC0tPgogICAgPHNlY3Rpb24gaWQ9InRhYi1zZXR0aW5ncyIgY2xhc3M9ImhpZGRlbiBzcGFj"
    "ZS15LTMiPgogICAgICA8ZGl2IGNsYXNzPSJjYXJkIHJvdW5kZWQtWzI0cHhdIHAtNCBzcGFjZS15LTIuNSI+CiAgICAgICAgPGRp"
    "diBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIgZ2FwLTMiPgogICAgICAgICAgPGRpdiBjbGFzcz0idy0xMSBoLTExIHJvdW5kZWQt"
    "MnhsIGZsZXggaXRlbXMtY2VudGVyIGp1c3RpZnktY2VudGVyIHNocmluay0wIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFy"
    "KC0tYnJhbmQtc29mdCk7Ij4KICAgICAgICAgICAgPGltZyBzcmM9Ii9sb2dvLnBuZyIgYWx0PSJMb2dvIiBjbGFzcz0idy05IGgt"
    "OSBvYmplY3QtY29udGFpbiIgLz4KICAgICAgICAgIDwvZGl2PgogICAgICAgICAgPGRpdj4KICAgICAgICAgICAgPGgyIGNsYXNz"
    "PSJmb250LWRpc3BsYXkgdGV4dC1iYXNlIGZvbnQtZXh0cmFib2xkIj5CdXJzYSBQdWxzZSBCZXRhIHYzLjAuMTwvaDI+CiAgICAg"
    "ICAgICAgIDxwIGNsYXNzPSJ0ZXh0LVsxMC41cHhdIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+RmxhdCBzaW5nbGUt"
    "ZmlsZSB2My4wLjEg4oCiIFplcm8gZHVtbXkgZGF0YSDigKIgQXRvbWljIFNRTGl0ZTwvcD4KICAgICAgICAgIDwvZGl2PgogICAg"
    "ICAgIDwvZGl2PgogICAgICAgIDxkaXYgY2xhc3M9ImZsZXggZmxleC13cmFwIGdhcC0xLjUgdGV4dC1bMTBweF0iPgogICAgICAg"
    "ICAgPHNwYW4gaWQ9InN0Vm9sUGlsbCIgY2xhc3M9InBpbGwiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNl"
    "LTIpOyBjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5TdG9yYWdlOiAuLi48L3NwYW4+CiAgICAgICAgICA8c3BhbiBpZD0ic3RTY2hl"
    "ZFBpbGwiIGNsYXNzPSJwaWxsIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgY29sb3I6IHZhcigt"
    "LXN1YnRleHQpOyI+U2NoZWR1bGVyOiAuLi48L3NwYW4+CiAgICAgICAgICA8c3BhbiBpZD0ic3RCb3RQaWxsIiBjbGFzcz0icGls"
    "bCIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UtMik7IGNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPkJvdDog"
    "Li4uPC9zcGFuPgogICAgICAgIDwvZGl2PgogICAgICAgIDxwIGlkPSJ2b2xXYXJuIiBjbGFzcz0iaGlkZGVuIHRleHQtWzEwLjVw"
    "eF0gcm91bmRlZC14bCBweC0zIHB5LTIgZm9udC1zZW1pYm9sZCIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXdhdGNo"
    "LXNvZnQpOyBjb2xvcjogdmFyKC0td2F0Y2gtaW5rKTsiPgogICAgICAgICAgV2FybmluZzogUmFpbHdheSBWb2x1bWUgaXMgTk9U"
    "IG1vdW50ZWQgYXQgL2FwcC9kYXRhLiBTZXR0aW5ncyAmYW1wOyBhbGVydCBjbGFpbXMgd2lsbCByZXNldCBvbiByZWRlcGxveSAo"
    "cmVsZWFzZSBhbGVydHMgc3VwcHJlc3NlZCB0byBwcmV2ZW50IHNwYW0pLgogICAgICAgIDwvcD4KICAgICAgPC9kaXY+CgogICAg"
    "ICA8IS0tIEluLUFwcCBUZWxlZ3JhbSBCb3QgU2V0dXAgKE5PIFBJTiwgRW5nbGlzaC1vbmx5LCBzaW5nbGUgY29uc29saWRhdGVk"
    "IG1vcm5pbmcgYnJpZWYpIC0tPgogICAgICA8ZGl2IGNsYXNzPSJjYXJkIHJvdW5kZWQtWzIycHhdIHAtNCBzcGFjZS15LTMiPgog"
    "ICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGp1c3RpZnktYmV0d2VlbiI+CiAgICAgICAgICA8aDMgY2xhc3M9"
    "InRleHQtWzEwLjVweF0gZm9udC1ib2xkIHVwcGVyY2FzZSB0cmFja2luZy13aWRlciIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0"
    "ZXh0KTsiPlRlbGVncmFtIEFsZXJ0cyAoRW5nbGlzaCBPbmx5KTwvaDM+CiAgICAgICAgICA8bGFiZWwgY2xhc3M9ImlubGluZS1m"
    "bGV4IGl0ZW1zLWNlbnRlciBnYXAtMS41IHRleHQtWzEwLjVweF0gZm9udC1ib2xkIGN1cnNvci1wb2ludGVyIj4KICAgICAgICAg"
    "ICAgPGlucHV0IGlkPSJ0Z0VuYWJsZWQiIHR5cGU9ImNoZWNrYm94IiBjbGFzcz0iYWNjZW50LVsjRDkwNDE2XSIgLz4gRW5hYmxl"
    "ZAogICAgICAgICAgPC9sYWJlbD4KICAgICAgICA8L2Rpdj4KCiAgICAgICAgPGRpdiBjbGFzcz0ic3BhY2UteS0xLjUgdGV4dC14"
    "cyI+CiAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWJldHdlZW4gcm91bmRlZC14bCBweC0z"
    "IHB5LTIiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlLTIpOyI+CiAgICAgICAgICAgIDxsYWJlbCBjbGFz"
    "cz0iZmxleCBpdGVtcy1jZW50ZXIgZ2FwLTIgY3Vyc29yLXBvaW50ZXIiPgogICAgICAgICAgICAgIDxpbnB1dCBpZD0idGdTbG90"
    "TW9ybmluZyIgdHlwZT0iY2hlY2tib3giIGNsYXNzPSJhY2NlbnQtWyNEOTA0MTZdIiAvPgogICAgICAgICAgICAgIDxkaXY+PHAg"
    "Y2xhc3M9ImZvbnQtYm9sZCBsZWFkaW5nLXRpZ2h0Ij5Nb3JuaW5nIEJyaWVmIChDb25zb2xpZGF0ZWQpPC9wPjxwIGNsYXNzPSJ0"
    "ZXh0LVs5LjVweF0iIHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5Ub3Agc2FmZSBwaWNrcyArIFJpc2sgR2F0ZSBzdW1t"
    "YXJ5ICgxIG1zZyk8L3A+PC9kaXY+CiAgICAgICAgICAgIDwvbGFiZWw+CiAgICAgICAgICAgIDxpbnB1dCBpZD0idGdUaW1lTW9y"
    "bmluZyIgdHlwZT0idGltZSIgdmFsdWU9IjA4OjMwIiBjbGFzcz0icm91bmRlZC1sZyBweC0yIHB5LTEgdGV4dC1bMTFweF0gZm9u"
    "dC1tb25vLW51bSBmb250LWJvbGQiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlKTsgY29sb3I6IHZhcigt"
    "LXRleHQpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyIgLz4KICAgICAgICAgIDwvZGl2PgogICAgICAgICAgPGRp"
    "diBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1iZXR3ZWVuIHJvdW5kZWQteGwgcHgtMyBweS0yIiBzdHlsZT0iYmFj"
    "a2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsiPgogICAgICAgICAgICA8bGFiZWwgY2xhc3M9ImZsZXggaXRlbXMtY2Vu"
    "dGVyIGdhcC0yIGN1cnNvci1wb2ludGVyIj4KICAgICAgICAgICAgICA8aW5wdXQgaWQ9InRnU2xvdE1pZGRheSIgdHlwZT0iY2hl"
    "Y2tib3giIGNsYXNzPSJhY2NlbnQtWyNEOTA0MTZdIiAvPgogICAgICAgICAgICAgIDxkaXY+PHAgY2xhc3M9ImZvbnQtYm9sZCBs"
    "ZWFkaW5nLXRpZ2h0Ij5NaWRkYXkgQ2hlY2s8L3A+PHAgY2xhc3M9InRleHQtWzkuNXB4XSIgc3R5bGU9ImNvbG9yOiB2YXIoLS1z"
    "dWJ0ZXh0KTsiPk9wdGlvbmFsIG1pZGRheSBzbmFwc2hvdDwvcD48L2Rpdj4KICAgICAgICAgICAgPC9sYWJlbD4KICAgICAgICAg"
    "ICAgPGlucHV0IGlkPSJ0Z1RpbWVNaWRkYXkiIHR5cGU9InRpbWUiIHZhbHVlPSIxMjo0NSIgY2xhc3M9InJvdW5kZWQtbGcgcHgt"
    "MiBweS0xIHRleHQtWzExcHhdIGZvbnQtbW9uby1udW0gZm9udC1ib2xkIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0t"
    "c3VyZmFjZSk7IGNvbG9yOiB2YXIoLS10ZXh0KTsgYm9yZGVyOiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsiIC8+CiAgICAgICAg"
    "ICA8L2Rpdj4KICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGp1c3RpZnktYmV0d2VlbiByb3VuZGVkLXhs"
    "IHB4LTMgcHktMiIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UtMik7Ij4KICAgICAgICAgICAgPGxhYmVs"
    "IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBnYXAtMiBjdXJzb3ItcG9pbnRlciI+CiAgICAgICAgICAgICAgPGlucHV0IGlkPSJ0"
    "Z1Nsb3RQb3N0IiB0eXBlPSJjaGVja2JveCIgY2xhc3M9ImFjY2VudC1bI0Q5MDQxNl0iIC8+CiAgICAgICAgICAgICAgPGRpdj48"
    "cCBjbGFzcz0iZm9udC1ib2xkIGxlYWRpbmctdGlnaHQiPlBvc3QtTWFya2V0ICZhbXA7IFNuYXBzaG90PC9wPjxwIGNsYXNzPSJ0"
    "ZXh0LVs5LjVweF0iIHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5Mb2dzIGRhaWx5IHNuYXBzaG90ICsgc3VtbWFyeTwv"
    "cD48L2Rpdj4KICAgICAgICAgICAgPC9sYWJlbD4KICAgICAgICAgICAgPGlucHV0IGlkPSJ0Z1RpbWVQb3N0IiB0eXBlPSJ0aW1l"
    "IiB2YWx1ZT0iMTc6MzAiIGNsYXNzPSJyb3VuZGVkLWxnIHB4LTIgcHktMSB0ZXh0LVsxMXB4XSBmb250LW1vbm8tbnVtIGZvbnQt"
    "Ym9sZCIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UpOyBjb2xvcjogdmFyKC0tdGV4dCk7IGJvcmRlcjog"
    "MXB4IHNvbGlkIHZhcigtLWJvcmRlcik7IiAvPgogICAgICAgICAgPC9kaXY+CiAgICAgICAgPC9kaXY+CgogICAgICAgIDxkaXYg"
    "Y2xhc3M9InNwYWNlLXktMiI+CiAgICAgICAgICA8aW5wdXQgaWQ9InRnVG9rZW5JbiIgdHlwZT0icGFzc3dvcmQiIGF1dG9jb21w"
    "bGV0ZT0ib2ZmIiBwbGFjZWhvbGRlcj0iQm90IFRva2VuIGZyb20gQEJvdEZhdGhlciAobGVhdmUgYmxhbmsgdG8ga2VlcCkiIGNs"
    "YXNzPSJ3LWZ1bGwgcm91bmRlZC14bCBweC0zIHB5LTIgdGV4dC14cyBmb250LW1vbm8tbnVtIiBzdHlsZT0iYmFja2dyb3VuZC1j"
    "b2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgY29sb3I6IHZhcigtLXRleHQpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIp"
    "OyIgLz4KICAgICAgICAgIDxpbnB1dCBpZD0idGdDaGF0SW4iIHR5cGU9InRleHQiIGF1dG9jb21wbGV0ZT0ib2ZmIiBwbGFjZWhv"
    "bGRlcj0iQ2hhdCBJRCAoZS5nLiAxMjM0NTY3ODkgb3IgLTEwMC4uLikiIGNsYXNzPSJ3LWZ1bGwgcm91bmRlZC14bCBweC0zIHB5"
    "LTIgdGV4dC14cyBmb250LW1vbm8tbnVtIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgY29sb3I6"
    "IHZhcigtLXRleHQpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyIgLz4KICAgICAgICA8L2Rpdj4KICAgICAgICA8"
    "ZGl2IGNsYXNzPSJncmlkIGdyaWQtY29scy0zIGdhcC0xLjUiPgogICAgICAgICAgPGJ1dHRvbiBpZD0idGdTYXZlQnRuIiB0eXBl"
    "PSJidXR0b24iIGNsYXNzPSJweS0yIHJvdW5kZWQteGwgdGV4dC1bMTFweF0gZm9udC1ib2xkIHRleHQtd2hpdGUiIHN0eWxlPSJi"
    "YWNrZ3JvdW5kLWNvbG9yOiAjMUMxOTE3OyI+U2F2ZTwvYnV0dG9uPgogICAgICAgICAgPGJ1dHRvbiBpZD0idGdQcmV2aWV3QnRu"
    "IiB0eXBlPSJidXR0b24iIGNsYXNzPSJweS0yIHJvdW5kZWQteGwgdGV4dC1bMTFweF0gZm9udC1ib2xkIiBzdHlsZT0iYmFja2dy"
    "b3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgYm9yZGVyOiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsiPlByZXZpZXc8L2J1"
    "dHRvbj4KICAgICAgICAgIDxidXR0b24gaWQ9InRnVGVzdEJ0biIgdHlwZT0iYnV0dG9uIiBjbGFzcz0icHktMiByb3VuZGVkLXhs"
    "IHRleHQtWzExcHhdIGZvbnQtYm9sZCB0ZXh0LXdoaXRlIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogI0Q5MDQxNjsiPlRlc3Q8"
    "L2J1dHRvbj4KICAgICAgICA8L2Rpdj4KICAgICAgICA8cHJlIGlkPSJ0Z1ByZXZpZXdCb3giIGNsYXNzPSJoaWRkZW4gcm91bmRl"
    "ZC14bCBwLTMgdGV4dC1bMTBweF0gZm9udC1tb25vLW51bSB3aGl0ZXNwYWNlLXByZS13cmFwIG92ZXJmbG93LXgtYXV0byIgc3R5"
    "bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UtMik7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7Ij48"
    "L3ByZT4KICAgICAgICA8ZGl2IGlkPSJ0Z0NsYWltc0JveCIgY2xhc3M9InNwYWNlLXktMSB0ZXh0LVs5LjVweF0gZm9udC1tb25v"
    "LW51bSIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPjwvZGl2PgogICAgICA8L2Rpdj4KCiAgICAgIDwhLS0gRGF0YSBB"
    "Y3Rpb25zIC0tPgogICAgICA8ZGl2IGNsYXNzPSJjYXJkIHJvdW5kZWQtWzIycHhdIHAtNCBzcGFjZS15LTIiPgogICAgICAgIDxo"
    "MyBjbGFzcz0idGV4dC1bMTAuNXB4XSBmb250LWJvbGQgdXBwZXJjYXNlIHRyYWNraW5nLXdpZGVyIiBzdHlsZT0iY29sb3I6IHZh"
    "cigtLXN1YnRleHQpOyI+RGF0YSBTeW5jICZhbXA7IFVuaXZlcnNlPC9oMz4KICAgICAgICA8ZGl2IGNsYXNzPSJncmlkIGdyaWQt"
    "Y29scy0yIGdhcC0yIj4KICAgICAgICAgIDxidXR0b24gaWQ9InN0U3luY1ByaWNlc0J0biIgdHlwZT0iYnV0dG9uIiBjbGFzcz0i"
    "cHktMi41IHJvdW5kZWQteGwgdGV4dC1bMTFweF0gZm9udC1ib2xkIHRleHQtd2hpdGUiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9y"
    "OiAjRDkwNDE2OyI+U3luYyBMaXZlIFByaWNlczwvYnV0dG9uPgogICAgICAgICAgPGJ1dHRvbiBpZD0ic3RTeW5jRnVuZHNCdG4i"
    "IHR5cGU9ImJ1dHRvbiIgY2xhc3M9InB5LTIuNSByb3VuZGVkLXhsIHRleHQtWzExcHhdIGZvbnQtYm9sZCIgc3R5bGU9ImJhY2tn"
    "cm91bmQtY29sb3I6IHZhcigtLW9rLXNvZnQpOyBjb2xvcjogdmFyKC0tb2staW5rKTsiPlN5bmMgRnVuZGFtZW50YWxzPC9idXR0"
    "b24+CiAgICAgICAgPC9kaXY+CiAgICAgICAgPGxhYmVsIGNsYXNzPSJ3LWZ1bGwgcHktMi41IHB4LTMgcm91bmRlZC14bCB0ZXh0"
    "LVsxMXB4XSBmb250LWJvbGQgZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1iZXR3ZWVuIGN1cnNvci1wb2ludGVyIiBzdHlsZT0i"
    "YmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgYm9yZGVyOiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsiPgogICAg"
    "ICAgICAgPHNwYW4+VXBsb2FkIEJ1cnNhIENTViAobWVyZ2UgbWV0YWRhdGEgLyBvcHRpb25hbCBGVik8L3NwYW4+CiAgICAgICAg"
    "ICA8c3BhbiBzdHlsZT0iY29sb3I6IHZhcigtLWJyYW5kKTsiPkNob29zZTwvc3Bhbj4KICAgICAgICAgIDxpbnB1dCBpZD0iY3N2"
    "VXBsb2FkSW4iIHR5cGU9ImZpbGUiIGFjY2VwdD0iLmNzdix0ZXh0L2NzdiIgY2xhc3M9ImhpZGRlbiIgLz4KICAgICAgICA8L2xh"
    "YmVsPgogICAgICAgIDxmb3JtIGlkPSJhZGRTdG9ja0Zvcm0iIGNsYXNzPSJyb3VuZGVkLXhsIHAtMi41IHNwYWNlLXktMS41IiBz"
    "dHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsiPgogICAgICAgICAgPHAgY2xhc3M9InRleHQtWzkuNXB4"
    "XSBmb250LWJvbGQgdXBwZXJjYXNlIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+QWRkIEN1c3RvbSBCdXJzYSBDb3Vu"
    "dGVyPC9wPgogICAgICAgICAgPGRpdiBjbGFzcz0iZ3JpZCBncmlkLWNvbHMtMyBnYXAtMS41Ij4KICAgICAgICAgICAgPGlucHV0"
    "IGlkPSJhc1RpY2tlciIgcmVxdWlyZWQgcGxhY2Vob2xkZXI9IkFFT04uS0wiIGNsYXNzPSJyb3VuZGVkLWxnIHB4LTIgcHktMS41"
    "IHRleHQtWzExcHhdIGZvbnQtbW9uby1udW0iIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlKTsgY29sb3I6"
    "IHZhcigtLXRleHQpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyIgLz4KICAgICAgICAgICAgPGlucHV0IGlkPSJh"
    "c0NvZGUiIHBsYWNlaG9sZGVyPSI2NTk5IiBjbGFzcz0icm91bmRlZC1sZyBweC0yIHB5LTEuNSB0ZXh0LVsxMXB4XSBmb250LW1v"
    "bm8tbnVtIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZSk7IGNvbG9yOiB2YXIoLS10ZXh0KTsgYm9yZGVy"
    "OiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsiIC8+CiAgICAgICAgICAgIDxzZWxlY3QgaWQ9ImFzQ2F0IiBjbGFzcz0icm91bmRl"
    "ZC1sZyBweC0xLjUgcHktMS41IHRleHQtWzExcHhdIGZvbnQtc2VtaWJvbGQiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIo"
    "LS1zdXJmYWNlKTsgY29sb3I6IHZhcigtLXRleHQpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyI+CiAgICAgICAg"
    "ICAgICAgPG9wdGlvbj5CYW5raW5nPC9vcHRpb24+PG9wdGlvbj5VdGlsaXRpZXM8L29wdGlvbj48b3B0aW9uPlRlbGNvPC9vcHRp"
    "b24+PG9wdGlvbj5UZWNoPC9vcHRpb24+PG9wdGlvbj5Db25zdHJ1Y3Rpb248L29wdGlvbj48b3B0aW9uPkhlYWx0aGNhcmU8L29w"
    "dGlvbj48b3B0aW9uPlBsYW50YXRpb248L29wdGlvbj48b3B0aW9uPkVuZXJneTwvb3B0aW9uPjxvcHRpb24+Q29uc3VtZXI8L29w"
    "dGlvbj48b3B0aW9uPkluZHVzdHJpYWw8L29wdGlvbj48b3B0aW9uPlJFSVQ8L29wdGlvbj48b3B0aW9uPkVURjwvb3B0aW9uPgog"
    "ICAgICAgICAgICA8L3NlbGVjdD4KICAgICAgICAgIDwvZGl2PgogICAgICAgICAgPGRpdiBjbGFzcz0iZ3JpZCBncmlkLWNvbHMt"
    "MyBnYXAtMS41Ij4KICAgICAgICAgICAgPGlucHV0IGlkPSJhc05hbWUiIHJlcXVpcmVkIHBsYWNlaG9sZGVyPSJDb21wYW55IE5h"
    "bWUiIGNsYXNzPSJjb2wtc3Bhbi0yIHJvdW5kZWQtbGcgcHgtMiBweS0xLjUgdGV4dC1bMTFweF0iIHN0eWxlPSJiYWNrZ3JvdW5k"
    "LWNvbG9yOiB2YXIoLS1zdXJmYWNlKTsgY29sb3I6IHZhcigtLXRleHQpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIp"
    "OyIgLz4KICAgICAgICAgICAgPGxhYmVsIGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWNlbnRlciBnYXAtMSB0ZXh0"
    "LVsxMHB4XSBmb250LWJvbGQiPjxpbnB1dCBpZD0iYXNTaGFyaWFoIiB0eXBlPSJjaGVja2JveCIgY2hlY2tlZCBjbGFzcz0iYWNj"
    "ZW50LWVtZXJhbGQtNjAwIiAvPiBTaGFyaWFoPC9sYWJlbD4KICAgICAgICAgIDwvZGl2PgogICAgICAgICAgPGJ1dHRvbiB0eXBl"
    "PSJzdWJtaXQiIGNsYXNzPSJ3LWZ1bGwgcHktMS41IHJvdW5kZWQtbGcgdGV4dC1bMTFweF0gZm9udC1ib2xkIHRleHQtd2hpdGUi"
    "IHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiAjMUMxOTE3OyI+QWRkIENvdW50ZXI8L2J1dHRvbj4KICAgICAgICA8L2Zvcm0+CiAg"
    "ICAgICAgPGJ1dHRvbiBpZD0icmVzZXREYkJ0biIgdHlwZT0iYnV0dG9uIiBjbGFzcz0idy1mdWxsIHB5LTIgcm91bmRlZC14bCB0"
    "ZXh0LVsxMXB4XSBmb250LWJvbGQiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1ibGstc29mdCk7IGNvbG9yOiB2YXIo"
    "LS1ibGstaW5rKTsiPlJlc2V0IERhdGFiYXNlIHRvIENsZWFuIFNlZWQ8L2J1dHRvbj4KICAgICAgPC9kaXY+CgogICAgICA8IS0t"
    "IEVkaXRhYmxlIFJpc2sgVGhyZXNob2xkcyAtLT4KICAgICAgPGRpdiBjbGFzcz0iY2FyZCByb3VuZGVkLVsyMnB4XSBwLTQgc3Bh"
    "Y2UteS0yLjUiPgogICAgICAgIDxoMyBjbGFzcz0idGV4dC1bMTAuNXB4XSBmb250LWJvbGQgdXBwZXJjYXNlIHRyYWNraW5nLXdp"
    "ZGVyIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+UmlzayBHYXRlIFRocmVzaG9sZHM8L2gzPgogICAgICAgIDxkaXYg"
    "Y2xhc3M9ImdyaWQgZ3JpZC1jb2xzLTIgZ2FwLTIgdGV4dC1bMTAuNXB4XSI+CiAgICAgICAgICA8bGFiZWwgY2xhc3M9InNwYWNl"
    "LXktMC41Ij48c3BhbiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+TWluIFByaWNlIChSTSk8L3NwYW4+PGlucHV0IGlk"
    "PSJ0aE1pblAiIHR5cGU9Im51bWJlciIgc3RlcD0iMC4wNSIgY2xhc3M9InctZnVsbCByb3VuZGVkLWxnIHB4LTIgcHktMS41IGZv"
    "bnQtbW9uby1udW0iIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlLTIpOyBjb2xvcjogdmFyKC0tdGV4dCk7"
    "IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7IiAvPjwvbGFiZWw+CiAgICAgICAgICA8bGFiZWwgY2xhc3M9InNwYWNl"
    "LXktMC41Ij48c3BhbiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+TWluIEFEVFYgKFJNKTwvc3Bhbj48aW5wdXQgaWQ9"
    "InRoTWluQWR0diIgdHlwZT0ibnVtYmVyIiBzdGVwPSI1MDAwMCIgY2xhc3M9InctZnVsbCByb3VuZGVkLWxnIHB4LTIgcHktMS41"
    "IGZvbnQtbW9uby1udW0iIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlLTIpOyBjb2xvcjogdmFyKC0tdGV4"
    "dCk7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7IiAvPjwvbGFiZWw+CiAgICAgICAgICA8bGFiZWwgY2xhc3M9InNw"
    "YWNlLXktMC41Ij48c3BhbiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+TWF4IDUyVyBERCAoJSk8L3NwYW4+PGlucHV0"
    "IGlkPSJ0aE1heERkIiB0eXBlPSJudW1iZXIiIHN0ZXA9IjEiIGNsYXNzPSJ3LWZ1bGwgcm91bmRlZC1sZyBweC0yIHB5LTEuNSBm"
    "b250LW1vbm8tbnVtIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgY29sb3I6IHZhcigtLXRleHQp"
    "OyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyIgLz48L2xhYmVsPgogICAgICAgICAgPGxhYmVsIGNsYXNzPSJzcGFj"
    "ZS15LTAuNSI+PHNwYW4gc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPk1heCAxRCBEcm9wICglKTwvc3Bhbj48aW5wdXQg"
    "aWQ9InRoTWF4RHJvcCIgdHlwZT0ibnVtYmVyIiBzdGVwPSIwLjUiIGNsYXNzPSJ3LWZ1bGwgcm91bmRlZC1sZyBweC0yIHB5LTEu"
    "NSBmb250LW1vbm8tbnVtIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgY29sb3I6IHZhcigtLXRl"
    "eHQpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyIgLz48L2xhYmVsPgogICAgICAgICAgPGxhYmVsIGNsYXNzPSJz"
    "cGFjZS15LTAuNSI+PHNwYW4gc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPlJTSSBCbG9jayBMb3c8L3NwYW4+PGlucHV0"
    "IGlkPSJ0aFJzaUxvIiB0eXBlPSJudW1iZXIiIHN0ZXA9IjEiIGNsYXNzPSJ3LWZ1bGwgcm91bmRlZC1sZyBweC0yIHB5LTEuNSBm"
    "b250LW1vbm8tbnVtIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgY29sb3I6IHZhcigtLXRleHQp"
    "OyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyIgLz48L2xhYmVsPgogICAgICAgICAgPGxhYmVsIGNsYXNzPSJzcGFj"
    "ZS15LTAuNSI+PHNwYW4gc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPlJTSSBCbG9jayBIaWdoPC9zcGFuPjxpbnB1dCBp"
    "ZD0idGhSc2lIaSIgdHlwZT0ibnVtYmVyIiBzdGVwPSIxIiBjbGFzcz0idy1mdWxsIHJvdW5kZWQtbGcgcHgtMiBweS0xLjUgZm9u"
    "dC1tb25vLW51bSIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UtMik7IGNvbG9yOiB2YXIoLS10ZXh0KTsg"
    "Ym9yZGVyOiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsiIC8+PC9sYWJlbD4KICAgICAgICA8L2Rpdj4KICAgICAgICA8YnV0dG9u"
    "IGlkPSJzYXZlVGhCdG4iIHR5cGU9ImJ1dHRvbiIgY2xhc3M9InctZnVsbCBweS0yIHJvdW5kZWQteGwgdGV4dC1bMTFweF0gZm9u"
    "dC1ib2xkIHRleHQtd2hpdGUiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiAjMUMxOTE3OyI+U2F2ZSBUaHJlc2hvbGRzPC9idXR0"
    "b24+CiAgICAgIDwvZGl2PgogICAgPC9zZWN0aW9uPgogIDwvZGl2PgoKICA8IS0tIEJPVFRPTSBGTE9BVElORyBQSUxMIERPQ0sg"
    "LS0+CiAgPGRpdiBjbGFzcz0iZml4ZWQgYm90dG9tLTQgbGVmdC0xLzIgLXRyYW5zbGF0ZS14LTEvMiB6LTQwIHctW2NhbGMoMTAw"
    "JS0yMHB4KV0gbWF4LXctWzQ2NHB4XSBmbGV4IGl0ZW1zLWNlbnRlciBnYXAtMS41Ij4KICAgIDxuYXYgY2xhc3M9ImRvY2sgZmxl"
    "eC0xIHJvdW5kZWQtZnVsbCBoLVs1OHB4XSBwLVs1cHhdIGdyaWQgZ3JpZC1jb2xzLTUgaXRlbXMtY2VudGVyIHJlbGF0aXZlIj4K"
    "ICAgICAgPGRpdiBpZD0ibmF2U2xpZGVyIiBjbGFzcz0ibmF2LXNsaWRlciI+PC9kaXY+CiAgICAgIDxidXR0b24gdHlwZT0iYnV0"
    "dG9uIiBkYXRhLXRhYj0ic2NyZWVuZXIiIGNsYXNzPSJuYXYtYnRuIGlzLWFjdGl2ZSBoLWZ1bGwgcm91bmRlZC1mdWxsIGZsZXgg"
    "ZmxleC1jb2wgaXRlbXMtY2VudGVyIGp1c3RpZnktY2VudGVyIGdhcC0wLjUiPgogICAgICAgIDxzdmcgY2xhc3M9InctWzE3cHhd"
    "IGgtWzE3cHhdIiB2aWV3Qm94PSIwIDAgMjQgMjQiIGZpbGw9Im5vbmUiIHN0cm9rZT0iY3VycmVudENvbG9yIiBzdHJva2Utd2lk"
    "dGg9IjIiPjxjaXJjbGUgY3g9IjEyIiBjeT0iMTIiIHI9IjkiLz48cGF0aCBkPSJNMTIgMTIgMTYgOCIvPjwvc3ZnPgogICAgICAg"
    "IDxzcGFuIGNsYXNzPSJ0ZXh0LVs4LjVweF0gZm9udC1ib2xkIj5TY3JlZW5lcjwvc3Bhbj4KICAgICAgPC9idXR0b24+CiAgICAg"
    "IDxidXR0b24gdHlwZT0iYnV0dG9uIiBkYXRhLXRhYj0icmlzayIgY2xhc3M9Im5hdi1idG4gaC1mdWxsIHJvdW5kZWQtZnVsbCBm"
    "bGV4IGZsZXgtY29sIGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWNlbnRlciBnYXAtMC41Ij4KICAgICAgICA8c3ZnIGNsYXNzPSJ3LVsx"
    "N3B4XSBoLVsxN3B4XSIgdmlld0JveD0iMCAwIDI0IDI0IiBmaWxsPSJub25lIiBzdHJva2U9ImN1cnJlbnRDb2xvciIgc3Ryb2tl"
    "LXdpZHRoPSIyIj48cGF0aCBkPSJNMTIgOXY0TTEyIDE3aC4wMSIvPjxwYXRoIGQ9Ik0xMC4zIDMuOSAxLjggMThhMiAyIDAgMCAw"
    "IDEuNyAzaDE3YTIgMiAwIDAgMCAxLjctM0wxMy43IDMuOWEyIDIgMCAwIDAtMy40IDBaIi8+PC9zdmc+CiAgICAgICAgPHNwYW4g"
    "Y2xhc3M9InRleHQtWzguNXB4XSBmb250LWJvbGQiPlJpc2s8L3NwYW4+CiAgICAgIDwvYnV0dG9uPgogICAgICA8YnV0dG9uIHR5"
    "cGU9ImJ1dHRvbiIgZGF0YS10YWI9ImludGVsIiBjbGFzcz0ibmF2LWJ0biBoLWZ1bGwgcm91bmRlZC1mdWxsIGZsZXggZmxleC1j"
    "b2wgaXRlbXMtY2VudGVyIGp1c3RpZnktY2VudGVyIGdhcC0wLjUiPgogICAgICAgIDxzdmcgY2xhc3M9InctWzE3cHhdIGgtWzE3"
    "cHhdIiB2aWV3Qm94PSIwIDAgMjQgMjQiIGZpbGw9Im5vbmUiIHN0cm9rZT0iY3VycmVudENvbG9yIiBzdHJva2Utd2lkdGg9IjIi"
    "PjxwYXRoIGQ9Ik0xMiAzbDEuOCA1LjJMMTkgMTBsLTUuMiAxLjhMMTIgMTdsLTEuOC01LjJMNSAxMGw1LjItMS44TDEyIDN6Ii8+"
    "PC9zdmc+CiAgICAgICAgPHNwYW4gY2xhc3M9InRleHQtWzguNXB4XSBmb250LWJvbGQiPkFJIEludGVsPC9zcGFuPgogICAgICA8"
    "L2J1dHRvbj4KICAgICAgPGJ1dHRvbiB0eXBlPSJidXR0b24iIGRhdGEtdGFiPSJwb3J0Zm9saW8iIGNsYXNzPSJuYXYtYnRuIGgt"
    "ZnVsbCByb3VuZGVkLWZ1bGwgZmxleCBmbGV4LWNvbCBpdGVtcy1jZW50ZXIganVzdGlmeS1jZW50ZXIgZ2FwLTAuNSI+CiAgICAg"
    "ICAgPHN2ZyBjbGFzcz0idy1bMTdweF0gaC1bMTdweF0iIHZpZXdCb3g9IjAgMCAyNCAyNCIgZmlsbD0ibm9uZSIgc3Ryb2tlPSJj"
    "dXJyZW50Q29sb3IiIHN0cm9rZS13aWR0aD0iMiI+PHJlY3QgeD0iMyIgeT0iNyIgd2lkdGg9IjE4IiBoZWlnaHQ9IjEzIiByeD0i"
    "MiIvPjxwYXRoIGQ9Ik04IDdWNWEyIDIgMCAwIDEgMi0yaDRhMiAyIDAgMCAxIDIgMnYyIi8+PC9zdmc+CiAgICAgICAgPHNwYW4g"
    "Y2xhc3M9InRleHQtWzguNXB4XSBmb250LWJvbGQiPlBvcnRmb2xpbzwvc3Bhbj4KICAgICAgPC9idXR0b24+CiAgICAgIDxidXR0"
    "b24gdHlwZT0iYnV0dG9uIiBkYXRhLXRhYj0ic2V0dGluZ3MiIGNsYXNzPSJuYXYtYnRuIGgtZnVsbCByb3VuZGVkLWZ1bGwgZmxl"
    "eCBmbGV4LWNvbCBpdGVtcy1jZW50ZXIganVzdGlmeS1jZW50ZXIgZ2FwLTAuNSI+CiAgICAgICAgPHN2ZyBjbGFzcz0idy1bMTdw"
    "eF0gaC1bMTdweF0iIHZpZXdCb3g9IjAgMCAyNCAyNCIgZmlsbD0ibm9uZSIgc3Ryb2tlPSJjdXJyZW50Q29sb3IiIHN0cm9rZS13"
    "aWR0aD0iMiI+PGNpcmNsZSBjeD0iMTIiIGN5PSIxMiIgcj0iMyIvPjxwYXRoIGQ9Ik0xOS40IDE1YTEuNjUgMS42NSAwIDAgMCAu"
    "MzMgMS44MmwuMDYuMDZhMiAyIDAgMSAxLTIuODMgMi44M2wtLjA2LS4wNmExLjY1IDEuNjUgMCAwIDAtMS44Mi0uMzMgMS42NSAx"
    "LjY1IDAgMCAwLTEgMS41MVYyMWEyIDIgMCAxIDEtNCAwdi0uMDlhMS42NSAxLjY1IDAgMCAwLTEtMS41MSAxLjY1IDEuNjUgMCAw"
    "IDAtMS44Mi4zM2wtLjA2LjA2YTIgMiAwIDEgMS0yLjgzLTIuODNsLjA2LS4wNmExLjY1IDEuNjUgMCAwIDAgLjMzLTEuODIgMS42"
    "NSAxLjY1IDAgMCAwLTEuNTEtMUgzYTIgMiAwIDEgMSAwLTRoLjA5YTEuNjUgMS42NSAwIDAgMCAxLjUxLTEgMS42NSAxLjY1IDAg"
    "MCAwLS4zMy0xLjgybC0uMDYtLjA2YTIgMiAwIDEgMSAyLjgzLTIuODNsLjA2LjA2YTEuNjUgMS42NSAwIDAgMCAxLjgyLjMzaC4w"
    "OWExLjY1IDEuNjUgMCAwIDAgMS0xLjUxVjNhMiAyIDAgMSAxIDQgMHYuMDlhMS42NSAxLjY1IDAgMCAwIDEgMS41MSAxLjY1IDEu"
    "NjUgMCAwIDAgMS44Mi0uMzNsLjA2LS4wNmEyIDIgMCAxIDEgMi44MyAyLjgzbC0uMDYuMDZhMS42NSAxLjY1IDAgMCAwLS4zMyAx"
    "Ljgydi4wOWExLjY1IDEuNjUgMCAwIDAgMS41MSAxSDIxYTIgMiAwIDEgMSAwIDRoLS4wOWExLjY1IDEuNjUgMCAwIDAtMS41MSAx"
    "WiIvPjwvc3ZnPgogICAgICAgIDxzcGFuIGNsYXNzPSJ0ZXh0LVs4LjVweF0gZm9udC1ib2xkIj5TZXR0aW5nczwvc3Bhbj4KICAg"
    "ICAgPC9idXR0b24+CiAgICA8L25hdj4KICAgIDxidXR0b24gaWQ9InNoYXJpYWhCdG4iIHR5cGU9ImJ1dHRvbiIgY2xhc3M9InNo"
    "YXJpYWgtY2hpcCBkb2NrIHNocmluay0wIGgtWzU4cHhdIHB4LTIuNSByb3VuZGVkLWZ1bGwgZmxleCBmbGV4LWNvbCBpdGVtcy1j"
    "ZW50ZXIganVzdGlmeS1jZW50ZXIgZ2FwLTAuNSIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPgogICAgICA8c3ZnIGNs"
    "YXNzPSJ3LTQgaC00IiB2aWV3Qm94PSIwIDAgMjQgMjQiIGZpbGw9ImN1cnJlbnRDb2xvciI+PHBhdGggZD0iTTE3LjUgMTQuNEE2"
    "LjUgNi41IDAgMCAxIDkuNiA2LjVjMC0xIC4yLTEuOS42LTIuOGEuNi42IDAgMCAwLS43LS44QTkgOSAwIDEgMCAyMS4xIDE0LjVh"
    "LjYuNiAwIDAgMC0uOC0uN2MtLjkuNC0xLjguNi0yLjguNloiLz48L3N2Zz4KICAgICAgPHNwYW4gaWQ9InNoYXJpYWhMYmwiIGNs"
    "YXNzPSJ0ZXh0LVs4cHhdIGZvbnQtZXh0cmFib2xkIHVwcGVyY2FzZSI+QUxMPC9zcGFuPgogICAgPC9idXR0b24+CiAgPC9kaXY+"
    "CgogIDwhLS0gU1RPQ0sgREVUQUlMIEJPVFRPTSBTSEVFVCAtLT4KICA8ZGl2IGlkPSJkZXRhaWxNb2RhbCIgY2xhc3M9ImhpZGRl"
    "biBmaXhlZCBpbnNldC0wIHotNTAgZmxleCBpdGVtcy1lbmQgc206aXRlbXMtY2VudGVyIGp1c3RpZnktY2VudGVyIj4KICAgIDxk"
    "aXYgaWQ9ImRldGFpbEJnIiBjbGFzcz0ic2hlZXQtYmcgYWJzb2x1dGUgaW5zZXQtMCBvcGFjaXR5LTAiPjwvZGl2PgogICAgPGRp"
    "diBpZD0iZGV0YWlsUGFuZWwiIGNsYXNzPSJzaGVldC1wYW5lbCByZWxhdGl2ZSB3LWZ1bGwgc206bWF4LXctWzQ2MHB4XSBtYXgt"
    "aC1bOTB2aF0gb3ZlcmZsb3cteS1hdXRvIHJvdW5kZWQtdC1bMjhweF0gc206cm91bmRlZC1bMjhweF0gcC00IHRyYW5zbGF0ZS15"
    "LWZ1bGwgb3BhY2l0eS0wIHNwYWNlLXktMyI+CiAgICAgIDxkaXYgY2xhc3M9InctMTAgaC0xIHJvdW5kZWQtZnVsbCBteC1hdXRv"
    "IiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0zKTsiPjwvZGl2PgogICAgICA8ZGl2IGlkPSJkZXRhaWxC"
    "b2R5IiBjbGFzcz0ic3BhY2UteS0zIj48L2Rpdj4KICAgIDwvZGl2PgogIDwvZGl2PgoKICA8IS0tIFRPQVNUIC0tPgogIDxkaXYg"
    "aWQ9InRvYXN0IiBjbGFzcz0iZml4ZWQgbGVmdC0xLzIgLXRyYW5zbGF0ZS14LTEvMiB6LVs3MF0gcG9pbnRlci1ldmVudHMtbm9u"
    "ZSBvcGFjaXR5LTAgdHJhbnNpdGlvbi1vcGFjaXR5IGR1cmF0aW9uLTIwMCBtYXgtdy1bOTJ2d10iIHN0eWxlPSJib3R0b206IDg0"
    "cHg7Ij4KICAgIDxkaXYgaWQ9InRvYXN0TXNnIiBjbGFzcz0icHgtNCBweS0yIHJvdW5kZWQtMnhsIHRleHQteHMgZm9udC1zZW1p"
    "Ym9sZCB0ZXh0LXdoaXRlIHNoYWRvdy14bCB0ZXh0LWNlbnRlciIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6ICMxQzE5MTc7Ij48"
    "L2Rpdj4KICA8L2Rpdj4KCiAgPHNjcmlwdD4KICAgIGNvbnN0IGVzYyA9IHYgPT4gU3RyaW5nKHYgPz8gJycpLnJlcGxhY2UoL1sm"
    "PD4iJ10vZywgYyA9PiAoeycmJzonJmFtcDsnLCc8JzonJmx0OycsJz4nOicmZ3Q7JywnIic6JyZxdW90OycsIiciOicmIzM5Oyd9"
    "W2NdKSk7CiAgICBjb25zdCBmbXRSbSA9ICh2LCBkPTIpID0+ICh2ID09PSBudWxsIHx8IHYgPT09IHVuZGVmaW5lZCB8fCBpc05h"
    "Tih2KSkgPyAnTi9BJyA6IGBSTSR7TnVtYmVyKHYpLnRvRml4ZWQoZCl9YDsKICAgIGNvbnN0IGZtdFBjdCA9ICh2LCBkPTEsIHNp"
    "Z249ZmFsc2UpID0+ICh2ID09PSBudWxsIHx8IHYgPT09IHVuZGVmaW5lZCB8fCBpc05hTih2KSkgPyAnTi9BJyA6IGAke3NpZ24g"
    "JiYgTnVtYmVyKHYpPjA/JysnOicnfSR7TnVtYmVyKHYpLnRvRml4ZWQoZCl9JWA7CiAgICBjb25zdCBmbXRBZHR2ID0gdiA9PiAo"
    "diA9PT0gbnVsbCB8fCB2ID09PSB1bmRlZmluZWQgfHwgaXNOYU4odikgfHwgdiA8PSAwKSA/ICdOL0EnIDogKHYgPj0gMWU2ID8g"
    "YFJNJHsodi8xZTYpLnRvRml4ZWQoMil9TWAgOiBgUk0ke01hdGgucm91bmQodi8xZTMpfWtgKTsKCiAgICBjb25zdCBUQUJTID0g"
    "WydzY3JlZW5lcicsJ3Jpc2snLCdpbnRlbCcsJ3BvcnRmb2xpbycsJ3NldHRpbmdzJ107CiAgICBsZXQgYWN0aXZlVGFiID0gJ3Nj"
    "cmVlbmVyJywgc2hhcmlhaE9ubHkgPSBmYWxzZSwgYWN0aXZlQ2F0ID0gJ0FsbCcsIGdhdGVGaWx0ZXIgPSAnQUxMJywgdmlld01v"
    "ZGUgPSAnbGlzdCcsIHNlYXJjaFEgPSAnJzsKICAgIGxldCBzdG9ja3MgPSBbXSwgbW9kZWwgPSB7fSwgYmVuY2htYXJrID0ge30s"
    "IHRocmVzaG9sZHMgPSB7fSwgc3luY1RpbWVyID0gbnVsbCwgY3VycmVudERldGFpbFRpY2tlciA9IG51bGw7CiAgICBsZXQgcGZT"
    "dHlsZSA9ICdiYWxhbmNlZCcsIHBmQ2FwID0gMTAwMDA7CgogICAgbGV0IHRvYXN0VG1yID0gbnVsbDsKICAgIGNvbnN0IHRvYXN0"
    "ID0gKG1zZywgZXJyPWZhbHNlKSA9PiB7CiAgICAgIGNvbnN0IGVsID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RvYXN0Jyks"
    "IGJveCA9IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0b2FzdE1zZycpOwogICAgICBib3gudGV4dENvbnRlbnQgPSBtc2c7IGJv"
    "eC5zdHlsZS5iYWNrZ3JvdW5kQ29sb3IgPSBlcnIgPyAnI0JFMTIzQycgOiAnIzFDMTkxNyc7CiAgICAgIGVsLmNsYXNzTGlzdC5y"
    "ZW1vdmUoJ29wYWNpdHktMCcpOyBjbGVhclRpbWVvdXQodG9hc3RUbXIpOwogICAgICB0b2FzdFRtciA9IHNldFRpbWVvdXQoKCkg"
    "PT4gZWwuY2xhc3NMaXN0LmFkZCgnb3BhY2l0eS0wJyksIGVyciA/IDQyMDAgOiAyNTAwKTsKICAgIH07CgogICAgYXN5bmMgZnVu"
    "Y3Rpb24gYXBpKHVybCwgb3B0cz17fSkgewogICAgICBjb25zdCByID0gYXdhaXQgZmV0Y2godXJsLCB7IGNhY2hlOiAnbm8tc3Rv"
    "cmUnLCAuLi5vcHRzIH0pOwogICAgICBjb25zdCB0eHQgPSBhd2FpdCByLnRleHQoKTsKICAgICAgbGV0IGogPSB7fTsKICAgICAg"
    "dHJ5IHsgaiA9IEpTT04ucGFyc2UodHh0KTsgfSBjYXRjaCB7IGogPSB7IGRldGFpbDogdHh0LnNsaWNlKDAsIDE4MCkgfTsgfQog"
    "ICAgICBpZiAoIXIub2spIHRocm93IG5ldyBFcnJvcihqLmRldGFpbCB8fCBgSFRUUCAke3Iuc3RhdHVzfWApOwogICAgICByZXR1"
    "cm4gajsKICAgIH0KCiAgICBmdW5jdGlvbiBhcHBseVRoZW1lKG1vZGUpIHsKICAgICAgY29uc3QgZCA9IG1vZGUgPT09ICdkYXJr"
    "JzsKICAgICAgZG9jdW1lbnQuZG9jdW1lbnRFbGVtZW50LmNsYXNzTGlzdC50b2dnbGUoJ2RhcmsnLCBkKTsKICAgICAgZG9jdW1l"
    "bnQuZ2V0RWxlbWVudEJ5SWQoJ2ljb25TdW4nKS5jbGFzc0xpc3QudG9nZ2xlKCdoaWRkZW4nLCAhZCk7CiAgICAgIGRvY3VtZW50"
    "LmdldEVsZW1lbnRCeUlkKCdpY29uTW9vbicpLmNsYXNzTGlzdC50b2dnbGUoJ2hpZGRlbicsIGQpOwogICAgICBkb2N1bWVudC5n"
    "ZXRFbGVtZW50QnlJZCgnbWV0YVRoZW1lQ29sb3InKS5zZXRBdHRyaWJ1dGUoJ2NvbnRlbnQnLCBkID8gJyMwRTBDMEQnIDogJyNG"
    "N0Y2RjQnKTsKICAgICAgdHJ5IHsgbG9jYWxTdG9yYWdlLnNldEl0ZW0oJ2JwM190aGVtZScsIG1vZGUpOyB9IGNhdGNoIHt9CiAg"
    "ICB9CgogICAgZnVuY3Rpb24gdXBkYXRlU2Vzc2lvbigpIHsKICAgICAgY29uc3QgbXl0ID0gbmV3IERhdGUobmV3IERhdGUoKS50"
    "b0xvY2FsZVN0cmluZygnZW4tVVMnLCB7IHRpbWVab25lOiAnQXNpYS9LdWFsYV9MdW1wdXInIH0pKTsKICAgICAgY29uc3Qgd2Qg"
    "PSBteXQuZ2V0RGF5KCksIG0gPSBteXQuZ2V0SG91cnMoKSo2MCArIG15dC5nZXRNaW51dGVzKCk7CiAgICAgIGNvbnN0IHdrID0g"
    "d2QgPj0gMSAmJiB3ZCA8PSA1OwogICAgICBsZXQgbGJsID0gJ01hcmtldCBDbG9zZWQnLCBjb2wgPSAnIzk0QTNCOCc7CiAgICAg"
    "IGlmICh3ayAmJiBtID49IDUxMCAmJiBtIDwgNTQwKSB7IGxibCA9ICdQcmUtTWFya2V0IOKAoiA5OjAwIEFNJzsgY29sID0gJ3Zh"
    "cigtLXdhdGNoKSc7IH0KICAgICAgZWxzZSBpZiAod2sgJiYgKChtID49IDU0MCAmJiBtIDwgNzUwKSB8fCAobSA+PSA4NzAgJiYg"
    "bSA8IDEwMjApKSkgeyBsYmwgPSAnTWFya2V0IE9wZW4nOyBjb2wgPSAndmFyKC0tb2spJzsgfQogICAgICBlbHNlIGlmICh3ayAm"
    "JiBtID49IDc1MCAmJiBtIDwgODcwKSB7IGxibCA9ICdNaWRkYXkgQnJlYWsnOyBjb2wgPSAndmFyKC0tYnJhbmQpJzsgfQogICAg"
    "ICBlbHNlIGlmICh3ayAmJiBtID49IDEwMjAgJiYgbSA8IDEwODApIHsgbGJsID0gJ1Bvc3QtTWFya2V0JzsgY29sID0gJ3Zhcigt"
    "LXdhdGNoKSc7IH0KICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3Nlc3Npb25MYmwnKS50ZXh0Q29udGVudCA9IGxibDsK"
    "ICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3Nlc3Npb25Eb3QnKS5zdHlsZS5iYWNrZ3JvdW5kQ29sb3IgPSBjb2w7CiAg"
    "ICB9CgogICAgZnVuY3Rpb24gc3BhcmtTVkcocHRzLCBsZXZlbCkgewogICAgICBpZiAoIUFycmF5LmlzQXJyYXkocHRzKSB8fCBw"
    "dHMubGVuZ3RoIDwgMikgcmV0dXJuIGA8c3BhbiBjbGFzcz0idGV4dC1bOXB4XSBmb250LW1vbm8tbnVtIiBzdHlsZT0iY29sb3I6"
    "dmFyKC0tc3VidGV4dCk7Ij5ubyBjaGFydDwvc3Bhbj5gOwogICAgICBjb25zdCBtaW4gPSBNYXRoLm1pbiguLi5wdHMpLCBtYXgg"
    "PSBNYXRoLm1heCguLi5wdHMpLCBybmcgPSBtYXggLSBtaW4gfHwgMTsKICAgICAgY29uc3QgcG9seSA9IHB0cy5tYXAoKHYsaSk9"
    "PmAkeygoaS8ocHRzLmxlbmd0aC0xKSkqNjApLnRvRml4ZWQoMSl9LCR7KDIwLTItKCh2LW1pbikvcm5nKSoxNikudG9GaXhlZCgx"
    "KX1gKS5qb2luKCcgJyk7CiAgICAgIGNvbnN0IGNvbCA9IGxldmVsID09PSAnT0snID8gJyMwNTk2NjknIDogKGxldmVsID09PSAn"
    "V0FUQ0gnID8gJyNEOTc3MDYnIDogJyNFMTFENDgnKTsKICAgICAgcmV0dXJuIGA8c3ZnIHZpZXdCb3g9IjAgMCA2MCAyMiIgY2xh"
    "c3M9InctWzYwcHhdIGgtWzIycHhdIHNocmluay0wIj48cG9seWxpbmUgZmlsbD0ibm9uZSIgc3Ryb2tlPSIke2NvbH0iIHN0cm9r"
    "ZS13aWR0aD0iMiIgc3Ryb2tlLWxpbmVjYXA9InJvdW5kIiBzdHJva2UtbGluZWpvaW49InJvdW5kIiBwb2ludHM9IiR7cG9seX0i"
    "Lz48L3N2Zz5gOwogICAgfQoKICAgIGZ1bmN0aW9uIGdhdGVCYWRnZShsZXZlbCkgewogICAgICBpZiAobGV2ZWwgPT09ICdPSycp"
    "IHJldHVybiBgPHNwYW4gY2xhc3M9InBpbGwiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOnZhcigtLW9rLXNvZnQpO2NvbG9yOnZh"
    "cigtLW9rLWluayk7Ij5PSzwvc3Bhbj5gOwogICAgICBpZiAobGV2ZWwgPT09ICdXQVRDSCcpIHJldHVybiBgPHNwYW4gY2xhc3M9"
    "InBpbGwiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOnZhcigtLXdhdGNoLXNvZnQpO2NvbG9yOnZhcigtLXdhdGNoLWluayk7Ij5X"
    "QVRDSDwvc3Bhbj5gOwogICAgICByZXR1cm4gYDxzcGFuIGNsYXNzPSJwaWxsIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjp2YXIo"
    "LS1ibGstc29mdCk7Y29sb3I6dmFyKC0tYmxrLWluayk7Ij5CTE9DS0VEPC9zcGFuPmA7CiAgICB9CgogICAgY29uc3QgZ2V0UG9v"
    "bCA9ICgpID0+IHNoYXJpYWhPbmx5ID8gc3RvY2tzLmZpbHRlcihzID0+IHMuc2hhcmlhaCkgOiBzdG9ja3M7CgogICAgZnVuY3Rp"
    "b24gdXBkYXRlU3luY0JhcihzdCwgZnN0KSB7CiAgICAgIGNvbnN0IGJhciA9IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzeW5j"
    "QmFyJyk7CiAgICAgIGNvbnN0IHJ1bm5pbmcgPSBCb29sZWFuKHN0Py5ydW5uaW5nIHx8IGZzdD8ucnVubmluZyk7CiAgICAgIGRv"
    "Y3VtZW50LmdldEVsZW1lbnRCeUlkKCdzeW5jSWNvbicpLmNsYXNzTGlzdC50b2dnbGUoJ3NwaW4nLCBydW5uaW5nKTsKICAgICAg"
    "aWYgKHN0Py5ydW5uaW5nKSB7CiAgICAgICAgYmFyLmNsYXNzTGlzdC5yZW1vdmUoJ2hpZGRlbicpOwogICAgICAgIGNvbnN0IHRv"
    "dCA9IE51bWJlcihzdC50b3RhbCB8fCBzdG9ja3MubGVuZ3RoIHx8IDEpLCBlbmQgPSBOdW1iZXIoc3QuYmF0Y2hfZW5kIHx8IHN0"
    "LmN1cnNvciB8fCAwKTsKICAgICAgICBjb25zdCBwY3QgPSBNYXRoLm1pbigxMDAsIE1hdGgucm91bmQoKGVuZCAvIHRvdCkgKiAx"
    "MDApKTsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnc3luY0JhclRleHQnKS50ZXh0Q29udGVudCA9IGBTeW5jaW5n"
    "IFlhaG9vIDFZIHByaWNlcyAmIEFEVFYuLi5gOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzeW5jQmFyTWV0YScp"
    "LnRleHRDb250ZW50ID0gYCR7ZW5kfS8ke3RvdH1gOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzeW5jQmFyRmls"
    "bCcpLnN0eWxlLndpZHRoID0gYCR7TWF0aC5tYXgoOCwgcGN0KX0lYDsKICAgICAgfSBlbHNlIGlmIChmc3Q/LnJ1bm5pbmcpIHsK"
    "ICAgICAgICBiYXIuY2xhc3NMaXN0LnJlbW92ZSgnaGlkZGVuJyk7CiAgICAgICAgY29uc3QgdG90ID0gTnVtYmVyKGZzdC50b3Rh"
    "bCB8fCAxKSwgZG4gPSBOdW1iZXIoZnN0LmRvbmUgfHwgMCk7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3N5bmNC"
    "YXJUZXh0JykudGV4dENvbnRlbnQgPSBgU3luY2luZyBtdWx0aS15ZWFyIGZ1bmRhbWVudGFscy4uLmA7CiAgICAgICAgZG9jdW1l"
    "bnQuZ2V0RWxlbWVudEJ5SWQoJ3N5bmNCYXJNZXRhJykudGV4dENvbnRlbnQgPSBgJHtkbn0vJHt0b3R9YDsKICAgICAgICBkb2N1"
    "bWVudC5nZXRFbGVtZW50QnlJZCgnc3luY0JhckZpbGwnKS5zdHlsZS53aWR0aCA9IGAke01hdGgubWF4KDEwLCBNYXRoLnJvdW5k"
    "KChkbi90b3QpKjEwMCkpfSVgOwogICAgICB9IGVsc2UgewogICAgICAgIGJhci5jbGFzc0xpc3QuYWRkKCdoaWRkZW4nKTsKICAg"
    "ICAgfQogICAgfQoKICAgIGZ1bmN0aW9uIHBvbGxTeW5jKCkgewogICAgICBpZiAoc3luY1RpbWVyKSByZXR1cm47CiAgICAgIHN5"
    "bmNUaW1lciA9IHNldEludGVydmFsKGFzeW5jICgpID0+IHsKICAgICAgICB0cnkgewogICAgICAgICAgY29uc3QgZCA9IGF3YWl0"
    "IGFwaSgnL2FwaS9zeW5jL3N0YXR1cycpOwogICAgICAgICAgdXBkYXRlU3luY0JhcihkLnN5bmMsIGQuZnVuZF9zeW5jKTsKICAg"
    "ICAgICAgIGlmICghZC5zeW5jPy5ydW5uaW5nICYmICFkLmZ1bmRfc3luYz8ucnVubmluZykgewogICAgICAgICAgICBjbGVhcklu"
    "dGVydmFsKHN5bmNUaW1lcik7IHN5bmNUaW1lciA9IG51bGw7CiAgICAgICAgICAgIGF3YWl0IGxvYWRTY3JlZW5lcigpOwogICAg"
    "ICAgICAgICBpZiAoYWN0aXZlVGFiID09PSAncmlzaycpIHJlbmRlclJpc2soKTsKICAgICAgICAgICAgaWYgKGFjdGl2ZVRhYiA9"
    "PT0gJ3BvcnRmb2xpbycpIGF3YWl0IGxvYWRQb3J0Zm9saW8oKTsKICAgICAgICAgIH0KICAgICAgICB9IGNhdGNoIHsgY2xlYXJJ"
    "bnRlcnZhbChzeW5jVGltZXIpOyBzeW5jVGltZXIgPSBudWxsOyB9CiAgICAgIH0sIDIyMDApOwogICAgfQoKICAgIGFzeW5jIGZ1"
    "bmN0aW9uIGxvYWRTY3JlZW5lcigpIHsKICAgICAgdHJ5IHsKICAgICAgICBjb25zdCBkID0gYXdhaXQgYXBpKCcvYXBpL3NjcmVl"
    "bmVyJyk7CiAgICAgICAgc3RvY2tzID0gZC5zdG9ja3MgfHwgW107CiAgICAgICAgbW9kZWwgPSBkLm1vZGVsIHx8IHt9OwogICAg"
    "ICAgIGJlbmNobWFyayA9IGQuYmVuY2htYXJrIHx8IHt9OwogICAgICAgIHRocmVzaG9sZHMgPSBkLnRocmVzaG9sZHMgfHwge307"
    "CiAgICAgICAgdXBkYXRlU3luY0JhcihkLnN5bmMsIGQuZnVuZF9zeW5jKTsKICAgICAgICBpZiAoZC5zeW5jPy5ydW5uaW5nIHx8"
    "IGQuZnVuZF9zeW5jPy5ydW5uaW5nKSBwb2xsU3luYygpOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdoZWFkZXJT"
    "dWInKS50ZXh0Q29udGVudCA9IGAke2Qudm9sdW1lX3BlcnNpc3RlbnQgPyAnL2FwcC9kYXRhIFNRTGl0ZScgOiAnRXBoZW1lcmFs"
    "IFNRTGl0ZSd9IOKAoiAke3N0b2Nrcy5sZW5ndGh9IGNvdW50ZXJzYDsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgn"
    "a2xjaVBpbGwnKS50ZXh0Q29udGVudCA9IChiZW5jaG1hcmsucHJpY2UgIT0gbnVsbCkKICAgICAgICAgID8gYEtMQ0kgJHtOdW1i"
    "ZXIoYmVuY2htYXJrLnByaWNlKS50b0ZpeGVkKDEpfSAoJHtmbXRQY3QoYmVuY2htYXJrLnJldDMwZCwgMSwgdHJ1ZSl9KWAKICAg"
    "ICAgICAgIDogJ0tMQ0k6IE5vdCBzeW5jZWQnOwogICAgICAgIHJlbmRlclNjcmVlbmVyKCk7CiAgICAgICAgaWYgKGFjdGl2ZVRh"
    "YiA9PT0gJ3Jpc2snKSByZW5kZXJSaXNrKCk7CiAgICAgICAgaWYgKGFjdGl2ZVRhYiA9PT0gJ2ludGVsJykgbG9hZExlYXJuaW5n"
    "KCk7CiAgICAgIH0gY2F0Y2ggKGUpIHsgdG9hc3QoZS5tZXNzYWdlLCB0cnVlKTsgfQogICAgfQoKICAgIGZ1bmN0aW9uIHJlbmRl"
    "clNjcmVlbmVyKCkgewogICAgICB1cGRhdGVTZXNzaW9uKCk7CiAgICAgIGNvbnN0IHBvb2wgPSBnZXRQb29sKCk7CiAgICAgIGNv"
    "bnN0IG9rID0gcG9vbC5maWx0ZXIocyA9PiBzLmVsaWdpYmxlKS5sZW5ndGg7CiAgICAgIGNvbnN0IHdhID0gcG9vbC5maWx0ZXIo"
    "cyA9PiBzLnJpc2subGV2ZWwgPT09ICdXQVRDSCcpLmxlbmd0aDsKICAgICAgY29uc3QgYmsgPSBwb29sLmZpbHRlcihzID0+IHMu"
    "cmlzay5ibG9ja2VkKS5sZW5ndGg7CiAgICAgIGNvbnN0IHVwID0gcG9vbC5maWx0ZXIocyA9PiBzLnByaWNlID09PSBudWxsIHx8"
    "IHMucHJpY2UgPD0gMCkubGVuZ3RoOwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnY250T2snKS50ZXh0Q29udGVudCA9"
    "IG9rOwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnY250V2F0Y2gnKS50ZXh0Q29udGVudCA9IHdhOwogICAgICBkb2N1"
    "bWVudC5nZXRFbGVtZW50QnlJZCgnY250QmxrJykudGV4dENvbnRlbnQgPSBiazsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5"
    "SWQoJ2NudFVucCcpLnRleHRDb250ZW50ID0gdXA7CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJy5nc2VnJykuZm9y"
    "RWFjaChiID0+IGIuc3R5bGUuYm9yZGVyQ29sb3IgPSBiLmRhdGFzZXQuZ2ZpbHRlciA9PT0gZ2F0ZUZpbHRlciA/ICd2YXIoLS1i"
    "cmFuZCknIDogJ3RyYW5zcGFyZW50Jyk7CgogICAgICAvLyBTVFJJQ1QgVG9wIFJhZGFyOiBPTkxZIFJpc2stR2F0ZSBwYXNzZWQg"
    "Y291bnRlcnMgd2l0aCByZWFsIGNvbnZpY3Rpb24KICAgICAgY29uc3QgdG9wID0gWy4uLnBvb2xdLmZpbHRlcihzID0+IHMuZWxp"
    "Z2libGUgJiYgcy5jb252ICE9PSBudWxsICYmIHMucHJpY2UgPiAwKQogICAgICAgIC5zb3J0KChhLGIpID0+IChiLnN0YXR1cz09"
    "PSdCVVkgWk9ORSc/MTowKS0oYS5zdGF0dXM9PT0nQlVZIFpPTkUnPzE6MCkgfHwgKGIuY29udnx8MCktKGEuY29udnx8MCkpWzBd"
    "OwogICAgICBjb25zdCB0ckVsID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RvcFJhZGFyV3JhcCcpOwogICAgICBpZiAodG9w"
    "KSB7CiAgICAgICAgdHJFbC5pbm5lckhUTUwgPSBgPGJ1dHRvbiB0eXBlPSJidXR0b24iIGRhdGEtb3Blbj0iJHtlc2ModG9wLnRp"
    "Y2tlcil9IiBjbGFzcz0idy1mdWxsIGZsZXggaXRlbXMtY2VudGVyIGp1c3RpZnktYmV0d2VlbiBnYXAtMiB0ZXh0LWxlZnQiPgog"
    "ICAgICAgICAgPGRpdiBjbGFzcz0ibWluLXctMCI+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGdh"
    "cC0xLjUiPgogICAgICAgICAgICAgIDxzcGFuIGNsYXNzPSJ0ZXh0LVs5LjVweF0gZm9udC1ib2xkIHVwcGVyY2FzZSB0cmFja2lu"
    "Zy13aWRlciIgc3R5bGU9ImNvbG9yOnZhcigtLW9rLWluayk7Ij5Ub3AgRWxpZ2libGUgUmFkYXI8L3NwYW4+CiAgICAgICAgICAg"
    "ICAgJHt0b3Auc2hhcmlhaCA/IGA8c3BhbiBjbGFzcz0icGlsbCIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tb2stc29mdCk7Y29s"
    "b3I6dmFyKC0tb2staW5rKTsiPlM8L3NwYW4+YCA6ICcnfQogICAgICAgICAgICA8L2Rpdj4KICAgICAgICAgICAgPHAgY2xhc3M9"
    "ImZvbnQtbW9uby1udW0gdGV4dC14cyBmb250LWV4dHJhYm9sZCB0cnVuY2F0ZSBtdC0wLjUiPiR7ZXNjKHRvcC50aWNrZXIpfSAo"
    "JHtlc2ModG9wLmNvZGUpfSkg4oCiICR7Zm10Um0odG9wLnByaWNlKX08L3A+CiAgICAgICAgICAgIDxwIGNsYXNzPSJ0ZXh0LVsx"
    "MHB4XSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+QURUViAke2ZtdEFkdHYodG9wLmFkdHZSbSl9IOKAoiA1MlcgREQg"
    "JHt0b3AuZHJhd2Rvd241MndQY3QhPW51bGw/Jy0nK3RvcC5kcmF3ZG93bjUyd1BjdC50b0ZpeGVkKDEpKyclJzonTi9BJ308L3A+"
    "CiAgICAgICAgICA8L2Rpdj4KICAgICAgICAgIDxkaXYgY2xhc3M9InRleHQtcmlnaHQgc2hyaW5rLTAiPgogICAgICAgICAgICA8"
    "c3BhbiBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LXNtIGZvbnQtZXh0cmFib2xkIiBzdHlsZT0iY29sb3I6dmFyKC0tb2staW5r"
    "KTsiPiR7dG9wLmNvbnZ9JTwvc3Bhbj4KICAgICAgICAgICAgPHAgY2xhc3M9InRleHQtWzkuNXB4XSBmb250LWJvbGQiIHN0eWxl"
    "PSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPiR7ZXNjKHRvcC5zdGF0dXMpfTwvcD4KICAgICAgICAgIDwvZGl2PgogICAgICAgIDwv"
    "YnV0dG9uPmA7CiAgICAgICAgdHJFbC5xdWVyeVNlbGVjdG9yKCdidXR0b24nKS5vbmNsaWNrID0gKCkgPT4gb3BlbkRldGFpbCh0"
    "b3AudGlja2VyKTsKICAgICAgfSBlbHNlIHsKICAgICAgICB0ckVsLmlubmVySFRNTCA9IGA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1z"
    "LWNlbnRlciBqdXN0aWZ5LWJldHdlZW4gZ2FwLTIiPgogICAgICAgICAgPGRpdj4KICAgICAgICAgICAgPHAgY2xhc3M9InRleHQt"
    "WzEwLjVweF0gZm9udC1ib2xkIj5ObyBjb3VudGVycyBwYXNzIHRoZSBSaXNrIEdhdGUgeWV0PC9wPgogICAgICAgICAgICA8cCBj"
    "bGFzcz0idGV4dC1bOS41cHhdIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5TeW5jIGxpdmUgWWFob28gcHJpY2VzICZh"
    "bXA7IGZ1bmRhbWVudGFscyB0byB2ZXJpZnkgcXVhbGl0eSwgbGlxdWlkaXR5ICZhbXA7IGRyYXdkb3duLjwvcD4KICAgICAgICAg"
    "IDwvZGl2PgogICAgICAgICAgPGJ1dHRvbiBpZD0icmFkYXJTeW5jQ3RhIiB0eXBlPSJidXR0b24iIGNsYXNzPSJweC0zIHB5LTEu"
    "NSByb3VuZGVkLXhsIHRleHQtWzEwcHhdIGZvbnQtYm9sZCB0ZXh0LXdoaXRlIHNocmluay0wIiBzdHlsZT0iYmFja2dyb3VuZC1j"
    "b2xvcjojRDkwNDE2OyI+U3luYzwvYnV0dG9uPgogICAgICAgIDwvZGl2PmA7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5"
    "SWQoJ3JhZGFyU3luY0N0YScpLm9uY2xpY2sgPSB0cmlnZ2VyRnVsbFN5bmM7CiAgICAgIH0KCiAgICAgIC8vIENhdGVnb3JpZXMK"
    "ICAgICAgY29uc3QgY2F0cyA9IFsnQWxsJywgLi4uQXJyYXkuZnJvbShuZXcgU2V0KHN0b2Nrcy5tYXAocyA9PiBzLmNhdGVnb3J5"
    "KSkpXTsKICAgICAgY29uc3QgY0JveCA9IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdjYXRDaGlwcycpOwogICAgICBjQm94Lmlu"
    "bmVySFRNTCA9IGNhdHMubWFwKGMgPT4gYDxidXR0b24gdHlwZT0iYnV0dG9uIiBkYXRhLWNhdD0iJHtlc2MoYyl9IiBjbGFzcz0i"
    "c2hyaW5rLTAgcHgtMyBweS0xIHJvdW5kZWQtZnVsbCB0ZXh0LVsxMC41cHhdIGZvbnQtc2VtaWJvbGQiIHN0eWxlPSJiYWNrZ3Jv"
    "dW5kLWNvbG9yOiR7Yz09PWFjdGl2ZUNhdD8nI0Q5MDQxNic6J3ZhcigtLXN1cmZhY2UpJ307Y29sb3I6JHtjPT09YWN0aXZlQ2F0"
    "PycjRkZGJzondmFyKC0tc3VidGV4dCknfTtib3JkZXI6MXB4IHNvbGlkIHZhcigtLWJvcmRlcik7Ij4ke2VzYyhjKX08L2J1dHRv"
    "bj5gKS5qb2luKCcnKTsKICAgICAgY0JveC5xdWVyeVNlbGVjdG9yQWxsKCdidXR0b24nKS5mb3JFYWNoKGIgPT4gYi5vbmNsaWNr"
    "ID0gKCkgPT4geyBhY3RpdmVDYXQgPSBiLmRhdGFzZXQuY2F0OyByZW5kZXJTY3JlZW5lcigpOyB9KTsKCiAgICAgIC8vIFZpZXcg"
    "YnRucwogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCcudmlldy1idG4nKS5mb3JFYWNoKGIgPT4gewogICAgICAgIGIu"
    "c3R5bGUuYmFja2dyb3VuZENvbG9yID0gYi5kYXRhc2V0LnZpZXcgPT09IHZpZXdNb2RlID8gJ3ZhcigtLXN1cmZhY2UtMiknIDog"
    "J3RyYW5zcGFyZW50JzsKICAgICAgICBiLnN0eWxlLmNvbG9yID0gYi5kYXRhc2V0LnZpZXcgPT09IHZpZXdNb2RlID8gJ3Zhcigt"
    "LXRleHQpJyA6ICd2YXIoLS1zdWJ0ZXh0KSc7CiAgICAgIH0pOwoKICAgICAgY29uc3QgcSA9IHNlYXJjaFEudHJpbSgpLnRvTG93"
    "ZXJDYXNlKCk7CiAgICAgIGNvbnN0IGZpbHRlcmVkID0gcG9vbC5maWx0ZXIocyA9PiB7CiAgICAgICAgaWYgKGFjdGl2ZUNhdCAh"
    "PT0gJ0FsbCcgJiYgcy5jYXRlZ29yeSAhPT0gYWN0aXZlQ2F0KSByZXR1cm4gZmFsc2U7CiAgICAgICAgaWYgKGdhdGVGaWx0ZXIg"
    "PT09ICdFTElHSUJMRScgJiYgIXMuZWxpZ2libGUpIHJldHVybiBmYWxzZTsKICAgICAgICBpZiAoZ2F0ZUZpbHRlciA9PT0gJ1dB"
    "VENIJyAmJiBzLnJpc2subGV2ZWwgIT09ICdXQVRDSCcpIHJldHVybiBmYWxzZTsKICAgICAgICBpZiAoZ2F0ZUZpbHRlciA9PT0g"
    "J0JMT0NLRUQnICYmICFzLnJpc2suYmxvY2tlZCkgcmV0dXJuIGZhbHNlOwogICAgICAgIGlmIChnYXRlRmlsdGVyID09PSAnVU5Q"
    "UklDRUQnICYmIHMucHJpY2UgIT09IG51bGwgJiYgcy5wcmljZSA+IDApIHJldHVybiBmYWxzZTsKICAgICAgICBpZiAocSAmJiAh"
    "KGAke3MudGlja2VyfSAke3MuY29kZX0gJHtzLm5hbWV9ICR7cy5jYXRlZ29yeX1gKS50b0xvd2VyQ2FzZSgpLmluY2x1ZGVzKHEp"
    "KSByZXR1cm4gZmFsc2U7CiAgICAgICAgcmV0dXJuIHRydWU7CiAgICAgIH0pOwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJ"
    "ZCgnbGlzdENvdW50JykudGV4dENvbnRlbnQgPSBmaWx0ZXJlZC5sZW5ndGg7CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlk"
    "KCdjbGVhckdhdGVCdG4nKS5jbGFzc0xpc3QudG9nZ2xlKCdoaWRkZW4nLCBnYXRlRmlsdGVyID09PSAnQUxMJyk7CgogICAgICBj"
    "b25zdCBjb250ID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3N0b2NrQ29udGFpbmVyJyksIGVtcCA9IGRvY3VtZW50LmdldEVs"
    "ZW1lbnRCeUlkKCdzY3JlZW5lckVtcHR5Jyk7CiAgICAgIGlmICghZmlsdGVyZWQubGVuZ3RoKSB7IGNvbnQuaW5uZXJIVE1MID0g"
    "Jyc7IGVtcC5jbGFzc0xpc3QucmVtb3ZlKCdoaWRkZW4nKTsgcmV0dXJuOyB9CiAgICAgIGVtcC5jbGFzc0xpc3QuYWRkKCdoaWRk"
    "ZW4nKTsKICAgICAgY29uc3QgaXNHcmlkID0gdmlld01vZGUgPT09ICdncmlkJzsKICAgICAgY29udC5jbGFzc05hbWUgPSBpc0dy"
    "aWQgPyAnZ3JpZCBncmlkLWNvbHMtMiBnYXAtMicgOiAnc3BhY2UteS0yJzsKICAgICAgY29udC5pbm5lckhUTUwgPSBmaWx0ZXJl"
    "ZC5tYXAocyA9PiB7CiAgICAgICAgY29uc3QgY2hnQ29sID0gKHMuY2hhbmdlUGN0ID8/IDApID49IDAgPyAndmFyKC0tb2staW5r"
    "KScgOiAndmFyKC0tYmxrLWluayknOwogICAgICAgIGNvbnN0IHNoUGlsbCA9IHMuc2hhcmlhaCA/IGA8c3BhbiBjbGFzcz0icGls"
    "bCIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tb2stc29mdCk7Y29sb3I6dmFyKC0tb2staW5rKTsiPlM8L3NwYW4+YCA6ICcnOwog"
    "ICAgICAgIGNvbnN0IGRkVHh0ID0gcy5kcmF3ZG93bjUyd1BjdCAhPSBudWxsID8gYEREIC0ke3MuZHJhd2Rvd241MndQY3QudG9G"
    "aXhlZCgwKX0lYCA6ICc1Mlcg4oCUJzsKICAgICAgICBpZiAoaXNHcmlkKSB7CiAgICAgICAgICByZXR1cm4gYDxhcnRpY2xlIGRh"
    "dGEtb3Blbj0iJHtlc2Mocy50aWNrZXIpfSIgY2xhc3M9ImNhcmQgY2FyZC10YXAgZmFkZS11cCByb3VuZGVkLTJ4bCBwLTMgY3Vy"
    "c29yLXBvaW50ZXIgc3BhY2UteS0xLjUiPgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5"
    "LWJldHdlZW4iPgogICAgICAgICAgICAgIDxkaXYgY2xhc3M9InctOCBoLTggcm91bmRlZC14bCBmbGV4IGl0ZW1zLWNlbnRlciBq"
    "dXN0aWZ5LWNlbnRlciBmb250LWJvbGQgdGV4dC1bMTBweF0iIHN0eWxlPSJiYWNrZ3JvdW5kOiR7ZXNjKHMuYmcpfTtjb2xvcjok"
    "e2VzYyhzLmZnKX07Ij4ke2VzYyhzLmxvZ28pfTwvZGl2PgogICAgICAgICAgICAgICR7Z2F0ZUJhZGdlKHMucmlzay5sZXZlbCl9"
    "CiAgICAgICAgICAgIDwvZGl2PgogICAgICAgICAgICA8cCBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LXhzIGZvbnQtZXh0cmFi"
    "b2xkIHRydW5jYXRlIj4ke2VzYyhzLnRpY2tlci5yZXBsYWNlKCcuS0wnLCcnKSl9ICR7c2hQaWxsfTwvcD4KICAgICAgICAgICAg"
    "PHAgY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC1zbSBmb250LWJvbGQiPiR7Zm10Um0ocy5wcmljZSl9IDxzcGFuIGNsYXNzPSJ0"
    "ZXh0LVs5LjVweF0iIHN0eWxlPSJjb2xvcjoke2NoZ0NvbH07Ij4ke2ZtdFBjdChzLmNoYW5nZVBjdCwxLHRydWUpfTwvc3Bhbj48"
    "L3A+CiAgICAgICAgICAgIDxwIGNsYXNzPSJ0ZXh0LVs5LjVweF0gZm9udC1tb25vLW51bSB0cnVuY2F0ZSIgc3R5bGU9ImNvbG9y"
    "OnZhcigtLXN1YnRleHQpOyI+JHtkZFR4dH0g4oCiICR7cy5jb252IT09bnVsbD8nQ29udiAnK3MuY29udisnJSc6J04vQSd9PC9w"
    "PgogICAgICAgICAgPC9hcnRpY2xlPmA7CiAgICAgICAgfQogICAgICAgIHJldHVybiBgPGFydGljbGUgZGF0YS1vcGVuPSIke2Vz"
    "YyhzLnRpY2tlcil9IiBjbGFzcz0iY2FyZCBjYXJkLXRhcCBmYWRlLXVwIHJvdW5kZWQtMnhsIHAtMyBjdXJzb3ItcG9pbnRlciBz"
    "cGFjZS15LTIiPgogICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1iZXR3ZWVuIGdhcC0yIj4K"
    "ICAgICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIgZ2FwLTIuNSBtaW4tdy0wIj4KICAgICAgICAgICAgICA8"
    "ZGl2IGNsYXNzPSJ3LTEwIGgtMTAgcm91bmRlZC14bCBmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWNlbnRlciBmb250LWJvbGQg"
    "dGV4dC14cyBzaHJpbmstMCIgc3R5bGU9ImJhY2tncm91bmQ6JHtlc2Mocy5iZyl9O2NvbG9yOiR7ZXNjKHMuZmcpfTsiPiR7ZXNj"
    "KHMubG9nbyl9PC9kaXY+CiAgICAgICAgICAgICAgPGRpdiBjbGFzcz0ibWluLXctMCI+CiAgICAgICAgICAgICAgICA8ZGl2IGNs"
    "YXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBnYXAtMSBmbGV4LXdyYXAiPgogICAgICAgICAgICAgICAgICA8c3BhbiBjbGFzcz0iZm9u"
    "dC1tb25vLW51bSB0ZXh0LXhzIGZvbnQtZXh0cmFib2xkIj4ke2VzYyhzLnRpY2tlcil9PC9zcGFuPgogICAgICAgICAgICAgICAg"
    "ICA8c3BhbiBjbGFzcz0idGV4dC1bOS41cHhdIGZvbnQtbW9uby1udW0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPiR7"
    "ZXNjKHMuY29kZSl9PC9zcGFuPgogICAgICAgICAgICAgICAgICAke3NoUGlsbH0KICAgICAgICAgICAgICAgICAgJHtnYXRlQmFk"
    "Z2Uocy5yaXNrLmxldmVsKX0KICAgICAgICAgICAgICAgIDwvZGl2PgogICAgICAgICAgICAgICAgPHAgY2xhc3M9InRleHQtWzEx"
    "cHhdIHRydW5jYXRlIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij4ke2VzYyhzLm5hbWUpfSDigKIgJHtlc2Mocy5jYXRl"
    "Z29yeSl9PC9wPgogICAgICAgICAgICAgIDwvZGl2PgogICAgICAgICAgICA8L2Rpdj4KICAgICAgICAgICAgPGRpdiBjbGFzcz0i"
    "dGV4dC1yaWdodCBzaHJpbmstMCI+CiAgICAgICAgICAgICAgPHAgY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC1zbSBmb250LWV4"
    "dHJhYm9sZCI+JHtmbXRSbShzLnByaWNlKX08L3A+CiAgICAgICAgICAgICAgPHAgY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC1b"
    "MTBweF0gZm9udC1ib2xkIiBzdHlsZT0iY29sb3I6JHtjaGdDb2x9OyI+JHtmbXRQY3Qocy5jaGFuZ2VQY3QsMSx0cnVlKX08L3A+"
    "CiAgICAgICAgICAgIDwvZGl2PgogICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRl"
    "ciBqdXN0aWZ5LWJldHdlZW4gZ2FwLTIgcHQtMS41IGJvcmRlci10IiBzdHlsZT0iYm9yZGVyLWNvbG9yOnZhcigtLWJvcmRlcik7"
    "Ij4KICAgICAgICAgICAgPGRpdiBjbGFzcz0idGV4dC1bOS41cHhdIGZvbnQtbW9uby1udW0gdHJ1bmNhdGUiIHN0eWxlPSJjb2xv"
    "cjp2YXIoLS1zdWJ0ZXh0KTsiPgogICAgICAgICAgICAgICR7cy5yaXNrLmJsb2NrZWQgPyBgPHNwYW4gc3R5bGU9ImNvbG9yOnZh"
    "cigtLWJsay1pbmspO2ZvbnQtd2VpZ2h0OjcwMDsiPiR7ZXNjKHMucmlzay5wcmltYXJ5UmVhc29uKX08L3NwYW4+YCA6IGAke2Rk"
    "VHh0fSDCtyBBRFRWICR7Zm10QWR0dihzLmFkdHZSbSl9IMK3IFJTSSAke3MucnNpMTQ/PyfigJQnfSDCtyAke3MuY29udiE9PW51"
    "bGw/J0NvbnYgJytzLmNvbnYrJyUnOidOL0EnfWB9CiAgICAgICAgICAgIDwvZGl2PgogICAgICAgICAgICAke3NwYXJrU1ZHKHMu"
    "c3BhcmssIHMucmlzay5sZXZlbCl9CiAgICAgICAgICA8L2Rpdj4KICAgICAgICA8L2FydGljbGU+YDsKICAgICAgfSkuam9pbign"
    "Jyk7CiAgICAgIGNvbnQucXVlcnlTZWxlY3RvckFsbCgnYXJ0aWNsZVtkYXRhLW9wZW5dJykuZm9yRWFjaChlbCA9PiBlbC5vbmNs"
    "aWNrID0gKCkgPT4gb3BlbkRldGFpbChlbC5kYXRhc2V0Lm9wZW4pKTsKICAgIH0KCiAgICBhc3luYyBmdW5jdGlvbiBvcGVuRGV0"
    "YWlsKHRpY2tlciwgZm9yY2VSZWZyZXNoPWZhbHNlKSB7CiAgICAgIGN1cnJlbnREZXRhaWxUaWNrZXIgPSB0aWNrZXI7CiAgICAg"
    "IGNvbnN0IG1vZGFsID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2RldGFpbE1vZGFsJyksIGJnID0gZG9jdW1lbnQuZ2V0RWxl"
    "bWVudEJ5SWQoJ2RldGFpbEJnJyksIHBhbiA9IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdkZXRhaWxQYW5lbCcpOwogICAgICBt"
    "b2RhbC5jbGFzc0xpc3QucmVtb3ZlKCdoaWRkZW4nKTsgZG9jdW1lbnQuYm9keS5zdHlsZS5vdmVyZmxvdyA9ICdoaWRkZW4nOwog"
    "ICAgICByZXF1ZXN0QW5pbWF0aW9uRnJhbWUoKCkgPT4geyBiZy5jbGFzc0xpc3QucmVtb3ZlKCdvcGFjaXR5LTAnKTsgcGFuLmNs"
    "YXNzTGlzdC5yZW1vdmUoJ3RyYW5zbGF0ZS15LWZ1bGwnLCdvcGFjaXR5LTAnKTsgfSk7CiAgICAgIGRvY3VtZW50LmdldEVsZW1l"
    "bnRCeUlkKCdkZXRhaWxCb2R5JykuaW5uZXJIVE1MID0gYDxwIGNsYXNzPSJ0ZXh0LXhzIHB5LTggdGV4dC1jZW50ZXIiIHN0eWxl"
    "PSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPkxvYWRpbmcgcmVhbCBtZXRyaWNzICZhbXA7IFJpc2sgR2F0ZSBmb3IgJHtlc2ModGlj"
    "a2VyKX0uLi48L3A+YDsKICAgICAgdHJ5IHsKICAgICAgICBjb25zdCBkID0gYXdhaXQgYXBpKGAvYXBpL2Z1bmRhbWVudGFscy8k"
    "e2VuY29kZVVSSUNvbXBvbmVudCh0aWNrZXIpfSR7Zm9yY2VSZWZyZXNoPyc/cmVmcmVzaD10cnVlJzonJ31gKTsKICAgICAgICBp"
    "ZiAoY3VycmVudERldGFpbFRpY2tlciAhPT0gdGlja2VyKSByZXR1cm47CiAgICAgICAgY29uc3QgcyA9IGQuc3RvY2ssIGYgPSBk"
    "LmZ1bmRhbWVudGFscywgcXIgPSBkLnFyLCBwaWwgPSBzLnBpbGxhcnMsIHJhdyA9IGY/LnJhdyB8fCB7fTsKICAgICAgICBjb25z"
    "dCBmdlRleHQgPSAocy5mYWlyTG93ICYmIHMuZmFpckhpZ2ggJiYgcy5mYWlyVmFsdWVTb3VyY2UgIT09ICdub25lJykKICAgICAg"
    "ICAgID8gYCR7Zm10Um0ocy5mYWlyTG93KX3igJMke2ZtdFJtKHMuZmFpckhpZ2gpfSAoJHtzLmZhaXJWYWx1ZVNvdXJjZT09PSd5"
    "YWhvb19jb25zZW5zdXMnPydBbmFseXN0JzonQ1NWJ30pYAogICAgICAgICAgOiAnTi9BIChubyBjb25zZW5zdXMvQ1NWIEZWKSc7"
    "CgogICAgICAgIGNvbnN0IGNoZWNrc0h0bWwgPSAocy5yaXNrLmNoZWNrcyB8fCBbXSkubWFwKGMgPT4gewogICAgICAgICAgY29u"
    "c3QgY29sID0gYy5zdGF0dXM9PT0nUEFTUyc/J3ZhcigtLW9rLWluayknOihjLnN0YXR1cz09PSdXQVRDSCc/J3ZhcigtLXdhdGNo"
    "LWluayknOid2YXIoLS1ibGstaW5rKScpOwogICAgICAgICAgY29uc3QgYmdjID0gYy5zdGF0dXM9PT0nUEFTUyc/J3ZhcigtLW9r"
    "LXNvZnQpJzooYy5zdGF0dXM9PT0nV0FUQ0gnPyd2YXIoLS13YXRjaC1zb2Z0KSc6J3ZhcigtLWJsay1zb2Z0KScpOwogICAgICAg"
    "ICAgcmV0dXJuIGA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLXN0YXJ0IGp1c3RpZnktYmV0d2VlbiBnYXAtMiB0ZXh0LVsxMC41cHhd"
    "IHB5LTEiPgogICAgICAgICAgICA8c3BhbiBjbGFzcz0iZm9udC1zZW1pYm9sZCI+JHtlc2MoYy5ydWxlKX08L3NwYW4+CiAgICAg"
    "ICAgICAgIDxkaXYgY2xhc3M9InRleHQtcmlnaHQiPjxzcGFuIGNsYXNzPSJwaWxsIiBzdHlsZT0iYmFja2dyb3VuZDoke2JnY307"
    "Y29sb3I6JHtjb2x9OyI+JHtlc2MoYy5zdGF0dXMpfTwvc3Bhbj4gPHNwYW4gY2xhc3M9InRleHQtWzEwcHhdIG1sLTEiIHN0eWxl"
    "PSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPiR7ZXNjKGMuZGV0YWlsKX08L3NwYW4+PC9kaXY+CiAgICAgICAgICA8L2Rpdj5gOwog"
    "ICAgICAgIH0pLmpvaW4oJycpOwoKICAgICAgICBjb25zdCBxclJmSHRtbCA9IChxciAmJiBxci5yZWRGbGFncyAmJiBxci5yZWRG"
    "bGFncy5sZW5ndGgpCiAgICAgICAgICA/IGA8ZGl2IGNsYXNzPSJyb3VuZGVkLXhsIHAtMi41IHNwYWNlLXktMSB0ZXh0LVsxMHB4"
    "XSIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tYmxrLXNvZnQpO2NvbG9yOnZhcigtLWJsay1pbmspOyI+CiAgICAgICAgICAgICAg"
    "PHAgY2xhc3M9ImZvbnQtZXh0cmFib2xkIHVwcGVyY2FzZSI+UVIgRGlzdHJlc3MgUmVkIEZsYWdzIERldGVjdGVkICgke3FyLnJl"
    "ZEZsYWdzLmxlbmd0aH0pPC9wPgogICAgICAgICAgICAgICR7cXIucmVkRmxhZ3MubWFwKHg9PmA8cD48c3Ryb25nPiR7ZXNjKHgu"
    "Y29kZSl9Ojwvc3Ryb25nPiAke2VzYyh4LnNuaXBwZXQpfTwvcD5gKS5qb2luKCcnKX0KICAgICAgICAgICAgPC9kaXY+YCA6ICcn"
    "OwoKICAgICAgICBjb25zdCBxckV4dEh0bWwgPSBxciA/IGA8ZGl2IGNsYXNzPSJyb3VuZGVkLXhsIHAtMi41IHNwYWNlLXktMSB0"
    "ZXh0LVsxMHB4XSIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFjZSk7Ij4KICAgICAgICAgICAgPHAgY2xhc3M9ImZvbnQt"
    "bW9uby1udW0gdGV4dC1bOXB4XSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+JHtlc2MocXIuZmlsZW5hbWUpfSDigKIg"
    "JHtxci5wYWdlc1JlYWR9LyR7cXIudG90YWxQYWdlc31wIOKAoiAke2VzYyhxci51cGxvYWRlZEF0KX08L3A+CiAgICAgICAgICAg"
    "IDxwPjxzdHJvbmc+T3JkZXIgQm9vazo8L3N0cm9uZz4gJHtlc2MocXIuZXh0cmFjdD8ub3JkZXJCb29rIHx8ICfigJQnKX08L3A+"
    "CiAgICAgICAgICAgIDxwPjxzdHJvbmc+RGl2aWRlbmQ6PC9zdHJvbmc+ICR7ZXNjKHFyLmV4dHJhY3Q/LmRpdmlkZW5kIHx8ICfi"
    "gJQnKX08L3A+CiAgICAgICAgICAgIDxwPjxzdHJvbmc+Qm9ycm93aW5nczo8L3N0cm9uZz4gJHtlc2MocXIuZXh0cmFjdD8uYm9y"
    "cm93aW5ncyB8fCAn4oCUJyl9PC9wPgogICAgICAgICAgICA8cD48c3Ryb25nPk91dGxvb2s6PC9zdHJvbmc+ICR7ZXNjKHFyLmV4"
    "dHJhY3Q/Lm91dGxvb2sgfHwgJ+KAlCcpfTwvcD4KICAgICAgICAgIDwvZGl2PmAgOiBgPHAgY2xhc3M9InRleHQtWzEwcHhdIiBz"
    "dHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5VcGxvYWQgb2ZmaWNpYWwgQnVyc2EgUERGIFFSIHRvIHNjYW4gUE4xNy9saXRp"
    "Z2F0aW9uL3N1a3VrIGRlZmF1bHRzICZhbXA7IGV4dHJhY3Qgb3JkZXIgYm9vay48L3A+YDsKCiAgICAgICAgY29uc3Qgc20gPSBw"
    "aWwuc2VjdG9yTW9kZWw7CiAgICAgICAgY29uc3QgZnVuZEdyaWQgPSBzbSA9PT0gJ0JBTksnID8gWwogICAgICAgICAgWydST0Un"
    "LCByYXcucm9lXSwgWydQcm9maXQgTWFyZ2luJywgcmF3LnByb2ZpdE1hcmdpbl0sIFsnUmV2ZW51ZScsIHJhdy5yZXZlbnVlXSwK"
    "ICAgICAgICAgIFsnTmV0IEluY29tZScsIHJhdy5uZXRJbmNvbWVdLCBbJ1AvQiBSYXRpbycsIHMucGIhPW51bGw/cy5wYi50b0Zp"
    "eGVkKDIpKyd4JzonTi9BJ10sIFsnRGl2LiBZaWVsZCcsIGZtdFBjdChzLmRpdllpZWxkUGN0LDIpXSwKICAgICAgICBdIDogc20g"
    "PT09ICdSRUlUJyA/IFsKICAgICAgICAgIFsnRGl2LiBZaWVsZCcsIGZtdFBjdChzLmRpdllpZWxkUGN0LDIpXSwgWydHZWFyaW5n"
    "IChEL0EpJywgcmF3LmdlYXJpbmddLCBbJ1AvQiBSYXRpbycsIHMucGIhPW51bGw/cy5wYi50b0ZpeGVkKDIpKyd4JzonTi9BJ10s"
    "CiAgICAgICAgICBbJ09wLiBDYXNoIEZsb3cnLCByYXcub3BlcmF0aW5nQ2FzaGZsb3ddLCBbJ1JldmVudWUnLCByYXcucmV2ZW51"
    "ZV0sIFsnTmV0IEluY29tZScsIHJhdy5uZXRJbmNvbWVdLAogICAgICAgIF0gOiBbCiAgICAgICAgICBbJ1JPSUMgTWVkaWFuJywg"
    "cmF3LnJvaWNNZWRpYW5dLCBbJ0NGTyAvIE5ldCBJbmMnLCByYXcuY2ZvVG9OaV0sIFsnRnJlZSBDYXNoIEZsb3cnLCByYXcuZmNm"
    "XSwKICAgICAgICAgIFsnSW50LiBDb3YgKC0zMCUpJywgcmF3LmludGVyZXN0Q292ZXJhZ2UgPyBgJHtyYXcuaW50ZXJlc3RDb3Zl"
    "cmFnZX0gJHtyYXcuc3RyZXNzMzBQYXNzPT09dHJ1ZT8n4pyTJzoocmF3LnN0cmVzczMwUGFzcz09PWZhbHNlPyfimqAnOicnKX1g"
    "IDogJ+KAlCddLAogICAgICAgICAgWydSZWNlaXZhYmxlcyBZb1knLCByYXcucmVjZWl2YWJsZXNBbGVydCA/IGAke3Jhdy5yZWNl"
    "aXZhYmxlc0dyb3d0aH0g4pqgYCA6IChyYXcucmVjZWl2YWJsZXNHcm93dGggfHwgJ+KAlCcpXSwKICAgICAgICAgIFsnT3AuIE1h"
    "cmdpbicsIHJhdy5vcE1hcmdpbiB8fCByYXcucHJvZml0TWFyZ2luIHx8ICfigJQnXSwKICAgICAgICBdOwoKICAgICAgICBkb2N1"
    "bWVudC5nZXRFbGVtZW50QnlJZCgnZGV0YWlsQm9keScpLmlubmVySFRNTCA9IGAKICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXgg"
    "aXRlbXMtc3RhcnQganVzdGlmeS1iZXR3ZWVuIGdhcC0yIj4KICAgICAgICAgICAgPGRpdj4KICAgICAgICAgICAgICA8ZGl2IGNs"
    "YXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBnYXAtMS41IGZsZXgtd3JhcCI+CiAgICAgICAgICAgICAgICAke2dhdGVCYWRnZShzLnJp"
    "c2subGV2ZWwpfQogICAgICAgICAgICAgICAgJHtzLnNoYXJpYWggPyBgPHNwYW4gY2xhc3M9InBpbGwiIHN0eWxlPSJiYWNrZ3Jv"
    "dW5kOnZhcigtLW9rLXNvZnQpO2NvbG9yOnZhcigtLW9rLWluayk7Ij5TSEFSSUFIPC9zcGFuPmAgOiAnJ30KICAgICAgICAgICAg"
    "ICAgIDxzcGFuIGNsYXNzPSJwaWxsIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNlLTIpO2NvbG9yOnZhcigtLXN1YnRl"
    "eHQpOyI+JHtlc2Moc20pfTwvc3Bhbj4KICAgICAgICAgICAgICA8L2Rpdj4KICAgICAgICAgICAgICA8aDIgY2xhc3M9ImZvbnQt"
    "bW9uby1udW0gdGV4dC1sZyBmb250LWV4dHJhYm9sZCBtdC0xIj4ke2VzYyhzLnRpY2tlcil9IDxzcGFuIGNsYXNzPSJ0ZXh0LXhz"
    "IGZvbnQtc2VtaWJvbGQiIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPigke2VzYyhzLmNvZGUpfSk8L3NwYW4+PC9oMj4K"
    "ICAgICAgICAgICAgICA8cCBjbGFzcz0idGV4dC14cyIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+JHtlc2Mocy5uYW1l"
    "KX0g4oCiICR7ZXNjKHMuY2F0ZWdvcnkpfTwvcD4KICAgICAgICAgICAgPC9kaXY+CiAgICAgICAgICAgIDxidXR0b24gaWQ9ImNs"
    "b3NlRGV0QnRuIiB0eXBlPSJidXR0b24iIGNsYXNzPSJ3LTggaC04IHJvdW5kZWQtZnVsbCBmb250LWJvbGQgdGV4dC14cyIgc3R5"
    "bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFjZS0yKTsiPuKclTwvYnV0dG9uPgogICAgICAgICAgPC9kaXY+CgogICAgICAgICAg"
    "PGRpdiBjbGFzcz0icm91bmRlZC0yeGwgcC0zIGdyaWQgZ3JpZC1jb2xzLTMgZ2FwLTIgdGV4dC1jZW50ZXIiIHN0eWxlPSJiYWNr"
    "Z3JvdW5kOnZhcigtLXN1cmZhY2UtMik7Ij4KICAgICAgICAgICAgPGRpdj48cCBjbGFzcz0idGV4dC1bOXB4XSB1cHBlcmNhc2Ui"
    "IHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPlByaWNlPC9wPjxwIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQtc20gZm9u"
    "dC1leHRyYWJvbGQiPiR7Zm10Um0ocy5wcmljZSl9PC9wPjxwIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQtWzkuNXB4XSIgc3R5"
    "bGU9ImNvbG9yOiR7KHMuY2hhbmdlUGN0Pz8wKT49MD8ndmFyKC0tb2staW5rKSc6J3ZhcigtLWJsay1pbmspJ307Ij4ke2ZtdFBj"
    "dChzLmNoYW5nZVBjdCwxLHRydWUpfTwvcD48L2Rpdj4KICAgICAgICAgICAgPGRpdj48cCBjbGFzcz0idGV4dC1bOXB4XSB1cHBl"
    "cmNhc2UiIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPjUyVyBERDwvcD48cCBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0"
    "LXNtIGZvbnQtZXh0cmFib2xkIj4ke3MuZHJhd2Rvd241MndQY3QhPW51bGw/Jy0nK3MuZHJhd2Rvd241MndQY3QudG9GaXhlZCgx"
    "KSsnJSc6J04vQSd9PC9wPjxwIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQtWzlweF0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0"
    "ZXh0KTsiPiR7Zm10Um0ocy5sb3c1MncpfeKAkyR7Zm10Um0ocy5oaWdoNTJ3KX08L3A+PC9kaXY+CiAgICAgICAgICAgIDxkaXY+"
    "PHAgY2xhc3M9InRleHQtWzlweF0gdXBwZXJjYXNlIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5BRFRWICgyMEQpPC9w"
    "PjxwIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQtc20gZm9udC1leHRyYWJvbGQiPiR7Zm10QWR0dihzLmFkdHZSbSl9PC9wPjxw"
    "IGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQtWzlweF0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPlJTSSAke3MucnNp"
    "MTQ/PydOL0EnfTwvcD48L2Rpdj4KICAgICAgICAgIDwvZGl2PgoKICAgICAgICAgIDxkaXYgY2xhc3M9InJvdW5kZWQtMnhsIHAt"
    "MyBzcGFjZS15LTEgdGV4dC1bMTAuNXB4XSIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFjZS0yKTsiPgogICAgICAgICAg"
    "ICA8ZGl2IGNsYXNzPSJmbGV4IGp1c3RpZnktYmV0d2VlbiI+PHNwYW4gc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+UC9F"
    "IOKAoiBQL0Ig4oCiIFlpZWxkPC9zcGFuPjxzcGFuIGNsYXNzPSJmb250LW1vbm8tbnVtIGZvbnQtYm9sZCI+JHtzLnBlIT1udWxs"
    "P3MucGUudG9GaXhlZCgxKSsneCc6J04vQSd9IOKAoiAke3MucGIhPW51bGw/cy5wYi50b0ZpeGVkKDIpKyd4JzonTi9BJ30g4oCi"
    "ICR7Zm10UGN0KHMuZGl2WWllbGRQY3QsMil9PC9zcGFuPjwvZGl2PgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGp1c3Rp"
    "ZnktYmV0d2VlbiI+PHNwYW4gc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+RmFpciBWYWx1ZSBCYW5kPC9zcGFuPjxzcGFu"
    "IGNsYXNzPSJmb250LW1vbm8tbnVtIGZvbnQtYm9sZCI+JHtlc2MoZnZUZXh0KX08L3NwYW4+PC9kaXY+CiAgICAgICAgICAgIDxk"
    "aXYgY2xhc3M9ImZsZXgganVzdGlmeS1iZXR3ZWVuIj48c3BhbiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5FTUEyMCAv"
    "IEVNQTUwPC9zcGFuPjxzcGFuIGNsYXNzPSJmb250LW1vbm8tbnVtIGZvbnQtYm9sZCI+JHtmbXRSbShzLmVtYTIwKX0gLyAke2Zt"
    "dFJtKHMuZW1hNTApfTwvc3Bhbj48L2Rpdj4KICAgICAgICAgIDwvZGl2PgoKICAgICAgICAgIDxkaXYgY2xhc3M9InJvdW5kZWQt"
    "MnhsIHAtMyBzcGFjZS15LTEiIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UtMik7Ij4KICAgICAgICAgICAgPHAgY2xh"
    "c3M9InRleHQtWzkuNXB4XSBmb250LWJvbGQgdXBwZXJjYXNlIHRyYWNraW5nLXdpZGVyIiBzdHlsZT0iY29sb3I6dmFyKC0tc3Vi"
    "dGV4dCk7Ij5SaXNrIEdhdGUgQXVkaXQ8L3A+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImRpdmlkZS15IiBzdHlsZT0iYm9yZGVy"
    "LWNvbG9yOnZhcigtLWJvcmRlcik7Ij4ke2NoZWNrc0h0bWx9PC9kaXY+CiAgICAgICAgICA8L2Rpdj4KCiAgICAgICAgICA8ZGl2"
    "IGNsYXNzPSJncmlkIGdyaWQtY29scy00IGdhcC0xLjUgdGV4dC1jZW50ZXIiPgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJyb3Vu"
    "ZGVkLXhsIHAtMiIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFjZS0yKTsiPjxwIGNsYXNzPSJ0ZXh0LVs4LjVweF0gdXBw"
    "ZXJjYXNlIGZvbnQtYm9sZCIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+UXVhbGl0eTwvcD48cCBjbGFzcz0iZm9udC1t"
    "b25vLW51bSB0ZXh0LXhzIGZvbnQtZXh0cmFib2xkIj4ke3BpbC5xdWFsaXR5U2NvcmUhPW51bGw/cGlsLnF1YWxpdHlTY29yZSsn"
    "JScrKHBpbC5wZWVyUGVyY2VudGlsZSE9bnVsbD8nIChQJytwaWwucGVlclBlcmNlbnRpbGUrJyknOicnKTonTi9BJ308L3A+PC9k"
    "aXY+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9InJvdW5kZWQteGwgcC0yIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNl"
    "LTIpOyI+PHAgY2xhc3M9InRleHQtWzguNXB4XSB1cHBlcmNhc2UgZm9udC1ib2xkIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4"
    "dCk7Ij5WYWx1YXRpb248L3A+PHAgY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC14cyBmb250LWV4dHJhYm9sZCI+JHtwaWwudmFs"
    "dWF0aW9uU2NvcmUhPW51bGw/cGlsLnZhbHVhdGlvblNjb3JlKyclJzonTi9BJ308L3A+PC9kaXY+CiAgICAgICAgICAgIDxkaXYg"
    "Y2xhc3M9InJvdW5kZWQteGwgcC0yIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNlLTIpOyI+PHAgY2xhc3M9InRleHQt"
    "WzguNXB4XSB1cHBlcmNhc2UgZm9udC1ib2xkIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5UaW1pbmc8L3A+PHAgY2xh"
    "c3M9ImZvbnQtbW9uby1udW0gdGV4dC14cyBmb250LWV4dHJhYm9sZCI+JHtwaWwudGltaW5nU2NvcmUhPW51bGw/cGlsLnRpbWlu"
    "Z1Njb3JlKyclJzonTi9BJ308L3A+PC9kaXY+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9InJvdW5kZWQteGwgcC0yIiBzdHlsZT0i"
    "YmFja2dyb3VuZDp2YXIoLS1zdXJmYWNlLTIpOyI+PHAgY2xhc3M9InRleHQtWzguNXB4XSB1cHBlcmNhc2UgZm9udC1ib2xkIiBz"
    "dHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5Db25mLjwvcD48cCBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LVs5LjVweF0g"
    "Zm9udC1leHRyYWJvbGQiPiR7ZXNjKHBpbC5kYXRhQ29uZmlkZW5jZSl9PC9wPjwvZGl2PgogICAgICAgICAgPC9kaXY+CgogICAg"
    "ICAgICAgPGRpdiBjbGFzcz0icm91bmRlZC0yeGwgcC0zIHNwYWNlLXktMiIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFj"
    "ZS0yKTsiPgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWJldHdlZW4iPgogICAgICAg"
    "ICAgICAgIDxwIGNsYXNzPSJ0ZXh0LVs5LjVweF0gZm9udC1ib2xkIHVwcGVyY2FzZSB0cmFja2luZy13aWRlciIgc3R5bGU9ImNv"
    "bG9yOnZhcigtLXN1YnRleHQpOyI+QnVzaW5lc3MgJmFtcDsgU3RhdGVtZW50czwvcD4KICAgICAgICAgICAgICA8c3BhbiBjbGFz"
    "cz0iZm9udC1tb25vLW51bSB0ZXh0LVs5cHhdIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij4ke2VzYyhmPy55YWhvb19z"
    "eW1ib2wgfHwgJycpfSAke2VzYyhmPy51cGRhdGVkX2F0IHx8ICdOb3QgZmV0Y2hlZCcpfTwvc3Bhbj4KICAgICAgICAgICAgPC9k"
    "aXY+CiAgICAgICAgICAgIDxwIGNsYXNzPSJ0ZXh0LVsxMXB4XSBsZWFkaW5nLXNudWciIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0"
    "ZXh0KTsiPiR7ZXNjKGY/LnN1bW1hcnkgfHwgJ05vIFlhaG9vIEZpbmFuY2UgYnVzaW5lc3MgcHJvZmlsZSBjYWNoZWQuJyl9PC9w"
    "PgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJncmlkIGdyaWQtY29scy0yIGdhcC0xLjUgdGV4dC1bMTBweF0iPgogICAgICAgICAg"
    "ICAgICR7ZnVuZEdyaWQubWFwKChbbGJsLHZhbF0pPT5gPGRpdiBjbGFzcz0icm91bmRlZC14bCBwLTIiIHN0eWxlPSJiYWNrZ3Jv"
    "dW5kOnZhcigtLXN1cmZhY2UpOyI+PHAgY2xhc3M9InRleHQtWzguNXB4XSB1cHBlcmNhc2UiIHN0eWxlPSJjb2xvcjp2YXIoLS1z"
    "dWJ0ZXh0KTsiPiR7ZXNjKGxibCl9PC9wPjxwIGNsYXNzPSJmb250LW1vbm8tbnVtIGZvbnQtYm9sZCBtdC0wLjUiPiR7ZXNjKHZh"
    "bHx8J+KAlCcpfTwvcD48L2Rpdj5gKS5qb2luKCcnKX0KICAgICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8L2Rpdj4KCiAgICAg"
    "ICAgICA8ZGl2IGNsYXNzPSJyb3VuZGVkLTJ4bCBwLTMgc3BhY2UteS0yIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNl"
    "LTIpOyI+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGp1c3RpZnktYmV0d2VlbiBnYXAtMiI+CiAg"
    "ICAgICAgICAgICAgPHAgY2xhc3M9InRleHQtWzkuNXB4XSBmb250LWJvbGQgdXBwZXJjYXNlIHRyYWNraW5nLXdpZGVyIiBzdHls"
    "ZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5CdXJzYSBRUiBQREYgRm9vdG5vdGUgJmFtcDsgUmVkLUZsYWcgU2NhbjwvcD4KICAg"
    "ICAgICAgICAgICA8bGFiZWwgY2xhc3M9InB4LTIuNSBweS0xIHJvdW5kZWQtbGcgdGV4dC1bMTBweF0gZm9udC1ib2xkIHRleHQt"
    "d2hpdGUgY3Vyc29yLXBvaW50ZXIiIHN0eWxlPSJiYWNrZ3JvdW5kOiNEOTA0MTY7Ij4KICAgICAgICAgICAgICAgIFVwbG9hZCBR"
    "UiBQREYgPGlucHV0IGlkPSJxclBkZkluIiB0eXBlPSJmaWxlIiBhY2NlcHQ9ImFwcGxpY2F0aW9uL3BkZiwucGRmIiBjbGFzcz0i"
    "aGlkZGVuIiAvPgogICAgICAgICAgICAgIDwvbGFiZWw+CiAgICAgICAgICAgIDwvZGl2PgogICAgICAgICAgICAke3FyUmZIdG1s"
    "fQogICAgICAgICAgICAke3FyRXh0SHRtbH0KICAgICAgICAgIDwvZGl2PgoKICAgICAgICAgIDxkaXYgY2xhc3M9InJvdW5kZWQt"
    "MnhsIHAtMyBzcGFjZS15LTEgdGV4dC1bMTFweF0iIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLWJyYW5kLXNvZnQpO2NvbG9yOnZh"
    "cigtLWJyYW5kLWluayk7Ij4KICAgICAgICAgICAgPHAgY2xhc3M9InRleHQtWzkuNXB4XSBmb250LWV4dHJhYm9sZCB1cHBlcmNh"
    "c2UiPiR7ZXNjKHBpbC52ZXJkaWN0KX08L3A+CiAgICAgICAgICAgIDxwPjxzdHJvbmc+SW1wcm92aW5nOjwvc3Ryb25nPiAke2Vz"
    "YyhwaWwuaW1wcm92aW5nKX08L3A+CiAgICAgICAgICAgIDxwPjxzdHJvbmc+UmlzayAvIFdlYWtlbmluZzo8L3N0cm9uZz4gJHtl"
    "c2MocGlsLndlYWtlbmluZyl9PC9wPgogICAgICAgICAgICA8cD48c3Ryb25nPkV2aWRlbmNlOjwvc3Ryb25nPiA8c3BhbiBjbGFz"
    "cz0iZm9udC1tb25vLW51bSB0ZXh0LVsxMHB4XSI+JHtlc2MocGlsLmV2aWRlbmNlKX08L3NwYW4+PC9wPgogICAgICAgICAgICA8"
    "cD48c3Ryb25nPk1vbml0b3IgTmV4dDo8L3N0cm9uZz4gJHtlc2MocGlsLm1vbml0b3JOZXh0KX08L3A+CiAgICAgICAgICA8L2Rp"
    "dj4KCiAgICAgICAgICA8ZGl2IGNsYXNzPSJncmlkIGdyaWQtY29scy0yIGdhcC0yIj4KICAgICAgICAgICAgPGJ1dHRvbiBpZD0i"
    "ZGV0V2F0Y2hCdG4iIHR5cGU9ImJ1dHRvbiIgY2xhc3M9InB5LTIuNSByb3VuZGVkLXhsIHRleHQteHMgZm9udC1ib2xkIHRleHQt"
    "d2hpdGUiIHN0eWxlPSJiYWNrZ3JvdW5kOiR7cy5zYXZlZD8nIzA0Nzg1Nyc6JyNEOTA0MTYnfTsiPiR7cy5zYXZlZD8nU2F2ZWQg"
    "aW4gV2F0Y2hsaXN0JzonU2F2ZSB0byBXYXRjaGxpc3QnfTwvYnV0dG9uPgogICAgICAgICAgICA8YnV0dG9uIGlkPSJkZXRSZWZC"
    "dG4iIHR5cGU9ImJ1dHRvbiIgY2xhc3M9InB5LTIuNSByb3VuZGVkLXhsIHRleHQteHMgZm9udC1ib2xkIiBzdHlsZT0iYmFja2dy"
    "b3VuZDp2YXIoLS1zdXJmYWNlLTIpO2JvcmRlcjoxcHggc29saWQgdmFyKC0tYm9yZGVyKTsiPlJlZnJlc2ggUXVvdGUgJmFtcDsg"
    "RnVuZC48L2J1dHRvbj4KICAgICAgICAgIDwvZGl2PgogICAgICAgICAgPGRpdiBjbGFzcz0iZ3JpZCBncmlkLWNvbHMtMiBnYXAt"
    "MiI+CiAgICAgICAgICAgIDxidXR0b24gaWQ9ImRldEZsYWdCdG4iIHR5cGU9ImJ1dHRvbiIgY2xhc3M9InB5LTIgcm91bmRlZC14"
    "bCB0ZXh0LVsxMXB4XSBmb250LWJvbGQiIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLWJsay1zb2Z0KTtjb2xvcjp2YXIoLS1ibGst"
    "aW5rKTsiPkZsYWcgYXMgUmlzazwvYnV0dG9uPgogICAgICAgICAgICA8YnV0dG9uIGlkPSJkZXREZWxCdG4iIHR5cGU9ImJ1dHRv"
    "biIgY2xhc3M9InB5LTIgcm91bmRlZC14bCB0ZXh0LVsxMXB4XSBmb250LWJvbGQiIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1"
    "cmZhY2UtMik7Y29sb3I6dmFyKC0tc3VidGV4dCk7Ij5EZWxldGUgQ291bnRlcjwvYnV0dG9uPgogICAgICAgICAgPC9kaXY+CiAg"
    "ICAgICAgYDsKCiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2Nsb3NlRGV0QnRuJykub25jbGljayA9IGNsb3NlRGV0"
    "YWlsOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdkZXRXYXRjaEJ0bicpLm9uY2xpY2sgPSBhc3luYyAoKSA9PiB7"
    "CiAgICAgICAgICBhd2FpdCBhcGkoJy9hcGkvd2F0Y2hsaXN0L3RvZ2dsZScsIHsgbWV0aG9kOidQT1NUJywgaGVhZGVyczp7J0Nv"
    "bnRlbnQtVHlwZSc6J2FwcGxpY2F0aW9uL2pzb24nfSwgYm9keTpKU09OLnN0cmluZ2lmeSh7dGlja2VyfSkgfSk7CiAgICAgICAg"
    "ICBhd2FpdCBsb2FkU2NyZWVuZXIoKTsgb3BlbkRldGFpbCh0aWNrZXIpOwogICAgICAgIH07CiAgICAgICAgZG9jdW1lbnQuZ2V0"
    "RWxlbWVudEJ5SWQoJ2RldFJlZkJ0bicpLm9uY2xpY2sgPSBhc3luYyAoKSA9PiB7CiAgICAgICAgICB0b2FzdChgUmVmcmVzaGlu"
    "ZyAke3RpY2tlcn0uLi5gKTsKICAgICAgICAgIHRyeSB7IGF3YWl0IGFwaShgL2FwaS9xdW90ZS8ke2VuY29kZVVSSUNvbXBvbmVu"
    "dCh0aWNrZXIpfWAsIHsgbWV0aG9kOidQT1NUJyB9KTsgfSBjYXRjaCB7fQogICAgICAgICAgYXdhaXQgb3BlbkRldGFpbCh0aWNr"
    "ZXIsIHRydWUpOyBhd2FpdCBsb2FkU2NyZWVuZXIoKTsKICAgICAgICB9OwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlk"
    "KCdkZXRGbGFnQnRuJykub25jbGljayA9IGFzeW5jICgpID0+IHsKICAgICAgICAgIGNvbnN0IHJlYXNvbiA9IHByb21wdChgUmVh"
    "c29uIHRvIGV4Y2x1ZGUgJHt0aWNrZXJ9OmAsICdMZWdhbC9kZWJ0L2dvdmVybmFuY2UgaXNzdWUnKTsKICAgICAgICAgIGlmICgh"
    "cmVhc29uKSByZXR1cm47CiAgICAgICAgICBhd2FpdCBhcGkoJy9hcGkvcmlzay1mbGFncycsIHsgbWV0aG9kOidQT1NUJywgaGVh"
    "ZGVyczp7J0NvbnRlbnQtVHlwZSc6J2FwcGxpY2F0aW9uL2pzb24nfSwgYm9keTpKU09OLnN0cmluZ2lmeSh7dGlja2VyLCBmbGFn"
    "OidNQU5VQUwnLCByZWFzb24sIGV4Y2x1ZGU6dHJ1ZX0pIH0pOwogICAgICAgICAgdG9hc3QoYCR7dGlja2VyfSBmbGFnZ2VkICYg"
    "YmxvY2tlZGApOyBhd2FpdCBsb2FkU2NyZWVuZXIoKTsgb3BlbkRldGFpbCh0aWNrZXIpOwogICAgICAgIH07CiAgICAgICAgZG9j"
    "dW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2RldERlbEJ0bicpLm9uY2xpY2sgPSBhc3luYyAoKSA9PiB7CiAgICAgICAgICBpZiAoIWNv"
    "bmZpcm0oYFJlbW92ZSAke3RpY2tlcn0gZnJvbSB1bml2ZXJzZT9gKSkgcmV0dXJuOwogICAgICAgICAgYXdhaXQgYXBpKGAvYXBp"
    "L3N0b2Nrcy8ke2VuY29kZVVSSUNvbXBvbmVudCh0aWNrZXIpfWAsIHsgbWV0aG9kOidERUxFVEUnIH0pOwogICAgICAgICAgY2xv"
    "c2VEZXRhaWwoKTsgYXdhaXQgbG9hZFNjcmVlbmVyKCk7IHRvYXN0KGAke3RpY2tlcn0gZGVsZXRlZGApOwogICAgICAgIH07CiAg"
    "ICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3FyUGRmSW4nKS5vbmNoYW5nZSA9IGFzeW5jIGUgPT4gewogICAgICAgICAg"
    "Y29uc3QgZmlsZSA9IGUudGFyZ2V0LmZpbGVzWzBdOyBpZiAoIWZpbGUpIHJldHVybjsKICAgICAgICAgIGNvbnN0IGZkID0gbmV3"
    "IEZvcm1EYXRhKCk7IGZkLmFwcGVuZCgnZmlsZScsIGZpbGUpOwogICAgICAgICAgdG9hc3QoJ1NjYW5uaW5nIFFSIFBERiBmb3Ig"
    "Zm9vdG5vdGVzICYgcmVkIGZsYWdzLi4uJyk7CiAgICAgICAgICB0cnkgewogICAgICAgICAgICBjb25zdCByZXMgPSBhd2FpdCBh"
    "cGkoYC9hcGkvZnVuZGFtZW50YWxzLyR7ZW5jb2RlVVJJQ29tcG9uZW50KHRpY2tlcil9L3VwbG9hZC1xcmAsIHsgbWV0aG9kOidQ"
    "T1NUJywgYm9keTogZmQgfSk7CiAgICAgICAgICAgIGNvbnN0IHJmYyA9IHJlcy5xcj8ucmVkRmxhZ3M/Lmxlbmd0aCB8fCAwOwog"
    "ICAgICAgICAgICB0b2FzdChyZmMgPyBgUVIgc2Nhbm5lZDogJHtyZmN9IFJFRCBGTEFHKHMpIGRldGVjdGVkIWAgOiAnUVIgUERG"
    "IGV4dHJhY3RlZCBjbGVhbmx5JywgcmZjID4gMCk7CiAgICAgICAgICAgIGF3YWl0IGxvYWRTY3JlZW5lcigpOyBvcGVuRGV0YWls"
    "KHRpY2tlcik7CiAgICAgICAgICB9IGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9CiAgICAgICAgfTsK"
    "ICAgICAgfSBjYXRjaCAoZSkgewogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdkZXRhaWxCb2R5JykuaW5uZXJIVE1M"
    "ID0gYDxwIGNsYXNzPSJ0ZXh0LXhzIHB5LTYgdGV4dC1jZW50ZXIiIHN0eWxlPSJjb2xvcjp2YXIoLS1ibGstaW5rKTsiPiR7ZXNj"
    "KGUubWVzc2FnZSl9PC9wPjxidXR0b24gaWQ9ImNsb3NlRGV0RXJyIiBjbGFzcz0idy1mdWxsIHB5LTIgcm91bmRlZC14bCB0ZXh0"
    "LXhzIGZvbnQtYm9sZCIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFjZS0yKTsiPkNsb3NlPC9idXR0b24+YDsKICAgICAg"
    "ICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnY2xvc2VEZXRFcnInKS5vbmNsaWNrID0gY2xvc2VEZXRhaWw7CiAgICAgIH0KICAg"
    "IH0KCiAgICBmdW5jdGlvbiBjbG9zZURldGFpbCgpIHsKICAgICAgY29uc3QgbW9kYWwgPSBkb2N1bWVudC5nZXRFbGVtZW50QnlJ"
    "ZCgnZGV0YWlsTW9kYWwnKSwgYmcgPSBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnZGV0YWlsQmcnKSwgcGFuID0gZG9jdW1lbnQu"
    "Z2V0RWxlbWVudEJ5SWQoJ2RldGFpbFBhbmVsJyk7CiAgICAgIGJnLmNsYXNzTGlzdC5hZGQoJ29wYWNpdHktMCcpOyBwYW4uY2xh"
    "c3NMaXN0LmFkZCgndHJhbnNsYXRlLXktZnVsbCcsJ29wYWNpdHktMCcpOwogICAgICBkb2N1bWVudC5ib2R5LnN0eWxlLm92ZXJm"
    "bG93ID0gJyc7CiAgICAgIHNldFRpbWVvdXQoKCkgPT4gbW9kYWwuY2xhc3NMaXN0LmFkZCgnaGlkZGVuJyksIDIyMCk7CiAgICB9"
    "CgogICAgYXN5bmMgZnVuY3Rpb24gcmVuZGVyUmlzaygpIHsKICAgICAgdHJ5IHsKICAgICAgICBjb25zdCBkID0gYXdhaXQgYXBp"
    "KCcvYXBpL3Jpc2snKTsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgncmlza1N1bW1hcnlQaWxsJykudGV4dENvbnRl"
    "bnQgPSBgJHtkLmJsb2NrZWQubGVuZ3RofSBCbG9ja2VkIOKAoiAke2Qud2F0Y2hlZC5sZW5ndGh9IFdhdGNoYDsKICAgICAgICBj"
    "b25zdCBtZiA9IGQubWFudWFsRmxhZ3MgfHwgW107CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ21hbnVhbEZsYWdz"
    "TGlzdCcpLmlubmVySFRNTCA9IG1mLmxlbmd0aCA/IG1mLm1hcCh4ID0+IGAKICAgICAgICAgIDxkaXYgY2xhc3M9InJvdW5kZWQt"
    "eGwgcC0yLjUgZmxleCBpdGVtcy1zdGFydCBqdXN0aWZ5LWJldHdlZW4gZ2FwLTIgdGV4dC1bMTFweF0iIHN0eWxlPSJiYWNrZ3Jv"
    "dW5kOnZhcigtLXN1cmZhY2UtMik7Ij4KICAgICAgICAgICAgPGRpdiBjbGFzcz0ibWluLXctMCI+CiAgICAgICAgICAgICAgPHAg"
    "Y2xhc3M9ImZvbnQtbW9uby1udW0gZm9udC1ib2xkIj4ke2VzYyh4LnRpY2tlcil9IDxzcGFuIGNsYXNzPSJwaWxsIiBzdHlsZT0i"
    "YmFja2dyb3VuZDp2YXIoLS1ibGstc29mdCk7Y29sb3I6dmFyKC0tYmxrLWluayk7Ij4ke2VzYyh4LmZsYWcpfTwvc3Bhbj48L3A+"
    "CiAgICAgICAgICAgICAgPHAgY2xhc3M9InRleHQtWzEwcHhdIG10LTAuNSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+"
    "JHtlc2MoeC5yZWFzb24pfTwvcD4KICAgICAgICAgICAgPC9kaXY+CiAgICAgICAgICAgIDxidXR0b24gdHlwZT0iYnV0dG9uIiBk"
    "YXRhLXVuZmxhZz0iJHtlc2MoeC50aWNrZXIpfSIgY2xhc3M9InB4LTIgcHktMSByb3VuZGVkLWxnIHRleHQtWzkuNXB4XSBmb250"
    "LWJvbGQgc2hyaW5rLTAiIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UpO2JvcmRlcjoxcHggc29saWQgdmFyKC0tYm9y"
    "ZGVyKTsiPlJlbW92ZTwvYnV0dG9uPgogICAgICAgICAgPC9kaXY+YCkuam9pbignJykgOiBgPHAgY2xhc3M9InRleHQtWzExcHhd"
    "IiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5ObyBtYW51YWwgZmxhZ3MgYWN0aXZlLjwvcD5gOwogICAgICAgIGRvY3Vt"
    "ZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJ1tkYXRhLXVuZmxhZ10nKS5mb3JFYWNoKGIgPT4gYi5vbmNsaWNrID0gYXN5bmMgKCkgPT4g"
    "ewogICAgICAgICAgYXdhaXQgYXBpKCcvYXBpL3Jpc2stZmxhZ3MnLCB7IG1ldGhvZDonUE9TVCcsIGhlYWRlcnM6eydDb250ZW50"
    "LVR5cGUnOidhcHBsaWNhdGlvbi9qc29uJ30sIGJvZHk6SlNPTi5zdHJpbmdpZnkoe3RpY2tlcjpiLmRhdGFzZXQudW5mbGFnLCBy"
    "ZW1vdmU6dHJ1ZX0pIH0pOwogICAgICAgICAgdG9hc3QoJ0ZsYWcgcmVtb3ZlZCcpOyBhd2FpdCBsb2FkU2NyZWVuZXIoKTsgcmVu"
    "ZGVyUmlzaygpOwogICAgICAgIH0pOwoKICAgICAgICBjb25zdCBhdXRvQmxrID0gKGQuYmxvY2tlZCB8fCBbXSkuZmlsdGVyKHMg"
    "PT4gcy5yaXNrLmJsb2NrRmxhZ3Muc29tZShmID0+IGYgIT09ICdVTlBSSUNFRCcgJiYgZiAhPT0gJ0lOU1VGRklDSUVOVF9EQVRB"
    "JykpOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdhdXRvQmxvY2tlZExpc3QnKS5pbm5lckhUTUwgPSBhdXRvQmxr"
    "Lmxlbmd0aCA/IGF1dG9CbGsubWFwKHMgPT4gYAogICAgICAgICAgPGRpdiBkYXRhLW9wZW49IiR7ZXNjKHMudGlja2VyKX0iIGNs"
    "YXNzPSJyb3VuZGVkLXhsIHAtMi41IGN1cnNvci1wb2ludGVyIHRleHQtWzExcHhdIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1z"
    "dXJmYWNlLTIpOyI+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXgganVzdGlmeS1iZXR3ZWVuIGdhcC0yIj4KICAgICAgICAg"
    "ICAgICA8c3BhbiBjbGFzcz0iZm9udC1tb25vLW51bSBmb250LWJvbGQiPiR7ZXNjKHMudGlja2VyKX0gKCR7ZXNjKHMuY29kZSl9"
    "KTwvc3Bhbj4KICAgICAgICAgICAgICA8c3BhbiBjbGFzcz0iZm9udC1tb25vLW51bSBmb250LWJvbGQiIHN0eWxlPSJjb2xvcjp2"
    "YXIoLS1ibGstaW5rKTsiPiR7Zm10Um0ocy5wcmljZSl9PC9zcGFuPgogICAgICAgICAgICA8L2Rpdj4KICAgICAgICAgICAgPHAg"
    "Y2xhc3M9InRleHQtWzEwcHhdIG10LTAuNSIgc3R5bGU9ImNvbG9yOnZhcigtLWJsay1pbmspOyI+JHtlc2Mocy5yaXNrLnJlYXNv"
    "bnMuam9pbignIMK3ICcpKX08L3A+CiAgICAgICAgICA8L2Rpdj5gKS5qb2luKCcnKSA6IGA8cCBjbGFzcz0idGV4dC1bMTFweF0i"
    "IHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPk5vIGR5bmFtaWMgcmlzayBibG9ja3MgdHJpZ2dlcmVkIHlldCAoc3luYyBs"
    "aXZlIHByaWNlcyAmYW1wOyBmdW5kYW1lbnRhbHMgZmlyc3QpLjwvcD5gOwogICAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JB"
    "bGwoJyNhdXRvQmxvY2tlZExpc3QgW2RhdGEtb3Blbl0nKS5mb3JFYWNoKGVsID0+IGVsLm9uY2xpY2sgPSAoKSA9PiBvcGVuRGV0"
    "YWlsKGVsLmRhdGFzZXQub3BlbikpOwoKICAgICAgICBjb25zdCBuciA9IGF3YWl0IGFwaSgnL2FwaS9uZXdzJyk7CiAgICAgICAg"
    "cmVuZGVyTmV3c0l0ZW1zKG5yLml0ZW1zIHx8IFtdKTsKICAgICAgfSBjYXRjaCAoZSkgeyB0b2FzdChlLm1lc3NhZ2UsIHRydWUp"
    "OyB9CiAgICB9CgogICAgZnVuY3Rpb24gcmVuZGVyTmV3c0l0ZW1zKGl0ZW1zKSB7CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRC"
    "eUlkKCdsaXZlTmV3c0xpc3QnKS5pbm5lckhUTUwgPSBpdGVtcy5sZW5ndGggPyBpdGVtcy5tYXAobiA9PiBgCiAgICAgICAgPGEg"
    "aHJlZj0iJHtlc2Mobi5saW5rIHx8ICcjJyl9IiB0YXJnZXQ9Il9ibGFuayIgcmVsPSJub29wZW5lciIgY2xhc3M9ImJsb2NrIHJv"
    "dW5kZWQteGwgcC0yLjUgdGV4dC1bMTFweF0iIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UtMik7Ij4KICAgICAgICAg"
    "IDxwIGNsYXNzPSJmb250LWJvbGQgbGVhZGluZy1zbnVnIj4ke2VzYyhuLnRpdGxlKX08L3A+CiAgICAgICAgICA8cCBjbGFzcz0i"
    "dGV4dC1bOS41cHhdIGZvbnQtbW9uby1udW0gbXQtMSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+JHtlc2Mobi50aWNr"
    "ZXIpfSDigKIgJHtlc2Mobi5wdWJsaXNoZXIgfHwgJ1lhaG9vIEZpbmFuY2UnKX08L3A+CiAgICAgICAgPC9hPmApLmpvaW4oJycp"
    "IDogYDxwIGNsYXNzPSJ0ZXh0LVsxMXB4XSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+Tm8gbGl2ZSBoZWFkbGluZXMg"
    "Y2FjaGVkIHlldC4gVGFwIEZldGNoIExpdmUgYWJvdmUuPC9wPmA7CiAgICB9CgogICAgYXN5bmMgZnVuY3Rpb24gbG9hZExlYXJu"
    "aW5nKCkgewogICAgICB0cnkgewogICAgICAgIGNvbnN0IGQgPSBhd2FpdCBhcGkoJy9hcGkvbGVhcm5pbmcnKTsKICAgICAgICBj"
    "b25zdCBtID0gZC5tb2RlbCB8fCB7fTsKICAgICAgICBjb25zdCBpc0FjdCA9IG0ubW9kZSA9PT0gJ0FEQVBUSVZFX0FDVElWRSc7"
    "CiAgICAgICAgY29uc3QgcGlsbCA9IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdhaU1vZGVQaWxsJyk7CiAgICAgICAgcGlsbC50"
    "ZXh0Q29udGVudCA9IGlzQWN0ID8gJ0FEQVBUSVZFIEFDVElWRScgOiAnQ09MTEVDVCBPTkxZJzsKICAgICAgICBwaWxsLnN0eWxl"
    "LmJhY2tncm91bmRDb2xvciA9IGlzQWN0ID8gJ3ZhcigtLW9rLXNvZnQpJyA6ICd2YXIoLS13YXRjaC1zb2Z0KSc7CiAgICAgICAg"
    "cGlsbC5zdHlsZS5jb2xvciA9IGlzQWN0ID8gJ3ZhcigtLW9rLWluayknIDogJ3ZhcigtLXdhdGNoLWluayknOwogICAgICAgIGRv"
    "Y3VtZW50LmdldEVsZW1lbnRCeUlkKCdhaU5vdGVMYmwnKS50ZXh0Q29udGVudCA9IG0ubm90ZSB8fCAnQ29sbGVjdGluZyByZWFs"
    "IG91dC1vZi1zYW1wbGUgc25hcHNob3RzLic7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2FpV2luTGJsJykudGV4"
    "dENvbnRlbnQgPSBtLndpbl9yYXRlICE9IG51bGwgPyBgJHtOdW1iZXIobS53aW5fcmF0ZSkudG9GaXhlZCgxKX0lYCA6ICdOL0En"
    "OwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdhaUF2Z0xibCcpLnRleHRDb250ZW50ID0gZm10UGN0KG0uYXZnX3Jl"
    "dCwgMiwgdHJ1ZSk7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2FpS2xjaUxibCcpLnRleHRDb250ZW50ID0gZm10"
    "UGN0KG0ua2xjaV9yZXRfMzBkLCAyLCB0cnVlKTsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYWlBbHBoYUxibCcp"
    "LnRleHRDb250ZW50ID0gZm10UGN0KG0uYWxwaGFfdnNfa2xjaSwgMiwgdHJ1ZSk7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVu"
    "dEJ5SWQoJ2FpRGRMYmwnKS50ZXh0Q29udGVudCA9IGZtdFBjdChtLm1heF9kcmF3ZG93biwgMiwgZmFsc2UpOwogICAgICAgIGNv"
    "bnN0IG1pblMgPSBOdW1iZXIobS5taW5fc2FtcGxlcyB8fCAzMCksIGV2ID0gTnVtYmVyKG0uZXZhbHVhdGVkIHx8IDApOwogICAg"
    "ICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdhaVByb2dMYmwnKS50ZXh0Q29udGVudCA9IGAke2V2fSAvICR7bWluU30gKHNu"
    "YXBzOiAke20uc25hcHNob3RzX3RvdGFsIHx8IDB9KWA7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2FpUHJvZ0Zp"
    "bGwnKS5zdHlsZS53aWR0aCA9IGAke01hdGgubWluKDEwMCwgTWF0aC5yb3VuZCgoZXYgLyBtaW5TKSAqIDEwMCkpfSVgOwogICAg"
    "ICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdhaUxvY2tIaW50JykudGV4dENvbnRlbnQgPSBpc0FjdCA/ICdXYWxrLUZvcndh"
    "cmQgR3VhcmQgQWN0aXZlJyA6IGBMb2NrZWQgdW50aWwgbiDiiaUgJHttaW5TfWA7CgogICAgICAgIGRvY3VtZW50LmdldEVsZW1l"
    "bnRCeUlkKCd3ZWlnaHRzQm94JykuaW5uZXJIVE1MID0gKG0ud2VpZ2h0cyB8fCBbXSkubWFwKHcgPT4gYAogICAgICAgICAgPGRp"
    "diBjbGFzcz0ic3BhY2UteS0xIHRleHQtWzExcHhdIj4KICAgICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBqdXN0aWZ5LWJldHdl"
    "ZW4gZm9udC1zZW1pYm9sZCI+PHNwYW4+JHtlc2Mody5sYWJlbCl9PC9zcGFuPjxzcGFuIGNsYXNzPSJmb250LW1vbm8tbnVtIj4k"
    "e3cud2VpZ2h0fSUgKCR7dy5kZWx0YT49MD8nKyc6Jyd9JHtOdW1iZXIody5kZWx0YXx8MCkudG9GaXhlZCgxKX0pPC9zcGFuPjwv"
    "ZGl2PgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJ3LWZ1bGwgaC0xLjUgcm91bmRlZC1mdWxsIG92ZXJmbG93LWhpZGRlbiIgc3R5"
    "bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFjZS0zKTsiPjxkaXYgY2xhc3M9ImgtZnVsbCByb3VuZGVkLWZ1bGwiIHN0eWxlPSJ3"
    "aWR0aDoke01hdGgubWluKDEwMCx3LndlaWdodCoyLjUpfSU7YmFja2dyb3VuZDojRDkwNDE2OyI+PC9kaXY+PC9kaXY+CiAgICAg"
    "ICAgICA8L2Rpdj5gKS5qb2luKCcnKTsKCiAgICAgICAgY29uc3Qgc25hcHMgPSBkLnNuYXBzaG90cyB8fCBbXTsKICAgICAgICBk"
    "b2N1bWVudC5nZXRFbGVtZW50QnlJZCgnc25hcENvdW50JykudGV4dENvbnRlbnQgPSBtLnNuYXBzaG90c190b3RhbCB8fCBzbmFw"
    "cy5sZW5ndGg7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3NuYXBzTGlzdCcpLmlubmVySFRNTCA9IHNuYXBzLmxl"
    "bmd0aCA/IHNuYXBzLnNsaWNlKDAsIDEwKS5tYXAoeCA9PiBgCiAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGp1c3RpZnktYmV0"
    "d2VlbiBnYXAtMiByb3VuZGVkLWxnIHB4LTIuNSBweS0xLjUiIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UtMik7Ij4K"
    "ICAgICAgICAgICAgPHNwYW4gY2xhc3M9ImZvbnQtbW9uby1udW0gdHJ1bmNhdGUiPiR7ZXNjKHguc25hcF9kYXRlKX0g4oCiICR7"
    "ZXNjKHgudGlja2VyKX0gKCR7Zm10Um0oeC5lbnRyeV9wcmljZSl9KTwvc3Bhbj4KICAgICAgICAgICAgPHNwYW4gY2xhc3M9ImZv"
    "bnQtbW9uby1udW0gc2hyaW5rLTAgZm9udC1ib2xkIiBzdHlsZT0iY29sb3I6JHt4Lm1hdHVyZWQ/J3ZhcigtLW9rLWluayknOid2"
    "YXIoLS1zdWJ0ZXh0KSd9OyI+JHt4Lm1hdHVyZWQgPyBmbXRQY3QoeC5mb3J3YXJkX3JldF9wY3QsMSx0cnVlKSA6ICdPUEVOJ308"
    "L3NwYW4+CiAgICAgICAgICA8L2Rpdj5gKS5qb2luKCcnKSA6IGA8cCBjbGFzcz0idGV4dC1bMTAuNXB4XSIgc3R5bGU9ImNvbG9y"
    "OnZhcigtLXN1YnRleHQpOyI+Tm8gc25hcHNob3RzIHJlY29yZGVkIHlldC4gU3luYyBsaXZlIHByaWNlcyAmYW1wOyBmdW5kYW1l"
    "bnRhbHMsIHRoZW4gcnVuIGEgY3ljbGUuPC9wPmA7CgogICAgICAgIGNvbnN0IGF1ZGl0ID0gZC5hdWRpdCB8fCBbXTsKICAgICAg"
    "ICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYXVkaXRMaXN0JykuaW5uZXJIVE1MID0gYXVkaXQubGVuZ3RoID8gYXVkaXQuc2xp"
    "Y2UoMCwgOCkubWFwKGEgPT4gYAogICAgICAgICAgPGRpdiBjbGFzcz0icm91bmRlZC1sZyBweC0yLjUgcHktMS41IiBzdHlsZT0i"
    "YmFja2dyb3VuZDp2YXIoLS1zdXJmYWNlLTIpOyI+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXgganVzdGlmeS1iZXR3ZWVu"
    "IGZvbnQtbW9uby1udW0gdGV4dC1bOS41cHhdIGZvbnQtYm9sZCI+PHNwYW4+JHtlc2MoYS5yYW5fYXQpfSDigKIgJHtlc2MoYS50"
    "cmlnZ2VyKX08L3NwYW4+PHNwYW4+JHtlc2MoYS5ndWFyZCl9PC9zcGFuPjwvZGl2PgogICAgICAgICAgICA8cCBjbGFzcz0idGV4"
    "dC1bOS41cHhdIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij4ke2VzYyhhLm5vdGUpfTwvcD4KICAgICAgICAgIDwvZGl2"
    "PmApLmpvaW4oJycpIDogYDxwIGNsYXNzPSJ0ZXh0LVsxMC41cHhdIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5ObyBs"
    "ZWFybmluZyBjeWNsZXMgbG9nZ2VkIHlldC48L3A+YDsKICAgICAgfSBjYXRjaCAoZSkgeyB0b2FzdChlLm1lc3NhZ2UsIHRydWUp"
    "OyB9CiAgICB9CgogICAgYXN5bmMgZnVuY3Rpb24gbG9hZFBvcnRmb2xpbygpIHsKICAgICAgdHJ5IHsKICAgICAgICBkb2N1bWVu"
    "dC5nZXRFbGVtZW50QnlJZCgncGZGaWx0ZXJQaWxsJykudGV4dENvbnRlbnQgPSBzaGFyaWFoT25seSA/ICdTSEFSSUFIJyA6ICdB"
    "TEwnOwogICAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJy5wc3R5bGUtYnRuJykuZm9yRWFjaChiID0+IHsKICAgICAg"
    "ICAgIGNvbnN0IG9uID0gYi5kYXRhc2V0LnBzdHlsZSA9PT0gcGZTdHlsZTsKICAgICAgICAgIGIuc3R5bGUuYmFja2dyb3VuZENv"
    "bG9yID0gb24gPyAnI0Q5MDQxNicgOiAndmFyKC0tc3VyZmFjZS0yKSc7CiAgICAgICAgICBiLnN0eWxlLmNvbG9yID0gb24gPyAn"
    "I0ZGRicgOiAndmFyKC0tc3VidGV4dCknOwogICAgICAgIH0pOwogICAgICAgIGNvbnN0IFtwbFJlcywgcHRSZXNdID0gYXdhaXQg"
    "UHJvbWlzZS5hbGwoWwogICAgICAgICAgYXBpKGAvYXBpL3BvcnRmb2xpby9wbGFuP2NhcGl0YWw9JHtlbmNvZGVVUklDb21wb25l"
    "bnQocGZDYXApfSZzdHlsZT0ke2VuY29kZVVSSUNvbXBvbmVudChwZlN0eWxlKX0mc2hhcmlhaD0ke3NoYXJpYWhPbmx5fWApLAog"
    "ICAgICAgICAgYXBpKCcvYXBpL3BhcGVyLXRyYWRlJyksCiAgICAgICAgXSk7CiAgICAgICAgY29uc3QgcGxhbiA9IHBsUmVzLnBs"
    "YW4sIHB0ID0gcHRSZXMucG9ydGZvbGlvOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdwZlBvb2xDbnQnKS50ZXh0"
    "Q29udGVudCA9IHBsYW4uZWxpZ2libGVQb29sQ291bnQ7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3BmRXN0RmVl"
    "cycpLnRleHRDb250ZW50ID0gZm10Um0ocGxhbi5lc3RGZWVzUm0pOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdw"
    "ZkNhc2hMZWZ0JykudGV4dENvbnRlbnQgPSBmbXRSbShwbGFuLmNhc2hMZWZ0Um0pOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1l"
    "bnRCeUlkKCdwZlN0YXRzJykudGV4dENvbnRlbnQgPSBgJHtwbGFuLmF2Z1lpZWxkUGN0IT1udWxsP3BsYW4uYXZnWWllbGRQY3Qr"
    "JyUnOidOL0EnfSAvICR7cGxhbi5hdmdQZSE9bnVsbD9wbGFuLmF2Z1BlKyd4JzonTi9BJ31gOwoKICAgICAgICBjb25zdCByPTMy"
    "LCBjPTIqTWF0aC5QSSpyLCBtcD1wbGFuLm1peFBjdHx8e1ZhbHVlOjAsR3Jvd3RoOjAsRGl2aWRlbmQ6MH07CiAgICAgICAgY29u"
    "c3Qgdkw9KG1wLlZhbHVlLzEwMCkqYywgZ0w9KG1wLkdyb3d0aC8xMDApKmMsIGRMPShtcC5EaXZpZGVuZC8xMDApKmM7CiAgICAg"
    "ICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3BmRG9udXQnKS5pbm5lckhUTUwgPSBgPHN2ZyB2aWV3Qm94PSIwIDAgODAgODAi"
    "IGNsYXNzPSJ3LWZ1bGwgaC1mdWxsIC1yb3RhdGUtOTAiPgogICAgICAgICAgPGNpcmNsZSBjeD0iNDAiIGN5PSI0MCIgcj0iJHty"
    "fSIgZmlsbD0ibm9uZSIgc3Ryb2tlPSJ2YXIoLS1zdXJmYWNlLTMpIiBzdHJva2Utd2lkdGg9IjEwIi8+CiAgICAgICAgICA8Y2ly"
    "Y2xlIGN4PSI0MCIgY3k9IjQwIiByPSIke3J9IiBmaWxsPSJub25lIiBzdHJva2U9IiMzOEJERjgiIHN0cm9rZS13aWR0aD0iMTAi"
    "IHN0cm9rZS1kYXNoYXJyYXk9IiR7dkx9ICR7Y30iLz4KICAgICAgICAgIDxjaXJjbGUgY3g9IjQwIiBjeT0iNDAiIHI9IiR7cn0i"
    "IGZpbGw9Im5vbmUiIHN0cm9rZT0iI0ZCNzE4NSIgc3Ryb2tlLXdpZHRoPSIxMCIgc3Ryb2tlLWRhc2hhcnJheT0iJHtnTH0gJHtj"
    "fSIgc3Ryb2tlLWRhc2hvZmZzZXQ9IiR7LXZMfSIvPgogICAgICAgICAgPGNpcmNsZSBjeD0iNDAiIGN5PSI0MCIgcj0iJHtyfSIg"
    "ZmlsbD0ibm9uZSIgc3Ryb2tlPSIjMTBCOTgxIiBzdHJva2Utd2lkdGg9IjEwIiBzdHJva2UtZGFzaGFycmF5PSIke2RMfSAke2N9"
    "IiBzdHJva2UtZGFzaG9mZnNldD0iJHstKHZMK2dMKX0iLz4KICAgICAgICA8L3N2Zz5gOwoKICAgICAgICBkb2N1bWVudC5nZXRF"
    "bGVtZW50QnlJZCgncGZQbGFuTGlzdCcpLmlubmVySFRNTCA9IChwbGFuLnBpY2tzIHx8IFtdKS5sZW5ndGggPyBwbGFuLnBpY2tz"
    "Lm1hcChwID0+IGAKICAgICAgICAgIDxkaXYgY2xhc3M9InJvdW5kZWQteGwgcHgtMyBweS0yIGZsZXggaXRlbXMtY2VudGVyIGp1"
    "c3RpZnktYmV0d2VlbiB0ZXh0LVsxMXB4XSIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFjZS0yKTsiPgogICAgICAgICAg"
    "ICA8ZGl2IGNsYXNzPSJtaW4tdy0wIj48c3BhbiBjbGFzcz0iZm9udC1tb25vLW51bSBmb250LWJvbGQiPiR7ZXNjKHAudGlja2Vy"
    "KX08L3NwYW4+IDxzcGFuIGNsYXNzPSJ0ZXh0LVs5LjVweF0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPiR7ZXNjKHAu"
    "Z3JvdXApfSDCtyAke2ZtdFJtKHAucHJpY2UpfTwvc3Bhbj48L2Rpdj4KICAgICAgICAgICAgPGRpdiBjbGFzcz0idGV4dC1yaWdo"
    "dCBmb250LW1vbm8tbnVtIj48cCBjbGFzcz0iZm9udC1ib2xkIiBzdHlsZT0iY29sb3I6dmFyKC0tb2staW5rKTsiPiR7cC5sb3Rz"
    "fUwgKCR7Zm10Um0ocC5jb3N0LDApfSk8L3A+PHAgY2xhc3M9InRleHQtWzlweF0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0"
    "KTsiPmZlZSAke2ZtdFJtKHAuZmVlKX08L3A+PC9kaXY+CiAgICAgICAgICA8L2Rpdj5gKS5qb2luKCcnKSA6IGA8cCBjbGFzcz0i"
    "dGV4dC1bMTFweF0gdGV4dC1jZW50ZXIgcHktMiIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+Tm8gZWxpZ2libGUgY291"
    "bnRlcnMgZml0IHRoaXMgY2FwaXRhbCArIGZlZSBzdHJ1Y3R1cmUgeWV0LjwvcD5gOwoKICAgICAgICBkb2N1bWVudC5nZXRFbGVt"
    "ZW50QnlJZCgnYWNjdEVxJykudGV4dENvbnRlbnQgPSBmbXRSbShwdC50b3RhbEVxdWl0eVJtKTsKICAgICAgICBjb25zdCBwQ29s"
    "ID0gcHQudG90YWxQbmxSbSA+PSAwID8gJ3ZhcigtLW9rLWluayknIDogJ3ZhcigtLWJsay1pbmspJzsKICAgICAgICBjb25zdCBw"
    "RWwgPSBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYWNjdFBubCcpOwogICAgICAgIHBFbC50ZXh0Q29udGVudCA9IGAke3B0LnRv"
    "dGFsUG5sUm0+PTA/JysnOicnfSR7Zm10Um0ocHQudG90YWxQbmxSbSl9ICgke2ZtdFBjdChwdC50b3RhbFJldFBjdCwyLHRydWUp"
    "fSlgOwogICAgICAgIHBFbC5zdHlsZS5jb2xvciA9IHBDb2w7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2FjY3RN"
    "ZXRhJykudGV4dENvbnRlbnQgPSBgQ2FzaCAke2ZtdFJtKHB0LmNhc2hSbSwwKX0gwrcgVG90YWwgRmVlcyAke2ZtdFJtKHB0LnRv"
    "dGFsRmVlc1JtKX1gOwoKICAgICAgICAvLyBFcXVpdHkgY3VydmUgU1ZHCiAgICAgICAgY29uc3QgY3VydmUgPSBwdC5lcXVpdHlD"
    "dXJ2ZSB8fCBbXTsKICAgICAgICBpZiAoY3VydmUubGVuZ3RoID49IDIpIHsKICAgICAgICAgIGNvbnN0IHZhbHMgPSBjdXJ2ZS5t"
    "YXAoeCA9PiBOdW1iZXIoeC5lcXVpdHlfcm0pKTsKICAgICAgICAgIGNvbnN0IG1pbiA9IE1hdGgubWluKC4uLnZhbHMpLCBtYXgg"
    "PSBNYXRoLm1heCguLi52YWxzKSwgcm5nID0gbWF4IC0gbWluIHx8IDE7CiAgICAgICAgICBjb25zdCBwdHMgPSB2YWxzLm1hcCgo"
    "dixpKT0+YCR7KChpLyh2YWxzLmxlbmd0aC0xKSkqMzAwKS50b0ZpeGVkKDEpfSwkeygzNC0oKHYtbWluKS9ybmcpKjI4KS50b0Zp"
    "eGVkKDEpfWApLmpvaW4oJyAnKTsKICAgICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdlcUN1cnZlQm94JykuaW5uZXJI"
    "VE1MID0gYDxzdmcgdmlld0JveD0iMCAwIDMwMCAzOCIgY2xhc3M9InctZnVsbCBoLWZ1bGwiPjxwb2x5bGluZSBmaWxsPSJub25l"
    "IiBzdHJva2U9IiMwNTk2NjkiIHN0cm9rZS13aWR0aD0iMiIgcG9pbnRzPSIke3B0c30iLz48L3N2Zz5gOwogICAgICAgIH0gZWxz"
    "ZSB7CiAgICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnZXFDdXJ2ZUJveCcpLmlubmVySFRNTCA9IGA8cCBjbGFzcz0i"
    "dGV4dC1bOS41cHhdIGZvbnQtbW9uby1udW0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPkVxdWl0eSBjdXJ2ZSBidWls"
    "ZHMgYXMgeW91IG1hcmstdG8tbWFya2V0IGRhaWx5LjwvcD5gOwogICAgICAgIH0KCiAgICAgICAgY29uc3QgcG9zcyA9IHB0LnBv"
    "c2l0aW9ucyB8fCBbXTsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgncG9zTGlzdCcpLmlubmVySFRNTCA9IHBvc3Mu"
    "bGVuZ3RoID8gcG9zcy5tYXAocCA9PiBgCiAgICAgICAgICA8ZGl2IGNsYXNzPSJyb3VuZGVkLXhsIHB4LTIuNSBweS0yIGZsZXgg"
    "aXRlbXMtY2VudGVyIGp1c3RpZnktYmV0d2VlbiBnYXAtMiB0ZXh0LVsxMXB4XSIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3Vy"
    "ZmFjZS0yKTsiPgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJtaW4tdy0wIj4KICAgICAgICAgICAgICA8cCBjbGFzcz0iZm9udC1t"
    "b25vLW51bSBmb250LWJvbGQiPiR7ZXNjKHAudGlja2VyKX0gPHNwYW4gY2xhc3M9InRleHQtWzkuNXB4XSIgc3R5bGU9ImNvbG9y"
    "OnZhcigtLXN1YnRleHQpOyI+JHtwLmxvdHN9TCBAICR7Zm10Um0ocC5hdmdQcmljZSl9PC9zcGFuPjwvcD4KICAgICAgICAgICAg"
    "ICA8cCBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LVs5LjVweF0iIHN0eWxlPSJjb2xvcjoke3AubmV0VW5yZWFsaXplZFJtPj0w"
    "Pyd2YXIoLS1vay1pbmspJzondmFyKC0tYmxrLWluayknfTsiPk5vdyAke2ZtdFJtKHAuY3VyclByaWNlKX0g4oCiIE5ldCAke3Au"
    "bmV0VW5yZWFsaXplZFJtPj0wPycrJzonJ30ke2ZtdFJtKHAubmV0VW5yZWFsaXplZFJtKX08L3A+CiAgICAgICAgICAgIDwvZGl2"
    "PgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBnYXAtMSBzaHJpbmstMCI+CiAgICAgICAgICAgICAg"
    "PGJ1dHRvbiB0eXBlPSJidXR0b24iIGRhdGEtb3JkPSIke2VzYyhwLnRpY2tlcil9IiBkYXRhLWQ9Ii0xIiBjbGFzcz0icHgtMiBw"
    "eS0xIHJvdW5kZWQtbGcgdGV4dC1bMTBweF0gZm9udC1ib2xkIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1ibGstc29mdCk7Y29s"
    "b3I6dmFyKC0tYmxrLWluayk7Ij4tMUw8L2J1dHRvbj4KICAgICAgICAgICAgICA8YnV0dG9uIHR5cGU9ImJ1dHRvbiIgZGF0YS1v"
    "cmQ9IiR7ZXNjKHAudGlja2VyKX0iIGRhdGEtZD0iMSIgY2xhc3M9InB4LTIgcHktMSByb3VuZGVkLWxnIHRleHQtWzEwcHhdIGZv"
    "bnQtYm9sZCIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tb2stc29mdCk7Y29sb3I6dmFyKC0tb2staW5rKTsiPisxTDwvYnV0dG9u"
    "PgogICAgICAgICAgICA8L2Rpdj4KICAgICAgICAgIDwvZGl2PmApLmpvaW4oJycpIDogYDxwIGNsYXNzPSJ0ZXh0LVsxMXB4XSIg"
    "c3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+Tm8gYWN0aXZlIHBhcGVyIHBvc2l0aW9ucy48L3A+YDsKCiAgICAgICAgZG9j"
    "dW1lbnQucXVlcnlTZWxlY3RvckFsbCgnW2RhdGEtb3JkXScpLmZvckVhY2goYiA9PiBiLm9uY2xpY2sgPSBhc3luYyAoKSA9PiB7"
    "CiAgICAgICAgICB0cnkgewogICAgICAgICAgICBhd2FpdCBhcGkoJy9hcGkvcGFwZXItdHJhZGUvb3JkZXInLCB7IG1ldGhvZDon"
    "UE9TVCcsIGhlYWRlcnM6eydDb250ZW50LVR5cGUnOidhcHBsaWNhdGlvbi9qc29uJ30sIGJvZHk6SlNPTi5zdHJpbmdpZnkoe3Rp"
    "Y2tlcjpiLmRhdGFzZXQub3JkLCBkZWx0YV9sb3RzOk51bWJlcihiLmRhdGFzZXQuZCl9KSB9KTsKICAgICAgICAgICAgdG9hc3Qo"
    "J09yZGVyIGZpbGxlZCAoZmVlcyBkZWR1Y3RlZCknKTsgYXdhaXQgbG9hZFBvcnRmb2xpbygpOwogICAgICAgICAgfSBjYXRjaCAo"
    "ZXJyKSB7IHRvYXN0KGVyci5tZXNzYWdlLCB0cnVlKTsgfQogICAgICAgIH0pOwoKICAgICAgICBjb25zdCBjdCA9IHB0LmNsb3Nl"
    "ZFRyYWRlcyB8fCBbXTsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnY2xvc2VkVHJhZGVzTGlzdCcpLmlubmVySFRN"
    "TCA9IGN0Lmxlbmd0aCA/IGN0LnNsaWNlKDAsIDEwKS5tYXAodCA9PiBgCiAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGp1c3Rp"
    "ZnktYmV0d2VlbiByb3VuZGVkLWxnIHB4LTIuNSBweS0xLjUiIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UtMik7Ij4K"
    "ICAgICAgICAgICAgPHNwYW4gY2xhc3M9ImZvbnQtbW9uby1udW0iPiR7ZXNjKHQudGlja2VyKX0gJHt0LmxvdHN9TCAoJHtmbXRS"
    "bSh0LmVudHJ5X3ByaWNlKX3ihpIke2ZtdFJtKHQuZXhpdF9wcmljZSl9KTwvc3Bhbj4KICAgICAgICAgICAgPHNwYW4gY2xhc3M9"
    "ImZvbnQtbW9uby1udW0gZm9udC1ib2xkIiBzdHlsZT0iY29sb3I6JHt0Lm5ldF9wbmxfcm0+PTA/J3ZhcigtLW9rLWluayknOid2"
    "YXIoLS1ibGstaW5rKSd9OyI+JHt0Lm5ldF9wbmxfcm0+PTA/JysnOicnfSR7Zm10Um0odC5uZXRfcG5sX3JtKX0gKGZlZSAke2Zt"
    "dFJtKHQuZmVlc19ybSl9KTwvc3Bhbj4KICAgICAgICAgIDwvZGl2PmApLmpvaW4oJycpIDogYDxwIGNsYXNzPSJ0ZXh0LVsxMC41"
    "cHhdIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5ObyBjbG9zZWQgdHJhZGVzIHlldC48L3A+YDsKCiAgICAgICAgY29u"
    "c3Qgd3MgPSBnZXRQb29sKCkuZmlsdGVyKHMgPT4gcy5zYXZlZCk7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3dh"
    "dGNoQ250JykudGV4dENvbnRlbnQgPSB3cy5sZW5ndGg7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3dhdGNoTGlz"
    "dCcpLmlubmVySFRNTCA9IHdzLmxlbmd0aCA/IHdzLm1hcChzID0+IGAKICAgICAgICAgIDxkaXYgZGF0YS1vcGVuPSIke2VzYyhz"
    "LnRpY2tlcil9IiBjbGFzcz0icm91bmRlZC14bCBweC0zIHB5LTIgZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1iZXR3ZWVuIGN1"
    "cnNvci1wb2ludGVyIHRleHQtWzExcHhdIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNlLTIpOyI+CiAgICAgICAgICAg"
    "IDxkaXY+PHNwYW4gY2xhc3M9ImZvbnQtbW9uby1udW0gZm9udC1ib2xkIj4ke2VzYyhzLnRpY2tlcil9PC9zcGFuPiAke2dhdGVC"
    "YWRnZShzLnJpc2subGV2ZWwpfTxwIGNsYXNzPSJ0ZXh0LVs5LjVweF0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPiR7"
    "ZXNjKHMubmFtZSl9PC9wPjwvZGl2PgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQtcmlnaHQiPjxw"
    "IGNsYXNzPSJmb250LWJvbGQiPiR7Zm10Um0ocy5wcmljZSl9PC9wPjxwIGNsYXNzPSJ0ZXh0LVs5LjVweF0iIHN0eWxlPSJjb2xv"
    "cjokeyhzLmNoYW5nZVBjdD8/MCk+PTA/J3ZhcigtLW9rLWluayknOid2YXIoLS1ibGstaW5rKSd9OyI+JHtmbXRQY3Qocy5jaGFu"
    "Z2VQY3QsMSx0cnVlKX08L3A+PC9kaXY+CiAgICAgICAgICA8L2Rpdj5gKS5qb2luKCcnKSA6IGA8cCBjbGFzcz0idGV4dC1bMTFw"
    "eF0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPlRhcCBhbnkgY291bnRlciBpbiBTY3JlZW5lciB0byBib29rbWFyayBp"
    "dC48L3A+YDsKICAgICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCcjd2F0Y2hMaXN0IFtkYXRhLW9wZW5dJykuZm9yRWFj"
    "aChlbCA9PiBlbC5vbmNsaWNrID0gKCkgPT4gb3BlbkRldGFpbChlbC5kYXRhc2V0Lm9wZW4pKTsKICAgICAgfSBjYXRjaCAoZSkg"
    "eyB0b2FzdChlLm1lc3NhZ2UsIHRydWUpOyB9CiAgICB9CgogICAgYXN5bmMgZnVuY3Rpb24gbG9hZFNldHRpbmdzKCkgewogICAg"
    "ICB0cnkgewogICAgICAgIGNvbnN0IGMgPSBhd2FpdCBhcGkoJy9hcGkvdGVsZWdyYW0vY29uZmlnJyk7CiAgICAgICAgZG9jdW1l"
    "bnQuZ2V0RWxlbWVudEJ5SWQoJ3RnRW5hYmxlZCcpLmNoZWNrZWQgPSBCb29sZWFuKGMuZW5hYmxlZCk7CiAgICAgICAgZG9jdW1l"
    "bnQuZ2V0RWxlbWVudEJ5SWQoJ3RnU2xvdE1vcm5pbmcnKS5jaGVja2VkID0gQm9vbGVhbihjLnNsb3RzPy5tb3JuaW5nKTsKICAg"
    "ICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdTbG90TWlkZGF5JykuY2hlY2tlZCA9IEJvb2xlYW4oYy5zbG90cz8ubWlk"
    "ZGF5KTsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdTbG90UG9zdCcpLmNoZWNrZWQgPSBCb29sZWFuKGMuc2xv"
    "dHM/LnBvc3QpOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0Z1RpbWVNb3JuaW5nJykudmFsdWUgPSBjLnRpbWVz"
    "Py5tb3JuaW5nIHx8ICcwODozMCc7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnVGltZU1pZGRheScpLnZhbHVl"
    "ID0gYy50aW1lcz8ubWlkZGF5IHx8ICcxMjo0NSc7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnVGltZVBvc3Qn"
    "KS52YWx1ZSA9IGMudGltZXM/LnBvc3QgfHwgJzE3OjMwJzsKCiAgICAgICAgY29uc3QgdnAgPSBkb2N1bWVudC5nZXRFbGVtZW50"
    "QnlJZCgnc3RWb2xQaWxsJyk7CiAgICAgICAgdnAudGV4dENvbnRlbnQgPSBjLnZvbHVtZV9wZXJzaXN0ZW50ID8gJ1ZvbHVtZTog"
    "L2FwcC9kYXRhIE9LJyA6ICdWb2x1bWU6IEVwaGVtZXJhbCEnOwogICAgICAgIHZwLnN0eWxlLmJhY2tncm91bmRDb2xvciA9IGMu"
    "dm9sdW1lX3BlcnNpc3RlbnQgPyAndmFyKC0tb2stc29mdCknIDogJ3ZhcigtLXdhdGNoLXNvZnQpJzsKICAgICAgICB2cC5zdHls"
    "ZS5jb2xvciA9IGMudm9sdW1lX3BlcnNpc3RlbnQgPyAndmFyKC0tb2staW5rKScgOiAndmFyKC0td2F0Y2gtaW5rKSc7CiAgICAg"
    "ICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3ZvbFdhcm4nKS5jbGFzc0xpc3QudG9nZ2xlKCdoaWRkZW4nLCBCb29sZWFuKGMu"
    "dm9sdW1lX3BlcnNpc3RlbnQpKTsKCiAgICAgICAgY29uc3Qgc3AgPSBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnc3RTY2hlZFBp"
    "bGwnKTsKICAgICAgICBzcC50ZXh0Q29udGVudCA9IGMuc2NoZWR1bGVyX2FsaXZlID8gJ1NjaGVkdWxlcjogQWxpdmUnIDogJ1Nj"
    "aGVkdWxlcjogRG93bic7CiAgICAgICAgc3Auc3R5bGUuYmFja2dyb3VuZENvbG9yID0gYy5zY2hlZHVsZXJfYWxpdmUgPyAndmFy"
    "KC0tb2stc29mdCknIDogJ3ZhcigtLWJsay1zb2Z0KSc7CiAgICAgICAgc3Auc3R5bGUuY29sb3IgPSBjLnNjaGVkdWxlcl9hbGl2"
    "ZSA/ICd2YXIoLS1vay1pbmspJyA6ICd2YXIoLS1ibGstaW5rKSc7CgogICAgICAgIGNvbnN0IGJwID0gZG9jdW1lbnQuZ2V0RWxl"
    "bWVudEJ5SWQoJ3N0Qm90UGlsbCcpOwogICAgICAgIGJwLnRleHRDb250ZW50ID0gKGMuaGFzX3Rva2VuICYmIGMuaGFzX2NoYXRf"
    "aWQpID8gYEJvdCBSZWFkeSAoJHtjLnRva2VuX3NvdXJjZX0pYCA6ICdCb3QgTm90IENvbmZpZ3VyZWQnOwogICAgICAgIGJwLnN0"
    "eWxlLmJhY2tncm91bmRDb2xvciA9IChjLmhhc190b2tlbiAmJiBjLmhhc19jaGF0X2lkKSA/ICd2YXIoLS1vay1zb2Z0KScgOiAn"
    "dmFyKC0tYmxrLXNvZnQpJzsKICAgICAgICBicC5zdHlsZS5jb2xvciA9IChjLmhhc190b2tlbiAmJiBjLmhhc19jaGF0X2lkKSA/"
    "ICd2YXIoLS1vay1pbmspJyA6ICd2YXIoLS1ibGstaW5rKSc7CgogICAgICAgIGNvbnN0IGNsYWltcyA9IGMucmVjZW50X2NsYWlt"
    "cyB8fCBbXTsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdDbGFpbXNCb3gnKS5pbm5lckhUTUwgPSBjbGFpbXMu"
    "bGVuZ3RoCiAgICAgICAgICA/IGA8cCBjbGFzcz0iZm9udC1ib2xkIHVwcGVyY2FzZSB0ZXh0LVs5cHhdIG10LTEiPlJlY2VudCBB"
    "bGVydCBDbGFpbXMgKEF0b21pYyBMb2NrKTwvcD5gICsgY2xhaW1zLnNsaWNlKDAsIDYpLm1hcCh4ID0+IGA8ZGl2PiR7ZXNjKHgu"
    "Y2xhaW1fZGF0ZSl9IMK3ICR7ZXNjKHguc2xvdCl9IOKGkiA8c3Ryb25nPiR7ZXNjKHguc3RhdHVzKX08L3N0cm9uZz4gKCR7ZXNj"
    "KHgudXBkYXRlZF9hdCl9KTwvZGl2PmApLmpvaW4oJycpCiAgICAgICAgICA6IGA8ZGl2Pk5vIHNjaGVkdWxlZCBhbGVydHMgc2Vu"
    "dCB5ZXQuPC9kaXY+YDsKCiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RoTWluUCcpLnZhbHVlID0gdGhyZXNob2xk"
    "cy5taW5fcHJpY2Vfcm0gPz8gMC4yOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0aE1pbkFkdHYnKS52YWx1ZSA9"
    "IHRocmVzaG9sZHMubWluX2FkdHZfcm0gPz8gNTAwMDAwOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0aE1heERk"
    "JykudmFsdWUgPSB0aHJlc2hvbGRzLm1heF81MndfZHJhd2Rvd25fcGN0ID8/IDQ1OwogICAgICAgIGRvY3VtZW50LmdldEVsZW1l"
    "bnRCeUlkKCd0aE1heERyb3AnKS52YWx1ZSA9IHRocmVzaG9sZHMubWF4X2RhaWx5X2Ryb3BfcGN0ID8/IDg7CiAgICAgICAgZG9j"
    "dW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RoUnNpTG8nKS52YWx1ZSA9IHRocmVzaG9sZHMucnNpX292ZXJzb2xkX2Jsb2NrID8/IDI1"
    "OwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0aFJzaUhpJykudmFsdWUgPSB0aHJlc2hvbGRzLnJzaV9vdmVyYm91"
    "Z2h0X2Jsb2NrID8/IDc4OwogICAgICB9IGNhdGNoIChlKSB7IHRvYXN0KGUubWVzc2FnZSwgdHJ1ZSk7IH0KICAgIH0KCiAgICBm"
    "dW5jdGlvbiBzd2l0Y2hUYWIobmV4dCkgewogICAgICBhY3RpdmVUYWIgPSBuZXh0OwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50"
    "QnlJZCgnbmF2U2xpZGVyJykuc3R5bGUudHJhbnNmb3JtID0gYHRyYW5zbGF0ZVgoJHtUQUJTLmluZGV4T2YobmV4dCkqMTAwfSUp"
    "YDsKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnLm5hdi1idG4nKS5mb3JFYWNoKGIgPT4gYi5jbGFzc0xpc3QudG9n"
    "Z2xlKCdpcy1hY3RpdmUnLCBiLmRhdGFzZXQudGFiID09PSBuZXh0KSk7CiAgICAgIFRBQlMuZm9yRWFjaCh0ID0+IGRvY3VtZW50"
    "LmdldEVsZW1lbnRCeUlkKGB0YWItJHt0fWApLmNsYXNzTGlzdC50b2dnbGUoJ2hpZGRlbicsIHQgIT09IG5leHQpKTsKICAgICAg"
    "aWYgKG5leHQgPT09ICdyaXNrJykgcmVuZGVyUmlzaygpOwogICAgICBpZiAobmV4dCA9PT0gJ2ludGVsJykgbG9hZExlYXJuaW5n"
    "KCk7CiAgICAgIGlmIChuZXh0ID09PSAncG9ydGZvbGlvJykgbG9hZFBvcnRmb2xpbygpOwogICAgICBpZiAobmV4dCA9PT0gJ3Nl"
    "dHRpbmdzJykgbG9hZFNldHRpbmdzKCk7CiAgICAgIHdpbmRvdy5zY3JvbGxUbyh7IHRvcDogMCwgYmVoYXZpb3I6ICdzbW9vdGgn"
    "IH0pOwogICAgfQoKICAgIGFzeW5jIGZ1bmN0aW9uIHRyaWdnZXJGdWxsU3luYygpIHsKICAgICAgdHJ5IHsKICAgICAgICBhd2Fp"
    "dCBhcGkoJy9hcGkvc3luYz9iYXRjaF9zaXplPTMwJywgeyBtZXRob2Q6ICdQT1NUJyB9KTsKICAgICAgICB0b2FzdCgnU3luY2lu"
    "ZyBsaXZlIC5LTCBxdW90ZXMgKDFZICsgQURUVikuLi4nKTsKICAgICAgICBwb2xsU3luYygpOwogICAgICB9IGNhdGNoIChlKSB7"
    "IHRvYXN0KGUubWVzc2FnZSwgdHJ1ZSk7IH0KICAgIH0KCiAgICBkb2N1bWVudC5hZGRFdmVudExpc3RlbmVyKCdET01Db250ZW50"
    "TG9hZGVkJywgKCkgPT4gewogICAgICBsZXQgdGhlbWUgPSAnbGlnaHQnOwogICAgICB0cnkgeyB0aGVtZSA9IGxvY2FsU3RvcmFn"
    "ZS5nZXRJdGVtKCdicDNfdGhlbWUnKSB8fCAnbGlnaHQnOyB9IGNhdGNoIHt9CiAgICAgIGFwcGx5VGhlbWUodGhlbWUpOwoKICAg"
    "ICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RoZW1lQnRuJykub25jbGljayA9ICgpID0+IGFwcGx5VGhlbWUoZG9jdW1lbnQu"
    "ZG9jdW1lbnRFbGVtZW50LmNsYXNzTGlzdC5jb250YWlucygnZGFyaycpID8gJ2xpZ2h0JyA6ICdkYXJrJyk7CiAgICAgIGRvY3Vt"
    "ZW50LmdldEVsZW1lbnRCeUlkKCdzeW5jQnRuJykub25jbGljayA9IHRyaWdnZXJGdWxsU3luYzsKICAgICAgZG9jdW1lbnQuZ2V0"
    "RWxlbWVudEJ5SWQoJ3NoYXJpYWhCdG4nKS5vbmNsaWNrID0gKCkgPT4gewogICAgICAgIHNoYXJpYWhPbmx5ID0gIXNoYXJpYWhP"
    "bmx5OwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzaGFyaWFoQnRuJykuY2xhc3NMaXN0LnRvZ2dsZSgnaXMtYWN0"
    "aXZlJywgc2hhcmlhaE9ubHkpOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzaGFyaWFoTGJsJykudGV4dENvbnRl"
    "bnQgPSBzaGFyaWFoT25seSA/ICdTSEFSSUFIJyA6ICdBTEwnOwogICAgICAgIHJlbmRlclNjcmVlbmVyKCk7CiAgICAgICAgaWYg"
    "KGFjdGl2ZVRhYiA9PT0gJ3BvcnRmb2xpbycpIGxvYWRQb3J0Zm9saW8oKTsKICAgICAgfTsKICAgICAgZG9jdW1lbnQucXVlcnlT"
    "ZWxlY3RvckFsbCgnLm5hdi1idG4nKS5mb3JFYWNoKGIgPT4gYi5vbmNsaWNrID0gKCkgPT4gc3dpdGNoVGFiKGIuZGF0YXNldC50"
    "YWIpKTsKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnLmdzZWcnKS5mb3JFYWNoKGIgPT4gYi5vbmNsaWNrID0gKCkg"
    "PT4gewogICAgICAgIGdhdGVGaWx0ZXIgPSBnYXRlRmlsdGVyID09PSBiLmRhdGFzZXQuZ2ZpbHRlciA/ICdBTEwnIDogYi5kYXRh"
    "c2V0LmdmaWx0ZXI7CiAgICAgICAgcmVuZGVyU2NyZWVuZXIoKTsKICAgICAgfSk7CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRC"
    "eUlkKCdjbGVhckdhdGVCdG4nKS5vbmNsaWNrID0gKCkgPT4geyBnYXRlRmlsdGVyID0gJ0FMTCc7IHJlbmRlclNjcmVlbmVyKCk7"
    "IH07CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJy52aWV3LWJ0bicpLmZvckVhY2goYiA9PiBiLm9uY2xpY2sgPSAo"
    "KSA9PiB7IHZpZXdNb2RlID0gYi5kYXRhc2V0LnZpZXc7IHJlbmRlclNjcmVlbmVyKCk7IH0pOwoKICAgICAgY29uc3Qgc0luID0g"
    "ZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3NlYXJjaElucHV0JyksIHNDbHIgPSBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnY2xl"
    "YXJTZWFyY2hCdG4nKTsKICAgICAgc0luLm9uaW5wdXQgPSBlID0+IHsgc2VhcmNoUSA9IGUudGFyZ2V0LnZhbHVlOyBzQ2xyLmNs"
    "YXNzTGlzdC50b2dnbGUoJ2hpZGRlbicsICFzZWFyY2hRKTsgc0Nsci5jbGFzc0xpc3QudG9nZ2xlKCdmbGV4JywgQm9vbGVhbihz"
    "ZWFyY2hRKSk7IHJlbmRlclNjcmVlbmVyKCk7IH07CiAgICAgIHNDbHIub25jbGljayA9ICgpID0+IHsgc2VhcmNoUT0nJzsgc0lu"
    "LnZhbHVlPScnOyBzQ2xyLmNsYXNzTGlzdC5hZGQoJ2hpZGRlbicpOyBzQ2xyLmNsYXNzTGlzdC5yZW1vdmUoJ2ZsZXgnKTsgcmVu"
    "ZGVyU2NyZWVuZXIoKTsgfTsKCiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdkZXRhaWxCZycpLm9uY2xpY2sgPSBjbG9z"
    "ZURldGFpbDsKCiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdtYW51YWxGbGFnRm9ybScpLm9uc3VibWl0ID0gYXN5bmMg"
    "ZSA9PiB7CiAgICAgICAgZS5wcmV2ZW50RGVmYXVsdCgpOwogICAgICAgIHRyeSB7CiAgICAgICAgICBhd2FpdCBhcGkoJy9hcGkv"
    "cmlzay1mbGFncycsIHsKICAgICAgICAgICAgbWV0aG9kOidQT1NUJywgaGVhZGVyczp7J0NvbnRlbnQtVHlwZSc6J2FwcGxpY2F0"
    "aW9uL2pzb24nfSwKICAgICAgICAgICAgYm9keTogSlNPTi5zdHJpbmdpZnkoeyB0aWNrZXI6IGRvY3VtZW50LmdldEVsZW1lbnRC"
    "eUlkKCdyZlRpY2tlcicpLnZhbHVlLCBmbGFnOiBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgncmZUeXBlJykudmFsdWUsIHJlYXNv"
    "bjogZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3JmUmVhc29uJykudmFsdWUsIGV4Y2x1ZGU6IHRydWUgfSksCiAgICAgICAgICB9"
    "KTsKICAgICAgICAgIGUudGFyZ2V0LnJlc2V0KCk7IHRvYXN0KCdDb3VudGVyIGZsYWdnZWQgJiBleGNsdWRlZCcpOyBhd2FpdCBs"
    "b2FkU2NyZWVuZXIoKTsgcmVuZGVyUmlzaygpOwogICAgICAgIH0gY2F0Y2ggKGVycikgeyB0b2FzdChlcnIubWVzc2FnZSwgdHJ1"
    "ZSk7IH0KICAgICAgfTsKCiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdyZWZyZXNoTmV3c0J0bicpLm9uY2xpY2sgPSBh"
    "c3luYyAoKSA9PiB7CiAgICAgICAgdG9hc3QoJ0ZldGNoaW5nIGxpdmUgWWFob28gaGVhZGxpbmVzLi4uJyk7CiAgICAgICAgdHJ5"
    "IHsgY29uc3QgciA9IGF3YWl0IGFwaSgnL2FwaS9uZXdzL3JlZnJlc2gnLCB7IG1ldGhvZDonUE9TVCcgfSk7IHJlbmRlck5ld3NJ"
    "dGVtcyhyLml0ZW1zIHx8IFtdKTsgdG9hc3QoYEZldGNoZWQgJHtyLmNvdW50fSBoZWFkbGluZXNgKTsgfQogICAgICAgIGNhdGNo"
    "IChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9CiAgICAgIH07CgogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJ"
    "ZCgncnVuTGVhcm5CdG4nKS5vbmNsaWNrID0gYXN5bmMgKCkgPT4gewogICAgICAgIHRyeSB7IGF3YWl0IGFwaSgnL2FwaS9sZWFy"
    "bicsIHsgbWV0aG9kOidQT1NUJyB9KTsgdG9hc3QoJ0xlYXJuaW5nIGN5Y2xlIGxvZ2dlZCcpOyBsb2FkTGVhcm5pbmcoKTsgfQog"
    "ICAgICAgIGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9CiAgICAgIH07CiAgICAgIGRvY3VtZW50Lmdl"
    "dEVsZW1lbnRCeUlkKCdyb2xsYmFja0J0bicpLm9uY2xpY2sgPSBhc3luYyAoKSA9PiB7CiAgICAgICAgdHJ5IHsgYXdhaXQgYXBp"
    "KCcvYXBpL2xlYXJuaW5nL3JvbGxiYWNrJywgeyBtZXRob2Q6J1BPU1QnIH0pOyB0b2FzdCgnUm9sbGVkIGJhY2sgdG8gYmFzZWxp"
    "bmUnKTsgbG9hZExlYXJuaW5nKCk7IH0KICAgICAgICBjYXRjaCAoZXJyKSB7IHRvYXN0KGVyci5tZXNzYWdlLCB0cnVlKTsgfQog"
    "ICAgICB9OwoKICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnLnBzdHlsZS1idG4nKS5mb3JFYWNoKGIgPT4gYi5vbmNs"
    "aWNrID0gKCkgPT4geyBwZlN0eWxlID0gYi5kYXRhc2V0LnBzdHlsZTsgbG9hZFBvcnRmb2xpbygpOyB9KTsKICAgICAgZG9jdW1l"
    "bnQuZ2V0RWxlbWVudEJ5SWQoJ3BmQ2FwSW4nKS5vbmNoYW5nZSA9IGUgPT4geyBwZkNhcCA9IE1hdGgubWF4KDEwMDAsIE51bWJl"
    "cihlLnRhcmdldC52YWx1ZSl8fDEwMDAwKTsgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3BmQ2FwU2xpZGUnKS52YWx1ZSA9IE1h"
    "dGgubWluKDEwMDAwMCwgcGZDYXApOyBsb2FkUG9ydGZvbGlvKCk7IH07CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdw"
    "ZkNhcFNsaWRlJykub25pbnB1dCA9IGUgPT4geyBwZkNhcCA9IE51bWJlcihlLnRhcmdldC52YWx1ZSl8fDEwMDAwOyBkb2N1bWVu"
    "dC5nZXRFbGVtZW50QnlJZCgncGZDYXBJbicpLnZhbHVlID0gcGZDYXA7IH07CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlk"
    "KCdwZkNhcFNsaWRlJykub25jaGFuZ2UgPSAoKSA9PiBsb2FkUG9ydGZvbGlvKCk7CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRC"
    "eUlkKCdwZkRlcGxveUJ0bicpLm9uY2xpY2sgPSBhc3luYyAoKSA9PiB7CiAgICAgICAgdHJ5IHsgYXdhaXQgYXBpKCcvYXBpL3Bh"
    "cGVyLXRyYWRlL2RlcGxveScsIHsgbWV0aG9kOidQT1NUJywgaGVhZGVyczp7J0NvbnRlbnQtVHlwZSc6J2FwcGxpY2F0aW9uL2pz"
    "b24nfSwgYm9keTogSlNPTi5zdHJpbmdpZnkoe2NhcGl0YWw6cGZDYXAsIHN0eWxlOnBmU3R5bGUsIHNoYXJpYWg6c2hhcmlhaE9u"
    "bHl9KSB9KTsgdG9hc3QoJ1BhcGVyIHBvcnRmb2xpbyBkZXBsb3llZCB3aXRoIGZlZXMnKTsgbG9hZFBvcnRmb2xpbygpOyB9CiAg"
    "ICAgICAgY2F0Y2ggKGVycikgeyB0b2FzdChlcnIubWVzc2FnZSwgdHJ1ZSk7IH0KICAgICAgfTsKICAgICAgZG9jdW1lbnQuZ2V0"
    "RWxlbWVudEJ5SWQoJ3BmTXRtQnRuJykub25jbGljayA9IGFzeW5jICgpID0+IHsKICAgICAgICB0cnkgeyBhd2FpdCBhcGkoJy9h"
    "cGkvcGFwZXItdHJhZGUvbXRtJywgeyBtZXRob2Q6J1BPU1QnIH0pOyB0b2FzdCgnTWFya2VkIHRvIHJlYWwgWWFob28gcHJpY2Vz"
    "Jyk7IGxvYWRQb3J0Zm9saW8oKTsgfQogICAgICAgIGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9CiAg"
    "ICAgIH07CgogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdTYXZlQnRuJykub25jbGljayA9IGFzeW5jICgpID0+IHsK"
    "ICAgICAgICB0cnkgewogICAgICAgICAgYXdhaXQgYXBpKCcvYXBpL3RlbGVncmFtL2NvbmZpZycsIHsKICAgICAgICAgICAgbWV0"
    "aG9kOidQT1NUJywgaGVhZGVyczp7J0NvbnRlbnQtVHlwZSc6J2FwcGxpY2F0aW9uL2pzb24nfSwKICAgICAgICAgICAgYm9keTog"
    "SlNPTi5zdHJpbmdpZnkoewogICAgICAgICAgICAgIGJvdF90b2tlbjogZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnVG9rZW5J"
    "bicpLnZhbHVlLnRyaW0oKSwKICAgICAgICAgICAgICBjaGF0X2lkOiBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdDaGF0SW4n"
    "KS52YWx1ZS50cmltKCksCiAgICAgICAgICAgICAgZW5hYmxlZDogZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnRW5hYmxlZCcp"
    "LmNoZWNrZWQsCiAgICAgICAgICAgICAgc2xvdHM6IHsgbW9ybmluZzogZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnU2xvdE1v"
    "cm5pbmcnKS5jaGVja2VkLCBtaWRkYXk6IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0Z1Nsb3RNaWRkYXknKS5jaGVja2VkLCBw"
    "b3N0OiBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdTbG90UG9zdCcpLmNoZWNrZWQgfSwKICAgICAgICAgICAgICB0aW1lczog"
    "eyBtb3JuaW5nOiBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdUaW1lTW9ybmluZycpLnZhbHVlLCBtaWRkYXk6IGRvY3VtZW50"
    "LmdldEVsZW1lbnRCeUlkKCd0Z1RpbWVNaWRkYXknKS52YWx1ZSwgcG9zdDogZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnVGlt"
    "ZVBvc3QnKS52YWx1ZSB9LAogICAgICAgICAgICB9KSwKICAgICAgICAgIH0pOwogICAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVu"
    "dEJ5SWQoJ3RnVG9rZW5JbicpLnZhbHVlID0gJyc7IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0Z0NoYXRJbicpLnZhbHVlID0g"
    "Jyc7CiAgICAgICAgICB0b2FzdCgnVGVsZWdyYW0gc2V0dGluZ3Mgc2F2ZWQnKTsgbG9hZFNldHRpbmdzKCk7CiAgICAgICAgfSBj"
    "YXRjaCAoZXJyKSB7IHRvYXN0KGVyci5tZXNzYWdlLCB0cnVlKTsgfQogICAgICB9OwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50"
    "QnlJZCgndGdQcmV2aWV3QnRuJykub25jbGljayA9IGFzeW5jICgpID0+IHsKICAgICAgICBjb25zdCBib3ggPSBkb2N1bWVudC5n"
    "ZXRFbGVtZW50QnlJZCgndGdQcmV2aWV3Qm94Jyk7CiAgICAgICAgdHJ5IHsgY29uc3QgciA9IGF3YWl0IGFwaSgnL2FwaS90ZWxl"
    "Z3JhbS9wcmV2aWV3P3Nsb3Q9bW9ybmluZycpOyBib3gudGV4dENvbnRlbnQgPSByLnRleHQ7IGJveC5jbGFzc0xpc3QucmVtb3Zl"
    "KCdoaWRkZW4nKTsgfQogICAgICAgIGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9CiAgICAgIH07CiAg"
    "ICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0Z1Rlc3RCdG4nKS5vbmNsaWNrID0gYXN5bmMgKCkgPT4gewogICAgICAgIHRy"
    "eSB7CiAgICAgICAgICBjb25zdCByID0gYXdhaXQgYXBpKCcvYXBpL3RlbGVncmFtL3Rlc3QnLCB7IG1ldGhvZDonUE9TVCcsIGhl"
    "YWRlcnM6eydDb250ZW50LVR5cGUnOidhcHBsaWNhdGlvbi9qc29uJ30sIGJvZHk6IEpTT04uc3RyaW5naWZ5KHtib3RfdG9rZW46"
    "ZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnVG9rZW5JbicpLnZhbHVlLnRyaW0oKSwgY2hhdF9pZDpkb2N1bWVudC5nZXRFbGVt"
    "ZW50QnlJZCgndGdDaGF0SW4nKS52YWx1ZS50cmltKCl9KSB9KTsKICAgICAgICAgIHRvYXN0KHIub2sgPyAnVGVzdCBhbGVydCBz"
    "ZW50IScgOiByLmRldGFpbCwgIXIub2spOwogICAgICAgIH0gY2F0Y2ggKGVycikgeyB0b2FzdChlcnIubWVzc2FnZSwgdHJ1ZSk7"
    "IH0KICAgICAgfTsKCiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzdFN5bmNQcmljZXNCdG4nKS5vbmNsaWNrID0gdHJp"
    "Z2dlckZ1bGxTeW5jOwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnc3RTeW5jRnVuZHNCdG4nKS5vbmNsaWNrID0gYXN5"
    "bmMgKCkgPT4gewogICAgICAgIHRyeSB7IGF3YWl0IGFwaSgnL2FwaS9zeW5jL2Z1bmRhbWVudGFscz9saW1pdD0xNSZvbmx5X21p"
    "c3Npbmc9dHJ1ZScsIHsgbWV0aG9kOidQT1NUJyB9KTsgdG9hc3QoJ1N5bmNpbmcgZnVuZGFtZW50YWxzIGJhdGNoICgxNSkuLi4n"
    "KTsgcG9sbFN5bmMoKTsgfQogICAgICAgIGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9CiAgICAgIH07"
    "CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdjc3ZVcGxvYWRJbicpLm9uY2hhbmdlID0gYXN5bmMgZSA9PiB7CiAgICAg"
    "ICAgY29uc3QgZiA9IGUudGFyZ2V0LmZpbGVzWzBdOyBpZiAoIWYpIHJldHVybjsKICAgICAgICBjb25zdCBmZCA9IG5ldyBGb3Jt"
    "RGF0YSgpOyBmZC5hcHBlbmQoJ2ZpbGUnLCBmKTsKICAgICAgICB0cnkgeyBjb25zdCByID0gYXdhaXQgYXBpKCcvYXBpL3VwbG9h"
    "ZC1jc3Y/cmVwbGFjZT1mYWxzZScsIHsgbWV0aG9kOidQT1NUJywgYm9keTogZmQgfSk7IHRvYXN0KGBJbXBvcnRlZCAke3IuY291"
    "bnR9IHJvd3NgKTsgYXdhaXQgbG9hZFNjcmVlbmVyKCk7IH0KICAgICAgICBjYXRjaCAoZXJyKSB7IHRvYXN0KGVyci5tZXNzYWdl"
    "LCB0cnVlKTsgfQogICAgICAgIGUudGFyZ2V0LnZhbHVlID0gJyc7CiAgICAgIH07CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRC"
    "eUlkKCdhZGRTdG9ja0Zvcm0nKS5vbnN1Ym1pdCA9IGFzeW5jIGUgPT4gewogICAgICAgIGUucHJldmVudERlZmF1bHQoKTsKICAg"
    "ICAgICB0cnkgewogICAgICAgICAgYXdhaXQgYXBpKCcvYXBpL3N0b2NrcycsIHsgbWV0aG9kOidQT1NUJywgaGVhZGVyczp7J0Nv"
    "bnRlbnQtVHlwZSc6J2FwcGxpY2F0aW9uL2pzb24nfSwgYm9keTogSlNPTi5zdHJpbmdpZnkoeyB0aWNrZXI6ZG9jdW1lbnQuZ2V0"
    "RWxlbWVudEJ5SWQoJ2FzVGlja2VyJykudmFsdWUsIGNvZGU6ZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2FzQ29kZScpLnZhbHVl"
    "LCBjYXRlZ29yeTpkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYXNDYXQnKS52YWx1ZSwgbmFtZTpkb2N1bWVudC5nZXRFbGVtZW50"
    "QnlJZCgnYXNOYW1lJykudmFsdWUsIHNoYXJpYWg6ZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2FzU2hhcmlhaCcpLmNoZWNrZWQg"
    "fSkgfSk7CiAgICAgICAgICBlLnRhcmdldC5yZXNldCgpOyB0b2FzdCgnQ291bnRlciBhZGRlZCcpOyBsb2FkU2NyZWVuZXIoKTsK"
    "ICAgICAgICB9IGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9CiAgICAgIH07CiAgICAgIGRvY3VtZW50"
    "LmdldEVsZW1lbnRCeUlkKCdyZXNldERiQnRuJykub25jbGljayA9IGFzeW5jICgpID0+IHsKICAgICAgICBpZiAoIWNvbmZpcm0o"
    "J1Jlc2V0IFNRTGl0ZSBkYXRhYmFzZSB0byBjbGVhbiBzZWVkIG1ldGFkYXRhIChyZW1vdmVzIGNhY2hlZCBxdW90ZXMvdHJhZGVz"
    "KT8nKSkgcmV0dXJuOwogICAgICAgIGF3YWl0IGFwaSgnL2FwaS9yZXNldCcsIHsgbWV0aG9kOidQT1NUJyB9KTsgdG9hc3QoJ0Rh"
    "dGFiYXNlIHJlc2V0Jyk7IGF3YWl0IGxvYWRTY3JlZW5lcigpOyBsb2FkU2V0dGluZ3MoKTsKICAgICAgfTsKICAgICAgZG9jdW1l"
    "bnQuZ2V0RWxlbWVudEJ5SWQoJ3NhdmVUaEJ0bicpLm9uY2xpY2sgPSBhc3luYyAoKSA9PiB7CiAgICAgICAgdHJ5IHsKICAgICAg"
    "ICAgIGF3YWl0IGFwaSgnL2FwaS9yaXNrLXRocmVzaG9sZHMnLCB7IG1ldGhvZDonUE9TVCcsIGhlYWRlcnM6eydDb250ZW50LVR5"
    "cGUnOidhcHBsaWNhdGlvbi9qc29uJ30sIGJvZHk6IEpTT04uc3RyaW5naWZ5KHsgbWluX3ByaWNlX3JtOmRvY3VtZW50LmdldEVs"
    "ZW1lbnRCeUlkKCd0aE1pblAnKS52YWx1ZSwgbWluX2FkdHZfcm06ZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RoTWluQWR0dicp"
    "LnZhbHVlLCBtYXhfNTJ3X2RyYXdkb3duX3BjdDpkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGhNYXhEZCcpLnZhbHVlLCBtYXhf"
    "ZGFpbHlfZHJvcF9wY3Q6ZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RoTWF4RHJvcCcpLnZhbHVlLCByc2lfb3ZlcnNvbGRfYmxv"
    "Y2s6ZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RoUnNpTG8nKS52YWx1ZSwgcnNpX292ZXJib3VnaHRfYmxvY2s6ZG9jdW1lbnQu"
    "Z2V0RWxlbWVudEJ5SWQoJ3RoUnNpSGknKS52YWx1ZSB9KSB9KTsKICAgICAgICAgIHRvYXN0KCdSaXNrIHRocmVzaG9sZHMgc2F2"
    "ZWQnKTsgYXdhaXQgbG9hZFNjcmVlbmVyKCk7CiAgICAgICAgfSBjYXRjaCAoZXJyKSB7IHRvYXN0KGVyci5tZXNzYWdlLCB0cnVl"
    "KTsgfQogICAgICB9OwoKICAgICAgbG9hZFNjcmVlbmVyKCk7CiAgICB9KTsKICA8L3NjcmlwdD4KPC9ib2R5Pgo8L2h0bWw+Cg=="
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
    """Yahoo Finance requires 4-digit Bursa Malaysia stock codes (e.g. 1155.KL)."""
    code = str(stock.get("code") or "").strip().upper()
    if code:
        return f"{code}.KL" if not code.endswith(".KL") else code
    tk = str(stock.get("ticker") or "").strip().upper()
    return f"{tk}.KL" if tk and not tk.endswith(".KL") else tk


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


def _persist_price_metrics(ticker: str, metrics: dict[str, Any]) -> None:
    now = now_myt_str()
    with tx(immediate=True) as conn:
        conn.execute(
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
                price_updated_at = ?
            WHERE ticker = ?
            """,
            (
                metrics["price"],
                metrics["change_pct"],
                metrics["high_52w"],
                metrics["low_52w"],
                metrics["drawdown_52w_pct"],
                metrics["ema20"],
                metrics["ema50"],
                metrics["rsi14"],
                metrics["adtv_rm"],
                json.dumps(metrics["spark"]),
                now,
                ticker,
            ),
        )
        # Keep paper positions strictly marked to real Yahoo price (no Math.random ticks!)
        conn.execute(
            "UPDATE paper_positions SET curr_price = ?, updated_at = ? WHERE ticker = ?",
            (metrics["price"], now, ticker),
        )


def sync_single_quote(ticker: str) -> dict[str, Any]:
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    row = query_one("SELECT * FROM stocks WHERE ticker = ?", (tk,))
    if not row:
        return {"ok": False, "detail": f"Ticker {tk} not found."}
    if yf is None:
        return {"ok": False, "detail": "yfinance is not installed on server."}
    sym = ticker_for_yahoo(row)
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
    if yf is None:
        return cur
    try:
        hist = yf.Ticker("^KLSE").history(period="3mo")
        if hist is not None and not getattr(hist, "empty", True) and "Close" in hist:
            closes = [float(x) for x in hist["Close"].dropna().tolist() if float(x) > 0]
            if len(closes) >= 22 and closes[-22] > 0:
                ret30 = round(((closes[-1] - closes[-22]) / closes[-22]) * 100.0, 2)
                cur = {
                    "symbol": "^KLSE",
                    "name": "FBM KLCI",
                    "price": round(closes[-1], 2),
                    "ret30d": ret30,
                    "updated_at": now_myt_str(),
                }
                set_setting("benchmark", cur)
            elif len(closes) >= 2 and closes[0] > 0:
                ret30 = round(((closes[-1] - closes[0]) / closes[0]) * 100.0, 2)
                cur = {
                    "symbol": "^KLSE",
                    "name": "FBM KLCI",
                    "price": round(closes[-1], 2),
                    "ret30d": ret30,
                    "updated_at": now_myt_str(),
                }
                set_setting("benchmark", cur)
    except Exception:
        pass
    return cur


def run_batch_price_sync(batch_size: int = 30) -> dict[str, Any]:
    state = get_setting("sync_state", {"running": False, "cursor": 0, "batch_end": 0, "updated": 0, "total": 0, "last_at": None, "last_error": None})
    stocks = query_all("SELECT * FROM stocks ORDER BY CASE WHEN price IS NULL THEN 0 ELSE 1 END, ticker ASC")
    total = len(stocks)
    if total == 0:
        state["running"] = False
        state["total"] = 0
        set_setting("sync_state", state)
        return state

    state["running"] = True
    state["total"] = total
    state["last_error"] = None
    set_setting("sync_state", state)

    updated = 0
    try:
        start = int(state.get("cursor") or 0) % total
        end = min(total, start + max(5, min(60, int(batch_size))))
        batch = stocks[start:end]

        if yf is not None and len(batch) > 1:
            sym_map = {ticker_for_yahoo(s): s for s in batch if ticker_for_yahoo(s)}
            syms = list(sym_map.keys())
            try:
                df = yf.download(
                    tickers=" ".join(syms),
                    period="1y",
                    group_by="ticker",
                    threads=True,
                    progress=False,
                    auto_adjust=False,
                )
                if df is not None and not getattr(df, "empty", True):
                    if hasattr(df.columns, "levels") and len(df.columns.levels) > 1:
                        lvl0 = set(df.columns.get_level_values(0))
                        for sym, st in sym_map.items():
                            if sym in lvl0:
                                m = extract_history_metrics(df[sym])
                                if m:
                                    _persist_price_metrics(st["ticker"], m)
                                    updated += 1
                    elif len(syms) == 1:
                        m = extract_history_metrics(df)
                        if m:
                            _persist_price_metrics(sym_map[syms[0]]["ticker"], m)
                            updated += 1
            except Exception as e:
                state["last_error"] = f"Batch download error: {str(e)[:120]}"

        # Per-ticker fallback only if batch got 0 updates (gentle delay for rate limits)
        if updated == 0 and yf is not None:
            for st in batch:
                res = sync_single_quote(st["ticker"])
                if res.get("ok"):
                    updated += 1
                time.sleep(0.25)

        sync_klci_benchmark()
        state["updated"] = updated
        state["batch_end"] = end
        state["cursor"] = 0 if end >= total else end
        state["last_at"] = now_myt_str()
    except Exception as e:
        state["last_error"] = str(e)[:180]
    finally:
        state["running"] = False
        set_setting("sync_state", state)
    return state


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

    for sym in candidates:
        tkr = yf.Ticker(sym)
        try:
            ci = tkr.info or {}
            if not isinstance(ci, dict):
                ci = {}
        except Exception:
            ci = {}
        try:
            c_inc = tkr.income_stmt
        except Exception:
            c_inc = None
        try:
            c_bs = tkr.balance_sheet
        except Exception:
            c_bs = None
        try:
            c_cf = tkr.cashflow
        except Exception:
            c_cf = None

        has_fin = any(df is not None and not getattr(df, "empty", True) for df in (c_inc, c_bs, c_cf))
        has_info = bool(ci.get("longBusinessSummary") or ci.get("totalRevenue") or ci.get("returnOnEquity") or ci.get("marketCap"))
        if has_fin or has_info:
            info, inc, bs, cf, used_sym = ci, c_inc, c_bs, c_cf, sym
            break

    if not info and inc is None and bs is None and cf is None:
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
                style_group = ?
            WHERE ticker = ?
            """,
            (pe_real, pb_real, dy_pct, new_fl, new_fh, new_fv_src, style_grp, tk),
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
            "logo": sym.replace(".KL", "")[:2], "bg": bg, "fg": fg,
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


def _run_batch_fundamentals_sync(limit: int = 12, only_missing: bool = True) -> dict[str, Any]:
    if FUND_SYNC_STATE["running"]:
        return FUND_SYNC_STATE
    FUND_SYNC_STATE["running"] = True
    FUND_SYNC_STATE["last_error"] = None
    try:
        if only_missing:
            rows = query_all(
                "SELECT ticker FROM stocks s WHERE NOT EXISTS (SELECT 1 FROM fundamentals f WHERE f.ticker = s.ticker) "
                "ORDER BY CASE WHEN s.price IS NOT NULL THEN 0 ELSE 1 END, s.ticker LIMIT ?",
                (max(1, min(60, int(limit))),),
            )
        else:
            rows = query_all(
                "SELECT ticker FROM stocks ORDER BY CASE WHEN price IS NOT NULL THEN 0 ELSE 1 END, ticker LIMIT ?",
                (max(1, min(60, int(limit))),),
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
            FUND_SYNC_STATE["done"] = done
            time.sleep(0.45)  # Gentle throttle for Yahoo rate limits
        FUND_SYNC_STATE["last_at"] = now_myt_str()
        log_daily_eval_snapshots()
    finally:
        FUND_SYNC_STATE["running"] = False
    return FUND_SYNC_STATE


async def _scheduler_loop() -> None:
    SCHEDULER_STATE["alive"] = True
    try:
        while True:
            try:
                now_dt = now_myt_dt()
                SCHEDULER_STATE["last_tick_myt"] = now_dt.strftime("%Y-%m-%d %H:%M:%S MYT")
                if now_dt.weekday() < 5:  # Monday–Friday MYT
                    mins = now_dt.hour * 60 + now_dt.minute
                    sync_st = get_setting("sync_state", {})
                    # Gentle live price refresh every 10 mins during Bursa market hours (9:00–17:15 MYT)
                    if 540 <= mins <= 1035 and (mins % 10 == 0) and not sync_st.get("running"):
                        await asyncio.to_thread(run_batch_price_sync, 30)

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
                            if slot == "morning" and not get_setting("sync_state", {}).get("running"):
                                await asyncio.to_thread(run_batch_price_sync, 30)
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

    task = asyncio.create_task(_scheduler_loop())
    asyncio.create_task(send_release_alert_once())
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
        "sync": get_setting("sync_state", {}),
        "fund_sync": FUND_SYNC_STATE,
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
        "sync": get_setting("sync_state", {}),
        "fund_sync": FUND_SYNC_STATE,
        "thresholds": get_setting("risk_thresholds", DEFAULT_RISK_THRESHOLDS),
        "volume_persistent": VOLUME_MOUNTED,
    }


# ---------- Sync (Yahoo Finance) ----------

@app.post("/api/sync")
def api_sync(background_tasks: BackgroundTasks, batch_size: int = 30):
    st = get_setting("sync_state", {})
    if st.get("running"):
        return {"ok": True, "status": "running", "sync": st}
    background_tasks.add_task(run_batch_price_sync, max(5, min(60, int(batch_size))))
    return {"ok": True, "status": "started", "sync": st}


@app.get("/api/sync/status")
def api_sync_status():
    return {
        "sync": get_setting("sync_state", {}),
        "fund_sync": FUND_SYNC_STATE,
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
            (tk, code, name, cat, style_grp, sh, str(payload.get("domain") or "").strip(), tk.replace(".KL", "")[:2], bg, fg, fl if fv_src != "none" else None, fh if fv_src != "none" else None, fv_src),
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
                "detail": "External cron disabled by default in v3.0.0 because the internal scheduler owns alerts. Remove any external cron calling /api/cron/alert.",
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
