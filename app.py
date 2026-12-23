"""Bursa Pulse Beta v3.0.4 — Single-file flat deploy (zero static/ folder, SQLite WAL, fail-closed Risk Gate)."""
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

import hmac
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



# ==============================================================================
# SECTION: CONFIG
# ==============================================================================

APP_VERSION = "Beta v3.0.4"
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
    "name": "Bursa Pulse Beta v3.0.4",
    "short_name": "BursaPulse",
    "version": "Beta v3.0.4",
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
    "bGU9MS4wLCB1c2VyLXNjYWxhYmxlPW5vIiAvPgogIDx0aXRsZT5CdXJzYSBQdWxzZSBCZXRhIHYzLjAuNCDigJQgQ2xlYW4gUmlz"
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
    "IGJvcmRlci13aGl0ZS8yNSI+djMuMC40PC9zcGFuPgogICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8cCBpZD0iaGVhZGVyU3Vi"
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
    "QnVyc2EgUHVsc2UgQmV0YSB2My4wLjQ8L2gyPgogICAgICAgICAgICA8cCBjbGFzcz0idGV4dC1bMTAuNXB4XSIgc3R5bGU9ImNv"
    "bG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPk11bHRpLVRpZXIgU3luYyArIExvY2FsIEJyaWRnZSB2My4wLjQg4oCiIFNRTGl0ZSBXQUw8"
    "L3A+CiAgICAgICAgICA8L2Rpdj4KICAgICAgICA8L2Rpdj4KICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGZsZXgtd3JhcCBnYXAt"
    "MS41IHRleHQtWzEwcHhdIj4KICAgICAgICAgIDxzcGFuIGlkPSJzdFZvbFBpbGwiIGNsYXNzPSJwaWxsIiBzdHlsZT0iYmFja2dy"
    "b3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgY29sb3I6IHZhcigtLXN1YnRleHQpOyI+U3RvcmFnZTogLi4uPC9zcGFuPgog"
    "ICAgICAgICAgPHNwYW4gaWQ9InN0U2NoZWRQaWxsIiBjbGFzcz0icGlsbCIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigt"
    "LXN1cmZhY2UtMik7IGNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPlNjaGVkdWxlcjogLi4uPC9zcGFuPgogICAgICAgICAgPHNwYW4g"
    "aWQ9InN0Qm90UGlsbCIgY2xhc3M9InBpbGwiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlLTIpOyBjb2xv"
    "cjogdmFyKC0tc3VidGV4dCk7Ij5Cb3Q6IC4uLjwvc3Bhbj4KICAgICAgICA8L2Rpdj4KICAgICAgICA8cCBpZD0idm9sV2FybiIg"
    "Y2xhc3M9ImhpZGRlbiB0ZXh0LVsxMC41cHhdIHJvdW5kZWQteGwgcHgtMyBweS0yIGZvbnQtc2VtaWJvbGQiIHN0eWxlPSJiYWNr"
    "Z3JvdW5kLWNvbG9yOiB2YXIoLS13YXRjaC1zb2Z0KTsgY29sb3I6IHZhcigtLXdhdGNoLWluayk7Ij4KICAgICAgICAgIFdhcm5p"
    "bmc6IFJhaWx3YXkgVm9sdW1lIGlzIE5PVCBtb3VudGVkIGF0IC9hcHAvZGF0YS4gU2V0dGluZ3MgJmFtcDsgYWxlcnQgY2xhaW1z"
    "IHdpbGwgcmVzZXQgb24gcmVkZXBsb3kgKHJlbGVhc2UgYWxlcnRzIHN1cHByZXNzZWQgdG8gcHJldmVudCBzcGFtKS4KICAgICAg"
    "ICA8L3A+CiAgICAgIDwvZGl2PgoKICAgICAgPCEtLSBJbi1BcHAgVGVsZWdyYW0gQm90IFNldHVwIChOTyBQSU4sIEVuZ2xpc2gt"
    "b25seSwgc2luZ2xlIGNvbnNvbGlkYXRlZCBtb3JuaW5nIGJyaWVmKSAtLT4KICAgICAgPGRpdiBjbGFzcz0iY2FyZCByb3VuZGVk"
    "LVsyMnB4XSBwLTQgc3BhY2UteS0zIj4KICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWJldHdl"
    "ZW4iPgogICAgICAgICAgPGgzIGNsYXNzPSJ0ZXh0LVsxMC41cHhdIGZvbnQtYm9sZCB1cHBlcmNhc2UgdHJhY2tpbmctd2lkZXIi"
    "IHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5UZWxlZ3JhbSBBbGVydHMgKEVuZ2xpc2ggT25seSk8L2gzPgogICAgICAg"
    "ICAgPGxhYmVsIGNsYXNzPSJpbmxpbmUtZmxleCBpdGVtcy1jZW50ZXIgZ2FwLTEuNSB0ZXh0LVsxMC41cHhdIGZvbnQtYm9sZCBj"
    "dXJzb3ItcG9pbnRlciI+CiAgICAgICAgICAgIDxpbnB1dCBpZD0idGdFbmFibGVkIiB0eXBlPSJjaGVja2JveCIgY2xhc3M9ImFj"
    "Y2VudC1bI0Q5MDQxNl0iIC8+IEVuYWJsZWQKICAgICAgICAgIDwvbGFiZWw+CiAgICAgICAgPC9kaXY+CgogICAgICAgIDxkaXYg"
    "Y2xhc3M9InNwYWNlLXktMS41IHRleHQteHMiPgogICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIganVzdGlm"
    "eS1iZXR3ZWVuIHJvdW5kZWQteGwgcHgtMyBweS0yIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsi"
    "PgogICAgICAgICAgICA8bGFiZWwgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGdhcC0yIGN1cnNvci1wb2ludGVyIj4KICAgICAg"
    "ICAgICAgICA8aW5wdXQgaWQ9InRnU2xvdE1vcm5pbmciIHR5cGU9ImNoZWNrYm94IiBjbGFzcz0iYWNjZW50LVsjRDkwNDE2XSIg"
    "Lz4KICAgICAgICAgICAgICA8ZGl2PjxwIGNsYXNzPSJmb250LWJvbGQgbGVhZGluZy10aWdodCI+TW9ybmluZyBCcmllZiAoQ29u"
    "c29saWRhdGVkKTwvcD48cCBjbGFzcz0idGV4dC1bOS41cHhdIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+VG9wIHNh"
    "ZmUgcGlja3MgKyBSaXNrIEdhdGUgc3VtbWFyeSAoMSBtc2cpPC9wPjwvZGl2PgogICAgICAgICAgICA8L2xhYmVsPgogICAgICAg"
    "ICAgICA8aW5wdXQgaWQ9InRnVGltZU1vcm5pbmciIHR5cGU9InRpbWUiIHZhbHVlPSIwODozMCIgY2xhc3M9InJvdW5kZWQtbGcg"
    "cHgtMiBweS0xIHRleHQtWzExcHhdIGZvbnQtbW9uby1udW0gZm9udC1ib2xkIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFy"
    "KC0tc3VyZmFjZSk7IGNvbG9yOiB2YXIoLS10ZXh0KTsgYm9yZGVyOiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsiIC8+CiAgICAg"
    "ICAgICA8L2Rpdj4KICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGp1c3RpZnktYmV0d2VlbiByb3VuZGVk"
    "LXhsIHB4LTMgcHktMiIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UtMik7Ij4KICAgICAgICAgICAgPGxh"
    "YmVsIGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBnYXAtMiBjdXJzb3ItcG9pbnRlciI+CiAgICAgICAgICAgICAgPGlucHV0IGlk"
    "PSJ0Z1Nsb3RNaWRkYXkiIHR5cGU9ImNoZWNrYm94IiBjbGFzcz0iYWNjZW50LVsjRDkwNDE2XSIgLz4KICAgICAgICAgICAgICA8"
    "ZGl2PjxwIGNsYXNzPSJmb250LWJvbGQgbGVhZGluZy10aWdodCI+TWlkZGF5IENoZWNrPC9wPjxwIGNsYXNzPSJ0ZXh0LVs5LjVw"
    "eF0iIHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5PcHRpb25hbCBtaWRkYXkgc25hcHNob3Q8L3A+PC9kaXY+CiAgICAg"
    "ICAgICAgIDwvbGFiZWw+CiAgICAgICAgICAgIDxpbnB1dCBpZD0idGdUaW1lTWlkZGF5IiB0eXBlPSJ0aW1lIiB2YWx1ZT0iMTI6"
    "NDUiIGNsYXNzPSJyb3VuZGVkLWxnIHB4LTIgcHktMSB0ZXh0LVsxMXB4XSBmb250LW1vbm8tbnVtIGZvbnQtYm9sZCIgc3R5bGU9"
    "ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UpOyBjb2xvcjogdmFyKC0tdGV4dCk7IGJvcmRlcjogMXB4IHNvbGlkIHZh"
    "cigtLWJvcmRlcik7IiAvPgogICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBq"
    "dXN0aWZ5LWJldHdlZW4gcm91bmRlZC14bCBweC0zIHB5LTIiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNl"
    "LTIpOyI+CiAgICAgICAgICAgIDxsYWJlbCBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIgZ2FwLTIgY3Vyc29yLXBvaW50ZXIiPgog"
    "ICAgICAgICAgICAgIDxpbnB1dCBpZD0idGdTbG90UG9zdCIgdHlwZT0iY2hlY2tib3giIGNsYXNzPSJhY2NlbnQtWyNEOTA0MTZd"
    "IiAvPgogICAgICAgICAgICAgIDxkaXY+PHAgY2xhc3M9ImZvbnQtYm9sZCBsZWFkaW5nLXRpZ2h0Ij5Qb3N0LU1hcmtldCAmYW1w"
    "OyBTbmFwc2hvdDwvcD48cCBjbGFzcz0idGV4dC1bOS41cHhdIiBzdHlsZT0iY29sb3I6IHZhcigtLXN1YnRleHQpOyI+TG9ncyBk"
    "YWlseSBzbmFwc2hvdCArIHN1bW1hcnk8L3A+PC9kaXY+CiAgICAgICAgICAgIDwvbGFiZWw+CiAgICAgICAgICAgIDxpbnB1dCBp"
    "ZD0idGdUaW1lUG9zdCIgdHlwZT0idGltZSIgdmFsdWU9IjE3OjMwIiBjbGFzcz0icm91bmRlZC1sZyBweC0yIHB5LTEgdGV4dC1b"
    "MTFweF0gZm9udC1tb25vLW51bSBmb250LWJvbGQiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlKTsgY29s"
    "b3I6IHZhcigtLXRleHQpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyIgLz4KICAgICAgICAgIDwvZGl2PgogICAg"
    "ICAgIDwvZGl2PgoKICAgICAgICA8ZGl2IGNsYXNzPSJzcGFjZS15LTIiPgogICAgICAgICAgPGlucHV0IGlkPSJ0Z1Rva2VuSW4i"
    "IHR5cGU9InBhc3N3b3JkIiBhdXRvY29tcGxldGU9Im9mZiIgcGxhY2Vob2xkZXI9IkJvdCBUb2tlbiBmcm9tIEBCb3RGYXRoZXIg"
    "KGxlYXZlIGJsYW5rIHRvIGtlZXApIiBjbGFzcz0idy1mdWxsIHJvdW5kZWQteGwgcHgtMyBweS0yIHRleHQteHMgZm9udC1tb25v"
    "LW51bSIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UtMik7IGNvbG9yOiB2YXIoLS10ZXh0KTsgYm9yZGVy"
    "OiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsiIC8+CiAgICAgICAgICA8aW5wdXQgaWQ9InRnQ2hhdEluIiB0eXBlPSJ0ZXh0IiBh"
    "dXRvY29tcGxldGU9Im9mZiIgcGxhY2Vob2xkZXI9IkNoYXQgSUQgKGUuZy4gMTIzNDU2Nzg5IG9yIC0xMDAuLi4pIiBjbGFzcz0i"
    "dy1mdWxsIHJvdW5kZWQteGwgcHgtMyBweS0yIHRleHQteHMgZm9udC1tb25vLW51bSIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6"
    "IHZhcigtLXN1cmZhY2UtMik7IGNvbG9yOiB2YXIoLS10ZXh0KTsgYm9yZGVyOiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsiIC8+"
    "CiAgICAgICAgPC9kaXY+CiAgICAgICAgPGRpdiBjbGFzcz0iZ3JpZCBncmlkLWNvbHMtMyBnYXAtMS41Ij4KICAgICAgICAgIDxi"
    "dXR0b24gaWQ9InRnU2F2ZUJ0biIgdHlwZT0iYnV0dG9uIiBjbGFzcz0icHktMiByb3VuZGVkLXhsIHRleHQtWzExcHhdIGZvbnQt"
    "Ym9sZCB0ZXh0LXdoaXRlIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogIzFDMTkxNzsiPlNhdmU8L2J1dHRvbj4KICAgICAgICAg"
    "IDxidXR0b24gaWQ9InRnUHJldmlld0J0biIgdHlwZT0iYnV0dG9uIiBjbGFzcz0icHktMiByb3VuZGVkLXhsIHRleHQtWzExcHhd"
    "IGZvbnQtYm9sZCIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UtMik7IGJvcmRlcjogMXB4IHNvbGlkIHZh"
    "cigtLWJvcmRlcik7Ij5QcmV2aWV3PC9idXR0b24+CiAgICAgICAgICA8YnV0dG9uIGlkPSJ0Z1Rlc3RCdG4iIHR5cGU9ImJ1dHRv"
    "biIgY2xhc3M9InB5LTIgcm91bmRlZC14bCB0ZXh0LVsxMXB4XSBmb250LWJvbGQgdGV4dC13aGl0ZSIgc3R5bGU9ImJhY2tncm91"
    "bmQtY29sb3I6ICNEOTA0MTY7Ij5UZXN0PC9idXR0b24+CiAgICAgICAgPC9kaXY+CiAgICAgICAgPHByZSBpZD0idGdQcmV2aWV3"
    "Qm94IiBjbGFzcz0iaGlkZGVuIHJvdW5kZWQteGwgcC0zIHRleHQtWzEwcHhdIGZvbnQtbW9uby1udW0gd2hpdGVzcGFjZS1wcmUt"
    "d3JhcCBvdmVyZmxvdy14LWF1dG8iIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlLTIpOyBib3JkZXI6IDFw"
    "eCBzb2xpZCB2YXIoLS1ib3JkZXIpOyI+PC9wcmU+CiAgICAgICAgPGRpdiBpZD0idGdDbGFpbXNCb3giIGNsYXNzPSJzcGFjZS15"
    "LTEgdGV4dC1bOS41cHhdIGZvbnQtbW9uby1udW0iIHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij48L2Rpdj4KICAgICAg"
    "PC9kaXY+CgogICAgICA8IS0tIERhdGEgQWN0aW9ucyAtLT4KICAgICAgPGRpdiBjbGFzcz0iY2FyZCByb3VuZGVkLVsyMnB4XSBw"
    "LTQgc3BhY2UteS0yIj4KICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWJldHdlZW4iPgogICAg"
    "ICAgICAgPGgzIGNsYXNzPSJ0ZXh0LVsxMC41cHhdIGZvbnQtYm9sZCB1cHBlcmNhc2UgdHJhY2tpbmctd2lkZXIiIHN0eWxlPSJj"
    "b2xvcjogdmFyKC0tc3VidGV4dCk7Ij5EYXRhIFN5bmMgJmFtcDsgVW5pdmVyc2U8L2gzPgogICAgICAgICAgPGxhYmVsIGNsYXNz"
    "PSJpbmxpbmUtZmxleCBpdGVtcy1jZW50ZXIgZ2FwLTEuNSB0ZXh0LVsxMHB4XSBmb250LWJvbGQgY3Vyc29yLXBvaW50ZXIiPgog"
    "ICAgICAgICAgICA8aW5wdXQgaWQ9ImF1dG9TeW5jQ2hrIiB0eXBlPSJjaGVja2JveCIgY2hlY2tlZCBjbGFzcz0iYWNjZW50LVsj"
    "RDkwNDE2XSIgLz4gQXV0by1TeW5jCiAgICAgICAgICA8L2xhYmVsPgogICAgICAgIDwvZGl2PgogICAgICAgIDxkaXYgaWQ9InN5"
    "bmNEaWFnQm94IiBjbGFzcz0icm91bmRlZC14bCBweC0yLjUgcHktMiB0ZXh0LVsxMHB4XSBmb250LW1vbm8tbnVtIHNwYWNlLXkt"
    "MC41IiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgY29sb3I6IHZhcigtLXN1YnRleHQpOyI+Q2hl"
    "Y2tpbmcgYXV0by1zeW5jIHF1ZXVlLi4uPC9kaXY+CiAgICAgICAgPGRpdiBjbGFzcz0iZ3JpZCBncmlkLWNvbHMtMiBnYXAtMiI+"
    "CiAgICAgICAgICA8YnV0dG9uIGlkPSJzdFN5bmNQcmljZXNCdG4iIHR5cGU9ImJ1dHRvbiIgY2xhc3M9InB5LTIuNSByb3VuZGVk"
    "LXhsIHRleHQtWzExcHhdIGZvbnQtYm9sZCB0ZXh0LXdoaXRlIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogI0Q5MDQxNjsiPlN5"
    "bmMgTGl2ZSBQcmljZXM8L2J1dHRvbj4KICAgICAgICAgIDxidXR0b24gaWQ9InN0U3luY0Z1bmRzQnRuIiB0eXBlPSJidXR0b24i"
    "IGNsYXNzPSJweS0yLjUgcm91bmRlZC14bCB0ZXh0LVsxMXB4XSBmb250LWJvbGQiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2"
    "YXIoLS1vay1zb2Z0KTsgY29sb3I6IHZhcigtLW9rLWluayk7Ij5TeW5jIEZ1bmRhbWVudGFsczwvYnV0dG9uPgogICAgICAgIDwv"
    "ZGl2PgogICAgICAgIDxkaXYgY2xhc3M9ImdyaWQgZ3JpZC1jb2xzLTIgZ2FwLTIiPgogICAgICAgICAgPGJ1dHRvbiBpZD0ic3RS"
    "ZXRyeUZhaWxlZEJ0biIgdHlwZT0iYnV0dG9uIiBjbGFzcz0icHktMiByb3VuZGVkLXhsIHRleHQtWzEwLjVweF0gZm9udC1ib2xk"
    "IiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0td2F0Y2gtc29mdCk7IGNvbG9yOiB2YXIoLS13YXRjaC1pbmspOyI+UmV0"
    "cnkgQ29vbGRvd248L2J1dHRvbj4KICAgICAgICAgIDxidXR0b24gaWQ9InN0UHJvYmVCdG4iIHR5cGU9ImJ1dHRvbiIgY2xhc3M9"
    "InB5LTIgcm91bmRlZC14bCB0ZXh0LVsxMC41cHhdIGZvbnQtYm9sZCIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1"
    "cmZhY2UtMik7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7Ij5Qcm9iZSAwMDAxLktMPC9idXR0b24+CiAgICAgICAg"
    "PC9kaXY+CiAgICAgICAgPHByZSBpZD0ic3RQcm9iZUJveCIgY2xhc3M9ImhpZGRlbiByb3VuZGVkLXhsIHAtMi41IHRleHQtWzku"
    "NXB4XSBmb250LW1vbm8tbnVtIHdoaXRlc3BhY2UtcHJlLXdyYXAgb3ZlcmZsb3cteC1hdXRvIiBzdHlsZT0iYmFja2dyb3VuZC1j"
    "b2xvcjogdmFyKC0tc3VyZmFjZS0yKTsgYm9yZGVyOiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsgY29sb3I6IHZhcigtLXN1YnRl"
    "eHQpOyI+PC9wcmU+CiAgICAgICAgPGRpdiBjbGFzcz0icm91bmRlZC14bCBwLTIuNSBzcGFjZS15LTIiIHN0eWxlPSJiYWNrZ3Jv"
    "dW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlLTIpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyI+CiAgICAgICAgICA8"
    "ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWJldHdlZW4gZ2FwLTIiPgogICAgICAgICAgICA8c3BhbiBjbGFz"
    "cz0idGV4dC1bOS41cHhdIGZvbnQtYm9sZCB1cHBlcmNhc2UgdHJhY2tpbmctd2lkZXIiIHN0eWxlPSJjb2xvcjogdmFyKC0tc3Vi"
    "dGV4dCk7Ij5Mb2NhbCBQdXNoIEJyaWRnZSAoQnlwYXNzIElQIEJsb2NrKTwvc3Bhbj4KICAgICAgICAgICAgPHNwYW4gaWQ9ImJy"
    "aWRnZVNyY0JhZGdlIiBjbGFzcz0idGV4dC1bOXB4XSBmb250LW1vbm8tbnVtIGZvbnQtYm9sZCIgc3R5bGU9ImNvbG9yOiB2YXIo"
    "LS1vay1pbmspOyI+S0VZIFJFQURZPC9zcGFuPgogICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8cCBjbGFzcz0idGV4dC1bOS41"
    "cHhdIGxlYWRpbmctc251ZyIgc3R5bGU9ImNvbG9yOiB2YXIoLS1zdWJ0ZXh0KTsiPklmIFJhaWx3YXkgSVAgaGl0cyBZYWhvbyA0"
    "MjkvNDAzLCBydW4gPHNwYW4gY2xhc3M9ImZvbnQtbW9uby1udW0gZm9udC1ib2xkIj5sb2NhbF9zeW5jLnB5PC9zcGFuPiBmcm9t"
    "IHlvdXIgUEMgKGhvbWUgSVAgb3IgTW9vbW9vIE9wZW5EKS48L3A+CiAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNl"
    "bnRlciBnYXAtMS41Ij4KICAgICAgICAgICAgPGlucHV0IGlkPSJicmlkZ2VLZXlJbiIgdHlwZT0idGV4dCIgcmVhZG9ubHkgdmFs"
    "dWU9IuKAouKAouKAouKAouKAouKAouKAouKAoiIgY2xhc3M9ImZsZXgtMSBtaW4tdy0wIHJvdW5kZWQtbGcgcHgtMiBweS0xIHRl"
    "eHQtWzEwcHhdIGZvbnQtbW9uby1udW0iIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlKTsgY29sb3I6IHZh"
    "cigtLXRleHQpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyIgLz4KICAgICAgICAgICAgPGJ1dHRvbiBpZD0iYnJp"
    "ZGdlUmV2ZWFsQnRuIiB0eXBlPSJidXR0b24iIGNsYXNzPSJweC0yIHB5LTEgcm91bmRlZC1sZyB0ZXh0LVs5LjVweF0gZm9udC1i"
    "b2xkIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogdmFyKC0tc3VyZmFjZSk7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRl"
    "cik7Ij5TaG93PC9idXR0b24+CiAgICAgICAgICAgIDxidXR0b24gaWQ9ImJyaWRnZUNvcHlCdG4iIHR5cGU9ImJ1dHRvbiIgY2xh"
    "c3M9InB4LTIgcHktMSByb3VuZGVkLWxnIHRleHQtWzkuNXB4XSBmb250LWJvbGQgdGV4dC13aGl0ZSIgc3R5bGU9ImJhY2tncm91"
    "bmQtY29sb3I6ICMxQzE5MTc7Ij5Db3B5PC9idXR0b24+CiAgICAgICAgICAgIDxidXR0b24gaWQ9ImJyaWRnZVJvdGF0ZUJ0biIg"
    "dHlwZT0iYnV0dG9uIiBjbGFzcz0icHgtMiBweS0xIHJvdW5kZWQtbGcgdGV4dC1bOS41cHhdIGZvbnQtYm9sZCIgc3R5bGU9ImJh"
    "Y2tncm91bmQtY29sb3I6IHZhcigtLWJsay1zb2Z0KTsgY29sb3I6IHZhcigtLWJsay1pbmspOyI+TmV3PC9idXR0b24+CiAgICAg"
    "ICAgICA8L2Rpdj4KICAgICAgICAgIDxwcmUgaWQ9ImJyaWRnZUNtZEJveCIgY2xhc3M9InJvdW5kZWQtbGcgcC0yIHRleHQtWzlw"
    "eF0gZm9udC1tb25vLW51bSB3aGl0ZXNwYWNlLXByZS13cmFwIG92ZXJmbG93LXgtYXV0byIgc3R5bGU9ImJhY2tncm91bmQtY29s"
    "b3I6IHZhcigtLXN1cmZhY2UpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyBjb2xvcjogdmFyKC0tc3VidGV4dCk7"
    "Ij48L3ByZT4KICAgICAgICAgIDxkaXYgY2xhc3M9ImdyaWQgZ3JpZC1jb2xzLTIgZ2FwLTEuNSI+CiAgICAgICAgICAgIDxidXR0"
    "b24gaWQ9ImJyaWRnZUNvcHlZYWhvb0J0biIgdHlwZT0iYnV0dG9uIiBjbGFzcz0icHktMS41IHJvdW5kZWQtbGcgdGV4dC1bOS41"
    "cHhdIGZvbnQtYm9sZCIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UpOyBib3JkZXI6IDFweCBzb2xpZCB2"
    "YXIoLS1ib3JkZXIpOyI+Q29weSBZYWhvbyBDbWQ8L2J1dHRvbj4KICAgICAgICAgICAgPGJ1dHRvbiBpZD0iYnJpZGdlQ29weU1v"
    "b21vb0J0biIgdHlwZT0iYnV0dG9uIiBjbGFzcz0icHktMS41IHJvdW5kZWQtbGcgdGV4dC1bOS41cHhdIGZvbnQtYm9sZCIgc3R5"
    "bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyI+Q29w"
    "eSBNb29tb28gQ21kPC9idXR0b24+CiAgICAgICAgICA8L2Rpdj4KICAgICAgICA8L2Rpdj4KICAgICAgICA8bGFiZWwgY2xhc3M9"
    "InctZnVsbCBweS0yLjUgcHgtMyByb3VuZGVkLXhsIHRleHQtWzExcHhdIGZvbnQtYm9sZCBmbGV4IGl0ZW1zLWNlbnRlciBqdXN0"
    "aWZ5LWJldHdlZW4gY3Vyc29yLXBvaW50ZXIiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNlLTIpOyBib3Jk"
    "ZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyI+CiAgICAgICAgICA8c3Bhbj5VcGxvYWQgQnVyc2EgQ1NWIChtZXRhZGF0YSAv"
    "IEZWIC8gb3B0aW9uYWwgcHJpY2VzKTwvc3Bhbj4KICAgICAgICAgIDxzcGFuIHN0eWxlPSJjb2xvcjogdmFyKC0tYnJhbmQpOyI+"
    "Q2hvb3NlPC9zcGFuPgogICAgICAgICAgPGlucHV0IGlkPSJjc3ZVcGxvYWRJbiIgdHlwZT0iZmlsZSIgYWNjZXB0PSIuY3N2LHRl"
    "eHQvY3N2IiBjbGFzcz0iaGlkZGVuIiAvPgogICAgICAgIDwvbGFiZWw+CiAgICAgICAgPGZvcm0gaWQ9ImFkZFN0b2NrRm9ybSIg"
    "Y2xhc3M9InJvdW5kZWQteGwgcC0yLjUgc3BhY2UteS0xLjUiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJmYWNl"
    "LTIpOyI+CiAgICAgICAgICA8cCBjbGFzcz0idGV4dC1bOS41cHhdIGZvbnQtYm9sZCB1cHBlcmNhc2UiIHN0eWxlPSJjb2xvcjog"
    "dmFyKC0tc3VidGV4dCk7Ij5BZGQgQ3VzdG9tIEJ1cnNhIENvdW50ZXI8L3A+CiAgICAgICAgICA8ZGl2IGNsYXNzPSJncmlkIGdy"
    "aWQtY29scy0zIGdhcC0xLjUiPgogICAgICAgICAgICA8aW5wdXQgaWQ9ImFzVGlja2VyIiByZXF1aXJlZCBwbGFjZWhvbGRlcj0i"
    "QUVPTi5LTCIgY2xhc3M9InJvdW5kZWQtbGcgcHgtMiBweS0xLjUgdGV4dC1bMTFweF0gZm9udC1tb25vLW51bSIgc3R5bGU9ImJh"
    "Y2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UpOyBjb2xvcjogdmFyKC0tdGV4dCk7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigt"
    "LWJvcmRlcik7IiAvPgogICAgICAgICAgICA8aW5wdXQgaWQ9ImFzQ29kZSIgcGxhY2Vob2xkZXI9IjY1OTkiIGNsYXNzPSJyb3Vu"
    "ZGVkLWxnIHB4LTIgcHktMS41IHRleHQtWzExcHhdIGZvbnQtbW9uby1udW0iIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIo"
    "LS1zdXJmYWNlKTsgY29sb3I6IHZhcigtLXRleHQpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyIgLz4KICAgICAg"
    "ICAgICAgPHNlbGVjdCBpZD0iYXNDYXQiIGNsYXNzPSJyb3VuZGVkLWxnIHB4LTEuNSBweS0xLjUgdGV4dC1bMTFweF0gZm9udC1z"
    "ZW1pYm9sZCIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UpOyBjb2xvcjogdmFyKC0tdGV4dCk7IGJvcmRl"
    "cjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7Ij4KICAgICAgICAgICAgICA8b3B0aW9uPkJhbmtpbmc8L29wdGlvbj48b3B0aW9u"
    "PlV0aWxpdGllczwvb3B0aW9uPjxvcHRpb24+VGVsY288L29wdGlvbj48b3B0aW9uPlRlY2g8L29wdGlvbj48b3B0aW9uPkNvbnN0"
    "cnVjdGlvbjwvb3B0aW9uPjxvcHRpb24+SGVhbHRoY2FyZTwvb3B0aW9uPjxvcHRpb24+UGxhbnRhdGlvbjwvb3B0aW9uPjxvcHRp"
    "b24+RW5lcmd5PC9vcHRpb24+PG9wdGlvbj5Db25zdW1lcjwvb3B0aW9uPjxvcHRpb24+SW5kdXN0cmlhbDwvb3B0aW9uPjxvcHRp"
    "b24+UkVJVDwvb3B0aW9uPjxvcHRpb24+RVRGPC9vcHRpb24+CiAgICAgICAgICAgIDwvc2VsZWN0PgogICAgICAgICAgPC9kaXY+"
    "CiAgICAgICAgICA8ZGl2IGNsYXNzPSJncmlkIGdyaWQtY29scy0zIGdhcC0xLjUiPgogICAgICAgICAgICA8aW5wdXQgaWQ9ImFz"
    "TmFtZSIgcmVxdWlyZWQgcGxhY2Vob2xkZXI9IkNvbXBhbnkgTmFtZSIgY2xhc3M9ImNvbC1zcGFuLTIgcm91bmRlZC1sZyBweC0y"
    "IHB5LTEuNSB0ZXh0LVsxMXB4XSIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6IHZhcigtLXN1cmZhY2UpOyBjb2xvcjogdmFyKC0t"
    "dGV4dCk7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7IiAvPgogICAgICAgICAgICA8bGFiZWwgY2xhc3M9ImZsZXgg"
    "aXRlbXMtY2VudGVyIGp1c3RpZnktY2VudGVyIGdhcC0xIHRleHQtWzEwcHhdIGZvbnQtYm9sZCI+PGlucHV0IGlkPSJhc1NoYXJp"
    "YWgiIHR5cGU9ImNoZWNrYm94IiBjaGVja2VkIGNsYXNzPSJhY2NlbnQtZW1lcmFsZC02MDAiIC8+IFNoYXJpYWg8L2xhYmVsPgog"
    "ICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8YnV0dG9uIHR5cGU9InN1Ym1pdCIgY2xhc3M9InctZnVsbCBweS0xLjUgcm91bmRl"
    "ZC1sZyB0ZXh0LVsxMXB4XSBmb250LWJvbGQgdGV4dC13aGl0ZSIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6ICMxQzE5MTc7Ij5B"
    "ZGQgQ291bnRlcjwvYnV0dG9uPgogICAgICAgIDwvZm9ybT4KICAgICAgICA8YnV0dG9uIGlkPSJyZXNldERiQnRuIiB0eXBlPSJi"
    "dXR0b24iIGNsYXNzPSJ3LWZ1bGwgcHktMiByb3VuZGVkLXhsIHRleHQtWzExcHhdIGZvbnQtYm9sZCIgc3R5bGU9ImJhY2tncm91"
    "bmQtY29sb3I6IHZhcigtLWJsay1zb2Z0KTsgY29sb3I6IHZhcigtLWJsay1pbmspOyI+UmVzZXQgRGF0YWJhc2UgdG8gQ2xlYW4g"
    "U2VlZDwvYnV0dG9uPgogICAgICA8L2Rpdj4KCiAgICAgIDwhLS0gRWRpdGFibGUgUmlzayBUaHJlc2hvbGRzIC0tPgogICAgICA8"
    "ZGl2IGNsYXNzPSJjYXJkIHJvdW5kZWQtWzIycHhdIHAtNCBzcGFjZS15LTIuNSI+CiAgICAgICAgPGgzIGNsYXNzPSJ0ZXh0LVsx"
    "MC41cHhdIGZvbnQtYm9sZCB1cHBlcmNhc2UgdHJhY2tpbmctd2lkZXIiIHN0eWxlPSJjb2xvcjogdmFyKC0tc3VidGV4dCk7Ij5S"
    "aXNrIEdhdGUgVGhyZXNob2xkczwvaDM+CiAgICAgICAgPGRpdiBjbGFzcz0iZ3JpZCBncmlkLWNvbHMtMiBnYXAtMiB0ZXh0LVsx"
    "MC41cHhdIj4KICAgICAgICAgIDxsYWJlbCBjbGFzcz0ic3BhY2UteS0wLjUiPjxzcGFuIHN0eWxlPSJjb2xvcjogdmFyKC0tc3Vi"
    "dGV4dCk7Ij5NaW4gUHJpY2UgKFJNKTwvc3Bhbj48aW5wdXQgaWQ9InRoTWluUCIgdHlwZT0ibnVtYmVyIiBzdGVwPSIwLjA1IiBj"
    "bGFzcz0idy1mdWxsIHJvdW5kZWQtbGcgcHgtMiBweS0xLjUgZm9udC1tb25vLW51bSIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6"
    "IHZhcigtLXN1cmZhY2UtMik7IGNvbG9yOiB2YXIoLS10ZXh0KTsgYm9yZGVyOiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsiIC8+"
    "PC9sYWJlbD4KICAgICAgICAgIDxsYWJlbCBjbGFzcz0ic3BhY2UteS0wLjUiPjxzcGFuIHN0eWxlPSJjb2xvcjogdmFyKC0tc3Vi"
    "dGV4dCk7Ij5NaW4gQURUViAoUk0pPC9zcGFuPjxpbnB1dCBpZD0idGhNaW5BZHR2IiB0eXBlPSJudW1iZXIiIHN0ZXA9IjUwMDAw"
    "IiBjbGFzcz0idy1mdWxsIHJvdW5kZWQtbGcgcHgtMiBweS0xLjUgZm9udC1tb25vLW51bSIgc3R5bGU9ImJhY2tncm91bmQtY29s"
    "b3I6IHZhcigtLXN1cmZhY2UtMik7IGNvbG9yOiB2YXIoLS10ZXh0KTsgYm9yZGVyOiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsi"
    "IC8+PC9sYWJlbD4KICAgICAgICAgIDxsYWJlbCBjbGFzcz0ic3BhY2UteS0wLjUiPjxzcGFuIHN0eWxlPSJjb2xvcjogdmFyKC0t"
    "c3VidGV4dCk7Ij5NYXggNTJXIEREICglKTwvc3Bhbj48aW5wdXQgaWQ9InRoTWF4RGQiIHR5cGU9Im51bWJlciIgc3RlcD0iMSIg"
    "Y2xhc3M9InctZnVsbCByb3VuZGVkLWxnIHB4LTIgcHktMS41IGZvbnQtbW9uby1udW0iIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9y"
    "OiB2YXIoLS1zdXJmYWNlLTIpOyBjb2xvcjogdmFyKC0tdGV4dCk7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7IiAv"
    "PjwvbGFiZWw+CiAgICAgICAgICA8bGFiZWwgY2xhc3M9InNwYWNlLXktMC41Ij48c3BhbiBzdHlsZT0iY29sb3I6IHZhcigtLXN1"
    "YnRleHQpOyI+TWF4IDFEIERyb3AgKCUpPC9zcGFuPjxpbnB1dCBpZD0idGhNYXhEcm9wIiB0eXBlPSJudW1iZXIiIHN0ZXA9IjAu"
    "NSIgY2xhc3M9InctZnVsbCByb3VuZGVkLWxnIHB4LTIgcHktMS41IGZvbnQtbW9uby1udW0iIHN0eWxlPSJiYWNrZ3JvdW5kLWNv"
    "bG9yOiB2YXIoLS1zdXJmYWNlLTIpOyBjb2xvcjogdmFyKC0tdGV4dCk7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7"
    "IiAvPjwvbGFiZWw+CiAgICAgICAgICA8bGFiZWwgY2xhc3M9InNwYWNlLXktMC41Ij48c3BhbiBzdHlsZT0iY29sb3I6IHZhcigt"
    "LXN1YnRleHQpOyI+UlNJIEJsb2NrIExvdzwvc3Bhbj48aW5wdXQgaWQ9InRoUnNpTG8iIHR5cGU9Im51bWJlciIgc3RlcD0iMSIg"
    "Y2xhc3M9InctZnVsbCByb3VuZGVkLWxnIHB4LTIgcHktMS41IGZvbnQtbW9uby1udW0iIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9y"
    "OiB2YXIoLS1zdXJmYWNlLTIpOyBjb2xvcjogdmFyKC0tdGV4dCk7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7IiAv"
    "PjwvbGFiZWw+CiAgICAgICAgICA8bGFiZWwgY2xhc3M9InNwYWNlLXktMC41Ij48c3BhbiBzdHlsZT0iY29sb3I6IHZhcigtLXN1"
    "YnRleHQpOyI+UlNJIEJsb2NrIEhpZ2g8L3NwYW4+PGlucHV0IGlkPSJ0aFJzaUhpIiB0eXBlPSJudW1iZXIiIHN0ZXA9IjEiIGNs"
    "YXNzPSJ3LWZ1bGwgcm91bmRlZC1sZyBweC0yIHB5LTEuNSBmb250LW1vbm8tbnVtIiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjog"
    "dmFyKC0tc3VyZmFjZS0yKTsgY29sb3I6IHZhcigtLXRleHQpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyIgLz48"
    "L2xhYmVsPgogICAgICAgIDwvZGl2PgogICAgICAgIDxidXR0b24gaWQ9InNhdmVUaEJ0biIgdHlwZT0iYnV0dG9uIiBjbGFzcz0i"
    "dy1mdWxsIHB5LTIgcm91bmRlZC14bCB0ZXh0LVsxMXB4XSBmb250LWJvbGQgdGV4dC13aGl0ZSIgc3R5bGU9ImJhY2tncm91bmQt"
    "Y29sb3I6ICMxQzE5MTc7Ij5TYXZlIFRocmVzaG9sZHM8L2J1dHRvbj4KICAgICAgPC9kaXY+CiAgICA8L3NlY3Rpb24+CiAgPC9k"
    "aXY+CgogIDwhLS0gQk9UVE9NIEZMT0FUSU5HIFBJTEwgRE9DSyAtLT4KICA8ZGl2IGNsYXNzPSJmaXhlZCBib3R0b20tNCBsZWZ0"
    "LTEvMiAtdHJhbnNsYXRlLXgtMS8yIHotNDAgdy1bY2FsYygxMDAlLTIwcHgpXSBtYXgtdy1bNDY0cHhdIGZsZXggaXRlbXMtY2Vu"
    "dGVyIGdhcC0xLjUiPgogICAgPG5hdiBjbGFzcz0iZG9jayBmbGV4LTEgcm91bmRlZC1mdWxsIGgtWzU4cHhdIHAtWzVweF0gZ3Jp"
    "ZCBncmlkLWNvbHMtNSBpdGVtcy1jZW50ZXIgcmVsYXRpdmUiPgogICAgICA8ZGl2IGlkPSJuYXZTbGlkZXIiIGNsYXNzPSJuYXYt"
    "c2xpZGVyIj48L2Rpdj4KICAgICAgPGJ1dHRvbiB0eXBlPSJidXR0b24iIGRhdGEtdGFiPSJzY3JlZW5lciIgY2xhc3M9Im5hdi1i"
    "dG4gaXMtYWN0aXZlIGgtZnVsbCByb3VuZGVkLWZ1bGwgZmxleCBmbGV4LWNvbCBpdGVtcy1jZW50ZXIganVzdGlmeS1jZW50ZXIg"
    "Z2FwLTAuNSI+CiAgICAgICAgPHN2ZyBjbGFzcz0idy1bMTdweF0gaC1bMTdweF0iIHZpZXdCb3g9IjAgMCAyNCAyNCIgZmlsbD0i"
    "bm9uZSIgc3Ryb2tlPSJjdXJyZW50Q29sb3IiIHN0cm9rZS13aWR0aD0iMiI+PGNpcmNsZSBjeD0iMTIiIGN5PSIxMiIgcj0iOSIv"
    "PjxwYXRoIGQ9Ik0xMiAxMiAxNiA4Ii8+PC9zdmc+CiAgICAgICAgPHNwYW4gY2xhc3M9InRleHQtWzguNXB4XSBmb250LWJvbGQi"
    "PlNjcmVlbmVyPC9zcGFuPgogICAgICA8L2J1dHRvbj4KICAgICAgPGJ1dHRvbiB0eXBlPSJidXR0b24iIGRhdGEtdGFiPSJyaXNr"
    "IiBjbGFzcz0ibmF2LWJ0biBoLWZ1bGwgcm91bmRlZC1mdWxsIGZsZXggZmxleC1jb2wgaXRlbXMtY2VudGVyIGp1c3RpZnktY2Vu"
    "dGVyIGdhcC0wLjUiPgogICAgICAgIDxzdmcgY2xhc3M9InctWzE3cHhdIGgtWzE3cHhdIiB2aWV3Qm94PSIwIDAgMjQgMjQiIGZp"
    "bGw9Im5vbmUiIHN0cm9rZT0iY3VycmVudENvbG9yIiBzdHJva2Utd2lkdGg9IjIiPjxwYXRoIGQ9Ik0xMiA5djRNMTIgMTdoLjAx"
    "Ii8+PHBhdGggZD0iTTEwLjMgMy45IDEuOCAxOGEyIDIgMCAwIDAgMS43IDNoMTdhMiAyIDAgMCAwIDEuNy0zTDEzLjcgMy45YTIg"
    "MiAwIDAgMC0zLjQgMFoiLz48L3N2Zz4KICAgICAgICA8c3BhbiBjbGFzcz0idGV4dC1bOC41cHhdIGZvbnQtYm9sZCI+Umlzazwv"
    "c3Bhbj4KICAgICAgPC9idXR0b24+CiAgICAgIDxidXR0b24gdHlwZT0iYnV0dG9uIiBkYXRhLXRhYj0iaW50ZWwiIGNsYXNzPSJu"
    "YXYtYnRuIGgtZnVsbCByb3VuZGVkLWZ1bGwgZmxleCBmbGV4LWNvbCBpdGVtcy1jZW50ZXIganVzdGlmeS1jZW50ZXIgZ2FwLTAu"
    "NSI+CiAgICAgICAgPHN2ZyBjbGFzcz0idy1bMTdweF0gaC1bMTdweF0iIHZpZXdCb3g9IjAgMCAyNCAyNCIgZmlsbD0ibm9uZSIg"
    "c3Ryb2tlPSJjdXJyZW50Q29sb3IiIHN0cm9rZS13aWR0aD0iMiI+PHBhdGggZD0iTTEyIDNsMS44IDUuMkwxOSAxMGwtNS4yIDEu"
    "OEwxMiAxN2wtMS44LTUuMkw1IDEwbDUuMi0xLjhMMTIgM3oiLz48L3N2Zz4KICAgICAgICA8c3BhbiBjbGFzcz0idGV4dC1bOC41"
    "cHhdIGZvbnQtYm9sZCI+QUkgSW50ZWw8L3NwYW4+CiAgICAgIDwvYnV0dG9uPgogICAgICA8YnV0dG9uIHR5cGU9ImJ1dHRvbiIg"
    "ZGF0YS10YWI9InBvcnRmb2xpbyIgY2xhc3M9Im5hdi1idG4gaC1mdWxsIHJvdW5kZWQtZnVsbCBmbGV4IGZsZXgtY29sIGl0ZW1z"
    "LWNlbnRlciBqdXN0aWZ5LWNlbnRlciBnYXAtMC41Ij4KICAgICAgICA8c3ZnIGNsYXNzPSJ3LVsxN3B4XSBoLVsxN3B4XSIgdmll"
    "d0JveD0iMCAwIDI0IDI0IiBmaWxsPSJub25lIiBzdHJva2U9ImN1cnJlbnRDb2xvciIgc3Ryb2tlLXdpZHRoPSIyIj48cmVjdCB4"
    "PSIzIiB5PSI3IiB3aWR0aD0iMTgiIGhlaWdodD0iMTMiIHJ4PSIyIi8+PHBhdGggZD0iTTggN1Y1YTIgMiAwIDAgMSAyLTJoNGEy"
    "IDIgMCAwIDEgMiAydjIiLz48L3N2Zz4KICAgICAgICA8c3BhbiBjbGFzcz0idGV4dC1bOC41cHhdIGZvbnQtYm9sZCI+UG9ydGZv"
    "bGlvPC9zcGFuPgogICAgICA8L2J1dHRvbj4KICAgICAgPGJ1dHRvbiB0eXBlPSJidXR0b24iIGRhdGEtdGFiPSJzZXR0aW5ncyIg"
    "Y2xhc3M9Im5hdi1idG4gaC1mdWxsIHJvdW5kZWQtZnVsbCBmbGV4IGZsZXgtY29sIGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWNlbnRl"
    "ciBnYXAtMC41Ij4KICAgICAgICA8c3ZnIGNsYXNzPSJ3LVsxN3B4XSBoLVsxN3B4XSIgdmlld0JveD0iMCAwIDI0IDI0IiBmaWxs"
    "PSJub25lIiBzdHJva2U9ImN1cnJlbnRDb2xvciIgc3Ryb2tlLXdpZHRoPSIyIj48Y2lyY2xlIGN4PSIxMiIgY3k9IjEyIiByPSIz"
    "Ii8+PHBhdGggZD0iTTE5LjQgMTVhMS42NSAxLjY1IDAgMCAwIC4zMyAxLjgybC4wNi4wNmEyIDIgMCAxIDEtMi44MyAyLjgzbC0u"
    "MDYtLjA2YTEuNjUgMS42NSAwIDAgMC0xLjgyLS4zMyAxLjY1IDEuNjUgMCAwIDAtMSAxLjUxVjIxYTIgMiAwIDEgMS00IDB2LS4w"
    "OWExLjY1IDEuNjUgMCAwIDAtMS0xLjUxIDEuNjUgMS42NSAwIDAgMC0xLjgyLjMzbC0uMDYuMDZhMiAyIDAgMSAxLTIuODMtMi44"
    "M2wuMDYtLjA2YTEuNjUgMS42NSAwIDAgMCAuMzMtMS44MiAxLjY1IDEuNjUgMCAwIDAtMS41MS0xSDNhMiAyIDAgMSAxIDAtNGgu"
    "MDlhMS42NSAxLjY1IDAgMCAwIDEuNTEtMSAxLjY1IDEuNjUgMCAwIDAtLjMzLTEuODJsLS4wNi0uMDZhMiAyIDAgMSAxIDIuODMt"
    "Mi44M2wuMDYuMDZhMS42NSAxLjY1IDAgMCAwIDEuODIuMzNoLjA5YTEuNjUgMS42NSAwIDAgMCAxLTEuNTFWM2EyIDIgMCAxIDEg"
    "NCAwdi4wOWExLjY1IDEuNjUgMCAwIDAgMSAxLjUxIDEuNjUgMS42NSAwIDAgMCAxLjgyLS4zM2wuMDYtLjA2YTIgMiAwIDEgMSAy"
    "LjgzIDIuODNsLS4wNi4wNmExLjY1IDEuNjUgMCAwIDAtLjMzIDEuODJ2LjA5YTEuNjUgMS42NSAwIDAgMCAxLjUxIDFIMjFhMiAy"
    "IDAgMSAxIDAgNGgtLjA5YTEuNjUgMS42NSAwIDAgMC0xLjUxIDFaIi8+PC9zdmc+CiAgICAgICAgPHNwYW4gY2xhc3M9InRleHQt"
    "WzguNXB4XSBmb250LWJvbGQiPlNldHRpbmdzPC9zcGFuPgogICAgICA8L2J1dHRvbj4KICAgIDwvbmF2PgogICAgPGJ1dHRvbiBp"
    "ZD0ic2hhcmlhaEJ0biIgdHlwZT0iYnV0dG9uIiBjbGFzcz0ic2hhcmlhaC1jaGlwIGRvY2sgc2hyaW5rLTAgaC1bNThweF0gcHgt"
    "Mi41IHJvdW5kZWQtZnVsbCBmbGV4IGZsZXgtY29sIGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWNlbnRlciBnYXAtMC41IiBzdHlsZT0i"
    "Y29sb3I6IHZhcigtLXN1YnRleHQpOyI+CiAgICAgIDxzdmcgY2xhc3M9InctNCBoLTQiIHZpZXdCb3g9IjAgMCAyNCAyNCIgZmls"
    "bD0iY3VycmVudENvbG9yIj48cGF0aCBkPSJNMTcuNSAxNC40QTYuNSA2LjUgMCAwIDEgOS42IDYuNWMwLTEgLjItMS45LjYtMi44"
    "YS42LjYgMCAwIDAtLjctLjhBOSA5IDAgMSAwIDIxLjEgMTQuNWEuNi42IDAgMCAwLS44LS43Yy0uOS40LTEuOC42LTIuOC42WiIv"
    "Pjwvc3ZnPgogICAgICA8c3BhbiBpZD0ic2hhcmlhaExibCIgY2xhc3M9InRleHQtWzhweF0gZm9udC1leHRyYWJvbGQgdXBwZXJj"
    "YXNlIj5BTEw8L3NwYW4+CiAgICA8L2J1dHRvbj4KICA8L2Rpdj4KCiAgPCEtLSBTVE9DSyBERVRBSUwgQk9UVE9NIFNIRUVUIC0t"
    "PgogIDxkaXYgaWQ9ImRldGFpbE1vZGFsIiBjbGFzcz0iaGlkZGVuIGZpeGVkIGluc2V0LTAgei01MCBmbGV4IGl0ZW1zLWVuZCBz"
    "bTppdGVtcy1jZW50ZXIganVzdGlmeS1jZW50ZXIiPgogICAgPGRpdiBpZD0iZGV0YWlsQmciIGNsYXNzPSJzaGVldC1iZyBhYnNv"
    "bHV0ZSBpbnNldC0wIG9wYWNpdHktMCI+PC9kaXY+CiAgICA8ZGl2IGlkPSJkZXRhaWxQYW5lbCIgY2xhc3M9InNoZWV0LXBhbmVs"
    "IHJlbGF0aXZlIHctZnVsbCBzbTptYXgtdy1bNDYwcHhdIG1heC1oLVs5MHZoXSBvdmVyZmxvdy15LWF1dG8gcm91bmRlZC10LVsy"
    "OHB4XSBzbTpyb3VuZGVkLVsyOHB4XSBwLTQgdHJhbnNsYXRlLXktZnVsbCBvcGFjaXR5LTAgc3BhY2UteS0zIj4KICAgICAgPGRp"
    "diBjbGFzcz0idy0xMCBoLTEgcm91bmRlZC1mdWxsIG14LWF1dG8iIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiB2YXIoLS1zdXJm"
    "YWNlLTMpOyI+PC9kaXY+CiAgICAgIDxkaXYgaWQ9ImRldGFpbEJvZHkiIGNsYXNzPSJzcGFjZS15LTMiPjwvZGl2PgogICAgPC9k"
    "aXY+CiAgPC9kaXY+CgogIDwhLS0gVE9BU1QgLS0+CiAgPGRpdiBpZD0idG9hc3QiIGNsYXNzPSJmaXhlZCBsZWZ0LTEvMiAtdHJh"
    "bnNsYXRlLXgtMS8yIHotWzcwXSBwb2ludGVyLWV2ZW50cy1ub25lIG9wYWNpdHktMCB0cmFuc2l0aW9uLW9wYWNpdHkgZHVyYXRp"
    "b24tMjAwIG1heC13LVs5MnZ3XSIgc3R5bGU9ImJvdHRvbTogODRweDsiPgogICAgPGRpdiBpZD0idG9hc3RNc2ciIGNsYXNzPSJw"
    "eC00IHB5LTIgcm91bmRlZC0yeGwgdGV4dC14cyBmb250LXNlbWlib2xkIHRleHQtd2hpdGUgc2hhZG93LXhsIHRleHQtY2VudGVy"
    "IiBzdHlsZT0iYmFja2dyb3VuZC1jb2xvcjogIzFDMTkxNzsiPjwvZGl2PgogIDwvZGl2PgoKICA8c2NyaXB0PgogICAgY29uc3Qg"
    "ZXNjID0gdiA9PiBTdHJpbmcodiA/PyAnJykucmVwbGFjZSgvWyY8PiInXS9nLCBjID0+ICh7JyYnOicmYW1wOycsJzwnOicmbHQ7"
    "JywnPic6JyZndDsnLCciJzonJnF1b3Q7JywiJyI6JyYjMzk7J31bY10pKTsKICAgIGNvbnN0IGZtdFJtID0gKHYsIGQ9MikgPT4g"
    "KHYgPT09IG51bGwgfHwgdiA9PT0gdW5kZWZpbmVkIHx8IGlzTmFOKHYpKSA/ICdOL0EnIDogYFJNJHtOdW1iZXIodikudG9GaXhl"
    "ZChkKX1gOwogICAgY29uc3QgZm10UGN0ID0gKHYsIGQ9MSwgc2lnbj1mYWxzZSkgPT4gKHYgPT09IG51bGwgfHwgdiA9PT0gdW5k"
    "ZWZpbmVkIHx8IGlzTmFOKHYpKSA/ICdOL0EnIDogYCR7c2lnbiAmJiBOdW1iZXIodik+MD8nKyc6Jyd9JHtOdW1iZXIodikudG9G"
    "aXhlZChkKX0lYDsKICAgIGNvbnN0IGZtdEFkdHYgPSB2ID0+ICh2ID09PSBudWxsIHx8IHYgPT09IHVuZGVmaW5lZCB8fCBpc05h"
    "Tih2KSB8fCB2IDw9IDApID8gJ04vQScgOiAodiA+PSAxZTYgPyBgUk0keyh2LzFlNikudG9GaXhlZCgyKX1NYCA6IGBSTSR7TWF0"
    "aC5yb3VuZCh2LzFlMyl9a2ApOwoKICAgIGNvbnN0IFRBQlMgPSBbJ3NjcmVlbmVyJywncmlzaycsJ2ludGVsJywncG9ydGZvbGlv"
    "Jywnc2V0dGluZ3MnXTsKICAgIGxldCBhY3RpdmVUYWIgPSAnc2NyZWVuZXInLCBzaGFyaWFoT25seSA9IGZhbHNlLCBhY3RpdmVD"
    "YXQgPSAnQWxsJywgZ2F0ZUZpbHRlciA9ICdBTEwnLCB2aWV3TW9kZSA9ICdsaXN0Jywgc2VhcmNoUSA9ICcnOwogICAgbGV0IHN0"
    "b2NrcyA9IFtdLCBtb2RlbCA9IHt9LCBiZW5jaG1hcmsgPSB7fSwgdGhyZXNob2xkcyA9IHt9LCBzeW5jVGltZXIgPSBudWxsLCBj"
    "dXJyZW50RGV0YWlsVGlja2VyID0gbnVsbDsKICAgIGxldCBwZlN0eWxlID0gJ2JhbGFuY2VkJywgcGZDYXAgPSAxMDAwMDsKCiAg"
    "ICBsZXQgdG9hc3RUbXIgPSBudWxsOwogICAgY29uc3QgdG9hc3QgPSAobXNnLCBlcnI9ZmFsc2UpID0+IHsKICAgICAgY29uc3Qg"
    "ZWwgPSBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndG9hc3QnKSwgYm94ID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RvYXN0"
    "TXNnJyk7CiAgICAgIGJveC50ZXh0Q29udGVudCA9IG1zZzsgYm94LnN0eWxlLmJhY2tncm91bmRDb2xvciA9IGVyciA/ICcjQkUx"
    "MjNDJyA6ICcjMUMxOTE3JzsKICAgICAgZWwuY2xhc3NMaXN0LnJlbW92ZSgnb3BhY2l0eS0wJyk7IGNsZWFyVGltZW91dCh0b2Fz"
    "dFRtcik7CiAgICAgIHRvYXN0VG1yID0gc2V0VGltZW91dCgoKSA9PiBlbC5jbGFzc0xpc3QuYWRkKCdvcGFjaXR5LTAnKSwgZXJy"
    "ID8gNDIwMCA6IDI1MDApOwogICAgfTsKCiAgICBhc3luYyBmdW5jdGlvbiBhcGkodXJsLCBvcHRzPXt9KSB7CiAgICAgIGNvbnN0"
    "IHIgPSBhd2FpdCBmZXRjaCh1cmwsIHsgY2FjaGU6ICduby1zdG9yZScsIC4uLm9wdHMgfSk7CiAgICAgIGNvbnN0IHR4dCA9IGF3"
    "YWl0IHIudGV4dCgpOwogICAgICBsZXQgaiA9IHt9OwogICAgICB0cnkgeyBqID0gSlNPTi5wYXJzZSh0eHQpOyB9IGNhdGNoIHsg"
    "aiA9IHsgZGV0YWlsOiB0eHQuc2xpY2UoMCwgMTgwKSB9OyB9CiAgICAgIGlmICghci5vaykgdGhyb3cgbmV3IEVycm9yKGouZGV0"
    "YWlsIHx8IGBIVFRQICR7ci5zdGF0dXN9YCk7CiAgICAgIHJldHVybiBqOwogICAgfQoKICAgIGZ1bmN0aW9uIGFwcGx5VGhlbWUo"
    "bW9kZSkgewogICAgICBjb25zdCBkID0gbW9kZSA9PT0gJ2RhcmsnOwogICAgICBkb2N1bWVudC5kb2N1bWVudEVsZW1lbnQuY2xh"
    "c3NMaXN0LnRvZ2dsZSgnZGFyaycsIGQpOwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnaWNvblN1bicpLmNsYXNzTGlz"
    "dC50b2dnbGUoJ2hpZGRlbicsICFkKTsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2ljb25Nb29uJykuY2xhc3NMaXN0"
    "LnRvZ2dsZSgnaGlkZGVuJywgZCk7CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdtZXRhVGhlbWVDb2xvcicpLnNldEF0"
    "dHJpYnV0ZSgnY29udGVudCcsIGQgPyAnIzBFMEMwRCcgOiAnI0Y3RjZGNCcpOwogICAgICB0cnkgeyBsb2NhbFN0b3JhZ2Uuc2V0"
    "SXRlbSgnYnAzX3RoZW1lJywgbW9kZSk7IH0gY2F0Y2gge30KICAgIH0KCiAgICBmdW5jdGlvbiB1cGRhdGVTZXNzaW9uKCkgewog"
    "ICAgICBjb25zdCBteXQgPSBuZXcgRGF0ZShuZXcgRGF0ZSgpLnRvTG9jYWxlU3RyaW5nKCdlbi1VUycsIHsgdGltZVpvbmU6ICdB"
    "c2lhL0t1YWxhX0x1bXB1cicgfSkpOwogICAgICBjb25zdCB3ZCA9IG15dC5nZXREYXkoKSwgbSA9IG15dC5nZXRIb3VycygpKjYw"
    "ICsgbXl0LmdldE1pbnV0ZXMoKTsKICAgICAgY29uc3Qgd2sgPSB3ZCA+PSAxICYmIHdkIDw9IDU7CiAgICAgIGxldCBsYmwgPSAn"
    "TWFya2V0IENsb3NlZCcsIGNvbCA9ICcjOTRBM0I4JzsKICAgICAgaWYgKHdrICYmIG0gPj0gNTEwICYmIG0gPCA1NDApIHsgbGJs"
    "ID0gJ1ByZS1NYXJrZXQg4oCiIDk6MDAgQU0nOyBjb2wgPSAndmFyKC0td2F0Y2gpJzsgfQogICAgICBlbHNlIGlmICh3ayAmJiAo"
    "KG0gPj0gNTQwICYmIG0gPCA3NTApIHx8IChtID49IDg3MCAmJiBtIDwgMTAyMCkpKSB7IGxibCA9ICdNYXJrZXQgT3Blbic7IGNv"
    "bCA9ICd2YXIoLS1vayknOyB9CiAgICAgIGVsc2UgaWYgKHdrICYmIG0gPj0gNzUwICYmIG0gPCA4NzApIHsgbGJsID0gJ01pZGRh"
    "eSBCcmVhayc7IGNvbCA9ICd2YXIoLS1icmFuZCknOyB9CiAgICAgIGVsc2UgaWYgKHdrICYmIG0gPj0gMTAyMCAmJiBtIDwgMTA4"
    "MCkgeyBsYmwgPSAnUG9zdC1NYXJrZXQnOyBjb2wgPSAndmFyKC0td2F0Y2gpJzsgfQogICAgICBkb2N1bWVudC5nZXRFbGVtZW50"
    "QnlJZCgnc2Vzc2lvbkxibCcpLnRleHRDb250ZW50ID0gbGJsOwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnc2Vzc2lv"
    "bkRvdCcpLnN0eWxlLmJhY2tncm91bmRDb2xvciA9IGNvbDsKICAgIH0KCiAgICBmdW5jdGlvbiBzcGFya1NWRyhwdHMsIGxldmVs"
    "KSB7CiAgICAgIGlmICghQXJyYXkuaXNBcnJheShwdHMpIHx8IHB0cy5sZW5ndGggPCAyKSByZXR1cm4gYDxzcGFuIGNsYXNzPSJ0"
    "ZXh0LVs5cHhdIGZvbnQtbW9uby1udW0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPm5vIGNoYXJ0PC9zcGFuPmA7CiAg"
    "ICAgIGNvbnN0IG1pbiA9IE1hdGgubWluKC4uLnB0cyksIG1heCA9IE1hdGgubWF4KC4uLnB0cyksIHJuZyA9IG1heCAtIG1pbiB8"
    "fCAxOwogICAgICBjb25zdCBwb2x5ID0gcHRzLm1hcCgodixpKT0+YCR7KChpLyhwdHMubGVuZ3RoLTEpKSo2MCkudG9GaXhlZCgx"
    "KX0sJHsoMjAtMi0oKHYtbWluKS9ybmcpKjE2KS50b0ZpeGVkKDEpfWApLmpvaW4oJyAnKTsKICAgICAgY29uc3QgY29sID0gbGV2"
    "ZWwgPT09ICdPSycgPyAnIzA1OTY2OScgOiAobGV2ZWwgPT09ICdXQVRDSCcgPyAnI0Q5NzcwNicgOiAnI0UxMUQ0OCcpOwogICAg"
    "ICByZXR1cm4gYDxzdmcgdmlld0JveD0iMCAwIDYwIDIyIiBjbGFzcz0idy1bNjBweF0gaC1bMjJweF0gc2hyaW5rLTAiPjxwb2x5"
    "bGluZSBmaWxsPSJub25lIiBzdHJva2U9IiR7Y29sfSIgc3Ryb2tlLXdpZHRoPSIyIiBzdHJva2UtbGluZWNhcD0icm91bmQiIHN0"
    "cm9rZS1saW5lam9pbj0icm91bmQiIHBvaW50cz0iJHtwb2x5fSIvPjwvc3ZnPmA7CiAgICB9CgogICAgZnVuY3Rpb24gZ2F0ZUJh"
    "ZGdlKGxldmVsKSB7CiAgICAgIGlmIChsZXZlbCA9PT0gJ09LJykgcmV0dXJuIGA8c3BhbiBjbGFzcz0icGlsbCIgc3R5bGU9ImJh"
    "Y2tncm91bmQtY29sb3I6dmFyKC0tb2stc29mdCk7Y29sb3I6dmFyKC0tb2staW5rKTsiPk9LPC9zcGFuPmA7CiAgICAgIGlmIChs"
    "ZXZlbCA9PT0gJ1dBVENIJykgcmV0dXJuIGA8c3BhbiBjbGFzcz0icGlsbCIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6dmFyKC0t"
    "d2F0Y2gtc29mdCk7Y29sb3I6dmFyKC0td2F0Y2gtaW5rKTsiPldBVENIPC9zcGFuPmA7CiAgICAgIHJldHVybiBgPHNwYW4gY2xh"
    "c3M9InBpbGwiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOnZhcigtLWJsay1zb2Z0KTtjb2xvcjp2YXIoLS1ibGstaW5rKTsiPkJM"
    "T0NLRUQ8L3NwYW4+YDsKICAgIH0KCiAgICBjb25zdCBnZXRQb29sID0gKCkgPT4gc2hhcmlhaE9ubHkgPyBzdG9ja3MuZmlsdGVy"
    "KHMgPT4gcy5zaGFyaWFoKSA6IHN0b2NrczsKCiAgICBsZXQgbGFzdFF1ZXVlID0ge30sIGxhc3RTeW5jT2JqID0ge30sIGxhc3RG"
    "dW5kT2JqID0ge30sIHBvbGxUaWNrcyA9IDAsIHBvbGxFcnJzID0gMCwgY2FjaGVkQnJpZGdlS2V5ID0gJyc7CgogICAgZnVuY3Rp"
    "b24gZm10RXRhKHNlY3MpIHsKICAgICAgaWYgKCFzZWNzIHx8ICFpc0Zpbml0ZShzZWNzKSB8fCBzZWNzIDw9IDApIHJldHVybiAn"
    "JzsKICAgICAgaWYgKHNlY3MgPCA2MCkgcmV0dXJuIGB+JHtNYXRoLm1heCg1LCBNYXRoLnJvdW5kKHNlY3MpKX1zYDsKICAgICAg"
    "Y29uc3QgbSA9IE1hdGguZmxvb3Ioc2VjcyAvIDYwKSwgcyA9IE1hdGgucm91bmQoc2VjcyAlIDYwKTsKICAgICAgcmV0dXJuIGB+"
    "JHttfW0ke3MgPyAnICcgKyBzICsgJ3MnIDogJyd9YDsKICAgIH0KCiAgICBmdW5jdGlvbiB1cGRhdGVTeW5jQmFyKHN0LCBmc3Qs"
    "IHEpIHsKICAgICAgbGFzdFN5bmNPYmogPSBzdCB8fCB7fTsgbGFzdEZ1bmRPYmogPSBmc3QgfHwge307IGxhc3RRdWV1ZSA9IHEg"
    "fHwgbGFzdFF1ZXVlIHx8IHt9OwogICAgICBjb25zdCBiYXIgPSBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnc3luY0JhcicpOwog"
    "ICAgICBjb25zdCB0b3QgPSBOdW1iZXIobGFzdFF1ZXVlLnRvdGFsID8/IHN0Py50b3RhbCA/PyBzdG9ja3MubGVuZ3RoID8/IDAp"
    "OwogICAgICBjb25zdCBwcmljZWQgPSBOdW1iZXIobGFzdFF1ZXVlLnByaWNlZF9jb3VudCA/PyAwKTsKICAgICAgY29uc3Qgb2hs"
    "Y3YgPSBOdW1iZXIobGFzdFF1ZXVlLm9obGN2X2NvdW50ID8/IHByaWNlZCk7CiAgICAgIGNvbnN0IHNwYXJrT25seSA9IE51bWJl"
    "cihsYXN0UXVldWUuc3Bhcmtfb25seV9jb3VudCA/PyAwKTsKICAgICAgY29uc3QgcGVuZFAgPSBOdW1iZXIobGFzdFF1ZXVlLnVu"
    "cHJpY2VkX3BlbmRpbmcgPz8gMCk7CiAgICAgIGNvbnN0IHBlbmRPID0gTnVtYmVyKGxhc3RRdWV1ZS5vaGxjdl9lbnJpY2hfcGVu"
    "ZGluZyA/PyAwKTsKICAgICAgY29uc3QgY29vbFAgPSBOdW1iZXIobGFzdFF1ZXVlLnVucHJpY2VkX2Nvb2xkb3duID8/IDApOwog"
    "ICAgICBjb25zdCBmdW5kQyA9IE51bWJlcihsYXN0UXVldWUuZnVuZF9jYWNoZWRfY291bnQgPz8gMCk7CiAgICAgIGNvbnN0IGZ1"
    "bmRQZW5kID0gTnVtYmVyKGxhc3RRdWV1ZS5mdW5kX2NhbmRpZGF0ZXNfcGVuZGluZyA/PyAwKTsKICAgICAgY29uc3QgZnVuZENv"
    "b2wgPSBOdW1iZXIobGFzdFF1ZXVlLmZ1bmRfY29vbGRvd24gPz8gMCk7CiAgICAgIGNvbnN0IGF1dG9PbiA9IGxhc3RRdWV1ZS5h"
    "dXRvX2VuYWJsZWQgIT09IGZhbHNlOwogICAgICBjb25zdCBpc0J1c3kgPSBCb29sZWFuKHN0Py5ydW5uaW5nIHx8IGZzdD8ucnVu"
    "bmluZyk7CiAgICAgIGNvbnN0IHJhdGUgPSBOdW1iZXIoc3Q/LnJhdGVfdHBzID8/IDApOwogICAgICBjb25zdCByZXRyeUJ0biA9"
    "IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzeW5jQmFyUmV0cnlCdG4nKTsKICAgICAgY29uc3QgZXJyTXNnID0gc3Q/Lmxhc3Rf"
    "ZXJyb3IgfHwgZnN0Py5sYXN0X2Vycm9yIHx8ICcnOwogICAgICBjb25zdCBiYWNrb2ZmUyA9IE51bWJlcihzdD8uYmFja29mZl9z"
    "ZWNzID8/IDApOwogICAgICBjb25zdCBuZWVkc0F1dG8gPSBhdXRvT24gJiYgKHBlbmRQID4gMCB8fCBwZW5kTyA+IDAgfHwgZnVu"
    "ZFBlbmQgPiAwKTsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3N5bmNJY29uJykuY2xhc3NMaXN0LnRvZ2dsZSgnc3Bp"
    "bicsIGlzQnVzeSk7CgogICAgICBpZiAocmV0cnlCdG4pIHsKICAgICAgICByZXRyeUJ0bi5jbGFzc0xpc3QudG9nZ2xlKCdoaWRk"
    "ZW4nLCBjb29sUCA8PSAwICYmIGZ1bmRDb29sIDw9IDApOwogICAgICAgIHJldHJ5QnRuLnRleHRDb250ZW50ID0gY29vbFAgPiAw"
    "ID8gYFJldHJ5ICgke2Nvb2xQfSlgIDogYFJldHJ5IEZ1bmQgKCR7ZnVuZENvb2x9KWA7CiAgICAgIH0KCiAgICAgIGlmIChpc0J1"
    "c3kgfHwgbmVlZHNBdXRvIHx8IGVyck1zZyB8fCBjb29sUCA+IDAgfHwgc3BhcmtPbmx5ID4gMCkgewogICAgICAgIGJhci5jbGFz"
    "c0xpc3QucmVtb3ZlKCdoaWRkZW4nKTsKICAgICAgICBjb25zdCBwY3QgPSB0b3QgPiAwID8gTWF0aC5taW4oMTAwLCBNYXRoLnJv"
    "dW5kKChwcmljZWQgLyB0b3QpICogMTAwKSkgOiAwOwogICAgICAgIGlmIChiYWNrb2ZmUyA+IDAgJiYgKHBlbmRQID4gMCB8fCBw"
    "ZW5kTyA+IDApKSB7CiAgICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnc3luY0JhclRleHQnKS50ZXh0Q29udGVudCA9"
    "IGBZYWhvbyByYXRlLWxpbWl0IOKAlCByZXRyeWluZyBpbiAke2JhY2tvZmZTfXNgOwogICAgICAgIH0gZWxzZSBpZiAoc3Q/LnJ1"
    "bm5pbmcgJiYgcGVuZFAgPiAwKSB7CiAgICAgICAgICBjb25zdCBldGEgPSByYXRlID4gMC4yID8gZm10RXRhKHBlbmRQIC8gcmF0"
    "ZSkgOiAnJzsKICAgICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzeW5jQmFyVGV4dCcpLnRleHRDb250ZW50ID0gYFN5"
    "bmNpbmcgcHJpY2VzJHtldGEgPyAnICgnICsgZXRhICsgJyknIDogJyd9Li4uYDsKICAgICAgICB9IGVsc2UgaWYgKHBlbmRQID4g"
    "MCAmJiBhdXRvT24pIHsKICAgICAgICAgIGNvbnN0IGV0YSA9IHJhdGUgPiAwLjIgPyBmbXRFdGEocGVuZFAgLyByYXRlKSA6ICcn"
    "OwogICAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3N5bmNCYXJUZXh0JykudGV4dENvbnRlbnQgPSBgUXVldWVkICR7"
    "cGVuZFB9IHByaWNlcyR7ZXRhID8gJyAoJyArIGV0YSArICcpJyA6ICcnfS4uLmA7CiAgICAgICAgfSBlbHNlIGlmIChwZW5kTyA+"
    "IDAgJiYgYXV0b09uKSB7CiAgICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnc3luY0JhclRleHQnKS50ZXh0Q29udGVu"
    "dCA9IGBFbnJpY2hpbmcgT0hMQ1YvQURUViAoJHtwZW5kT30gbGVmdCkuLi5gOwogICAgICAgIH0gZWxzZSBpZiAoZnN0Py5ydW5u"
    "aW5nIHx8IChmdW5kUGVuZCA+IDAgJiYgYXV0b09uKSkgewogICAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3N5bmNC"
    "YXJUZXh0JykudGV4dENvbnRlbnQgPSBgQXV0by1zeW5jaW5nIGZ1bmRhbWVudGFscyAoJHtmdW5kUGVuZH0gcXVldWVkKS4uLmA7"
    "CiAgICAgICAgfSBlbHNlIGlmIChlcnJNc2cpIHsKICAgICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzeW5jQmFyVGV4"
    "dCcpLnRleHRDb250ZW50ID0gJ1N5bmMgd2FybmluZyDigJQgdGFwIFNldHRpbmdzID4gUHJvYmUnOwogICAgICAgIH0gZWxzZSB7"
    "CiAgICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnc3luY0JhclRleHQnKS50ZXh0Q29udGVudCA9IGBTeW5jIGRvbmUg"
    "wrcgJHtjb29sUH0gbm8tWWFob29gOwogICAgICAgIH0KICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnc3luY0Jhck1l"
    "dGEnKS50ZXh0Q29udGVudCA9IGAke3ByaWNlZC50b0xvY2FsZVN0cmluZygpfS8ke3RvdC50b0xvY2FsZVN0cmluZygpfWA7CiAg"
    "ICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3N5bmNCYXJGaWxsJykuc3R5bGUud2lkdGggPSBgJHtNYXRoLm1heCg0LCBw"
    "Y3QpfSVgOwoKICAgICAgICBjb25zdCBzdWJQYXJ0cyA9IFtgT0hMQ1Y6JHtvaGxjdn1gXTsKICAgICAgICBpZiAoc3BhcmtPbmx5"
    "ID4gMCkgc3ViUGFydHMucHVzaChgUC1vbmx5OiR7c3BhcmtPbmx5fWApOwogICAgICAgIHN1YlBhcnRzLnB1c2goYEZ1bmQ6JHtm"
    "dW5kQ31gKTsKICAgICAgICBpZiAoY29vbFAgPiAwKSBzdWJQYXJ0cy5wdXNoKGBTa2lwOiR7Y29vbFB9YCk7CiAgICAgICAgaWYg"
    "KHJhdGUgPiAwKSBzdWJQYXJ0cy5wdXNoKGAke3JhdGUudG9GaXhlZCgxKX0vc2ApOwogICAgICAgIGlmIChzdD8ubW9kZSkgc3Vi"
    "UGFydHMucHVzaChzdC5tb2RlKTsKICAgICAgICBpZiAoc3Q/LmNvbmMpIHN1YlBhcnRzLnB1c2goYGM9JHtzdC5jb25jfWApOwog"
    "ICAgICAgIGlmIChlcnJNc2cpIHN1YlBhcnRzLnB1c2goZXJyTXNnKTsKICAgICAgICBlbHNlIGlmIChzdD8ubGFzdF9hdCkgc3Vi"
    "UGFydHMucHVzaChzdC5sYXN0X2F0LnJlcGxhY2UoJyBNWVQnLCcnKSk7CiAgICAgICAgY29uc3Qgc3ViRWwgPSBkb2N1bWVudC5n"
    "ZXRFbGVtZW50QnlJZCgnc3luY0JhclN1YicpOwogICAgICAgIHN1YkVsLnRleHRDb250ZW50ID0gc3ViUGFydHMuam9pbignIMK3"
    "ICcpOwogICAgICAgIHN1YkVsLnN0eWxlLmNvbG9yID0gKGVyck1zZyB8fCBiYWNrb2ZmUyA+IDApID8gJ3ZhcigtLWJsay1pbmsp"
    "JyA6ICd2YXIoLS1zdWJ0ZXh0KSc7CiAgICAgIH0gZWxzZSB7CiAgICAgICAgYmFyLmNsYXNzTGlzdC5hZGQoJ2hpZGRlbicpOwog"
    "ICAgICB9CgogICAgICBjb25zdCBkaWFnID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3N5bmNEaWFnQm94Jyk7CiAgICAgIGlm"
    "IChkaWFnKSB7CiAgICAgICAgY29uc3QgbGluZXMgPSBbCiAgICAgICAgICBgUHJpY2VzOiAke3ByaWNlZC50b0xvY2FsZVN0cmlu"
    "ZygpfS8ke3RvdC50b0xvY2FsZVN0cmluZygpfSAoT0hMQ1Y6ICR7b2hsY3Z9LCBQLW9ubHk6ICR7c3BhcmtPbmx5fSwgcXVldWVk"
    "OiAke3BlbmRQfSwgc2tpcDogJHtjb29sUH0pYCwKICAgICAgICAgIGBPSExDViBlbnJpY2ggcXVldWU6ICR7cGVuZE99IMK3IEZ1"
    "bmQ6ICR7ZnVuZEN9IGNhY2hlZCAoJHtmdW5kUGVuZH0gcXVldWVkLCAke2Z1bmRDb29sfSBza2lwKWAsCiAgICAgICAgICBgRW5n"
    "aW5lOiAke3N0Py5tb2RlIHx8ICd2Ny1zcGFyayt2OCd9IMK3IGM9JHtzdD8uY29uYyB8fCAzfSDCtyAke3JhdGUgPiAwID8gcmF0"
    "ZS50b0ZpeGVkKDEpICsgJyB0L3MnIDogJ2lkbGUnfSDCtyBBdXRvOiAke2F1dG9PbiA/ICdPTicgOiAnUEFVU0VEJ31gLAogICAg"
    "ICAgICAgYExhc3QgYmF0Y2ggSFRUUCDihpIgT0s6JHtzdD8ubGFzdF9iYXRjaF9vayA/PyAwfSDCtyA0MDQ6JHtzdD8ubGFzdF9i"
    "YXRjaF80MDQgPz8gMH0gwrcgNDI5OiR7c3Q/Lmxhc3RfYmF0Y2hfNDI5ID8/IDB9IMK3IDQwMzoke3N0Py5sYXN0X2JhdGNoXzQw"
    "MyA/PyAwfSDCtyBUTzoke3N0Py5sYXN0X2JhdGNoX3RvID8/IDB9YCwKICAgICAgICAgIGBMYXN0IHByaWNlOiAke3N0Py5sYXN0"
    "X2F0IHx8ICduZXZlcid9IMK3IExhc3Qgc3ltOiAke3N0Py5sYXN0X3N5bSB8fCAn4oCUJ31gLAogICAgICAgIF07CiAgICAgICAg"
    "aWYgKGJhY2tvZmZTID4gMCkgbGluZXMucHVzaChgQmFja29mZiBhY3RpdmU6ICR7YmFja29mZlN9cyAodHJhbnNpZW50IGxpbWl0"
    "IOKAlCByb3dzIE5PVCBza2lwcGVkKWApOwogICAgICAgIGlmIChlcnJNc2cpIGxpbmVzLnB1c2goYFN0YXR1czogJHtlcnJNc2d9"
    "YCk7CiAgICAgICAgZGlhZy5pbm5lckhUTUwgPSBsaW5lcy5tYXAobCA9PiBgPGRpdj4ke2VzYyhsKX08L2Rpdj5gKS5qb2luKCcn"
    "KTsKICAgICAgfQogICAgICBjb25zdCBjaGsgPSBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYXV0b1N5bmNDaGsnKTsKICAgICAg"
    "aWYgKGNoaykgY2hrLmNoZWNrZWQgPSBhdXRvT247CiAgICAgIGlmICh0b3QgPiAwKSB7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxl"
    "bWVudEJ5SWQoJ2hlYWRlclN1YicpLnRleHRDb250ZW50ID0gYCR7dG90LnRvTG9jYWxlU3RyaW5nKCl9IGNvdW50ZXJzIOKAoiAk"
    "e3ByaWNlZC50b0xvY2FsZVN0cmluZygpfSBwcmljZWRgOwogICAgICB9CiAgICB9CgogICAgZnVuY3Rpb24gcG9sbFN5bmMoKSB7"
    "CiAgICAgIGlmIChzeW5jVGltZXIpIHJldHVybjsKICAgICAgcG9sbFRpY2tzID0gMDsgcG9sbEVycnMgPSAwOwogICAgICBzeW5j"
    "VGltZXIgPSBzZXRJbnRlcnZhbChhc3luYyAoKSA9PiB7CiAgICAgICAgdHJ5IHsKICAgICAgICAgIHBvbGxUaWNrcysrOwogICAg"
    "ICAgICAgY29uc3QgcHJldlByaWNlZCA9IE51bWJlcihsYXN0UXVldWUucHJpY2VkX2NvdW50ID8/IC0xKTsKICAgICAgICAgIGNv"
    "bnN0IHByZXZPaGxjdiA9IE51bWJlcihsYXN0UXVldWUub2hsY3ZfY291bnQgPz8gLTEpOwogICAgICAgICAgY29uc3QgcHJldkZ1"
    "bmQgPSBOdW1iZXIobGFzdFF1ZXVlLmZ1bmRfY2FjaGVkX2NvdW50ID8/IC0xKTsKICAgICAgICAgIGNvbnN0IGQgPSBhd2FpdCBh"
    "cGkoJy9hcGkvc3luYy9zdGF0dXMnKTsKICAgICAgICAgIHBvbGxFcnJzID0gMDsKICAgICAgICAgIHVwZGF0ZVN5bmNCYXIoZC5z"
    "eW5jLCBkLmZ1bmRfc3luYywgZC5xdWV1ZSk7CiAgICAgICAgICBpZiAoZC5iZW5jaG1hcmsgJiYgZC5iZW5jaG1hcmsucHJpY2Ug"
    "IT0gbnVsbCkgewogICAgICAgICAgICBiZW5jaG1hcmsgPSBkLmJlbmNobWFyazsKICAgICAgICAgICAgZG9jdW1lbnQuZ2V0RWxl"
    "bWVudEJ5SWQoJ2tsY2lQaWxsJykudGV4dENvbnRlbnQgPSBgS0xDSSAke051bWJlcihiZW5jaG1hcmsucHJpY2UpLnRvRml4ZWQo"
    "MSl9ICgke2ZtdFBjdChiZW5jaG1hcmsucmV0MzBkLCAxLCB0cnVlKX0gMzBkKWA7CiAgICAgICAgICB9CiAgICAgICAgICBjb25z"
    "dCBuZXdQcmljZWQgPSBOdW1iZXIoZC5xdWV1ZT8ucHJpY2VkX2NvdW50ID8/IDApOwogICAgICAgICAgY29uc3QgbmV3T2hsY3Yg"
    "PSBOdW1iZXIoZC5xdWV1ZT8ub2hsY3ZfY291bnQgPz8gMCk7CiAgICAgICAgICBjb25zdCBuZXdGdW5kID0gTnVtYmVyKGQucXVl"
    "dWU/LmZ1bmRfY2FjaGVkX2NvdW50ID8/IDApOwogICAgICAgICAgY29uc3QgcERlbHRhID0gcHJldlByaWNlZCA+PSAwID8gKG5l"
    "d1ByaWNlZCAtIHByZXZQcmljZWQpIDogMDsKICAgICAgICAgIGNvbnN0IG9EZWx0YSA9IHByZXZPaGxjdiA+PSAwID8gKG5ld09o"
    "bGN2IC0gcHJldk9obGN2KSA6IDA7CiAgICAgICAgICBjb25zdCBmRGVsdGEgPSBwcmV2RnVuZCA+PSAwID8gKG5ld0Z1bmQgLSBw"
    "cmV2RnVuZCkgOiAwOwogICAgICAgICAgY29uc3QgYWN0aXZlID0gQm9vbGVhbigKICAgICAgICAgICAgZC5zeW5jPy5ydW5uaW5n"
    "IHx8IGQuZnVuZF9zeW5jPy5ydW5uaW5nIHx8CiAgICAgICAgICAgIChkLnF1ZXVlPy5hdXRvX2VuYWJsZWQgJiYgKGQucXVldWU/"
    "LnVucHJpY2VkX3BlbmRpbmcgPiAwIHx8IGQucXVldWU/Lm9obGN2X2VucmljaF9wZW5kaW5nID4gMCB8fCBkLnF1ZXVlPy5mdW5k"
    "X2NhbmRpZGF0ZXNfcGVuZGluZyA+IDApKQogICAgICAgICAgKTsKICAgICAgICAgIGlmICgocERlbHRhID4gMCB8fCBvRGVsdGEg"
    "PiAwIHx8IGZEZWx0YSA+IDApICYmIChwRGVsdGEgPj0gMTAgfHwgb0RlbHRhID49IDUgfHwgZkRlbHRhID4gMCB8fCBwb2xsVGlj"
    "a3MgJSAzID09PSAwIHx8ICFhY3RpdmUpKSB7CiAgICAgICAgICAgIGF3YWl0IGxvYWRTY3JlZW5lcih0cnVlKTsKICAgICAgICAg"
    "ICAgaWYgKGFjdGl2ZVRhYiA9PT0gJ3Jpc2snKSByZW5kZXJSaXNrKCk7CiAgICAgICAgICAgIGlmIChhY3RpdmVUYWIgPT09ICdw"
    "b3J0Zm9saW8nKSBhd2FpdCBsb2FkUG9ydGZvbGlvKCk7CiAgICAgICAgICB9CiAgICAgICAgICBpZiAoIWFjdGl2ZSkgewogICAg"
    "ICAgICAgICBjbGVhckludGVydmFsKHN5bmNUaW1lcik7IHN5bmNUaW1lciA9IG51bGw7CiAgICAgICAgICAgIGF3YWl0IGxvYWRT"
    "Y3JlZW5lcih0cnVlKTsKICAgICAgICAgIH0KICAgICAgICB9IGNhdGNoIHsKICAgICAgICAgIHBvbGxFcnJzKys7CiAgICAgICAg"
    "ICBpZiAocG9sbEVycnMgPj0gNSkgeyBjbGVhckludGVydmFsKHN5bmNUaW1lcik7IHN5bmNUaW1lciA9IG51bGw7IH0KICAgICAg"
    "ICB9CiAgICAgIH0sIDIyMDApOwogICAgfQoKICAgIGFzeW5jIGZ1bmN0aW9uIHJldHJ5RmFpbGVkU3luYygpIHsKICAgICAgdHJ5"
    "IHsKICAgICAgICBjb25zdCByID0gYXdhaXQgYXBpKCcvYXBpL3N5bmMvcmV0cnktZmFpbGVkJywgeyBtZXRob2Q6ICdQT1NUJyB9"
    "KTsKICAgICAgICB0b2FzdChgUmUtcXVldWVkICR7ci5yZXNldF9wcmljZXMgfHwgMH0gcHJpY2VzICYgJHtyLnJlc2V0X2Z1bmRz"
    "IHx8IDB9IGZ1bmRhbWVudGFscyFgKTsKICAgICAgICB1cGRhdGVTeW5jQmFyKGxhc3RTeW5jT2JqLCBsYXN0RnVuZE9iaiwgci5x"
    "dWV1ZSk7CiAgICAgICAgcG9sbFN5bmMoKTsKICAgICAgfSBjYXRjaCAoZSkgeyB0b2FzdChlLm1lc3NhZ2UsIHRydWUpOyB9CiAg"
    "ICB9CgogICAgYXN5bmMgZnVuY3Rpb24gbG9hZEJyaWRnZUluZm8oKSB7CiAgICAgIHRyeSB7CiAgICAgICAgY29uc3QgYiA9IGF3"
    "YWl0IGFwaSgnL2FwaS9zeW5jL2JyaWRnZS1pbmZvJyk7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2JyaWRnZVNy"
    "Y0JhZGdlJykudGV4dENvbnRlbnQgPSBiLmVudl9vdmVycmlkZSA/ICdFTlYgS0VZJyA6ICdLRVkgUkVBRFknOwogICAgICAgIGRv"
    "Y3VtZW50LmdldEVsZW1lbnRCeUlkKCdicmlkZ2VSb3RhdGVCdG4nKS5kaXNhYmxlZCA9IEJvb2xlYW4oYi5lbnZfb3ZlcnJpZGUp"
    "OwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdicmlkZ2VLZXlJbicpLnZhbHVlID0gY2FjaGVkQnJpZGdlS2V5IHx8"
    "IGIua2V5X21hc2tlZCB8fCAn4oCi4oCi4oCi4oCi4oCi4oCi4oCi4oCiJzsKICAgICAgICBjb25zdCBvcmlnaW4gPSBsb2NhdGlv"
    "bi5vcmlnaW47CiAgICAgICAgY29uc3Qga0Rpc3AgPSBjYWNoZWRCcmlkZ2VLZXkgfHwgJzxZT1VSX0tFWT4nOwogICAgICAgIGRv"
    "Y3VtZW50LmdldEVsZW1lbnRCeUlkKCdicmlkZ2VDbWRCb3gnKS50ZXh0Q29udGVudCA9CiAgICAgICAgICBgcHl0aG9uIGxvY2Fs"
    "X3N5bmMucHkgLS11cmwgJHtvcmlnaW59IC0ta2V5ICR7a0Rpc3B9IC0tc291cmNlIHlhaG9vXG5gICsKICAgICAgICAgIGBweXRo"
    "b24gbG9jYWxfc3luYy5weSAtLXVybCAke29yaWdpbn0gLS1rZXkgJHtrRGlzcH0gLS1zb3VyY2UgbW9vbW9vYDsKICAgICAgfSBj"
    "YXRjaCB7fQogICAgfQoKICAgIGFzeW5jIGZ1bmN0aW9uIGNvcHlUZXh0U2FmZSh0eHQsIGxhYmVsKSB7CiAgICAgIHRyeSB7IGF3"
    "YWl0IG5hdmlnYXRvci5jbGlwYm9hcmQud3JpdGVUZXh0KHR4dCk7IHRvYXN0KGAke2xhYmVsfSBjb3BpZWQhYCk7IH0KICAgICAg"
    "Y2F0Y2ggeyBwcm9tcHQoYENvcHkgJHtsYWJlbH06YCwgdHh0KTsgfQogICAgfQoKICAgIGFzeW5jIGZ1bmN0aW9uIGxvYWRTY3Jl"
    "ZW5lcihmcm9tUG9sbD1mYWxzZSkgewogICAgICB0cnkgewogICAgICAgIGNvbnN0IGQgPSBhd2FpdCBhcGkoJy9hcGkvc2NyZWVu"
    "ZXInKTsKICAgICAgICBzdG9ja3MgPSBkLnN0b2NrcyB8fCBbXTsKICAgICAgICBtb2RlbCA9IGQubW9kZWwgfHwge307CiAgICAg"
    "ICAgYmVuY2htYXJrID0gZC5iZW5jaG1hcmsgfHwge307CiAgICAgICAgdGhyZXNob2xkcyA9IGQudGhyZXNob2xkcyB8fCB7fTsK"
    "ICAgICAgICB1cGRhdGVTeW5jQmFyKGQuc3luYywgZC5mdW5kX3N5bmMsIGQucXVldWUpOwogICAgICAgIGNvbnN0IGtlZXBQb2xs"
    "aW5nID0gQm9vbGVhbigKICAgICAgICAgIGQuc3luYz8ucnVubmluZyB8fCBkLmZ1bmRfc3luYz8ucnVubmluZyB8fAogICAgICAg"
    "ICAgKGQucXVldWU/LmF1dG9fZW5hYmxlZCAmJiAoZC5xdWV1ZT8udW5wcmljZWRfcGVuZGluZyA+IDAgfHwgZC5xdWV1ZT8ub2hs"
    "Y3ZfZW5yaWNoX3BlbmRpbmcgPiAwIHx8IGQucXVldWU/LmZ1bmRfY2FuZGlkYXRlc19wZW5kaW5nID4gMCkpCiAgICAgICAgKTsK"
    "ICAgICAgICBpZiAoa2VlcFBvbGxpbmcgJiYgIWZyb21Qb2xsKSBwb2xsU3luYygpOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1l"
    "bnRCeUlkKCdrbGNpUGlsbCcpLnRleHRDb250ZW50ID0gKGJlbmNobWFyay5wcmljZSAhPSBudWxsKQogICAgICAgICAgPyBgS0xD"
    "SSAke051bWJlcihiZW5jaG1hcmsucHJpY2UpLnRvRml4ZWQoMSl9ICgke2ZtdFBjdChiZW5jaG1hcmsucmV0MzBkLCAxLCB0cnVl"
    "KX0gMzBkKWAKICAgICAgICAgIDogJ0tMQ0k6IE5vdCBzeW5jZWQnOwogICAgICAgIHJlbmRlclNjcmVlbmVyKCk7CiAgICAgICAg"
    "aWYgKGFjdGl2ZVRhYiA9PT0gJ3Jpc2snICYmICFmcm9tUG9sbCkgcmVuZGVyUmlzaygpOwogICAgICAgIGlmIChhY3RpdmVUYWIg"
    "PT09ICdpbnRlbCcgJiYgIWZyb21Qb2xsKSBsb2FkTGVhcm5pbmcoKTsKICAgICAgfSBjYXRjaCAoZSkgeyB0b2FzdChlLm1lc3Nh"
    "Z2UsIHRydWUpOyB9CiAgICB9CgogICAgZnVuY3Rpb24gcmVuZGVyU2NyZWVuZXIoKSB7CiAgICAgIHVwZGF0ZVNlc3Npb24oKTsK"
    "ICAgICAgY29uc3QgcG9vbCA9IGdldFBvb2woKTsKICAgICAgY29uc3QgdXAgPSBwb29sLmZpbHRlcihzID0+IHMucHJpY2UgPT09"
    "IG51bGwgfHwgcy5wcmljZSA8PSAwKS5sZW5ndGg7CiAgICAgIGNvbnN0IG9rID0gcG9vbC5maWx0ZXIocyA9PiBzLnByaWNlID4g"
    "MCAmJiBzLnJpc2subGV2ZWwgPT09ICdPSycpLmxlbmd0aDsKICAgICAgY29uc3Qgd2EgPSBwb29sLmZpbHRlcihzID0+IHMucHJp"
    "Y2UgPiAwICYmIHMucmlzay5sZXZlbCA9PT0gJ1dBVENIJykubGVuZ3RoOwogICAgICBjb25zdCBiayA9IHBvb2wuZmlsdGVyKHMg"
    "PT4gcy5wcmljZSA+IDAgJiYgcy5yaXNrLmJsb2NrZWQpLmxlbmd0aDsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2Nu"
    "dE9rJykudGV4dENvbnRlbnQgPSBvazsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2NudFdhdGNoJykudGV4dENvbnRl"
    "bnQgPSB3YTsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2NudEJsaycpLnRleHRDb250ZW50ID0gYms7CiAgICAgIGRv"
    "Y3VtZW50LmdldEVsZW1lbnRCeUlkKCdjbnRVbnAnKS50ZXh0Q29udGVudCA9IHVwOwogICAgICBkb2N1bWVudC5xdWVyeVNlbGVj"
    "dG9yQWxsKCcuZ3NlZycpLmZvckVhY2goYiA9PiBiLnN0eWxlLmJvcmRlckNvbG9yID0gYi5kYXRhc2V0LmdmaWx0ZXIgPT09IGdh"
    "dGVGaWx0ZXIgPyAndmFyKC0tYnJhbmQpJyA6ICd0cmFuc3BhcmVudCcpOwoKICAgICAgLy8gU1RSSUNUIFRvcCBSYWRhcjogT05M"
    "WSBSaXNrLUdhdGUgcGFzc2VkIGNvdW50ZXJzIHdpdGggcmVhbCBjb252aWN0aW9uCiAgICAgIGNvbnN0IHRvcCA9IFsuLi5wb29s"
    "XS5maWx0ZXIocyA9PiBzLmVsaWdpYmxlICYmIHMuY29udiAhPT0gbnVsbCAmJiBzLnByaWNlID4gMCkKICAgICAgICAuc29ydCgo"
    "YSxiKSA9PiAoYi5zdGF0dXM9PT0nQlVZIFpPTkUnPzE6MCktKGEuc3RhdHVzPT09J0JVWSBaT05FJz8xOjApIHx8IChiLmNvbnZ8"
    "fDApLShhLmNvbnZ8fDApKVswXTsKICAgICAgY29uc3QgdHJFbCA9IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0b3BSYWRhcldy"
    "YXAnKTsKICAgICAgaWYgKHRvcCkgewogICAgICAgIHRyRWwuaW5uZXJIVE1MID0gYDxidXR0b24gdHlwZT0iYnV0dG9uIiBkYXRh"
    "LW9wZW49IiR7ZXNjKHRvcC50aWNrZXIpfSIgY2xhc3M9InctZnVsbCBmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWJldHdlZW4g"
    "Z2FwLTIgdGV4dC1sZWZ0Ij4KICAgICAgICAgIDxkaXYgY2xhc3M9Im1pbi13LTAiPgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJm"
    "bGV4IGl0ZW1zLWNlbnRlciBnYXAtMS41Ij4KICAgICAgICAgICAgICA8c3BhbiBjbGFzcz0idGV4dC1bOS41cHhdIGZvbnQtYm9s"
    "ZCB1cHBlcmNhc2UgdHJhY2tpbmctd2lkZXIiIHN0eWxlPSJjb2xvcjp2YXIoLS1vay1pbmspOyI+VG9wIEVsaWdpYmxlIFJhZGFy"
    "PC9zcGFuPgogICAgICAgICAgICAgICR7dG9wLnNoYXJpYWggPyBgPHNwYW4gY2xhc3M9InBpbGwiIHN0eWxlPSJiYWNrZ3JvdW5k"
    "OnZhcigtLW9rLXNvZnQpO2NvbG9yOnZhcigtLW9rLWluayk7Ij5TPC9zcGFuPmAgOiAnJ30KICAgICAgICAgICAgPC9kaXY+CiAg"
    "ICAgICAgICAgIDxwIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQteHMgZm9udC1leHRyYWJvbGQgdHJ1bmNhdGUgbXQtMC41Ij4k"
    "e2VzYyh0b3AudGlja2VyKX0gKCR7ZXNjKHRvcC5jb2RlKX0pIOKAoiAke2ZtdFJtKHRvcC5wcmljZSl9PC9wPgogICAgICAgICAg"
    "ICA8cCBjbGFzcz0idGV4dC1bMTBweF0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPkFEVFYgJHtmbXRBZHR2KHRvcC5h"
    "ZHR2Um0pfSDigKIgNTJXIEREICR7dG9wLmRyYXdkb3duNTJ3UGN0IT1udWxsPyctJyt0b3AuZHJhd2Rvd241MndQY3QudG9GaXhl"
    "ZCgxKSsnJSc6J04vQSd9PC9wPgogICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8ZGl2IGNsYXNzPSJ0ZXh0LXJpZ2h0IHNocmlu"
    "ay0wIj4KICAgICAgICAgICAgPHNwYW4gY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC1zbSBmb250LWV4dHJhYm9sZCIgc3R5bGU9"
    "ImNvbG9yOnZhcigtLW9rLWluayk7Ij4ke3RvcC5jb252fSU8L3NwYW4+CiAgICAgICAgICAgIDxwIGNsYXNzPSJ0ZXh0LVs5LjVw"
    "eF0gZm9udC1ib2xkIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij4ke2VzYyh0b3Auc3RhdHVzKX08L3A+CiAgICAgICAg"
    "ICA8L2Rpdj4KICAgICAgICA8L2J1dHRvbj5gOwogICAgICAgIHRyRWwucXVlcnlTZWxlY3RvcignYnV0dG9uJykub25jbGljayA9"
    "ICgpID0+IG9wZW5EZXRhaWwodG9wLnRpY2tlcik7CiAgICAgIH0gZWxzZSB7CiAgICAgICAgdHJFbC5pbm5lckhUTUwgPSBgPGRp"
    "diBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1iZXR3ZWVuIGdhcC0yIj4KICAgICAgICAgIDxkaXY+CiAgICAgICAg"
    "ICAgIDxwIGNsYXNzPSJ0ZXh0LVsxMC41cHhdIGZvbnQtYm9sZCI+Tm8gY291bnRlcnMgcGFzcyB0aGUgUmlzayBHYXRlIHlldDwv"
    "cD4KICAgICAgICAgICAgPHAgY2xhc3M9InRleHQtWzkuNXB4XSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+QXV0by1z"
    "eW5jIHB1bGxzIFlhaG9vIHByaWNlcyAmYW1wOyBsaXF1aWQgZnVuZGFtZW50YWxzIGluIGJhY2tncm91bmQg4oCUIHRhcCBTeW5j"
    "IHRvIGtpY2sgaW1tZWRpYXRlbHkuPC9wPgogICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8YnV0dG9uIGlkPSJyYWRhclN5bmND"
    "dGEiIHR5cGU9ImJ1dHRvbiIgY2xhc3M9InB4LTMgcHktMS41IHJvdW5kZWQteGwgdGV4dC1bMTBweF0gZm9udC1ib2xkIHRleHQt"
    "d2hpdGUgc2hyaW5rLTAiIHN0eWxlPSJiYWNrZ3JvdW5kLWNvbG9yOiNEOTA0MTY7Ij5TeW5jPC9idXR0b24+CiAgICAgICAgPC9k"
    "aXY+YDsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgncmFkYXJTeW5jQ3RhJykub25jbGljayA9IHRyaWdnZXJGdWxs"
    "U3luYzsKICAgICAgfQoKICAgICAgLy8gQ2F0ZWdvcmllcwogICAgICBjb25zdCBjYXRzID0gWydBbGwnLCAuLi5BcnJheS5mcm9t"
    "KG5ldyBTZXQoc3RvY2tzLm1hcChzID0+IHMuY2F0ZWdvcnkpKSldOwogICAgICBjb25zdCBjQm94ID0gZG9jdW1lbnQuZ2V0RWxl"
    "bWVudEJ5SWQoJ2NhdENoaXBzJyk7CiAgICAgIGNCb3guaW5uZXJIVE1MID0gY2F0cy5tYXAoYyA9PiBgPGJ1dHRvbiB0eXBlPSJi"
    "dXR0b24iIGRhdGEtY2F0PSIke2VzYyhjKX0iIGNsYXNzPSJzaHJpbmstMCBweC0zIHB5LTEgcm91bmRlZC1mdWxsIHRleHQtWzEw"
    "LjVweF0gZm9udC1zZW1pYm9sZCIgc3R5bGU9ImJhY2tncm91bmQtY29sb3I6JHtjPT09YWN0aXZlQ2F0PycjRDkwNDE2JzondmFy"
    "KC0tc3VyZmFjZSknfTtjb2xvcjoke2M9PT1hY3RpdmVDYXQ/JyNGRkYnOid2YXIoLS1zdWJ0ZXh0KSd9O2JvcmRlcjoxcHggc29s"
    "aWQgdmFyKC0tYm9yZGVyKTsiPiR7ZXNjKGMpfTwvYnV0dG9uPmApLmpvaW4oJycpOwogICAgICBjQm94LnF1ZXJ5U2VsZWN0b3JB"
    "bGwoJ2J1dHRvbicpLmZvckVhY2goYiA9PiBiLm9uY2xpY2sgPSAoKSA9PiB7IGFjdGl2ZUNhdCA9IGIuZGF0YXNldC5jYXQ7IHJl"
    "bmRlclNjcmVlbmVyKCk7IH0pOwoKICAgICAgLy8gVmlldyBidG5zCiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJy52"
    "aWV3LWJ0bicpLmZvckVhY2goYiA9PiB7CiAgICAgICAgYi5zdHlsZS5iYWNrZ3JvdW5kQ29sb3IgPSBiLmRhdGFzZXQudmlldyA9"
    "PT0gdmlld01vZGUgPyAndmFyKC0tc3VyZmFjZS0yKScgOiAndHJhbnNwYXJlbnQnOwogICAgICAgIGIuc3R5bGUuY29sb3IgPSBi"
    "LmRhdGFzZXQudmlldyA9PT0gdmlld01vZGUgPyAndmFyKC0tdGV4dCknIDogJ3ZhcigtLXN1YnRleHQpJzsKICAgICAgfSk7Cgog"
    "ICAgICBjb25zdCBxID0gc2VhcmNoUS50cmltKCkudG9Mb3dlckNhc2UoKTsKICAgICAgY29uc3QgZmlsdGVyZWQgPSBwb29sLmZp"
    "bHRlcihzID0+IHsKICAgICAgICBpZiAoYWN0aXZlQ2F0ICE9PSAnQWxsJyAmJiBzLmNhdGVnb3J5ICE9PSBhY3RpdmVDYXQpIHJl"
    "dHVybiBmYWxzZTsKICAgICAgICBpZiAoZ2F0ZUZpbHRlciA9PT0gJ0VMSUdJQkxFJyAmJiAhKHMucHJpY2UgPiAwICYmIHMucmlz"
    "ay5sZXZlbCA9PT0gJ09LJykpIHJldHVybiBmYWxzZTsKICAgICAgICBpZiAoZ2F0ZUZpbHRlciA9PT0gJ1dBVENIJyAmJiAhKHMu"
    "cHJpY2UgPiAwICYmIHMucmlzay5sZXZlbCA9PT0gJ1dBVENIJykpIHJldHVybiBmYWxzZTsKICAgICAgICBpZiAoZ2F0ZUZpbHRl"
    "ciA9PT0gJ0JMT0NLRUQnICYmICEocy5wcmljZSA+IDAgJiYgcy5yaXNrLmJsb2NrZWQpKSByZXR1cm4gZmFsc2U7CiAgICAgICAg"
    "aWYgKGdhdGVGaWx0ZXIgPT09ICdVTlBSSUNFRCcgJiYgcy5wcmljZSAhPT0gbnVsbCAmJiBzLnByaWNlID4gMCkgcmV0dXJuIGZh"
    "bHNlOwogICAgICAgIGlmIChxICYmICEoYCR7cy50aWNrZXJ9ICR7cy5jb2RlfSAke3MubmFtZX0gJHtzLmNhdGVnb3J5fWApLnRv"
    "TG93ZXJDYXNlKCkuaW5jbHVkZXMocSkpIHJldHVybiBmYWxzZTsKICAgICAgICByZXR1cm4gdHJ1ZTsKICAgICAgfSk7CiAgICAg"
    "IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdsaXN0Q291bnQnKS50ZXh0Q29udGVudCA9IGZpbHRlcmVkLmxlbmd0aDsKICAgICAg"
    "Y29uc3QgZlBhcnRzID0gW107CiAgICAgIGlmIChzaGFyaWFoT25seSkgZlBhcnRzLnB1c2goJ1NoYXJpYWgnKTsKICAgICAgaWYg"
    "KGdhdGVGaWx0ZXIgIT09ICdBTEwnKSBmUGFydHMucHVzaChnYXRlRmlsdGVyID09PSAnVU5QUklDRUQnID8gJ05vIFByaWNlJyA6"
    "IGdhdGVGaWx0ZXIpOwogICAgICBpZiAoYWN0aXZlQ2F0ICE9PSAnQWxsJykgZlBhcnRzLnB1c2goYWN0aXZlQ2F0KTsKICAgICAg"
    "ZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2FjdGl2ZUZpbHRlck5vdGUnKS50ZXh0Q29udGVudCA9IGZQYXJ0cy5sZW5ndGggPyBg"
    "wrcgJHtmUGFydHMuam9pbignIMK3ICcpfWAgOiAnJzsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2NsZWFyR2F0ZUJ0"
    "bicpLmNsYXNzTGlzdC50b2dnbGUoJ2hpZGRlbicsIGdhdGVGaWx0ZXIgPT09ICdBTEwnICYmIGFjdGl2ZUNhdCA9PT0gJ0FsbCcp"
    "OwoKICAgICAgY29uc3QgY29udCA9IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzdG9ja0NvbnRhaW5lcicpLCBlbXAgPSBkb2N1"
    "bWVudC5nZXRFbGVtZW50QnlJZCgnc2NyZWVuZXJFbXB0eScpOwogICAgICBpZiAoIWZpbHRlcmVkLmxlbmd0aCkgeyBjb250Lmlu"
    "bmVySFRNTCA9ICcnOyBlbXAuY2xhc3NMaXN0LnJlbW92ZSgnaGlkZGVuJyk7IHJldHVybjsgfQogICAgICBlbXAuY2xhc3NMaXN0"
    "LmFkZCgnaGlkZGVuJyk7CiAgICAgIGNvbnN0IGlzR3JpZCA9IHZpZXdNb2RlID09PSAnZ3JpZCc7CiAgICAgIGNvbnQuY2xhc3NO"
    "YW1lID0gaXNHcmlkID8gJ2dyaWQgZ3JpZC1jb2xzLTIgZ2FwLTInIDogJ3NwYWNlLXktMic7CiAgICAgIGNvbnQuaW5uZXJIVE1M"
    "ID0gZmlsdGVyZWQubWFwKHMgPT4gewogICAgICAgIGNvbnN0IGNoZ0NvbCA9IChzLmNoYW5nZVBjdCA/PyAwKSA+PSAwID8gJ3Zh"
    "cigtLW9rLWluayknIDogJ3ZhcigtLWJsay1pbmspJzsKICAgICAgICBjb25zdCBzaFBpbGwgPSBzLnNoYXJpYWggPyBgPHNwYW4g"
    "Y2xhc3M9InBpbGwiIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLW9rLXNvZnQpO2NvbG9yOnZhcigtLW9rLWluayk7Ij5TPC9zcGFu"
    "PmAgOiAnJzsKICAgICAgICBjb25zdCBkZFR4dCA9IHMuZHJhd2Rvd241MndQY3QgIT0gbnVsbCA/IGBERCAtJHtzLmRyYXdkb3du"
    "NTJ3UGN0LnRvRml4ZWQoMCl9JWAgOiAnNTJXIOKAlCc7CiAgICAgICAgaWYgKGlzR3JpZCkgewogICAgICAgICAgcmV0dXJuIGA8"
    "YXJ0aWNsZSBkYXRhLW9wZW49IiR7ZXNjKHMudGlja2VyKX0iIGNsYXNzPSJjYXJkIGNhcmQtdGFwIGZhZGUtdXAgcm91bmRlZC0y"
    "eGwgcC0zIGN1cnNvci1wb2ludGVyIHNwYWNlLXktMS41Ij4KICAgICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50"
    "ZXIganVzdGlmeS1iZXR3ZWVuIj4KICAgICAgICAgICAgICA8ZGl2IGNsYXNzPSJ3LTggaC04IHJvdW5kZWQteGwgZmxleCBpdGVt"
    "cy1jZW50ZXIganVzdGlmeS1jZW50ZXIgZm9udC1ib2xkIHRleHQtWzEwcHhdIiBzdHlsZT0iYmFja2dyb3VuZDoke2VzYyhzLmJn"
    "KX07Y29sb3I6JHtlc2Mocy5mZyl9OyI+JHtlc2Mocy5sb2dvKX08L2Rpdj4KICAgICAgICAgICAgICAke2dhdGVCYWRnZShzLnJp"
    "c2subGV2ZWwpfQogICAgICAgICAgICA8L2Rpdj4KICAgICAgICAgICAgPHAgY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC14cyBm"
    "b250LWV4dHJhYm9sZCB0cnVuY2F0ZSI+JHtlc2Mocy50aWNrZXIucmVwbGFjZSgnLktMJywnJykpfSAke3NoUGlsbH08L3A+CiAg"
    "ICAgICAgICAgIDxwIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQtc20gZm9udC1ib2xkIj4ke2ZtdFJtKHMucHJpY2UpfSA8c3Bh"
    "biBjbGFzcz0idGV4dC1bOS41cHhdIiBzdHlsZT0iY29sb3I6JHtjaGdDb2x9OyI+JHtmbXRQY3Qocy5jaGFuZ2VQY3QsMSx0cnVl"
    "KX08L3NwYW4+PC9wPgogICAgICAgICAgICA8cCBjbGFzcz0idGV4dC1bOS41cHhdIGZvbnQtbW9uby1udW0gdHJ1bmNhdGUiIHN0"
    "eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPiR7ZGRUeHR9IOKAoiAke3MuY29udiE9PW51bGw/J0NvbnYgJytzLmNvbnYrJyUn"
    "OidOL0EnfTwvcD4KICAgICAgICAgIDwvYXJ0aWNsZT5gOwogICAgICAgIH0KICAgICAgICByZXR1cm4gYDxhcnRpY2xlIGRhdGEt"
    "b3Blbj0iJHtlc2Mocy50aWNrZXIpfSIgY2xhc3M9ImNhcmQgY2FyZC10YXAgZmFkZS11cCByb3VuZGVkLTJ4bCBwLTMgY3Vyc29y"
    "LXBvaW50ZXIgc3BhY2UteS0yIj4KICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGp1c3RpZnktYmV0d2Vl"
    "biBnYXAtMiI+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXggaXRlbXMtY2VudGVyIGdhcC0yLjUgbWluLXctMCI+CiAgICAg"
    "ICAgICAgICAgPGRpdiBjbGFzcz0idy0xMCBoLTEwIHJvdW5kZWQteGwgZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1jZW50ZXIg"
    "Zm9udC1ib2xkIHRleHQteHMgc2hyaW5rLTAiIHN0eWxlPSJiYWNrZ3JvdW5kOiR7ZXNjKHMuYmcpfTtjb2xvcjoke2VzYyhzLmZn"
    "KX07Ij4ke2VzYyhzLmxvZ28pfTwvZGl2PgogICAgICAgICAgICAgIDxkaXYgY2xhc3M9Im1pbi13LTAiPgogICAgICAgICAgICAg"
    "ICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIgZ2FwLTEgZmxleC13cmFwIj4KICAgICAgICAgICAgICAgICAgPHNwYW4g"
    "Y2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC14cyBmb250LWV4dHJhYm9sZCI+JHtlc2Mocy50aWNrZXIpfTwvc3Bhbj4KICAgICAg"
    "ICAgICAgICAgICAgJHtzLmNvZGUgJiYgcy50aWNrZXIucmVwbGFjZSgnLktMJywnJykgIT09IHMuY29kZSA/IGA8c3BhbiBjbGFz"
    "cz0idGV4dC1bOS41cHhdIGZvbnQtbW9uby1udW0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPiR7ZXNjKHMuY29kZSl9"
    "PC9zcGFuPmAgOiAnJ30KICAgICAgICAgICAgICAgICAgJHtzaFBpbGx9CiAgICAgICAgICAgICAgICAgICR7Z2F0ZUJhZGdlKHMu"
    "cmlzay5sZXZlbCl9CiAgICAgICAgICAgICAgICA8L2Rpdj4KICAgICAgICAgICAgICAgIDxwIGNsYXNzPSJ0ZXh0LVsxMXB4XSB0"
    "cnVuY2F0ZSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+JHtlc2Mocy5uYW1lKX0g4oCiICR7ZXNjKHMuY2F0ZWdvcnkp"
    "fTwvcD4KICAgICAgICAgICAgICA8L2Rpdj4KICAgICAgICAgICAgPC9kaXY+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9InRleHQt"
    "cmlnaHQgc2hyaW5rLTAiPgogICAgICAgICAgICAgIDxwIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQtc20gZm9udC1leHRyYWJv"
    "bGQiPiR7Zm10Um0ocy5wcmljZSl9PC9wPgogICAgICAgICAgICAgIDxwIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQtWzEwcHhd"
    "IGZvbnQtYm9sZCIgc3R5bGU9ImNvbG9yOiR7Y2hnQ29sfTsiPiR7Zm10UGN0KHMuY2hhbmdlUGN0LDEsdHJ1ZSl9PC9wPgogICAg"
    "ICAgICAgICA8L2Rpdj4KICAgICAgICAgIDwvZGl2PgogICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIganVz"
    "dGlmeS1iZXR3ZWVuIGdhcC0yIHB0LTEuNSBib3JkZXItdCIgc3R5bGU9ImJvcmRlci1jb2xvcjp2YXIoLS1ib3JkZXIpOyI+CiAg"
    "ICAgICAgICAgIDxkaXYgY2xhc3M9InRleHQtWzkuNXB4XSBmb250LW1vbm8tbnVtIHRydW5jYXRlIiBzdHlsZT0iY29sb3I6dmFy"
    "KC0tc3VidGV4dCk7Ij4KICAgICAgICAgICAgICAke3Mucmlzay5ibG9ja2VkID8gYDxzcGFuIHN0eWxlPSJjb2xvcjp2YXIoLS1i"
    "bGstaW5rKTtmb250LXdlaWdodDo3MDA7Ij4ke2VzYyhzLnJpc2sucHJpbWFyeVJlYXNvbil9PC9zcGFuPmAgOiBgJHtkZFR4dH0g"
    "wrcgQURUViAke2ZtdEFkdHYocy5hZHR2Um0pfSDCtyBSU0kgJHtzLnJzaTE0Pz8n4oCUJ30gwrcgJHtzLmNvbnYhPT1udWxsPydD"
    "b252ICcrcy5jb252KyclJzonTi9BJ31gfQogICAgICAgICAgICA8L2Rpdj4KICAgICAgICAgICAgJHtzcGFya1NWRyhzLnNwYXJr"
    "LCBzLnJpc2subGV2ZWwpfQogICAgICAgICAgPC9kaXY+CiAgICAgICAgPC9hcnRpY2xlPmA7CiAgICAgIH0pLmpvaW4oJycpOwog"
    "ICAgICBjb250LnF1ZXJ5U2VsZWN0b3JBbGwoJ2FydGljbGVbZGF0YS1vcGVuXScpLmZvckVhY2goZWwgPT4gZWwub25jbGljayA9"
    "ICgpID0+IG9wZW5EZXRhaWwoZWwuZGF0YXNldC5vcGVuKSk7CiAgICB9CgogICAgYXN5bmMgZnVuY3Rpb24gb3BlbkRldGFpbCh0"
    "aWNrZXIsIGZvcmNlUmVmcmVzaD1mYWxzZSkgewogICAgICBjdXJyZW50RGV0YWlsVGlja2VyID0gdGlja2VyOwogICAgICBjb25z"
    "dCBtb2RhbCA9IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdkZXRhaWxNb2RhbCcpLCBiZyA9IGRvY3VtZW50LmdldEVsZW1lbnRC"
    "eUlkKCdkZXRhaWxCZycpLCBwYW4gPSBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnZGV0YWlsUGFuZWwnKTsKICAgICAgbW9kYWwu"
    "Y2xhc3NMaXN0LnJlbW92ZSgnaGlkZGVuJyk7IGRvY3VtZW50LmJvZHkuc3R5bGUub3ZlcmZsb3cgPSAnaGlkZGVuJzsKICAgICAg"
    "cmVxdWVzdEFuaW1hdGlvbkZyYW1lKCgpID0+IHsgYmcuY2xhc3NMaXN0LnJlbW92ZSgnb3BhY2l0eS0wJyk7IHBhbi5jbGFzc0xp"
    "c3QucmVtb3ZlKCd0cmFuc2xhdGUteS1mdWxsJywnb3BhY2l0eS0wJyk7IH0pOwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJ"
    "ZCgnZGV0YWlsQm9keScpLmlubmVySFRNTCA9IGA8cCBjbGFzcz0idGV4dC14cyBweS04IHRleHQtY2VudGVyIiBzdHlsZT0iY29s"
    "b3I6dmFyKC0tc3VidGV4dCk7Ij5Mb2FkaW5nIHJlYWwgbWV0cmljcyAmYW1wOyBSaXNrIEdhdGUgZm9yICR7ZXNjKHRpY2tlcil9"
    "Li4uPC9wPmA7CiAgICAgIHRyeSB7CiAgICAgICAgY29uc3QgZCA9IGF3YWl0IGFwaShgL2FwaS9mdW5kYW1lbnRhbHMvJHtlbmNv"
    "ZGVVUklDb21wb25lbnQodGlja2VyKX0ke2ZvcmNlUmVmcmVzaD8nP3JlZnJlc2g9dHJ1ZSc6Jyd9YCk7CiAgICAgICAgaWYgKGN1"
    "cnJlbnREZXRhaWxUaWNrZXIgIT09IHRpY2tlcikgcmV0dXJuOwogICAgICAgIGNvbnN0IHMgPSBkLnN0b2NrLCBmID0gZC5mdW5k"
    "YW1lbnRhbHMsIHFyID0gZC5xciwgcGlsID0gcy5waWxsYXJzLCByYXcgPSBmPy5yYXcgfHwge307CiAgICAgICAgY29uc3QgZnZU"
    "ZXh0ID0gKHMuZmFpckxvdyAmJiBzLmZhaXJIaWdoICYmIHMuZmFpclZhbHVlU291cmNlICE9PSAnbm9uZScpCiAgICAgICAgICA/"
    "IGAke2ZtdFJtKHMuZmFpckxvdyl94oCTJHtmbXRSbShzLmZhaXJIaWdoKX0gKCR7cy5mYWlyVmFsdWVTb3VyY2U9PT0neWFob29f"
    "Y29uc2Vuc3VzJz8nQW5hbHlzdCc6J0NTVid9KWAKICAgICAgICAgIDogJ04vQSAobm8gY29uc2Vuc3VzL0NTViBGViknOwoKICAg"
    "ICAgICBjb25zdCBjaGVja3NIdG1sID0gKHMucmlzay5jaGVja3MgfHwgW10pLm1hcChjID0+IHsKICAgICAgICAgIGNvbnN0IGNv"
    "bCA9IGMuc3RhdHVzPT09J1BBU1MnPyd2YXIoLS1vay1pbmspJzooYy5zdGF0dXM9PT0nV0FUQ0gnPyd2YXIoLS13YXRjaC1pbmsp"
    "JzondmFyKC0tYmxrLWluayknKTsKICAgICAgICAgIGNvbnN0IGJnYyA9IGMuc3RhdHVzPT09J1BBU1MnPyd2YXIoLS1vay1zb2Z0"
    "KSc6KGMuc3RhdHVzPT09J1dBVENIJz8ndmFyKC0td2F0Y2gtc29mdCknOid2YXIoLS1ibGstc29mdCknKTsKICAgICAgICAgIHJl"
    "dHVybiBgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1zdGFydCBqdXN0aWZ5LWJldHdlZW4gZ2FwLTIgdGV4dC1bMTAuNXB4XSBweS0x"
    "Ij4KICAgICAgICAgICAgPHNwYW4gY2xhc3M9ImZvbnQtc2VtaWJvbGQiPiR7ZXNjKGMucnVsZSl9PC9zcGFuPgogICAgICAgICAg"
    "ICA8ZGl2IGNsYXNzPSJ0ZXh0LXJpZ2h0Ij48c3BhbiBjbGFzcz0icGlsbCIgc3R5bGU9ImJhY2tncm91bmQ6JHtiZ2N9O2NvbG9y"
    "OiR7Y29sfTsiPiR7ZXNjKGMuc3RhdHVzKX08L3NwYW4+IDxzcGFuIGNsYXNzPSJ0ZXh0LVsxMHB4XSBtbC0xIiBzdHlsZT0iY29s"
    "b3I6dmFyKC0tc3VidGV4dCk7Ij4ke2VzYyhjLmRldGFpbCl9PC9zcGFuPjwvZGl2PgogICAgICAgICAgPC9kaXY+YDsKICAgICAg"
    "ICB9KS5qb2luKCcnKTsKCiAgICAgICAgY29uc3QgcXJSZkh0bWwgPSAocXIgJiYgcXIucmVkRmxhZ3MgJiYgcXIucmVkRmxhZ3Mu"
    "bGVuZ3RoKQogICAgICAgICAgPyBgPGRpdiBjbGFzcz0icm91bmRlZC14bCBwLTIuNSBzcGFjZS15LTEgdGV4dC1bMTBweF0iIHN0"
    "eWxlPSJiYWNrZ3JvdW5kOnZhcigtLWJsay1zb2Z0KTtjb2xvcjp2YXIoLS1ibGstaW5rKTsiPgogICAgICAgICAgICAgIDxwIGNs"
    "YXNzPSJmb250LWV4dHJhYm9sZCB1cHBlcmNhc2UiPlFSIERpc3RyZXNzIFJlZCBGbGFncyBEZXRlY3RlZCAoJHtxci5yZWRGbGFn"
    "cy5sZW5ndGh9KTwvcD4KICAgICAgICAgICAgICAke3FyLnJlZEZsYWdzLm1hcCh4PT5gPHA+PHN0cm9uZz4ke2VzYyh4LmNvZGUp"
    "fTo8L3N0cm9uZz4gJHtlc2MoeC5zbmlwcGV0KX08L3A+YCkuam9pbignJyl9CiAgICAgICAgICAgIDwvZGl2PmAgOiAnJzsKCiAg"
    "ICAgICAgY29uc3QgcXJFeHRIdG1sID0gcXIgPyBgPGRpdiBjbGFzcz0icm91bmRlZC14bCBwLTIuNSBzcGFjZS15LTEgdGV4dC1b"
    "MTBweF0iIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UpOyI+CiAgICAgICAgICAgIDxwIGNsYXNzPSJmb250LW1vbm8t"
    "bnVtIHRleHQtWzlweF0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPiR7ZXNjKHFyLmZpbGVuYW1lKX0g4oCiICR7cXIu"
    "cGFnZXNSZWFkfS8ke3FyLnRvdGFsUGFnZXN9cCDigKIgJHtlc2MocXIudXBsb2FkZWRBdCl9PC9wPgogICAgICAgICAgICA8cD48"
    "c3Ryb25nPk9yZGVyIEJvb2s6PC9zdHJvbmc+ICR7ZXNjKHFyLmV4dHJhY3Q/Lm9yZGVyQm9vayB8fCAn4oCUJyl9PC9wPgogICAg"
    "ICAgICAgICA8cD48c3Ryb25nPkRpdmlkZW5kOjwvc3Ryb25nPiAke2VzYyhxci5leHRyYWN0Py5kaXZpZGVuZCB8fCAn4oCUJyl9"
    "PC9wPgogICAgICAgICAgICA8cD48c3Ryb25nPkJvcnJvd2luZ3M6PC9zdHJvbmc+ICR7ZXNjKHFyLmV4dHJhY3Q/LmJvcnJvd2lu"
    "Z3MgfHwgJ+KAlCcpfTwvcD4KICAgICAgICAgICAgPHA+PHN0cm9uZz5PdXRsb29rOjwvc3Ryb25nPiAke2VzYyhxci5leHRyYWN0"
    "Py5vdXRsb29rIHx8ICfigJQnKX08L3A+CiAgICAgICAgICA8L2Rpdj5gIDogYDxwIGNsYXNzPSJ0ZXh0LVsxMHB4XSIgc3R5bGU9"
    "ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+VXBsb2FkIG9mZmljaWFsIEJ1cnNhIFBERiBRUiB0byBzY2FuIFBOMTcvbGl0aWdhdGlv"
    "bi9zdWt1ayBkZWZhdWx0cyAmYW1wOyBleHRyYWN0IG9yZGVyIGJvb2suPC9wPmA7CgogICAgICAgIGNvbnN0IHNtID0gcGlsLnNl"
    "Y3Rvck1vZGVsOwogICAgICAgIGNvbnN0IGZ1bmRHcmlkID0gc20gPT09ICdCQU5LJyA/IFsKICAgICAgICAgIFsnUk9FJywgcmF3"
    "LnJvZV0sIFsnUHJvZml0IE1hcmdpbicsIHJhdy5wcm9maXRNYXJnaW5dLCBbJ1JldmVudWUnLCByYXcucmV2ZW51ZV0sCiAgICAg"
    "ICAgICBbJ05ldCBJbmNvbWUnLCByYXcubmV0SW5jb21lXSwgWydQL0IgUmF0aW8nLCBzLnBiIT1udWxsP3MucGIudG9GaXhlZCgy"
    "KSsneCc6J04vQSddLCBbJ0Rpdi4gWWllbGQnLCBmbXRQY3Qocy5kaXZZaWVsZFBjdCwyKV0sCiAgICAgICAgXSA6IHNtID09PSAn"
    "UkVJVCcgPyBbCiAgICAgICAgICBbJ0Rpdi4gWWllbGQnLCBmbXRQY3Qocy5kaXZZaWVsZFBjdCwyKV0sIFsnR2VhcmluZyAoRC9B"
    "KScsIHJhdy5nZWFyaW5nXSwgWydQL0IgUmF0aW8nLCBzLnBiIT1udWxsP3MucGIudG9GaXhlZCgyKSsneCc6J04vQSddLAogICAg"
    "ICAgICAgWydPcC4gQ2FzaCBGbG93JywgcmF3Lm9wZXJhdGluZ0Nhc2hmbG93XSwgWydSZXZlbnVlJywgcmF3LnJldmVudWVdLCBb"
    "J05ldCBJbmNvbWUnLCByYXcubmV0SW5jb21lXSwKICAgICAgICBdIDogWwogICAgICAgICAgWydST0lDIE1lZGlhbicsIHJhdy5y"
    "b2ljTWVkaWFuXSwgWydDRk8gLyBOZXQgSW5jJywgcmF3LmNmb1RvTmldLCBbJ0ZyZWUgQ2FzaCBGbG93JywgcmF3LmZjZl0sCiAg"
    "ICAgICAgICBbJ0ludC4gQ292ICgtMzAlKScsIHJhdy5pbnRlcmVzdENvdmVyYWdlID8gYCR7cmF3LmludGVyZXN0Q292ZXJhZ2V9"
    "ICR7cmF3LnN0cmVzczMwUGFzcz09PXRydWU/J+Kckyc6KHJhdy5zdHJlc3MzMFBhc3M9PT1mYWxzZT8n4pqgJzonJyl9YCA6ICfi"
    "gJQnXSwKICAgICAgICAgIFsnUmVjZWl2YWJsZXMgWW9ZJywgcmF3LnJlY2VpdmFibGVzQWxlcnQgPyBgJHtyYXcucmVjZWl2YWJs"
    "ZXNHcm93dGh9IOKaoGAgOiAocmF3LnJlY2VpdmFibGVzR3Jvd3RoIHx8ICfigJQnKV0sCiAgICAgICAgICBbJ09wLiBNYXJnaW4n"
    "LCByYXcub3BNYXJnaW4gfHwgcmF3LnByb2ZpdE1hcmdpbiB8fCAn4oCUJ10sCiAgICAgICAgXTsKCiAgICAgICAgZG9jdW1lbnQu"
    "Z2V0RWxlbWVudEJ5SWQoJ2RldGFpbEJvZHknKS5pbm5lckhUTUwgPSBgCiAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1z"
    "LXN0YXJ0IGp1c3RpZnktYmV0d2VlbiBnYXAtMiI+CiAgICAgICAgICAgIDxkaXY+CiAgICAgICAgICAgICAgPGRpdiBjbGFzcz0i"
    "ZmxleCBpdGVtcy1jZW50ZXIgZ2FwLTEuNSBmbGV4LXdyYXAiPgogICAgICAgICAgICAgICAgJHtnYXRlQmFkZ2Uocy5yaXNrLmxl"
    "dmVsKX0KICAgICAgICAgICAgICAgICR7cy5zaGFyaWFoID8gYDxzcGFuIGNsYXNzPSJwaWxsIiBzdHlsZT0iYmFja2dyb3VuZDp2"
    "YXIoLS1vay1zb2Z0KTtjb2xvcjp2YXIoLS1vay1pbmspOyI+U0hBUklBSDwvc3Bhbj5gIDogJyd9CiAgICAgICAgICAgICAgICA8"
    "c3BhbiBjbGFzcz0icGlsbCIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFjZS0yKTtjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsi"
    "PiR7ZXNjKHNtKX08L3NwYW4+CiAgICAgICAgICAgICAgPC9kaXY+CiAgICAgICAgICAgICAgPGgyIGNsYXNzPSJmb250LW1vbm8t"
    "bnVtIHRleHQtbGcgZm9udC1leHRyYWJvbGQgbXQtMSI+JHtlc2Mocy50aWNrZXIpfSA8c3BhbiBjbGFzcz0idGV4dC14cyBmb250"
    "LXNlbWlib2xkIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij4oJHtlc2Mocy5jb2RlKX0pPC9zcGFuPjwvaDI+CiAgICAg"
    "ICAgICAgICAgPHAgY2xhc3M9InRleHQteHMiIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPiR7ZXNjKHMubmFtZSl9IOKA"
    "oiAke2VzYyhzLmNhdGVnb3J5KX08L3A+CiAgICAgICAgICAgIDwvZGl2PgogICAgICAgICAgICA8YnV0dG9uIGlkPSJjbG9zZURl"
    "dEJ0biIgdHlwZT0iYnV0dG9uIiBjbGFzcz0idy04IGgtOCByb3VuZGVkLWZ1bGwgZm9udC1ib2xkIHRleHQteHMiIHN0eWxlPSJi"
    "YWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UtMik7Ij7inJU8L2J1dHRvbj4KICAgICAgICAgIDwvZGl2PgoKICAgICAgICAgIDxkaXYg"
    "Y2xhc3M9InJvdW5kZWQtMnhsIHAtMyBncmlkIGdyaWQtY29scy0zIGdhcC0yIHRleHQtY2VudGVyIiBzdHlsZT0iYmFja2dyb3Vu"
    "ZDp2YXIoLS1zdXJmYWNlLTIpOyI+CiAgICAgICAgICAgIDxkaXY+PHAgY2xhc3M9InRleHQtWzlweF0gdXBwZXJjYXNlIiBzdHls"
    "ZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5QcmljZTwvcD48cCBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LXNtIGZvbnQtZXh0"
    "cmFib2xkIj4ke2ZtdFJtKHMucHJpY2UpfTwvcD48cCBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LVs5LjVweF0iIHN0eWxlPSJj"
    "b2xvcjokeyhzLmNoYW5nZVBjdD8/MCk+PTA/J3ZhcigtLW9rLWluayknOid2YXIoLS1ibGstaW5rKSd9OyI+JHtmbXRQY3Qocy5j"
    "aGFuZ2VQY3QsMSx0cnVlKX08L3A+PC9kaXY+CiAgICAgICAgICAgIDxkaXY+PHAgY2xhc3M9InRleHQtWzlweF0gdXBwZXJjYXNl"
    "IiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij41MlcgREQ8L3A+PHAgY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC1zbSBm"
    "b250LWV4dHJhYm9sZCI+JHtzLmRyYXdkb3duNTJ3UGN0IT1udWxsPyctJytzLmRyYXdkb3duNTJ3UGN0LnRvRml4ZWQoMSkrJyUn"
    "OidOL0EnfTwvcD48cCBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LVs5cHhdIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7"
    "Ij4ke2ZtdFJtKHMubG93NTJ3KX3igJMke2ZtdFJtKHMuaGlnaDUydyl9PC9wPjwvZGl2PgogICAgICAgICAgICA8ZGl2PjxwIGNs"
    "YXNzPSJ0ZXh0LVs5cHhdIHVwcGVyY2FzZSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+QURUViAoMjBEKTwvcD48cCBj"
    "bGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LXNtIGZvbnQtZXh0cmFib2xkIj4ke2ZtdEFkdHYocy5hZHR2Um0pfTwvcD48cCBjbGFz"
    "cz0iZm9udC1tb25vLW51bSB0ZXh0LVs5cHhdIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5SU0kgJHtzLnJzaTE0Pz8n"
    "Ti9BJ308L3A+PC9kaXY+CiAgICAgICAgICA8L2Rpdj4KCiAgICAgICAgICA8ZGl2IGNsYXNzPSJyb3VuZGVkLTJ4bCBwLTMgc3Bh"
    "Y2UteS0xIHRleHQtWzEwLjVweF0iIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UtMik7Ij4KICAgICAgICAgICAgPGRp"
    "diBjbGFzcz0iZmxleCBqdXN0aWZ5LWJldHdlZW4iPjxzcGFuIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPlAvRSDigKIg"
    "UC9CIOKAoiBZaWVsZDwvc3Bhbj48c3BhbiBjbGFzcz0iZm9udC1tb25vLW51bSBmb250LWJvbGQiPiR7cy5wZSE9bnVsbD9zLnBl"
    "LnRvRml4ZWQoMSkrJ3gnOidOL0EnfSDigKIgJHtzLnBiIT1udWxsP3MucGIudG9GaXhlZCgyKSsneCc6J04vQSd9IOKAoiAke2Zt"
    "dFBjdChzLmRpdllpZWxkUGN0LDIpfTwvc3Bhbj48L2Rpdj4KICAgICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBqdXN0aWZ5LWJl"
    "dHdlZW4iPjxzcGFuIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPkZhaXIgVmFsdWUgQmFuZDwvc3Bhbj48c3BhbiBjbGFz"
    "cz0iZm9udC1tb25vLW51bSBmb250LWJvbGQiPiR7ZXNjKGZ2VGV4dCl9PC9zcGFuPjwvZGl2PgogICAgICAgICAgICA8ZGl2IGNs"
    "YXNzPSJmbGV4IGp1c3RpZnktYmV0d2VlbiI+PHNwYW4gc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+RU1BMjAgLyBFTUE1"
    "MDwvc3Bhbj48c3BhbiBjbGFzcz0iZm9udC1tb25vLW51bSBmb250LWJvbGQiPiR7Zm10Um0ocy5lbWEyMCl9IC8gJHtmbXRSbShz"
    "LmVtYTUwKX08L3NwYW4+PC9kaXY+CiAgICAgICAgICA8L2Rpdj4KCiAgICAgICAgICA8ZGl2IGNsYXNzPSJyb3VuZGVkLTJ4bCBw"
    "LTMgc3BhY2UteS0xIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNlLTIpOyI+CiAgICAgICAgICAgIDxwIGNsYXNzPSJ0"
    "ZXh0LVs5LjVweF0gZm9udC1ib2xkIHVwcGVyY2FzZSB0cmFja2luZy13aWRlciIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQp"
    "OyI+UmlzayBHYXRlIEF1ZGl0PC9wPgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJkaXZpZGUteSIgc3R5bGU9ImJvcmRlci1jb2xv"
    "cjp2YXIoLS1ib3JkZXIpOyI+JHtjaGVja3NIdG1sfTwvZGl2PgogICAgICAgICAgPC9kaXY+CgogICAgICAgICAgPGRpdiBjbGFz"
    "cz0iZ3JpZCBncmlkLWNvbHMtNCBnYXAtMS41IHRleHQtY2VudGVyIj4KICAgICAgICAgICAgPGRpdiBjbGFzcz0icm91bmRlZC14"
    "bCBwLTIiIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UtMik7Ij48cCBjbGFzcz0idGV4dC1bOC41cHhdIHVwcGVyY2Fz"
    "ZSBmb250LWJvbGQiIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPlF1YWxpdHk8L3A+PHAgY2xhc3M9ImZvbnQtbW9uby1u"
    "dW0gdGV4dC14cyBmb250LWV4dHJhYm9sZCI+JHtwaWwucXVhbGl0eVNjb3JlIT1udWxsP3BpbC5xdWFsaXR5U2NvcmUrJyUnKyhw"
    "aWwucGVlclBlcmNlbnRpbGUhPW51bGw/JyAoUCcrcGlsLnBlZXJQZXJjZW50aWxlKycpJzonJyk6J04vQSd9PC9wPjwvZGl2Pgog"
    "ICAgICAgICAgICA8ZGl2IGNsYXNzPSJyb3VuZGVkLXhsIHAtMiIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFjZS0yKTsi"
    "PjxwIGNsYXNzPSJ0ZXh0LVs4LjVweF0gdXBwZXJjYXNlIGZvbnQtYm9sZCIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+"
    "VmFsdWF0aW9uPC9wPjxwIGNsYXNzPSJmb250LW1vbm8tbnVtIHRleHQteHMgZm9udC1leHRyYWJvbGQiPiR7cGlsLnZhbHVhdGlv"
    "blNjb3JlIT1udWxsP3BpbC52YWx1YXRpb25TY29yZSsnJSc6J04vQSd9PC9wPjwvZGl2PgogICAgICAgICAgICA8ZGl2IGNsYXNz"
    "PSJyb3VuZGVkLXhsIHAtMiIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFjZS0yKTsiPjxwIGNsYXNzPSJ0ZXh0LVs4LjVw"
    "eF0gdXBwZXJjYXNlIGZvbnQtYm9sZCIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+VGltaW5nPC9wPjxwIGNsYXNzPSJm"
    "b250LW1vbm8tbnVtIHRleHQteHMgZm9udC1leHRyYWJvbGQiPiR7cGlsLnRpbWluZ1Njb3JlIT1udWxsP3BpbC50aW1pbmdTY29y"
    "ZSsnJSc6J04vQSd9PC9wPjwvZGl2PgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJyb3VuZGVkLXhsIHAtMiIgc3R5bGU9ImJhY2tn"
    "cm91bmQ6dmFyKC0tc3VyZmFjZS0yKTsiPjxwIGNsYXNzPSJ0ZXh0LVs4LjVweF0gdXBwZXJjYXNlIGZvbnQtYm9sZCIgc3R5bGU9"
    "ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+Q29uZi48L3A+PHAgY2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC1bOS41cHhdIGZvbnQt"
    "ZXh0cmFib2xkIj4ke2VzYyhwaWwuZGF0YUNvbmZpZGVuY2UpfTwvcD48L2Rpdj4KICAgICAgICAgIDwvZGl2PgoKICAgICAgICAg"
    "IDxkaXYgY2xhc3M9InJvdW5kZWQtMnhsIHAtMyBzcGFjZS15LTIiIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UtMik7"
    "Ij4KICAgICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIganVzdGlmeS1iZXR3ZWVuIj4KICAgICAgICAgICAg"
    "ICA8cCBjbGFzcz0idGV4dC1bOS41cHhdIGZvbnQtYm9sZCB1cHBlcmNhc2UgdHJhY2tpbmctd2lkZXIiIHN0eWxlPSJjb2xvcjp2"
    "YXIoLS1zdWJ0ZXh0KTsiPkJ1c2luZXNzICZhbXA7IFN0YXRlbWVudHM8L3A+CiAgICAgICAgICAgICAgPHNwYW4gY2xhc3M9ImZv"
    "bnQtbW9uby1udW0gdGV4dC1bOXB4XSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+JHtlc2MoZj8ueWFob29fc3ltYm9s"
    "IHx8ICcnKX0gJHtlc2MoZj8udXBkYXRlZF9hdCB8fCAnTm90IGZldGNoZWQnKX08L3NwYW4+CiAgICAgICAgICAgIDwvZGl2Pgog"
    "ICAgICAgICAgICA8cCBjbGFzcz0idGV4dC1bMTFweF0gbGVhZGluZy1zbnVnIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7"
    "Ij4ke2VzYyhmPy5zdW1tYXJ5IHx8ICdObyBZYWhvbyBGaW5hbmNlIGJ1c2luZXNzIHByb2ZpbGUgY2FjaGVkLicpfTwvcD4KICAg"
    "ICAgICAgICAgPGRpdiBjbGFzcz0iZ3JpZCBncmlkLWNvbHMtMiBnYXAtMS41IHRleHQtWzEwcHhdIj4KICAgICAgICAgICAgICAk"
    "e2Z1bmRHcmlkLm1hcCgoW2xibCx2YWxdKT0+YDxkaXYgY2xhc3M9InJvdW5kZWQteGwgcC0yIiBzdHlsZT0iYmFja2dyb3VuZDp2"
    "YXIoLS1zdXJmYWNlKTsiPjxwIGNsYXNzPSJ0ZXh0LVs4LjVweF0gdXBwZXJjYXNlIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4"
    "dCk7Ij4ke2VzYyhsYmwpfTwvcD48cCBjbGFzcz0iZm9udC1tb25vLW51bSBmb250LWJvbGQgbXQtMC41Ij4ke2VzYyh2YWx8fCfi"
    "gJQnKX08L3A+PC9kaXY+YCkuam9pbignJyl9CiAgICAgICAgICAgIDwvZGl2PgogICAgICAgICAgPC9kaXY+CgogICAgICAgICAg"
    "PGRpdiBjbGFzcz0icm91bmRlZC0yeGwgcC0zIHNwYWNlLXktMiIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFjZS0yKTsi"
    "PgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5LWJldHdlZW4gZ2FwLTIiPgogICAgICAg"
    "ICAgICAgIDxwIGNsYXNzPSJ0ZXh0LVs5LjVweF0gZm9udC1ib2xkIHVwcGVyY2FzZSB0cmFja2luZy13aWRlciIgc3R5bGU9ImNv"
    "bG9yOnZhcigtLXN1YnRleHQpOyI+QnVyc2EgUVIgUERGIEZvb3Rub3RlICZhbXA7IFJlZC1GbGFnIFNjYW48L3A+CiAgICAgICAg"
    "ICAgICAgPGxhYmVsIGNsYXNzPSJweC0yLjUgcHktMSByb3VuZGVkLWxnIHRleHQtWzEwcHhdIGZvbnQtYm9sZCB0ZXh0LXdoaXRl"
    "IGN1cnNvci1wb2ludGVyIiBzdHlsZT0iYmFja2dyb3VuZDojRDkwNDE2OyI+CiAgICAgICAgICAgICAgICBVcGxvYWQgUVIgUERG"
    "IDxpbnB1dCBpZD0icXJQZGZJbiIgdHlwZT0iZmlsZSIgYWNjZXB0PSJhcHBsaWNhdGlvbi9wZGYsLnBkZiIgY2xhc3M9ImhpZGRl"
    "biIgLz4KICAgICAgICAgICAgICA8L2xhYmVsPgogICAgICAgICAgICA8L2Rpdj4KICAgICAgICAgICAgJHtxclJmSHRtbH0KICAg"
    "ICAgICAgICAgJHtxckV4dEh0bWx9CiAgICAgICAgICA8L2Rpdj4KCiAgICAgICAgICA8ZGl2IGNsYXNzPSJyb3VuZGVkLTJ4bCBw"
    "LTMgc3BhY2UteS0xIHRleHQtWzExcHhdIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1icmFuZC1zb2Z0KTtjb2xvcjp2YXIoLS1i"
    "cmFuZC1pbmspOyI+CiAgICAgICAgICAgIDxwIGNsYXNzPSJ0ZXh0LVs5LjVweF0gZm9udC1leHRyYWJvbGQgdXBwZXJjYXNlIj4k"
    "e2VzYyhwaWwudmVyZGljdCl9PC9wPgogICAgICAgICAgICA8cD48c3Ryb25nPkltcHJvdmluZzo8L3N0cm9uZz4gJHtlc2MocGls"
    "LmltcHJvdmluZyl9PC9wPgogICAgICAgICAgICA8cD48c3Ryb25nPlJpc2sgLyBXZWFrZW5pbmc6PC9zdHJvbmc+ICR7ZXNjKHBp"
    "bC53ZWFrZW5pbmcpfTwvcD4KICAgICAgICAgICAgPHA+PHN0cm9uZz5FdmlkZW5jZTo8L3N0cm9uZz4gPHNwYW4gY2xhc3M9ImZv"
    "bnQtbW9uby1udW0gdGV4dC1bMTBweF0iPiR7ZXNjKHBpbC5ldmlkZW5jZSl9PC9zcGFuPjwvcD4KICAgICAgICAgICAgPHA+PHN0"
    "cm9uZz5Nb25pdG9yIE5leHQ6PC9zdHJvbmc+ICR7ZXNjKHBpbC5tb25pdG9yTmV4dCl9PC9wPgogICAgICAgICAgPC9kaXY+Cgog"
    "ICAgICAgICAgPGRpdiBjbGFzcz0iZ3JpZCBncmlkLWNvbHMtMiBnYXAtMiI+CiAgICAgICAgICAgIDxidXR0b24gaWQ9ImRldFdh"
    "dGNoQnRuIiB0eXBlPSJidXR0b24iIGNsYXNzPSJweS0yLjUgcm91bmRlZC14bCB0ZXh0LXhzIGZvbnQtYm9sZCB0ZXh0LXdoaXRl"
    "IiBzdHlsZT0iYmFja2dyb3VuZDoke3Muc2F2ZWQ/JyMwNDc4NTcnOicjRDkwNDE2J307Ij4ke3Muc2F2ZWQ/J1NhdmVkIGluIFdh"
    "dGNobGlzdCc6J1NhdmUgdG8gV2F0Y2hsaXN0J308L2J1dHRvbj4KICAgICAgICAgICAgPGJ1dHRvbiBpZD0iZGV0UmVmQnRuIiB0"
    "eXBlPSJidXR0b24iIGNsYXNzPSJweS0yLjUgcm91bmRlZC14bCB0ZXh0LXhzIGZvbnQtYm9sZCIgc3R5bGU9ImJhY2tncm91bmQ6"
    "dmFyKC0tc3VyZmFjZS0yKTtib3JkZXI6MXB4IHNvbGlkIHZhcigtLWJvcmRlcik7Ij5SZWZyZXNoIFF1b3RlICZhbXA7IEZ1bmQu"
    "PC9idXR0b24+CiAgICAgICAgICA8L2Rpdj4KICAgICAgICAgIDxkaXYgY2xhc3M9ImdyaWQgZ3JpZC1jb2xzLTIgZ2FwLTIiPgog"
    "ICAgICAgICAgICA8YnV0dG9uIGlkPSJkZXRGbGFnQnRuIiB0eXBlPSJidXR0b24iIGNsYXNzPSJweS0yIHJvdW5kZWQteGwgdGV4"
    "dC1bMTFweF0gZm9udC1ib2xkIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1ibGstc29mdCk7Y29sb3I6dmFyKC0tYmxrLWluayk7"
    "Ij5GbGFnIGFzIFJpc2s8L2J1dHRvbj4KICAgICAgICAgICAgPGJ1dHRvbiBpZD0iZGV0RGVsQnRuIiB0eXBlPSJidXR0b24iIGNs"
    "YXNzPSJweS0yIHJvdW5kZWQteGwgdGV4dC1bMTFweF0gZm9udC1ib2xkIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNl"
    "LTIpO2NvbG9yOnZhcigtLXN1YnRleHQpOyI+RGVsZXRlIENvdW50ZXI8L2J1dHRvbj4KICAgICAgICAgIDwvZGl2PgogICAgICAg"
    "IGA7CgogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdjbG9zZURldEJ0bicpLm9uY2xpY2sgPSBjbG9zZURldGFpbDsK"
    "ICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnZGV0V2F0Y2hCdG4nKS5vbmNsaWNrID0gYXN5bmMgKCkgPT4gewogICAg"
    "ICAgICAgYXdhaXQgYXBpKCcvYXBpL3dhdGNobGlzdC90b2dnbGUnLCB7IG1ldGhvZDonUE9TVCcsIGhlYWRlcnM6eydDb250ZW50"
    "LVR5cGUnOidhcHBsaWNhdGlvbi9qc29uJ30sIGJvZHk6SlNPTi5zdHJpbmdpZnkoe3RpY2tlcn0pIH0pOwogICAgICAgICAgYXdh"
    "aXQgbG9hZFNjcmVlbmVyKCk7IG9wZW5EZXRhaWwodGlja2VyKTsKICAgICAgICB9OwogICAgICAgIGRvY3VtZW50LmdldEVsZW1l"
    "bnRCeUlkKCdkZXRSZWZCdG4nKS5vbmNsaWNrID0gYXN5bmMgKCkgPT4gewogICAgICAgICAgdG9hc3QoYFJlZnJlc2hpbmcgJHt0"
    "aWNrZXJ9Li4uYCk7CiAgICAgICAgICB0cnkgeyBhd2FpdCBhcGkoYC9hcGkvcXVvdGUvJHtlbmNvZGVVUklDb21wb25lbnQodGlj"
    "a2VyKX1gLCB7IG1ldGhvZDonUE9TVCcgfSk7IH0gY2F0Y2gge30KICAgICAgICAgIGF3YWl0IG9wZW5EZXRhaWwodGlja2VyLCB0"
    "cnVlKTsgYXdhaXQgbG9hZFNjcmVlbmVyKCk7CiAgICAgICAgfTsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnZGV0"
    "RmxhZ0J0bicpLm9uY2xpY2sgPSBhc3luYyAoKSA9PiB7CiAgICAgICAgICBjb25zdCByZWFzb24gPSBwcm9tcHQoYFJlYXNvbiB0"
    "byBleGNsdWRlICR7dGlja2VyfTpgLCAnTGVnYWwvZGVidC9nb3Zlcm5hbmNlIGlzc3VlJyk7CiAgICAgICAgICBpZiAoIXJlYXNv"
    "bikgcmV0dXJuOwogICAgICAgICAgYXdhaXQgYXBpKCcvYXBpL3Jpc2stZmxhZ3MnLCB7IG1ldGhvZDonUE9TVCcsIGhlYWRlcnM6"
    "eydDb250ZW50LVR5cGUnOidhcHBsaWNhdGlvbi9qc29uJ30sIGJvZHk6SlNPTi5zdHJpbmdpZnkoe3RpY2tlciwgZmxhZzonTUFO"
    "VUFMJywgcmVhc29uLCBleGNsdWRlOnRydWV9KSB9KTsKICAgICAgICAgIHRvYXN0KGAke3RpY2tlcn0gZmxhZ2dlZCAmIGJsb2Nr"
    "ZWRgKTsgYXdhaXQgbG9hZFNjcmVlbmVyKCk7IG9wZW5EZXRhaWwodGlja2VyKTsKICAgICAgICB9OwogICAgICAgIGRvY3VtZW50"
    "LmdldEVsZW1lbnRCeUlkKCdkZXREZWxCdG4nKS5vbmNsaWNrID0gYXN5bmMgKCkgPT4gewogICAgICAgICAgaWYgKCFjb25maXJt"
    "KGBSZW1vdmUgJHt0aWNrZXJ9IGZyb20gdW5pdmVyc2U/YCkpIHJldHVybjsKICAgICAgICAgIGF3YWl0IGFwaShgL2FwaS9zdG9j"
    "a3MvJHtlbmNvZGVVUklDb21wb25lbnQodGlja2VyKX1gLCB7IG1ldGhvZDonREVMRVRFJyB9KTsKICAgICAgICAgIGNsb3NlRGV0"
    "YWlsKCk7IGF3YWl0IGxvYWRTY3JlZW5lcigpOyB0b2FzdChgJHt0aWNrZXJ9IGRlbGV0ZWRgKTsKICAgICAgICB9OwogICAgICAg"
    "IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdxclBkZkluJykub25jaGFuZ2UgPSBhc3luYyBlID0+IHsKICAgICAgICAgIGNvbnN0"
    "IGZpbGUgPSBlLnRhcmdldC5maWxlc1swXTsgaWYgKCFmaWxlKSByZXR1cm47CiAgICAgICAgICBjb25zdCBmZCA9IG5ldyBGb3Jt"
    "RGF0YSgpOyBmZC5hcHBlbmQoJ2ZpbGUnLCBmaWxlKTsKICAgICAgICAgIHRvYXN0KCdTY2FubmluZyBRUiBQREYgZm9yIGZvb3Ru"
    "b3RlcyAmIHJlZCBmbGFncy4uLicpOwogICAgICAgICAgdHJ5IHsKICAgICAgICAgICAgY29uc3QgcmVzID0gYXdhaXQgYXBpKGAv"
    "YXBpL2Z1bmRhbWVudGFscy8ke2VuY29kZVVSSUNvbXBvbmVudCh0aWNrZXIpfS91cGxvYWQtcXJgLCB7IG1ldGhvZDonUE9TVCcs"
    "IGJvZHk6IGZkIH0pOwogICAgICAgICAgICBjb25zdCByZmMgPSByZXMucXI/LnJlZEZsYWdzPy5sZW5ndGggfHwgMDsKICAgICAg"
    "ICAgICAgdG9hc3QocmZjID8gYFFSIHNjYW5uZWQ6ICR7cmZjfSBSRUQgRkxBRyhzKSBkZXRlY3RlZCFgIDogJ1FSIFBERiBleHRy"
    "YWN0ZWQgY2xlYW5seScsIHJmYyA+IDApOwogICAgICAgICAgICBhd2FpdCBsb2FkU2NyZWVuZXIoKTsgb3BlbkRldGFpbCh0aWNr"
    "ZXIpOwogICAgICAgICAgfSBjYXRjaCAoZXJyKSB7IHRvYXN0KGVyci5tZXNzYWdlLCB0cnVlKTsgfQogICAgICAgIH07CiAgICAg"
    "IH0gY2F0Y2ggKGUpIHsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnZGV0YWlsQm9keScpLmlubmVySFRNTCA9IGA8"
    "cCBjbGFzcz0idGV4dC14cyBweS02IHRleHQtY2VudGVyIiBzdHlsZT0iY29sb3I6dmFyKC0tYmxrLWluayk7Ij4ke2VzYyhlLm1l"
    "c3NhZ2UpfTwvcD48YnV0dG9uIGlkPSJjbG9zZURldEVyciIgY2xhc3M9InctZnVsbCBweS0yIHJvdW5kZWQteGwgdGV4dC14cyBm"
    "b250LWJvbGQiIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UtMik7Ij5DbG9zZTwvYnV0dG9uPmA7CiAgICAgICAgZG9j"
    "dW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2Nsb3NlRGV0RXJyJykub25jbGljayA9IGNsb3NlRGV0YWlsOwogICAgICB9CiAgICB9Cgog"
    "ICAgZnVuY3Rpb24gY2xvc2VEZXRhaWwoKSB7CiAgICAgIGNvbnN0IG1vZGFsID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2Rl"
    "dGFpbE1vZGFsJyksIGJnID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2RldGFpbEJnJyksIHBhbiA9IGRvY3VtZW50LmdldEVs"
    "ZW1lbnRCeUlkKCdkZXRhaWxQYW5lbCcpOwogICAgICBiZy5jbGFzc0xpc3QuYWRkKCdvcGFjaXR5LTAnKTsgcGFuLmNsYXNzTGlz"
    "dC5hZGQoJ3RyYW5zbGF0ZS15LWZ1bGwnLCdvcGFjaXR5LTAnKTsKICAgICAgZG9jdW1lbnQuYm9keS5zdHlsZS5vdmVyZmxvdyA9"
    "ICcnOwogICAgICBzZXRUaW1lb3V0KCgpID0+IG1vZGFsLmNsYXNzTGlzdC5hZGQoJ2hpZGRlbicpLCAyMjApOwogICAgfQoKICAg"
    "IGFzeW5jIGZ1bmN0aW9uIHJlbmRlclJpc2soKSB7CiAgICAgIHRyeSB7CiAgICAgICAgY29uc3QgZCA9IGF3YWl0IGFwaSgnL2Fw"
    "aS9yaXNrJyk7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3Jpc2tTdW1tYXJ5UGlsbCcpLnRleHRDb250ZW50ID0g"
    "YCR7ZC5ibG9ja2VkLmxlbmd0aH0gQmxvY2tlZCDigKIgJHtkLndhdGNoZWQubGVuZ3RofSBXYXRjaGA7CiAgICAgICAgY29uc3Qg"
    "bWYgPSBkLm1hbnVhbEZsYWdzIHx8IFtdOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdtYW51YWxGbGFnc0xpc3Qn"
    "KS5pbm5lckhUTUwgPSBtZi5sZW5ndGggPyBtZi5tYXAoeCA9PiBgCiAgICAgICAgICA8ZGl2IGNsYXNzPSJyb3VuZGVkLXhsIHAt"
    "Mi41IGZsZXggaXRlbXMtc3RhcnQganVzdGlmeS1iZXR3ZWVuIGdhcC0yIHRleHQtWzExcHhdIiBzdHlsZT0iYmFja2dyb3VuZDp2"
    "YXIoLS1zdXJmYWNlLTIpOyI+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9Im1pbi13LTAiPgogICAgICAgICAgICAgIDxwIGNsYXNz"
    "PSJmb250LW1vbm8tbnVtIGZvbnQtYm9sZCI+JHtlc2MoeC50aWNrZXIpfSA8c3BhbiBjbGFzcz0icGlsbCIgc3R5bGU9ImJhY2tn"
    "cm91bmQ6dmFyKC0tYmxrLXNvZnQpO2NvbG9yOnZhcigtLWJsay1pbmspOyI+JHtlc2MoeC5mbGFnKX08L3NwYW4+PC9wPgogICAg"
    "ICAgICAgICAgIDxwIGNsYXNzPSJ0ZXh0LVsxMHB4XSBtdC0wLjUiIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPiR7ZXNj"
    "KHgucmVhc29uKX08L3A+CiAgICAgICAgICAgIDwvZGl2PgogICAgICAgICAgICA8YnV0dG9uIHR5cGU9ImJ1dHRvbiIgZGF0YS11"
    "bmZsYWc9IiR7ZXNjKHgudGlja2VyKX0iIGNsYXNzPSJweC0yIHB5LTEgcm91bmRlZC1sZyB0ZXh0LVs5LjVweF0gZm9udC1ib2xk"
    "IHNocmluay0wIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNlKTtib3JkZXI6MXB4IHNvbGlkIHZhcigtLWJvcmRlcik7"
    "Ij5SZW1vdmU8L2J1dHRvbj4KICAgICAgICAgIDwvZGl2PmApLmpvaW4oJycpIDogYDxwIGNsYXNzPSJ0ZXh0LVsxMXB4XSIgc3R5"
    "bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+Tm8gbWFudWFsIGZsYWdzIGFjdGl2ZS48L3A+YDsKICAgICAgICBkb2N1bWVudC5x"
    "dWVyeVNlbGVjdG9yQWxsKCdbZGF0YS11bmZsYWddJykuZm9yRWFjaChiID0+IGIub25jbGljayA9IGFzeW5jICgpID0+IHsKICAg"
    "ICAgICAgIGF3YWl0IGFwaSgnL2FwaS9yaXNrLWZsYWdzJywgeyBtZXRob2Q6J1BPU1QnLCBoZWFkZXJzOnsnQ29udGVudC1UeXBl"
    "JzonYXBwbGljYXRpb24vanNvbid9LCBib2R5OkpTT04uc3RyaW5naWZ5KHt0aWNrZXI6Yi5kYXRhc2V0LnVuZmxhZywgcmVtb3Zl"
    "OnRydWV9KSB9KTsKICAgICAgICAgIHRvYXN0KCdGbGFnIHJlbW92ZWQnKTsgYXdhaXQgbG9hZFNjcmVlbmVyKCk7IHJlbmRlclJp"
    "c2soKTsKICAgICAgICB9KTsKCiAgICAgICAgY29uc3QgYXV0b0JsayA9IChkLmJsb2NrZWQgfHwgW10pLmZpbHRlcihzID0+IHMu"
    "cmlzay5ibG9ja0ZsYWdzLnNvbWUoZiA9PiBmICE9PSAnVU5QUklDRUQnICYmIGYgIT09ICdJTlNVRkZJQ0lFTlRfREFUQScpKTsK"
    "ICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYXV0b0Jsb2NrZWRMaXN0JykuaW5uZXJIVE1MID0gYXV0b0Jsay5sZW5n"
    "dGggPyBhdXRvQmxrLm1hcChzID0+IGAKICAgICAgICAgIDxkaXYgZGF0YS1vcGVuPSIke2VzYyhzLnRpY2tlcil9IiBjbGFzcz0i"
    "cm91bmRlZC14bCBwLTIuNSBjdXJzb3ItcG9pbnRlciB0ZXh0LVsxMXB4XSIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFj"
    "ZS0yKTsiPgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGp1c3RpZnktYmV0d2VlbiBnYXAtMiI+CiAgICAgICAgICAgICAg"
    "PHNwYW4gY2xhc3M9ImZvbnQtbW9uby1udW0gZm9udC1ib2xkIj4ke2VzYyhzLnRpY2tlcil9ICgke2VzYyhzLmNvZGUpfSk8L3Nw"
    "YW4+CiAgICAgICAgICAgICAgPHNwYW4gY2xhc3M9ImZvbnQtbW9uby1udW0gZm9udC1ib2xkIiBzdHlsZT0iY29sb3I6dmFyKC0t"
    "YmxrLWluayk7Ij4ke2ZtdFJtKHMucHJpY2UpfTwvc3Bhbj4KICAgICAgICAgICAgPC9kaXY+CiAgICAgICAgICAgIDxwIGNsYXNz"
    "PSJ0ZXh0LVsxMHB4XSBtdC0wLjUiIHN0eWxlPSJjb2xvcjp2YXIoLS1ibGstaW5rKTsiPiR7ZXNjKHMucmlzay5yZWFzb25zLmpv"
    "aW4oJyDCtyAnKSl9PC9wPgogICAgICAgICAgPC9kaXY+YCkuam9pbignJykgOiBgPHAgY2xhc3M9InRleHQtWzExcHhdIiBzdHls"
    "ZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5ObyBkeW5hbWljIHJpc2sgYmxvY2tzIHRyaWdnZXJlZCB5ZXQgKHN5bmMgbGl2ZSBw"
    "cmljZXMgJmFtcDsgZnVuZGFtZW50YWxzIGZpcnN0KS48L3A+YDsKICAgICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCcj"
    "YXV0b0Jsb2NrZWRMaXN0IFtkYXRhLW9wZW5dJykuZm9yRWFjaChlbCA9PiBlbC5vbmNsaWNrID0gKCkgPT4gb3BlbkRldGFpbChl"
    "bC5kYXRhc2V0Lm9wZW4pKTsKCiAgICAgICAgY29uc3QgbnIgPSBhd2FpdCBhcGkoJy9hcGkvbmV3cycpOwogICAgICAgIHJlbmRl"
    "ck5ld3NJdGVtcyhuci5pdGVtcyB8fCBbXSk7CiAgICAgIH0gY2F0Y2ggKGUpIHsgdG9hc3QoZS5tZXNzYWdlLCB0cnVlKTsgfQog"
    "ICAgfQoKICAgIGZ1bmN0aW9uIHJlbmRlck5ld3NJdGVtcyhpdGVtcykgewogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgn"
    "bGl2ZU5ld3NMaXN0JykuaW5uZXJIVE1MID0gaXRlbXMubGVuZ3RoID8gaXRlbXMubWFwKG4gPT4gYAogICAgICAgIDxhIGhyZWY9"
    "IiR7ZXNjKG4ubGluayB8fCAnIycpfSIgdGFyZ2V0PSJfYmxhbmsiIHJlbD0ibm9vcGVuZXIiIGNsYXNzPSJibG9jayByb3VuZGVk"
    "LXhsIHAtMi41IHRleHQtWzExcHhdIiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNlLTIpOyI+CiAgICAgICAgICA8cCBj"
    "bGFzcz0iZm9udC1ib2xkIGxlYWRpbmctc251ZyI+JHtlc2Mobi50aXRsZSl9PC9wPgogICAgICAgICAgPHAgY2xhc3M9InRleHQt"
    "WzkuNXB4XSBmb250LW1vbm8tbnVtIG10LTEiIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPiR7ZXNjKG4udGlja2VyKX0g"
    "4oCiICR7ZXNjKG4ucHVibGlzaGVyIHx8ICdZYWhvbyBGaW5hbmNlJyl9PC9wPgogICAgICAgIDwvYT5gKS5qb2luKCcnKSA6IGA8"
    "cCBjbGFzcz0idGV4dC1bMTFweF0iIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPk5vIGxpdmUgaGVhZGxpbmVzIGNhY2hl"
    "ZCB5ZXQuIFRhcCBGZXRjaCBMaXZlIGFib3ZlLjwvcD5gOwogICAgfQoKICAgIGFzeW5jIGZ1bmN0aW9uIGxvYWRMZWFybmluZygp"
    "IHsKICAgICAgdHJ5IHsKICAgICAgICBjb25zdCBkID0gYXdhaXQgYXBpKCcvYXBpL2xlYXJuaW5nJyk7CiAgICAgICAgY29uc3Qg"
    "bSA9IGQubW9kZWwgfHwge307CiAgICAgICAgY29uc3QgaXNBY3QgPSBtLm1vZGUgPT09ICdBREFQVElWRV9BQ1RJVkUnOwogICAg"
    "ICAgIGNvbnN0IHBpbGwgPSBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYWlNb2RlUGlsbCcpOwogICAgICAgIHBpbGwudGV4dENv"
    "bnRlbnQgPSBpc0FjdCA/ICdBREFQVElWRSBBQ1RJVkUnIDogJ0NPTExFQ1QgT05MWSc7CiAgICAgICAgcGlsbC5zdHlsZS5iYWNr"
    "Z3JvdW5kQ29sb3IgPSBpc0FjdCA/ICd2YXIoLS1vay1zb2Z0KScgOiAndmFyKC0td2F0Y2gtc29mdCknOwogICAgICAgIHBpbGwu"
    "c3R5bGUuY29sb3IgPSBpc0FjdCA/ICd2YXIoLS1vay1pbmspJyA6ICd2YXIoLS13YXRjaC1pbmspJzsKICAgICAgICBkb2N1bWVu"
    "dC5nZXRFbGVtZW50QnlJZCgnYWlOb3RlTGJsJykudGV4dENvbnRlbnQgPSBtLm5vdGUgfHwgJ0NvbGxlY3RpbmcgcmVhbCBvdXQt"
    "b2Ytc2FtcGxlIHNuYXBzaG90cy4nOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdhaVdpbkxibCcpLnRleHRDb250"
    "ZW50ID0gbS53aW5fcmF0ZSAhPSBudWxsID8gYCR7TnVtYmVyKG0ud2luX3JhdGUpLnRvRml4ZWQoMSl9JWAgOiAnTi9BJzsKICAg"
    "ICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYWlBdmdMYmwnKS50ZXh0Q29udGVudCA9IGZtdFBjdChtLmF2Z19yZXQsIDIs"
    "IHRydWUpOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdhaUtsY2lMYmwnKS50ZXh0Q29udGVudCA9IGZtdFBjdCht"
    "LmtsY2lfcmV0XzMwZCwgMiwgdHJ1ZSk7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2FpQWxwaGFMYmwnKS50ZXh0"
    "Q29udGVudCA9IGZtdFBjdChtLmFscGhhX3ZzX2tsY2ksIDIsIHRydWUpOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlk"
    "KCdhaURkTGJsJykudGV4dENvbnRlbnQgPSBmbXRQY3QobS5tYXhfZHJhd2Rvd24sIDIsIGZhbHNlKTsKICAgICAgICBjb25zdCBt"
    "aW5TID0gTnVtYmVyKG0ubWluX3NhbXBsZXMgfHwgMzApLCBldiA9IE51bWJlcihtLmV2YWx1YXRlZCB8fCAwKTsKICAgICAgICBk"
    "b2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYWlQcm9nTGJsJykudGV4dENvbnRlbnQgPSBgJHtldn0gLyAke21pblN9IChzbmFwczog"
    "JHttLnNuYXBzaG90c190b3RhbCB8fCAwfSlgOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdhaVByb2dGaWxsJyku"
    "c3R5bGUud2lkdGggPSBgJHtNYXRoLm1pbigxMDAsIE1hdGgucm91bmQoKGV2IC8gbWluUykgKiAxMDApKX0lYDsKICAgICAgICBk"
    "b2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYWlMb2NrSGludCcpLnRleHRDb250ZW50ID0gaXNBY3QgPyAnV2Fsay1Gb3J3YXJkIEd1"
    "YXJkIEFjdGl2ZScgOiBgTG9ja2VkIHVudGlsIG4g4omlICR7bWluU31gOwoKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJ"
    "ZCgnd2VpZ2h0c0JveCcpLmlubmVySFRNTCA9IChtLndlaWdodHMgfHwgW10pLm1hcCh3ID0+IGAKICAgICAgICAgIDxkaXYgY2xh"
    "c3M9InNwYWNlLXktMSB0ZXh0LVsxMXB4XSI+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImZsZXgganVzdGlmeS1iZXR3ZWVuIGZv"
    "bnQtc2VtaWJvbGQiPjxzcGFuPiR7ZXNjKHcubGFiZWwpfTwvc3Bhbj48c3BhbiBjbGFzcz0iZm9udC1tb25vLW51bSI+JHt3Lndl"
    "aWdodH0lICgke3cuZGVsdGE+PTA/JysnOicnfSR7TnVtYmVyKHcuZGVsdGF8fDApLnRvRml4ZWQoMSl9KTwvc3Bhbj48L2Rpdj4K"
    "ICAgICAgICAgICAgPGRpdiBjbGFzcz0idy1mdWxsIGgtMS41IHJvdW5kZWQtZnVsbCBvdmVyZmxvdy1oaWRkZW4iIHN0eWxlPSJi"
    "YWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UtMyk7Ij48ZGl2IGNsYXNzPSJoLWZ1bGwgcm91bmRlZC1mdWxsIiBzdHlsZT0id2lkdGg6"
    "JHtNYXRoLm1pbigxMDAsdy53ZWlnaHQqMi41KX0lO2JhY2tncm91bmQ6I0Q5MDQxNjsiPjwvZGl2PjwvZGl2PgogICAgICAgICAg"
    "PC9kaXY+YCkuam9pbignJyk7CgogICAgICAgIGNvbnN0IHNuYXBzID0gZC5zbmFwc2hvdHMgfHwgW107CiAgICAgICAgZG9jdW1l"
    "bnQuZ2V0RWxlbWVudEJ5SWQoJ3NuYXBDb3VudCcpLnRleHRDb250ZW50ID0gbS5zbmFwc2hvdHNfdG90YWwgfHwgc25hcHMubGVu"
    "Z3RoOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzbmFwc0xpc3QnKS5pbm5lckhUTUwgPSBzbmFwcy5sZW5ndGgg"
    "PyBzbmFwcy5zbGljZSgwLCAxMCkubWFwKHggPT4gYAogICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBqdXN0aWZ5LWJldHdlZW4g"
    "Z2FwLTIgcm91bmRlZC1sZyBweC0yLjUgcHktMS41IiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNlLTIpOyI+CiAgICAg"
    "ICAgICAgIDxzcGFuIGNsYXNzPSJmb250LW1vbm8tbnVtIHRydW5jYXRlIj4ke2VzYyh4LnNuYXBfZGF0ZSl9IOKAoiAke2VzYyh4"
    "LnRpY2tlcil9ICgke2ZtdFJtKHguZW50cnlfcHJpY2UpfSk8L3NwYW4+CiAgICAgICAgICAgIDxzcGFuIGNsYXNzPSJmb250LW1v"
    "bm8tbnVtIHNocmluay0wIGZvbnQtYm9sZCIgc3R5bGU9ImNvbG9yOiR7eC5tYXR1cmVkPyd2YXIoLS1vay1pbmspJzondmFyKC0t"
    "c3VidGV4dCknfTsiPiR7eC5tYXR1cmVkID8gZm10UGN0KHguZm9yd2FyZF9yZXRfcGN0LDEsdHJ1ZSkgOiAnT1BFTid9PC9zcGFu"
    "PgogICAgICAgICAgPC9kaXY+YCkuam9pbignJykgOiBgPHAgY2xhc3M9InRleHQtWzEwLjVweF0iIHN0eWxlPSJjb2xvcjp2YXIo"
    "LS1zdWJ0ZXh0KTsiPk5vIHNuYXBzaG90cyByZWNvcmRlZCB5ZXQuIFN5bmMgbGl2ZSBwcmljZXMgJmFtcDsgZnVuZGFtZW50YWxz"
    "LCB0aGVuIHJ1biBhIGN5Y2xlLjwvcD5gOwoKICAgICAgICBjb25zdCBhdWRpdCA9IGQuYXVkaXQgfHwgW107CiAgICAgICAgZG9j"
    "dW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2F1ZGl0TGlzdCcpLmlubmVySFRNTCA9IGF1ZGl0Lmxlbmd0aCA/IGF1ZGl0LnNsaWNlKDAs"
    "IDgpLm1hcChhID0+IGAKICAgICAgICAgIDxkaXYgY2xhc3M9InJvdW5kZWQtbGcgcHgtMi41IHB5LTEuNSIgc3R5bGU9ImJhY2tn"
    "cm91bmQ6dmFyKC0tc3VyZmFjZS0yKTsiPgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJmbGV4IGp1c3RpZnktYmV0d2VlbiBmb250"
    "LW1vbm8tbnVtIHRleHQtWzkuNXB4XSBmb250LWJvbGQiPjxzcGFuPiR7ZXNjKGEucmFuX2F0KX0g4oCiICR7ZXNjKGEudHJpZ2dl"
    "cil9PC9zcGFuPjxzcGFuPiR7ZXNjKGEuZ3VhcmQpfTwvc3Bhbj48L2Rpdj4KICAgICAgICAgICAgPHAgY2xhc3M9InRleHQtWzku"
    "NXB4XSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+JHtlc2MoYS5ub3RlKX08L3A+CiAgICAgICAgICA8L2Rpdj5gKS5q"
    "b2luKCcnKSA6IGA8cCBjbGFzcz0idGV4dC1bMTAuNXB4XSIgc3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+Tm8gbGVhcm5p"
    "bmcgY3ljbGVzIGxvZ2dlZCB5ZXQuPC9wPmA7CiAgICAgIH0gY2F0Y2ggKGUpIHsgdG9hc3QoZS5tZXNzYWdlLCB0cnVlKTsgfQog"
    "ICAgfQoKICAgIGFzeW5jIGZ1bmN0aW9uIGxvYWRQb3J0Zm9saW8oKSB7CiAgICAgIHRyeSB7CiAgICAgICAgZG9jdW1lbnQuZ2V0"
    "RWxlbWVudEJ5SWQoJ3BmRmlsdGVyUGlsbCcpLnRleHRDb250ZW50ID0gc2hhcmlhaE9ubHkgPyAnU0hBUklBSCcgOiAnQUxMJzsK"
    "ICAgICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCcucHN0eWxlLWJ0bicpLmZvckVhY2goYiA9PiB7CiAgICAgICAgICBj"
    "b25zdCBvbiA9IGIuZGF0YXNldC5wc3R5bGUgPT09IHBmU3R5bGU7CiAgICAgICAgICBiLnN0eWxlLmJhY2tncm91bmRDb2xvciA9"
    "IG9uID8gJyNEOTA0MTYnIDogJ3ZhcigtLXN1cmZhY2UtMiknOwogICAgICAgICAgYi5zdHlsZS5jb2xvciA9IG9uID8gJyNGRkYn"
    "IDogJ3ZhcigtLXN1YnRleHQpJzsKICAgICAgICB9KTsKICAgICAgICBjb25zdCBbcGxSZXMsIHB0UmVzXSA9IGF3YWl0IFByb21p"
    "c2UuYWxsKFsKICAgICAgICAgIGFwaShgL2FwaS9wb3J0Zm9saW8vcGxhbj9jYXBpdGFsPSR7ZW5jb2RlVVJJQ29tcG9uZW50KHBm"
    "Q2FwKX0mc3R5bGU9JHtlbmNvZGVVUklDb21wb25lbnQocGZTdHlsZSl9JnNoYXJpYWg9JHtzaGFyaWFoT25seX1gKSwKICAgICAg"
    "ICAgIGFwaSgnL2FwaS9wYXBlci10cmFkZScpLAogICAgICAgIF0pOwogICAgICAgIGNvbnN0IHBsYW4gPSBwbFJlcy5wbGFuLCBw"
    "dCA9IHB0UmVzLnBvcnRmb2xpbzsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgncGZQb29sQ250JykudGV4dENvbnRl"
    "bnQgPSBwbGFuLmVsaWdpYmxlUG9vbENvdW50OwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdwZkVzdEZlZXMnKS50"
    "ZXh0Q29udGVudCA9IGZtdFJtKHBsYW4uZXN0RmVlc1JtKTsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgncGZDYXNo"
    "TGVmdCcpLnRleHRDb250ZW50ID0gZm10Um0ocGxhbi5jYXNoTGVmdFJtKTsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJ"
    "ZCgncGZTdGF0cycpLnRleHRDb250ZW50ID0gYCR7cGxhbi5hdmdZaWVsZFBjdCE9bnVsbD9wbGFuLmF2Z1lpZWxkUGN0KyclJzon"
    "Ti9BJ30gLyAke3BsYW4uYXZnUGUhPW51bGw/cGxhbi5hdmdQZSsneCc6J04vQSd9YDsKCiAgICAgICAgY29uc3Qgcj0zMiwgYz0y"
    "Kk1hdGguUEkqciwgbXA9cGxhbi5taXhQY3R8fHtWYWx1ZTowLEdyb3d0aDowLERpdmlkZW5kOjB9OwogICAgICAgIGNvbnN0IHZM"
    "PShtcC5WYWx1ZS8xMDApKmMsIGdMPShtcC5Hcm93dGgvMTAwKSpjLCBkTD0obXAuRGl2aWRlbmQvMTAwKSpjOwogICAgICAgIGRv"
    "Y3VtZW50LmdldEVsZW1lbnRCeUlkKCdwZkRvbnV0JykuaW5uZXJIVE1MID0gYDxzdmcgdmlld0JveD0iMCAwIDgwIDgwIiBjbGFz"
    "cz0idy1mdWxsIGgtZnVsbCAtcm90YXRlLTkwIj4KICAgICAgICAgIDxjaXJjbGUgY3g9IjQwIiBjeT0iNDAiIHI9IiR7cn0iIGZp"
    "bGw9Im5vbmUiIHN0cm9rZT0idmFyKC0tc3VyZmFjZS0zKSIgc3Ryb2tlLXdpZHRoPSIxMCIvPgogICAgICAgICAgPGNpcmNsZSBj"
    "eD0iNDAiIGN5PSI0MCIgcj0iJHtyfSIgZmlsbD0ibm9uZSIgc3Ryb2tlPSIjMzhCREY4IiBzdHJva2Utd2lkdGg9IjEwIiBzdHJv"
    "a2UtZGFzaGFycmF5PSIke3ZMfSAke2N9Ii8+CiAgICAgICAgICA8Y2lyY2xlIGN4PSI0MCIgY3k9IjQwIiByPSIke3J9IiBmaWxs"
    "PSJub25lIiBzdHJva2U9IiNGQjcxODUiIHN0cm9rZS13aWR0aD0iMTAiIHN0cm9rZS1kYXNoYXJyYXk9IiR7Z0x9ICR7Y30iIHN0"
    "cm9rZS1kYXNob2Zmc2V0PSIkey12TH0iLz4KICAgICAgICAgIDxjaXJjbGUgY3g9IjQwIiBjeT0iNDAiIHI9IiR7cn0iIGZpbGw9"
    "Im5vbmUiIHN0cm9rZT0iIzEwQjk4MSIgc3Ryb2tlLXdpZHRoPSIxMCIgc3Ryb2tlLWRhc2hhcnJheT0iJHtkTH0gJHtjfSIgc3Ry"
    "b2tlLWRhc2hvZmZzZXQ9IiR7LSh2TCtnTCl9Ii8+CiAgICAgICAgPC9zdmc+YDsKCiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVu"
    "dEJ5SWQoJ3BmUGxhbkxpc3QnKS5pbm5lckhUTUwgPSAocGxhbi5waWNrcyB8fCBbXSkubGVuZ3RoID8gcGxhbi5waWNrcy5tYXAo"
    "cCA9PiBgCiAgICAgICAgICA8ZGl2IGNsYXNzPSJyb3VuZGVkLXhsIHB4LTMgcHktMiBmbGV4IGl0ZW1zLWNlbnRlciBqdXN0aWZ5"
    "LWJldHdlZW4gdGV4dC1bMTFweF0iIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZhY2UtMik7Ij4KICAgICAgICAgICAgPGRp"
    "diBjbGFzcz0ibWluLXctMCI+PHNwYW4gY2xhc3M9ImZvbnQtbW9uby1udW0gZm9udC1ib2xkIj4ke2VzYyhwLnRpY2tlcil9PC9z"
    "cGFuPiA8c3BhbiBjbGFzcz0idGV4dC1bOS41cHhdIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij4ke2VzYyhwLmdyb3Vw"
    "KX0gwrcgJHtmbXRSbShwLnByaWNlKX08L3NwYW4+PC9kaXY+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9InRleHQtcmlnaHQgZm9u"
    "dC1tb25vLW51bSI+PHAgY2xhc3M9ImZvbnQtYm9sZCIgc3R5bGU9ImNvbG9yOnZhcigtLW9rLWluayk7Ij4ke3AubG90c31MICgk"
    "e2ZtdFJtKHAuY29zdCwwKX0pPC9wPjxwIGNsYXNzPSJ0ZXh0LVs5cHhdIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5m"
    "ZWUgJHtmbXRSbShwLmZlZSl9PC9wPjwvZGl2PgogICAgICAgICAgPC9kaXY+YCkuam9pbignJykgOiBgPHAgY2xhc3M9InRleHQt"
    "WzExcHhdIHRleHQtY2VudGVyIHB5LTIiIHN0eWxlPSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPk5vIGVsaWdpYmxlIGNvdW50ZXJz"
    "IGZpdCB0aGlzIGNhcGl0YWwgKyBmZWUgc3RydWN0dXJlIHlldC48L3A+YDsKCiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5"
    "SWQoJ2FjY3RFcScpLnRleHRDb250ZW50ID0gZm10Um0ocHQudG90YWxFcXVpdHlSbSk7CiAgICAgICAgY29uc3QgcENvbCA9IHB0"
    "LnRvdGFsUG5sUm0gPj0gMCA/ICd2YXIoLS1vay1pbmspJyA6ICd2YXIoLS1ibGstaW5rKSc7CiAgICAgICAgY29uc3QgcEVsID0g"
    "ZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2FjY3RQbmwnKTsKICAgICAgICBwRWwudGV4dENvbnRlbnQgPSBgJHtwdC50b3RhbFBu"
    "bFJtPj0wPycrJzonJ30ke2ZtdFJtKHB0LnRvdGFsUG5sUm0pfSAoJHtmbXRQY3QocHQudG90YWxSZXRQY3QsMix0cnVlKX0pYDsK"
    "ICAgICAgICBwRWwuc3R5bGUuY29sb3IgPSBwQ29sOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdhY2N0TWV0YScp"
    "LnRleHRDb250ZW50ID0gYENhc2ggJHtmbXRSbShwdC5jYXNoUm0sMCl9IMK3IFRvdGFsIEZlZXMgJHtmbXRSbShwdC50b3RhbEZl"
    "ZXNSbSl9YDsKCiAgICAgICAgLy8gRXF1aXR5IGN1cnZlIFNWRwogICAgICAgIGNvbnN0IGN1cnZlID0gcHQuZXF1aXR5Q3VydmUg"
    "fHwgW107CiAgICAgICAgaWYgKGN1cnZlLmxlbmd0aCA+PSAyKSB7CiAgICAgICAgICBjb25zdCB2YWxzID0gY3VydmUubWFwKHgg"
    "PT4gTnVtYmVyKHguZXF1aXR5X3JtKSk7CiAgICAgICAgICBjb25zdCBtaW4gPSBNYXRoLm1pbiguLi52YWxzKSwgbWF4ID0gTWF0"
    "aC5tYXgoLi4udmFscyksIHJuZyA9IG1heCAtIG1pbiB8fCAxOwogICAgICAgICAgY29uc3QgcHRzID0gdmFscy5tYXAoKHYsaSk9"
    "PmAkeygoaS8odmFscy5sZW5ndGgtMSkpKjMwMCkudG9GaXhlZCgxKX0sJHsoMzQtKCh2LW1pbikvcm5nKSoyOCkudG9GaXhlZCgx"
    "KX1gKS5qb2luKCcgJyk7CiAgICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnZXFDdXJ2ZUJveCcpLmlubmVySFRNTCA9"
    "IGA8c3ZnIHZpZXdCb3g9IjAgMCAzMDAgMzgiIGNsYXNzPSJ3LWZ1bGwgaC1mdWxsIj48cG9seWxpbmUgZmlsbD0ibm9uZSIgc3Ry"
    "b2tlPSIjMDU5NjY5IiBzdHJva2Utd2lkdGg9IjIiIHBvaW50cz0iJHtwdHN9Ii8+PC9zdmc+YDsKICAgICAgICB9IGVsc2Ugewog"
    "ICAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2VxQ3VydmVCb3gnKS5pbm5lckhUTUwgPSBgPHAgY2xhc3M9InRleHQt"
    "WzkuNXB4XSBmb250LW1vbm8tbnVtIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5FcXVpdHkgY3VydmUgYnVpbGRzIGFz"
    "IHlvdSBtYXJrLXRvLW1hcmtldCBkYWlseS48L3A+YDsKICAgICAgICB9CgogICAgICAgIGNvbnN0IHBvc3MgPSBwdC5wb3NpdGlv"
    "bnMgfHwgW107CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3Bvc0xpc3QnKS5pbm5lckhUTUwgPSBwb3NzLmxlbmd0"
    "aCA/IHBvc3MubWFwKHAgPT4gYAogICAgICAgICAgPGRpdiBjbGFzcz0icm91bmRlZC14bCBweC0yLjUgcHktMiBmbGV4IGl0ZW1z"
    "LWNlbnRlciBqdXN0aWZ5LWJldHdlZW4gZ2FwLTIgdGV4dC1bMTFweF0iIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLXN1cmZhY2Ut"
    "Mik7Ij4KICAgICAgICAgICAgPGRpdiBjbGFzcz0ibWluLXctMCI+CiAgICAgICAgICAgICAgPHAgY2xhc3M9ImZvbnQtbW9uby1u"
    "dW0gZm9udC1ib2xkIj4ke2VzYyhwLnRpY2tlcil9IDxzcGFuIGNsYXNzPSJ0ZXh0LVs5LjVweF0iIHN0eWxlPSJjb2xvcjp2YXIo"
    "LS1zdWJ0ZXh0KTsiPiR7cC5sb3RzfUwgQCAke2ZtdFJtKHAuYXZnUHJpY2UpfTwvc3Bhbj48L3A+CiAgICAgICAgICAgICAgPHAg"
    "Y2xhc3M9ImZvbnQtbW9uby1udW0gdGV4dC1bOS41cHhdIiBzdHlsZT0iY29sb3I6JHtwLm5ldFVucmVhbGl6ZWRSbT49MD8ndmFy"
    "KC0tb2staW5rKSc6J3ZhcigtLWJsay1pbmspJ307Ij5Ob3cgJHtmbXRSbShwLmN1cnJQcmljZSl9IOKAoiBOZXQgJHtwLm5ldFVu"
    "cmVhbGl6ZWRSbT49MD8nKyc6Jyd9JHtmbXRSbShwLm5ldFVucmVhbGl6ZWRSbSl9PC9wPgogICAgICAgICAgICA8L2Rpdj4KICAg"
    "ICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBpdGVtcy1jZW50ZXIgZ2FwLTEgc2hyaW5rLTAiPgogICAgICAgICAgICAgIDxidXR0"
    "b24gdHlwZT0iYnV0dG9uIiBkYXRhLW9yZD0iJHtlc2MocC50aWNrZXIpfSIgZGF0YS1kPSItMSIgY2xhc3M9InB4LTIgcHktMSBy"
    "b3VuZGVkLWxnIHRleHQtWzEwcHhdIGZvbnQtYm9sZCIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tYmxrLXNvZnQpO2NvbG9yOnZh"
    "cigtLWJsay1pbmspOyI+LTFMPC9idXR0b24+CiAgICAgICAgICAgICAgPGJ1dHRvbiB0eXBlPSJidXR0b24iIGRhdGEtb3JkPSIk"
    "e2VzYyhwLnRpY2tlcil9IiBkYXRhLWQ9IjEiIGNsYXNzPSJweC0yIHB5LTEgcm91bmRlZC1sZyB0ZXh0LVsxMHB4XSBmb250LWJv"
    "bGQiIHN0eWxlPSJiYWNrZ3JvdW5kOnZhcigtLW9rLXNvZnQpO2NvbG9yOnZhcigtLW9rLWluayk7Ij4rMUw8L2J1dHRvbj4KICAg"
    "ICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8L2Rpdj5gKS5qb2luKCcnKSA6IGA8cCBjbGFzcz0idGV4dC1bMTFweF0iIHN0eWxl"
    "PSJjb2xvcjp2YXIoLS1zdWJ0ZXh0KTsiPk5vIGFjdGl2ZSBwYXBlciBwb3NpdGlvbnMuPC9wPmA7CgogICAgICAgIGRvY3VtZW50"
    "LnF1ZXJ5U2VsZWN0b3JBbGwoJ1tkYXRhLW9yZF0nKS5mb3JFYWNoKGIgPT4gYi5vbmNsaWNrID0gYXN5bmMgKCkgPT4gewogICAg"
    "ICAgICAgdHJ5IHsKICAgICAgICAgICAgYXdhaXQgYXBpKCcvYXBpL3BhcGVyLXRyYWRlL29yZGVyJywgeyBtZXRob2Q6J1BPU1Qn"
    "LCBoZWFkZXJzOnsnQ29udGVudC1UeXBlJzonYXBwbGljYXRpb24vanNvbid9LCBib2R5OkpTT04uc3RyaW5naWZ5KHt0aWNrZXI6"
    "Yi5kYXRhc2V0Lm9yZCwgZGVsdGFfbG90czpOdW1iZXIoYi5kYXRhc2V0LmQpfSkgfSk7CiAgICAgICAgICAgIHRvYXN0KCdPcmRl"
    "ciBmaWxsZWQgKGZlZXMgZGVkdWN0ZWQpJyk7IGF3YWl0IGxvYWRQb3J0Zm9saW8oKTsKICAgICAgICAgIH0gY2F0Y2ggKGVycikg"
    "eyB0b2FzdChlcnIubWVzc2FnZSwgdHJ1ZSk7IH0KICAgICAgICB9KTsKCiAgICAgICAgY29uc3QgY3QgPSBwdC5jbG9zZWRUcmFk"
    "ZXMgfHwgW107CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2Nsb3NlZFRyYWRlc0xpc3QnKS5pbm5lckhUTUwgPSBj"
    "dC5sZW5ndGggPyBjdC5zbGljZSgwLCAxMCkubWFwKHQgPT4gYAogICAgICAgICAgPGRpdiBjbGFzcz0iZmxleCBqdXN0aWZ5LWJl"
    "dHdlZW4gcm91bmRlZC1sZyBweC0yLjUgcHktMS41IiBzdHlsZT0iYmFja2dyb3VuZDp2YXIoLS1zdXJmYWNlLTIpOyI+CiAgICAg"
    "ICAgICAgIDxzcGFuIGNsYXNzPSJmb250LW1vbm8tbnVtIj4ke2VzYyh0LnRpY2tlcil9ICR7dC5sb3RzfUwgKCR7Zm10Um0odC5l"
    "bnRyeV9wcmljZSl94oaSJHtmbXRSbSh0LmV4aXRfcHJpY2UpfSk8L3NwYW4+CiAgICAgICAgICAgIDxzcGFuIGNsYXNzPSJmb250"
    "LW1vbm8tbnVtIGZvbnQtYm9sZCIgc3R5bGU9ImNvbG9yOiR7dC5uZXRfcG5sX3JtPj0wPyd2YXIoLS1vay1pbmspJzondmFyKC0t"
    "YmxrLWluayknfTsiPiR7dC5uZXRfcG5sX3JtPj0wPycrJzonJ30ke2ZtdFJtKHQubmV0X3BubF9ybSl9IChmZWUgJHtmbXRSbSh0"
    "LmZlZXNfcm0pfSk8L3NwYW4+CiAgICAgICAgICA8L2Rpdj5gKS5qb2luKCcnKSA6IGA8cCBjbGFzcz0idGV4dC1bMTAuNXB4XSIg"
    "c3R5bGU9ImNvbG9yOnZhcigtLXN1YnRleHQpOyI+Tm8gY2xvc2VkIHRyYWRlcyB5ZXQuPC9wPmA7CgogICAgICAgIGNvbnN0IHdz"
    "ID0gZ2V0UG9vbCgpLmZpbHRlcihzID0+IHMuc2F2ZWQpOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd3YXRjaENu"
    "dCcpLnRleHRDb250ZW50ID0gd3MubGVuZ3RoOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd3YXRjaExpc3QnKS5p"
    "bm5lckhUTUwgPSB3cy5sZW5ndGggPyB3cy5tYXAocyA9PiBgCiAgICAgICAgICA8ZGl2IGRhdGEtb3Blbj0iJHtlc2Mocy50aWNr"
    "ZXIpfSIgY2xhc3M9InJvdW5kZWQteGwgcHgtMyBweS0yIGZsZXggaXRlbXMtY2VudGVyIGp1c3RpZnktYmV0d2VlbiBjdXJzb3It"
    "cG9pbnRlciB0ZXh0LVsxMXB4XSIgc3R5bGU9ImJhY2tncm91bmQ6dmFyKC0tc3VyZmFjZS0yKTsiPgogICAgICAgICAgICA8ZGl2"
    "PjxzcGFuIGNsYXNzPSJmb250LW1vbm8tbnVtIGZvbnQtYm9sZCI+JHtlc2Mocy50aWNrZXIpfTwvc3Bhbj4gJHtnYXRlQmFkZ2Uo"
    "cy5yaXNrLmxldmVsKX08cCBjbGFzcz0idGV4dC1bOS41cHhdIiBzdHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij4ke2VzYyhz"
    "Lm5hbWUpfTwvcD48L2Rpdj4KICAgICAgICAgICAgPGRpdiBjbGFzcz0iZm9udC1tb25vLW51bSB0ZXh0LXJpZ2h0Ij48cCBjbGFz"
    "cz0iZm9udC1ib2xkIj4ke2ZtdFJtKHMucHJpY2UpfTwvcD48cCBjbGFzcz0idGV4dC1bOS41cHhdIiBzdHlsZT0iY29sb3I6JHso"
    "cy5jaGFuZ2VQY3Q/PzApPj0wPyd2YXIoLS1vay1pbmspJzondmFyKC0tYmxrLWluayknfTsiPiR7Zm10UGN0KHMuY2hhbmdlUGN0"
    "LDEsdHJ1ZSl9PC9wPjwvZGl2PgogICAgICAgICAgPC9kaXY+YCkuam9pbignJykgOiBgPHAgY2xhc3M9InRleHQtWzExcHhdIiBz"
    "dHlsZT0iY29sb3I6dmFyKC0tc3VidGV4dCk7Ij5UYXAgYW55IGNvdW50ZXIgaW4gU2NyZWVuZXIgdG8gYm9va21hcmsgaXQuPC9w"
    "PmA7CiAgICAgICAgZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnI3dhdGNoTGlzdCBbZGF0YS1vcGVuXScpLmZvckVhY2goZWwg"
    "PT4gZWwub25jbGljayA9ICgpID0+IG9wZW5EZXRhaWwoZWwuZGF0YXNldC5vcGVuKSk7CiAgICAgIH0gY2F0Y2ggKGUpIHsgdG9h"
    "c3QoZS5tZXNzYWdlLCB0cnVlKTsgfQogICAgfQoKICAgIGFzeW5jIGZ1bmN0aW9uIGxvYWRTZXR0aW5ncygpIHsKICAgICAgdHJ5"
    "IHsKICAgICAgICBjb25zdCBjID0gYXdhaXQgYXBpKCcvYXBpL3RlbGVncmFtL2NvbmZpZycpOwogICAgICAgIGRvY3VtZW50Lmdl"
    "dEVsZW1lbnRCeUlkKCd0Z0VuYWJsZWQnKS5jaGVja2VkID0gQm9vbGVhbihjLmVuYWJsZWQpOwogICAgICAgIGRvY3VtZW50Lmdl"
    "dEVsZW1lbnRCeUlkKCd0Z1Nsb3RNb3JuaW5nJykuY2hlY2tlZCA9IEJvb2xlYW4oYy5zbG90cz8ubW9ybmluZyk7CiAgICAgICAg"
    "ZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnU2xvdE1pZGRheScpLmNoZWNrZWQgPSBCb29sZWFuKGMuc2xvdHM/Lm1pZGRheSk7"
    "CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnU2xvdFBvc3QnKS5jaGVja2VkID0gQm9vbGVhbihjLnNsb3RzPy5w"
    "b3N0KTsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdUaW1lTW9ybmluZycpLnZhbHVlID0gYy50aW1lcz8ubW9y"
    "bmluZyB8fCAnMDg6MzAnOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0Z1RpbWVNaWRkYXknKS52YWx1ZSA9IGMu"
    "dGltZXM/Lm1pZGRheSB8fCAnMTI6NDUnOwogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0Z1RpbWVQb3N0JykudmFs"
    "dWUgPSBjLnRpbWVzPy5wb3N0IHx8ICcxNzozMCc7CgogICAgICAgIGNvbnN0IHZwID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQo"
    "J3N0Vm9sUGlsbCcpOwogICAgICAgIHZwLnRleHRDb250ZW50ID0gYy52b2x1bWVfcGVyc2lzdGVudCA/ICdWb2x1bWU6IC9hcHAv"
    "ZGF0YSBPSycgOiAnVm9sdW1lOiBFcGhlbWVyYWwhJzsKICAgICAgICB2cC5zdHlsZS5iYWNrZ3JvdW5kQ29sb3IgPSBjLnZvbHVt"
    "ZV9wZXJzaXN0ZW50ID8gJ3ZhcigtLW9rLXNvZnQpJyA6ICd2YXIoLS13YXRjaC1zb2Z0KSc7CiAgICAgICAgdnAuc3R5bGUuY29s"
    "b3IgPSBjLnZvbHVtZV9wZXJzaXN0ZW50ID8gJ3ZhcigtLW9rLWluayknIDogJ3ZhcigtLXdhdGNoLWluayknOwogICAgICAgIGRv"
    "Y3VtZW50LmdldEVsZW1lbnRCeUlkKCd2b2xXYXJuJykuY2xhc3NMaXN0LnRvZ2dsZSgnaGlkZGVuJywgQm9vbGVhbihjLnZvbHVt"
    "ZV9wZXJzaXN0ZW50KSk7CgogICAgICAgIGNvbnN0IHNwID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3N0U2NoZWRQaWxsJyk7"
    "CiAgICAgICAgc3AudGV4dENvbnRlbnQgPSBjLnNjaGVkdWxlcl9hbGl2ZSA/ICdTY2hlZHVsZXI6IEFsaXZlJyA6ICdTY2hlZHVs"
    "ZXI6IERvd24nOwogICAgICAgIHNwLnN0eWxlLmJhY2tncm91bmRDb2xvciA9IGMuc2NoZWR1bGVyX2FsaXZlID8gJ3ZhcigtLW9r"
    "LXNvZnQpJyA6ICd2YXIoLS1ibGstc29mdCknOwogICAgICAgIHNwLnN0eWxlLmNvbG9yID0gYy5zY2hlZHVsZXJfYWxpdmUgPyAn"
    "dmFyKC0tb2staW5rKScgOiAndmFyKC0tYmxrLWluayknOwoKICAgICAgICBjb25zdCBicCA9IGRvY3VtZW50LmdldEVsZW1lbnRC"
    "eUlkKCdzdEJvdFBpbGwnKTsKICAgICAgICBicC50ZXh0Q29udGVudCA9IChjLmhhc190b2tlbiAmJiBjLmhhc19jaGF0X2lkKSA/"
    "IGBCb3QgUmVhZHkgKCR7Yy50b2tlbl9zb3VyY2V9KWAgOiAnQm90IE5vdCBDb25maWd1cmVkJzsKICAgICAgICBicC5zdHlsZS5i"
    "YWNrZ3JvdW5kQ29sb3IgPSAoYy5oYXNfdG9rZW4gJiYgYy5oYXNfY2hhdF9pZCkgPyAndmFyKC0tb2stc29mdCknIDogJ3Zhcigt"
    "LWJsay1zb2Z0KSc7CiAgICAgICAgYnAuc3R5bGUuY29sb3IgPSAoYy5oYXNfdG9rZW4gJiYgYy5oYXNfY2hhdF9pZCkgPyAndmFy"
    "KC0tb2staW5rKScgOiAndmFyKC0tYmxrLWluayknOwoKICAgICAgICBjb25zdCBjbGFpbXMgPSBjLnJlY2VudF9jbGFpbXMgfHwg"
    "W107CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnQ2xhaW1zQm94JykuaW5uZXJIVE1MID0gY2xhaW1zLmxlbmd0"
    "aAogICAgICAgICAgPyBgPHAgY2xhc3M9ImZvbnQtYm9sZCB1cHBlcmNhc2UgdGV4dC1bOXB4XSBtdC0xIj5SZWNlbnQgQWxlcnQg"
    "Q2xhaW1zIChBdG9taWMgTG9jayk8L3A+YCArIGNsYWltcy5zbGljZSgwLCA2KS5tYXAoeCA9PiBgPGRpdj4ke2VzYyh4LmNsYWlt"
    "X2RhdGUpfSDCtyAke2VzYyh4LnNsb3QpfSDihpIgPHN0cm9uZz4ke2VzYyh4LnN0YXR1cyl9PC9zdHJvbmc+ICgke2VzYyh4LnVw"
    "ZGF0ZWRfYXQpfSk8L2Rpdj5gKS5qb2luKCcnKQogICAgICAgICAgOiBgPGRpdj5ObyBzY2hlZHVsZWQgYWxlcnRzIHNlbnQgeWV0"
    "LjwvZGl2PmA7CgogICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0aE1pblAnKS52YWx1ZSA9IHRocmVzaG9sZHMubWlu"
    "X3ByaWNlX3JtID8/IDAuMjsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGhNaW5BZHR2JykudmFsdWUgPSB0aHJl"
    "c2hvbGRzLm1pbl9hZHR2X3JtID8/IDUwMDAwMDsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGhNYXhEZCcpLnZh"
    "bHVlID0gdGhyZXNob2xkcy5tYXhfNTJ3X2RyYXdkb3duX3BjdCA/PyA0NTsKICAgICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJ"
    "ZCgndGhNYXhEcm9wJykudmFsdWUgPSB0aHJlc2hvbGRzLm1heF9kYWlseV9kcm9wX3BjdCA/PyA4OwogICAgICAgIGRvY3VtZW50"
    "LmdldEVsZW1lbnRCeUlkKCd0aFJzaUxvJykudmFsdWUgPSB0aHJlc2hvbGRzLnJzaV9vdmVyc29sZF9ibG9jayA/PyAyNTsKICAg"
    "ICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGhSc2lIaScpLnZhbHVlID0gdGhyZXNob2xkcy5yc2lfb3ZlcmJvdWdodF9i"
    "bG9jayA/PyA3ODsKICAgICAgICB0cnkgewogICAgICAgICAgY29uc3Qgc2QgPSBhd2FpdCBhcGkoJy9hcGkvc3luYy9zdGF0dXMn"
    "KTsKICAgICAgICAgIHVwZGF0ZVN5bmNCYXIoc2Quc3luYywgc2QuZnVuZF9zeW5jLCBzZC5xdWV1ZSk7CiAgICAgICAgICBhd2Fp"
    "dCBsb2FkQnJpZGdlSW5mbygpOwogICAgICAgIH0gY2F0Y2gge30KICAgICAgfSBjYXRjaCAoZSkgeyB0b2FzdChlLm1lc3NhZ2Us"
    "IHRydWUpOyB9CiAgICB9CgogICAgZnVuY3Rpb24gc3dpdGNoVGFiKG5leHQpIHsKICAgICAgYWN0aXZlVGFiID0gbmV4dDsKICAg"
    "ICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ25hdlNsaWRlcicpLnN0eWxlLnRyYW5zZm9ybSA9IGB0cmFuc2xhdGVYKCR7VEFC"
    "Uy5pbmRleE9mKG5leHQpKjEwMH0lKWA7CiAgICAgIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJy5uYXYtYnRuJykuZm9yRWFj"
    "aChiID0+IGIuY2xhc3NMaXN0LnRvZ2dsZSgnaXMtYWN0aXZlJywgYi5kYXRhc2V0LnRhYiA9PT0gbmV4dCkpOwogICAgICBUQUJT"
    "LmZvckVhY2godCA9PiBkb2N1bWVudC5nZXRFbGVtZW50QnlJZChgdGFiLSR7dH1gKS5jbGFzc0xpc3QudG9nZ2xlKCdoaWRkZW4n"
    "LCB0ICE9PSBuZXh0KSk7CiAgICAgIGlmIChuZXh0ID09PSAncmlzaycpIHJlbmRlclJpc2soKTsKICAgICAgaWYgKG5leHQgPT09"
    "ICdpbnRlbCcpIGxvYWRMZWFybmluZygpOwogICAgICBpZiAobmV4dCA9PT0gJ3BvcnRmb2xpbycpIGxvYWRQb3J0Zm9saW8oKTsK"
    "ICAgICAgaWYgKG5leHQgPT09ICdzZXR0aW5ncycpIGxvYWRTZXR0aW5ncygpOwogICAgICB3aW5kb3cuc2Nyb2xsVG8oeyB0b3A6"
    "IDAsIGJlaGF2aW9yOiAnc21vb3RoJyB9KTsKICAgIH0KCiAgICBhc3luYyBmdW5jdGlvbiB0cmlnZ2VyRnVsbFN5bmMoKSB7CiAg"
    "ICAgIHRyeSB7CiAgICAgICAgYXdhaXQgYXBpKCcvYXBpL3N5bmM/YmF0Y2hfc2l6ZT0yMCZraWNrX2Z1bmRhbWVudGFscz10cnVl"
    "JywgeyBtZXRob2Q6ICdQT1NUJyB9KTsKICAgICAgICB0b2FzdCgnTXVsdGktdGllciBzeW5jIHRyaWdnZXJlZC4uLicpOwogICAg"
    "ICAgIHBvbGxTeW5jKCk7CiAgICAgIH0gY2F0Y2ggKGUpIHsgdG9hc3QoZS5tZXNzYWdlLCB0cnVlKTsgfQogICAgfQoKICAgIGRv"
    "Y3VtZW50LmFkZEV2ZW50TGlzdGVuZXIoJ0RPTUNvbnRlbnRMb2FkZWQnLCAoKSA9PiB7CiAgICAgIGxldCB0aGVtZSA9ICdsaWdo"
    "dCc7CiAgICAgIHRyeSB7IHRoZW1lID0gbG9jYWxTdG9yYWdlLmdldEl0ZW0oJ2JwM190aGVtZScpIHx8ICdsaWdodCc7IH0gY2F0"
    "Y2gge30KICAgICAgYXBwbHlUaGVtZSh0aGVtZSk7CgogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGhlbWVCdG4nKS5v"
    "bmNsaWNrID0gKCkgPT4gYXBwbHlUaGVtZShkb2N1bWVudC5kb2N1bWVudEVsZW1lbnQuY2xhc3NMaXN0LmNvbnRhaW5zKCdkYXJr"
    "JykgPyAnbGlnaHQnIDogJ2RhcmsnKTsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3N5bmNCdG4nKS5vbmNsaWNrID0g"
    "dHJpZ2dlckZ1bGxTeW5jOwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnc2hhcmlhaEJ0bicpLm9uY2xpY2sgPSAoKSA9"
    "PiB7CiAgICAgICAgc2hhcmlhaE9ubHkgPSAhc2hhcmlhaE9ubHk7CiAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3No"
    "YXJpYWhCdG4nKS5jbGFzc0xpc3QudG9nZ2xlKCdpcy1hY3RpdmUnLCBzaGFyaWFoT25seSk7CiAgICAgICAgZG9jdW1lbnQuZ2V0"
    "RWxlbWVudEJ5SWQoJ3NoYXJpYWhMYmwnKS50ZXh0Q29udGVudCA9IHNoYXJpYWhPbmx5ID8gJ1NIQVJJQUgnIDogJ0FMTCc7CiAg"
    "ICAgICAgcmVuZGVyU2NyZWVuZXIoKTsKICAgICAgICBpZiAoYWN0aXZlVGFiID09PSAncG9ydGZvbGlvJykgbG9hZFBvcnRmb2xp"
    "bygpOwogICAgICB9OwogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCcubmF2LWJ0bicpLmZvckVhY2goYiA9PiBiLm9u"
    "Y2xpY2sgPSAoKSA9PiBzd2l0Y2hUYWIoYi5kYXRhc2V0LnRhYikpOwogICAgICBkb2N1bWVudC5xdWVyeVNlbGVjdG9yQWxsKCcu"
    "Z3NlZycpLmZvckVhY2goYiA9PiBiLm9uY2xpY2sgPSAoKSA9PiB7CiAgICAgICAgZ2F0ZUZpbHRlciA9IGdhdGVGaWx0ZXIgPT09"
    "IGIuZGF0YXNldC5nZmlsdGVyID8gJ0FMTCcgOiBiLmRhdGFzZXQuZ2ZpbHRlcjsKICAgICAgICByZW5kZXJTY3JlZW5lcigpOwog"
    "ICAgICB9KTsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2NsZWFyR2F0ZUJ0bicpLm9uY2xpY2sgPSAoKSA9PiB7IGdh"
    "dGVGaWx0ZXIgPSAnQUxMJzsgYWN0aXZlQ2F0ID0gJ0FsbCc7IHJlbmRlclNjcmVlbmVyKCk7IH07CiAgICAgIGRvY3VtZW50LnF1"
    "ZXJ5U2VsZWN0b3JBbGwoJy52aWV3LWJ0bicpLmZvckVhY2goYiA9PiBiLm9uY2xpY2sgPSAoKSA9PiB7IHZpZXdNb2RlID0gYi5k"
    "YXRhc2V0LnZpZXc7IHJlbmRlclNjcmVlbmVyKCk7IH0pOwoKICAgICAgY29uc3Qgc0luID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5"
    "SWQoJ3NlYXJjaElucHV0JyksIHNDbHIgPSBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnY2xlYXJTZWFyY2hCdG4nKTsKICAgICAg"
    "c0luLm9uaW5wdXQgPSBlID0+IHsgc2VhcmNoUSA9IGUudGFyZ2V0LnZhbHVlOyBzQ2xyLmNsYXNzTGlzdC50b2dnbGUoJ2hpZGRl"
    "bicsICFzZWFyY2hRKTsgc0Nsci5jbGFzc0xpc3QudG9nZ2xlKCdmbGV4JywgQm9vbGVhbihzZWFyY2hRKSk7IHJlbmRlclNjcmVl"
    "bmVyKCk7IH07CiAgICAgIHNDbHIub25jbGljayA9ICgpID0+IHsgc2VhcmNoUT0nJzsgc0luLnZhbHVlPScnOyBzQ2xyLmNsYXNz"
    "TGlzdC5hZGQoJ2hpZGRlbicpOyBzQ2xyLmNsYXNzTGlzdC5yZW1vdmUoJ2ZsZXgnKTsgcmVuZGVyU2NyZWVuZXIoKTsgfTsKCiAg"
    "ICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdkZXRhaWxCZycpLm9uY2xpY2sgPSBjbG9zZURldGFpbDsKCiAgICAgIGRvY3Vt"
    "ZW50LmdldEVsZW1lbnRCeUlkKCdtYW51YWxGbGFnRm9ybScpLm9uc3VibWl0ID0gYXN5bmMgZSA9PiB7CiAgICAgICAgZS5wcmV2"
    "ZW50RGVmYXVsdCgpOwogICAgICAgIHRyeSB7CiAgICAgICAgICBhd2FpdCBhcGkoJy9hcGkvcmlzay1mbGFncycsIHsKICAgICAg"
    "ICAgICAgbWV0aG9kOidQT1NUJywgaGVhZGVyczp7J0NvbnRlbnQtVHlwZSc6J2FwcGxpY2F0aW9uL2pzb24nfSwKICAgICAgICAg"
    "ICAgYm9keTogSlNPTi5zdHJpbmdpZnkoeyB0aWNrZXI6IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdyZlRpY2tlcicpLnZhbHVl"
    "LCBmbGFnOiBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgncmZUeXBlJykudmFsdWUsIHJlYXNvbjogZG9jdW1lbnQuZ2V0RWxlbWVu"
    "dEJ5SWQoJ3JmUmVhc29uJykudmFsdWUsIGV4Y2x1ZGU6IHRydWUgfSksCiAgICAgICAgICB9KTsKICAgICAgICAgIGUudGFyZ2V0"
    "LnJlc2V0KCk7IHRvYXN0KCdDb3VudGVyIGZsYWdnZWQgJiBleGNsdWRlZCcpOyBhd2FpdCBsb2FkU2NyZWVuZXIoKTsgcmVuZGVy"
    "UmlzaygpOwogICAgICAgIH0gY2F0Y2ggKGVycikgeyB0b2FzdChlcnIubWVzc2FnZSwgdHJ1ZSk7IH0KICAgICAgfTsKCiAgICAg"
    "IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdyZWZyZXNoTmV3c0J0bicpLm9uY2xpY2sgPSBhc3luYyAoKSA9PiB7CiAgICAgICAg"
    "dG9hc3QoJ0ZldGNoaW5nIGxpdmUgWWFob28gaGVhZGxpbmVzLi4uJyk7CiAgICAgICAgdHJ5IHsgY29uc3QgciA9IGF3YWl0IGFw"
    "aSgnL2FwaS9uZXdzL3JlZnJlc2gnLCB7IG1ldGhvZDonUE9TVCcgfSk7IHJlbmRlck5ld3NJdGVtcyhyLml0ZW1zIHx8IFtdKTsg"
    "dG9hc3QoYEZldGNoZWQgJHtyLmNvdW50fSBoZWFkbGluZXNgKTsgfQogICAgICAgIGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1l"
    "c3NhZ2UsIHRydWUpOyB9CiAgICAgIH07CgogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgncnVuTGVhcm5CdG4nKS5vbmNs"
    "aWNrID0gYXN5bmMgKCkgPT4gewogICAgICAgIHRyeSB7IGF3YWl0IGFwaSgnL2FwaS9sZWFybicsIHsgbWV0aG9kOidQT1NUJyB9"
    "KTsgdG9hc3QoJ0xlYXJuaW5nIGN5Y2xlIGxvZ2dlZCcpOyBsb2FkTGVhcm5pbmcoKTsgfQogICAgICAgIGNhdGNoIChlcnIpIHsg"
    "dG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9CiAgICAgIH07CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdyb2xsYmFj"
    "a0J0bicpLm9uY2xpY2sgPSBhc3luYyAoKSA9PiB7CiAgICAgICAgdHJ5IHsgYXdhaXQgYXBpKCcvYXBpL2xlYXJuaW5nL3JvbGxi"
    "YWNrJywgeyBtZXRob2Q6J1BPU1QnIH0pOyB0b2FzdCgnUm9sbGVkIGJhY2sgdG8gYmFzZWxpbmUnKTsgbG9hZExlYXJuaW5nKCk7"
    "IH0KICAgICAgICBjYXRjaCAoZXJyKSB7IHRvYXN0KGVyci5tZXNzYWdlLCB0cnVlKTsgfQogICAgICB9OwoKICAgICAgZG9jdW1l"
    "bnQucXVlcnlTZWxlY3RvckFsbCgnLnBzdHlsZS1idG4nKS5mb3JFYWNoKGIgPT4gYi5vbmNsaWNrID0gKCkgPT4geyBwZlN0eWxl"
    "ID0gYi5kYXRhc2V0LnBzdHlsZTsgbG9hZFBvcnRmb2xpbygpOyB9KTsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3Bm"
    "Q2FwSW4nKS5vbmNoYW5nZSA9IGUgPT4geyBwZkNhcCA9IE1hdGgubWF4KDEwMDAsIE51bWJlcihlLnRhcmdldC52YWx1ZSl8fDEw"
    "MDAwKTsgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3BmQ2FwU2xpZGUnKS52YWx1ZSA9IE1hdGgubWluKDEwMDAwMCwgcGZDYXAp"
    "OyBsb2FkUG9ydGZvbGlvKCk7IH07CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdwZkNhcFNsaWRlJykub25pbnB1dCA9"
    "IGUgPT4geyBwZkNhcCA9IE51bWJlcihlLnRhcmdldC52YWx1ZSl8fDEwMDAwOyBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgncGZD"
    "YXBJbicpLnZhbHVlID0gcGZDYXA7IH07CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdwZkNhcFNsaWRlJykub25jaGFu"
    "Z2UgPSAoKSA9PiBsb2FkUG9ydGZvbGlvKCk7CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdwZkRlcGxveUJ0bicpLm9u"
    "Y2xpY2sgPSBhc3luYyAoKSA9PiB7CiAgICAgICAgdHJ5IHsgYXdhaXQgYXBpKCcvYXBpL3BhcGVyLXRyYWRlL2RlcGxveScsIHsg"
    "bWV0aG9kOidQT1NUJywgaGVhZGVyczp7J0NvbnRlbnQtVHlwZSc6J2FwcGxpY2F0aW9uL2pzb24nfSwgYm9keTogSlNPTi5zdHJp"
    "bmdpZnkoe2NhcGl0YWw6cGZDYXAsIHN0eWxlOnBmU3R5bGUsIHNoYXJpYWg6c2hhcmlhaE9ubHl9KSB9KTsgdG9hc3QoJ1BhcGVy"
    "IHBvcnRmb2xpbyBkZXBsb3llZCB3aXRoIGZlZXMnKTsgbG9hZFBvcnRmb2xpbygpOyB9CiAgICAgICAgY2F0Y2ggKGVycikgeyB0"
    "b2FzdChlcnIubWVzc2FnZSwgdHJ1ZSk7IH0KICAgICAgfTsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3BmTXRtQnRu"
    "Jykub25jbGljayA9IGFzeW5jICgpID0+IHsKICAgICAgICB0cnkgeyBhd2FpdCBhcGkoJy9hcGkvcGFwZXItdHJhZGUvbXRtJywg"
    "eyBtZXRob2Q6J1BPU1QnIH0pOyB0b2FzdCgnTWFya2VkIHRvIHJlYWwgWWFob28gcHJpY2VzJyk7IGxvYWRQb3J0Zm9saW8oKTsg"
    "fQogICAgICAgIGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9CiAgICAgIH07CgogICAgICBkb2N1bWVu"
    "dC5nZXRFbGVtZW50QnlJZCgndGdTYXZlQnRuJykub25jbGljayA9IGFzeW5jICgpID0+IHsKICAgICAgICB0cnkgewogICAgICAg"
    "ICAgYXdhaXQgYXBpKCcvYXBpL3RlbGVncmFtL2NvbmZpZycsIHsKICAgICAgICAgICAgbWV0aG9kOidQT1NUJywgaGVhZGVyczp7"
    "J0NvbnRlbnQtVHlwZSc6J2FwcGxpY2F0aW9uL2pzb24nfSwKICAgICAgICAgICAgYm9keTogSlNPTi5zdHJpbmdpZnkoewogICAg"
    "ICAgICAgICAgIGJvdF90b2tlbjogZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnVG9rZW5JbicpLnZhbHVlLnRyaW0oKSwKICAg"
    "ICAgICAgICAgICBjaGF0X2lkOiBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdDaGF0SW4nKS52YWx1ZS50cmltKCksCiAgICAg"
    "ICAgICAgICAgZW5hYmxlZDogZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnRW5hYmxlZCcpLmNoZWNrZWQsCiAgICAgICAgICAg"
    "ICAgc2xvdHM6IHsgbW9ybmluZzogZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnU2xvdE1vcm5pbmcnKS5jaGVja2VkLCBtaWRk"
    "YXk6IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0Z1Nsb3RNaWRkYXknKS5jaGVja2VkLCBwb3N0OiBkb2N1bWVudC5nZXRFbGVt"
    "ZW50QnlJZCgndGdTbG90UG9zdCcpLmNoZWNrZWQgfSwKICAgICAgICAgICAgICB0aW1lczogeyBtb3JuaW5nOiBkb2N1bWVudC5n"
    "ZXRFbGVtZW50QnlJZCgndGdUaW1lTW9ybmluZycpLnZhbHVlLCBtaWRkYXk6IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0Z1Rp"
    "bWVNaWRkYXknKS52YWx1ZSwgcG9zdDogZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnVGltZVBvc3QnKS52YWx1ZSB9LAogICAg"
    "ICAgICAgICB9KSwKICAgICAgICAgIH0pOwogICAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3RnVG9rZW5JbicpLnZh"
    "bHVlID0gJyc7IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0Z0NoYXRJbicpLnZhbHVlID0gJyc7CiAgICAgICAgICB0b2FzdCgn"
    "VGVsZWdyYW0gc2V0dGluZ3Mgc2F2ZWQnKTsgbG9hZFNldHRpbmdzKCk7CiAgICAgICAgfSBjYXRjaCAoZXJyKSB7IHRvYXN0KGVy"
    "ci5tZXNzYWdlLCB0cnVlKTsgfQogICAgICB9OwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdQcmV2aWV3QnRuJyku"
    "b25jbGljayA9IGFzeW5jICgpID0+IHsKICAgICAgICBjb25zdCBib3ggPSBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdQcmV2"
    "aWV3Qm94Jyk7CiAgICAgICAgdHJ5IHsgY29uc3QgciA9IGF3YWl0IGFwaSgnL2FwaS90ZWxlZ3JhbS9wcmV2aWV3P3Nsb3Q9bW9y"
    "bmluZycpOyBib3gudGV4dENvbnRlbnQgPSByLnRleHQ7IGJveC5jbGFzc0xpc3QucmVtb3ZlKCdoaWRkZW4nKTsgfQogICAgICAg"
    "IGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9CiAgICAgIH07CiAgICAgIGRvY3VtZW50LmdldEVsZW1l"
    "bnRCeUlkKCd0Z1Rlc3RCdG4nKS5vbmNsaWNrID0gYXN5bmMgKCkgPT4gewogICAgICAgIHRyeSB7CiAgICAgICAgICBjb25zdCBy"
    "ID0gYXdhaXQgYXBpKCcvYXBpL3RlbGVncmFtL3Rlc3QnLCB7IG1ldGhvZDonUE9TVCcsIGhlYWRlcnM6eydDb250ZW50LVR5cGUn"
    "OidhcHBsaWNhdGlvbi9qc29uJ30sIGJvZHk6IEpTT04uc3RyaW5naWZ5KHtib3RfdG9rZW46ZG9jdW1lbnQuZ2V0RWxlbWVudEJ5"
    "SWQoJ3RnVG9rZW5JbicpLnZhbHVlLnRyaW0oKSwgY2hhdF9pZDpkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGdDaGF0SW4nKS52"
    "YWx1ZS50cmltKCl9KSB9KTsKICAgICAgICAgIHRvYXN0KHIub2sgPyAnVGVzdCBhbGVydCBzZW50IScgOiByLmRldGFpbCwgIXIu"
    "b2spOwogICAgICAgIH0gY2F0Y2ggKGVycikgeyB0b2FzdChlcnIubWVzc2FnZSwgdHJ1ZSk7IH0KICAgICAgfTsKCiAgICAgIGRv"
    "Y3VtZW50LmdldEVsZW1lbnRCeUlkKCdzdFN5bmNQcmljZXNCdG4nKS5vbmNsaWNrID0gdHJpZ2dlckZ1bGxTeW5jOwogICAgICBk"
    "b2N1bWVudC5nZXRFbGVtZW50QnlJZCgnc3RSZXRyeUZhaWxlZEJ0bicpLm9uY2xpY2sgPSByZXRyeUZhaWxlZFN5bmM7CiAgICAg"
    "IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzeW5jQmFyUmV0cnlCdG4nKS5vbmNsaWNrID0gcmV0cnlGYWlsZWRTeW5jOwogICAg"
    "ICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnc3RQcm9iZUJ0bicpLm9uY2xpY2sgPSBhc3luYyAoKSA9PiB7CiAgICAgICAgY29u"
    "c3QgYm94ID0gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ3N0UHJvYmVCb3gnKTsKICAgICAgICBib3guY2xhc3NMaXN0LnJlbW92"
    "ZSgnaGlkZGVuJyk7CiAgICAgICAgYm94LnRleHRDb250ZW50ID0gJ1Byb2JpbmcgWWFob28gZW5kcG9pbnRzIGZyb20gUmFpbHdh"
    "eSBmb3IgMDAwMS5LTC4uLic7CiAgICAgICAgdHJ5IHsKICAgICAgICAgIGNvbnN0IHIgPSBhd2FpdCBhcGkoJy9hcGkvc3luYy9w"
    "cm9iZT90aWNrZXI9MDAwMS5LTCcsIHsgbWV0aG9kOiAnUE9TVCcgfSk7CiAgICAgICAgICBjb25zdCBsaW5lcyA9IFtgVGlja2Vy"
    "OiAke3IueWFob29fc3ltYm9sfSAoJHtyLnRpbWVfbXl0fSlgXTsKICAgICAgICAgIGZvciAoY29uc3QgcCBvZiAoci5wcm9iZXMg"
    "fHwgW10pKSB7CiAgICAgICAgICAgIGxpbmVzLnB1c2goYOKAoiAke3AuZW5kcG9pbnR9OiBIVFRQICR7cC5zdGF0dXN9ICgke3Au"
    "bXN9bXMpICR7cC5vayA/ICdPSyAnICsgKHAuZGV0YWlsIHx8ICcnKSA6IHAuZGV0YWlsIHx8ICdmYWlsJ31gKTsKICAgICAgICAg"
    "IH0KICAgICAgICAgIGlmIChyLnZlcmRpY3QpIGxpbmVzLnB1c2goYFZlcmRpY3Q6ICR7ci52ZXJkaWN0fWApOwogICAgICAgICAg"
    "Ym94LnRleHRDb250ZW50ID0gbGluZXMuam9pbignXG4nKTsKICAgICAgICB9IGNhdGNoIChlcnIpIHsgYm94LnRleHRDb250ZW50"
    "ID0gJ1Byb2JlIGVycm9yOiAnICsgZXJyLm1lc3NhZ2U7IH0KICAgICAgfTsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQo"
    "J2JyaWRnZVJldmVhbEJ0bicpLm9uY2xpY2sgPSBhc3luYyAoKSA9PiB7CiAgICAgICAgdHJ5IHsKICAgICAgICAgIGNvbnN0IHIg"
    "PSBhd2FpdCBhcGkoJy9hcGkvc3luYy9icmlkZ2Uta2V5JywgeyBtZXRob2Q6J1BPU1QnLCBoZWFkZXJzOnsnQ29udGVudC1UeXBl"
    "JzonYXBwbGljYXRpb24vanNvbid9LCBib2R5OkpTT04uc3RyaW5naWZ5KHthY3Rpb246J3JldmVhbCd9KSB9KTsKICAgICAgICAg"
    "IGNhY2hlZEJyaWRnZUtleSA9IHIua2V5IHx8ICcnOwogICAgICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2JyaWRnZUtl"
    "eUluJykudmFsdWUgPSBjYWNoZWRCcmlkZ2VLZXk7CiAgICAgICAgICBhd2FpdCBsb2FkQnJpZGdlSW5mbygpOwogICAgICAgIH0g"
    "Y2F0Y2ggKGVycikgeyB0b2FzdChlcnIubWVzc2FnZSwgdHJ1ZSk7IH0KICAgICAgfTsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVu"
    "dEJ5SWQoJ2JyaWRnZUNvcHlCdG4nKS5vbmNsaWNrID0gYXN5bmMgKCkgPT4gewogICAgICAgIGlmICghY2FjaGVkQnJpZGdlS2V5"
    "KSB7CiAgICAgICAgICBjb25zdCByID0gYXdhaXQgYXBpKCcvYXBpL3N5bmMvYnJpZGdlLWtleScsIHsgbWV0aG9kOidQT1NUJywg"
    "aGVhZGVyczp7J0NvbnRlbnQtVHlwZSc6J2FwcGxpY2F0aW9uL2pzb24nfSwgYm9keTpKU09OLnN0cmluZ2lmeSh7YWN0aW9uOidy"
    "ZXZlYWwnfSkgfSk7CiAgICAgICAgICBjYWNoZWRCcmlkZ2VLZXkgPSByLmtleSB8fCAnJzsKICAgICAgICAgIGRvY3VtZW50Lmdl"
    "dEVsZW1lbnRCeUlkKCdicmlkZ2VLZXlJbicpLnZhbHVlID0gY2FjaGVkQnJpZGdlS2V5OwogICAgICAgICAgYXdhaXQgbG9hZEJy"
    "aWRnZUluZm8oKTsKICAgICAgICB9CiAgICAgICAgYXdhaXQgY29weVRleHRTYWZlKGNhY2hlZEJyaWRnZUtleSwgJ1N5bmMgS2V5"
    "Jyk7CiAgICAgIH07CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdicmlkZ2VSb3RhdGVCdG4nKS5vbmNsaWNrID0gYXN5"
    "bmMgKCkgPT4gewogICAgICAgIGlmICghY29uZmlybSgnR2VuZXJhdGUgYSBuZXcgU3luYyBQdXNoIEtleT8gRXhpc3RpbmcgbG9j"
    "YWxfc3luYy5weSBzY3JpcHRzIHdpbGwgbmVlZCB0aGUgbmV3IGtleS4nKSkgcmV0dXJuOwogICAgICAgIHRyeSB7CiAgICAgICAg"
    "ICBjb25zdCByID0gYXdhaXQgYXBpKCcvYXBpL3N5bmMvYnJpZGdlLWtleScsIHsgbWV0aG9kOidQT1NUJywgaGVhZGVyczp7J0Nv"
    "bnRlbnQtVHlwZSc6J2FwcGxpY2F0aW9uL2pzb24nfSwgYm9keTpKU09OLnN0cmluZ2lmeSh7YWN0aW9uOidyb3RhdGUnfSkgfSk7"
    "CiAgICAgICAgICBjYWNoZWRCcmlkZ2VLZXkgPSByLmtleSB8fCAnJzsKICAgICAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlk"
    "KCdicmlkZ2VLZXlJbicpLnZhbHVlID0gY2FjaGVkQnJpZGdlS2V5OwogICAgICAgICAgYXdhaXQgbG9hZEJyaWRnZUluZm8oKTsK"
    "ICAgICAgICAgIHRvYXN0KCdOZXcgU3luYyBLZXkgZ2VuZXJhdGVkJyk7CiAgICAgICAgfSBjYXRjaCAoZXJyKSB7IHRvYXN0KGVy"
    "ci5tZXNzYWdlLCB0cnVlKTsgfQogICAgICB9OwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYnJpZGdlQ29weVlhaG9v"
    "QnRuJykub25jbGljayA9IGFzeW5jICgpID0+IHsKICAgICAgICBpZiAoIWNhY2hlZEJyaWRnZUtleSkgewogICAgICAgICAgY29u"
    "c3QgciA9IGF3YWl0IGFwaSgnL2FwaS9zeW5jL2JyaWRnZS1rZXknLCB7IG1ldGhvZDonUE9TVCcsIGhlYWRlcnM6eydDb250ZW50"
    "LVR5cGUnOidhcHBsaWNhdGlvbi9qc29uJ30sIGJvZHk6SlNPTi5zdHJpbmdpZnkoe2FjdGlvbjoncmV2ZWFsJ30pIH0pOwogICAg"
    "ICAgICAgY2FjaGVkQnJpZGdlS2V5ID0gci5rZXkgfHwgJyc7CiAgICAgICAgICBhd2FpdCBsb2FkQnJpZGdlSW5mbygpOwogICAg"
    "ICAgIH0KICAgICAgICBhd2FpdCBjb3B5VGV4dFNhZmUoYHB5dGhvbiBsb2NhbF9zeW5jLnB5IC0tdXJsICR7bG9jYXRpb24ub3Jp"
    "Z2lufSAtLWtleSAke2NhY2hlZEJyaWRnZUtleX0gLS1zb3VyY2UgeWFob29gLCAnWWFob28gTG9jYWwgY29tbWFuZCcpOwogICAg"
    "ICB9OwogICAgICBkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYnJpZGdlQ29weU1vb21vb0J0bicpLm9uY2xpY2sgPSBhc3luYyAo"
    "KSA9PiB7CiAgICAgICAgaWYgKCFjYWNoZWRCcmlkZ2VLZXkpIHsKICAgICAgICAgIGNvbnN0IHIgPSBhd2FpdCBhcGkoJy9hcGkv"
    "c3luYy9icmlkZ2Uta2V5JywgeyBtZXRob2Q6J1BPU1QnLCBoZWFkZXJzOnsnQ29udGVudC1UeXBlJzonYXBwbGljYXRpb24vanNv"
    "bid9LCBib2R5OkpTT04uc3RyaW5naWZ5KHthY3Rpb246J3JldmVhbCd9KSB9KTsKICAgICAgICAgIGNhY2hlZEJyaWRnZUtleSA9"
    "IHIua2V5IHx8ICcnOwogICAgICAgICAgYXdhaXQgbG9hZEJyaWRnZUluZm8oKTsKICAgICAgICB9CiAgICAgICAgYXdhaXQgY29w"
    "eVRleHRTYWZlKGBweXRob24gbG9jYWxfc3luYy5weSAtLXVybCAke2xvY2F0aW9uLm9yaWdpbn0gLS1rZXkgJHtjYWNoZWRCcmlk"
    "Z2VLZXl9IC0tc291cmNlIG1vb21vb2AsICdNb29tb28gT3BlbkQgY29tbWFuZCcpOwogICAgICB9OwogICAgICBkb2N1bWVudC5n"
    "ZXRFbGVtZW50QnlJZCgnYXV0b1N5bmNDaGsnKS5vbmNoYW5nZSA9IGFzeW5jIGUgPT4gewogICAgICAgIHRyeSB7CiAgICAgICAg"
    "ICBjb25zdCByID0gYXdhaXQgYXBpKCcvYXBpL3N5bmMvYXV0bycsIHsgbWV0aG9kOidQT1NUJywgaGVhZGVyczp7J0NvbnRlbnQt"
    "VHlwZSc6J2FwcGxpY2F0aW9uL2pzb24nfSwgYm9keTogSlNPTi5zdHJpbmdpZnkoe2VuYWJsZWQ6IGUudGFyZ2V0LmNoZWNrZWR9"
    "KSB9KTsKICAgICAgICAgIHRvYXN0KHIuZW5hYmxlZCA/ICdBdXRvLVN5bmMgcmVzdW1lZCcgOiAnQXV0by1TeW5jIHBhdXNlZCcp"
    "OwogICAgICAgICAgdXBkYXRlU3luY0JhcihsYXN0U3luY09iaiwgbGFzdEZ1bmRPYmosIHIucXVldWUpOwogICAgICAgICAgaWYg"
    "KHIuZW5hYmxlZCkgcG9sbFN5bmMoKTsKICAgICAgICB9IGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9"
    "CiAgICAgIH07CiAgICAgIGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdzdFN5bmNGdW5kc0J0bicpLm9uY2xpY2sgPSBhc3luYyAo"
    "KSA9PiB7CiAgICAgICAgdHJ5IHsgYXdhaXQgYXBpKCcvYXBpL3N5bmMvZnVuZGFtZW50YWxzP2xpbWl0PTMwJm9ubHlfbWlzc2lu"
    "Zz10cnVlJywgeyBtZXRob2Q6J1BPU1QnIH0pOyB0b2FzdCgnU3luY2luZyBmdW5kYW1lbnRhbHMgYmF0Y2ggKDMwKS4uLicpOyBw"
    "b2xsU3luYygpOyB9CiAgICAgICAgY2F0Y2ggKGVycikgeyB0b2FzdChlcnIubWVzc2FnZSwgdHJ1ZSk7IH0KICAgICAgfTsKICAg"
    "ICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoJ2NzdlVwbG9hZEluJykub25jaGFuZ2UgPSBhc3luYyBlID0+IHsKICAgICAgICBj"
    "b25zdCBmID0gZS50YXJnZXQuZmlsZXNbMF07IGlmICghZikgcmV0dXJuOwogICAgICAgIGNvbnN0IGZkID0gbmV3IEZvcm1EYXRh"
    "KCk7IGZkLmFwcGVuZCgnZmlsZScsIGYpOwogICAgICAgIHRyeSB7IGNvbnN0IHIgPSBhd2FpdCBhcGkoJy9hcGkvdXBsb2FkLWNz"
    "dj9yZXBsYWNlPWZhbHNlJywgeyBtZXRob2Q6J1BPU1QnLCBib2R5OiBmZCB9KTsgdG9hc3QoYEltcG9ydGVkICR7ci5jb3VudH0g"
    "cm93c2ApOyBhd2FpdCBsb2FkU2NyZWVuZXIoKTsgfQogICAgICAgIGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRy"
    "dWUpOyB9CiAgICAgICAgZS50YXJnZXQudmFsdWUgPSAnJzsKICAgICAgfTsKICAgICAgZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQo"
    "J2FkZFN0b2NrRm9ybScpLm9uc3VibWl0ID0gYXN5bmMgZSA9PiB7CiAgICAgICAgZS5wcmV2ZW50RGVmYXVsdCgpOwogICAgICAg"
    "IHRyeSB7CiAgICAgICAgICBhd2FpdCBhcGkoJy9hcGkvc3RvY2tzJywgeyBtZXRob2Q6J1BPU1QnLCBoZWFkZXJzOnsnQ29udGVu"
    "dC1UeXBlJzonYXBwbGljYXRpb24vanNvbid9LCBib2R5OiBKU09OLnN0cmluZ2lmeSh7IHRpY2tlcjpkb2N1bWVudC5nZXRFbGVt"
    "ZW50QnlJZCgnYXNUaWNrZXInKS52YWx1ZSwgY29kZTpkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYXNDb2RlJykudmFsdWUsIGNh"
    "dGVnb3J5OmRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCdhc0NhdCcpLnZhbHVlLCBuYW1lOmRvY3VtZW50LmdldEVsZW1lbnRCeUlk"
    "KCdhc05hbWUnKS52YWx1ZSwgc2hhcmlhaDpkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgnYXNTaGFyaWFoJykuY2hlY2tlZCB9KSB9"
    "KTsKICAgICAgICAgIGUudGFyZ2V0LnJlc2V0KCk7IHRvYXN0KCdDb3VudGVyIGFkZGVkJyk7IGxvYWRTY3JlZW5lcigpOwogICAg"
    "ICAgIH0gY2F0Y2ggKGVycikgeyB0b2FzdChlcnIubWVzc2FnZSwgdHJ1ZSk7IH0KICAgICAgfTsKICAgICAgZG9jdW1lbnQuZ2V0"
    "RWxlbWVudEJ5SWQoJ3Jlc2V0RGJCdG4nKS5vbmNsaWNrID0gYXN5bmMgKCkgPT4gewogICAgICAgIGlmICghY29uZmlybSgnUmVz"
    "ZXQgU1FMaXRlIGRhdGFiYXNlIHRvIGNsZWFuIHNlZWQgbWV0YWRhdGEgKHJlbW92ZXMgY2FjaGVkIHF1b3Rlcy90cmFkZXMpPycp"
    "KSByZXR1cm47CiAgICAgICAgYXdhaXQgYXBpKCcvYXBpL3Jlc2V0JywgeyBtZXRob2Q6J1BPU1QnIH0pOyB0b2FzdCgnRGF0YWJh"
    "c2UgcmVzZXQnKTsgYXdhaXQgbG9hZFNjcmVlbmVyKCk7IGxvYWRTZXR0aW5ncygpOwogICAgICB9OwogICAgICBkb2N1bWVudC5n"
    "ZXRFbGVtZW50QnlJZCgnc2F2ZVRoQnRuJykub25jbGljayA9IGFzeW5jICgpID0+IHsKICAgICAgICB0cnkgewogICAgICAgICAg"
    "YXdhaXQgYXBpKCcvYXBpL3Jpc2stdGhyZXNob2xkcycsIHsgbWV0aG9kOidQT1NUJywgaGVhZGVyczp7J0NvbnRlbnQtVHlwZSc6"
    "J2FwcGxpY2F0aW9uL2pzb24nfSwgYm9keTogSlNPTi5zdHJpbmdpZnkoeyBtaW5fcHJpY2Vfcm06ZG9jdW1lbnQuZ2V0RWxlbWVu"
    "dEJ5SWQoJ3RoTWluUCcpLnZhbHVlLCBtaW5fYWR0dl9ybTpkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGhNaW5BZHR2JykudmFs"
    "dWUsIG1heF81MndfZHJhd2Rvd25fcGN0OmRvY3VtZW50LmdldEVsZW1lbnRCeUlkKCd0aE1heERkJykudmFsdWUsIG1heF9kYWls"
    "eV9kcm9wX3BjdDpkb2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGhNYXhEcm9wJykudmFsdWUsIHJzaV9vdmVyc29sZF9ibG9jazpk"
    "b2N1bWVudC5nZXRFbGVtZW50QnlJZCgndGhSc2lMbycpLnZhbHVlLCByc2lfb3ZlcmJvdWdodF9ibG9jazpkb2N1bWVudC5nZXRF"
    "bGVtZW50QnlJZCgndGhSc2lIaScpLnZhbHVlIH0pIH0pOwogICAgICAgICAgdG9hc3QoJ1Jpc2sgdGhyZXNob2xkcyBzYXZlZCcp"
    "OyBhd2FpdCBsb2FkU2NyZWVuZXIoKTsKICAgICAgICB9IGNhdGNoIChlcnIpIHsgdG9hc3QoZXJyLm1lc3NhZ2UsIHRydWUpOyB9"
    "CiAgICAgIH07CgogICAgICBsb2FkU2NyZWVuZXIoKTsKICAgIH0pOwogIDwvc2NyaXB0Pgo8L2JvZHk+CjwvaHRtbD4K"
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
        # One-time v3.0.4 recovery: unlock any false single-404 cooldowns & ensure sync_push_key exists
        mig_304 = conn.execute("SELECT 1 FROM settings WHERE key = '_migrated_v304_reset_cooldown'").fetchone()
        if not mig_304:
            conn.execute("UPDATE stocks SET price_fail_count = 0, price_attempted_at = NULL WHERE price IS NULL OR price <= 0")
            conn.execute(
                "UPDATE stocks SET fund_fail_count = 0, fund_attempted_at = NULL "
                "WHERE NOT EXISTS (SELECT 1 FROM fundamentals f WHERE f.ticker = stocks.ticker)"
            )
            conn.execute(
                "INSERT INTO settings (key, value_json, updated_at) VALUES ('_migrated_v304_reset_cooldown', 'true', ?)",
                (now_myt_str(),),
            )
        has_pk = conn.execute("SELECT 1 FROM settings WHERE key = 'sync_push_key'").fetchone()
        if not has_pk:
            conn.execute(
                "INSERT INTO settings (key, value_json, updated_at) VALUES ('sync_push_key', ?, ?)",
                (json.dumps(secrets.token_urlsafe(24)), now_myt_str()),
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
_SPARK_DISABLED_UNTIL: float = 0.0
_TEMP_SKIP_UNTIL: dict[str, float] = {}   # Short rotation TTL so 1 slow/bad ticker never blocks the head!
_ADAPTIVE_CONC: int = 3
_CLEAN_STREAK: int = 0

_YAHOO_UAS = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 18_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.1 Mobile/15E148 Safari/604.1",
)
_YAHOO_HOSTS = ("query1.finance.yahoo.com", "query2.finance.yahoo.com")

_WARRANT_NAME_RE = re.compile(r"\b(?:WARRANT|WARRANTS|CALL\s+WARRANT|PUT\s+WARRANT|RIGHTS?|ICPS|RCPS|LOAN\s+STOCK|STRUCTURED\s+WARRANT)\b", re.I)
_EQUITY_CODE_RE = re.compile(r"^\d{4}$")

PRICE_SYNC_RT: dict[str, Any] = {
    "running": False,
    "rate_tps": 0.0,
    "mode": "v7-spark+v8",
    "conc": 3,
    "backoff_secs": 0,
    "last_batch_ok": 0,
    "last_batch_404": 0,
    "last_batch_429": 0,
    "last_batch_403": 0,
    "last_batch_to": 0,
    "last_sym": "",
}


def _yahoo_hdrs(idx: int = 0) -> dict[str, str]:
    return {
        "User-Agent": _YAHOO_UAS[idx % len(_YAHOO_UAS)],
        "Accept": "application/json,text/plain,*/*",
        "Accept-Language": "en-US,en;q=0.9",
        "Origin": "https://finance.yahoo.com",
        "Referer": "https://finance.yahoo.com/",
    }


def _is_probable_equity(row: dict[str, Any]) -> bool:
    """True for normal 4-digit Bursa equities/REITs/ETFs; False for warrants/ICPS/rights."""
    code = str(row.get("code") or "").strip().upper()
    code_clean = re.sub(r"\.KL$", "", code)
    name = str(row.get("name") or "")
    if code_clean and not _EQUITY_CODE_RE.match(code_clean):
        return False
    if _WARRANT_NAME_RE.search(name):
        return False
    tk_clean = re.sub(r"\.KL$", "", str(row.get("ticker") or "").upper())
    if re.search(r"(?:-[WC]\w*|WA|WB|WC|WD|LA|LB|PA|PB|OR|C\d{1,3})$", tk_clean) and len(tk_clean) > 4:
        return False
    return True


def _get_sync_push_key() -> tuple[str, bool]:
    """Return (secret_key, is_env_override)."""
    env_k = os.getenv("SYNC_PUSH_KEY", "").strip()
    if env_k:
        return env_k, True
    k = str(get_setting("sync_push_key", "") or "").strip()
    if not k:
        k = secrets.token_urlsafe(24)
        set_setting("sync_push_key", k)
    return k, False


def _verify_sync_key(x_sync_key: str | None, authorization: str | None) -> bool:
    expected, _ = _get_sync_push_key()
    cand = (x_sync_key or "").strip()
    if not cand and authorization and authorization.lower().startswith("bearer "):
        cand = authorization[7:].strip()
    if not cand or not expected:
        return False
    return hmac.compare_digest(cand, expected)


def _now_iso_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _cutoff_iso_utc(hours_ago: float) -> str:
    return (datetime.now(timezone.utc) - timedelta(hours=hours_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _merged_sync_state() -> dict[str, Any]:
    st = dict(get_setting("sync_state", {}) or {})
    st["running"] = bool(PRICE_SYNC_RT["running"] or st.get("running"))
    st["rate_tps"] = round(float(PRICE_SYNC_RT.get("rate_tps") or 0.0), 2)
    st["mode"] = PRICE_SYNC_RT.get("mode", "v7-spark+v8")
    st["conc"] = int(PRICE_SYNC_RT.get("conc") or _ADAPTIVE_CONC)
    rem = max(0, int(round(_PRICE_BACKOFF_UNTIL - time.monotonic())))
    st["backoff_secs"] = rem
    st["spark_disabled_secs"] = max(0, int(round(_SPARK_DISABLED_UNTIL - time.monotonic())))
    st["last_batch_ok"] = int(PRICE_SYNC_RT.get("last_batch_ok") or 0)
    st["last_batch_404"] = int(PRICE_SYNC_RT.get("last_batch_404") or 0)
    st["last_batch_429"] = int(PRICE_SYNC_RT.get("last_batch_429") or 0)
    st["last_batch_403"] = int(PRICE_SYNC_RT.get("last_batch_403") or 0)
    st["last_batch_to"] = int(PRICE_SYNC_RT.get("last_batch_to") or 0)
    st["last_sym"] = PRICE_SYNC_RT.get("last_sym", "")
    return st


def get_sync_queue_stats() -> dict[str, Any]:
    """Real SQLite queue metrics distinguishing full OHLCV vs close-only spark discovery."""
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
            SUM(CASE WHEN price IS NOT NULL AND price > 0 AND adtv_rm IS NOT NULL AND adtv_rm > 0 THEN 1 ELSE 0 END) AS ohlcv_count,
            SUM(CASE WHEN price IS NOT NULL AND price > 0 AND (adtv_rm IS NULL OR adtv_rm <= 0) THEN 1 ELSE 0 END) AS spark_only_count,
            SUM(CASE WHEN (price IS NULL OR price <= 0)
                      AND (price_fail_count < 3 OR price_attempted_at IS NULL OR price_attempted_at < ?)
                     THEN 1 ELSE 0 END) AS unpriced_pending,
            SUM(CASE WHEN (price IS NULL OR price <= 0)
                      AND price_fail_count >= 3 AND price_attempted_at >= ?
                     THEN 1 ELSE 0 END) AS unpriced_cooldown,
            SUM(CASE WHEN price IS NOT NULL AND price >= ? AND (adtv_rm IS NULL OR adtv_rm <= 0)
                      AND (price_fail_count < 3 OR price_attempted_at IS NULL OR price_attempted_at < ?)
                     THEN 1 ELSE 0 END) AS ohlcv_enrich_pending
        FROM stocks
        """,
        (price_cool, price_cool, min_p, price_cool),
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
        "ohlcv_count": int(row.get("ohlcv_count") or 0),
        "spark_only_count": int(row.get("spark_only_count") or 0),
        "unpriced_pending": int(row.get("unpriced_pending") or 0),
        "unpriced_cooldown": int(row.get("unpriced_cooldown") or 0),
        "ohlcv_enrich_pending": int(row.get("ohlcv_enrich_pending") or 0),
        "fund_cached_count": int(fund_cached or 0),
        "fund_candidates_pending": int(cand_row.get("c") or 0),
        "fund_cooldown": int(fcool_row.get("c") or 0),
        "auto_enabled": bool(get_setting("auto_sync_enabled", True)),
    }


def reset_failed_sync_cooldowns() -> dict[str, Any]:
    """Immediately unlock all unpriced / missing-fund counters stuck in cooldown."""
    global _PRICE_BACKOFF_UNTIL, _FUND_BACKOFF_UNTIL, _SPARK_DISABLED_UNTIL, _ADAPTIVE_CONC
    with tx(immediate=True) as conn:
        c1 = conn.execute(
            "UPDATE stocks SET price_fail_count = 0, price_attempted_at = NULL "
            "WHERE (price IS NULL OR price <= 0 OR adtv_rm IS NULL) AND price_fail_count > 0"
        ).rowcount
        c2 = conn.execute(
            "UPDATE stocks SET fund_fail_count = 0, fund_attempted_at = NULL "
            "WHERE NOT EXISTS (SELECT 1 FROM fundamentals f WHERE f.ticker = stocks.ticker) AND fund_fail_count > 0"
        ).rowcount
    _PRICE_BACKOFF_UNTIL = 0.0
    _FUND_BACKOFF_UNTIL = 0.0
    _SPARK_DISABLED_UNTIL = 0.0
    _TEMP_SKIP_UNTIL.clear()
    _ADAPTIVE_CONC = 3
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
            # Cap at +1 on first miss, only lock at 3 on repeated confirmation
            conn.executemany(
                "UPDATE stocks SET price_attempted_at = ?, price_fail_count = CASE WHEN price_fail_count >= 1 THEN 3 ELSE 1 END WHERE ticker = ?",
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


def _persist_price_metrics(ticker: str, metrics: dict[str, Any], source: str = "yahoo") -> None:
    _persist_price_metrics_bulk([(ticker, metrics)], source=source)


def _persist_price_metrics_bulk(items: list[tuple[str, dict[str, Any]]], source: str = "yahoo") -> None:
    if not items:
        return
    now = now_myt_str()
    ts_iso = _now_iso_utc()
    with tx(immediate=True) as conn:
        stock_params = []
        for tk, m in items:
            src_tk = str(m.get("_source") or source or "yahoo")
            sp_json = json.dumps(m.get("spark") or [])
            stock_params.append((
                m.get("price"),
                m.get("change_pct"),
                m.get("high_52w"),
                m.get("low_52w"),
                m.get("drawdown_52w_pct"),
                m.get("ema20"),
                m.get("ema50"),
                m.get("rsi14"),
                m.get("adtv_rm"),
                sp_json,
                src_tk,
                now,
                ts_iso,
                tk,
            ))
        conn.executemany(
            """
            UPDATE stocks SET
                price = COALESCE(?, price),
                change_pct = COALESCE(?, change_pct),
                high_52w = COALESCE(?, high_52w),
                low_52w = COALESCE(?, low_52w),
                drawdown_52w_pct = COALESCE(?, drawdown_52w_pct),
                ema20 = COALESCE(?, ema20),
                ema50 = COALESCE(?, ema50),
                rsi14 = COALESCE(?, rsi14),
                adtv_rm = COALESCE(?, adtv_rm),
                spark_json = CASE WHEN ? != '[]' THEN ? ELSE spark_json END,
                price_source = ?,
                price_updated_at = ?,
                price_attempted_at = ?,
                price_fail_count = 0
            WHERE ticker = ?
            """.replace(
                "spark_json = CASE WHEN ? != '[]' THEN ? ELSE spark_json END",
                "spark_json = CASE WHEN ? != '[]' THEN ? ELSE spark_json END",
            ),
            [
                (p[0], p[1], p[2], p[3], p[4], p[5], p[6], p[7], p[8], p[9], p[9], p[10], p[11], p[12], p[13])
                for p in stock_params
            ],
        )
        pos_params = [(m["price"], now, tk) for tk, m in items if m.get("price") is not None]
        if pos_params:
            conn.executemany(
                "UPDATE paper_positions SET curr_price = ?, updated_at = ? WHERE ticker = ?",
                pos_params,
            )


def compute_metrics_from_arrays(
    closes_raw: list[Any],
    highs_raw: list[Any] | None = None,
    lows_raw: list[Any] | None = None,
    volumes_raw: list[Any] | None = None,
    turnovers_raw: list[Any] | None = None,
    timestamps_raw: list[Any] | None = None,
    meta: dict[str, Any] | None = None,
    close_only_mode: bool = False,
) -> dict[str, Any] | None:
    """
    Shared pure-Python metrics engine used by Yahoo v8/chart, Yahoo v7/spark, CSV, and Local/Moomoo push!
    Prefers exact RM `turnovers` (e.g. Moomoo OpenD) over `close * volume` when present.
    Leaves high/low/drawdown/adtv_rm as None when missing so Risk Gate stays strictly fail-closed!
    """
    try:
        closes: list[float] = []
        highs: list[float] = []
        lows: list[float] = []
        dv_pairs: list[float] = []
        last_ts = 0
        hr = highs_raw or []
        lr = lows_raw or []
        vr = volumes_raw or []
        tr = turnovers_raw or []
        tsr = timestamps_raw or []
        meta = meta or {}

        for i, c in enumerate(closes_raw or []):
            if c is None:
                continue
            try:
                cf = float(c)
            except Exception:
                continue
            if cf != cf or cf <= 0:
                continue
            closes.append(cf)
            if i < len(tsr) and tsr[i] is not None:
                try:
                    last_ts = int(tsr[i])
                except Exception:
                    pass
            if i < len(hr) and hr[i] is not None:
                try:
                    hf = float(hr[i])
                    if hf == hf and hf > 0:
                        highs.append(hf)
                except Exception:
                    pass
            if i < len(lr) and lr[i] is not None:
                try:
                    lf = float(lr[i])
                    if lf == lf and lf > 0:
                        lows.append(lf)
                except Exception:
                    pass
            tv_added = False
            if i < len(tr) and tr[i] is not None:
                try:
                    tf = float(tr[i])
                    if tf == tf and tf > 0:
                        dv_pairs.append(tf)
                        tv_added = True
                except Exception:
                    pass
            if not tv_added and i < len(vr) and vr[i] is not None:
                try:
                    vf = float(vr[i])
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
            if highs:
                highs.append(rm_p)
            if lows:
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

        if highs and lows and not close_only_mode:
            high_52w = round(max(highs), 3)
            low_52w = round(min(lows), 3)
            dd_52w = round(max(0.0, ((high_52w - last_p) / high_52w) * 100.0), 2) if high_52w > 0 else None
        elif not close_only_mode and (highs or lows):
            high_52w = round(max(highs) if highs else max(closes), 3)
            low_52w = round(min(lows) if lows else min(closes), 3)
            dd_52w = round(max(0.0, ((high_52w - last_p) / high_52w) * 100.0), 2) if high_52w > 0 else None
        else:
            high_52w = None
            low_52w = None
            dd_52w = None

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


def extract_chart_json_metrics(payload: dict[str, Any]) -> dict[str, Any] | None:
    """Pure-Python parser for Yahoo v8/finance/chart JSON."""
    chart = (payload or {}).get("chart") or {}
    results = chart.get("result") or []
    if not results:
        return None
    res = results[0] or {}
    quotes = ((res.get("indicators") or {}).get("quote") or [{}])[0] or {}
    has_hl = bool(quotes.get("high") and quotes.get("low"))
    return compute_metrics_from_arrays(
        closes_raw=quotes.get("close") or [],
        highs_raw=quotes.get("high") or [],
        lows_raw=quotes.get("low") or [],
        volumes_raw=quotes.get("volume") or [],
        timestamps_raw=res.get("timestamp") or [],
        meta=res.get("meta") or {},
        close_only_mode=not has_hl,
    )


async def _fetch_spark_v7_batch(
    client: httpx.AsyncClient,
    syms: list[str],
    host_idx: int = 0,
) -> tuple[str, dict[str, dict[str, Any]], set[str], str]:
    """
    Fetch up to 20 symbols in ONE HTTP request via Yahoo v7/finance/spark!
    Returns (status, metrics_by_sym, missing_syms, detail)
      status: 'ok' | 'rate_limit' | 'blocked' | 'transient'
    """
    if not syms:
        return "ok", {}, set(), ""
    host = _YAHOO_HOSTS[host_idx % len(_YAHOO_HOSTS)]
    joined = ",".join(syms[:20])
    url = f"https://{host}/v7/finance/spark?symbols={joined}&range=1y&interval=1d"
    try:
        r = await client.get(url, headers=_yahoo_hdrs(host_idx))
        sc = r.status_code
        if sc == 429:
            return "rate_limit", {}, set(), "Yahoo spark 429"
        if sc in (401, 403):
            return "blocked", {}, set(), f"Yahoo spark HTTP {sc}"
        if sc >= 500 or sc != 200:
            return "transient", {}, set(), f"Yahoo spark HTTP {sc}"
        data = r.json()
        spark_obj = (data or {}).get("spark") or {}
        results = spark_obj.get("result") or []
        found: dict[str, dict[str, Any]] = {}
        for item in results:
            sym = str(item.get("symbol") or "").upper()
            resp_list = item.get("response") or []
            if not sym or not resp_list:
                continue
            resp = resp_list[0] or {}
            quotes = ((resp.get("indicators") or {}).get("quote") or [{}])[0] or {}
            has_hlv = bool(quotes.get("high") and quotes.get("low") and quotes.get("volume"))
            m = compute_metrics_from_arrays(
                closes_raw=quotes.get("close") or [],
                highs_raw=quotes.get("high") or [],
                lows_raw=quotes.get("low") or [],
                volumes_raw=quotes.get("volume") or [],
                timestamps_raw=resp.get("timestamp") or [],
                meta=resp.get("meta") or {},
                close_only_mode=not has_hlv,
            )
            if m:
                m["_source"] = "yahoo" if (has_hlv and m.get("adtv_rm") is not None) else "yahoo_spark"
                found[sym] = m
        missing = {s.upper() for s in syms[:20]} - set(found.keys())
        return "ok", found, missing, ""
    except httpx.TimeoutException:
        return "transient", {}, set(), "Yahoo spark timeout"
    except Exception as e:
        return "transient", {}, set(), f"spark err: {str(e)[:60]}"


async def _fetch_chart_v8_one(
    client: httpx.AsyncClient,
    sym: str,
    host_idx: int = 0,
    range_str: str = "1y",
) -> tuple[str, dict[str, Any] | None, str]:
    """
    Returns (status, payload_or_metrics, detail) where status is one of:
      'ok' | 'not_found' | 'empty' | 'rate_limit' | 'blocked' | 'timeout' | 'transient'
    """
    host = _YAHOO_HOSTS[host_idx % len(_YAHOO_HOSTS)]
    url = f"https://{host}/v8/finance/chart/{sym}?range={range_str}&interval=1d"
    try:
        r = await client.get(url, headers=_yahoo_hdrs(host_idx))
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
        return "timeout", None, f"Timeout {sym}"
    except Exception as e:
        return "transient", None, str(e)[:80]


def _prioritize_and_rotate(rows: list[dict[str, Any]], watch_set: set[str], core_codes: set[str], limit: int) -> list[dict[str, Any]]:
    """
    Put watchlist + core blue-chips + clean 4-digit equities FIRST, warrants/ICPS LAST.
    Skip tickers inside short in-memory _TEMP_SKIP_UNTIL so 1 bad row never hogs the head!
    """
    now_m = time.monotonic()
    # Prune expired skips
    expired = [k for k, v in _TEMP_SKIP_UNTIL.items() if v <= now_m]
    for k in expired:
        _TEMP_SKIP_UNTIL.pop(k, None)

    fresh = [r for r in rows if _TEMP_SKIP_UNTIL.get(r["ticker"], 0.0) <= now_m]
    if not fresh:
        fresh = rows

    def _rank(r: dict[str, Any]) -> tuple[int, int, int, str, str]:
        tk = r["ticker"]
        code_c = re.sub(r"\.KL$", "", str(r.get("code") or "").upper())
        is_watch = 0 if tk in watch_set else 1
        is_core = 0 if code_c in core_codes else 1
        is_eq = 0 if _is_probable_equity(r) else 1
        att = str(r.get("price_attempted_at") or "")
        return (is_watch, is_core, is_eq, att, tk)

    fresh.sort(key=_rank)
    return fresh[:limit]


async def run_fast_price_batch_async(
    batch_size: int = 20,
    concurrency: int | None = None,
    refresh_klci: bool = False,
) -> dict[str, Any]:
    """
    Multi-Tier Adaptive Sync Engine (v3.0.4):
      Phase 1: Unpriced queue -> tries Yahoo v7/finance/spark (20 symbols in 1 call!) first;
               if spark returns 401/403, disables spark 15m and falls straight to v8/chart.
      Phase 2: Enrich close-only spark rows (price >= min_price, adtv_rm IS NULL) with full v8 OHLCV.
      Phase 3: Periodic live refresh of oldest priced tickers during market hours.
      Adaptive concurrency (3 -> 2 -> 1 on 429, up to 4 on clean streaks) + short rotation TTL on timeouts.
      yfinance fallback triggers on BOTH 401/403 AND full-batch 429!
    """
    global _PRICE_BACKOFF_UNTIL, _SPARK_DISABLED_UNTIL, _ADAPTIVE_CONC, _CLEAN_STREAK
    if not _PRICE_SYNC_LOCK.acquire(blocking=False):
        return _merged_sync_state()

    t0 = time.monotonic()
    state = get_setting("sync_state", {"running": False, "cursor": 0, "batch_end": 0, "updated": 0, "total": 0, "last_at": None, "last_error": None})
    PRICE_SYNC_RT["running"] = True
    try:
        bs = max(5, min(20, int(batch_size)))
        conc = max(1, min(4, int(concurrency if concurrency is not None else _ADAPTIVE_CONC)))
        PRICE_SYNC_RT["conc"] = conc
        price_cool = _cutoff_iso_utc(12.0)
        th = get_setting("risk_thresholds", DEFAULT_RISK_THRESHOLDS)
        min_p = float(th.get("min_price_rm", 0.20))
        watch_set = {r["ticker"] for r in query_all("SELECT ticker FROM watchlist")}
        core_codes = {c for c, *_ in BURSA_CORE_DIRECTORY}

        # Pick phase cleanly
        unpriced_pool = query_all(
            """
            SELECT * FROM stocks
            WHERE (price IS NULL OR price <= 0)
              AND (price_fail_count < 3 OR price_attempted_at IS NULL OR price_attempted_at < ?)
            LIMIT 250
            """,
            (price_cool,),
        )
        phase = "catchup"
        batch = _prioritize_and_rotate(unpriced_pool, watch_set, core_codes, bs) if unpriced_pool else []

        if not batch:
            enrich_pool = query_all(
                """
                SELECT * FROM stocks
                WHERE price IS NOT NULL AND price >= ? AND (adtv_rm IS NULL OR adtv_rm <= 0)
                  AND (price_fail_count < 3 OR price_attempted_at IS NULL OR price_attempted_at < ?)
                LIMIT 120
                """,
                (min_p, price_cool),
            )
            if enrich_pool:
                phase = "enrich_ohlcv"
                batch = _prioritize_and_rotate(enrich_pool, watch_set, core_codes, min(bs, 12))

        if not batch:
            phase = "refresh"
            batch = query_all(
                """
                SELECT * FROM stocks
                WHERE price IS NOT NULL AND price > 0
                ORDER BY COALESCE(price_attempted_at, '') ASC, ticker ASC
                LIMIT ?
                """,
                (min(bs, 16),),
            )

        if not batch:
            state["updated"] = 0
            state["last_at"] = now_myt_str()
            return state

        state["running"] = True
        set_setting("sync_state", state)

        ok_items: list[tuple[str, dict[str, Any]]] = []
        not_found_tks: list[str] = []
        empty_tks: list[str] = []
        rate_limited = 0
        blocked_cnt = 0
        timeout_cnt = 0
        transient_cnt = 0
        last_err_msg: str | None = None
        last_sym = ""
        mode_used = "v8-http"
        remaining_for_v8 = list(batch)

        limits = httpx.Limits(max_connections=conc + 2, max_keepalive_connections=conc + 1)
        async with httpx.AsyncClient(timeout=httpx.Timeout(12.0, connect=6.0), limits=limits, follow_redirects=True) as client:
            # --- TIER 1: Yahoo v7/finance/spark (20 symbols in 1 call!) ONLY for unpriced catchup ---
            if phase == "catchup" and time.monotonic() >= _SPARK_DISABLED_UNTIL:
                sym_map_sp = {}
                for st_row in batch:
                    s_y = ticker_for_yahoo(st_row)
                    if s_y:
                        sym_map_sp[s_y.upper()] = st_row
                if sym_map_sp:
                    last_sym = f"spark({len(sym_map_sp)})"
                    sp_status, sp_found, sp_missing, sp_detail = await _fetch_spark_v7_batch(
                        client, list(sym_map_sp.keys()), host_idx=int(time.monotonic()) % 2
                    )
                    if sp_status == "ok":
                        mode_used = "v7-spark"
                        for sym_u, m in sp_found.items():
                            st_row = sym_map_sp[sym_u]
                            ok_items.append((st_row["ticker"], m))
                        # Missing from spark -> verify gently with v8 (or single-miss mark) later
                        remaining_for_v8 = [sym_map_sp[s_u] for s_u in sorted(sp_missing)[:8]]
                        # If spark gave 0 hits AND missing == all, disable spark briefly & let v8 try all
                        if not sp_found:
                            remaining_for_v8 = list(batch)
                    elif sp_status == "blocked":
                        _SPARK_DISABLED_UNTIL = time.monotonic() + 900.0
                        blocked_cnt += 1
                        last_err_msg = f"{sp_detail} — switching to v8-http"
                    elif sp_status == "rate_limit":
                        rate_limited += 1
                        last_err_msg = "Yahoo 429 on spark — trying gentle v8/backoff"
                    else:
                        transient_cnt += 1
                        last_err_msg = sp_detail

            # --- TIER 2: Adaptive Yahoo v8/finance/chart ---
            if remaining_for_v8 and (phase != "catchup" or len(ok_items) == 0 or len(remaining_for_v8) <= 8) and rate_limited == 0:
                if mode_used == "v7-spark" and ok_items:
                    # Only verify a few spark-misses per cycle so we stay super light on rate-limit
                    v8_targets = remaining_for_v8[:5]
                else:
                    mode_used = "v8-http"
                    v8_targets = remaining_for_v8

                sem = asyncio.Semaphore(conc)

                async def _worker(idx: int, st_row: dict[str, Any]) -> None:
                    nonlocal rate_limited, blocked_cnt, timeout_cnt, transient_cnt, last_err_msg, last_sym
                    sym = ticker_for_yahoo(st_row)
                    if not sym:
                        not_found_tks.append(st_row["ticker"])
                        return
                    async with sem:
                        await asyncio.sleep(0.18 + 0.12 * (idx % max(1, conc)))
                        last_sym = sym
                        status, m, detail = await _fetch_chart_v8_one(client, sym, host_idx=idx, range_str="1y")
                        if status == "ok" and m:
                            m["_source"] = "yahoo"
                            ok_items.append((st_row["ticker"], m))
                        elif status == "not_found":
                            not_found_tks.append(st_row["ticker"])
                        elif status == "empty":
                            empty_tks.append(st_row["ticker"])
                        elif status == "rate_limit":
                            rate_limited += 1
                            _TEMP_SKIP_UNTIL[st_row["ticker"]] = time.monotonic() + 90.0
                            last_err_msg = "Yahoo 429 rate-limit (Railway IP throttled — use Local Push or wait)"
                        elif status == "blocked":
                            blocked_cnt += 1
                            last_err_msg = f"{detail} — trying yfinance fallback"
                        elif status == "timeout":
                            timeout_cnt += 1
                            _TEMP_SKIP_UNTIL[st_row["ticker"]] = time.monotonic() + 180.0
                            last_err_msg = detail
                        else:
                            transient_cnt += 1
                            _TEMP_SKIP_UNTIL[st_row["ticker"]] = time.monotonic() + 120.0
                            last_err_msg = detail

                await asyncio.gather(*(_worker(i, r) for i, r in enumerate(v8_targets)))

        # --- TIER 3: Gentle yfinance fallback if HTTP hit 401/403 OR full 429 ---
        if not ok_items and (blocked_cnt > 0 or rate_limited > 0) and yf is not None:
            mode_used = "yf-fallback"
            for st_row in batch[:3]:
                last_sym = ticker_for_yahoo(st_row)
                res = await asyncio.to_thread(sync_single_quote, st_row["ticker"], False)
                if res.get("ok"):
                    ok_items.append((st_row["ticker"], res["metrics"]))
                    last_err_msg = None
                await asyncio.sleep(0.6)

        if ok_items:
            _persist_price_metrics_bulk(ok_items)
        if not_found_tks:
            _mark_price_attempt(not_found_tks, hard_404=True)
        if empty_tks:
            _mark_price_attempt(empty_tks, failed=True)

        # Adaptive concurrency & honest backoff
        if rate_limited > 0 or (blocked_cnt > 0 and len(ok_items) == 0):
            _CLEAN_STREAK = 0
            _ADAPTIVE_CONC = max(1, _ADAPTIVE_CONC - 1)
            _PRICE_BACKOFF_UNTIL = time.monotonic() + (45.0 if len(ok_items) == 0 else 20.0)
        elif (timeout_cnt + transient_cnt) >= max(3, len(batch) // 2) and len(ok_items) == 0:
            _CLEAN_STREAK = 0
            _ADAPTIVE_CONC = max(1, _ADAPTIVE_CONC - 1)
            _PRICE_BACKOFF_UNTIL = time.monotonic() + 25.0
        elif ok_items:
            _PRICE_BACKOFF_UNTIL = 0.0
            _CLEAN_STREAK += 1
            if _CLEAN_STREAK >= 3 and _ADAPTIVE_CONC < 4:
                _ADAPTIVE_CONC += 1
                _CLEAN_STREAK = 0

        if refresh_klci or (get_setting("benchmark", {}) or {}).get("price") is None:
            await asyncio.to_thread(sync_klci_benchmark)

        elapsed = max(0.2, time.monotonic() - t0)
        settled = len(ok_items) + len(not_found_tks) + len(empty_tks)
        tps = round(settled / elapsed, 2) if settled > 0 else 0.0

        q = get_sync_queue_stats()
        PRICE_SYNC_RT["rate_tps"] = tps
        PRICE_SYNC_RT["mode"] = mode_used
        PRICE_SYNC_RT["conc"] = _ADAPTIVE_CONC
        PRICE_SYNC_RT["last_batch_ok"] = len(ok_items)
        PRICE_SYNC_RT["last_batch_404"] = len(not_found_tks) + len(empty_tks)
        PRICE_SYNC_RT["last_batch_429"] = rate_limited
        PRICE_SYNC_RT["last_batch_403"] = blocked_cnt
        PRICE_SYNC_RT["last_batch_to"] = timeout_cnt
        PRICE_SYNC_RT["last_sym"] = last_sym

        state["updated"] = len(ok_items)
        state["batch_end"] = q["priced_count"]
        state["cursor"] = q["priced_count"]
        state["total"] = q["total"]
        state["last_at"] = now_myt_str()
        state["last_error"] = last_err_msg if (rate_limited > 0 or (len(ok_items) == 0 and last_err_msg)) else None
        state["is_catchup"] = (phase != "refresh")
        return state
    except Exception as e:
        state["last_error"] = str(e)[:160]
        return state
    finally:
        state["running"] = False
        PRICE_SYNC_RT["running"] = False
        set_setting("sync_state", state)
        _PRICE_SYNC_LOCK.release()


def run_batch_price_sync(batch_size: int = 20, refresh_klci: bool = False) -> dict[str, Any]:
    """Sync wrapper kept for compatibility; delegates to multi-tier async engine."""
    return asyncio.run(run_fast_price_batch_async(batch_size=batch_size, concurrency=None, refresh_klci=refresh_klci))


def sync_single_quote(ticker: str, try_v8_first: bool = True) -> dict[str, Any]:
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    row = query_one("SELECT * FROM stocks WHERE ticker = ?", (tk,))
    if not row:
        return {"ok": False, "detail": f"Ticker {tk} not found."}
    sym = ticker_for_yahoo(row)

    if try_v8_first:
        try:
            with httpx.Client(timeout=12.0, headers=_yahoo_hdrs(0), follow_redirects=True) as client:
                r = client.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{sym}?range=1y&interval=1d")
                if r.status_code == 200:
                    m = extract_chart_json_metrics(r.json())
                    if m:
                        _persist_price_metrics(tk, m, source="yahoo")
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
        _persist_price_metrics(tk, metrics, source="yahoo")
        return {"ok": True, "yahoo_symbol": sym, "metrics": metrics}
    except Exception as e:
        return {"ok": False, "detail": f"Yahoo error for {sym}: {str(e)[:120]}"}


async def probe_yahoo_endpoints(ticker: str = "0001.KL") -> dict[str, Any]:
    """Live server-side probe showing EXACT HTTP status returned from Railway to Yahoo."""
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    row = query_one("SELECT * FROM stocks WHERE ticker = ?", (tk,))
    sym = ticker_for_yahoo(row) if row else tk
    probes: list[dict[str, Any]] = []
    async with httpx.AsyncClient(timeout=httpx.Timeout(10.0, connect=5.0), follow_redirects=True) as client:
        for idx, (label, url) in enumerate([
            ("v8 query1", f"https://query1.finance.yahoo.com/v8/finance/chart/{sym}?range=1y&interval=1d"),
            ("v8 query2", f"https://query2.finance.yahoo.com/v8/finance/chart/{sym}?range=1y&interval=1d"),
            ("v7 spark", f"https://query1.finance.yahoo.com/v7/finance/spark?symbols={sym}&range=1y&interval=1d"),
        ]):
            t0 = time.monotonic()
            try:
                r = await client.get(url, headers=_yahoo_hdrs(idx))
                ms = int(round((time.monotonic() - t0) * 1000))
                ok = r.status_code == 200 and len(r.text) > 100
                detail = f"len={len(r.text)}"
                if r.status_code == 200 and "v8" in label:
                    m = extract_chart_json_metrics(r.json())
                    detail = f"price=RM{m['price']} adtv={m['adtv_rm']}" if m else "200 empty"
                    ok = m is not None
                elif r.status_code != 200:
                    detail = r.text[:90].replace("\n", " ")
                probes.append({"endpoint": label, "status": r.status_code, "ms": ms, "ok": ok, "detail": detail})
            except Exception as e:
                ms = int(round((time.monotonic() - t0) * 1000))
                probes.append({"endpoint": label, "status": "ERR", "ms": ms, "ok": False, "detail": str(e)[:80]})

    # Quick verdict
    codes = [p["status"] for p in probes]
    if any(p["ok"] for p in probes):
        verdict = "Yahoo reachable from Railway! Tap Sync / Retry Cooldown."
    elif 429 in codes or 403 in codes or 401 in codes:
        verdict = "Railway IP is rate-limited/blocked by Yahoo (429/403). Run local_sync.py (Yahoo home IP or Moomoo OpenD) using your Sync Key below."
    else:
        verdict = "Yahoo returned empty/errors from Railway. Try local_sync.py or check ticker code format."
    return {"ok": True, "ticker": tk, "yahoo_symbol": sym, "time_myt": now_myt_str(), "probes": probes, "verdict": verdict}


def apply_pushed_batch(payload: dict[str, Any]) -> dict[str, Any]:
    """Ingest prices/OHLCV pushed from local_sync.py (Yahoo home IP or Moomoo OpenD)."""
    default_src = str(payload.get("source") or "local_push").strip()[:32]
    items_in = payload.get("items") or []
    if not isinstance(items_in, list):
        return {"ok": False, "detail": "items must be a list."}

    to_persist: list[tuple[str, dict[str, Any]]] = []
    skipped = 0
    existing_rows = query_all("SELECT ticker, code FROM stocks")
    by_tk = {r["ticker"].upper(): r["ticker"] for r in existing_rows}
    by_code = {}
    for r in existing_rows:
        c = re.sub(r"\.KL$", "", str(r.get("code") or "").upper())
        if c:
            by_code[c.zfill(4) if c.isdigit() and len(c) < 4 else c] = r["ticker"]

    for item in items_in[:200]:
        if not isinstance(item, dict):
            skipped += 1
            continue
        raw_tk = str(item.get("ticker") or "").strip().upper()
        raw_cd = re.sub(r"^(?:MY\.|KLSE:)", "", str(item.get("code") or "").strip().upper())
        raw_cd = re.sub(r"\.KL$", "", raw_cd)
        if raw_cd.isdigit() and len(raw_cd) < 4:
            raw_cd = raw_cd.zfill(4)

        target_tk = None
        if raw_tk:
            tk_kl = raw_tk if raw_tk.endswith(".KL") else f"{raw_tk}.KL"
            target_tk = by_tk.get(tk_kl)
        if not target_tk and raw_cd:
            target_tk = by_code.get(raw_cd) or by_tk.get(f"{raw_cd}.KL")
        if not target_tk:
            skipped += 1
            continue

        metrics = None
        if isinstance(item.get("closes"), list) and item["closes"]:
            has_hl = bool(item.get("highs") and item.get("lows"))
            metrics = compute_metrics_from_arrays(
                closes_raw=item.get("closes") or [],
                highs_raw=item.get("highs") or [],
                lows_raw=item.get("lows") or [],
                volumes_raw=item.get("volumes") or [],
                turnovers_raw=item.get("turnovers") or [],
                timestamps_raw=item.get("timestamps") or [],
                meta=item.get("meta") if isinstance(item.get("meta"), dict) else {},
                close_only_mode=not has_hl,
            )
        elif item.get("price") is not None:
            p = _sanitize_price(item.get("price"))
            if p is not None:
                metrics = {
                    "price": p,
                    "change_pct": _safe_float(item.get("change_pct")),
                    "high_52w": _sanitize_price(item.get("high_52w")) if item.get("high_52w") is not None else None,
                    "low_52w": _sanitize_price(item.get("low_52w")) if item.get("low_52w") is not None else None,
                    "drawdown_52w_pct": _safe_float(item.get("drawdown_52w_pct")),
                    "ema20": _sanitize_price(item.get("ema20")) if item.get("ema20") is not None else None,
                    "ema50": _sanitize_price(item.get("ema50")) if item.get("ema50") is not None else None,
                    "rsi14": int(_safe_float(item.get("rsi14"))) if item.get("rsi14") is not None and _safe_float(item.get("rsi14")) is not None else None,
                    "adtv_rm": _safe_float(item.get("adtv_rm")),
                    "spark": item.get("spark") if isinstance(item.get("spark"), list) else [],
                }
        if not metrics:
            skipped += 1
            continue
        metrics["_source"] = str(item.get("source") or default_src)[:32]
        to_persist.append((target_tk, metrics))

    if to_persist:
        _persist_price_metrics_bulk(to_persist, source=default_src)
        st = get_setting("sync_state", {}) or {}
        st["last_at"] = now_myt_str()
        st["last_error"] = None
        st["updated"] = len(to_persist)
        set_setting("sync_state", st)
        PRICE_SYNC_RT["mode"] = default_src
        PRICE_SYNC_RT["last_batch_ok"] = len(to_persist)

    # Optional KLCI benchmark update
    bm_in = payload.get("benchmark")
    if isinstance(bm_in, dict):
        if isinstance(bm_in.get("closes"), list) and len(bm_in["closes"]) >= 2:
            cs = [float(x) for x in bm_in["closes"] if x is not None and float(x) > 0]
            if len(cs) >= 2:
                ref = cs[-22] if len(cs) >= 22 and cs[-22] > 0 else cs[0]
                set_setting("benchmark", {
                    "symbol": "^KLSE", "name": "FBM KLCI",
                    "price": round(cs[-1], 2),
                    "ret30d": round(((cs[-1] - ref) / ref) * 100.0, 2),
                    "updated_at": now_myt_str(),
                })
        elif bm_in.get("price") is not None:
            bp = _safe_float(bm_in.get("price"))
            if bp and bp > 0:
                set_setting("benchmark", {
                    "symbol": "^KLSE", "name": "FBM KLCI",
                    "price": round(bp, 2),
                    "ret30d": _safe_float(bm_in.get("ret30d")),
                    "updated_at": now_myt_str(),
                })

    return {"ok": True, "updated": len(to_persist), "skipped": skipped, "queue": get_sync_queue_stats()}


def sync_klci_benchmark() -> dict[str, Any]:
    cur = get_setting("benchmark", {"symbol": "^KLSE", "name": "FBM KLCI", "price": None, "ret30d": None, "updated_at": None})
    try:
        with httpx.Client(timeout=10.0, headers=_yahoo_hdrs(0), follow_redirects=True) as client:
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
        p_csv = _sanitize_price(rl.get("price") or rl.get("close") or rl.get("last") or rl.get("last_price"))
        chg_csv = _safe_float(rl.get("change_pct") or rl.get("chg_pct") or rl.get("daily_change_pct"))
        h52_csv = _sanitize_price(rl.get("high_52w") or rl.get("52w_high"))
        l52_csv = _sanitize_price(rl.get("low_52w") or rl.get("52w_low"))
        dd_csv = _safe_float(rl.get("drawdown_52w_pct") or rl.get("dd_52w_pct"))
        if dd_csv is None and p_csv and h52_csv and h52_csv > 0:
            dd_csv = round(max(0.0, ((h52_csv - p_csv) / h52_csv) * 100.0), 2)
        ema20_csv = _sanitize_price(rl.get("ema20"))
        ema50_csv = _sanitize_price(rl.get("ema50"))
        rsi_raw = _safe_float(rl.get("rsi14") or rl.get("rsi"))
        rsi_csv = int(round(rsi_raw)) if (rsi_raw is not None and 0 <= rsi_raw <= 100) else None
        adtv_csv = _safe_float(rl.get("adtv_rm") or rl.get("adtv") or rl.get("turnover"))
        parsed.append({
            "ticker": sym, "code": code, "name": name, "category": cat,
            "style_group": style_grp, "shariah": 1 if sh else 0,
            "domain": (rl.get("domain") or "").strip(),
            "logo": _smart_logo(sym, name), "bg": bg, "fg": fg,
            "pe": pe, "pb": pb, "div_yield_pct": dy,
            "fair_low": fl, "fair_high": fh, "fair_value_source": fv_src,
            "note": (rl.get("note") or "").strip(),
            "price": p_csv, "change_pct": chg_csv, "high_52w": h52_csv, "low_52w": l52_csv,
            "drawdown_52w_pct": dd_csv, "ema20": ema20_csv, "ema50": ema50_csv,
            "rsi14": rsi_csv, "adtv_rm": adtv_csv,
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
            if row["price"] is not None:
                now_c = now_myt_str()
                conn.execute(
                    """
                    UPDATE stocks SET
                        price = ?,
                        change_pct = COALESCE(?, change_pct),
                        high_52w = COALESCE(?, high_52w),
                        low_52w = COALESCE(?, low_52w),
                        drawdown_52w_pct = COALESCE(?, drawdown_52w_pct),
                        ema20 = COALESCE(?, ema20),
                        ema50 = COALESCE(?, ema50),
                        rsi14 = COALESCE(?, rsi14),
                        adtv_rm = COALESCE(?, adtv_rm),
                        price_source = 'csv_import',
                        price_updated_at = ?,
                        price_attempted_at = ?,
                        price_fail_count = 0
                    WHERE ticker = ?
                    """,
                    (
                        row["price"], row["change_pct"], row["high_52w"], row["low_52w"],
                        row["drawdown_52w_pct"], row["ema20"], row["ema50"], row["rsi14"],
                        row["adtv_rm"], now_c, _now_iso_utc(), row["ticker"],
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
                err_s = str(e)[:140]
                FUND_SYNC_STATE["last_error"] = err_s
                low_e = err_s.lower()
                if not any(t in low_e for t in ("429", "too many", "rate", "timeout", "connection", "502", "503", "403")):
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
            if q["unpriced_pending"] > 0 or q["ohlcv_enrich_pending"] > 0:
                st = await run_fast_price_batch_async(batch_size=20, concurrency=None, refresh_klci=False)
                sleep_s = 2.8 if int(st.get("updated") or 0) > 0 else 6.0
            elif is_market_hours and (now_mono - last_refresh_ts >= 300):
                await run_fast_price_batch_async(batch_size=16, concurrency=None, refresh_klci=True)
                last_refresh_ts = time.monotonic()
                sleep_s = 25.0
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
async def api_sync(background_tasks: BackgroundTasks, batch_size: int = 20, kick_fundamentals: bool = True):
    global _PRICE_BACKOFF_UNTIL
    set_setting("auto_sync_enabled", True)
    _PRICE_BACKOFF_UNTIL = 0.0
    if _PRICE_WAKE_EVENT is not None:
        _PRICE_WAKE_EVENT.set()
    if kick_fundamentals and _FUND_WAKE_EVENT is not None:
        _FUND_WAKE_EVENT.set()
    st = _merged_sync_state()
    if not _PRICE_SYNC_LOCK.locked():
        asyncio.create_task(run_fast_price_batch_async(max(5, min(20, int(batch_size))), None, True))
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
        asyncio.create_task(run_fast_price_batch_async(20, None, False))
    return {"ok": True, **res}


@app.post("/api/sync/probe")
async def api_sync_probe(ticker: str = "0001.KL"):
    return await probe_yahoo_endpoints(ticker=ticker)


@app.get("/api/sync/bridge-info")
def api_sync_bridge_info():
    key, is_env = _get_sync_push_key()
    return {
        "ok": True,
        "has_key": bool(key),
        "key_masked": mask_secret(key, 4),
        "env_override": is_env,
        "sync": _merged_sync_state(),
        "queue": get_sync_queue_stats(),
    }


@app.post("/api/sync/bridge-key")
def api_sync_bridge_key(payload: dict):
    action = str(payload.get("action") or "reveal").lower().strip()
    key, is_env = _get_sync_push_key()
    if action == "rotate":
        if is_env:
            raise HTTPException(status_code=400, detail="SYNC_PUSH_KEY is set via Railway env var; update it there.")
        key = secrets.token_urlsafe(24)
        set_setting("sync_push_key", key)
    return {"ok": True, "key": key, "env_override": is_env}


@app.get("/api/sync/pending")
def api_sync_pending(
    mode: str = "unpriced",
    limit: int = 1200,
    x_sync_key: str | None = Header(default=None),
    authorization: str | None = Header(default=None),
):
    if not _verify_sync_key(x_sync_key, authorization):
        raise HTTPException(status_code=401, detail="Invalid X-Sync-Key.")
    lim = max(1, min(2000, int(limit)))
    m = mode.lower().strip()
    if m == "all":
        rows = query_all("SELECT ticker, code, name, category FROM stocks ORDER BY ticker LIMIT ?", (lim,))
    elif m == "missing_ohlcv":
        rows = query_all(
            "SELECT ticker, code, name, category FROM stocks "
            "WHERE price IS NULL OR price <= 0 OR adtv_rm IS NULL OR adtv_rm <= 0 ORDER BY ticker LIMIT ?",
            (lim,),
        )
    elif m == "stale":
        rows = query_all(
            "SELECT ticker, code, name, category FROM stocks "
            "ORDER BY CASE WHEN price IS NULL OR price <= 0 THEN 0 WHEN adtv_rm IS NULL THEN 1 ELSE 2 END, "
            "COALESCE(price_attempted_at, '') ASC, ticker ASC LIMIT ?",
            (lim,),
        )
    else:
        rows = query_all(
            "SELECT ticker, code, name, category FROM stocks "
            "WHERE price IS NULL OR price <= 0 ORDER BY ticker LIMIT ?",
            (lim,),
        )
    watch_set = {r["ticker"] for r in query_all("SELECT ticker FROM watchlist")}
    core_codes = {c for c, *_ in BURSA_CORE_DIRECTORY}
    rows = _prioritize_and_rotate(rows, watch_set, core_codes, lim)
    return {
        "ok": True,
        "count": len(rows),
        "mode": m,
        "items": [
            {"ticker": r["ticker"], "code": r["code"], "yahoo_symbol": ticker_for_yahoo(r), "name": r["name"]}
            for r in rows
        ],
    }


@app.post("/api/sync/push")
def api_sync_push(
    payload: dict,
    x_sync_key: str | None = Header(default=None),
    authorization: str | None = Header(default=None),
):
    if not _verify_sync_key(x_sync_key, authorization):
        raise HTTPException(status_code=401, detail="Invalid X-Sync-Key.")
    res = apply_pushed_batch(payload)
    if not res.get("ok"):
        raise HTTPException(status_code=400, detail=res.get("detail") or "Push failed.")
    return res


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
                "detail": "External cron disabled by default in Beta v3.0.4 because the internal scheduler owns alerts. Remove any external cron calling /api/cron/alert.",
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
