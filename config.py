"""Bursa Pulse v3.0.0 configuration & Bursa Malaysia metadata universe (zero fake prices)."""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

APP_VERSION = "Beta v3.0.0"
MYT = timezone(timedelta(hours=8))

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"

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
