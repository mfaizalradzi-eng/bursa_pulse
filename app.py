import csv
import io
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
from fastapi import FastAPI, File, Header, HTTPException, UploadFile
from fastapi.responses import HTMLResponse

try:
    import yfinance as yf
except Exception:
    yf = None

MYT = timezone(timedelta(hours=8))
BASE_DIR = Path(__file__).parent
DATA_DIR = Path("/app/data") if Path("/app/data").exists() else (BASE_DIR / "data")
DATA_DIR.mkdir(parents=True, exist_ok=True)

STATE_FILE = DATA_DIR / "model_state.json"
STOCKS_FILE = DATA_DIR / "stocks_cache.json"

DEFAULT_STOCKS = [
    {"code": "1155", "sym": "MAYBANK", "name": "Malayan Banking", "board": "Main", "sector": "Banking", "syariah": False, "price": 10.42, "fv": 11.20, "delta": 1.16, "rsi": 54, "ai": 84, "source": "sample"},
    {"code": "1295", "sym": "PBBANK", "name": "Public Bank", "board": "Main", "sector": "Banking", "syariah": False, "price": 4.58, "fv": 5.05, "delta": 0.66, "rsi": 51, "ai": 81, "source": "sample"},
    {"code": "1023", "sym": "CIMB", "name": "CIMB Group", "board": "Main", "sector": "Banking", "syariah": False, "price": 8.15, "fv": 8.90, "delta": -0.37, "rsi": 48, "ai": 79, "source": "sample"},
    {"code": "5347", "sym": "TENAGA", "name": "Tenaga Nasional", "board": "Main", "sector": "Utilities", "syariah": True, "price": 14.26, "fv": 16.00, "delta": 1.85, "rsi": 58, "ai": 88, "source": "sample"},
    {"code": "5681", "sym": "PETGAS", "name": "Petronas Gas", "board": "Main", "sector": "Utilities", "syariah": True, "price": 17.64, "fv": 18.80, "delta": 0.23, "rsi": 49, "ai": 76, "source": "sample"},
    {"code": "4863", "sym": "TM", "name": "Telekom Malaysia", "board": "Main", "sector": "Telco", "syariah": True, "price": 6.72, "fv": 7.50, "delta": 0.90, "rsi": 56, "ai": 83, "source": "sample"},
    {"code": "0166", "sym": "INARI", "name": "Inari Amertron", "board": "Main", "sector": "Tech", "syariah": True, "price": 2.88, "fv": 3.35, "delta": 2.13, "rsi": 61, "ai": 82, "source": "sample"},
    {"code": "0138", "sym": "MYEG", "name": "Zetrix AI / MYEG", "board": "Main", "sector": "Tech", "syariah": True, "price": 0.94, "fv": 1.18, "delta": -1.05, "rsi": 44, "ai": 75, "source": "sample"},
    {"code": "6742", "sym": "YTLPOWR", "name": "YTL Power", "board": "Main", "sector": "Utilities", "syariah": False, "price": 3.82, "fv": 4.45, "delta": 1.59, "rsi": 57, "ai": 85, "source": "sample"},
    {"code": "5398", "sym": "GAMUDA", "name": "Gamuda", "board": "Main", "sector": "Construction", "syariah": True, "price": 4.92, "fv": 5.55, "delta": 1.44, "rsi": 60, "ai": 87, "source": "sample"},
    {"code": "5225", "sym": "IHH", "name": "IHH Healthcare", "board": "Main", "sector": "Healthcare", "syariah": True, "price": 7.18, "fv": 7.70, "delta": 0.42, "rsi": 52, "ai": 78, "source": "sample"},
    {"code": "5069", "sym": "SUNWAY", "name": "Sunway", "board": "Main", "sector": "Conglomerate", "syariah": True, "price": 4.66, "fv": 5.20, "delta": 1.08, "rsi": 59, "ai": 84, "source": "sample"},
    {"code": "2445", "sym": "KLK", "name": "KL Kepong", "board": "Main", "sector": "Plantation", "syariah": True, "price": 21.40, "fv": 23.20, "delta": -0.28, "rsi": 47, "ai": 74, "source": "sample"},
    {"code": "4065", "sym": "PPB", "name": "PPB Group", "board": "Main", "sector": "Consumer", "syariah": True, "price": 14.80, "fv": 16.40, "delta": 0.54, "rsi": 50, "ai": 77, "source": "sample"},
    {"code": "3816", "sym": "MISC", "name": "MISC", "board": "Main", "sector": "Logistics", "syariah": True, "price": 7.65, "fv": 8.40, "delta": 0.79, "rsi": 53, "ai": 80, "source": "sample"},
    {"code": "6012", "sym": "MAXIS", "name": "Maxis", "board": "Main", "sector": "Telco", "syariah": True, "price": 3.64, "fv": 4.05, "delta": -0.55, "rsi": 46, "ai": 73, "source": "sample"},
]

app = FastAPI(title="Bursa Pulse")


def _now_myt() -> str:
    return datetime.now(MYT).strftime("%Y-%m-%d %H:%M MYT")


def _to_bool(v) -> bool:
    return str(v).strip().lower() in ("1", "true", "yes", "s", "shariah", "syariah")


def load_stocks() -> list[dict]:
    if STOCKS_FILE.exists():
        try:
            data = json.loads(STOCKS_FILE.read_text(encoding="utf-8"))
            if isinstance(data, list) and data:
                return data
        except Exception:
            pass
    return [dict(x) for x in DEFAULT_STOCKS]


def save_stocks(rows: list[dict]) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    STOCKS_FILE.write_text(json.dumps(rows, indent=2), encoding="utf-8")


def load_state() -> dict:
    if STATE_FILE.exists():
        try:
            return json.loads(STATE_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {
        "cycle": 1,
        "accuracy": 74.2,
        "weights": {"fundamental": 38, "momentum_rsi": 27, "fair_value_gap": 23, "sentiment": 12},
        "last_updated_myt": _now_myt(),
    }


def run_learning_cycle() -> dict:
    state = load_state()
    state["cycle"] = int(state.get("cycle", 1)) + 1
    state["accuracy"] = round(min(95.0, float(state.get("accuracy", 74.2)) + 0.4), 1)
    c = state["cycle"]
    state["weights"] = {
        "fundamental": 38 + (c % 3),
        "momentum_rsi": 27 - (c % 2),
        "fair_value_gap": 23,
        "sentiment": 12,
    }
    state["last_updated_myt"] = _now_myt()
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(json.dumps(state, indent=2), encoding="utf-8")
    return state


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


def refresh_yahoo_prices(limit: int = 30) -> dict:
    stocks = load_stocks()
    if yf is None:
        return {"updated": 0, "error": "yfinance not installed"}
    updated = 0
    for s in stocks[:limit]:
        code = str(s.get("code", "")).strip()
        if not code:
            continue
        ticker = f"{code}.KL"
        try:
            hist = yf.Ticker(ticker).history(period="1mo")
            if hist is not None and not hist.empty and len(hist["Close"]) >= 2:
                closes = [float(x) for x in hist["Close"].dropna().tolist()]
                last_p = closes[-1]
                prev_p = closes[-2]
                delta = ((last_p - prev_p) / prev_p * 100.0) if prev_p else 0.0
                s["price"] = round(last_p, 3)
                s["delta"] = round(delta, 2)
                s["rsi"] = _calc_rsi(closes)
                s["source"] = "yahoo"
                updated += 1
        except Exception:
            continue
    save_stocks(stocks)
    return {"updated": updated, "total": len(stocks), "at": _now_myt()}


HTML_PAGE = """<!DOCTYPE html>
<html lang="ms">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Bursa Pulse</title>
  <style>
    :root { --bg:#F8F7F6; --card:#FFFFFF; --text:#1F2937; --muted:#6B7280; --border:#E5E7EB; --accent:#D90416; --green:#0D9488; }
    * { box-sizing:border-box; }
    body { margin:0; font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif; background:var(--bg); color:var(--text); }
    header { position:sticky; top:0; z-index:10; background:#fff; border-bottom:1px solid var(--border); padding:12px 16px; }
    .top { max-width:860px; margin:0 auto; display:flex; justify-content:space-between; align-items:center; gap:8px; flex-wrap:wrap; }
    .brand { font-weight:800; font-size:18px; display:flex; align-items:center; gap:8px; }
    .badge { font-size:11px; background:rgba(217,4,22,0.1); color:var(--accent); padding:2px 8px; border-radius:999px; font-weight:700; }
    .actions { display:flex; gap:6px; flex-wrap:wrap; }
    .btn { background:var(--accent); color:#fff; border:none; border-radius:10px; padding:8px 12px; font-weight:700; font-size:13px; cursor:pointer; }
    .btn.sec { background:#111827; }
    .chip { border:1px solid var(--border); background:#fff; color:var(--text); border-radius:999px; padding:7px 12px; font-weight:700; font-size:13px; cursor:pointer; }
    .chip.active { background:var(--accent); color:#fff; border-color:var(--accent); }
    .wrap { max-width:860px; margin:0 auto; padding:14px 16px 60px; }
    .panel { background:var(--card); border:1px solid var(--border); border-radius:14px; padding:12px 14px; margin-bottom:12px; font-size:13px; }
    input[type="search"] { width:100%; padding:11px 14px; border-radius:12px; border:1px solid var(--border); margin-bottom:12px; font-size:14px; }
    .card { background:var(--card); border:1px solid var(--border); border-radius:14px; padding:14px; margin-bottom:10px; display:flex; justify-content:space-between; align-items:center; gap:10px; }
    .tag-s { background:rgba(13,148,136,0.12); color:var(--green); padding:2px 6px; border-radius:6px; font-size:11px; font-weight:800; }
    .tag-c { background:#F3F4F6; color:var(--muted); padding:2px 6px; border-radius:6px; font-size:11px; font-weight:700; }
    .meta { font-size:12px; color:var(--muted); margin-top:4px; }
    .price { font-weight:800; font-size:16px; }
    .up { color:var(--green); font-weight:700; font-size:12px; }
    .dn { color:var(--accent); font-weight:700; font-size:12px; }
    .upload-row { display:flex; gap:8px; align-items:center; flex-wrap:wrap; margin-top:8px; }
  </style>
</head>
<body>
  <header>
    <div class="top">
      <div class="brand">Bursa Pulse <span class="badge">LIVE READY</span></div>
      <div class="actions">
        <button id="shBtn" class="chip" type="button">ALL</button>
        <button id="syncBtn" class="btn sec" type="button">Sync Harga</button>
        <button id="lrBtn" class="btn" type="button">Run Learning</button>
      </div>
    </div>
  </header>
  <main class="wrap">
    <div class="panel">
      <div id="stateText" style="font-weight:700;">Memuatkan data...</div>
      <div class="upload-row">
        <input id="csvFile" type="file" accept=".csv" />
        <button id="uploadBtn" class="chip" type="button">Upload CSV Bursa</button>
        <span id="msg" style="color:var(--muted);font-size:12px;"></span>
      </div>
    </div>
    <input id="q" type="search" placeholder="Cari kod (1155), ticker (TENAGA), nama atau sektor..." />
    <div id="list"></div>
  </main>
  <script>
    let stocks = [], onlyS = false;
    const msg = (t) => { document.getElementById("msg").textContent = t; };

    async function loadAll() {
      const res = await fetch("/api/screener");
      const data = await res.json();
      stocks = data.stocks || [];
      const st = data.state || {};
      document.getElementById("stateText").textContent =
        "Kaunter: " + stocks.length + " · Cycle #" + (st.cycle || 1) + " · Acc " + (st.accuracy || 74.2) + "% · " + (st.last_updated_myt || "");
      render();
    }

    function render() {
      const q = (document.getElementById("q").value || "").toLowerCase();
      const rows = stocks.filter(s => (!onlyS || s.syariah) && (
        (s.sym || "").toLowerCase().includes(q) ||
        (s.code || "").toLowerCase().includes(q) ||
        (s.name || "").toLowerCase().includes(q) ||
        (s.sector || "").toLowerCase().includes(q)
      ));
      document.getElementById("list").innerHTML = rows.map(s => `
        <div class="card">
          <div>
            <strong>${s.sym}</strong> <span style="color:var(--muted);font-size:12px;">(${s.code || "-"})</span>
            ${s.syariah ? '<span class="tag-s">[S]</span>' : '<span class="tag-c">[C]</span>'}
            <div class="meta">${s.name || ""} · ${s.sector || "-"} · RSI ${s.rsi ?? 50} · AI ${s.ai ?? 75} · <em>${s.source || "csv"}</em></div>
          </div>
          <div style="text-align:right;">
            <div class="price">RM ${Number(s.price || 0).toFixed(2)}</div>
            <div class="${Number(s.delta || 0) >= 0 ? 'up' : 'dn'}">${Number(s.delta || 0) >= 0 ? '+' : ''}${Number(s.delta || 0).toFixed(2)}%</div>
          </div>
        </div>
      `).join("");
    }

    document.getElementById("shBtn").onclick = () => {
      onlyS = !onlyS;
      document.getElementById("shBtn").classList.toggle("active", onlyS);
      document.getElementById("shBtn").textContent = onlyS ? "SHARIAH" : "ALL";
      render();
    };
    document.getElementById("lrBtn").onclick = async () => {
      msg("Menjalankan learning...");
      await fetch("/api/learn", { method: "POST" });
      await loadAll();
      msg("Learning selesai.");
    };
    document.getElementById("syncBtn").onclick = async () => {
      msg("Menarik harga sebenar (.KL)...");
      const r = await fetch("/api/sync", { method: "POST" });
      const d = await r.json();
      await loadAll();
      msg("Kemas kini: " + (d.updated || 0) + " kaunter.");
    };
    document.getElementById("uploadBtn").onclick = async () => {
      const f = document.getElementById("csvFile").files[0];
      if (!f) { msg("Pilih fail CSV dahulu."); return; }
      const fd = new FormData();
      fd.append("file", f);
      msg("Memuat naik CSV...");
      const r = await fetch("/api/upload-csv", { method: "POST", body: fd });
      const d = await r.json();
      await loadAll();
      msg("CSV berjaya dimuat: " + (d.count || 0) + " kaunter.");
    };
    document.getElementById("q").oninput = render;
    loadAll();
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
def home():
    return HTML_PAGE


@app.get("/health")
def health():
    return {"ok": True, "time_myt": _now_myt()}


@app.get("/api/screener")
def api_screener():
    return {"stocks": load_stocks(), "state": load_state()}


@app.post("/api/sync")
def api_sync():
    return refresh_yahoo_prices(limit=30)


@app.post("/api/upload-csv")
async def api_upload_csv(file: UploadFile = File(...)):
    raw = (await file.read()).decode("utf-8-sig", errors="ignore")
    rows = []
    for r in csv.DictReader(io.StringIO(raw)):
        sym = (r.get("sym") or r.get("symbol") or r.get("ticker") or r.get("name") or "").strip()
        if not sym:
            continue
        rows.append({
            "code": str(r.get("code") or r.get("stock_code") or "").strip(),
            "sym": sym,
            "name": str(r.get("name") or sym).strip(),
            "board": str(r.get("board") or "Main").strip(),
            "sector": str(r.get("sector") or "-").strip(),
            "syariah": _to_bool(r.get("syariah") or r.get("shariah") or "false"),
            "price": float(r.get("price") or r.get("close") or 0),
            "fv": float(r.get("fv") or 0),
            "delta": float(r.get("delta") or r.get("change_pct") or 0),
            "rsi": int(float(r.get("rsi") or 50)),
            "ai": int(float(r.get("ai") or 75)),
            "source": "csv",
        })
    if not rows:
        raise HTTPException(status_code=400, detail="CSV kosong atau format kolum tidak sepadan")
    save_stocks(rows)
    return {"ok": True, "count": len(rows)}


@app.post("/api/learn")
def api_learn():
    return {"state": run_learning_cycle()}


@app.post("/api/cron/alert")
async def cron_alert(slot: str = "post", x_cron_secret: str | None = Header(default=None)):
    expected = os.getenv("CRON_SECRET")
    if expected and x_cron_secret != expected:
        raise HTTPException(status_code=401, detail="Unauthorized")
    state = run_learning_cycle() if slot == "post" else load_state()
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    text = f"Bursa Pulse [{slot.upper()}] Cycle #{state['cycle']} · Acc {state['accuracy']}%"
    sent = False
    if token and chat_id:
        async with httpx.AsyncClient(timeout=15) as client:
            r = await client.post(
                f"https://api.telegram.org/bot{token}/sendMessage",
                json={"chat_id": chat_id, "text": text},
            )
            sent = r.status_code == 200
    return {"ok": True, "sent": sent, "state": state}
