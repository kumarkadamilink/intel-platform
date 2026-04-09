"""
API Gateway — FastAPI service that orchestrates all layers
and serves the intelligence dashboard.

Endpoints:
  GET  /                    → HTML dashboard
  GET  /api/pipeline-status → health of all services
  GET  /api/lake/stats      → data lake snapshot
  GET  /api/events/latest   → latest processed events
  GET  /api/hotspots        → top crime hotspot zones (RF model output)
  POST /api/intel/classify  → classify a document
  POST /api/intel/query     → RAG query over FIR corpus
  POST /api/intel/graph     → threat graph from free text
"""
import os, json, logging, glob
from pathlib import Path
from typing import Optional

import httpx
import pandas as pd
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from minio import Minio

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("api")

ML_URL         = os.getenv("ML_SERVICE_URL",  "http://ml-service:8001")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT",  "http://localhost:9000").replace("http://","")
MINIO_ACCESS   = os.getenv("MINIO_ACCESS_KEY","minioadmin")
MINIO_SECRET   = os.getenv("MINIO_SECRET_KEY","minioadmin")
PROCESSED_DIR  = Path("/app/processed")

mc  = Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS, secret_key=MINIO_SECRET, secure=False)
app = FastAPI(title="Intel Platform API", version="1.0")

# ── Helper: load processed parquet files ────────────────────────────────────
def load_parquet(topic: str, n: int = 200) -> list:
    files = sorted(glob.glob(str(PROCESSED_DIR / topic / "*.parquet")))
    if not files:
        return []
    dfs = [pd.read_parquet(f) for f in files[-5:]]  # last 5 batches
    df  = pd.concat(dfs, ignore_index=True)
    return df.tail(n).to_dict(orient="records")

def ml_post(path: str, payload: dict) -> dict:
    try:
        r = httpx.post(f"{ML_URL}{path}", json=payload, timeout=60.0)
        return r.json()
    except Exception as e:
        return {"error": str(e)}

# ── Routes ────────────────────────────────────────────────────────────────────
@app.get("/api/pipeline-status")
def pipeline_status():
    ml_ok = False
    try:
        r = httpx.get(f"{ML_URL}/model-status", timeout=5)
        ml_ok = r.status_code == 200
        ml_detail = r.json()
    except:
        ml_detail = {}
    try:
        mc.list_buckets()
        minio_ok = True
    except:
        minio_ok = False
    return {
        "ingestion":  {"kafka": "streaming", "minio_raw": minio_ok},
        "processing": {"parquet_batches": len(glob.glob(str(PROCESSED_DIR/"**/*.parquet"), recursive=True))},
        "ml_service": {"reachable": ml_ok, **ml_detail},
        "api":        "ok",
    }

@app.get("/api/lake/stats")
def lake_stats():
    stats = {}
    for topic in ["surveillance","fir","cyber"]:
        rows = load_parquet(topic, n=1000)
        stats[topic] = {"record_count": len(rows)}
    try:
        objs = list(mc.list_objects("raw-zone", recursive=True))
        stats["raw_zone_objects"] = len(objs)
    except:
        stats["raw_zone_objects"] = 0
    return stats

@app.get("/api/events/latest")
def latest_events(topic: str = "surveillance", n: int = 10):
    rows = load_parquet(topic, n=n)
    return {"topic": topic, "count": len(rows), "events": rows[-n:]}

@app.get("/api/hotspots")
def hotspots():
    fir_rows = load_parquet("fir", n=500)
    if not fir_rows:
        return {"hotspots": [], "message": "No FIR data processed yet"}
    df = pd.DataFrame(fir_rows)
    if "hotspot_predicted" not in df.columns:
        return {"hotspots": [], "message": "Hotspot predictions not available yet"}
    hot = df[df["hotspot_predicted"] == 1]
    summary = (
        hot.groupby("zone")
        .agg(incidents=("fir_id","count"), avg_prob=("hotspot_probability","mean"))
        .reset_index()
        .sort_values("incidents", ascending=False)
        .to_dict(orient="records")
    )
    return {"hotspots": summary, "total_high_risk": len(hot)}

class TextRequest(BaseModel):
    text: str

class QueryRequest(BaseModel):
    question: str

@app.post("/api/intel/classify")
def classify(req: TextRequest):
    return ml_post("/classify-doc", {"text": req.text})

@app.post("/api/intel/query")
def query(req: QueryRequest):
    return ml_post("/rag-query", {"question": req.question})

@app.post("/api/intel/graph")
def graph(req: TextRequest):
    return ml_post("/threat-graph", {"text": req.text})

# ── Dashboard HTML ────────────────────────────────────────────────────────────
DASHBOARD = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>Intel Platform — Prototype Dashboard</title>
<style>
  *{box-sizing:border-box;margin:0;padding:0}
  body{font-family:system-ui,sans-serif;background:#0f1117;color:#e2e8f0;min-height:100vh}
  header{background:#1a1f2e;padding:16px 32px;border-bottom:1px solid #2d3748;display:flex;align-items:center;gap:12px}
  header h1{font-size:18px;font-weight:600;color:#90cdf4}
  header span{font-size:12px;background:#2d3748;padding:2px 8px;border-radius:4px;color:#a0aec0}
  .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(280px,1fr));gap:16px;padding:24px 32px}
  .card{background:#1a1f2e;border:1px solid #2d3748;border-radius:10px;padding:20px}
  .card h2{font-size:13px;font-weight:600;text-transform:uppercase;letter-spacing:.05em;color:#718096;margin-bottom:14px}
  .stat{font-size:32px;font-weight:700;color:#90cdf4}
  .stat-label{font-size:12px;color:#718096;margin-top:4px}
  .badge{display:inline-block;font-size:11px;padding:2px 8px;border-radius:4px;margin:2px}
  .ok{background:#1c3a2e;color:#48bb78}.warn{background:#3a2a1c;color:#ed8936}.err{background:#3a1c1c;color:#fc8181}
  .full{grid-column:1/-1}
  textarea{width:100%;background:#0f1117;border:1px solid #2d3748;border-radius:6px;color:#e2e8f0;
           padding:10px;font-size:13px;resize:vertical;min-height:80px}
  button{background:#2b6cb0;color:#fff;border:none;border-radius:6px;padding:8px 18px;
         font-size:13px;cursor:pointer;margin-top:8px}
  button:hover{background:#2c5282}
  pre{background:#0f1117;border:1px solid #2d3748;border-radius:6px;padding:12px;
      font-size:12px;overflow:auto;max-height:260px;white-space:pre-wrap;color:#a0d9b8}
  .row{display:flex;gap:8px;flex-wrap:wrap;margin-top:8px}
  .status-dot{width:8px;height:8px;border-radius:50%;display:inline-block;margin-right:6px}
  .green{background:#48bb78}.red{background:#fc8181}.yellow{background:#ed8936}
  input[type=text]{width:100%;background:#0f1117;border:1px solid #2d3748;border-radius:6px;
                   color:#e2e8f0;padding:8px 10px;font-size:13px}
</style>
</head>
<body>
<header>
  <h1>Intelligence Platform — Prototype</h1>
  <span>Data Lake + AI/ML</span>
  <span id="clock"></span>
</header>
<div class="grid">

  <!-- Pipeline status -->
  <div class="card">
    <h2>Pipeline status</h2>
    <div id="pipeline-status">Loading...</div>
    <button onclick="fetchStatus()">Refresh</button>
  </div>

  <!-- Lake stats -->
  <div class="card">
    <h2>Data lake snapshot</h2>
    <div id="lake-stats">Loading...</div>
    <button onclick="fetchLake()">Refresh</button>
  </div>

  <!-- Hotspots -->
  <div class="card">
    <h2>Crime hotspots (Random Forest)</h2>
    <div id="hotspots">Loading...</div>
    <button onclick="fetchHotspots()">Refresh</button>
  </div>

  <!-- Latest events -->
  <div class="card">
    <h2>Latest events</h2>
    <div class="row">
      <button onclick="fetchEvents('surveillance')">Surveillance</button>
      <button onclick="fetchEvents('fir')">FIR</button>
      <button onclick="fetchEvents('cyber')">Cyber</button>
    </div>
    <pre id="events-out">Click a topic above</pre>
  </div>

  <!-- Document classifier -->
  <div class="card">
    <h2>Document intelligence (NLP classifier)</h2>
    <textarea id="doc-input" placeholder="Paste report text here...">Three motorcycles observed near LOC carrying unidentified packages. Suspected IED components. AK-47 recovered from abandoned vehicle near Banihal tunnel.</textarea>
    <button onclick="classifyDoc()">Classify</button>
    <pre id="classify-out"></pre>
  </div>

  <!-- RAG query -->
  <div class="card">
    <h2>Intel query (RAG — LLM over FIR docs)</h2>
    <input type="text" id="rag-input" value="What weapons were recovered in recent incidents?"/>
    <button onclick="ragQuery()">Ask</button>
    <pre id="rag-out"></pre>
  </div>

  <!-- Threat graph -->
  <div class="card full">
    <h2>Threat network (Graph AI — entity extraction)</h2>
    <textarea id="graph-input" rows="3">Three militants from Lashkar group crossed LOC near Zone-A Jammu. Vehicle: SUV with IP 185.220.101.45 traced. Weapons: AK-47, IED. Suspect: Arif Khan. Location: Banihal tunnel approach.</textarea>
    <button onclick="buildGraph()">Extract entities</button>
    <pre id="graph-out"></pre>
  </div>

</div>
<script>
const api = (path, opts) => fetch(path, opts).then(r=>r.json());

async function fetchStatus(){
  const d = await api('/api/pipeline-status');
  const el = document.getElementById('pipeline-status');
  el.innerHTML = `
    <div><span class="status-dot ${d.ingestion?.minio_raw?'green':'red'}"></span>MinIO raw zone</div>
    <div><span class="status-dot green"></span>Kafka streaming</div>
    <div><span class="status-dot ${d.ml_service?.reachable?'green':'red'}"></span>ML service</div>
    <div><span class="status-dot green"></span>Parquet batches: ${d.processing?.parquet_batches||0}</div>
    <div style="margin-top:8px;font-size:12px;color:#718096">
      Ollama: ${d.ml_service?.rag_llm?.ollama_reachable?'✓ online':'✗ offline'}<br/>
      Models: ${(d.ml_service?.rag_llm?.available_models||[]).join(', ')||'none loaded'}
    </div>`;
}

async function fetchLake(){
  const d = await api('/api/lake/stats');
  document.getElementById('lake-stats').innerHTML = `
    <div class="stat">${(d.surveillance?.record_count||0)+(d.fir?.record_count||0)+(d.cyber?.record_count||0)}</div>
    <div class="stat-label">Total processed records</div>
    <div style="margin-top:12px;font-size:13px">
      <span class="badge ok">Surveillance: ${d.surveillance?.record_count||0}</span>
      <span class="badge warn">FIR: ${d.fir?.record_count||0}</span>
      <span class="badge err">Cyber: ${d.cyber?.record_count||0}</span>
      <br/><span class="badge ok" style="margin-top:8px">Raw objects: ${d.raw_zone_objects||0}</span>
    </div>`;
}

async function fetchHotspots(){
  const d = await api('/api/hotspots');
  if(!d.hotspots?.length){
    document.getElementById('hotspots').innerHTML=`<div style="color:#718096;font-size:13px">${d.message||'No data yet'}</div>`;
    return;
  }
  let html=`<div style="font-size:12px;color:#718096;margin-bottom:8px">High-risk incidents: ${d.total_high_risk}</div>`;
  d.hotspots.forEach(h=>{
    html+=`<div style="display:flex;justify-content:space-between;font-size:13px;margin:4px 0">
      <span>${h.zone}</span>
      <span><span class="badge err">${h.incidents} incidents</span> <span style="color:#718096">${(h.avg_prob*100).toFixed(0)}%</span></span>
    </div>`;
  });
  document.getElementById('hotspots').innerHTML=html;
}

async function fetchEvents(topic){
  const d = await api(`/api/events/latest?topic=${topic}&n=5`);
  document.getElementById('events-out').textContent=JSON.stringify(d.events,null,2);
}

async function classifyDoc(){
  const text=document.getElementById('doc-input').value;
  document.getElementById('classify-out').textContent='Classifying...';
  const d=await api('/api/intel/classify',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({text})});
  document.getElementById('classify-out').textContent=JSON.stringify(d,null,2);
}

async function ragQuery(){
  const q=document.getElementById('rag-input').value;
  document.getElementById('rag-out').textContent='Querying LLM over FIR corpus...';
  const d=await api('/api/intel/query',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({question:q})});
  document.getElementById('rag-out').textContent=d.answer||JSON.stringify(d,null,2);
}

async function buildGraph(){
  const text=document.getElementById('graph-input').value;
  document.getElementById('graph-out').textContent='Extracting...';
  const d=await api('/api/intel/graph',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({text})});
  document.getElementById('graph-out').textContent=JSON.stringify(d,null,2);
}

// Clock
setInterval(()=>{document.getElementById('clock').textContent=new Date().toLocaleTimeString()},1000);

// Auto-load on page open
fetchStatus(); fetchLake(); fetchHotspots();
</script>
</body>
</html>"""

@app.get("/", response_class=HTMLResponse)
def dashboard():
    return DASHBOARD

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)