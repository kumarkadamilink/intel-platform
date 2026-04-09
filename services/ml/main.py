"""
ML service — exposes three AI capabilities via FastAPI:
  POST /classify-doc   → NLP keyword classifier (document intelligence)
  POST /rag-query      → RAG over FIR PDFs using Ollama (tinyllama)
  POST /threat-graph   → Graph AI: entity extraction + threat network
  GET  /model-status   → health + model readiness
"""
import os, io, logging, re
from pathlib import Path
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from minio import Minio

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("ml-service")

OLLAMA_BASE = os.getenv("OLLAMA_BASE_URL", "http://localhost:11434")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000").replace("http://","")
MINIO_ACCESS   = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET   = os.getenv("MINIO_SECRET_KEY", "minioadmin")

mc  = Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS, secret_key=MINIO_SECRET, secure=False)
app = FastAPI(title="ML Service", version="1.0")

# ── 1. NLP Document Classifier ───────────────────────────────────────────────
KEYWORD_RULES = {
    "INSURGENCY":  ["ied","loc","ambush","militant","weapon","assault rifle","ak-47","infiltration"],
    "CYBER_THREAT":["malware","dark web","port scan","ddos","credential","exploit","ransomware","botnet"],
    "SURVEILLANCE":["convoy","vehicle","cctv","uav","drone","movement","suspicious","patrol"],
    "CRIMINAL":    ["theft","assault","vandalism","arrest","fir","suspect","evidence","forensic"],
    "INTELLIGENCE":["informant","intercept","chatter","source","signal","humint","sigint"],
}

def classify_document(text: str) -> dict:
    text_lower = text.lower()
    scores = {}
    for category, keywords in KEYWORD_RULES.items():
        hits = [kw for kw in keywords if kw in text_lower]
        scores[category] = {"score": len(hits), "matched_keywords": hits}
    top = max(scores, key=lambda k: scores[k]["score"])
    confidence = min(scores[top]["score"] / 4.0, 1.0)
    return {
        "top_category": top,
        "confidence": round(confidence, 2),
        "all_scores": {k: v["score"] for k, v in scores.items()},
        "matched_keywords": scores[top]["matched_keywords"],
    }

# ── 2. RAG Pipeline ───────────────────────────────────────────────────────────
def load_fir_docs_from_minio() -> str:
    """Pull all text docs from raw-zone/fir-docs/ and concatenate as context."""
    try:
        objects = mc.list_objects("raw-zone", prefix="fir-docs/", recursive=True)
        corpus  = []
        for obj in objects:
            data = mc.get_object("raw-zone", obj.object_name)
            corpus.append(data.read().decode("utf-8", errors="ignore"))
        return "\n\n---\n\n".join(corpus)
    except Exception as e:
        log.warning(f"Could not load FIR docs: {e}")
        return ""

def rag_query(question: str) -> dict:
    context = load_fir_docs_from_minio()
    if not context:
        return {"answer": "No FIR documents available in the data lake yet.", "context_used": False}

    prompt = f"""You are an intelligence analyst assistant. 
Use ONLY the following intelligence reports to answer the question.
Be concise and factual. If the answer is not in the reports, say so.

INTELLIGENCE REPORTS:
{context[:3000]}

QUESTION: {question}

ANSWER:"""

    try:
        resp = httpx.post(
            f"{OLLAMA_BASE}/api/generate",
            json={"model": "tinyllama", "prompt": prompt, "stream": False},
            timeout=60.0,
        )
        resp.raise_for_status()
        answer = resp.json().get("response", "").strip()
        return {"answer": answer, "context_used": True, "doc_count": context.count("---") + 1}
    except Exception as e:
        log.error(f"Ollama call failed: {e}")
        return {"answer": f"LLM service error: {str(e)}", "context_used": False}

# ── 3. Graph AI — entity extraction + threat network ─────────────────────────
ENTITY_PATTERNS = {
    "PERSON":    r"\b([A-Z][a-z]+ [A-Z][a-z]+)\b",
    "LOCATION":  r"\b(Zone-[A-D]\s\w+|NH-\d+|[A-Z][a-z]+ (tunnel|bridge|border|sector))\b",
    "WEAPON":    r"\b(AK-47|IED|grenade|rifle|pistol|explosive|RDX)\b",
    "IP_ADDRESS":r"\b(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3})\b",
    "MALWARE":   r"\b(Emotet|Mirai|Lazarus|WannaCry|Pegasus)\b",
    "VEHICLE":   r"\b(SUV|motorcycle|truck|van|convoy)\b",
}

def extract_entities(text: str) -> dict:
    entities = {}
    for etype, pattern in ENTITY_PATTERNS.items():
        matches = list(set(re.findall(pattern, text, re.IGNORECASE)))
        matches = [m if isinstance(m, str) else m[0] for m in matches]
        if matches:
            entities[etype] = matches
    return entities

def build_threat_graph(text: str) -> dict:
    entities = extract_entities(text)
    nodes = []
    edges = []
    node_id = 0
    node_map = {}

    for etype, vals in entities.items():
        for v in vals:
            node_map[v] = node_id
            nodes.append({"id": node_id, "label": v, "type": etype})
            node_id += 1

    # Simple co-occurrence: entities in same sentence = related
    sentences = text.split(".")
    for sent in sentences:
        found = [v for v in node_map if v.lower() in sent.lower()]
        for i in range(len(found)):
            for j in range(i+1, len(found)):
                edges.append({
                    "from": node_map[found[i]],
                    "to":   node_map[found[j]],
                    "relation": "co-occurrence",
                })

    return {
        "nodes": nodes,
        "edges": edges,
        "summary": f"{len(nodes)} entities · {len(edges)} relationships detected",
    }

# ── FastAPI endpoints ─────────────────────────────────────────────────────────
class DocRequest(BaseModel):
    text: str

class RAGRequest(BaseModel):
    question: str

class GraphRequest(BaseModel):
    text: str

@app.get("/model-status")
def model_status():
    try:
        r = httpx.get(f"{OLLAMA_BASE}/api/tags", timeout=5)
        ollama_ok = r.status_code == 200
        models    = [m["name"] for m in r.json().get("models", [])]
    except:
        ollama_ok, models = False, []
    return {
        "nlp_classifier": "ready",
        "random_forest":  "ready (in processor service)",
        "graph_ai":       "ready",
        "rag_llm": {
            "ollama_reachable": ollama_ok,
            "available_models": models,
        },
        "minio_docs": load_fir_docs_from_minio()[:50] + "..." if load_fir_docs_from_minio() else "none",
    }

@app.post("/classify-doc")
def classify_doc(req: DocRequest):
    return classify_document(req.text)

@app.post("/rag-query")
def rag_query_endpoint(req: RAGRequest):
    return rag_query(req.question)

@app.post("/threat-graph")
def threat_graph_endpoint(req: GraphRequest):
    return build_threat_graph(req.text)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8001)