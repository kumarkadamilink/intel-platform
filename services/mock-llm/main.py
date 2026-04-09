"""
Mock LLM service — mimics the Ollama REST API surface exactly.
Exposes:
  GET  /api/tags       → returns a fake model list (so health checks pass)
  POST /api/generate   → parses the prompt, returns a context-aware canned response

The ml-service calls this identically to real Ollama — zero code changes needed.
When you move to a real machine, just point OLLAMA_BASE_URL at a real Ollama
instance and this container becomes redundant.
"""
import re, json, logging
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("mock-llm")
app = FastAPI(title="Mock LLM (Ollama-compatible)", version="1.0")

# ── Keyword → canned response map ────────────────────────────────────────────
RESPONSES = [
    (
        ["weapon", "recover", "arms", "ak-47", "ied"],
        "Based on the intelligence reports, the following weapons were recovered: "
        "two AK-47 rifles and one IED component kit were recovered in Zone-A Jammu "
        "following the apprehension of two suspects near the LOC. A bomb disposal "
        "squad successfully neutralized a separate IED near the Banihal tunnel approach "
        "on NH-44 in Zone-B Kashmir."
    ),
    (
        ["suspect", "arrest", "apprehend", "detain"],
        "According to the FIR records, two suspects were apprehended in Zone-A Jammu "
        "during a search operation initiated after suspicious motorcycle convoy activity "
        "near the LOC at 02:00 hrs. Forensic teams are currently collecting evidence "
        "at the Banihal tunnel site in Zone-B Kashmir."
    ),
    (
        ["cyber", "dark web", "ip", "malware", "attack", "infrastructure"],
        "Cyber intelligence reports indicate intercepted dark web chatter referencing "
        "a potential infrastructure attack targeting the power grid in the eastern sector. "
        "The source IP 185.220.101.45 was flagged at threat level HIGH. The cyber cell "
        "has been notified and a coordinated response has been activated."
    ),
    (
        ["zone", "incident", "location", "area", "region"],
        "Incidents are distributed across multiple zones: Zone-A Jammu recorded suspicious "
        "vehicle movement and weapons recovery near the LOC. Zone-B Kashmir reported an IED "
        "placement near NH-44 Banihal tunnel. Zone-C Manipur is associated with intercepted "
        "dark web chatter regarding infrastructure sabotage."
    ),
    (
        ["vehicle", "movement", "convoy", "motorcycle", "truck"],
        "Surveillance logs report three motorcycles moving in convoy near the LOC in "
        "Zone-A Jammu at 02:00 hrs. Occupants were carrying unidentified packages. "
        "The area was cordoned off and a search operation was initiated, resulting in "
        "two apprehensions."
    ),
]

DEFAULT_RESPONSE = (
    "Based on the available intelligence reports, I can confirm that active operations "
    "are ongoing across Zone-A Jammu, Zone-B Kashmir, and Zone-C Manipur. "
    "The reports cover surveillance activities, FIR records, and cyber threat indicators. "
    "Please ask a more specific question for detailed analysis."
)

def generate_response(prompt: str) -> str:
    prompt_lower = prompt.lower()
    # Extract the actual question from the RAG prompt template
    q_match = re.search(r"QUESTION:\s*(.+?)\s*ANSWER:", prompt_lower, re.DOTALL)
    query   = q_match.group(1) if q_match else prompt_lower

    for keywords, response in RESPONSES:
        if any(kw in query for kw in keywords):
            log.info(f"Matched keywords for query: {query[:60]}")
            return response

    log.info(f"No keyword match — returning default for: {query[:60]}")
    return DEFAULT_RESPONSE

# ── Ollama-compatible endpoints ───────────────────────────────────────────────
@app.get("/api/tags")
def list_models():
    return {
        "models": [
            {"name": "tinyllama", "size": 637856768,
             "details": {"family": "llama", "parameter_size": "1.1B"}}
        ]
    }

@app.post("/api/generate")
async def generate(request: Request):
    body   = await request.json()
    prompt = body.get("prompt", "")
    model  = body.get("model", "tinyllama")
    log.info(f"Generate request — model={model} prompt_len={len(prompt)}")
    answer = generate_response(prompt)
    return JSONResponse({
        "model":    model,
        "response": answer,
        "done":     True,
        "context":  [],
    })

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=11434)