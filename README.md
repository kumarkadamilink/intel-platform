# Intel Platform — Data Lake Prototype

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/kumarkadamilink/intel-platform)

> **Quickest path**: Push to GitHub → click the badge above → dashboard opens automatically in ~3 minutes. Nothing to install locally.

## Project structure

```
intel-platform/
├── .devcontainer/
│   ├── devcontainer.json   ← Codespaces config
│   └── CODESPACES.md       ← detailed Codespaces guide
├── docker-compose.yml
└── services/
    ├── producer/
    │   ├── Dockerfile
    │   ├── requirements.txt
    │   └── main.py
    ├── processor/
    │   ├── Dockerfile
    │   ├── requirements.txt
    │   └── main.py
    ├── ml/
    │   ├── Dockerfile
    │   ├── requirements.txt
    │   └── main.py
    ├── api/
    │   ├── Dockerfile
    │   ├── requirements.txt
    │   └── main.py
    └── mock-llm/           ← replaces Ollama on laptop
        ├── Dockerfile
        ├── requirements.txt
        └── main.py
```

## Prerequisites

- Docker Desktop (**2 GB RAM allocation is enough**)
- Docker Compose v2
- ~1 GB disk space (no model downloads)

## Start the platform

```bash
# 1. Clone / create project folder
mkdir intel-platform && cd intel-platform
# (place all files as per structure above)

# 2. Launch everything
docker compose up --build

# First run takes 5–10 min (Ollama pulls tinyllama model)
```

## Access points

| Interface | URL |
|---|---|
| **Dashboard** | http://localhost:8000 |
| **API docs (Swagger)** | http://localhost:8000/docs |
| **ML service docs** | http://localhost:8001/docs |
| **MinIO console** | http://localhost:9001 (admin/minioadmin) |
| **Kafka** | localhost:9092 |

## What each layer demonstrates

| Architecture layer | Prototype component | Laptop swap |
|---|---|---|
| Data sources | Python producer — CCTV, FIR, Cyber events | — |
| Streaming ingestion | **Redpanda** (Kafka-compatible, no JVM) | replaces Kafka + Zookeeper |
| Batch / raw storage | MinIO object store (S3-compatible) | — |
| Processed zone | Partitioned Parquet files (Delta Lake stand-in) | — |
| Stream processing | Python Kafka consumer with transforms | — |
| Random Forest | Crime hotspot prediction on FIR events | — |
| NLP classifier | Keyword-rule document intelligence | — |
| Graph AI | Entity extraction + co-occurrence graph | — |
| LLM / RAG | **Mock LLM** (Ollama-API-compatible stub) | replaces Ollama |
| Consumption | FastAPI REST + live HTML dashboard | — |

## Swapping mock LLM → real Ollama (when on a stronger machine)

1. Remove the `mock-llm` service from `docker-compose.yml`
2. Add back the original `ollama` + `ollama-setup` services
3. Change `OLLAMA_BASE_URL` in `ml-service` to point at the real Ollama container
4. No code changes needed anywhere else — the API surface is identical

## API quick reference

```bash
# Pipeline health
curl http://localhost:8000/api/pipeline-status

# Data lake stats
curl http://localhost:8000/api/lake/stats

# Latest surveillance events
curl "http://localhost:8000/api/events/latest?topic=surveillance&n=5"

# Crime hotspots (RF output)
curl http://localhost:8000/api/hotspots

# Classify a document
curl -X POST http://localhost:8000/api/intel/classify \
  -H "Content-Type: application/json" \
  -d '{"text":"IED found near LOC. AK-47 recovered."}'

# RAG query over FIR corpus
curl -X POST http://localhost:8000/api/intel/query \
  -H "Content-Type: application/json" \
  -d '{"question":"What weapons were recovered?"}'

# Threat graph
curl -X POST http://localhost:8000/api/intel/graph \
  -H "Content-Type: application/json" \
  -d '{"text":"Arif Khan crossed LOC near Zone-A with AK-47 and IED near Banihal tunnel."}'
```

## Troubleshooting

**Redpanda not starting** — check it has at least 400 MB free memory allocated in Docker Desktop settings.

**No processed events showing** — processor needs ~20 events to flush the first Parquet batch. Wait 1–2 min after startup.

**MinIO console empty** — confirm minio-setup container exited cleanly:
`docker logs intel-platform-minio-setup-1`

## Stopping

```bash
docker compose down          # stop, keep volumes
docker compose down -v       # stop + wipe all data
```