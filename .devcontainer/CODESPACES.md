# Running on GitHub Codespaces

## One-click launch

1. Push this project to a GitHub repository
2. Click the green **Code** button on the repo page
3. Select **Codespaces** tab → **Create codespace on main**
4. Wait ~3 minutes while the environment builds
5. The dashboard opens automatically in your browser at port 8000

That's it. Nothing to install locally.

---

## What happens automatically on launch

```
Codespace boots (Ubuntu 22.04)
  → Docker-in-Docker feature installs Docker + Compose
  → postStartCommand fires: docker compose up --build -d
      → Redpanda starts       (~15s)
      → MinIO starts          (~10s)  buckets auto-created
      → Mock LLM starts       (~5s)
      → Producer starts       (~20s)  begins streaming events
      → Processor starts      (~25s)  begins consuming + writing Parquet
      → ML service starts     (~20s)
      → API gateway starts    (~15s)
  → Port 8000 auto-opens in browser tab
```

Total cold-start time: **~3–4 minutes**

---

## Accessing services inside Codespaces

Codespaces forwards ports automatically. All URLs use the Codespace's
public hostname, not localhost. VS Code shows them in the **Ports** tab
(bottom panel).

| Service | Port | Access |
|---|---|---|
| Dashboard | 8000 | Opens automatically |
| API docs (Swagger) | 8000 | `/docs` path |
| MinIO console | 9001 | Ports tab → open in browser |
| ML service docs | 8001 | Ports tab → open in browser |

For MinIO console login: **admin / minioadmin**

---

## Sharing the dashboard with a customer

By default Codespaces ports are private (only you can access them).
To share with a customer during a demo:

1. Open the **Ports** tab in VS Code (bottom panel)
2. Right-click port **8000**
3. Select **Port Visibility → Public**
4. Copy the URL and share it — anyone with the link can view the dashboard

> Revert to **Private** after the demo.

---

## Useful commands inside the Codespace terminal

```bash
# Check all containers are running
docker compose ps

# Watch live logs from all services
docker compose logs -f

# Watch only the producer stream
docker compose logs -f producer

# Watch processor + hotspot predictions
docker compose logs -f processor

# Restart a single service
docker compose restart api

# Stop everything (data is preserved in volumes)
docker compose down

# Full reset — wipe all data and restart clean
docker compose down -v && docker compose up -d
```

---

## Recommended Codespace machine size

| Machine | RAM | vCPU | Verdict |
|---|---|---|---|
| 2-core (default) | 8 GB | 2 | ✅ Works fine with lean stack |
| 4-core | 16 GB | 4 | ✅ Comfortable, snappy |
| 8-core | 32 GB | 8 | ✅ Swap mock LLM → real Ollama |

The default **2-core / 8 GB** is sufficient for this prototype.
Free plan includes **120 core-hours/month** = 60 hours on the 2-core machine.

---

## Upgrading to real Ollama (on 8-core Codespace)

When you want to demo with a real LLM instead of the mock:

1. In `docker-compose.yml`, replace the `mock-llm` service with:

```yaml
ollama:
  image: ollama/ollama:latest
  ports:
    - "11434:11434"
  volumes:
    - ollama_data:/root/.ollama
  healthcheck:
    test: ["CMD", "curl", "-f", "http://localhost:11434/api/tags"]
    interval: 15s
    retries: 10

ollama-setup:
  image: ollama/ollama:latest
  depends_on:
    ollama:
      condition: service_healthy
  environment:
    OLLAMA_HOST: http://ollama:11434
  entrypoint: /bin/sh -c "ollama pull mistral && echo done"
```

2. Add `ollama_data:` under the `volumes:` section
3. Run `docker compose up --build -d`
4. No other changes needed — ml-service already points to `ollama:11434`