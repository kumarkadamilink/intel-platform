"""
Producer service — simulates all data sources:
  • CCTV / UAV events   → Kafka topic: surveillance-stream
  • FIR records         → Kafka topic: fir-stream
  • Cyber alerts        → Kafka topic: cyber-stream
  • PDF reports         → MinIO raw-zone (batch)
"""
import json, random, time, io, os, logging
from datetime import datetime, timezone
from kafka import KafkaProducer
from minio import Minio

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("producer")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
MINIO_ENDPOINT  = os.getenv("MINIO_ENDPOINT",  "http://localhost:9000").replace("http://","")
MINIO_ACCESS    = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET    = os.getenv("MINIO_SECRET_KEY", "minioadmin")

# ── Kafka producer ────────────────────────────────────────────────────────────
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode(),
    retries=5,
)

# ── MinIO client ──────────────────────────────────────────────────────────────
mc = Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS, secret_key=MINIO_SECRET, secure=False)

# ── Sample data pools ─────────────────────────────────────────────────────────
ZONES        = ["Zone-A Jammu", "Zone-B Kashmir", "Zone-C Manipur", "Zone-D Assam"]
VEHICLE_TYPES= ["SUV", "Motorcycle", "Truck", "Van"]
CRIME_TYPES  = ["theft", "assault", "vandalism", "suspicious movement", "IED placement"]
CYBER_TYPES  = ["malware_detected", "dark_web_mention", "port_scan", "ddos_attempt", "credential_leak"]
THREAT_LEVELS= ["LOW", "MEDIUM", "HIGH", "CRITICAL"]

def make_surveillance_event():
    return {
        "event_id":     f"CCTV-{random.randint(10000,99999)}",
        "timestamp":    datetime.now(timezone.utc).isoformat(),
        "source":       random.choice(["CCTV", "UAV"]),
        "zone":         random.choice(ZONES),
        "vehicle_type": random.choice(VEHICLE_TYPES),
        "vehicle_count":random.randint(1, 8),
        "speed_kmh":    random.randint(10, 120),
        "suspicious":   random.random() > 0.75,
        "lat":          round(random.uniform(22.0, 36.0), 4),
        "lon":          round(random.uniform(72.0, 97.0), 4),
    }

def make_fir_event():
    return {
        "fir_id":       f"FIR-{random.randint(1000,9999)}",
        "timestamp":    datetime.now(timezone.utc).isoformat(),
        "zone":         random.choice(ZONES),
        "crime_type":   random.choice(CRIME_TYPES),
        "suspect_count":random.randint(1, 5),
        "weapon_used":  random.choice([True, False]),
        "status":       random.choice(["open", "under_investigation", "closed"]),
        "lat":          round(random.uniform(22.0, 36.0), 4),
        "lon":          round(random.uniform(72.0, 97.0), 4),
    }

def make_cyber_event():
    return {
        "alert_id":     f"CYB-{random.randint(10000,99999)}",
        "timestamp":    datetime.now(timezone.utc).isoformat(),
        "alert_type":   random.choice(CYBER_TYPES),
        "source_ip":    f"{random.randint(1,255)}.{random.randint(0,255)}.{random.randint(0,255)}.{random.randint(0,255)}",
        "target_system":random.choice(["SOC-DB", "CommsNode", "BorderServer", "IntelRepo"]),
        "threat_level": random.choice(THREAT_LEVELS),
        "malware_family":random.choice(["Emotet", "Mirai", "Lazarus", "Unknown", None]),
    }

# ── Upload sample FIR PDFs (text-based) to MinIO raw zone ───────────────────
def upload_sample_pdfs():
    sample_docs = [
        ("FIR_2024_001.txt",
         "FIR Report 2024-001\nZone: Zone-A Jammu\nIncident: Suspicious vehicle movement detected near LOC.\n"
         "Three motorcycles observed moving in convoy at 02:00 hrs. Occupants carrying unidentified packages.\n"
         "Action: Area cordoned. Search operation initiated. Two suspects apprehended.\n"
         "Weapons recovered: 2 AK-47 rifles, 1 IED component kit."),
        ("FIR_2024_002.txt",
         "FIR Report 2024-002\nZone: Zone-C Manipur\nIncident: Dark web chatter intercepted regarding infrastructure attack.\n"
         "Keywords detected: power grid, sabotage, eastern sector. Source IP: 185.220.101.45\n"
         "Threat Level: HIGH. Cyber cell notified. Coordinated response activated."),
        ("FIR_2024_003.txt",
         "FIR Report 2024-003\nZone: Zone-B Kashmir\nIncident: IED placement reported by local informant.\n"
         "Location: NH-44 near Banihal tunnel approach. Bomb disposal squad deployed.\n"
         "IED successfully neutralized. Forensic team collecting evidence."),
    ]
    for name, content in sample_docs:
        data = content.encode()
        mc.put_object("raw-zone", f"fir-docs/{name}", io.BytesIO(data), len(data),
                      content_type="text/plain")
        log.info(f"Uploaded {name} to MinIO raw-zone")

# ── Main loop ─────────────────────────────────────────────────────────────────
def main():
    log.info("Producer starting — waiting for Kafka to be ready...")
    time.sleep(10)

    upload_sample_pdfs()
    log.info("Sample PDFs uploaded to MinIO raw-zone/fir-docs/")

    log.info("Starting event stream — Ctrl+C to stop")
    tick = 0
    while True:
        # Streaming: surveillance events every 2 s
        ev = make_surveillance_event()
        producer.send("surveillance-stream", ev)
        log.info(f"[SURVEILLANCE] {ev['event_id']} | {ev['zone']} | suspicious={ev['suspicious']}")

        # FIR event every 6 s
        if tick % 3 == 0:
            fir = make_fir_event()
            producer.send("fir-stream", fir)
            log.info(f"[FIR] {fir['fir_id']} | {fir['crime_type']} | {fir['zone']}")

        # Cyber alert every 10 s
        if tick % 5 == 0:
            cy = make_cyber_event()
            producer.send("cyber-stream", cy)
            log.info(f"[CYBER] {cy['alert_id']} | {cy['alert_type']} | {cy['threat_level']}")

        # Batch dump raw events to MinIO every 30 s
        if tick % 15 == 0:
            batch = [make_surveillance_event() for _ in range(20)]
            data  = json.dumps(batch).encode()
            key   = f"surveillance/batch_{int(time.time())}.json"
            mc.put_object("raw-zone", key, io.BytesIO(data), len(data), content_type="application/json")
            log.info(f"Batch {key} written to MinIO raw-zone")

        producer.flush()
        tick += 1
        time.sleep(2)

if __name__ == "__main__":
    main()