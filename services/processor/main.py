"""
Processor service — consumes all Kafka topics, transforms events,
writes Parquet partitioned files (Delta-like processed zone).
Also runs a simple Random Forest crime hotspot model.
"""
import json, os, logging, time, threading
from datetime import datetime, timezone
from pathlib import Path
from collections import deque

import pandas as pd
from kafka import KafkaConsumer
from sklearn.ensemble import RandomForestClassifier
from sklearn.preprocessing import LabelEncoder
import numpy as np
import joblib

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("processor")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
PROCESSED_DIR   = Path("/app/processed")
PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
MODEL_PATH      = PROCESSED_DIR / "rf_hotspot_model.joblib"

# In-memory buffers (flush to Parquet every N events)
buffers  = {"surveillance": deque(), "fir": deque(), "cyber": deque()}
FLUSH_AT = 20

# ── Random Forest: crime hotspot model ───────────────────────────────────────
def train_hotspot_model():
    """Train on synthetic historical data so model is ready immediately."""
    rng = np.random.default_rng(42)
    n   = 500
    zones = ["Zone-A Jammu", "Zone-B Kashmir", "Zone-C Manipur", "Zone-D Assam"]
    crime = ["theft","assault","vandalism","suspicious movement","IED placement"]

    le_zone  = LabelEncoder().fit(zones)
    le_crime = LabelEncoder().fit(crime)

    zone_enc  = rng.integers(0, len(zones),  n)
    crime_enc = rng.integers(0, len(crime),  n)
    hour      = rng.integers(0, 24, n)
    suspects  = rng.integers(1, 6,  n)
    weapon    = rng.integers(0, 2,  n)

    # Hotspot label: high-risk if night + weapon + IED/assault
    hotspot = ((hour < 6) | (hour > 21)) & (weapon == 1) & (crime_enc >= 3)
    hotspot = hotspot.astype(int)

    X = np.column_stack([zone_enc, crime_enc, hour, suspects, weapon])
    y = hotspot

    clf = RandomForestClassifier(n_estimators=50, random_state=42)
    clf.fit(X, y)
    joblib.dump({"model": clf, "le_zone": le_zone, "le_crime": le_crime}, MODEL_PATH)
    log.info(f"Hotspot model trained and saved → {MODEL_PATH}")
    return clf, le_zone, le_crime

def predict_hotspot(fir_event, clf, le_zone, le_crime):
    try:
        zone_enc  = le_zone.transform([fir_event["zone"]])[0]
        crime_enc = le_crime.transform([fir_event["crime_type"]])[0]
        hour      = datetime.fromisoformat(fir_event["timestamp"].replace("Z","")).hour
        suspects  = fir_event["suspect_count"]
        weapon    = int(fir_event["weapon_used"])
        X = np.array([[zone_enc, crime_enc, hour, suspects, weapon]])
        pred  = clf.predict(X)[0]
        proba = clf.predict_proba(X)[0][1]
        return int(pred), round(float(proba), 3)
    except Exception as e:
        log.warning(f"Hotspot prediction failed: {e}")
        return 0, 0.0

# ── Parquet flush ────────────────────────────────────────────────────────────
def flush_to_parquet(topic: str, rows: list):
    if not rows:
        return
    df = pd.DataFrame(rows)
    ts = int(time.time())
    path = PROCESSED_DIR / topic / f"batch_{ts}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)
    log.info(f"[FLUSH] {len(rows)} rows → {path}")

# ── Transform functions ───────────────────────────────────────────────────────
def transform_surveillance(ev):
    ev["processed_at"] = datetime.now(timezone.utc).isoformat()
    ev["risk_score"]   = round(
        (0.4 if ev["suspicious"] else 0.0) +
        (0.3 if ev["vehicle_count"] > 4 else 0.0) +
        (0.3 if ev["speed_kmh"] > 80 else 0.0), 2
    )
    ev["hour_of_day"]  = datetime.fromisoformat(ev["timestamp"].replace("Z","")).hour
    return ev

def transform_cyber(ev):
    ev["processed_at"]    = datetime.now(timezone.utc).isoformat()
    threat_map = {"LOW":1,"MEDIUM":2,"HIGH":3,"CRITICAL":4}
    ev["threat_score"]    = threat_map.get(ev["threat_level"], 0)
    ev["is_critical"]     = ev["threat_level"] == "CRITICAL"
    return ev

# ── Consumer thread ───────────────────────────────────────────────────────────
def consume(clf, le_zone, le_crime):
    consumer = KafkaConsumer(
        "surveillance-stream", "fir-stream", "cyber-stream",
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="processor-group",
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode()),
    )
    log.info("Kafka consumer connected — listening on all topics")

    for msg in consumer:
        topic = msg.topic
        ev    = msg.value

        if topic == "surveillance-stream":
            ev = transform_surveillance(ev)
            buffers["surveillance"].append(ev)
            if len(buffers["surveillance"]) >= FLUSH_AT:
                flush_to_parquet("surveillance", list(buffers["surveillance"]))
                buffers["surveillance"].clear()

        elif topic == "fir-stream":
            pred, proba = predict_hotspot(ev, clf, le_zone, le_crime)
            ev["hotspot_predicted"]    = pred
            ev["hotspot_probability"]  = proba
            ev["processed_at"]         = datetime.now(timezone.utc).isoformat()
            buffers["fir"].append(ev)
            log.info(f"[FIR] {ev['fir_id']} hotspot={pred} prob={proba}")
            if len(buffers["fir"]) >= FLUSH_AT:
                flush_to_parquet("fir", list(buffers["fir"]))
                buffers["fir"].clear()

        elif topic == "cyber-stream":
            ev = transform_cyber(ev)
            buffers["cyber"].append(ev)
            if len(buffers["cyber"]) >= FLUSH_AT:
                flush_to_parquet("cyber", list(buffers["cyber"]))
                buffers["cyber"].clear()

def main():
    log.info("Processor starting — waiting for Kafka...")
    time.sleep(20)
    clf, le_zone, le_crime = train_hotspot_model()
    consume(clf, le_zone, le_crime)

if __name__ == "__main__":
    main()