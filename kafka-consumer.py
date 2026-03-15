import json
import os
import time
from datetime import datetime
from collections import defaultdict
import uuid
from kafka import KafkaConsumer

# ---------------- CONFIG ---------------- #
KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "restaurant_orders2"
BASE_PATH = "data2/orders"

BATCH_SIZE = 50        # messages per file
FLUSH_INTERVAL = 15    # seconds
# ---------------------------------------- #

consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers="localhost:9092",
    group_id="restaurant-orders-consumer",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

buffer = []
last_flush_time = time.time()

def get_partition_path(record):
    ingestion_dt = datetime.fromisoformat(record["ingestion_time"])
    event_dt = datetime.fromisoformat(record["event_time"])
    return (
        f"{BASE_PATH}/"
        f"ingestion_date={ingestion_dt.date()}/"
        f"event_date={event_dt.date()}"
    )

def flush_to_disk(records):
    if not records:
        return

    # Group by (ingestion_date, event_date)
    records_by_partition = defaultdict(list)
    for r in records:
        ingestion_date = r["ingestion_time"][:10]  # YYYY-MM-DD
        event_date = r["event_time"][:10]          # YYYY-MM-DD
        records_by_partition[(ingestion_date, event_date)].append(r)

    for (ingestion_date, event_date), recs in records_by_partition.items():
        path = f"{BASE_PATH}/ingestion_date={ingestion_date}/event_date={event_date}"
        os.makedirs(path, exist_ok=True)
        filename = f"orders_{int(time.time() * 1000)}_{uuid.uuid4().hex}.json"
        full_path = os.path.join(path, filename)

        with open(full_path, "w", encoding="utf-8") as f:
            json.dump(recs, f, indent=2)

        print(f"📝 Wrote {len(recs)} records → {full_path}")


        
# ---------------- CONSUME LOOP ---------------- #
for message in consumer:
    buffer.append(message.value)

    if (
        len(buffer) >= BATCH_SIZE
        or time.time() - last_flush_time >= FLUSH_INTERVAL
    ):
        flush_to_disk(buffer)
        consumer.commit()
        buffer.clear()
        last_flush_time = time.time()
    
    # simulate streaming delay
    time.sleep(0.05)  # 50ms per message




