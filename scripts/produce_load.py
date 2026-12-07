"""Produce synthetic Debezium CDC events to Kafka for throughput testing.

Creates the topic if needed, then publishes events at a controlled rate.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

TOPIC = os.getenv("KAFKA_TOPIC", "scale-test-topic-6")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
NUM_PARTITIONS = int(os.getenv("KAFKA_PARTITIONS", "6"))
REPLICATION_FACTOR = int(os.getenv("KAFKA_REPLICATION_FACTOR", "1"))

TABLES = ["orders", "customers", "order_items"]

COLUMNS = {
    "orders": ["id", "customer_id", "order_date", "status", "total_amount"],
    "customers": ["id", "name", "email", "loyalty_tier", "created_at"],
    "order_items": ["id", "order_id", "product_name", "quantity", "unit_price"],
}


def make_event(seq: int) -> dict:
    table = TABLES[seq % len(TABLES)]
    cols = COLUMNS[table]
    after = {col: f"val_{col}_{seq}" for col in cols}
    before = {col: f"old_{col}_{seq}" for col in cols} if seq % 3 == 0 else {}
    return {
        "event_type": "cdc",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "user_id": f"user_{seq % 50}",
        "service_name": f"orderdb.public.{table}",
        "op": "c" if seq % 2 == 0 else "u",
        "payload": {
            "op": "c" if seq % 2 == 0 else "u",
            "ts_ms": int(time.time() * 1000),
            "before": before,
            "after": after,
            "source": {
                "db": "orderdb",
                "table": table,
                "service": f"orderdb.public.{table}",
            },
        },
    }


def ensure_topic(admin: AdminClient) -> None:
    """Create the topic with N partitions if it doesn't exist."""
    metadata = admin.list_topics(timeout=15)
    if TOPIC in set(metadata.topics.values()):
        print(f"Topic '{TOPIC}' already exists.", flush=True)
        return

    print(f"Creating topic '{TOPIC}' with {NUM_PARTITIONS} partitions...", flush=True)
    new_topic = NewTopic(TOPIC, num_partitions=NUM_PARTITIONS, replication_factor=REPLICATION_FACTOR)
    futures = admin.create_topics([new_topic])
    for topic, future in futures.items():
        try:
            future.result()
            print(f"Topic '{topic}' created successfully.", flush=True)
        except Exception as exc:
            print(f"Failed to create topic '{topic}': {exc}", flush=True)


def produce(num_events: int, rate_per_sec: int, key_by_partition: bool) -> None:
    """Produce events to Kafka."""
    conf = {"bootstrap.servers": BOOTSTRAP}
    producer = Producer(conf)

    ensure_topic(AdminClient(conf))

    interval = 1.0 / rate_per_sec if rate_per_sec > 0 else 0
    sent = 0
    errors = 0
    start = time.perf_counter()

    try:
        for seq in range(num_events):
            event = make_event(seq)
            payload = json.dumps(event)

            # Route by partition to simulate even distribution.
            # When key_by_partition is False, omit the key entirely so
            # Kafka uses round-robin partitioning across all partitions.
            # The confluent_kafka default (murmur2) partitioner maps
            # sequential integer keys to only a subset of partitions,
            # so passing str(seq) as key does NOT achieve even distribution.
            if key_by_partition:
                producer.produce(TOPIC, key=str(seq % NUM_PARTITIONS).encode(), value=payload.encode())
            else:
                producer.produce(TOPIC, value=payload.encode())
            sent += 1

            if sent % 1000 == 0:
                producer.poll(0)
                elapsed = time.perf_counter() - start
                actual_rate = sent / elapsed if elapsed > 0 else 0
                print(
                    f"Sent {sent} events (elapsed={elapsed:.1f}s, rate={actual_rate:.0f} ev/s)",
                    flush=True,
                )

            if interval > 0:
                time.sleep(interval)

        producer.flush(timeout=30)
    except Exception as exc:
        errors += 1
        print(f"Error producing: {exc}", flush=True)

    elapsed = time.perf_counter() - start
    print(f"\nDone: {sent} events sent in {elapsed:.2f}s at {sent/elapsed:.0f} ev/s", flush=True)
    if errors:
        print(f"Errors: {errors}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Produce load to Kafka")
    parser.add_argument("--events", type=int, default=10000, help="Number of events to produce")
    parser.add_argument("--rate", type=int, default=0, help="Target rate in ev/s (0 = max)")
    parser.add_argument("--no-key-partition", action="store_true", help="Don't key by partition")
    args = parser.parse_args()

    produce(args.events, args.rate, not args.no_key_partition)


if __name__ == "__main__":
    main()
