#!/usr/bin/env python3
"""
Loads downloaded CSV files into Kafka topics for processing by the trading-data-processing-core.

Topics follow the naming convention: proxy.yahoo.klines.<coin>.<interval>
This is the Tier B proxy namespace for Yahoo Finance daily bars — kept separate
from real venue data (hist.<exchange>.klines.*). Each record is serialized as
Avro with Confluent Schema Registry wire format and carries a
dataSource="proxy" field so it can never be mistaken for venue data downstream.

The first record in each topic gets the X-Warmup-Reset header to trigger state reset
in the IndicatorProcessor. All records get the X-Warmup header.

Usage:
    python load_to_kafka.py [--input ./data] [--bootstrap-servers localhost:9092]
                            [--schema-registry http://localhost:8081]
                            [--coins SP500 GOLD AAPL]

Requires Kafka and Schema Registry to be running.
"""

import argparse
import glob
import io
import json
import os
import struct
import sys
import time

import fastavro
import pandas as pd
from confluent_kafka import Producer
import urllib.request

from instruments import BY_HL_COIN, canonical_coin

AVRO_SCHEMA_DICT = {
    "namespace": "com.stitch80.historicalloader.avro",
    "type": "record",
    "name": "HistoricalKlineEvent",
    "fields": [
        {"name": "symbol", "type": "string"},
        {"name": "interval", "type": "string"},
        {"name": "openTime", "type": "long"},
        {"name": "closeTime", "type": "long"},
        {"name": "open", "type": "string"},
        {"name": "high", "type": "string"},
        {"name": "low", "type": "string"},
        {"name": "close", "type": "string"},
        {"name": "baseVolume", "type": "string"},
        {"name": "quoteVolume", "type": "string", "default": "0"},
        {"name": "numberOfTrades", "type": "long"},
        {"name": "takerBuyBaseVolume", "type": "string", "default": "0"},
        {"name": "takerBuyQuoteVolume", "type": "string", "default": "0"},
        {"name": "ingestionTime", "type": "long"},
        {"name": "dataSource", "type": ["null", "string"], "default": None},
    ],
}

TOPIC_PREFIX = "proxy.yahoo.klines"


def topic_name(prefix: str, coin: str, interval: str) -> str:
    """Kafka topic for a coin+interval in the Yahoo proxy namespace. Colons
    are illegal in topic names, so HIP-3 coins like "xyz:GOLD" map to
    "xyz_gold" — the convention is kept for consistency with the JVM
    producers (hyperliquid-kafka-producer, hyperliquid-historical-data-loader)."""
    return f"{prefix}.{coin.lower().replace(':', '_')}.{interval}"

# Parse the Avro schema for fastavro
PARSED_SCHEMA = fastavro.parse_schema(AVRO_SCHEMA_DICT)


def register_schema(schema_registry_url: str, topic: str) -> int:
    """Register the Avro schema with Schema Registry and return the schema ID."""
    subject = f"{topic}-value"
    url = f"{schema_registry_url}/subjects/{subject}/versions"
    payload = json.dumps({"schema": json.dumps(AVRO_SCHEMA_DICT)}).encode("utf-8")

    req = urllib.request.Request(
        url, data=payload,
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req) as resp:
            result = json.loads(resp.read())
            return result["id"]
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8")
        raise RuntimeError(f"Schema registration failed: {e.code} {body}")


def serialize_avro(record: dict, schema_id: int) -> bytes:
    """Serialize a record to Confluent wire format: magic byte + 4-byte schema ID + Avro binary."""
    buf = io.BytesIO()
    # Confluent wire format header: magic byte (0) + 4-byte big-endian schema ID
    buf.write(struct.pack(">bI", 0, schema_id))
    fastavro.schemaless_writer(buf, PARSED_SCHEMA, record)
    return buf.getvalue()


def delivery_report(err, msg):
    """Kafka delivery callback."""
    if err is not None:
        print(f"  Delivery failed: {err}")


def load_csv_to_kafka(filepath: str, coin: str, interval: str,
                      producer: Producer, schema_id: int,
                      topic_prefix: str) -> int:
    """Load a single CSV file into a Kafka topic."""
    topic = topic_name(topic_prefix, coin, interval)

    df = pd.read_csv(filepath)
    if df.empty:
        return 0

    # Sort by open_time to ensure chronological order
    df = df.sort_values("open_time").reset_index(drop=True)

    record_count = 0
    for idx, row in df.iterrows():
        record = {
            "symbol": coin.upper(),
            "interval": interval,
            "openTime": int(row["open_time"]),
            "closeTime": int(row["close_time"]),
            "open": str(row["open"]),
            "high": str(row["high"]),
            "low": str(row["low"]),
            "close": str(row["close"]),
            "baseVolume": str(row.get("volume", "0")),
            "quoteVolume": "0",
            "numberOfTrades": 0,
            "takerBuyBaseVolume": "0",
            "takerBuyQuoteVolume": "0",
            "ingestionTime": int(time.time() * 1000),
            "dataSource": "proxy",
        }

        value = serialize_avro(record, schema_id)

        # Build headers
        headers = [("X-Warmup", b"true")]
        if idx == 0:
            headers.append(("X-Warmup-Reset", b"true"))

        producer.produce(
            topic=topic,
            key=str(int(row["open_time"])),
            value=value,
            headers=headers,
            callback=delivery_report,
        )

        record_count += 1

        # Flush periodically to avoid buffer overflow
        if record_count % 1000 == 0:
            producer.flush()

    producer.flush()
    return record_count


def main():
    parser = argparse.ArgumentParser(description="Load CSV data into Kafka")
    parser.add_argument("--input", default="./data",
                        help="Directory containing CSV files, default: ./data")
    parser.add_argument("--bootstrap-servers", default="localhost:9092",
                        help="Kafka bootstrap servers")
    parser.add_argument("--schema-registry", default="http://localhost:8081",
                        help="Schema Registry URL")
    parser.add_argument("--topic-prefix", default=TOPIC_PREFIX,
                        help=f"Kafka topic prefix, default: {TOPIC_PREFIX}")
    parser.add_argument("--coins", nargs="*", default=None,
                        help="Specific coins to load (e.g., SP500 GOLD). Loads all CSVs if omitted.")
    args = parser.parse_args()

    # Find CSV files
    pattern = os.path.join(args.input, "*_1d.csv")
    csv_files = sorted(glob.glob(pattern))

    if not csv_files:
        print(f"No CSV files found matching {pattern}")
        sys.exit(1)

    # Filter if specific coins requested (bare or prefixed names both accepted:
    # "GOLD" and "xyz:GOLD" select the same GOLD_1d.csv)
    if args.coins:
        coins_set = set(c.upper().split(":")[-1] for c in args.coins)
        csv_files = [f for f in csv_files
                     if os.path.basename(f).replace("_1d.csv", "").upper() in coins_set]

    print(f"Found {len(csv_files)} CSV files to load")
    print(f"Kafka: {args.bootstrap_servers}")
    print(f"Schema Registry: {args.schema_registry}")
    print(f"Topic prefix: {args.topic_prefix}")
    print("-" * 70)

    # Register schema for each topic and cache schema IDs
    schema_cache = {}

    producer_conf = {
        "bootstrap.servers": args.bootstrap_servers,
        "acks": "all",
        "linger.ms": 5,
        "batch.size": 16384,
        "compression.type": "snappy",
        "enable.idempotence": True,
    }
    producer = Producer(producer_conf)

    total_records = 0
    for filepath in csv_files:
        filename = os.path.basename(filepath)
        parts = filename.replace(".csv", "").split("_")
        bare_coin = parts[0]
        interval = parts[1] if len(parts) > 1 else "1d"

        # Resolve the canonical Hyperliquid identifier ("xyz:GOLD") so the
        # symbol matches what the realtime producers publish. Unknown files
        # load with their bare name — flagged, not guessed.
        inst = BY_HL_COIN.get(bare_coin.upper())
        if inst is not None:
            coin = canonical_coin(inst)
        else:
            coin = bare_coin
            print(f"  WARNING: {bare_coin} not in instruments.py — "
                  f"loading with bare symbol '{bare_coin.upper()}'")

        topic = topic_name(args.topic_prefix, coin, interval)

        # Register schema if not cached
        if topic not in schema_cache:
            schema_cache[topic] = register_schema(args.schema_registry, topic)

        count = load_csv_to_kafka(
            filepath=filepath,
            coin=coin,
            interval=interval,
            producer=producer,
            schema_id=schema_cache[topic],
            topic_prefix=args.topic_prefix,
        )

        print(f"  {coin:<15} -> {topic:<45} {count:>6} records")
        total_records += count

    print("-" * 70)
    print(f"Total: {total_records:,} records loaded to Kafka")


if __name__ == "__main__":
    main()
