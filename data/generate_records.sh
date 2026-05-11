#!/usr/bin/env bash
set -euo pipefail

OUTPUT_FILE="${OUTPUT_FILE:-/data/cdr_data.csv}"
TOTAL_RECORDS="${TOTAL_RECORDS:-2000000}"
WHALE_CALLER="${WHALE_CALLER:-caller_whale_0001}"
WHALE_RATIO="${WHALE_RATIO:-0.12}"

python3 - <<'PY'
import csv
import os
import random
from datetime import datetime, timedelta

output_file = os.environ.get("OUTPUT_FILE", "/data/cdr_data.csv")
total_records = int(os.environ.get("TOTAL_RECORDS", "2000000"))
whale_caller = os.environ.get("WHALE_CALLER", "caller_whale_0001")
whale_ratio = float(os.environ.get("WHALE_RATIO", "0.12"))

random.seed(42)

whale_records = max(int(total_records * whale_ratio), total_records // 10)
normal_records = total_records - whale_records

call_types = ["VOICE", "SMS", "DATA"]
towers = [f"tower_{i:04d}" for i in range(1, 1501)]
start_time = datetime(2026, 1, 1, 0, 0, 0)

os.makedirs(os.path.dirname(output_file), exist_ok=True)

with open(output_file, "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)

    for i in range(whale_records):
        receiver_id = f"receiver_{random.randint(1, 900000):07d}"
        call_type = random.choices(call_types, weights=[0.65, 0.2, 0.15], k=1)[0]
        duration = random.randint(5, 2400) if call_type == "VOICE" else random.randint(1, 600)
        tower_id = random.choice(towers)
        ts = start_time + timedelta(seconds=random.randint(0, 86400 * 60))
        charge = round(duration * random.uniform(0.004, 0.06), 4)
        writer.writerow([
            whale_caller,
            receiver_id,
            duration,
            tower_id,
            ts.isoformat() + "Z",
            call_type,
            charge,
        ])

    for i in range(normal_records):
        caller_id = f"caller_{random.randint(1, 950000):07d}"
        receiver_id = f"receiver_{random.randint(1, 950000):07d}"
        call_type = random.choices(call_types, weights=[0.6, 0.25, 0.15], k=1)[0]
        duration = random.randint(3, 1800) if call_type == "VOICE" else random.randint(1, 500)
        tower_id = random.choice(towers)
        ts = start_time + timedelta(seconds=random.randint(0, 86400 * 60))
        charge = round(duration * random.uniform(0.003, 0.05), 4)
        writer.writerow([
            caller_id,
            receiver_id,
            duration,
            tower_id,
            ts.isoformat() + "Z",
            call_type,
            charge,
        ])

print(f"Generated {total_records} records at {output_file}")
print(f"Whale caller '{whale_caller}' records: {whale_records}")
PY
