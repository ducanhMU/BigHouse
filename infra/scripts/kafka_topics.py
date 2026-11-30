#!/usr/bin/env python3
"""Tạo/đồng bộ topic Kafka theo data_flow/ingestion/kafka_topics.yaml. Idempotent.

Tạo topic chưa có; topic đã có thì cập nhật retention. Không xoá topic (xoá phải làm tay, có chủ đích).
Cần PyYAML (Ubuntu: có sẵn python3-yaml).
"""
import os
import subprocess
import sys

try:
    import yaml
except ImportError:
    sys.exit("Thiếu PyYAML: sudo apt install python3-yaml  (hoặc pip install pyyaml)")

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
KB = "/opt/kafka/bin"


def kafka(*args):
    p = subprocess.run(["docker", "compose", "exec", "-T", "kafka", *args], cwd=ROOT, capture_output=True, text=True)
    return p.returncode, (p.stdout + p.stderr).strip()


spec = yaml.safe_load(open(os.path.join(ROOT, "data_flow/ingestion/kafka_topics.yaml")))
_, existing = kafka(f"{KB}/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--list")
existing = set(existing.split())
for t in spec.get("topics", []):
    name = t["name"]
    retention_ms = str(int(t.get("retention_hours", 72)) * 3600 * 1000)
    if name not in existing:
        code, out = kafka(f"{KB}/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--create",
                          "--topic", name, "--partitions", str(t.get("partitions", 3)),
                          "--config", f"retention.ms={retention_ms}")
        print(("TẠO " if code == 0 else "LỖI ") + name + ("" if code == 0 else f": {out}"))
    else:
        code, out = kafka(f"{KB}/kafka-configs.sh", "--bootstrap-server", "localhost:9092", "--alter",
                          "--entity-type", "topics", "--entity-name", name,
                          "--add-config", f"retention.ms={retention_ms}")
        print(("CÓ   " if code == 0 else "LỖI ") + name + ("" if code == 0 else f": {out}"))
