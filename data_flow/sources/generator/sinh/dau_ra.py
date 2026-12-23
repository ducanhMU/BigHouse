"""Nơi ghi: Kafka + bucket landing (chạy thật) hoặc một thư mục (thử, kiểm bằng kiem_message.py)."""
import os
import sys

from .chung import env, json_gon

TOPIC_GA4 = "web.ga4.events"
TOPIC_TT = "shop.oms.order_status"


class Ra:
    def __init__(self, thu_muc=None):
        self.thu_muc = thu_muc
        self.loi_gui = 0
        if thu_muc:
            os.makedirs(thu_muc, exist_ok=True)
            self._f = {TOPIC_GA4: open(os.path.join(thu_muc, "ga4.jsonl"), "a", encoding="utf-8"),
                       TOPIC_TT: open(os.path.join(thu_muc, "status.jsonl"), "a", encoding="utf-8")}
            return
        from confluent_kafka import Producer
        self.p = Producer({"bootstrap.servers": env("KAFKA_BOOTSTRAP", "kafka:9092"), "acks": "all",
                           "enable.idempotence": True, "linger.ms": 50, "compression.type": "lz4",
                           "broker.address.family": "v4", "message.timeout.ms": 300000})
        import boto3
        from botocore.config import Config
        self.s3 = boto3.client("s3", endpoint_url=env("S3_ENDPOINT", "http://object-storage:9000"),
                               aws_access_key_id=env("S3_ACCESS_KEY", "generator"),
                               aws_secret_access_key=env("S3_SECRET_KEY", bat_buoc=True),
                               region_name=env("S3_REGION", "us-east-1"),
                               config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 8}))

    def _bao(self, err, msg):
        if err is not None:
            self.loi_gui += 1
            if self.loi_gui <= 5:
                print(f"  LỖI gửi Kafka {msg.topic()}: {err}", file=sys.stderr, flush=True)

    def gui(self, topic, khoa, msg):
        v = json_gon(msg)
        if self.thu_muc:
            self._f[topic].write(v + "\n")
            return
        while True:
            try:
                self.p.produce(topic, key=khoa.encode() if khoa else None, value=v.encode(), on_delivery=self._bao)
                break
            except BufferError:         # hàng chờ của producer đầy: chờ Kafka nhận bớt
                self.p.poll(0.5)
        self.p.poll(0)

    def file(self, duong, du_lieu):
        """duong: tương đối trong bucket landing, ví dụ support/tickets/dt=…/x.jsonl"""
        if self.thu_muc:
            p = os.path.join(self.thu_muc, "landing", duong)
            os.makedirs(os.path.dirname(p), exist_ok=True)
            with open(p, "wb") as f:
                f.write(du_lieu)
            return
        self.s3.put_object(Bucket="landing", Key=duong, Body=du_lieu,
                           ContentType="application/json")

    def xong(self):
        if self.thu_muc:
            for f in self._f.values():
                f.flush()
            return
        con = self.p.flush(60)
        if con or self.loi_gui:
            raise SystemExit(f"Kafka: {con} message chưa gửi được, {self.loi_gui} lỗi")

    def flush(self):
        if self.thu_muc:
            for f in self._f.values():
                f.flush()
        else:
            self.p.poll(0)
