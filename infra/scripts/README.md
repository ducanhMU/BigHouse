# infra/scripts

| File | Dùng để |
|---|---|
| `tao-env.sh` | `make env`: sinh `.env` + `secrets/` (không ghi đè giá trị đã có) |
| `kafka_topics.py` | Tạo/đồng bộ topic theo `data_flow/ingestion/kafka_topics.yaml` |
| `ssh-config.example` | Mẫu `~/.ssh/config` cho thành viên mở tunnel tới các UI |
| `kiem-tra/kiem_tra.py` | `make test`: 11 bài kiểm hệ thống thông suốt |
| `kiem-tra/nifi_api.py` | Client REST API NiFi (dùng cho kiểm tra, POC, dựng flow bằng script) |
| `server/cai-docker.sh` | Quản trị: cài Docker |
| `server/thiet-lap-server.sh` | Quản trị: nhóm `lh-infra`/`lh-dev`, `/opt/lakehouse`, lệnh `lh` + sudoers |
| `server/lh` | Lệnh cho thành viên (không cần quyền Docker): `status`, `logs`, `spark-submit`, `dbt`, `restart`, `deploy serving` |
| `server/lh-restart-allow.txt` | Ai được restart service nào |
