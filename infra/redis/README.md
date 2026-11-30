# Redis

**Vai trò:** cache của Superset (DB 1). DB 0 để trống cho Airflow Celery nếu sau này cần.
**Ai dùng:** Superset. Không lưu xuống đĩa (cache, mất khi restart là bình thường). Giới hạn 200 MB, xoá theo LRU.
