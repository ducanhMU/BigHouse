Đặt file `*.yml` dạng:

```yaml
scrape_configs:
  - job_name: ten-job
    static_configs: [{targets: ["service:port"]}]
```
Rồi `curl -X POST http://localhost:9090/-/reload` (hoặc `sudo lh restart prometheus` nếu được giao).
