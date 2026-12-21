# Domain HTTPS cho forecast và vận hành

Forecast: https://hcmtraffic.duckdns.org/dashboard.
Swagger: https://hcmtraffic.duckdns.org/docs.
Log và giám sát: https://hcmtraffic.duckdns.org/ops/.

DNS A trỏ `103.238.234.214`; HTTPS qua Caddy với volume chứng chỉ được giữ qua restart. Forecast dùng API token hiện có. Các trang vận hành có tài khoản riêng trong `.secrets/operations-access.json`.

Từ ngày 21/12/2026, domain phục vụ thêm Dozzle, Grafana, Prometheus, crawler UI và log worker GPU. Hướng dẫn đầy đủ ở [OPERATIONS_DOMAIN_RUNBOOK.md](OPERATIONS_DOMAIN_RUNBOOK.md).

```bash
python3 scripts/ops/deploy_operations_domain.py
```

Script cũ `scripts/ops/deploy_forecast_domain.py` được giữ làm alias. Không cần DuckDNS token khi DNS đã trỏ đúng VPS.

Ingress là Compose project riêng `traffic-forecast-ingress`. API, Kafka, PostgreSQL, Spark, crawler chụp ảnh và worker inference không bị recreate khi bật các trang vận hành. Grafana/Prometheus/crawler UI và Dozzle được cấu hình base path tương ứng. Xem proof ở `data/deploy/operations-domain/verification.json` và `public-verification.json`.

Cảnh báo dữ liệu cũ trên forecast vẫn dựa trên timestamp dữ liệu. Mở domain hoặc trang log không làm mới counts và không loại bỏ backlog inference.
