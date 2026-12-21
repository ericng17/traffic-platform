# Log và giám sát trên domain

| Trang | URL | Đăng nhập |
|---|---|---|
| Trang vận hành | https://hcmtraffic.duckdns.org/ops/ | Tài khoản operations |
| Log Docker VPS | https://hcmtraffic.duckdns.org/logs/ | Tài khoản operations |
| Log GPU 28 camera | https://hcmtraffic.duckdns.org/ops/gpu/ | Tài khoản operations |
| Grafana | https://hcmtraffic.duckdns.org/grafana/ | Operations, sau đó tài khoản Grafana hiện có |
| Prometheus | https://hcmtraffic.duckdns.org/prometheus/ | Tài khoản operations |
| UI crawler | https://hcmtraffic.duckdns.org/crawler/ | Mã truy cập crawler hiện có |
| Forecast | https://hcmtraffic.duckdns.org/dashboard | API token hiện có |

Tài khoản operations được tạo tự động, lưu riêng với quyền file 0600:

- Máy quản trị: `.secrets/operations-access.json`.
- VPS: `/opt/traffic-platform/.secrets/operations-access.json`.

Không commit file này. Khi trình duyệt hỏi username/password cho log hoặc metrics, lấy hai trường trong file trên. Tài khoản Grafana trong database được giữ nguyên khi triển khai.

## Đọc log

Trong Dozzle, chọn container ở thanh bên: crawler, dispatch, Kafka, Spark, PostgreSQL, API, forecast hoặc service backup/monitoring. Dùng tìm kiếm để lọc timeout, retry, exception hoặc lỗi theo service. Log chỉ chứa phần Docker còn giữ theo rotation.

Dozzle chạy dưới `/logs`, tắt actions/shell/MCP và không publish cổng trực tiếp ra Internet. Caddy yêu cầu đăng nhập và chuyển log SSE ngay khi có dữ liệu. Base path và streaming theo [tài liệu Dozzle](https://dozzle.dev/guide/changing-base); auth đặt tại proxy theo [tài liệu authentication](https://dozzle.dev/guide/authentication).

Worker GPU là tiến trình trên RunPod, có trang riêng `/ops/gpu/`. Trang hiển thị tối đa 128 KiB log gần nhất, heartbeat, tuổi batch hoàn tất gần nhất và thời gian batch. VPS lấy snapshot mỗi 15 giây sau lần chạy trước; trình duyệt làm mới mỗi 15 giây. Đây là snapshot log, không phải SSE hoặc kho lưu log dài hạn. Trang hiển thị thời điểm lấy snapshot; không coi snapshot lỗi hoặc heartbeat cũ là worker khỏe.

Khóa SSH của log reader được tạo trên VPS tại `.secrets/gpu28-log-reader`; private key chỉ nằm ở VPS và backup mã hóa. Public key trên GPU bị ràng buộc `restrict,command=...` vào đúng việc đọc `worker.log`/`status.json`; không có shell, port forwarding hoặc lệnh tùy ý qua khóa này. Bật trang log không restart hoặc đổi consumer group của worker.

## Triển khai và thay GPU

Từ checkout trên máy quản trị có operator SSH key và `data/deploy/gpu28/pool.json`:

```bash
python3 scripts/ops/deploy_operations_domain.py
```

Các cờ: `--domain`, `--ipv4`, `--port`, `--control-path`, `--gpu-worker`. Khi đổi pod, cập nhật pool bằng quy trình GPU hiện có rồi chạy lại với `--gpu-worker TEN_WORKER`. Script cấu hình reader và public key chỉ đọc; không start/stop/drain worker.

`deploy_forecast_domain.py` là alias để tránh ghi đè config domain đã có các trang vận hành.

- Proxy: `infra/compose.forecast-domain.yaml`, Caddyfile, `.secrets/forecast-domain.env`.
- Monitoring: thêm `infra/compose.monitoring.domain.yaml` vào các file Compose monitoring hiện có; chỉ recreate Grafana/Prometheus.
- Crawler UI: thêm `infra/compose.crawler.domain.yaml`; chỉ cập nhật UI và network alias, giữ crawler chụp ảnh.
- Dozzle: `infra/compose.logs.yaml`, dùng volume cũ. Container chưa do Compose quản lý được giữ ở trạng thái stopped với hậu tố `before-domain` để kiểm tra/rollback.
- GPU reader: `infra/systemd/traffic-gpu-log-snapshot.service` và `.timer`.

Grafana dùng `root_url` và `serve_from_sub_path` theo [tài liệu Grafana](https://grafana.com/docs/grafana/latest/setup-grafana/configure-grafana/#serve_from_sub_path). Prometheus dùng external URL `/prometheus/` và internal `--web.route-prefix=/` theo [tài liệu flags](https://prometheus.io/docs/prometheus/latest/command-line/prometheus/), để Grafana vẫn query URL nội bộ cũ.

Trên VPS:

```bash
systemctl status traffic-gpu-log-snapshot.timer
journalctl -u traffic-gpu-log-snapshot.service --since '10 minutes ago'
```

## Phạm vi truy cập và nghiệm thu

Operations auth bảo vệ `/ops/*`, `/logs/*`, `/grafana/*`, `/prometheus/*`. Caddy chỉ giữ password hash, theo [basic_auth](https://caddyserver.com/docs/caddyfile/directives/basic_auth). `/ops/api/status`, `/ops/api/metrics` và các route catalog đã liệt kê chỉ nhận GET/HEAD có auth; proxy gắn API token ở server. POST/route ngoài whitelist trả 404; Prometheus admin/reload/quit bị chặn.

Crawler vẫn xác thực Bearer cho `/crawler/api/*`; forecast vẫn xác thực Bearer cho API dữ liệu. PostgreSQL/Kafka tiếp tục ở loopback/mạng Docker; đọc log qua Dozzle.

Proof trên VPS: `data/deploy/operations-domain/verification.json`.
Proof từ ngoài VPS và assets: `data/deploy/operations-domain/public-verification.json` trên máy quản trị.

Cần xác minh TLS, 401 khi chưa auth và 200 khi auth, assets đúng prefix, log GPU tiếp tục cập nhật, Dozzle đọc được log, Prometheus `up{job="traffic-api"}=1`, forecast còn đủ 28 camera và ba model.

Config/khóa reader, known hosts, credentials operations và snapshot được thêm vào backup mã hóa HF. Không upload `.secrets` dạng plaintext lên bucket public. Phục hồi theo `BACKUP_RUNBOOK.md`, kiểm receipt/checksum trước khi giải mã.
