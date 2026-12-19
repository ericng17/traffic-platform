# Giám sát pipeline bằng Prometheus và Grafana

Prometheus lấy chỉ số từ `/metrics` của API mỗi 30 giây và lưu lịch sử. Grafana truy vấn Prometheus và tự nạp dashboard **Traffic Platform · Tổng quan vận hành**. Xem [cấu hình scrape của Prometheus](https://prometheus.io/docs/prometheus/latest/configuration/configuration/) và [cơ chế nạp dashboard của Grafana](https://grafana.com/docs/grafana/latest/administration/provisioning/).

Dashboard hiển thị các thẻ số liệu hiện tại ở trên, sau đó là bốn biểu đồ lịch sử riêng cho tuổi forecast, tuổi phút, sự kiện chờ Kafka và phút chờ Spark. Thẻ trạng thái forecast phân biệt đang cập nhật, dữ liệu đã cũ, chưa có forecast và mất kết nối API. Màu xanh của thẻ API chỉ xác nhận việc lấy metrics thành công. Tuổi phút và forecast được tách thành hai biểu đồ để dữ liệu lịch sử có tuổi lớn không làm chìm đường còn lại.

Các thẻ số liệu chuyển sang chưa nhận số liệu khi Prometheus ghi nhận API mất kết nối. Khi chưa có lần scrape nào, trạng thái API cũng hiển thị chưa nhận số liệu. Mốc dữ liệu forecast hiển thị theo múi giờ trình duyệt. Biểu đồ tuân theo khoảng thời gian ở thanh công cụ, các thẻ luôn lấy mẫu mới nhất.

| Chỉ số | Ý nghĩa |
|---|---|
| Prometheus đọc được API | Xác nhận request lấy `/metrics` thành công, gồm cả xác thực và truy vấn PostgreSQL của endpoint. |
| Outbox chờ gửi | Số sự kiện đang đợi dispatcher gửi Kafka. |
| Phút cần tính | Số cửa sổ phút đang chờ Spark tính hoặc tính lại. |
| Bản ghi lỗi | Số dead letter hiện còn trong PostgreSQL. |
| Tuổi phút mới nhất | Chênh lệch từ thời điểm hiện tại đến mốc kết thúc phút quan sát mới nhất. |
| Tuổi forecast mới nhất | Chênh lệch từ thời điểm hiện tại đến mốc dữ liệu dùng làm đầu vào của forecast mới nhất. |

Các chỉ số tổng hợp theo `LANE` của API, cùng phạm vi với `/status`. Nếu lane có dữ liệu lịch sử, giá trị tuổi có thể lớn dù API đang hoạt động. Khi chưa có bản ghi phút hoặc forecast, dashboard hiển thị **Chưa có dữ liệu**.

Prometheus đánh giá hai rule. Chúng hiện lên tại `/alerts` khi scrape lỗi liên tục 2 phút hoặc tuổi forecast trên 180 giây liên tục 2 phút. Rule tuổi forecast cần ít nhất một forecast đã được lưu. Phần gửi thông báo ra ngoài chưa được cấu hình.

Coverage camera, disk và backup tiếp tục được theo dõi bằng [monitor vận hành](LAKE_GAPS_RUNBOOK.md). Dashboard này chưa thu GPU/VRAM, Kafka consumer lag, CPU/RAM host hay p95 theo công đoạn. Các chỉ số tuổi dữ liệu là độ trễ quan sát từ mốc dữ liệu, không phải thời gian chạy YOLO hay model forecast.

## Khởi động

Từ thư mục gốc repo trên máy chạy API, giữ `API_TOKEN` hiện có và thêm `GRAFANA_ADMIN_PASSWORD` riêng vào `.env`. Compose cấp hai giá trị qua secret files. Mật khẩu Grafana dùng khi khởi tạo volume lần đầu.

```bash
docker compose --env-file .env -f infra/compose.yaml -f infra/compose.monitoring.yaml \
  --profile monitoring up -d --no-deps prometheus grafana
```

Lệnh chỉ khởi động hai service monitoring. Chúng dùng mạng Compose hiện có để Prometheus gọi `api:8000`. Grafana và Prometheus bind loopback, mặc định lần lượt là `23000` và `29090`. Volumes lưu lịch sử và cấu hình đăng nhập qua restart. Prometheus cấu hình giữ tối đa 7 ngày và ngưỡng retention 512 MiB cho TSDB. Volume cần thêm dung lượng cho WAL và compaction. [Lưu trữ Prometheus](https://prometheus.io/docs/prometheus/latest/storage/).

Trên VPS, nếu mật khẩu Grafana được lưu riêng trong `/opt/traffic-platform/.secrets/monitoring.env`, thêm `--env-file .secrets/monitoring.env` ngay sau `--env-file .env` trong các lệnh Compose monitoring. Chỉ người quản trị VPS cần đọc file này để lấy mật khẩu đăng nhập.

Nếu đang ở laptop, mở tunnel đến VPS bằng host và cổng SSH của bạn:

```bash
ssh -N -L 23000:127.0.0.1:23000 -L 29090:127.0.0.1:29090 USER@VPS
```

- Grafana: [Dashboard pipeline](http://127.0.0.1:23000/d/traffic-pipeline). Đăng nhập bằng `admin` và mật khẩu vừa đặt.
- Prometheus: [Targets](http://127.0.0.1:29090/targets) để kiểm tra `traffic-api` có trạng thái `UP`, hoặc [Alerts](http://127.0.0.1:29090/alerts) để xem cảnh báo.

Nếu target trả HTTP 401, kiểm tra `API_TOKEN` dùng cho Compose monitoring trùng giá trị của API đang chạy. Cập nhật secret và tạo lại riêng Prometheus để nạp giá trị mới. Có thể đổi hai cổng loopback qua `GRAFANA_PORT` và `PROMETHEUS_PORT` trong `.env`.
