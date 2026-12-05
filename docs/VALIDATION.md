# Trạng thái kiểm chứng

Ngày kiểm tra: 2026-12-05. Đã triển khai trên VPS Ubuntu 24.04, 2 vCPU / 3,8 GiB RAM.
Không chạy Spark trên laptop.

| Hạng mục | Kết quả |
|---|---|
| Ruff, compile Python, shell scripts, Compose base/budget | Đạt |
| Model adapters STGCN/DCRNN/Graph WaveNet × 28/144 node | Đạt trên CPU với weights fixture |
| Golden preprocessing so với implementation train gốc | Đạt, gồm gap và restart state |
| Export trên dataset 28 camera thật, 39.650 phút | Đạt preprocessing parity |
| Local Kafka/PostgreSQL/forecast/API/archive integration | 19 passed, 1 Spark test skipped tại laptop |
| Spark mean counts, ảnh lỗi, quality flag trên VPS | Đạt bài tương đương test Spark bị skip ở laptop |
| Docker xuyên suốt: ảnh fixture → Kafka → YOLO fixture → Spark → forecast → API | Đạt, 288 ảnh / 144 camera / 144 camera-phút |
| Tuổi dữ liệu tại lần đọc forecast fixture | 96,14 giây tính từ minute end; không phải latency từ từng ảnh |
| STGCN thật 28 node, horizon 60 | Đạt; sai khác tối đa với tham chiếu local 0,000003815 |
| DCRNN thật 28 node, horizon 60 | Đạt; sai khác tối đa với tham chiếu local 0,000007630 |
| Counts lịch sử thật → Kafka → Spark → hai model | 140 observations, 56 camera-phút, hai forecasts, không dead letters |
| Restart Spark/forecast | Đạt; giữ nguyên hai forecasts, không nhân đôi counts |
| Parquet archive | Đạt; 198 records gồm 140 counts, 56 minutes và hai forecasts |
| API auth, chọn camera/horizon, health, stale | Đạt |
| Counts → Spark ở tải mô phỏng 144 camera / 10 giây | Đạt: 1.728 counts, 432 camera-phút, 0 dead letters/backlog; p95 vào raw inbox 34,94 giây |
| RAM toàn hệ thống khi phục vụ mẫu thật | Khoảng 1,6 GiB, còn khoảng 2,2 GiB khả dụng; không OOM |
| HF ảnh thật và GPU YOLO mới | Chưa nối vào deployment này |

Chứng cứ runtime nằm trong `data/validation/` (Git ignore):
`vps-smoke.json`, `real-models.json`, `real-models-after-restart.json`, `api.json`,
`demo-resources.txt`, `production-resources.txt`, `counts-load.json`, `load-resources.txt`, `spark-quality.json`.
Logs Spark quality nằm trên VPS tại `/opt/traffic-platform-deploy/spark-quality.log`.

STGCN đang phục vụ thường trực. DCRNN đã kiểm thử một lượt và có bundle sẵn để thay thế.
Mẫu thật có origin `2026-11-30T04:51:00Z`; API trả `stale=true` và quality `degraded=true`.
Đây là kiểm chứng triển khai và tính nhất quán, không phải kết quả realtime của ảnh hiện tại
hay đánh giá độ chính xác forecasting mới.

Profile 4 GB đã qua các lượt kiểm thử trên, chưa có bảo đảm throughput/SLA cho mọi nhịp ảnh
hoặc model 144 node đã train. Xem [runbook VPS](VPS_RUNBOOK.md) để vận hành.

Đợt đo counts kéo dài khoảng hai phút phát dữ liệu, tổng 146,38 giây đến khi drain xong.
RAM host khoảng 2,2 GiB khi có thêm query benchmark; các container benchmark đã dừng.
Đây là kiểm tra tầng metadata/counts, không đo download HF, YOLO GPU hoặc SLA dài hạn.
