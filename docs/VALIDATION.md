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

## Data lake đã triển khai — 2026-12-06

Tài liệu thiết kế được commit trước implementation (`f364fbf`).
Derived bucket private: `hf://buckets/ericng17/traffic-lake`.
Catalog và receipts ở PostgreSQL, Bronze/Silver/Gold ghi objects content-addressed trên HF.

Nghiệm thu thật lúc `2026-12-06T07:08:22Z`:

| Kiểm tra | Kết quả |
|---|---|
| Bronze metadata ảnh thật, HF Dataset URI pin revision | 140 ảnh, 28 camera |
| Silver counts đọc từ HF | 140 observations |
| Silver minute features đọc từ HF | 56 camera-phút |
| Gold forecasts và input tensors | 2 forecasts, input đã có remote receipt |
| Catalog recovery vào PostgreSQL/cache trống riêng | 5 datasets; download/xác minh SHA256 của 5 physical objects |
| So sánh logical data trước/sau recovery | Khớp cả bốn dataset Parquet |
| API ready, lake datasets/jobs, latest forecast | Đạt sau cập nhật |
| Timer systemd / retention | Active mỗi 15 phút, lần chạy đầu exit 0; retention apply đã bật |
| Chạy lại sau upload | Job 2 SUCCEEDED, 0 rows mới, không thêm snapshot trùng |
| Tài nguyên sau cập nhật | Host dùng ~1,6 GiB RAM, ~2,2 GiB khả dụng; SSD còn ~11 GiB |
| Source 144 camera | Đã đăng ký bucket; không nhận là inventory đầy đủ hoặc dữ liệu đã inference |

Hai forecast dùng chung một tensor archive có cùng bytes, nên 2 references chỉ cần 1 physical NPZ.
Catalog checkpoint phục hồi:
`catalog/live/de25be82cc314ccb56dd274594532a160483e86328bfdb5d96515e1b8f70d801.json`.

Kiểm thử PostgreSQL/Kafka local đạt 29 passed / 1 skipped trước bản sửa CLI; sau sửa CLI,
hai unit tests object-store/console exit đạt. Bộ lake integration bổ sung kiểm tra dirty/fresh retention đạt.
Các case gồm 28/144 camera cùng schema, retry không duplicate, outage mất cache, checksum lỗi,
manifest upload lỗi, revision/compaction, restore catalog, input retention và seal chặn late replay.
Spark test được skip trên laptop; không khởi chạy Spark local.

Bằng chứng: `data/validation/lake.json`, `lake-jobs.txt`, `lake-systemd.txt`, `lake-resources.txt`,
`lake-host-memory.txt`, `lake-disk.txt` trên VPS. Chạy lại bằng `scripts/verify_lake.py` theo
[runbook data lake](DATA_LAKE_RUNBOOK.md).

Số liệu này vẫn là dữ liệu lịch sử thật ngày 2026-11-30. Nguồn crawl mới và GPU YOLO chưa nối vào
deployment; kiểm chứng này không đại diện throughput end-to-end của 144 camera.
