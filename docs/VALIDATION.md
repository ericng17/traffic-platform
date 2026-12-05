# Trạng thái kiểm chứng

Ngày kiểm tra: 2026-12-05. Chưa có VPS; không chạy Spark trên laptop.

| Hạng mục | Kết quả |
|---|---|
| Ruff và compile Python | Đạt |
| Parse shell scripts, Compose base và budget | Đạt |
| Model adapters STGCN/DCRNN/Graph WaveNet × 28/144 node | Đạt trên CPU, weights fixture |
| Golden preprocessing so với implementation train gốc | Đạt, gồm missing gaps và restart state |
| Export preprocessing trên dataset 28 camera thật, 39.650 phút | Đạt parity history cuối; checkpoint fixture, không đánh giá accuracy |
| Kafka + PostgreSQL + forecast + API + Parquet archive | Đạt integration tests với 144 camera fixture |
| Retry, identity collision, Kafka delivery failure, late correction | Đạt |
| Import counts cũ và replay archive idempotent | Đạt |
| Build Docker image CPU core | Đạt |
| Docker init, Kafka/PostgreSQL readiness, API health, dispatcher | Đạt |
| Spark aggregation và luồng Docker đầy đủ trên VPS | Chưa chạy; có test/script và GitHub Actions workflow |
| HF Dataset/Bucket thật và GPU YOLO thật | Chưa chạy trong repo mới; cần nguồn/artifacts/credentials và GPU worker |
| Profile 2 vCPU / 4 GB | Đã kiểm tra cấu hình; chưa đo RSS/latency/OOM trên VPS thật |

Lệnh integration test đã chạy:

```bash
RUN_INTEGRATION=1 \
PLATFORM_TEST_DATABASE_URL=postgresql://traffic:PASSWORD@127.0.0.1:56432/traffic_platform_test \
.venv/bin/pytest -q
```

Kết quả: **19 passed, 1 skipped**. Bài bỏ qua là Spark, bật bằng `RUN_SPARK_INTEGRATION=1`
trên môi trường có Java 17/PySpark. Một deprecation warning từ Starlette/AnyIO không làm fail test.

Integration transport dùng Kafka và PostgreSQL thật, worker YOLO fixture, minute rows chuẩn
tại ranh giới Spark và model kiến trúc thật với weights fixture. Không dùng kết quả đó để
khẳng định Spark đã chạy hoặc chất lượng dự báo thật.

Để đóng hạng mục Spark và profile tiết kiệm trên VPS:

```bash
BUDGET=1 bash scripts/vps_smoke.sh
```

Lưu `data/validation/vps-smoke.json`, logs và số đo `docker stats` khi có VPS.
Sau đó thay fixture bằng checkpoint đã huấn luyện và nguồn thật, benchmark 144 camera
theo nhịp ảnh thực tế. Không suy diễn 144 fixture nodes thành throughput ảnh thật đã kiểm chứng.
