# Triển khai VPS CPU và GPU worker

## 1. Chuẩn bị

VPS x86-64 Linux có Docker Engine và Compose. Có profile tiết kiệm 2 vCPU / 4 GB RAM;
đo lại disk, RAM và throughput sau khi có tải thật trước khi chốt cấu hình.
Spark profile cơ sở dùng `local[2]`, profile tiết kiệm dùng `local[1]` trên VPS.
GPU server có CUDA/Python 3.12; chọn dependency extra theo phần cứng.

Copy/clone repo độc lập này lên VPS. Không copy `.env`, token hoặc toàn bộ kho ảnh vào Git.
Tạo môi trường riêng:

```bash
python3 scripts/init_env.py
docker compose --env-file .env -f infra/compose.yaml config --quiet
make core
```

`init_env.py` chỉ chạy khi chưa có `.env`. Nếu trước đó đã copy `.env.example`, sửa trực tiếp
hai giá trị placeholder. Mật khẩu trong connection URI cần URL encoding nếu chứa ký tự đặc biệt;
script sinh hex nên tránh vấn đề này.

Chạy `scripts/vps_smoke.sh` trên VPS sạch để kiểm chứng Spark trước khi bật production.
Demo dùng project `traffic-platform-demo` riêng nhưng cùng cổng host mặc định;
không chạy cùng lúc production nếu chưa đổi port. Dừng demo sau kiểm thử:

```bash
docker compose --env-file .env -p traffic-platform-demo -f infra/compose.yaml \
  --profile pipeline --profile demo down
```

Giữ file validation của demo để đưa vào báo cáo hạ tầng; đó là test dữ liệu tổng hợp,
không phải số đo chất lượng forecasting trên ảnh thật.

## 2. Đóng gói model thật

Ở máy có checkpoint và dataset hiện tại:

```bash
uv sync --frozen --extra forecast
uv run --frozen --extra forecast traffic-platform export-bundle \
  --dataset /path/to/yolov8-28cam-1min-v1 --checkpoint /path/to/best.pt \
  --kind stgcn --detector-id VERIFIED_DETECTOR_ID --output artifacts/active
```

Copy toàn thư mục `artifacts/active` lên VPS trước khi bật forecast.
Bundle gồm `bundle.json`, `model.pt`, `arrays.npz`, `parameters.json`, `bootstrap.json`.
Đường dẫn default trong container là `/artifacts/active`; host mount ở `./artifacts`.
Nếu muốn phục vụ cả ba model, chạy ba forecast services/processes với ba bundle riêng.
Mỗi bundle tạo deployment ID riêng; truy vấn API bằng deployment ID để chọn model.

Nếu tiếp tục dùng counts cũ, đặt detector ID riêng đã xác minh và import output được chọn:

```bash
DATABASE_URL=postgresql://traffic:PASSWORD@127.0.0.1:56432/traffic_platform \
uv run --frozen traffic-platform import-counts --parquet /path/to/committed.parquet \
  --detector-id VERIFIED_DETECTOR_ID
```

Các lệnh Python chạy trên host đọc biến môi trường, không tự đọc `.env` của Compose.
Import này không cần GPU. Giữ cùng identity/policy khi ghép counts cũ với dữ liệu mới;
không tự gán ID model cũ cho một chính sách YOLO/ROI khác.

## 3. Khởi chạy Spark và forecast

```bash
make pipeline
docker compose --env-file .env -f infra/compose.yaml ps
docker compose --env-file .env -f infra/compose.yaml logs --tail=100 spark forecast
```

Một query Spark mỗi lane. Không scale service Spark bằng `--scale spark=2` trên cùng checkpoint.
Thêm executor/máy Spark là thay đổi topology triển khai, cần shared checkpoint và network phù hợp.

### Profile tiết kiệm 2 vCPU / 4 GB

```bash
make budget
```

Profile này giới hạn Spark một core, heap driver 512 MB, process/container 1,5 GB,
shuffle hai partitions, trigger 30 giây và tối đa 2000 sự kiện/trigger.
Kafka heap 256 MB, PostgreSQL shared buffers 32 MB, forecast một CPU thread.
Các `mem_limit` là giới hạn, không phải dự trù tổng RAM chắc chắn đủ.
Chỉ bật một forecast model và một lane, tránh chạy backfill đồng thời; bắt đầu bằng tải
144 camera / một ảnh mỗi 10 giây rồi đo backlog, độ trễ và OOM trên VPS thực tế.

Archive không chạy liên tục trong `make budget`. Chạy định kỳ khi có dư tài nguyên,
hoặc tạm dừng Spark/forecast, rồi `docker compose ... run --rm archive archive --once`.
Không để raw counts/outbox tăng mãi mà không theo dõi disk và export/backup.

Kiểm chứng đúng profile trước khi chạy dữ liệu thật:

```bash
BUDGET=1 bash scripts/vps_smoke.sh
```

Nếu 4 GB không giữ được độ trễ mục tiêu, có thể tăng chu kỳ cập nhật hoặc chạy Spark theo đợt
`--available-now`; chỉ tăng RAM sau khi có số đo. Bản thân số camera không xác định RAM cần thiết.
Live và backfill có query/checkpoint riêng. Khi cần backfill, bật profile `backfill` và benchmark
RAM/CPU trước khi cho chạy đồng thời; cấu hình tổng có thể vượt VPS nhỏ.

## 4. YOLO trên GPU server

Workload 28 camera/13 giây dùng [LIVE_COUNTS_RUNBOOK.md](LIVE_COUNTS_RUNBOOK.md):
config weights/ROI đã pin, service worker GPU và gate PostgreSQL → Silver → Gold readback.
GPU thuê RunPod dùng [GPU_POOL_RUNBOOK.md](GPU_POOL_RUNBOOK.md) để giữ offset khi đổi máy
và thêm worker cùng consumer group; đã có triển khai nguồn 28 và bằng chứng HF readback.
Forecast live ba model trên CPU và chuyển UI khỏi dữ liệu 30/11 xem
[FORECAST_LIVE_RUNBOOK.md](FORECAST_LIVE_RUNBOOK.md).
App forecast có domain HTTPS riêng; xem [FORECAST_DOMAIN_RUNBOOK.md](FORECAST_DOMAIN_RUNBOOK.md).
Phần dưới là hướng dẫn cấu hình detector tổng quát.

Copy code repo, weights thật và ROI đã duyệt đến GPU server. Copy
`config/detector.example.json` thành `config/detector.json`, sửa paths và SHA256.
Giữ chính xác class mapping, thresholds, ROI/count rule tương ứng bộ dữ liệu huấn luyện.
ROI phải bao phủ tất cả camera cần inference; repo không tự tạo ROI cho 144 camera.

```bash
# T4/Ampere tương thích CUDA wheel mặc định
uv sync --frozen --extra gpu
# Nếu GPU Blackwell như RTX 5060 Ti, dùng môi trường này thay cho extra gpu:
# uv sync --frozen --extra gpu-blackwell
```

Giữ Kafka/PostgreSQL chỉ bind loopback trên VPS; mở SSH tunnel từ GPU server:

```bash
ssh -N -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 \
  -L 29092:127.0.0.1:29092 -L 56432:127.0.0.1:56432 USER@VPS
```

File `.env.gpu` trên GPU server (không commit):

```dotenv
DATABASE_URL=postgresql://traffic:PASSWORD@127.0.0.1:56432/traffic_platform
KAFKA_SERVERS=127.0.0.1:29092
LANE=live
HF_TOKEN=YOUR_PRIVATE_READ_TOKEN
```

Chạy worker trong session/systemd riêng, thay extra nếu dùng Blackwell:

```bash
uv run --env-file .env.gpu --frozen --extra gpu traffic-platform detector-info --config config/detector.json
uv run --env-file .env.gpu --frozen --extra gpu traffic-platform worker \
  --detector-config config/detector.json --batch-size 16 --cache data/cache/yolo
```

`detector-info` load weights/GPU và trả fingerprint chính sách; dùng fingerprint phù hợp khi export bundle.
Thêm GPU workers cùng detector ID và lane sẽ chia partitions cùng consumer group.
Topics mặc định 12 partitions; concurrency thực tế bị giới hạn bởi partitions và bottleneck download/DB.
Worker backfill dùng `LANE=backfill`, không chia sẻ cache mutable với live khi source không append-only.
Các lỗi GPU/network abort batch và giữ offsets để retry; quản lý worker bằng process supervisor có restart delay.

## 5. Đưa ảnh mới vào hệ thống

Collector có thể POST metadata sau upload thành công:

```json
{
  "schema_version": 1,
  "image_id": "a-stable-id-for-this-camera-capture",
  "camera_id": "actual-camera-id-from-your-mapping",
  "captured_at": "2026-12-05T10:00:10Z",
  "image_uri": "hf://buckets/OWNER/BUCKET/images/2026-12-05/camera/image.jpg",
  "image_sha256": "SHA256_OF_IMAGE_BYTES"
}
```

Hoặc dùng ready index theo mẫu `config/ready-index.example.json` và bật source:

```bash
docker compose --env-file .env -f infra/compose.yaml --profile source up -d source
```

`READY_INDEX` trong `.env` có thể là HF URI hoặc file `/data/ready/index.json`.
Parts chỉ chứa metadata; không copy ảnh qua Kafka. Embedded Parquet dùng `image_uri` trỏ tới shard,
`row_index` toàn shard và `image_column`; image checksum vẫn là bytes của từng ảnh.

## 6. Theo dõi và backup

Từ laptop:

```bash
ssh -N -L 28000:127.0.0.1:28000 USER@VPS
```

API dùng header `Authorization: Bearer API_TOKEN`, các routes chính:

- `/status`: outbox pending, dirty minutes, latest feature/forecast và dead letters.
- `/models`: deployment/model/graph IDs đang có kết quả.
- `/forecasts/latest?deployment_id=...&camera_id=...&horizon=15`.
- `/metrics`: độ tuổi dữ liệu, forecast và backlog cho Prometheus.

Xem [runbook Prometheus và Grafana](MONITORING_RUNBOOK.md) để bật dashboard giám sát pipeline.

Data lake có writer/catalog riêng; xem [thiết kế](DATA_LAKE_DESIGN.md) và
[runbook triển khai](DATA_LAKE_RUNBOOK.md). Chạy một chu kỳ đã xác minh:

```bash
docker compose --env-file .env -f infra/compose.yaml -f infra/compose.budget.yaml --profile lake run --rm --no-deps lake lake-cycle
```

Token write chỉ ở `.secrets/hf-lake.env`, riêng cho lake job. `traffic-lake.timer` trên VPS
đã bật mỗi 15 phút. Lệnh legacy `sync-lake` chỉ copy files, không thay thế verified catalog publication.

Operational backup mới được đóng gói và mã hóa trước khi upload HF Bucket public riêng.
Thiết lập recipient/binary/token và helper image theo [runbook backup](BACKUP_RUNBOOK.md), sau đó:

```bash
systemctl start traffic-backup.service
journalctl -u traffic-backup.service --no-pager -n 30
```

Job tự dừng writers/Kafka và giữ DB write fence trong lúc capture, rồi resume đúng trạng thái trước đó.
Đây là cold snapshot có khoảng dừng dịch vụ. Giữ age identity ngoài VPS; trên bucket chỉ có ciphertext
và checksum receipt tối thiểu. `scripts/backup.sh` gọi cùng job, cần HF_TOKEN trong environment.
Khôi phục PostgreSQL bằng `pg_restore` vào DB trống, globals và các volume từ cùng đợt backup;
giữ Kafka data/topic IDs cùng Spark checkpoint, không restore đè DB đang phục vụ. Archive counts có thể queue lại bằng
`replay-counts --parquet ... --replay-id RESTORE_ID`.
Replay vào minute đã retire ở live lane sẽ bị chặn; dùng backfill riêng hoặc workflow rebuild cold history.
Theo dõi disk: lake retention chỉ dọn dữ liệu đã xác minh theo chính sách; minute history,
catalog, dead letters và operational backups vẫn tăng. Kafka có retention 7 ngày.
