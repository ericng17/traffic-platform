# Traffic Platform

Hạ tầng từ ảnh giao thông trên Hugging Face đến counts, chuỗi thời gian và API dự báo.
Repo độc lập, dùng lại các kiến trúc STGCN, DCRNN, Graph WaveNet của khóa luận.

Đã kiểm chứng trên VPS 2 vCPU / 4 GB: luồng fixture 144 camera và STGCN/DCRNN thật 28 camera.
Xem [runbook VPS đang phục vụ](docs/VPS_RUNBOOK.md) và [kết quả kiểm chứng](docs/VALIDATION.md).
Data lake: [thiết kế](docs/DATA_LAKE_DESIGN.md) và [triển khai/vận hành](docs/DATA_LAKE_RUNBOOK.md).
Không phụ thuộc đường dẫn hoặc môi trường Python của repo huấn luyện.

## Bức tranh tổng thể

Thiết kế mục tiêu: Bronze lưu ảnh gốc; Silver lưu counts từng ảnh; Gold lưu chuỗi phút
phục vụ model, forecast và tensor đầu vào. Các bước validate/ROI/YOLO/Spark là compute tạo ra dữ liệu.

![Kiến trúc logic theo Bronze, Silver và Gold](docs/diagrams/medallion-overview.svg)

Xem [sơ đồ và giải thích kiến trúc](docs/ARCHITECTURE.md),
[sơ đồ deployment hiện tại](docs/diagrams/current-deployment.svg),
[mã Mermaid mục tiêu](docs/diagrams/medallion-overview.mmd) và
[mã Mermaid deployment](docs/diagrams/current-deployment.mmd).

Implementation hiện tại vẫn lưu `minute_features` ở Silver; chuyển sang Gold cần migration/version.
Nguồn crawl mới và GPU YOLO 144 camera chưa nối vào deployment. Luồng đã kiểm chứng dùng counts lịch sử
28 camera; dự báo đọc PostgreSQL và hoạt động độc lập với lịch đồng bộ HF 15 phút.

VPS CPU chạy Kafka, PostgreSQL, Spark và API. GPU server chạy YOLO, đọc ảnh trực tiếp từ HF.
Laptop dùng để phát triển và chạy unit tests; không cần chạy Spark trên laptop.
Mục tiêu ban đầu là phát dự báo theo phút sau khoảng chờ dữ liệu 90 giây;
độ trễ thực tế còn phụ thuộc nguồn crawl và throughput inference, cần đo trên VPS.

## Phạm vi đã triển khai

- Nguồn ảnh không cố định số camera: manifest mới JSONL/Parquet và manifest của `traffic-pipeline` cũ.
- Đọc ảnh raw hoặc embedded trong Parquet; row index là chỉ số toàn shard.
- Dataset URI ghim commit SHA; bucket ảnh cần checksum và đường dẫn append-only.
- Inbox/outbox PostgreSQL, Kafka delivery acknowledgement, khử trùng theo image/model identity.
- Luồng `live` và `backfill` tách topic, trạng thái và Spark checkpoint.
- Spark aggregate các phút bị thay đổi; không bỏ lịch sử bằng watermark.
- Mean counts theo phút, quality mask giữ đúng quy tắc ít nhất hai ảnh / span 10 giây / không lỗi.
- Preprocessing causal dùng seasonal profile/Kalman đã fit offline, không fit lại trên dữ liệu mới.
- Bundle forecast chứa checkpoint, scaler, graph, node order, filter state và history bootstrap.
- API có Bearer token, health endpoints, Prometheus metrics, chọn camera/horizon.
- Data lake HF có Bronze/Silver/Gold, PostgreSQL catalog, verified receipts, snapshot recovery,
  compaction và retention; lưu tensor thật dùng cho mỗi dự báo để truy vết.

Pipeline có thể nhận counts của 144 camera trong khi bundle forecast chỉ phục vụ 28 camera.
Những camera ngoài graph vẫn được aggregate/lưu lịch sử; model không tự mở rộng node.
Khi có bundle train trên 144 camera, dùng cùng lệnh `forecast --bundle ...`, không sửa pipeline.
Camera mới cần ROI đã duyệt trước khi chạy YOLO thật.

## Bắt đầu trên VPS

Có profile tiết kiệm để thử trên VPS x86-64 **2 vCPU / 4 GB RAM**;
đây là cấu hình khởi đầu cần benchmark, chưa phải bảo đảm chạy ổn định mọi model/nhịp ảnh.
Spark dùng một core, driver heap 512 MB, micro-batch 30 giây và tối đa 2000 events/batch.
Chỉ chạy một forecast model và archive theo đợt; YOLO nằm trên GPU server.
Ảnh gốc giữ trên HF; cache worker mặc định tối đa khoảng 5 GB mỗi process.
Xem [hướng dẫn triển khai](docs/DEPLOYMENT.md) và [thiết kế dữ liệu](docs/ARCHITECTURE.md).

```bash
cp .env.example .env
# Thay POSTGRES_PASSWORD và API_TOKEN bằng giá trị riêng trước khi khởi chạy.
docker compose --env-file .env -f infra/compose.yaml config --quiet
make core
```

Sau khi đặt bundle thật ở `artifacts/active/`:

```bash
make pipeline
docker compose --env-file .env -f infra/compose.yaml logs --tail=100 -f spark forecast
```

API mặc định `http://127.0.0.1:28000`; `/docs` mô tả API, `/health/ready` kiểm tra DB.
Với VPS tiết kiệm dùng `make budget` thay `make pipeline`.
Kết nối từ laptop bằng SSH forwarding; các cổng mặc định chỉ bind loopback.

## Dùng checkpoint hiện có

Export ở máy có dataset và checkpoint; không cần train lại để dựng hạ tầng:

```bash
uv sync --frozen --extra forecast
uv run --frozen --extra forecast traffic-platform export-bundle \
  --dataset /path/to/yolov8-28cam-1min-v1 \
  --checkpoint /path/to/best.pt \
  --kind stgcn \
  --detector-id YOUR_VERIFIED_COUNTING_PIPELINE_ID \
  --output artifacts/active
```

`--kind` cũng nhận `dcrnn`, `graphwavenet`. `detector-id` phải trùng với counts được đưa vào,
và chính sách YOLO/ROI phải tương ứng dữ liệu huấn luyện. Bundle bị chặn khi checksum,
dataset ID, kiến trúc, graph, source code hoặc thứ tự node không khớp.
Checkpoint smoke không được export bằng lệnh production.

Mặc định bootstrap dùng phút cuối dataset; forecast chỉ tiến tới những phút sau đó.
Dùng `--bootstrap-at 2026-11-26T01:44:00Z` nếu cần bắt đầu từ cutoff khác có trong dataset.
Khi đánh giá offline, cutoff bootstrap phải có trước các origin cần chấm; không bootstrap từ tương lai.

Để dùng ngay counts đã hoàn thành ở repo cũ, import **output đã commit/được chọn**:

```bash
DATABASE_URL=postgresql://traffic:PASSWORD@127.0.0.1:56432/traffic_platform \
traffic-platform import-counts --parquet /path/to/committed-counts.parquet \
  --detector-id YOUR_VERIFIED_COUNTING_PIPELINE_ID
```

Lệnh queue counts vào outbox; dispatcher và Spark xử lý tiếp. Không inference lại ảnh đã có counts.
Không import toàn bộ thư mục chứa nhiều retry attempts cho cùng ảnh.

## Kiểm thử nhẹ trên laptop

```bash
uv sync --frozen --extra dev --extra forecast
uv run --frozen --extra dev --extra forecast pytest -q
uv run --frozen --extra dev ruff check src tests scripts
```

Integration tests cần DB riêng có tên kết thúc `_test`:

```bash
RUN_INTEGRATION=1 \
PLATFORM_TEST_DATABASE_URL=postgresql://traffic:PASSWORD@127.0.0.1:56432/traffic_platform_test \
uv run --frozen --extra dev --extra forecast pytest -q
```

Các tests này chạy Kafka/PostgreSQL thật, fixture YOLO và ba kiến trúc forecast.
Test transport 144 camera dùng minute rows chuẩn tại ranh giới Spark;
**không được gọi kết quả này là kiểm thử Spark xuyên suốt**.

Kiểm thử có Spark trên VPS/CI:

```bash
bash scripts/vps_smoke.sh
```

Script dựng project demo riêng, chạy ảnh fixture → Kafka → worker → Spark → forecast → API,
ghi báo cáo `data/validation/vps-smoke.json`. Fixtures được gắn nhãn và không phải kết quả chất lượng model thật.
Chạy demo trước khi bật stack production vì mặc định dùng cùng các cổng host.
Trạng thái kiểm chứng hiện tại ở [VALIDATION.md](docs/VALIDATION.md).

## Cấu trúc

```text
src/traffic_platform/  contracts, HF sources, outbox, YOLO, Spark, forecast, API, lake
infra/                Dockerfile nhiều target và Compose cho VPS
config/               cấu hình mẫu, không chứa credentials hay ROI giả
scripts/              smoke VPS, backup, validation và golden fixture generator
tests/                model adapters, preprocessing parity, DB/Kafka/API integration
artifacts/            model bundles và YOLO artifacts, không commit
data/                 runtime/cache/lake/validation, không commit
```

Không triển khai Kubernetes/HA trong phiên bản này. Một VPS có durable volumes và backup;
có thể tăng GPU workers độc lập. Scale Spark sang nhiều máy cần shared checkpoint filesystem,
JDBC/Kafka reachable từ executors và benchmark bottleneck PostgreSQL; không chỉ đổi số executors.
