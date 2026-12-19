# Traffic Platform

Hạ tầng từ ảnh giao thông trên Hugging Face đến counts, chuỗi thời gian và API dự báo.

Để hiểu hệ thống từ đầu: [cẩm nang tiếng Việt, 28 phần](docs/SYSTEM_DEEP_DIVE_VI.md)
và [phòng mô phỏng tương tác chạy offline](docs/diagrams/system-learning-lab.html).
Đi theo một ảnh qua crawler, index PostgreSQL, Kafka, YOLO, Spark, lake và forecast;
có ví dụ late correction, snapshot publication, tensor shapes và bài tập tự kiểm tra.

Thực nghiệm bổ sung: [MTGNN cho 28 camera](docs/experiments/MTGNN_28.md),
kèm [gói và hướng dẫn GPU](training/mtgnn/README.md). Đã chuẩn bị hai chế độ:
learned directed graph và fixed walking graph.
Lượt GPU hiện tại: [MTGNN RunPod, backup và tự Stop](docs/experiments/MTGNN_RUNPOD.md).
Đây là repository chính của hệ thống: ingestion, data lake, inference, forecasting, API,
triển khai và nghiệm thu. Dùng lại các kiến trúc STGCN, DCRNN, Graph WaveNet của khóa luận.

Thực nghiệm bổ sung: [DSTFGCN trên graph và time series 28 camera](docs/experiments/DSTFGCN_28.md),
kèm [hướng dẫn chạy GPU](training/README.md), cấu hình và gói dữ liệu độc lập.
Lượt GPU hiện tại: [RunPod, artifact và tự động Stop](docs/experiments/DSTFGCN_RUNPOD.md).

Đã kiểm chứng trên VPS 2 vCPU / 4 GB: luồng fixture 144 camera và STGCN/DCRNN thật 28 camera.
Xem [runbook VPS đang phục vụ](docs/VPS_RUNBOOK.md) và [kết quả kiểm chứng](docs/VALIDATION.md).
Data lake: [thiết kế](docs/DATA_LAKE_DESIGN.md) và [triển khai/vận hành](docs/DATA_LAKE_RUNBOOK.md).

[Tiến độ 28 camera](docs/DATA_LAKE_PROGRESS.md) ·
[Dashboard, coverage, backup và restore drill](docs/LAKE_COMPLETION_RUNBOOK.md).
Không phụ thuộc đường dẫn hoặc môi trường Python của repo huấn luyện.

Luồng inference 138 camera riêng: [backup trực tiếp GPU → HF mỗi giờ, mã hóa và phục hồi](docs/INFERENCE_138_BACKUP.md).

## Kế hoạch hoàn thiện

[Kế hoạch triển khai và nghiệm thu đầy đủ](docs/IMPLEMENTATION_PLAN.md): luồng ảnh thật 28 camera,
Bronze/Silver/Gold, GPU/Spark/forecast/API, backfill và dataset, kiểm thử sự cố, scale 144 camera,
demo và báo cáo theo khung 30 ngày. `traffic-platform` là thư mục chính cho toàn bộ công việc.

## Kiến trúc Production

Bronze lưu ảnh gốc và metadata; Silver lưu counts từng ảnh; Gold lưu chuỗi phút phục vụ model,
forecasts và tensor đầu vào. Kafka vận chuyển sự kiện, GPU workers xử lý ảnh, Spark xử lý chuỗi
thời gian, PostgreSQL phục vụ dữ liệu nóng/catalog và HF lưu dữ liệu bền vững.

![Kiến trúc Production của Traffic Platform](docs/diagrams/production-architecture.svg)

[Sơ đồ và mô tả kiến trúc](docs/ARCHITECTURE.md) ·
[Mã Mermaid](docs/diagrams/production-architecture.mmd)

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

`--kind` cũng nhận `dcrnn`, `graphwavenet`, `dstfgcn`. `detector-id` phải trùng với counts được đưa vào,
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

## Khôi phục artifacts 28 camera từ clone mới

Nguồn, commit SHA, kích thước và SHA256 của toàn bộ 13 files được pin trong
[`config/artifacts-28.json`](config/artifacts-28.json). Bao gồm dataset, graph, ROI,
counting policy, YOLO weights và checkpoints thật STGCN/DCRNN/Graph WaveNet.
Graph dùng bản walking Gaussian kNN4 hiện có; cấu hình nghiệm thu chốt 13 giây/ảnh/camera,
aggregate mean counts theo cửa sổ phút UTC. Việc khôi phục không khởi chạy ingestion hoặc GPU.

Chạy từ thư mục gốc của clone. Cần Python 3.12, `uv`, kết nối HF và tài khoản/token Read có quyền
đọc private dataset `ericng17/traffic-inference-backup` cho detector/ROI/graph.
Ba kho checkpoint forecast và archive dataset là public. Đăng nhập bằng HF CLI hoặc cung cấp
`HF_TOKEN` qua secret manager/môi trường; không lưu token trong manifest hay Git.

```bash
uv sync --frozen --extra forecast
uv run --frozen --extra forecast hf auth login
uv run --frozen --extra forecast traffic-platform restore-artifacts --plan
uv run --frozen --extra forecast traffic-platform restore-artifacts \
  --output data/validation/artifact-recovery.json
uv run --frozen --extra forecast python scripts/acceptance/verify_baseline.py \
  --output data/validation/artifact-verification.json
```

Recovery tải đúng revision đã pin, kiểm checksum toàn source rồi chỉ đọc members đã chỉ định
trong ZIP/TAR. Từng file được kiểm kích thước/SHA256 trước khi đặt vào `artifacts/`.
Retry giữ các file đã đúng và chỉ khôi phục phần thiếu. File local khác checksum gây lỗi;
hãy kiểm tra/di chuyển file đó trước khi chạy lại. Cache tải mặc định ở `artifacts/_recovery_cache`;
dùng `--cache-dir /path/to/cache` để đổi. `--plan` chỉ kiểm kê, không tải hoặc ghi artifacts.

Verifier đối chiếu camera/node order, ROI đã duyệt, graph, detector policy và nạp cả ba checkpoint.
Graph nguồn float64 được so với bản cast float32 đã lưu trong dataset huấn luyện.
Các kiểm tra integrity vẫn hoạt động khi Python chạy với `-O`.

Sau recovery, tạo bundle bằng `export-bundle` như hướng dẫn trên, ví dụ Graph WaveNet:

```bash
uv run --frozen --extra forecast traffic-platform export-bundle \
  --dataset artifacts/datasets/yolov8-28cam-1min-v1 \
  --checkpoint artifacts/checkpoints/graphwavenet-28/best.pt --kind graphwavenet \
  --detector-id yolov8-counting-097a040c-roi63e87011-v1 \
  --bootstrap-at 2026-11-30T04:49:00Z --output artifacts/graphwavenet-28
uv run --frozen --extra forecast python scripts/acceptance/verify_baseline.py \
  --bundle artifacts/graphwavenet-28
```

Detector ID trên dành cho counts lịch sử đã kiểm chứng. Cần nghiệm thu parity trên GPU
trước khi bind counts YOLO mới vào bundle đó. CPU smoke không thay thế nghiệm thu GPU/live E2E.

## Collector 28 camera

Operational backup mã hóa lên HF Bucket public và quy trình restore nằm trong
[runbook backup](docs/BACKUP_RUNBOOK.md). Khóa giải mã giữ ngoài VPS; các file cấu hình/secrets
chỉ nằm bên trong ciphertext.

Crawler chạy độc lập trên server hiện có được hỗ trợ bởi `crawler.py`: spool SQLite/file bền vững,
upload có readback vào `ericng17/28node_hcm_traffic`, rồi gửi metadata qua API để ghi index
PostgreSQL và outbox cùng transaction. Config hỗ trợ roster khác số node; xem
[runbook crawler](docs/CRAWLER_RUNBOOK.md). Không chạy trùng với collector PostgreSQL bên dưới.

[UI xem ảnh crawler](docs/CRAWLER_UI.md) hiển thị JPEG thật từ spool hoặc Bucket, thời điểm chụp,
backlog và lịch sử từng camera; chạy cùng Compose crawler, truy cập qua SSH tunnel cổng 28001.

Metadata ảnh lịch sử và lookup index PostgreSQL có [runbook riêng](docs/IMAGE_INVENTORY_RUNBOOK.md):
đối soát source manifests/counts đã pin, xuất Bronze, tra camera/thời gian và nối về counts gốc.
`lake_image_index` lưu từng ảnh trong PostgreSQL; chế độ `reference` khôi phục từ manifests
HF đã pin và không cần upload thêm bản copy khi private quota đã hết.
Index ảnh là chức năng riêng với metadata của dataset tensor dùng để train.

Counts lịch sử 28 camera đã được đưa vào managed Silver và aggregate thành Gold
`minute_series_v1`: **2.544.857 observations, 729.716 camera-phút**. Đã restore vào
catalog/cache trống, kiểm từng count/provenance và đối soát Gold bằng oracle từ Silver.
VPS chọn lake reader Gold; index ảnh PostgreSQL giữ nguyên scope. Xem
[baseline triển khai](docs/baselines/history-28-20261210.json) và
[quy trình cold import](docs/DATA_LAKE_RUNBOOK.md).

Đã có collector theo lịch 13 giây, spool/ledger PostgreSQL, upload HF được readback và
kiểm tra SHA256 trước khi ghi ready metadata vào outbox. Dispatcher giữ Kafka receipt
cùng transaction để restart/retention không làm nguồn publish lại. Minute aggregation
vẫn dùng cửa sổ UTC 60 giây, mean valid image counts.

Xem [runbook collector](docs/COLLECTOR_RUNBOOK.md) để probe nguồn, chạy profile `collector`,
đối soát theo camera/time range và phục hồi. Mã đã kiểm thử cục bộ; deployment/throughput
HF thật của bước này chưa nghiệm thu.

## Kiểm thử nhẹ trên laptop

Harness counts/ảnh-GPU và cách thu coverage, latency, backlog, tài nguyên nằm trong
[runbook acceptance](docs/ACCEPTANCE_RUNBOOK.md). Workload mặc định đọc từ config: 28 camera,
13 giây, UTC minute 60 giây. Chạy thử kế hoạch không phát dữ liệu:

```bash
uv run --frozen python scripts/acceptance/benchmark.py
```

Thêm `--execute` để chạy benchmark trên stack backfill đã chuẩn bị. `PASS` của counts
không thay cho nghiệm thu ảnh/GPU/live; thiếu GPU được ghi `NOT_RUN`.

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
