# Acceptance harness

Harness đọc workload từ `config/benchmark-28.json` → `config/acceptance-28.json` → cohort
đã pin: **28 camera, một lượt mỗi 13 giây, aggregate UTC 60 giây**. Mặc định nominal
2 giờ, drain timeout 180 giây, sample tài nguyên/backlog mỗi 5 giây. Dùng lịch monotonic
để tránh cộng thời gian xử lý vào cadence; lượt đã trễ một interval được ghi `MISSED`,
không phát bù thành burst rồi gọi là đúng cadence.

## Hai chế độ có phạm vi riêng

| Mode | Đo được | Không chứng minh |
|---|---|---|
| `counts` | Count fixture → outbox → Kafka → worker aggregate bên ngoài → PG minute_features | Download ảnh, YOLO/GPU, chất lượng model, live E2E |
| `images-gpu` | Replay ảnh có checksum → download/cache → decode/ROI → YOLO CUDA → count outbox → pipeline counts | Chụp/upload live, Kafka images/production GPU consumer, tuổi ảnh tại camera, forecast/API E2E |

Runner ảnh/GPU gọi detector trực tiếp để đo chặng download/decode/inference, không giả lập
Kafka images. Chỉ dùng YOLO thật khi có CUDA và dependencies; không fallback sang fixture.
Local tests có detector test double để kiểm tra instrumentation, được ghi riêng khỏi GPU thật.
`vps_counts.sh` chuẩn bị worker Spark thật; runner kiểm chứng output PG bằng SQL oracle,
không tự xác nhận implementation của worker ngoài tiến trình. Giữ logs/checkpoint/version
của Spark cùng bằng chứng khi nghiệm thu trên VPS.

Mọi benchmark phát vào **lane backfill**, với detector ID và expected event IDs riêng cho
run. Camera IDs lấy đúng cohort; `--nodes 144` chỉ tạo ID synthetic cho counts scale và được
gắn nhãn rõ trong manifest. Không coi đó là 144 nguồn ảnh độc lập hoặc forecast model 144 node.
Không chọn counts benchmark để train; production phải chọn đúng detector/snapshot đã duyệt.

## Chuẩn bị và chạy counts

Xem kế hoạch, không dùng DB/Kafka/GPU hoặc phát dữ liệu:

```bash
uv run --frozen python scripts/acceptance/benchmark.py --run-id plan-28-13s
```

Mặc định tạo thư mục mới `data/validation/<run_id>/`, ghi `NOT_RUN`. Không ghi đè run cũ.
Entry point cũ `scripts/counts_load_check.py` dùng runner mới và cũng yêu cầu `--execute`
để thực sự phát counts; không còn hardcode 144 camera/10 giây.

Với stack thử nghiệm đã có dispatcher và Spark backfill hoạt động, cấu hình `DATABASE_URL`
và `KAFKA_SERVERS` trong môi trường rồi chạy:

```bash
uv run --frozen python scripts/acceptance/benchmark.py --mode counts --execute \
  --run-id counts-28-13s --duration-seconds 7200
```

Runner không tự đọc `.env`; Docker Compose truyền env file vào container như cấu hình hiện có.
Nó không tự khởi động dispatcher/Spark, không purge bảng và không upload lake. Dùng DB/stack
thử nghiệm riêng; giữ hot rows/receipts trong suốt thời gian đối soát. Nếu retention xóa
outbox/raw trước khi report, harness không thể coi thiếu bằng chứng là PASS.

Scale counts giữ cùng cadence và ghi rõ override:

```bash
uv run --frozen python scripts/acceptance/benchmark.py --mode counts --execute \
  --nodes 144 --duration-seconds 7200 --run-id counts-scale-144-13s
```

`--interval-seconds` dành cho bài khác/debug; manifest ghi `cadence_override=true` khi khác
13 giây. Burst/recovery nhiều pha và soak 24 giờ vẫn phải có thiết kế/tiêu chí riêng;
không dùng smoke 26 giây để kết luận capacity dài hạn.

CI đã thêm `scripts/acceptance/vps_counts.sh` sau `vps_smoke.sh`. Script dùng project demo
`traffic-platform-demo`, dừng pipeline fixture trước khi bật dispatcher/Spark backfill để
giảm RAM, chạy 28 camera/13 giây trong 26 giây, thu resource host/container rồi copy evidence
ra host. Cleanup dừng các service test mới. Chỉ dùng VPS/CI thử nghiệm theo điều kiện cổng
của `vps_smoke.sh`; script này không triển khai collector hoặc đổi project production.

## Chuẩn bị ảnh/GPU replay

Trên máy GPU có dependencies `gpu` hoặc `gpu-blackwell`, artifacts/ROI đã restore và kết nối
PG/Kafka phù hợp theo runbook VPS:

```bash
uv run --frozen --extra gpu python scripts/acceptance/benchmark.py --mode images-gpu --execute \
  --image-manifest data/ready-28.jsonl --image-manifest-sha256 SHA256_OF_MANIFEST \
  --detector-config config/detector-28.json --cache-state cold \
  --duration-seconds 7200 --run-id images-gpu-cold-28-13s
```

Manifest đầu vào là file local JSONL/Parquet chứa ImageEvent hoặc legacy manifest tương thích;
SHA256 phải khớp, đủ mọi camera của cohort, image IDs không trùng và từng ảnh có SHA256.
URI HF Dataset phải pin revision; bucket ảnh được kiểm hash khi đọc. Tối đa 20.000 references
để giới hạn RAM. Khi thiếu GPU/dependencies/input bắt buộc, ghi `NOT_RUN`, exit 2.

Mỗi tick chọn một ảnh/camera trong manifest theo vòng. `captured_at` lịch sử được giữ nguyên;
benchmark tạo logical image ID riêng để replay có chủ đích, giữ source provenance/checksum
trong report. Báo cả số source IDs, số checksum ảnh và số URI độc lập; 28 references tới cùng
một ảnh không được gọi là 28 ảnh độc lập. Đây là replay, không đổi timestamp để giả live.

`cold` yêu cầu application cache rỗng; không flush OS/HF/global cache. `warm` prefetch trước
khoảng đo, kiểm tra working set còn trong cache; cache không chứa đủ working set thì fail.
Đo cold/warm ở hai run khác nhau. Source local vẫn dùng filesystem/OS cache và phải báo đúng.
Thời gian tải model và prefetch nằm ngoài nominal window; inference đầu có thể gồm warm-up.

GPU inference dùng CUDA synchronize trước/sau để đo batch wall time; cùng thời gian batch
được gắn cho các ảnh trong batch, không gọi là thời gian kernel riêng từng ảnh. Báo peak
allocated/reserved của Torch, cộng số đo VRAM/utilization từ `nvidia-smi` theo thời gian.
Lỗi decode/checksum có count error/null counts; lỗi inference ghi FAILED và làm run fail.

## Thu backlog và tài nguyên

Runner lấy tài nguyên tại máy đang chạy harness. Nếu GPU và VPS khác nhau, mở terminal trên
VPS và thu thêm, dùng cùng run ID nhưng thư mục riêng:

```bash
uv run --frozen python scripts/acceptance/sample_resources.py \
  --run-id images-gpu-cold-28-13s --output data/validation/images-gpu-cold-28-13s-vps \
  --duration-seconds 7500 --interval-seconds 5 \
  --container traffic-platform-postgres-1 --container traffic-platform-kafka-1
```

Thay tên container bằng tên thực tế. SIGTERM/SIGINT kết thúc companion sampler và flush CSV.
CPU/RAM/network lấy từ `/proc`, disk là filesystem chứa output; RSS là process harness.
Trong container, `/proc` không suy ra memory/CPU limit của cgroup. Dùng host companion và
Docker stats để đo service limits/usage; không coi RAM khả dụng máy GPU là RAM của VPS.
GPU/container không có số đo được ghi trạng thái unavailable/error, không dùng 0 thay thế.
CPU sample đầu chưa có delta nên null. Khoảng lấy mẫu thực tế xem timestamp, gồm chi phí đo.

Thêm `--consumer-group GROUP` để đo committed lag topic counts của group xác định.
Client chỉ đọc offsets, không subscribe/join/commit vào group. Chưa có committed offset,
metadata lỗi hoặc offset ngoài log → `UNAVAILABLE`; không tự coi là lag 0. Lag này thuộc
topic/group, không riêng run. Không truyền group thì `NOT_REQUESTED`; Spark group ID phải
lấy từ deployment/checkpoint thực tế. Tối đa bốn groups, mỗi group có sample deadline.

Backlog riêng run: pending count outbox/raw, dirty minutes, số observation đã aggregate và
counts chưa có lake receipt. Các cột `lane_*` là ngữ cảnh toàn backfill, không đem lỗi run
khác đánh trượt run hiện tại. `pending_lake_counts` được đo nhưng không là gate PASS cho
counts-only; lake publication/readback cần bài riêng. Không có lake worker vẫn báo backlog
lake thực tế, không gọi toàn hệ thống đã drain chỉ vì counts pipeline về 0.

## Output và cách đọc PASS

| File | Nội dung |
|---|---|
| `run_manifest.json` | run/mode/cohort, config hashes, code/version, expected rate/events, runtime settings |
| `correctness.json`, `result.json` | expected/actual identities, payload/aggregate mismatch, status, throughput/drain |
| `coverage.json` | Slot/accepted/error theo camera, camera-phút eligible và denominator cố định |
| `latency.json` | p50/p95/p99/max, số mẫu/missing/negative theo từng stage |
| `backlog.csv`, `backlog_summary.json` | Time series và peak pending; consumer lag nếu yêu cầu |
| `resources.csv`, `resources_summary.json` | CPU/RAM/disk/network/GPU/container và sampled extrema |
| `source_provenance.json` | References ảnh lịch sử khi đã chuẩn bị image replay |
| `summary.md` | Trạng thái, workload và giới hạn phép đo |

Chỉ `PASS` khi đủ event/submission/raw/feature observations, không missed/failed/error,
run dead letters, pending outbox/raw/dirty hoặc payload/mean/revision/quality mismatch.
Đối soát dùng expected IDs cùng bảng audit `acceptance_runs`/`acceptance_events` trong PG;
hai bảng chỉ được tạo khi thực sự chạy harness, không sửa event v1 hoặc worker production.
Audit và count outbox commit cùng transaction. Không tái sử dụng run ID đã đăng ký.

`eligible_ratio` đếm mọi camera × phút UTC đầy đủ trong nominal window, kể cả phút thiếu;
không loại camera lỗi sau khi chạy. Run ngắn chưa có full minute trả null, không trả 100%.
Image replay giữ clock lịch sử nên không dùng wall-clock nominal để giả live camera-minute
coverage; báo event coverage và feature minutes thực tế, live coverage là gate khác.

Latency dùng enqueue time riêng, không lấy captured_at lịch sử làm processing latency.
Clock âm giữ nguyên và làm fail, không clamp về 0. Timestamp PG là thời điểm transaction,
không phải đo chính xác lúc WAL commit; feature latency quan sát revision cuối, chưa phải
first-ready latency. Không có trace forecast/API, vì vậy không suy ra capture-to-forecast.

Ngưỡng trong config hiện **proposed**, `thresholds_confirmed=false`: ghi observed và
`provisional_meets`, nhưng `slo_acceptance=NOT_RUN`. Sau khi chốt ngưỡng trước nghiệm thu,
đổi version/config và đặt confirmed; vi phạm ngưỡng đã chốt làm run FAIL. Thiếu mẫu vẫn
NOT_RUN. `status=PASS` là scoped correctness, không thay thế SLO, GPU/live E2E hoặc soak.
`full_live_acceptance` luôn NOT_RUN trong hai runner hiện tại.

Exit code: 0 = scoped PASS hoặc plan chủ đích; 1 = FAIL; 2 = execute được yêu cầu nhưng
NOT_RUN (ví dụ chưa có GPU). Drain có timeout hữu hạn; timeout vẫn giữ reports và CSV.
Không tự sửa ngưỡng, xóa conflict hoặc kéo dài drain để chuyển FAIL thành PASS.

Bằng chứng local: [baseline acceptance harness](baselines/acceptance-harness-20261209.json).
Nghiệm thu Spark/VPS, CUDA thật, nominal 2 giờ và soak/live vẫn phải chạy riêng và lưu evidence.
