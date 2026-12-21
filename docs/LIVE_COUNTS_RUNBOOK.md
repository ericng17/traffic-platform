# Counts ảnh mới → Silver → Gold phút

**19/12/2026: worker YOLO đã chạy trên RunPod cho ảnh mới nguồn 28.**
Đã kiểm tra counts hợp lệ và phút Spark mới; gate publish/readback và giới hạn nghiệm thu
được ghi riêng trong [báo cáo triển khai](../data/validation/gpu-pool-20261219/REPORT.md).
Không cần train lại model. Luồng 138 nằm ngoài phạm vi triển khai.
VPS tiếp tục chạy crawler, PostgreSQL, Kafka, Spark và lake writer.
Đổi hoặc thêm GPU bằng [GPU pool](GPU_POOL_RUNBOOK.md), giữ nguyên detector/group/offset.
Ngày 20/12 đã kiểm chứng và bind detector mới, bật ba forecast model đọc phút mới;
xem [runbook forecast live](FORECAST_LIVE_RUNBOOK.md). Các mốc trước triển khai dưới đây
được giữ để đối chiếu lịch sử.

## Mốc trước triển khai

Kiểm tra VPS lúc `2026-12-14T18:04:36Z` (01:04 ngày 15/12 giờ Việt Nam):
93.154 `image_records`, 91.603 có Bronze pointer, **0 `image_count_records`**.
Spark, dispatch, API, PostgreSQL, Kafka và crawler đang chạy. Đây là mốc trước triển khai inference,
không phải bằng chứng số counts hiện tại sau khi worker được bật.

Cập nhật 17/12: chưa bật worker GPU nguồn 28, counts live vẫn 0. CPU preflight cả ba forecast
bundle đã đạt kiểm tra artifacts, binding vẫn `WAITING_FOR_GPU_RUNTIME`.
Xem [nghiệm thu CPU/dashboard/restore](LAKE_COMPLETION_RUNBOOK.md).

## Luồng và tính đúng đắn

```text
Crawler 28 camera / 13 giây
  → HF Bucket ảnh + checksum readback
  → API /images → image_records + outbox ảnh (cùng transaction)
  → dispatch → Kafka images
  → YOLO trên GPU + ROI đã pin → outbox counts
  → dispatch → Kafka counts
  → Spark ingest_partition
  → image_count_records + count_events + dirty_minutes (cùng transaction)
  → Spark aggregate cửa sổ phút UTC [t, t+60)
  → minute_features PostgreSQL
  → lake writer → Silver counts + Gold minute_series_v1 + receipts riêng
```

Worker **chỉ enqueue counts**, không ghi trước `image_count_records`: Spark cần tự ghi index và
raw counts cùng transaction để không bỏ qua cập nhật phút. Mỗi kết quả có
`event_id = SHA256(canonical([image_id, detector_id]))`; giữ camera, timestamp UTC và image ID nguồn.

Worker kiểm tra cả durable count index và count outbox trước inference. Offset Kafka chỉ commit sau
transaction outbox thành công. Crash sau ghi outbox/trước commit offset sẽ đọc lại nhưng không tính lại
kết quả đã lưu. Lỗi GPU/mạng làm abort batch, supervisor restart và offset được retry.
Ảnh không decode được/checksum sai được lưu `status=error`, `counts=null`, có mã lỗi; không chuyển thành 0.
Một count error là kết quả có provenance và giữ nguyên khi retry cùng detector ID.

Kết quả hợp lệ lịch sử đã nhập không bị tính lại. Identity runtime mới gồm SHA weights/ROI,
class order, thresholds, mã detector/decode/ROI, phiên bản torch/ultralytics và fp32.
Không gán ID lịch sử `yolov8-counting-097a040c-roi63e87011-v1` cho runtime mới để ép parity.
Việc đưa detector mới vào forecast bundle là bước riêng cần kiểm chứng chính sách phù hợp.

## Chuẩn bị máy GPU

Các lệnh ở phần này chạy **trên máy GPU**, trong một checkout/môi trường dành riêng cho inference.
Không dùng chung virtualenv/cache/tiến trình với job train đang chạy. Cần Python 3.12,
CUDA tương thích và GPU đang có đủ bộ nhớ trống. Số đo pod đã triển khai nằm trong báo cáo GPU pool;
không suy ra throughput cho GPU khác từ cấu hình dưới đây.

Khôi phục artifacts theo phần `restore-artifacts` trong [README.md](../README.md), rồi chạy ở repo root:

```bash
uv sync --frozen --no-dev --extra gpu
.venv/bin/traffic-platform detector-policy-check \
  --config config/detector-28.json --cohort config/cameras/cohort-28.json
```

Blackwell dùng `--extra gpu-blackwell` thay cho `--extra gpu` và phải kiểm tra CUDA wheel tương thích.
Docker target `yolo` hiện chọn extra `gpu`; không mặc định dùng target đó cho Blackwell.
Preflight trên CPU chỉ xác minh artifacts/28 ROI; không chứng minh đã inference GPU.

Weights SHA256: `097a040cb0a61f0d5e6836a890640b63c15b833b43d756261b5a6ad7745c4412`.
ROI SHA256: `63e87011b7c098151c7799f91ac67dfaeadb9ece7035550848345d17fdd7b5e9`.
Class model `[car,motorcycle,bus,truck]` ánh xạ `[2,0,1,3]` sang
`[2-wheel vehicles,bus,car,truck]`.

Kafka/PostgreSQL VPS tiếp tục bind loopback. Tạo key forwarding riêng trên GPU, cấp public key trên VPS
chỉ cho phép mở hai đích `127.0.0.1:29092` và `127.0.0.1:56432`.
Không copy private key SSH của máy cá nhân hoặc token crawler sang GPU.
Xác minh host key VPS qua kênh đã tin cậy trước khi thêm vào `known_hosts`.

```bash
ssh -NT -o BatchMode=yes -o ExitOnForwardFailure=yes \
  -o StrictHostKeyChecking=yes -o ServerAliveInterval=15 -o ServerAliveCountMax=3 \
  -i /PATH/TO/DEDICATED_FORWARDING_KEY -p 6418 \
  -L 127.0.0.1:29092:127.0.0.1:29092 \
  -L 127.0.0.1:56432:127.0.0.1:56432 USER@103.238.234.214
```

Trên VPS, quản trị viên tạo login `traffic_yolo`, đặt password tương tác bằng `psql \password`,
rồi áp dụng [worker-grants.sql](../infra/worker-grants.sql). Worker không cần DDL/migration,
quyền sửa image index hoặc quyền owner database. Schema được platform migrate trước khi khởi động worker.

Copy [.env.worker.example](../.env.worker.example) thành `.secrets/worker.env` trên GPU,
thay password đã URL encode, chmod 600. Cấu hình gồm `DATABASE_URL`, `KAFKA_SERVERS`, `LANE=live`.
**Worker không cần API_TOKEN/crawler access code.** Bucket ảnh public không cần HF write token;
weights và ROI đã được khôi phục/kiểm checksum riêng.

## Chạy liên tục

Máy có systemd: cài [traffic-yolo-tunnel.service](../infra/systemd/traffic-yolo-tunnel.service) và
[traffic-yolo.service](../infra/systemd/traffic-yolo.service) vào `/etc/systemd/system/`.
Checkout ở `/opt/traffic-platform`, env worker ở `/etc/traffic-yolo.env`.
Tạo `/etc/traffic-yolo-tunnel.env` chmod 600 gồm `YOLO_SSH_KEY`, `YOLO_VPS_PORT=6418`,
`YOLO_VPS_TARGET=USER@103.238.234.214`. Các path và SSH account phải khớp máy đã cấp.

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now traffic-yolo.service
sudo journalctl -u traffic-yolo.service -f
```

Nếu máy GPU có Docker + NVIDIA Container Toolkit, giữ tunnel được giám sát trên host rồi dùng:

```bash
docker compose -f infra/compose.worker.yaml config --no-env-resolution --quiet
docker compose -f infra/compose.worker.yaml up -d --build
docker compose -f infra/compose.worker.yaml logs -f --tail=100 worker
```

Chọn **một** cách chạy. Compose host network dành cho Linux, GPU mặc định 0.
Không chạy compose này trên VPS CPU. RunPod không có systemd/Docker thì cần supervisor phù hợp trên
Pod đang chạy; cách triển khai hiện tại dùng supervisor tmux trong GPU pool.

Cấu hình mặc định: batch 16, download workers 4, cache ảnh 512 MiB, ảnh trực tiếp tối đa 5 MiB,
chiều ảnh tối đa 4096 và tổng tối đa 4.194.304 pixels. Cache có pin khi decode,
checksum được kiểm tra cả khi cache hit; derived cache hỏng được tải lại. Một cache chỉ có một owner;
partial file từ process cũ được dọn sau khi lấy exclusive lease.
Systemd/Docker giới hạn RAM 4 GiB và restart khi lỗi; đây là giới hạn tài nguyên,
chưa phải cam kết không OOM hoặc đạt cadence trên mọi GPU.
Service xuất identity vào `/var/lib/traffic-yolo/detector-runtime.json`;
Compose lưu `/data/detector-runtime.json` trong volume worker-data.

Mặc định consumer bắt đầu từ Kafka earliest và tiếp tục offset đã commit, xử lý backlog ảnh mới.
Không xóa checkpoint Spark để bắt đầu inference. Cần theo dõi lag và dung lượng count outbox trong lúc catch up.
Kafka images có retention 7 ngày; nếu ảnh registered đã nằm ngoài retention, phải replay metadata từ
durable index/Bronze vào Kafka và giữ nguyên image ID, không coi Kafka lag 0 là đã xử lý hết ảnh.

## Nghiệm thu live

Chọn một cửa sổ UTC đã kết thúc, biên phút, sau thời điểm worker chạy. Chờ Kafka counts được Spark ingest,
dirty minutes về 0 và chu kỳ lake writer publish receipts (timer hiện khoảng 15 phút).
Lấy runtime report từ **chính worker đang chạy**, xác định detector ID trong file đó.
Chạy checker trên máy quản trị có kết nối PG và checkout code mới; không dùng role ghi counts
cho việc audit. Có thể dùng DB owner có sẵn trong môi trường vận hành, checker chỉ SELECT.

```bash
uv run --env-file .env.audit --frozen traffic-platform live-counts-check \
  --detector-id DETECTOR_ID_FROM_RUNTIME_REPORT \
  --detector-report /PATH/TO/detector-runtime.json \
  --cohort config/cameras/cohort-28.json \
  --start 2026-12-15T02:00:00Z --stop 2026-12-15T02:10:00Z \
  --readback --output data/validation/live-counts/live-check.json
```

Thay cửa sổ ví dụ bằng thời gian thực sau khi worker chạy; không chạy một cửa sổ tương lai.
`.env.audit` không commit; gồm `DATABASE_URL` và `LANE=live`,
`LAKE_BUCKET_URI=hf://buckets/ericng17/traffic-lake-28-public`.
Giới hạn checker: tối đa 6 giờ và 10.000 ảnh registered, reader có row/byte cap;
chia nhỏ cửa sổ nếu chạm giới hạn.

`processing_passed` yêu cầu mọi ảnh registered trong cửa sổ có counts đúng identity,
Spark phút đúng revision/mean/quality, dirty=0, receipts COMMITTED đúng dataset/lane/bucket/revision,
và file Silver/Gold tải lại checksum từ **cache trống** khớp dữ liệu PostgreSQL.
`passed` còn yêu cầu runtime report GPU thật khớp detector/cohort và có ít nhất một count hợp lệ.
Thiếu report, chỉ dùng fixture, chưa readback hoặc không có ảnh đều không PASS; CLI ghi report rồi exit 2.

Đây là gate **xử lý các ảnh đã registered**, không thay thế gate coverage chụp của 28 camera:
report luôn liệt kê camera thiếu, số ảnh error/ok. Camera không trả JPEG không tạo một count 0.
Dùng acceptance harness/crawler ledger riêng để đánh giá số slot dự kiến với cadence 13 giây,
coverage, latency, backlog và camera lỗi. Không kết luận đã xử lý toàn bộ 93 nghìn ảnh backlog
chỉ từ một cửa sổ mới 10 phút PASS.

Để ưu tiên một mẫu live khi backlog lớn, CLI worker có `--start-at UTC --group-suffix NAME`:
timestamp chỉ áp dụng với partition **chưa có committed offset** của group đó, offset cũ vẫn resume.
`--once`/`--max-batches` giới hạn lượt đọc; group thử nghiệm cần cache riêng và không chạy chồng
với service cùng scope. Mốc này là timestamp record Kafka, không đảm bảo bao trùm mọi captured_at;
checker sẽ báo thiếu image ID nếu metadata đến muộn. Phần ảnh cũ chưa counted phải tiếp tục catch up/replay.

## Bằng chứng và trạng thái

Kiểm thử: **55 passed, 1 skipped** trong
`data/validation/live-counts-20261215/tests.xml`. Có PostgreSQL 17 test riêng, không ghi production.
Test fixture 28 camera xác minh retry, transaction rollback, late correction và fresh remote corruption.
Aggregate Spark trong test laptop dùng golden rows; test Spark thật bị skip theo cấu hình VPS/CI.
Backend file dùng cho test readback, không thay cho nghiệm thu HF/GPU thật.

Source probe thật đã lấy một metadata mới trên VPS và đọc ảnh public từ HF không dùng token:
`f8d7cf1098a567eec0f2b1916db9d6d7893d209f0d4a509d7b26aea451cb59d6`,
timestamp `2026-12-14T18:43:29.955800Z`, ảnh 512×288, checksum/decode PASS.
Phép thử chỉ tải và xác minh ảnh, không gọi GPU hoặc ghi counts.

[Baseline](baselines/live-counts-20261215.json) giữ rõ `live_gpu_acceptance=NOT_RUN`.
Chưa có inference runtime mới, chưa triển khai worker GPU, chưa chuyển forecast hoặc bật retention.
