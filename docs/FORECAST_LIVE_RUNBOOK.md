# Forecast live nguồn 28 camera

Đã deploy và nghiệm thu trên VPS ngày 20/12/2026. STGCN, DCRNN và Graph WaveNet
đọc dữ liệu phút mới, xuất 60 horizon cho cả 28 camera và phục vụ qua API/UI.
Giữ nguyên checkpoint đã train. Bằng chứng máy đọc nằm trong
[baseline](baselines/forecast-live-20261220.json) và
[báo cáo](../data/validation/live-forecast-20261220/REPORT.md).

## Luồng đang chạy

```text
Crawler 13 giây → HF ảnh + index PostgreSQL → Kafka images
  → một GPU YOLO → outbox counts → Kafka counts → Spark phút UTC
  → minute_features PostgreSQL → forecast CPU → forecasts PostgreSQL → API/UI
                           ↘ lake writer → Silver/Gold HF + receipts
```

Forecast đọc bản dữ liệu phút nóng do Spark ghi, tránh chờ chu kỳ publish HF.
Gold trên HF là bản snapshot bền vững có revision/receipt. Không có inference
mới trong HTTP request: giao diện chọn camera và horizon từ kết quả đã tính
chung cho cả graph. Spark tiếp tục aggregate; ba model dự báo chạy tuần tự trong
một process CPU, một thread, để giới hạn tài nguyên VPS 2 vCPU / 4 GiB.

Các image hiện tại:

- `traffic-platform-forecast:live-28-20261220`, giới hạn RAM 768 MiB.
- `traffic-platform-api:live-forecast-20261220`.
- Bundles: `/opt/traffic-platform/artifacts/live-28-20261220/{stgcn,dcrnn,graphwavenet}`.

## Kiểm chứng trước khi bind

Detector mới được so với 112 ảnh lịch sử, lấy hai ảnh đầu và hai ảnh cuối còn
hợp lệ của từng camera trong inventory đã COMMITTED. 112/112 khớp tuyệt đối cả
bốn counts và saturation, đủ 28 camera. Weights, ROI, confidence, class mapping,
image size, NMS và FP32 được đối chiếu với policy đã pin.

Preprocessing tái hiện đủ 39.650 phút × 28 camera từ dataset đã kiểm checksum:
sai lệch chuẩn hóa lớn nhất khoảng `9.54e-7`; observed mask và missing age khớp.
Không fit lại scaler hoặc seasonal/Kalman parameters bằng dữ liệu live.

Bundle mới giữ nguyên model weights và graph, có model ID mới, detector ID mới
và các file chứng cứ được tính checksum trong manifest. Bundle lịch sử giữ nguyên.
Khoảng trống từ bootstrap lịch sử đến mốc live chỉ dùng causal decay và seasonal
fallback đã học; không gán dữ liệu tổng hợp thành quan sát thật.

```bash
python3 scripts/ops/gpu_pool.py verify-detector gpu-02 \
  --samples data/validation/live-forecast-20261220/samples.json --local-hf-auth
```

Lệnh kiểm chứng dùng token HF hiện có chỉ trong environment của child đọc ảnh
private, không lưu token trên pod, không publish counts và không đổi Kafka offset.

Tạo candidate từ checkpoint bằng `export-bundle`, rồi bind bằng:

```bash
.venv/bin/python -m traffic_platform.forecast_binding \
  --source PATH_TO_EXPORTED_HISTORICAL_BUNDLE \
  --output EMPTY_NEW_BUNDLE_DIRECTORY \
  --dataset artifacts/datasets/yolov8-28cam-1min-v1 \
  --runtime data/deploy/gpu28/gpu-02-runtime.json \
  --compatibility data/deploy/gpu28/gpu-02-compatibility.json \
  --live-start UTC_BOUNDARY_BEFORE_NEW_OBSERVATIONS
```

Không sửa detector ID trực tiếp trong bundle cũ. Không cần rebind khi đổi GPU
nếu runtime/policy vẫn đúng detector ID đã pin.

## Triển khai và khởi động lại

Script dưới chạy từ repo trên máy quản trị có SSH vào VPS; `--control-path` có
thể trỏ phiên SSH master đang mở. Script gửi source và bundles đã kiểm checksum,
build từ image đang chạy, kiểm real bundles trên CPU rồi recreate forecast/API.
Giữ các Compose overlay hiện hữu; rollback metadata được lưu trên VPS.

```bash
python3 scripts/ops/deploy_live_forecast.py \
  --control-path /tmp/traffic-gpu28-vps.sock
```

Sau reboot Docker tự bật lại container theo restart policy. Dùng `docker restart
traffic-platform-forecast-1` nếu chỉ cần khởi động lại process; state nằm trong
PostgreSQL. Không xóa `forecast_state`, Spark checkpoint hoặc consumer group.
Khi dùng Compose, thêm `infra/compose.forecast-live.yaml` sau các overlay đang
vận hành. Chạy Compose base riêng có thể chọn lại image/bundle lịch sử.

```bash
docker logs --tail 30 traffic-platform-forecast-1
docker inspect --format '{{.State.Status}}' traffic-platform-forecast-1
```

## GPU thuê và gián đoạn dài

GPU hiện tại: pod `u2kfa11ukrwvu4`, SSH `213.173.102.150:27022`,
RTX 2000 Ada 16 GiB. Worker `gpu-02`, batch 32, 8 luồng tải, cache ảnh 512 MiB.
Xem [GPU pool](GPU_POOL_RUNBOOK.md) để đổi hoặc thêm worker.

Sau khoảng gián đoạn dài, người dùng yêu cầu ưu tiên realtime. Đã tạo generation
`hcm28-live-production-v2` với cutoff `2026-12-20T07:35:08.295424Z`.
Group v1 và offset của nó giữ nguyên; 91.459 ảnh registered chưa có count trước
cutoff được ghi nhận cho backfill riêng, không xóa ảnh/index.
Đây là cutover có chủ đích; các lần đổi GPU tiếp theo tiếp tục v2 và cutoff này.
Không tạo group mới cho mỗi lần restart hoặc đổi máy thông thường.

Supervisor kiểm tra SSH master mỗi 15 giây ngay khi worker còn sống, tự mở lại
tunnel đã mất và xử lý stale control socket. Worker vẫn commit offset sau khi
outbox counts đã lưu bền vững. Tính phí RunPod và lệnh Stop pod xem runbook GPU.

## Đọc UI và nghiệm thu

Mở `http://127.0.0.1:28000/dashboard` qua SSH tunnel. UI lấy deployment mới nhất
theo model kind; browser đang giữ STGCN cũ tự chuyển sang STGCN live. Kết quả lịch
sử vẫn giữ trong database. Cờ stale tiếp tục dùng ngưỡng origin age 180 giây.

Preview dùng streaming HF để không phụ thuộc cached directory listing của ảnh
mới. Khi người xem đổi model/camera nhanh, API có thể trả 503 do hai slot tải ảnh
đang bận. UI retry tối đa ba lần theo `Retry-After`, vẫn hủy khi đổi lựa chọn và
giữ timeout 25 giây; không tăng số slot hoặc bỏ checksum để né lỗi.

Đã kiểm thử browser desktop/mobile, ba model, chuyển từ deployment cũ, ảnh JPEG
thật và retry 503. Đã restart forecast rồi quan sát cả ba origin tăng từ 14:41
lên 14:42 ngày 20/12. Replay trên VPS từ tensor đã archive khớp kết quả API,
sai lệch lớn nhất 0, SHA input khớp cho cả ba model.

Cửa sổ ảnh mới `[07:37,07:38) UTC` sau chuyển GPU: 103 ảnh, 103 counts hợp lệ,
26 camera-phút; identity, Spark aggregate và Silver/Gold HF readback đều PASS.
Gate này áp dụng cho ảnh đã registered; không thay thế coverage toàn bộ slot.

Giới hạn còn lại: một số camera thiếu ảnh, và cửa sổ 60 phút sau gián đoạn chứa
nhiều seasonal fallback. UI tiếp tục cảnh báo input degraded. Việc luồng live
chạy đúng không khẳng định độ chính xác ngoài thực tế, coverage dài hạn hay đã
backfill 91.459 ảnh tồn. Đại lượng dự báo là mean số xe hiện diện trong ROI/phút.
