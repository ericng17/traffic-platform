# GPU thuê cho nguồn 28 camera

Pool xử lý ảnh mới của cohort 28, cadence 13 giây. Luồng 138 camera vận hành riêng.
Ngày 19/12/2026 đã triển khai một worker trên RunPod RTX 2000 Ada 16 GiB.
Xem bằng chứng và giới hạn trong [báo cáo triển khai](../data/validation/gpu-pool-20261219/REPORT.md).

## Một GPU trước, đo trước khi tăng

Ở tải tối đa, 28 camera tạo khoảng 2,15 ảnh/giây. Batch 16 ảnh trên pod đã đo khoảng
5–7,3 giây sau warmup; inference GPU khoảng 0,15 giây. Network tải ảnh và giao dịch
PostgreSQL chiếm phần lớn thời gian. Số đo này chưa thay thế soak test đủ tải.
Tăng worker khi lag tăng liên tục; cùng kiểm tra crawler, uploader và độ trễ Spark.

```text
Ảnh mới → HF Bucket → image_records/outbox VPS → Kafka images (12 partitions)
                                          ↓
                  GPU workers chung group, mỗi worker client ID riêng
                                          ↓
                    outbox counts VPS → Kafka counts → Spark
                                          ↓
                      Silver counts / Gold minute_series_v1 trên HF
```

Pod giữ runtime, weights, cache ảnh tối đa 512 MiB/worker và log xoay tối đa khoảng
15 MiB/worker. Count/outbox/checkpoint vận chuyển nằm trên VPS; ảnh nằm trên HF.
Không mirror dataset về máy cá nhân. Cache HF Xet được giới hạn riêng.
Đây là giới hạn cache/log, chưa phải cgroup giới hạn toàn bộ RAM hoặc đĩa của pod.

## Cài lần đầu

Chạy từ repo trên máy quản trị có SSH key đã thêm vào RunPod. Pod cần Python 3.12,
GPU/CUDA tương thích, `uv`, `tmux`, SSH và ít nhất 8 GiB trống lúc provision.

```bash
python3 scripts/ops/gpu_pool.py init
```

Sửa `data/deploy/gpu28/pool.json` theo endpoint hiện tại. File mẫu là
`config/gpu-pool.example.json`; config đang hoạt động và secrets không commit.
`init` từ chối ghi đè config đã tồn tại.

```bash
python3 scripts/ops/gpu_pool.py probe gpu-01
python3 scripts/ops/gpu_pool.py prepare gpu-01
python3 scripts/ops/gpu_pool.py connect gpu-01
python3 scripts/ops/gpu_pool.py start gpu-01 --start-at now
python3 scripts/ops/gpu_pool.py status gpu-01
python3 scripts/ops/gpu_pool.py logs gpu-01
```

`prepare` gửi source và artifacts đã kiểm checksum, cài dependencies từ `uv.lock`
với extra `gpu-blackwell` (torch CUDA 12.8, dùng được trên pod Ada đã kiểm tra).
Runtime đầu tiên pin detector ID. Worker có runtime khác bị từ chối.
File báo cáo tại `data/deploy/gpu28/gpu-01-runtime.json`.

`connect` hỏi mật khẩu SSH VPS, tạo role PostgreSQL riêng và cấp key forwarding
do pod tự tạo, chỉ tới hai cổng loopback Kafka/PostgreSQL. Không copy private key
của máy quản trị sang pod. Password VPS không lưu vào cấu hình.
Secrets worker ở `.secrets/gpu28-worker.env`, mode 600.

Mốc `--start-at now` chỉ đặt **một lần** cho cả pool. Kafka bootstrap timestamp chỉ
áp dụng khi partition chưa có offset; bộ lọc `--captured-after` đồng thời loại ảnh
chụp trước mốc dù metadata tới muộn. Ảnh bị lọc không tạo count lỗi hoặc count 0;
log có `filtered_before_start`, ảnh/index vẫn giữ cho backfill riêng.
Pool này không backfill lịch sử trước mốc đã chọn. Sau khi có offset, restart và
đổi GPU luôn tiếp tục offset cũ. Không thay group hoặc cutoff để đổi máy.

Supervisor chạy trong tmux, drain xong batch khi nhận yêu cầu và restart child khi
lỗi. Nếu mất cả pod hoặc pod reboot, dùng `start` từ máy quản trị sau khi pod sẵn sàng.
Chưa có cơ chế tự thuê hoặc tự khởi động lại pod qua nhà cung cấp.

## Đổi GPU thuê

```bash
python3 scripts/ops/gpu_pool.py add gpu-02 --host NEW_HOST --port NEW_PORT --pod-id NEW_POD_ID
python3 scripts/ops/gpu_pool.py prepare gpu-02
python3 scripts/ops/gpu_pool.py connect gpu-02
python3 scripts/ops/gpu_pool.py switch gpu-01 gpu-02
python3 scripts/ops/gpu_pool.py status gpu-02
```

Lệnh switch drain máy cũ rồi đợi máy mới xử lý batch. Nếu máy mới không hoạt động,
controller thử khởi động lại máy cũ. Nếu máy cũ đã mất kết nối, start máy mới sau
khi kiểm tra máy cũ dừng; consumer group vẫn chia partition, dedup giữ count identity.
Chưa diễn tập chuyển giữa hai GPU thật; rollback lỗi được kiểm thử bằng mocks.

Chỉ Stop pod cũ trên RunPod sau khi xác nhận máy mới hoạt động. Lệnh `switch`
không Stop pod cũ tại nhà cung cấp.

## Thêm hoặc giảm worker

Sau add/prepare/connect, chạy `start gpu-02` để hai worker cùng xử lý. Không đổi
group suffix hoặc detector ID. Kafka tự chia partition; topic hiện có 12 partitions,
nên thêm quá 12 consumers không tăng song song cho topic này. Mỗi worker có cache,
worker ID và log riêng. Nhiều GPU trên một host dùng cùng host/port và `--gpu` khác nhau.

```bash
python3 scripts/ops/gpu_pool.py start gpu-02
python3 scripts/ops/gpu_pool.py drain gpu-02
```

`drain` kết thúc batch, commit offset sau outbox rồi dừng worker. Mất máy đột ngột
có thể replay batch; count/outbox idempotent. Kafka images retention hiện 7 ngày;
ngừng lâu hơn cần replay metadata từ index/Bronze, không chỉ start worker.

## Kiểm soát thời gian thuê

```bash
python3 scripts/ops/gpu_pool.py start gpu-01 --max-run-seconds 3600
```

Giới hạn này **chỉ dừng process worker**, pod vẫn được tính phí. Để chạy liên tục,
drain rồi start với `--max-run-seconds 0`.

```bash
python3 scripts/ops/gpu_pool.py release gpu-01 --stop-pod
```

`release --stop-pod` yêu cầu `RUNPOD_API_KEY` trong môi trường quản trị và pod ID
đã đăng ký; drain trước khi yêu cầu RunPod Stop. API stop đã kiểm thử bằng mock,
chưa thực hiện Stop pod đang phục vụ. Theo [RunPod](https://docs.runpod.io/pods/manage-pods),
Stop giải phóng GPU nhưng volume disk vẫn tính phí; không tương đương Terminate.

## Nghiệm thu và forecast

Kiểm tra heartbeat, restarts, batch timing và Kafka lag. Đối soát một cửa sổ UTC
đã kết thúc bằng `live-counts-check --readback` theo [runbook counts](LIVE_COUNTS_RUNBOOK.md).
Lag 0 không chứng minh coverage đủ 28 camera hoặc mọi ảnh đã có count trong Spark.
Camera không có JPEG hợp lệ vẫn phải báo thiếu riêng, không điền count 0.

Ngày 20/12 đã kiểm chứng/bind detector và bật ba model forecast live; xem
[runbook forecast](FORECAST_LIVE_RUNBOOK.md). Ngày 21/12, sau khi GPU cũ hết tiền,
worker `gpu-03` đã chạy trên pod mới, batch 32 / download workers 8. Người vận hành
ưu tiên ảnh realtime sau gián đoạn nên lần này dùng generation v3, cutoff
`2026-12-21T11:32:48.743899+00:00`. Group v1/v2 và ảnh/index cũ giữ cho backfill,
không phải đã được xử lý hết. Đổi GPU thông thường từ đây tiếp tục group v3,
không tạo cutoff mới. Xem [báo cáo restart và bottleneck](GPU28_RESTART_BOTTLENECK_20261221.md).
Supervisor nay tự kiểm tra/mở lại tunnel cả khi child worker chưa thoát.

`status` có `last_progress.phase` và `last_progress_at`: `consume` là đang lấy/chờ
message, `dedup_read` là đọc PostgreSQL, `download_decode` là tải/kiểm/decode ảnh,
`inference` là chạy detector, `enqueue_counts` là lưu outbox, `kafka_commit` là commit
offset. Heartbeat mới nhưng bước tải ảnh cũ nhiều phút vẫn là worker có thể đang
chậm; không dùng heartbeat một mình để kết luận xử lý tốt. Thời gian `seconds` của
batch không gồm consume; hai timing được ghi riêng. Trang `/ops/gpu/` hiển thị bước
hiện tại và thời gian kể từ báo cáo bước đó.
