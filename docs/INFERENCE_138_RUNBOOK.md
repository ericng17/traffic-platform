# Inference liên tục cho 138 camera

Trạng thái 2026-12-16: **đã kiểm CUDA/YOLO trên ảnh thật của đủ 138 camera**, chia
69 camera/GPU. A4500 và A4000 dùng cùng detector ID, YOLOv8 fine-tuned và ROI v2.
Trạng thái worker và bản sao lưu mới nhất xem `data/inference/138cam-v2/`.
ROI v2 được người dùng chấp nhận qua tin nhắn “oke lấy roi đó cũng được”. Bản
approved riêng nằm ở `config/cameras/roi-138.approved.json`; cấu hình 28 camera
và các bản nháp/trang duyệt cũ giữ nguyên.

## Vừa crawl vừa inference

```mermaid
flowchart LR
  C[Crawler vẫn chạy] --> B[HF Bucket 144node_hcm_traffic]
  B --> S0[Scanner và GPU worker 0: 69 camera]
  B --> S1[Scanner và GPU worker 1: 69 camera]
  S0 --> D0[Checkpoint SQLite + counts Parquet shard 0]
  S1 --> D1[Checkpoint SQLite + counts Parquet shard 1]
  D0 --> M[Committed output manifests]
  D1 --> M
  M -. Bước tích hợp riêng .-> L[Silver / Gold / Kafka / Spark]
```

Hai shard lấy camera xen kẽ theo đúng thứ tự graph, không trùng camera. Mỗi
worker có scanner nền và hàng đợi SQLite có giới hạn; thread inference giữ model
trên một GPU và đọc batch từ hàng đợi. Không yêu cầu Spark, Kafka hay PostgreSQL
trên máy GPU chỉ để tạo counts từ bucket này.

Scanner quét lại các prefix của **3 giờ gần nhất**, kể cả qua nửa đêm, rồi quét
đối soát toàn bộ thư mục camera theo từng phần. Không chụp danh sách ảnh duy
nhất lúc bắt đầu và không dùng timestamp capture làm cursor loại trừ. Ảnh mới
được thêm khi đang chạy vẫn được nhận; ảnh cũ upload trễ được phát hiện qua
đối soát toàn bộ. Không tự dừng khi queue tạm rỗng vì crawler còn đang chạy.

Chu kỳ nghỉ giữa lượt quét là 60 giây; mỗi lượt xử lý tối đa 2 prefix camera
trong vòng đối soát đầy đủ. Khi hoàn tất một vòng, vòng tiếp theo được hẹn sau
6 giờ. Thời gian listing, backlog và backpressure có thể làm độ trễ cao hơn;
không phải cam kết độ trễ. Smoke test 69 ảnh/GPU đạt khoảng 5,8 ảnh/giây gồm tải
và inference; đây không phải throughput chạy dài. Backlog lịch sử còn lớn nên
chưa xác nhận xử lý gần realtime.

## Tính đúng và resume

Checkpoint lưu object path, Xet hash nguồn, camera, timestamp UTC, trạng thái,
số lần retry và output đã commit. Filename được hiểu theo Asia/Ho_Chi_Minh,
sau đó đổi UTC, giữ cả microsecond. Model giữ nguyên weights, thresholds và
mapping 4 nhóm xe hiện có; policy detector/ROI/cohort được kiểm hash trước chạy.

SDK nhận descriptor có **Xet hash đã lưu**, tải đúng phiên bản đó và tính
SHA-256 thực của ảnh sau tải. Xet hash không bị giả làm SHA-256 JPEG. Nếu cùng
object path đổi nội dung, scanner ghi `SOURCE_OBJECT_CHANGED`, không silently
chạy lại như một ảnh mới. JPEG hỏng có counts null và mã lỗi, không đổi thành 0.
Lỗi tải tạm thời được backoff; hết 5 lần thành error row có provenance. Lỗi GPU
làm batch chưa commit giữ pending; không có fallback CPU hoặc thay policy.

Restart với cùng code/config/runtime và workspace sẽ bỏ qua các ảnh đã commit.
Đổi artifacts/config/runtime trong cùng workspace bị chặn để tránh trộn kết quả.
Mỗi shard chỉ có một owner. Các row hoàn tất được ghi transaction vào SQLite,
export Parquet theo batch và công bố `committed_outputs.json`; chỉ đọc những
part có trong manifest và khớp SHA-256. File attempt/orphan không được tự chọn.

## Chuẩn bị khi có GPU

Máy cần Python 3.12, CUDA phù hợp, thư mục source `traffic-platform`, đúng weights
và config. Chọn profile sau khi kiểm tra GPU thực tế; Blackwell dùng
`gpu-blackwell`, các GPU phù hợp khác dùng `gpu`.

```bash
uv sync --frozen --no-dev --extra gpu
.venv/bin/python -m traffic_platform.bucket_inference preflight --shard-index 0
.venv/bin/python -m traffic_platform.bucket_inference preflight --shard-index 1
```

Preflight chỉ kiểm artifacts và phân shard, không nạp CUDA hoặc tuyên bố đã
listing toàn bucket. Token HF đọc được lấy từ môi trường/login nếu bucket yêu
cầu. Worker không cần token write HF, mật khẩu crawler, DB DSN hoặc key SSH.

**Workspace phải ở volume bền vững**, đủ dung lượng cho SQLite và Parquet. Cache
ảnh chỉ giữ batch đang đọc và được dọn sau decode; SQLite/output tiếp tục lớn
theo số ảnh. Dữ liệu trên disk tạm của pod không chịu được việc provider xóa pod.
Chuyển checkpoint nhất quán và các outputs sang nơi lưu bền vững trước khi
terminate. Run hiện tại có controller trên máy local sao lưu về local và repository HF
riêng tư; xem phần vận hành bên dưới. Chưa xác nhận có volume bền vững ở pod.

Ví dụ hai GPU cùng host, chạy ở hai terminal/session riêng:

```bash
bash scripts/inference/run_bucket_worker.sh 0 0 /PERSISTENT/traffic-138
bash scripts/inference/run_bucket_worker.sh 1 1 /PERSISTENT/traffic-138
```

Nếu hai máy riêng, máy thứ nhất dùng shard 0/device 0; máy thứ hai dùng shard
1/device 0. Workspace của mỗi shard phải được giữ để resume. Không khởi chạy
thêm một bản sao cùng shard ở máy khác với checkpoint khác.

```bash
.venv/bin/python -m traffic_platform.bucket_inference status \\
  --shard-index 0 --workdir /PERSISTENT/traffic-138
.venv/bin/python -m traffic_platform.bucket_inference export \\
  --shard-index 0 --workdir /PERSISTENT/traffic-138
```

Không chạy `export` riêng khi worker cùng shard còn giữ lease; worker tự xuất
kết quả định kỳ khoảng 60 giây. SIGINT/SIGTERM cho worker kết thúc batch và xuất
kết quả trước khi thoát; signal kill cứng có thể phải tính lại batch chưa commit.

## Đầu ra và ranh giới triển khai

Mỗi shard có `checkpoint.sqlite`, `counts/*.parquet`, `committed_outputs.json`,
`detector-runtime.json` và `status.json`. Counts giữ timestamp ảnh gốc, 4 nhóm
`[2-wheel vehicles,bus,car,truck]`, status/error, image SHA, source Xet hash và
detector ID. Chưa aggregate phút hoặc tạo dataset forecast trong worker này.

Đây là luồng inference bucket riêng cho 138 camera. **Chưa tự đưa kết quả vào
Kafka/Spark/lake deployment 28 camera**. Không dùng compose worker-28 để chạy
bucket này hoặc publish metadata 138 vào Kafka live 28. Khi nối downstream,
chỉ nhập các output đã commit, kiểm detector/cohort và tách phạm vi 138; không
glob cả thư mục counts hoặc mặc định dùng weights forecast 28 camera.

Đã kiểm CUDA NMS, checksum nguồn và tỉ lệ ảnh/ROI trên 69 ảnh thật/GPU. Batch
đang dùng là 16, FP32, imgsz 640. Hai GPU cùng detector ID
`efa1dbce4d4282d1bc37e5f39ff4035b0d6f4cda3ca983faec1f2c773ea8246b`.
Đây là kiểm thử vận hành và hình học ROI; chất lượng đếm cần đánh giá riêng.


## Sao lưu local và Hugging Face

Repository riêng tư: https://huggingface.co/datasets/ericng17/traffic-yolov8-138cam-inference

Controller `scripts/inference/runpod_138_ops.py mirror` chạy trên máy local.
Mỗi vòng: lấy snapshot nhất quán bằng SQLite backup API trên từng pod, tải
checkpoint cùng các Parquet được outputs table chọn, kiểm SHA-256, upload lên
HF bằng một commit, tải lại và kiểm checksum. Sau cả hai shard, nghỉ 600 giây.
Khoảng cách giữa hai snapshot thực tế gồm cả thời gian truyền và kiểm tra;
không đảm bảo RPO đúng 10 phút. Lỗi một shard được ghi lại, shard còn lại vẫn
được thử. Worker GPU tiếp tục hoạt động khi controller mất kết nối.

Các file vận hành tại `data/inference/138cam-v2/`:

- `controller.pid`, `controller.log`, `controller-status.json`: PID, tiến trình
  của từng bước và bản sao lưu HF thành công gần nhất.
- `shard-00/`, `shard-01/`: checkpoint, counts và manifest bản sao local.
- `shard-XX/backup-check.json`: checksum snapshot local.
- `shard-XX/hf-backup-check.json`: commit HF và kết quả tải lại kiểm tra.

HF lưu `runs/138cam-v2/shard-00/` và `shard-01/`, mỗi shard có
`snapshot-manifest.json`. `artifacts/` lưu config, approved ROI, lockfile, source
archive và tham chiếu weights đã có trong repository backup gốc, kèm revision
và SHA-256. Weights gốc có SHA
`097a040cb0a61f0d5e6836a890640b63c15b833b43d756261b5a6ad7745c4412`.
Ảnh đầu vào tiếp tục nằm trong bucket, không sao chép lại vào repo counts này.

Controller cần máy local chạy, SSH tới cả hai pod và token HF của ericng17 còn
quyền ghi. Token nằm trên controller, không đưa token ghi lên GPU. Khi máy
local tắt, inference trên GPU vẫn chạy nhưng sao lưu định kỳ tạm ngừng. Đã
cài `traffic138-backup.service` bằng systemd user, tự restart khi lỗi và enabled
trong user session. Sau reboot cần user manager hoạt động. Kiểm PID và heartbeat
trước khi mở controller mới; flock chặn hai controller cùng chạy.

Khởi chạy lại ở terminal hoặc session chạy dài:

```bash
python3 scripts/inference/runpod_138_ops.py mirror
```

Chỉ chạy lệnh sau khi xác nhận controller cũ đã dừng. Để sao lưu thủ công một
shard, dừng controller trước, tránh cùng cập nhật thư mục snapshot:

```bash
python3 scripts/inference/runpod_138_ops.py fetch --shard 0
.venv/bin/python scripts/inference/hf_backup_138.py --shard 0
```

## Khôi phục khi thay pod

1. Giữ pod mới tách biệt, không để hai worker cùng shard chạy đồng thời.
2. Chọn một commit HF đã có `hf-backup-check.json` báo thành công. Tải các file
   của đúng shard ở cùng revision, đọc snapshot-manifest và kiểm tất cả SHA.
   Chỉ chọn các counts part trong `committed_outputs.json`; không glob thư mục.
3. Khôi phục source archive, config, approved ROI và đúng weights theo
   weights-reference ở revision cố định; kiểm SHA model trước khi nạp.
4. Dùng Python 3.12 và `uv sync --frozen --no-dev --extra gpu` với CUDA phù hợp.
   Cùng code/config/runtime phải tạo lại đúng detector ID. Khôi phục checkpoint
   và các part vào workdir của shard. Không xóa identity để bỏ qua lỗi mismatch.
5. Chạy worker với shard index cũ. SQLite snapshot có thể chứa ảnh đã suy luận
   nhưng chưa export; worker sẽ export tiếp. Một số ảnh sau snapshot cuối cần
   suy luận lại, không nhập hai bản của cùng kết quả vào downstream.

Chưa thực hiện diễn tập thay pod hoàn chỉnh. Checksum và SQLite quick_check đã
được kiểm trong mỗi lần backup thành công; đó là phạm vi xác minh hiện tại.


## Dashboard giám sát 138 camera

Mở http://127.0.0.1:8791 trên máy local. Dashboard này đọc hai pod của run 138,
tách khỏi dashboard chiến dịch cũ tại 8790. Không cần nhập token HF vào browser.
Backend lấy snapshot SQLite read-only và trạng thái GPU qua SSH mỗi 30 giây;
UI cập nhật mỗi 10 giây. Có số ảnh ok/error/pending, tốc độ thực đo theo cửa sổ
tối đa 5 phút, VRAM, disk, thời điểm quét nguồn, từng camera và backup HF.
Mất kết nối được hiển thị riêng, không suy ra worker đã dừng. Queue bị giới hạn
100.000 ảnh/GPU nên không hiển thị phần trăm hoặc ETA giả cho toàn bucket.

```bash
systemctl --user status traffic138-dashboard.service traffic138-backup.service
systemctl --user restart traffic138-dashboard.service
journalctl --user -u traffic138-backup.service -n 30
```

Hai unit được enable trong systemd user, chạy độc lập với phiên chat và restart
khi process lỗi. Dashboard và backup nằm trên local, vẫn cần máy local hoạt động;
worker GPU chạy độc lập. Log backup mới nằm trong journal của unit. Snapshot UI
được lưu vào `data/inference/138cam-v2/dashboard-status.json` để kiểm chứng.


## Tối ưu transport 2026-12-17

Hai GPU đã dùng driver tải lô 128/prefetch, YOLO vẫn batch 16 FP32.
Xem [kết quả đo, provenance và rollback](INFERENCE_138_PERFORMANCE.md).

## Khôi phục hai pod ngày 17/12/2026

Hai worker hiện chạy tại `213.173.110.201:35296` (shard 0) và
`213.173.99.24:26481` (shard 1), GPU RTX 2000 Ada 16 GB mỗi pod.
Đây là địa chỉ thay thế hai pod cũ đã dừng, không phải hai shard bổ sung.

Khôi phục từ snapshot local đã kiểm tra checksum: shard 0 có 601.632 ảnh `ok`
(601.440 dòng đã export), shard 1 có 556.048 ảnh `ok` và đã export.
Tổng 1.157.680 ảnh `ok`, trong đó 1.157.488 dòng Parquet; 192 dòng còn lại
được runner export từ SQLite khi khởi động. Số này là mốc snapshot an toàn,
không khẳng định là tổng cuối cùng trên hai pod cũ trước khi tắt.

Dùng nguyên source archive của deployment 16/12, weights, ROI v2 và lockfile;
không tạo lại bundle từ source hiện tại. Torch 2.6.0+cu124, Ultralytics 8.3.253,
FP32, GPU batch 16; driver tải trước batch 128 có API pacing. Job ID, detector ID
và identity checkpoint được giữ nguyên. Đã kiểm tra 16 ảnh cũ mỗi shard: hash ảnh
và cả bốn count đều khớp trên phần cứng mới. Đây là kiểm tra mẫu, không phải
bảo đảm bitwise cho mọi phép toán trên GPU khác. Worker tiếp tục quét ảnh crawl
mới và không tự dừng khi tạm hết queue.

Bằng chứng và các checkpoint hash ban đầu nằm trong
`data/deploy/inference138-runpod-20261217-recovery/recovery-report.json`
và `worker-{0,1}-verified.json`. Dashboard tại http://127.0.0.1:8791 sử dụng
các endpoint trong `scripts/inference/runpod_138_ops.py`.

## Driver cấp ảnh GPU v3 — 18/12/2026

Hai shard hiện chạy `incoming/bucket_prefetch_v3.py`, transport batch 128, hai
thread tải trước và GPU batch 16 FP32. Giữ nguyên checkpoint, model và ROI.
Xem [đo hiệu năng, kiểm tra tính đúng và rollback](INFERENCE_138_GPU_V3.md).
Dùng `scripts/inference/gpu_prefetch_ops.py` để vận hành phiên bản này; helper
rollout v2 từ chối worker v3 đang chạy để tránh tạo owner thứ hai.
