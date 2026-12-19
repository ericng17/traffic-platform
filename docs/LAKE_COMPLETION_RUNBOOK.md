# Nghiệm thu hệ thống 28 camera — 17/12/2026

Cập nhật 18/12: [ba gap backup/retention/coverage](LAKE_GAPS_RUNBOOK.md).
Retirement đã bật trên VPS; coverage có policy được chấp thuận. Số liệu bên dưới thuộc đợt 17/12.

Phạm vi đợt này là CPU, data lake, dashboard và phục hồi vận hành. Không truy cập,
restart hoặc cài đặt trên hai GPU đang inference nguồn 138 camera. Nguồn 138 được giữ riêng.
Trạng thái và số liệu cuối đợt ở [DATA_LAKE_PROGRESS.md](DATA_LAKE_PROGRESS.md),
receipt/checksum bằng chứng ở [baseline](baselines/lake-completion-20261217.json).

## Dashboard dự báo

Cập nhật UI ngày 19/12/2026. Giao diện có tìm camera theo tên hoặc ID, danh sách
hiển thị thêm theo nhu cầu, mốc 15/30/60 phút, lịch sử 1/2/6 giờ và bộ lọc phương tiện.
Biểu đồ hỗ trợ xem từng điểm bằng con trỏ hoặc phím mũi tên. Bên cạnh biểu đồ có
cơ cấu bốn nhóm xe, chất lượng đầu vào và tuổi dữ liệu. Dải màu phía dưới biểu diễn
phút đủ điều kiện, chất lượng thấp và thiếu quan sát. Cảnh báo phân biệt dữ liệu lịch sử,
đang chờ forecast và lỗi cập nhật.

Đã kiểm tra UI trên desktop/mobile và 144 camera giả lập với 22 trường hợp,
bao gồm tìm kiếm, xem thêm camera, đổi model, đổi history, dữ liệu bằng 0, thiếu,
cũ, HTTP 503 và HTTP 401. API production vẫn giới hạn cohort 28 camera đã pin.
Việc mở rộng backend/model sang cohort khác cần được triển khai và nghiệm thu riêng.
Triển khai UI dùng `infra/compose.forecast-ui.yaml` và `infra/Dockerfile.forecast-ui`,
kế thừa image API đang chạy. Bản triển khai ngày 19/12 đã kiểm tra API ready,
hash ba asset và response dashboard với 28 camera cùng STGCN/DCRNN lịch sử.

Ảnh xem trước được lấy cho camera đang chọn. Chế độ **Cùng phút** chọn ảnh cuối
trong cửa sổ `[minute_end-60, minute_end)` của quan sát gần nhất, hoặc mốc forecast
khi chưa có observation. Chế độ **Mới nhất** lấy ảnh gần nhất trong index và ghi rõ
khi thời điểm khác với dự báo đang xem. Mỗi ảnh hiển thị thời gian chụp UTC+7.
Nếu thiếu ảnh trong phút đó, UI báo thiếu và cho phép người xem chuyển chế độ.

API đọc index ảnh live cùng lane và các inventory lịch sử COMMITTED, kiểm checksum
bytes rồi tạo JPEG thumbnail tối đa 640×360. Ảnh phóng to chỉ tải khi người dùng mở,
tối đa 1920×1080. Token chỉ đi qua header Authorization. Cache phía API giới hạn
16 MiB/128 biến thể và 10 phút, tối đa hai lượt xử lý ảnh đồng thời. Browser giữ
tối đa tám blob URL, thu hồi khi đăng xuất. Ảnh embedded Parquet đọc theo row group
qua range requests, kiểm ngân sách cột 48 MiB và bytes ảnh 5 MiB.

Đã kiểm chứng thumbnail và ảnh lớn từ HF thật cho cả mốc lịch sử lẫn ảnh mới nhất,
12 kiểm thử Python với PostgreSQL riêng và 29 kiểm tra browser gồm preview,
phóng to, đổi thời điểm, ảnh thiếu, tải lại và xóa ảnh khi hết phiên.

Trên **máy cá nhân**, mở tunnel tới VPS:

```bash
ssh -N -p 6418 -L 28000:127.0.0.1:28000 root@103.238.234.214
```

Giữ terminal này chạy, mở `http://127.0.0.1:28000/dashboard` trên trình duyệt máy cá nhân.
Dùng **API_TOKEN của platform** trong `/opt/traffic-platform/.env` trên VPS.
Đó là giá trị do người vận hành đặt, không phải token HF hay mã truy cập gallery crawler.
Không đưa token vào URL. Giao diện giữ token trong bộ nhớ của tab; đăng xuất xóa token và dữ liệu hiển thị.

Chọn camera, model, tổng xe hoặc từng lớp, và horizon 15/30/60 phút. Biểu đồ dùng thời gian thật
của quan sát/dự báo; bảng phía dưới cho phép đối chiếu từng điểm. `null` là thiếu quan sát,
còn `[0,0,0,0]` là một quan sát có số xe bằng 0. Quality hiển thị số phút quan sát được,
số phút thiếu và số phút đủ điều kiện. Chỉ ghép lịch sử cùng camera, lane và detector với forecast.

Hiện có forecast **lịch sử** STGCN/DCRNN, origin `2026-11-30T04:51:00Z`.
Cảnh báo dữ liệu cũ trên màn hình là đúng. Chưa có forecast live; Graph WaveNet chưa có forecast
production để chọn dù artifact đã qua preflight. Lịch sử hiển thị lấy từ bảng nóng
`minute_features` PostgreSQL, tối đa 360 phút; chưa phải màn hình duyệt toàn bộ Gold lạnh.

Đã kiểm tra bằng browser thật: 28 camera, hai model, biểu đồ/bộ lọc, desktop/mobile,
không tràn ngang, logout và HTTP 401 khi gọi data endpoint không có token.
Xem [desktop](../data/validation/lake-completion-20261216/dashboard-desktop.png),
[mobile](../data/validation/lake-completion-20261216/dashboard-mobile.png).

## Kiểm tra vận hành hằng ngày

Chạy trên VPS:

```bash
df -h /
docker stats --no-stream
systemctl status traffic-lake-monitor.timer traffic-lake.timer traffic-backup.timer --no-pager
cat /var/lib/traffic-lake-monitor/latest.json
python3 /opt/traffic-platform/scripts/ops/lake_monitor.py --summary
journalctl -u traffic-backup.service -n 20 --no-pager
```

Monitor lấy mẫu mỗi 5 phút, giữ JSONL tối đa khoảng 8 ngày, không chạy inference.
`PASS` soak cần đủ 24 giờ mẫu liên tục, khoảng cách mẫu không quá 900 giây,
không có cảnh báo critical và không có dòng hỏng trong dữ liệu đọc.
`COLLECTING` nghĩa là chưa đủ thời gian; không dùng số lượng service running thay cho nghiệm thu.
Maintenance của backup được ghi riêng vì cold backup có dừng writers/crawler.
Soak này kiểm tra hạ tầng, không thay thế coverage camera hay nghiệm thu GPU.

Chú ý các cảnh báo `CRITICAL_DISK_FREE_BELOW_1_GIB`, `WARN_BACKUP_CAPACITY_HEADROOM`,
`CRITICAL_BACKUP_FAILED`, `CRITICAL_CRAWLER_STALE`, `WARN_QUARANTINED_IMAGES`.
Pending nhỏ trong một vài chu kỳ là bình thường; backlog tăng kéo dài cần xử lý.
Monitor hiện đánh dấu inference `WAITING_FOR_GPU` theo phạm vi đợt nghiệm thu này.

## Coverage và ảnh quarantine

Module [crawler_audit.py](../src/traffic_platform/crawler_audit.py) đọc ledger SQLite bằng
read-only transaction. Mẫu số gồm **toàn bộ slot 13 giây × 28 camera**, kể cả downtime/slot chưa ghi;
tách ảnh lưu được, ACK, unchanged, fetch error và missed. P95 latency đo từ slot đến upload/ACK,
không phải thời gian GPU. Không tự loại camera lỗi ra khỏi mẫu số.

Ví dụ trong container crawler đã chứa module mới, hoặc trên bản sao ledger nhất quán:

```bash
python -m traffic_platform.crawler_audit \
  --spool /data/spool \
  --start 2026-12-15T14:40:33Z --stop 2026-12-16T14:40:33Z \
  --output /tmp/coverage.json
```

Thời gian phải nằm trong ledger còn giữ. Không truyền `--min-capture-coverage` khi chưa chốt SLO;
kết quả sẽ là `NOT_EVALUATED`, dù đã đo đủ 24 giờ.
Số liệu đợt này: coverage ảnh lưu được 91,66%, p95 slot→ACK 37,643 giây;
camera `58747923b807da0011e33cf5` không trả ảnh hợp lệ trong cửa sổ đo.
Cần kiểm tra nguồn camera/URL; không đổi roster hoặc điền 0 để làm đẹp coverage.

Module [crawler_repair.py](../src/traffic_platform/crawler_repair.py) mặc định dry-run;
`--apply` xử lý tối đa 32 ảnh/lượt. Nó kiểm SHA local, upload/readback lại, gửi metadata cùng ID,
chỉ chuyển ledger sang accepted sau ACK bền vững. 13 ảnh `HTTP_422` đã được phục hồi theo luồng này.
Không sửa state bằng SQL để bỏ qua checksum. Module mới có trên source VPS và đã chạy cho đợt sửa;
container crawler hiện hữu không được rebuild chỉ để thêm CLI audit/repair.

## Dung lượng và backup

Đợt 17/12 giữ `LAKE_RETENTION_APPLY=0`; từ 18/12 đã bật apply sau nghiệm thu theo runbook mới.
Không dùng retention để xóa pending ảnh hoặc raw counts chưa đủ receipt chỉ nhằm lấy chỗ.
Đợt này chỉ thu hồi build cache đã đối chiếu bản sao/checksum và bản publish COMMITTED,
cache HF có thể tải lại, và ciphertext local cũ đã có receipt. Không xóa database/Kafka/checkpoint.

`config/backup-hf.json` giữ **một ciphertext COMMITTED local**, không xóa pending.
Mọi phiên bản backup trên HF vẫn giữ nguyên. Giữ thêm receipt, khóa giải mã và ciphertext đã nghiệm thu
ở máy người vận hành; private age identity không nằm trên VPS hay HF public.

Trước capture mới, yêu cầu free ít nhất giá trị lớn nhất của:

- `min_free_bytes` (hiện 1 GiB).
- `3 × ciphertext_lần_trước + 512 MiB`.
- `2 × source_bytes_đã_đo + files × 4096 + 513 MiB`.

Guard dump/copy/seal/readback vẫn kiểm tra riêng. Mức dự phòng là ước lượng từ lần trước,
không bảo đảm mọi tăng trưởng đều vừa đĩa. Khi cảnh báo capacity xuất hiện trở lại,
cần tăng dung lượng VPS hoặc nghiệm thu chính sách retention phù hợp trước khi bật xóa nóng.
Không hạ ngưỡng dự phòng để ép backup chạy.

Lake job hiện dùng cache HF riêng trong tmpfs `/tmp/hf-lake` 128 MiB,
chunk cache tắt, shard cache soft limit 64 MiB; cache mất khi container `--rm` kết thúc.
Tmpfs dùng RAM và tính trong giới hạn 512 MiB của lake container. Pending staging vẫn nằm trên `/data`.
Đây là giới hạn dung lượng cache, không phải cam kết không OOM; xem tài nguyên thực tế của job.

Backup lấy Kafka offsets bằng helper container riêng, giới hạn 384 MiB và heap 96 MiB,
không tạo thêm JVM bên trong broker. Dispatcher dùng lại producer qua các vòng polling.
Kafka hiện heap tối đa 512 MiB/cgroup 1 GiB, health probe dùng
[ApiVersions v0](https://kafka.apache.org/protocol.html) thay cho Java CLI mỗi 10 giây.
Không reset topic hoặc thay retention offsets. Đây là kết quả sửa vận hành, vẫn cần soak dài hạn.

## Tái chạy DuckDB và restore drill

Trên máy operator có môi trường `--extra query`, đọc lại đúng snapshot lịch sử đã pin:

```bash
PYTHONPATH=src .venv/bin/python scripts/ops/verify_hf_query.py \
  --catalog data/validation/lake-completion-20261216/query-catalog.json \
  --output /tmp/duckdb-hf-cold.json
```

Lệnh tạo cache mới, đọc HF public không token, kiểm checksum từng file trong file list COMMITTED;
không glob bucket. Oracle: 2.544.857 Silver counts, 729.716 Gold camera-phút, đúng 28 camera.
Catalog này là bản đóng băng để tái lập đợt nghiệm thu; truy vấn head mới dùng CLI query trong
[DATA_LAKE_RUNBOOK.md](DATA_LAKE_RUNBOOK.md). Không cần cài DuckDB vào API container.

Restore đầy đủ theo [BACKUP_RUNBOOK.md](BACKUP_RUNBOOK.md) trước. Sau khi fetch/extract đã verified,
chạy plan rồi mới execute trên máy operator có Docker và SSH control socket đã kết nối VPS:

```bash
PYTHONPATH=src .venv/bin/python scripts/ops/spark_restore_drill.py \
  --source data/recovery/backup-hf-20261213/restored \
  --work /tmp/traffic-restore-drill \
  --socket /tmp/traffic-cover-ssh --output /tmp/spark-restore-proof.json
```

Thêm `--execute` để chạy. Script tạo PostgreSQL/Kafka clone riêng, cần các cổng local
57440/39092 trống, dùng reverse SSH forwarding; Spark CPU chạy trong container riêng trên VPS.
Không dùng broker production hoặc GPU. Cần đủ dung lượng local cho clone và RAM VPS trống cho Spark 1 GiB.
Synthetic counts chỉ ở clone; script dọn clone volumes khi kết thúc.

Đợt đã chạy dùng backup `77104a3962ed462a9df1181edd9c731d` ngày 13/12:
27 bảng PostgreSQL và 48 partition offsets khớp; Spark giữ nguyên query ID sau restore
và replay. 84 test counts cho 28 phút, không nhân đôi, không còn dirty minutes.
Đây là bằng chứng restore/checkpoint thật của **backup đó**, không phải tuyên bố đã full-restore
mọi backup mới hoặc đã inference ảnh thật.

## Chuẩn bị model khi chưa có GPU

CPU preflight xác minh cả STGCN, DCRNN, Graph WaveNet: hashes bundle/source/weights/ROI,
node/class order, graph, scaler, bootstrap. Ví dụ:

```bash
PYTHONPATH=src .venv/bin/python -m traffic_platform.forecast_readiness \
  --bundle artifacts/graphwavenet-28 --output /tmp/graphwavenet-readiness.json
```

Không có runtime report thì kết quả binding là `WAITING_FOR_GPU_RUNTIME`.
Artifact PASS không chứng minh GPU inference hoặc detector parity. Khi được cấp GPU riêng,
làm tiếp [LIVE_COUNTS_RUNBOOK.md](LIVE_COUNTS_RUNBOOK.md), đối soát ảnh→counts→Silver→Gold,
rồi xác minh detector/preprocessing tương thích trước khi phát forecast phút mới.
Không đổi detector ID của bundle lịch sử chỉ để bỏ qua kiểm tra.

## Triển khai lại và rollback

VPS hiện ở `/opt/traffic-platform`. API/dispatch dùng image overlay nhỏ, các dịch vụ khác giữ image cũ.
Để dựng từ clone mới, khôi phục artifacts và build `traffic-platform-core:0.1.0` trước theo
[DEPLOYMENT.md](DEPLOYMENT.md), rồi build hai overlay dashboard/operations nếu dùng chúng.
Lệnh compose trên VPS cần đủ các file:

```bash
cd /opt/traffic-platform
docker compose --env-file .env \
  -f infra/compose.yaml -f infra/compose.budget.yaml \
  -f infra/compose.operations.yaml -f infra/compose.dashboard.yaml -f infra/compose.retention.yaml \
  up -d --no-deps api dispatch
```

Không deploy/migrate trong lúc backup capture. Lake systemd job chỉ dùng base/budget;
cấu hình cache mới đã nằm trong base. Monitor units được cài ở `/etc/systemd/system`.
Nguồn trước sửa nằm trong `/opt/traffic-platform-deploy/lake-completion-20261216/before/`,
riêng trước thay cache ở `before-cache-policy/`, trước đồng bộ budget ở `before-final-source/`.
Giữ các image rollback đã có;
không prune image đang chạy/ancestor để giải phóng đĩa.

Cohort crawler hiện gắn với identity trong ledger đang chạy. Dashboard image chứa tên hiển thị mới;
không chép đè `config/cameras/cohort-28.json` trên host hoặc reset ledger chỉ để đồng bộ tên.
Khi cập nhật metadata cohort, cần migration/kiểm tra identity riêng dù 28 node không đổi.
Các thay đổi hiện ở working tree; chưa tự commit/push remote Git.
