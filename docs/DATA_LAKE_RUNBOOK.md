# Vận hành data lake

Sơ đồ mục tiêu và deployment: [ARCHITECTURE.md](ARCHITECTURE.md).
Runbook này mô tả implementation đang chạy; `minute_features` hiện vẫn ở Silver,
trong khi sơ đồ mục tiêu đưa chuỗi phút phục vụ model vào Gold.

Thiết kế: [DATA_LAKE_DESIGN.md](DATA_LAKE_DESIGN.md). Một schema cho N camera;
thay graph/model bundle khi đổi tập node là việc riêng của forecasting.

## Bố trí

- Ảnh gốc: giữ tại HF Dataset/Bucket hiện có. Không tải toàn kho xuống VPS.
- Derived lake: private `hf://buckets/ericng17/traffic-lake`.
- PostgreSQL: các bảng `lake_*`, receipts trên source rows; metadata từng ảnh ở Bronze Parquet.
- `/data/lake/_managed`: staging/cache; dữ liệu bền vững là objects đã xác minh trên HF.
- Snapshot manifest và catalog checkpoint trên HF hỗ trợ phục hồi catalog khi mất PostgreSQL.

Bucket HF cho phép sửa file; tính bất biến được writer thực thi bằng tên SHA256 và kiểm tra
nội dung đã có, không phải object lock của nhà cung cấp. API upload bucket không transactional;
reader chỉ thấy PG COMMITTED sau khi từng object và manifest được đọc lại, xác minh.
Tham khảo [HF Buckets](https://huggingface.co/docs/huggingface_hub/guides/buckets).

## Cấu hình lần đầu

Trong `.env`, đặt:

```dotenv
LAKE_BUCKET_URI=hf://buckets/ericng17/traffic-lake
LAKE_BATCH_ROWS=5000
LAKE_MAX_BATCHES=8
LAKE_HOT_HOURS=48
LAKE_CACHE_HOURS=24
LAKE_RETENTION_APPLY=0
```

Tạo `.secrets/hf-lake.env` bằng trình soạn thảo hoặc secret manager, quyền 0600 trong directory 0700,
chứa `HF_TOKEN=` với token có quyền ghi bucket. File bị Git/Docker build context bỏ qua;
chỉ service `lake` nhận token này. Không dán token vào command history hoặc `.env` dùng chung.
Tạo bucket private một lần bằng HF CLI (`hf buckets create ericng17/traffic-lake --private --exist-ok`).

Các lệnh dưới dùng Bash và chạy từ repository:

```bash
dc=(docker compose --env-file .env -f infra/compose.yaml -f infra/compose.budget.yaml --profile lake)
"${dc[@]}" build lake
"${dc[@]}" run --rm --no-deps lake lake-status
"${dc[@]}" run --rm --no-deps lake lake-register-source \
  --source-id cameras-144 --uri hf://buckets/ericng17/144node_hcm_traffic --kind bucket \
  --metadata-json '{"expected_camera_count":144,"inventory_complete":false}'
"${dc[@]}" run --rm --no-deps lake lake-cycle
```

Mọi CLI `lake-*` migrate idempotent trước khi chạy. Khi cập nhật bản này, rebuild/restart cả
API/dispatcher, Spark và forecaster để mọi writer có guard cho minute đã retire, rồi mới bật retention.
Backup PostgreSQL bằng `scripts/backup.sh` trước migration; giữ backup operational DB riêng.

## Bronze: nối nguồn đang có và nguồn crawl mới

Đăng ký bucket chỉ ghi nguồn, chưa tạo inventory hàng triệu ảnh.
Mỗi ảnh mới gửi qua image API/outbox được lake-cycle ghi metadata vào Bronze.
Với ảnh đã crawl, dùng manifest JSONL/Parquet có `camera_id`, `captured_at`, `image_uri`,
`image_sha256` nếu có. Dataset URI phải pin commit SHA, ví dụ
`hf://datasets/owner/repo@<40-character-commit>/path/to/image.jpg`.
Với bucket mutable, cần key không ghi đè và checksum thật; không dùng tên key làm content hash.
Ảnh chứa trong Parquet cần thêm `row_index`, `image_column` theo source contract.

```bash
"${dc[@]}" run --rm --no-deps lake lake-import-manifest \
  --uri /artifacts/ready.jsonl --sha256 <sha256-of-manifest>
```

Lệnh này chỉ nhập metadata, không chạy YOLO hoặc enqueue inference. Mount manifest vào container
bằng `/artifacts` hoặc `/data`, hoặc dùng URI HF bền vững. Import tối đa 64 MiB mỗi manifest;
chia manifest lớn thành các shard bất biến. Retry cùng manifest không thêm logical duplicate.

## Truy vấn và compaction

```bash
"${dc[@]}" run --rm --no-deps lake lake-status
"${dc[@]}" run --rm --no-deps lake lake-files --dataset counts
"${dc[@]}" run --rm --no-deps lake lake-read --dataset minute_features \
  --start <unix-seconds> --stop <unix-seconds> --camera <camera-id> --output /data/selection.json
"${dc[@]}" run --rm --no-deps lake lake-compact --dataset minute_features --date 2026-11-30
```

`lake-files` trả remote keys, hash và time range của snapshot. `--commit-id` pin snapshot cho
`lake-files`/`lake-read`; default là head COMMITTED. Reader chọn revision minute lớn nhất.
Reader giới hạn 200.000 physical rows/64 MiB logical data; thu hẹp thời gian hoặc cấp file list
cho job training/Spark bên ngoài khi lớn hơn. Forecast inputs là NPZ: tra `lake-files --dataset forecast_inputs`;
forecast result chứa `lake_input_object_id`, bucket URI và node order từ model output.

Compaction thủ công, mỗi lần tối đa 32 files của một ngày; giới hạn 200.000 rows/64 MiB;
không xóa old snapshot hoặc remote objects. Có thể chạy nhiều lần cho cùng ngày.
Các dataset API cần Bearer token hiện có: `/lake/datasets`, `/lake/commits`, `/lake/files`, `/lake/jobs`.

## Đồng bộ định kỳ

Trên VPS `/opt/traffic-platform`:

```bash
install -m 644 infra/systemd/traffic-lake.service /etc/systemd/system/traffic-lake.service
install -m 644 infra/systemd/traffic-lake.timer /etc/systemd/system/traffic-lake.timer
systemctl daemon-reload
systemctl enable --now traffic-lake.timer
systemctl start traffic-lake.service
systemctl list-timers traffic-lake.timer
journalctl -u traffic-lake.service -n 30 --no-pager
```

Job chạy từng batch hữu hạn; timer đợi 15 phút sau lần trước, thêm jitter tối đa 30 giây.
Container giới hạn 512 MiB/0,5 CPU; service timeout 12 phút. Không start song song nhiều job
cho cùng bucket/lane. Lỗi mạng giữ PENDING và source receipt chưa ack, lần sau resume.
Xem `lake_jobs`/API và systemd result; cần theo dõi backlog để tăng workers/batch/tần suất khi cần.

Timer mặc định xử lý live lane. Muốn archive backfill, chạy riêng:

```bash
"${dc[@]}" run --rm --no-deps -e LANE=backfill lake lake-cycle
```

Hai lane có snapshot và checkpoint riêng. Không dùng benchmark fixture làm số liệu traffic thật.

## Retention và phục hồi

```bash
"${dc[@]}" run --rm --no-deps lake lake-retention
"${dc[@]}" run --rm --no-deps lake lake-retention --apply --max-minutes 100
"${dc[@]}" run --rm --no-deps lake lake-backup-catalog
```

Sau khi nghiệm thu có thể đặt `LAKE_RETENTION_APPLY=1` để timer apply. 48 giờ tính theo thời điểm
nhận event. Chỉ purge raw bucket đã xác minh trên HF, minute hiện tại đã archive, không dirty,
không event mới; seal trước khi xóa. Replay/late events vào bucket đã seal trở thành dead letters
`RETIRED_MINUTE`; sửa lịch sử cần workflow rebuild riêng từ lake. Giữ minute history và forecast
mới nhất mỗi deployment. Xóa input local chỉ khi có remote verified receipt và hết forecast tham chiếu.
Remote objects, ảnh nguồn, model và Spark checkpoints không bị retention này xóa.

Mỗi cycle ghi immutable `catalog/<lane>/<sha256>.json` lên HF, gồm dataset heads và source registry.
SHA/key nằm trong job summary và local `/data/lake/_managed/latest-catalog.json`.
Lưu recovery SHA ngoài VPS. Không cần download/list toàn bộ kho ảnh để restore.

Để phục hồi vào **database trống riêng**, override `DATABASE_URL` của job lake rồi chạy:

```bash
"${dc[@]}" run --rm --no-deps -e DATABASE_URL=<empty-recovery-db-url> lake \
  lake-restore-catalog --sha256 <catalog-checkpoint-sha256>
```

Hoặc `lake-restore --dataset counts --commit-id <head>` cho một dataset.
Restore xác minh manifest chain và object checksums. Đây là phục hồi catalog đọc lịch sử,
không phục hồi live outbox/receipts/seals, Kafka offsets, model bundles hoặc trạng thái forecaster.
Khôi phục các thành phần đó từ operational PostgreSQL/checkpoint backup trước khi resume ingestion.

## Nghiệm thu deployment có dữ liệu thật

```bash
"${dc[@]}" run --rm --no-deps \
  -v "$PWD/scripts/verify_lake.py:/verification/verify_lake.py:ro" \
  --entrypoint python lake /verification/verify_lake.py
```

Script yêu cầu quyền tạo database kiểm thử riêng. Nó khôi phục vào database/cache trống,
download và xác minh objects từ HF, so sánh logical rows của bốn dataset Parquet, kiểm tra
tensor inputs và API đang phục vụ. Database tạm bị xóa sau kiểm thử; operational DB giữ nguyên.
Kết quả trong platform-data volume `/data/validation/lake.json`, có recovery checkpoint SHA.

Hỗ trợ N camera là tính chất schema và cách chia batch; không đồng nghĩa VPS hiện tại đã đạt SLA
cho mọi nhịp lấy ảnh. Ví dụ 144 camera/10 giây sinh khoảng 12.960 ảnh mỗi 15 phút; backlog, tốc độ
upload và YOLO phải được đo trên workload thực tế. Tăng năng lực theo tải, không theo một con số camera duy nhất.
