# VPS đã triển khai

Cập nhật 2026-12-14: crawler đã chạy, batch uploader đã drain hết backlog cũ và backup đã phục hồi.
Xem [runbook vận hành](LAKE_OPERATIONS_RUNBOOK.md) và
[baseline mới](baselines/lake-operations-20261214.json) để lấy số đo hiện tại.

Ngày 2026-12-13: đã có operational backup **mã hóa age** lên public
`ericng17/traffic-platform-backups`, nightly 03:30 giờ Việt Nam (jitter tối đa 5 phút).
Backup đầu 392.988.241 bytes COMMITTED, anonymous download/decrypt và checksum 607 files đạt.
Restore globals/toàn DB PostgreSQL 17 vào cluster cô lập: 27 bảng, 2.544.857 image index rows,
14 lake heads và image API đạt; broker Kafka cô lập giữ cluster ID và 48 partition end offsets.
Khóa giải mã chỉ ở máy operator, VPS chỉ giữ public recipient. Xem
[runbook backup](BACKUP_RUNBOOK.md) và [baseline](baselines/backup-hf-20261213.json).
Đây là cold snapshot có khoảng dừng writers/Kafka; chưa chạy Spark query resume/GPU trong drill.

Repo trên VPS: `/opt/traffic-platform`. Ubuntu 24.04, 2 vCPU, 3,8 GiB RAM, disk 30 GB.
Docker 29.1.3, Compose 2.40.3. Dùng `infra/compose.budget.yaml`.
Mật khẩu SSH không nằm trong repo hoặc file cấu hình ứng dụng.

Ngày 2026-12-10: primary lake chuyển sang public `ericng17/traffic-lake-28-public`, lake reader
chọn Gold `minute_series_v1`. Frozen lane `backfill` có đủ 2.544.857 counts/729.716 camera-phút,
đã restore/readback vào môi trường trống. Index ảnh PG giữ scope private cũ qua
`IMAGE_INDEX_BUCKET_URI`; `/lake/images` đã deploy. Core/Spark/forecast dùng code mới, giữ
volumes/checkpoints và giữ `LAKE_RETENTION_APPLY=0`. Biên bản:
[history-28-20261210](baselines/history-28-20261210.json).

Ngày 2026-12-10 20:36 UTC+7: đã deploy incremental image index, schema v5 gồm
`image_records`/`image_count_records`, POST `/images` có ACK `indexed:true` và GET `/images`
tra camera/thời gian, kèm counts khi có. Core/Spark/forecast cùng source mới; PostgreSQL,
Kafka, volumes, active bundle, lake destination/reader và retention config giữ nguyên.
Hai bảng mới đang rỗng vì crawler chưa bật. Hậu kiểm sáu service running, API/PG/Kafka
healthy, không restart hoặc fatal startup error; timer active, lake job SUCCEEDED.
HTTP production và transaction/retry/count-join trong database cô lập trên VPS đạt,
không ghi fixture vào live. Xem [baseline deploy index](baselines/image-index-vps-20261210.json).

## Dịch vụ

Project phục vụ thật là `traffic-platform`: PostgreSQL, Kafka, dispatcher, Spark và STGCN CPU.
Project fixture `traffic-platform-demo` đã dừng; volumes và báo cáo được giữ lại.
Ảnh gốc vẫn ở HF; không tải kho ảnh xuống VPS.

```bash
cd /opt/traffic-platform
docker compose --env-file .env -f infra/compose.yaml -f infra/compose.budget.yaml ps
docker compose --env-file .env -f infra/compose.yaml exec -T api traffic-platform status
docker compose --env-file .env -f infra/compose.yaml logs --tail=100 spark forecast
```

API `127.0.0.1:28000`, Kafka `127.0.0.1:29092`, PostgreSQL `127.0.0.1:56432`.
Các cổng ứng dụng chỉ bind loopback. Từ laptop mở tunnel:

```bash
ssh -p VPS_PORT -N -L 28000:127.0.0.1:28000 root@VPS_HOST
```

Mở `http://127.0.0.1:28000/docs`. Các routes dữ liệu cần Bearer token:
token nằm trong `.env` quyền 600 trên VPS, do `scripts/init_env.py` tạo riêng.
`/health/ready` không yêu cầu token. Không copy `.env` vào Git.

## Model và dữ liệu đang phục vụ

- `artifacts/active` trỏ tới `stgcn-28`: checkpoint full STGCN seed42 v2, best epoch 65.
- `artifacts/dcrnn-28`: checkpoint full DCRNN, best epoch 43; đã chạy và đối chiếu local.
- Model dùng đúng dataset/scaler/graph/node order của bộ 28 camera hiện có.
- Detector binding: `yolov8-counting-097a040c-roi63e87011-v1`, dành cho counts lịch sử đã xác minh.
- Bootstrap đến `2026-11-30T04:49:00Z`, sau đó xử lý 140 observations thật của hai phút tiếp theo.

API trả forecast 60 bước cho 28 camera, origin cuối `2026-11-30T04:51:00Z`.
`stale=true` vì dữ liệu lịch sử; `degraded=true` vì nhãn phút cuối chưa đủ quality policy.
Không đổi timestamp lịch sử thành hiện tại để tạo cảm giác realtime.

DCRNN có deployment ID riêng, chọn bằng `/models` rồi truyền `deployment_id` vào API.
Để thử DCRNN một lượt:

```bash
docker compose --env-file .env -f infra/compose.yaml -f infra/compose.budget.yaml   --profile forecast run --rm --no-deps forecast forecast --bundle /artifacts/dcrnn-28 --once
```

Giữ một forecast daemon trên profile tiết kiệm. Muốn đổi daemon, sửa `FORECAST_BUNDLE`
trong `.env`, rồi recreate riêng service forecast.

## Đầu vào mới và 144 camera

Pipeline nhận camera IDs từ manifest, không cố định 28 node. Counts của camera ngoài graph
vẫn được Spark aggregate/lưu, nhưng không tự trở thành output của model 28 node.
Khi có bundle đã train 144 node, thay bundle; không phải viết lại đường dữ liệu.

Deployment chưa bật GPU worker, chưa trỏ source watcher tới ready index thật.
Repo đã có collector 28 camera/13 giây với ledger và verified upload → outbox;
triển khai profile mới theo [runbook collector](COLLECTOR_RUNBOOK.md). Bản collector này
chưa được bật trên VPS tại lần cập nhật tài liệu, nên chưa thay đổi trạng thái deployment trên.
Nối crawler sau upload qua POST `/images` hoặc ready manifest; nối GPU qua SSH tunnel theo
[DEPLOYMENT.md](DEPLOYMENT.md). Bundle phải bind đúng detector/policy; không tùy ý gán
detector ID lịch sử cho một backend mới nếu chưa kiểm chứng parity.

Crawler độc lập mới dùng `config/crawler-28.json`, bucket `ericng17/28node_hcm_traffic`,
spool SQLite và API ingress đã chạy trên VPS. Ngày 2026-12-14 đã nghiệm thu batch upload,
drain backlog và backup; xem [runbook vận hành](LAKE_OPERATIONS_RUNBOOK.md).
Không chạy trùng với profile collector PostgreSQL.

Không khởi chạy lại các job GPU cũ đang được quản lý ở repo khác chỉ để thử kết nối VPS.

## Dữ liệu, backup và disk

Docker volumes giữ PostgreSQL và Spark checkpoint/lake. Restart đã được kiểm tra.
Archive chạy theo đợt, không chạy daemon trên profile tiết kiệm:

```bash
docker compose --env-file .env -f infra/compose.yaml -f infra/compose.budget.yaml   --profile pipeline run --rm --no-deps archive archive --once
```

`traffic-lake.timer` đồng bộ live lane mỗi 15 phút, gồm metadata ảnh, counts, minute features,
forecast và tensor inputs. Destination hiện tại là public `traffic-lake-28-public`, lake reader
dùng Gold; catalog recovery đã kiểm chứng. Retention hiện **dry-run** (`LAKE_RETENTION_APPLY=0`),
chưa xóa raw nóng tự động trong deployment mới. Xem [runbook data lake](DATA_LAKE_RUNBOOK.md).
Lệnh `archive` trên chỉ xuất local kiểu cũ; production dùng `lake-cycle` với receipt độc lập.
Disk 30 GB còn khoảng 3,6 GiB sau deploy index và backup đầy đủ ngày 2026-12-10;
cần theo dõi trước khi bật crawler hoặc tăng workload.
Operational backup PostgreSQL/checkpoints/Kafka/config hiện có bản mã hóa ngoài VPS trên HF;
catalog backup HF không thay thế operational backup. Key và receipt cần giữ thêm ngoài VPS.
Không lưu ảnh gốc tại đây. Xem quy trình backup trong [DEPLOYMENT.md](DEPLOYMENT.md).

Backup trước deploy index nằm trong `/opt/traffic-platform-deploy/image-index-20261210`:
`postgres-before.dump` khoảng 370 MB, gồm toàn bộ index lịch sử; đã kiểm `pg_restore --list`.
Có `checkpoints-before.tar.gz`, `source-before.tar.gz` và cấu hình trước deploy quyền hạn chế.
Image rollback giữ tag `pre-index-20261210`. Kiểm tra danh mục dump không thay cho diễn tập
restore đầy đủ vào môi trường trống. Không xóa backup để giải phóng disk khi chưa có bản ngoài VPS.

Lệnh khởi động lại dịch vụ đang dùng, không dựng thêm daemon archive/backfill:

```bash
docker compose --env-file .env -f infra/compose.yaml -f infra/compose.budget.yaml   --profile pipeline --profile forecast up -d api dispatch spark forecast
```


## Kiểm tra tải đã thực hiện

Đã phát 1.728 counts tổng hợp: 144 camera, một bản ghi/10 giây/camera trong 12 ticks.
Chạy ở lane `backfill` riêng, detector prefix `load-fixture`, không vào model thật.
Đã tạo 432 camera-phút, tổng valid_images đúng 1.728, không dead letter/pending minute.
Capture đến raw inbox: median 21,86 giây, p95 34,94 giây, max 36,16 giây.
RAM toàn VPS khoảng 2,2 GiB khi cùng lúc có query benchmark và query đang phục vụ.
Hai container benchmark đã dừng sau khi lưu báo cáo, dữ liệu được archive ở lane backfill.

Script đo được lưu tại `scripts/counts_load_check.py`; phải đặt `LANE=backfill` khi chạy.
Cần có dispatcher và một Spark query cho lane đó với checkpoint riêng; không dùng cùng
checkpoint của query đang phục vụ. Đợt đo ngắn này không thay thế soak test hay benchmark YOLO/HF.
