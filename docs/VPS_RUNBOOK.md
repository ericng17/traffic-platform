# VPS đã triển khai

Repo trên VPS: `/opt/traffic-platform`. Ubuntu 24.04, 2 vCPU, 3,8 GiB RAM, disk 30 GB.
Docker 29.1.3, Compose 2.40.3. Dùng `infra/compose.budget.yaml`.
Mật khẩu SSH không nằm trong repo hoặc file cấu hình ứng dụng.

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
Nối crawler sau upload qua POST `/images` hoặc ready manifest; nối GPU qua SSH tunnel theo
[DEPLOYMENT.md](DEPLOYMENT.md). Bundle phải bind đúng detector/policy; không tùy ý gán
detector ID lịch sử cho một backend mới nếu chưa kiểm chứng parity.

Không khởi chạy lại các job GPU cũ đang được quản lý ở repo khác chỉ để thử kết nối VPS.

## Dữ liệu, backup và disk

Docker volumes giữ PostgreSQL và Spark checkpoint/lake. Restart đã được kiểm tra.
Archive chạy theo đợt, không chạy daemon trên profile tiết kiệm:

```bash
docker compose --env-file .env -f infra/compose.yaml -f infra/compose.budget.yaml   --profile pipeline run --rm --no-deps archive archive --once
```

Từ 2026-12-06, `traffic-lake.timer` đồng bộ live lane vào private HF Bucket mỗi 15 phút,
gồm metadata ảnh, counts, minute features, forecast và tensor inputs. Catalog recovery đã kiểm chứng.
Retention apply đã bật: raw nóng tối thiểu 48 giờ, chỉ purge bucket đã remote-verified và seal;
giữ minute history và forecast mới nhất. Xem [runbook data lake](DATA_LAKE_RUNBOOK.md).
Lệnh `archive` trên chỉ xuất local kiểu cũ; production dùng `lake-cycle` với receipt độc lập.
Disk 30 GB còn khoảng 11 GB sau cập nhật; cần theo dõi trước khi ingest lịch sử lớn.
Backup operational PostgreSQL/Spark checkpoint vẫn cần lưu ngoài VPS; catalog backup HF không thay thế chúng.
Không lưu ảnh gốc tại đây. Xem quy trình backup trong [DEPLOYMENT.md](DEPLOYMENT.md).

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
