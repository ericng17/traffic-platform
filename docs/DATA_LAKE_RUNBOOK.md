# Vận hành data lake

Kiến trúc production: [ARCHITECTURE.md](ARCHITECTURE.md).
Cập nhật vận hành 18/12: [backup/disk, retention apply và coverage 95%/90%](LAKE_GAPS_RUNBOOK.md).
Mã nguồn hỗ trợ Gold `minute_series_v1` bên cạnh Silver legacy `minute_features`.
Reader mặc định vẫn chọn Silver để chạy shadow và đối soát trước khi cutover.
Production ngày 2026-12-10 đã chuyển lake reader sang Gold sau khi publish/readback và
restore vào DB/cache trống đạt. Source default vẫn giữ Silver cho các deployment chưa migrate.
Xem [biên bản triển khai](baselines/history-28-20261210.json); các bằng chứng trước migration
vẫn được giữ theo từng đợt trong `VALIDATION.md`.

Thiết kế: [DATA_LAKE_DESIGN.md](DATA_LAKE_DESIGN.md). Một schema cho N camera;
thay graph/model bundle khi đổi tập node là việc riêng của forecasting.

## Bố trí

- Ảnh gốc: giữ tại HF Dataset/Bucket hiện có. Không tải toàn kho xuống VPS.
- Derived lake mới cho 28 camera: public `hf://buckets/ericng17/traffic-lake-28-public`.
- Legacy destination và scope index ảnh hiện có: private `hf://buckets/ericng17/traffic-lake`;
  giữ snapshots và visibility cũ. Xem biên bản cutover trong `VALIDATION.md`.
- PostgreSQL: các bảng `lake_*`, upload receipts theo destination/dataset/lane/key/revision;
  metadata từng ảnh ở Bronze Parquet.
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
LAKE_MINUTE_DATASET=minute_features
```

Tạo `.secrets/hf-lake.env` bằng trình soạn thảo hoặc secret manager, quyền 0600 trong directory 0700,
chứa `HF_TOKEN=` với token có quyền ghi bucket. File bị Git/Docker build context bỏ qua;
chỉ service `lake` nhận token này. Không dán token vào command history hoặc `.env` dùng chung.
Tạo bucket private một lần bằng HF CLI (`hf buckets create ericng17/traffic-lake --private --exist-ok`).

Các lệnh dưới dùng Bash và chạy từ repository:

```bash
dc=(docker compose --env-file .env -f infra/compose.yaml -f infra/compose.budget.yaml -f infra/compose.retention.yaml --profile lake)
# Với clone mới chưa có core image, build core trước khi build overlay lake.
docker compose --env-file .env -f infra/compose.yaml build api
"${dc[@]}" build lake
"${dc[@]}" run --rm --no-deps lake lake-status
"${dc[@]}" run --rm --no-deps lake lake-register-source \
  --source-id cameras-28 --uri hf://buckets/ericng17/28node_hcm_traffic --kind bucket \
  --metadata-json '{"expected_camera_count":28,"inventory_complete":false}'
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

### Phân tích Silver và Gold bằng DuckDB

Cài extra `query` trên máy phân tích có quyền đọc catalog PostgreSQL và các object của lake.
Đặt `DATABASE_URL`, `LAKE_BUCKET_URI`, `LANE` (`live` hoặc `backfill`) và `LAKE_DIR` trỏ đến
thư mục staging ghi được. Chạy trên máy phân tích với tunnel PostgreSQL hiện có nếu cần.

```bash
uv run --locked --extra query traffic-platform lake-query \
  --dataset minute_series_v1 \
  --sql 'SELECT camera_id, count(*) AS observed_minutes, count(*) FILTER (WHERE eligible) AS eligible_minutes
         FROM minute_series_v1 GROUP BY camera_id ORDER BY camera_id' \
  --output gold-coverage.json
```

Các bảng SQL có tên `counts`, `minute_features` hoặc `minute_series_v1`, tương ứng với một
`--dataset` được chọn mỗi lần. Truyền `--sql-file report.sql` cho truy vấn dài và
`--commit-id` để chọn một snapshot cụ thể. Nếu bỏ commit ID, lệnh chọn head `COMMITTED`
của dataset trong đúng bucket và lane. Kết quả JSON ghi commit ID, số file, `columns` và `rows`,
trong đó từng hàng là mảng giá trị theo thứ tự cột. Bỏ `--output` để nhận JSON trên stdout.

`--start` và `--stop` nhận Unix seconds UTC cho khoảng `[start, stop)`.
`--camera` có thể lặp. Lệnh lọc file theo thời gian rồi lọc hàng trước khi xử lý revision.
File từ catalog được kiểm SHA256. Lệnh tái sử dụng bản cache hợp lệ và dùng thư mục tạm cho
lượt đọc cache lạnh. Chuỗi phút lấy revision cao nhất mỗi camera/detector/phút. Các revision
cùng số nhưng khác nội dung làm truy vấn thất bại. Counts trùng định danh được kiểm nội dung
trước khi gộp. Gold giữ giá trị thiếu dưới dạng `NULL` và cột `missing`.

Lệnh nhận một câu `SELECT`, gồm CTE, và chạy SQL sau khi tắt truy cập file/mạng của DuckDB.
Catalog chỉ được đọc. Mặc định lệnh giới hạn 1 GiB file Parquet được chọn, 10.000 hàng kết quả
và 16 MiB JSON. Dùng khoảng thời gian hẹp hơn hoặc tổng hợp trong SQL khi chạm giới hạn.
Máy chạy query cần thêm dung lượng tạm cho bảng DuckDB và dữ liệu spill trong `LAKE_DIR`.

## Migration chuỗi phút từ Silver sang Gold

Schema PG v3 thêm `lake_receipts`. `minute_series_v1` lưu observed mean counts theo cửa sổ
phút UTC `[end-60,end)`, revision, quality và `missing` (counts null khác counts bằng 0).
Cadence nguồn 28 camera đã chốt là 13 giây. Gold không fill gaps hoặc fit preprocessing.
Definition/schema/objects của `minute_features` legacy giữ nguyên để đọc và restore snapshot cũ.

Writer xuất song song Silver và Gold. Receipt của mỗi dataset/destination là riêng biệt;
revision cũ vẫn được giữ làm audit, nhưng không xác nhận revision mới sau late correction.
Các cột `lake_commit_id` cũ được giữ cho compatibility; chỉ cột legacy không đủ cho retention.
Receipts của counts/metadata ảnh/forecast đã retire được dọn cùng working rows để không giữ
một ledger per-image vô hạn trong PG; snapshots/catalog trên remote vẫn giữ lịch sử.
Receipts của minute revisions còn trong history được giữ lại. `lake_image_index` là index
ảnh lịch sử bền vững riêng, không bị purge cùng working rows hoặc receipts nóng; xem
[inventory/index 28 camera](IMAGE_INVENTORY_RUNBOOK.md) để build, truy vấn và khôi phục.
Lần cycle đầu sau nâng cấp xác minh/công bố lại working rows bằng receipts mới; objects có cùng
content hash được tái sử dụng. Restore catalog không tạo operational receipts.

Quy trình nâng cấp trên VPS:

1. Tạm dừng lake timer/service và ingestion/writers; backup operational PostgreSQL, checkpoint
   và catalog theo `DEPLOYMENT.md`. Giữ recovery SHA ngoài VPS.
2. Giữ `LAKE_RETENTION_APPLY=0`, `LAKE_MINUTE_DATASET=minute_features`; rebuild các images mới.
   Chạy service `init` để migrate schema cộng thêm (các lệnh `lake-*` chỉ migrate khi schema
   chưa có hoặc đã đổi), rồi `lake-cycle` để publish shadow.
3. Nếu lịch sử chỉ còn ở snapshot Silver, lấy commit ID đã pin và backfill theo khoảng nhỏ:

```bash
"${dc[@]}" run --rm --no-deps lake lake-backfill-minutes --commit-id <silver-minute-commit> \
  --start <unix-seconds> --stop <unix-seconds>
"${dc[@]}" run --rm --no-deps lake lake-verify-minutes \
  --start <unix-seconds> --stop <unix-seconds>
```

Backfill thực sự đọc Parquet theo file list COMMITTED và xác minh SHA256 từ remote khi cache trống;
không sửa live `minute_features`, raw counts hoặc seals. Reader/backfill có cap 200.000 physical rows /
64 MiB; thu hẹp time range/camera cho lịch sử lớn. Không chạy song song backfill với lake cycle.

`lake-verify-minutes` pin hai heads, so sánh logical rows/revision/quality và từ chối khi có dirty
minutes hoặc working revisions chưa có cả hai receipts. Kết quả có logical hash và snapshot IDs.
Chọn time range đã hoàn tất khi hệ thống đang ingest; mẫu nhỏ không chứng minh toàn lịch sử.

4. Chạy `scripts/verify_lake.py` để readback/restore cả legacy và Gold vào DB/cache trống.
   Sau khi đối soát phạm vi cần dùng đạt, đổi `LAKE_MINUTE_DATASET=minute_series_v1` và dùng
   `lake-read-minutes` cho reader/exporter theo cấu hình:

```bash
"${dc[@]}" run --rm --no-deps lake lake-read-minutes \
  --start <unix-seconds> --stop <unix-seconds> --output /data/gold-selection.json
```

5. Bật lại writers/timer, kiểm tra backlog/readiness, rồi mới bật retention apply sau nghiệm thu.
   Retention giai đoạn migration đòi counts Silver, minute Silver và minute Gold đúng revision
   đều có receipt COMMITTED trong cùng destination/lane. Seal mới trỏ đến Gold commit.

Rollback reader bằng `LAKE_MINUTE_DATASET=minute_features`; `lake-read --dataset minute_features`
và snapshots cũ luôn còn. Giữ dual publishing và các guards retention mới khi rollback reader;
không chạy lại binary retention cũ nếu đã nâng schema/policy. Forecast live tiếp tục đọc hot PG,
không phải đợi lake upload và không đổi bundle/preprocessing trong migration này.

## Import counts lịch sử 28 camera và Gold

`traffic_platform.historical_lake` nhập frozen campaign đã đối soát bởi image inventory,
không chạy lại YOLO và không đưa hàng triệu rows vào working tables PostgreSQL. Chạy build
ở máy có inventory spool/parts; publisher trên VPS chỉ cần manifest và các Parquet parts:

```bash
uv run --frozen python -m traffic_platform.historical_lake build \
  --inventory-dir data/inventory-28/build --workdir data/history-28/build

LANE=backfill LAKE_BUCKET_URI=hf://buckets/ericng17/traffic-lake-28-public \
  uv run --frozen python -m traffic_platform.historical_lake publish \
  --workdir data/history-28/build
```

Importer giữ image ID và event ID `sha256([image_id,detector_id])`, counts/error/max-det,
weights/ROI và provenance về đúng file/row nguồn đã pin. Payload Silver vẫn đúng `CountEvent`;
sidecar Parquet đã upload/readback lưu locator/provenance đầy đủ. Cold `created_at` dùng
event time, `updated_at` của phút dùng minute end để build deterministic; processing time
gốc vẫn truy được qua pinned source count file. Đây không phải timestamp ingestion live.

Gold tính mean trên ảnh hợp lệ trong cửa sổ UTC `[minute_end-60,minute_end)`; revision là
tổng observations, span chỉ tính ảnh hợp lệ, eligibility giống Spark. Phút chỉ có lỗi giữ
counts NULL/missing true; khoảng hoàn toàn không có ảnh giữ sparse, không tạo số 0 hay fill
gaps. Cadence live 13 giây không được gán lại cho lịch sử.

Mỗi lần công bố gom tối đa tám objects; từng object và manifest phải qua readback trước
COMMITTED. `lake_history_runs`/`lake_history_parts` là receipts cold theo bucket/lane/part/hash,
tách khỏi `lake_receipts` của working rows. Cold receipts không xác nhận thay cho hot rows
trong retention. Manifest bất biến; đổi source/transform trong cùng import bị chặn.
Retry tiếp tục receipts đã xác nhận và phục hồi staging của PENDING commits từ build parts.

Publisher công bố cả Bronze chuẩn hóa, Silver counts, Silver phút legacy và Gold mới vào
lane `backfill`. Namespace này gắn với một frozen import; không chạy `lake-cycle`/compaction backfill
để đưa benchmark hoặc workload khác vào cùng namespace. Các working rows benchmark ở PG
không thuộc inventory lịch sử này. Reader/exporter cần lọc theo UTC range để giữ giới hạn
200.000 physical rows/64 MiB của mỗi lượt đọc.

`publication.json` ghi recovery key/SHA256 và pinned heads. Restore vào PostgreSQL riêng
và cache trống, sau đó verify toàn bộ từ bytes HF:

```bash
uv run --frozen python -m traffic_platform.historical_lake restore \
  --manifest-key RECOVERY_KEY --manifest-sha256 RECOVERY_SHA256

uv run --frozen python -m traffic_platform.historical_lake verify \
  --history-id HISTORY_ID --output history-readback.json
```

Verifier tải lại mọi object, kiểm checksum/schema, đối chiếu từng count với provenance,
kiểm event IDs duy nhất và dựng oracle SUM/count riêng từ Silver để đối chiếu toàn bộ
Gold/legacy minute values, revision và quality. Restore này phục hồi cold catalog/receipts;
không phục hồi operational inbox/outbox hoặc bản index ảnh PostgreSQL.

Khi chuyển destination, `lake-copy-legacy --source-bucket OLD_BUCKET` sao chép nguyên bytes
snapshots counts/minute_features cũ sang destination hiện tại, không đổi source snapshots.
Publish dual Silver/Gold, chạy shadow/readback/restore rồi mới đặt
`LAKE_MINUTE_DATASET=minute_series_v1`. Giữ `LAKE_RETENTION_APPLY=0` trong đợt cutover.
Rollback reader bằng `minute_features` trong cùng destination mới, giữ binary/receipts mới.

Nếu index ảnh PostgreSQL vẫn thuộc destination cũ, đặt `IMAGE_INDEX_BUCKET_URI` bằng URI cũ
để query tiếp đúng inventory. Biến này chỉ chọn scope khi query index, không chuyển các
objects hoặc thay đổi destination của importer. Forecast service tiếp tục đọc hot PG;
đổi lake reader không tự đổi model bundle hoặc preprocessing.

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
nhận event. Chỉ purge raw bucket có counts Silver và revision hiện tại ở cả minute Silver/Gold
đã xác minh cùng destination/lane, không dirty,
không event mới; seal trước khi xóa. Replay/late events vào bucket đã seal trở thành dead letters
`RETIRED_MINUTE`; sửa lịch sử cần workflow rebuild riêng từ lake. Giữ minute history và forecast
mới nhất mỗi deployment. Xóa input local chỉ khi có remote verified receipt và hết forecast tham chiếu.
Remote objects, ảnh nguồn, model và Spark checkpoints không bị retention này xóa.
Từ 18/12, image retention mới còn readback manifest/objects theo snapshot receipt ngay trước khi
purge raw/forecast cũ; lỗi remote rollback transaction. Durable image/count index vẫn giữ nguyên.
Đã bật apply trên VPS sau nghiệm thu; không dùng image lake cũ với apply=1.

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

Operational backup riêng đã triển khai ngày 2026-12-13: public HF chỉ nhận age ciphertext và
receipt checksum tối thiểu, key nằm ngoài VPS. Đã restore PostgreSQL đầy đủ và Kafka offsets
trong môi trường cô lập; xem [runbook backup](BACKUP_RUNBOOK.md). Catalog recovery phía trên
và operational restore là hai workflow bổ sung cho nhau. Spark query resume/soak vẫn là gate riêng.

## Nghiệm thu deployment có dữ liệu thật

```bash
"${dc[@]}" run --rm --no-deps \
  -v "$PWD/scripts/verify_lake.py:/verification/verify_lake.py:ro" \
  --entrypoint python lake /verification/verify_lake.py
```

Script yêu cầu quyền tạo database kiểm thử riêng. Nó khôi phục vào database/cache trống,
download và xác minh objects từ HF, so sánh logical rows của năm dataset Parquet, kiểm tra
tensor inputs và API đang phục vụ. Database tạm bị xóa sau kiểm thử; operational DB giữ nguyên.
Kết quả trong platform-data volume `/data/validation/lake.json`, có recovery checkpoint SHA.

Hỗ trợ N camera là tính chất schema và cách chia batch; không đồng nghĩa VPS hiện tại đã đạt SLA
cho mọi nhịp lấy ảnh. Ví dụ 144 camera/10 giây sinh khoảng 12.960 ảnh mỗi 15 phút; backlog, tốc độ
upload và YOLO phải được đo trên workload thực tế. Tăng năng lực theo tải, không theo một con số camera duy nhất.
