# Metadata ảnh và PostgreSQL image index

Đối tượng của bước này là **từng ảnh gốc của cohort 28 camera**, không phải registry của
dataset tensor dùng để train. Bronze giữ ImageEvent manifests; PostgreSQL giữ một index
vật hóa để lọc nhanh camera/thời gian, trả URI/checksum/locator ảnh và counts đã tính.

## Phạm vi nguồn

`config/image-inventory-28.json` pin public inference backup, full HF revision và SHA256
của `campaign.json`. Campaign gồm hai run, mười source revisions, 28 camera và 2.544.857
source image IDs. Các source manifests và counts Parquet được kiểm size/SHA256 trước khi đọc.
Ảnh gốc không được copy vào VPS hoặc inference lại. Đây là inventory đầy đủ của **campaign
lịch sử đã pin**, không phải tuyên bố bao phủ mọi ảnh được thêm vào HF sau những revisions đó.

Nguồn counts giữ nguyên ở HF backup đã pin; index lưu bốn counts nhỏ để tra nhanh và kèm
`counts_uri`, checksum file và `count_file_row` để đọc lại đúng observation gốc.
Thứ tự `counts` là `[2-wheel vehicles, bus, car, truck]`; bản ghi lỗi giữ `counts=NULL`.
Đây không phải import 2,54 triệu rows vào `count_events` hoặc managed Silver snapshot;
pipeline counts/Kafka/Spark đang chạy được giữ độc lập.

## Build và đối soát

Từ repo root, tải metadata/counts bằng HF CLI, không tải ảnh gốc:

```bash
hf download ericng17/traffic-yolov8-inference-backup --repo-type dataset \
  --revision bc492befe28377b283fd4528f10d22efb502e8fa \
  --include 'campaign.json' --include 'metadata/*.json' \
  --include 'source_manifests/*.parquet' --include 'data/*.parquet' \
  --local-dir data/inventory-28/source --max-workers 2

uv run --frozen python -m traffic_platform.image_inventory build
```

Builder dùng SQLite trên disk, cache 64 MiB, commit progress theo batch. Nó đối chiếu
source/count membership, source-image identity, camera, timestamp UTC, revision, filename
parser, checksum, weights/ROI/spec/run IDs, count totals và lỗi. Trùng ID hoặc thiếu/mismatch
làm fail; không tự chọn một retry attempt để che conflict. Source counts phải là final outputs.
Đổi config/input trong cùng workspace bị chặn; retry tiếp tục từ batch đã commit.

Khi xong, `data/inventory-28/build/manifest.json` mô tả coverage từng camera/source và các
shard theo ngày UTC, tối đa 50.000 rows/shard. Mỗi part có Bronze Parquet theo schema
`image_manifests` hiện có, cộng một Parquet lookup-cache để phục hồi index/count references.
`inventory_id`, file hashes và thứ tự xuất deterministic; build lại cùng inputs tạo cùng manifest.

`duplicates` trong report là duplicate source image IDs. Ảnh có cùng pixels nhưng chụp ở
thời điểm khác vẫn giữ identity gốc, không silently dedup ảnh đứng hình. Audit bổ sung
camera/timestamp ghi trong baseline. Lỗi inference giữ status/error và counts NULL.
Checksum có origin `inference_bytes`, `source_manifest` hoặc `unavailable`; không giả checksum.
Timestamp lịch sử giữ nguyên, không gán cadence live 13 giây ngược vào dữ liệu cũ.

## Tạo index PostgreSQL từ nguồn đã pin

Index từng ảnh luôn nằm trong PostgreSQL. Chế độ `reference` dùng source manifests/counts
đã pin làm nguồn khôi phục; không upload thêm metadata hoặc ảnh lên HF. Đây là chế độ dùng
cho campaign 28 camera khi quota private đã hết. Không cần tạo bucket public mới.

```bash
uv run --frozen python -m traffic_platform.image_inventory reference-publish \
  --workdir data/inventory-28/build --source-dir data/inventory-28/source
```

Không truyền `--source-dir` thì runner tải riêng `campaign.json` và xác minh hash đã pin.
Runner kiểm campaign/count-source bindings, COPY metadata/counts cache vào PostgreSQL,
commit mỗi part cùng receipt rồi đối soát toàn inventory. Retry tiếp tục các parts còn thiếu;
query chỉ đọc inventory COMMITTED. `publication-reference.json` ghi nguồn pin và kết quả.
Parts đã publish Bronze trong pilot được giữ lại; những parts còn lại có Bronze references
NULL và trả `source_manifest` URI/hash. `storage_mode=reference` không đồng nghĩa đã có đủ
normalized Bronze objects trong private bucket. Build đã xuất đầy đủ Bronze Parquet local.

## Publish thêm bản Bronze chuẩn hóa

Runner đọc `DATABASE_URL`, `LAKE_BUCKET_URI`, `LANE` từ môi trường và token write của lake.
Không tự đọc `.env` khi chạy Python trực tiếp. Backup PostgreSQL trước migration; tạm dừng
timer lake để tránh hai writer tranh tài nguyên. Dùng một writer cho cùng bucket/lane.

```bash
uv run --frozen python -m traffic_platform.image_inventory publish \
  --workdir data/inventory-28/build --limit-parts 1

uv run --frozen python -m traffic_platform.image_inventory publish \
  --workdir data/inventory-28/build
```

`--limit-parts` là pilot có chủ đích, giữ inventory PENDING. Publisher dùng session lock
chung với lake writer. Nó publish/readback Bronze object và snapshot trước, upload/readback
lookup-cache rồi COPY batch vào PostgreSQL, commit rows và part receipt cùng transaction.
Retry bỏ qua part đã index đúng; upload thành công nhưng chưa index thì tiếp tục từ part đó.

Ba bảng mới:

| Bảng | Nội dung |
|---|---|
| `lake_image_inventories` | Scope, source bindings, trạng thái, manifest và recovery pointer |
| `lake_image_inventory_parts` | Part receipts, hash/URI cache và Bronze commit/object references |
| `lake_image_index` | Metadata từng ảnh, counts cache, detector/run/count-row provenance |

Index chính: `(inventory_id,image_id)`, `(inventory_id,camera_id,captured_at,image_id)` và
`(inventory_id,part_number)`. Migrate index riêng chỉ thêm schema cần thiết; không chạy
collector, Gold cutover, replay counts hoặc retention apply.

Inventory chỉ COMMITTED sau khi đối soát đủ rows, camera và error totals; query API không
trả các parts của inventory PENDING. Source registration có scope/completion rõ ràng.
Metadata nguồn bền vững nằm trong HF manifests đã pin; bản chuẩn hóa Bronze riêng chỉ đầy đủ
khi managed publish thành công. Index PostgreSQL có thể rebuild từ nguồn đó và không chứa
bytes ảnh. Index không bị purge theo hot counts/outbox retention.
Không chuyển ngược inventory reference sang managed một cách ngầm định; lệnh `publish`
chặn thao tác này để tránh công bố nhầm bản copy chưa hoàn tất.

## Truy vấn

Ví dụ dùng camera đầu cohort; thay khoảng UTC theo nhu cầu:

```bash
uv run --frozen python -m traffic_platform.image_inventory query \
  --inventory-id fdadbf42e33507822e9ba52f49094122dd451e13e0d0f056ddda424ce0dc1c5a \
  --camera 56df807bc062921100c143da \
  --start 2026-11-15T00:00:00Z --stop 2026-11-15T01:00:00Z --limit 20
```

Thời gian dùng `[start,stop)` và bắt buộc timezone; limit 1–1.000. PostgreSQL dùng ordered
camera/time index. Mỗi result có URI/hash ảnh, `row_index`/`image_column` nếu embedded trong
Parquet, counts/status/error, detector ID, URI/hash/row của counts gốc và Bronze commit/object.
Index record hash được kiểm lại trên kết quả trả về.

Code API có `GET /lake/images` với Bearer auth, các params `inventory_id`, `camera_id`,
`start`, `stop`, `limit`; phân trang keyset bằng cặp `after_time` và `after_image_id`.
Endpoint này cần deploy API mới; index importer có thể chạy riêng mà không restart API.

SQL trực tiếp cũng được, ví dụ:

```sql
SELECT image_id,camera_id,captured_at,image_uri,image_sha256,counts,status,error
FROM lake_image_index
WHERE inventory_id='fdadbf42e33507822e9ba52f49094122dd451e13e0d0f056ddda424ce0dc1c5a'
  AND camera_id='56df807bc062921100c143da'
  AND captured_at >= '2026-11-15T00:00:00Z'
  AND captured_at <  '2026-11-15T01:00:00Z'
ORDER BY captured_at,image_id LIMIT 20;
```

Với SQL tự viết, kiểm tra `lake_image_inventories.state='COMMITTED'` trước khi dùng kết quả
cho inventory đầy đủ. Counter tổng số ảnh không phải denominator để suy ra đủ ảnh mỗi phút.

Đọc lại toàn bộ rows bằng read-only transaction, đối chiếu từng trường và record hash với
Parquet đã kiểm checksum, rồi query thử từng camera:

```bash
uv run --frozen python scripts/acceptance/verify_image_index.py \
  --workdir data/inventory-28/build
```

Kết quả lưu trong `pg-readback.json`; phép đo query là các lượt tuần tự có giới hạn rows,
không thay thế benchmark nhiều client hoặc nghiệm thu latency live.

Sau khi primary lake chuyển sang bucket public, inventory PostgreSQL cũ vẫn thuộc scope
private ban đầu. Production đặt `IMAGE_INDEX_BUCKET_URI=hf://buckets/ericng17/traffic-lake`
để giữ query đúng scope. Dùng verifier của image hiện tại với build cũ:

```bash
docker compose --env-file /opt/traffic-platform/.env \
  -f /opt/traffic-platform/infra/compose.yaml --profile lake \
  run --rm --no-deps --entrypoint python lake \
  /app/scripts/acceptance/verify_image_index.py \
  --workdir /data/image-inventory-20261209-fdadbf42/build
```

Nếu dùng nguyên source release cũ qua `PYTHONPATH`, truyền thêm
`-e LAKE_BUCKET_URI=hf://buckets/ericng17/traffic-lake` cho lệnh read-only đó. Import/restore
vẫn dùng `LAKE_BUCKET_URI` làm destination; `IMAGE_INDEX_BUCKET_URI` chỉ chọn scope khi query.

## Backup và restore

Với `reference`, khôi phục từ clone mới bằng lệnh tải inputs đã pin, `build`, rồi
`reference-publish` vào PostgreSQL trống. Các bước này không chạy lại YOLO hoặc tải raw ảnh.
Giữ source config/cohort và code revision cùng operational backup. `restore-index` bên dưới
chỉ áp dụng cho managed recovery root đã publish đầy đủ; campaign URI của reference không
phải managed recovery root.

Giữ operational PG backup như trước. Khi publish xong, `publication.json` chứa recovery
manifest key/SHA256. Root này được verify trên HF và tham chiếu đúng Bronze snapshot cùng
mọi lookup-cache object; source registry/catalog backup giữ recovery pointer.

```bash
uv run --frozen python -m traffic_platform.image_inventory restore-index \
  --manifest-key RECOVERY_KEY --manifest-sha256 RECOVERY_SHA256
```

Restore xác minh root và scope, khôi phục Bronze catalog từ immutable manifest chain, rồi
download/readback từng cache shard vào staging và rebuild index theo part receipts.
Nó không đọc lại raw ảnh, không chạy YOLO và không tạo count outbox. Có thể resume; lỗi
hash/scope/record làm fail. Không restore đè production để thử nghiệm; dùng DB/cache trống riêng.
Sau restore vẫn phải đối soát rows/camera/errors và sample query/count references.

Source build files/SQLite là staging có thể tái tạo từ inputs đã pin. Chỉ dọn bản triển khai
và các parts local sau khi inventory đã COMMITTED và readback đạt, đồng thời đã giữ nguồn
khôi phục tương ứng với storage mode. Giữ code,
config, report và recovery pointers. Theo dõi disk/RAM và tốc độ tăng index khi có inventory mới.
Index `lake_image_index` phục vụ frozen campaign. Luồng mới đã có incremental index riêng
`image_records`/`image_count_records`, ghi cùng transaction với ingress/counts; xem
[runbook crawler](CRAWLER_RUNBOOK.md). Index/API/writers đã deploy/migrate trên VPS ngày 2026-12-10,
HTTP và retry/count-join cô lập đã nghiệm thu; xem [baseline deploy](baselines/image-index-vps-20261210.json).
Ngày 2026-12-14 crawler đã có ảnh mới trong incremental index và Bronze; upload/readback/drain
đã có [bằng chứng vận hành](baselines/lake-operations-20261214.json). Incremental counts vẫn 0;
nghiệm thu GPU → Silver → Gold liên tục còn riêng.

Bằng chứng thực thi, giới hạn và query/readback nằm trong
[baseline image inventory](baselines/image-inventory-20261209.json).
