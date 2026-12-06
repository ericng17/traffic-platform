# Thiết kế và kế hoạch xây dựng data lake

Ngày: 2026-12-06. Tài liệu được viết trước implementation.

## Mục tiêu và phạm vi

Một codebase và schema cho N camera: 28, 144 hoặc nhiều hơn. Camera là giá trị trong dữ liệu,
không là cột/bảng cố định. Model forecast giữ graph/node order riêng; lake không phụ thuộc kích thước graph.

HF Bucket lưu objects bền vững, PostgreSQL lưu catalog và lịch sử công bố datasets.
VPS 2 vCPU/4 GB chỉ giữ dữ liệu nóng, staging có giới hạn và checkpoint; ảnh gốc giữ trên HF.
Không thay đổi crawler, job GPU, weights hoặc buckets ảnh hiện có trong đợt xây lake này.

Đích derived mặc định: private `ericng17/traffic-lake`. Các nguồn ảnh đã có được đăng ký bằng URI,
không copy lại ảnh. Nguồn 144 camera: `hf://buckets/ericng17/144node_hcm_traffic`.
Bucket nguồn mutable chỉ là source registry, không được quảng cáo là snapshot đầy đủ của mọi ảnh.
Snapshot ảnh là manifest bất biến chứa camera_id/captured_at/URI/checksum và source revision nếu có.

## Kiến trúc logic và mapping đang chạy

Xem [ARCHITECTURE.md](ARCHITECTURE.md) để xem sơ đồ mục tiêu và deployment hiện tại.
Quy ước mục tiêu vừa thống nhất: Bronze = ảnh/metadata gốc; Silver = counts chi tiết từng ảnh;
Gold = chuỗi phút đã aggregate/kiểm tra chất lượng để phục vụ model, forecasts và tensors.
Validate/ROI/YOLO/Spark là các job tính toán giữa các tầng dữ liệu.

**Bảng dưới là mapping implementation hiện tại**, chưa phải đã migrate theo quy ước mới.
`minute_features` hiện ở Silver. Chuyển sang Gold cần dataset/version và migration phù hợp,
không sửa trực tiếp layer trong definitions của snapshot đã commit.


| Dataset | Lớp | Nội dung |
|---|---|---|
| image_manifests | bronze | Metadata ảnh từ image outbox; hoặc manifest Parquet/JSONL được đăng ký rõ ràng |
| counts | silver | CountEvent, trạng thái lỗi, detector identity, thời điểm chụp |
| minute_features | silver | Mean counts/phút, revision, span, valid/error counts, quality |
| forecasts | gold | Forecast đã phát, model/graph/detector IDs, origin, quality |
| forecast_inputs | gold | Tensor thật dùng cho forecast, checksum và liên kết tới forecast |

File Parquet/NPZ bất biến, tên theo SHA256. Partition theo lane và ngày UTC; không partition mỗi camera.
Giữ cùng class order: two-wheel, bus, car, truck. Missing/null khác 0; time bucket là [end-60,end).
Bronze/Silver/Gold là bố trí dữ liệu, không cần thêm ba dịch vụ storage riêng.

## Catalog PostgreSQL

- `lake_sources`: URI nguồn, loại source, metadata discovery; không chứa credentials.
- `lake_datasets`: dataset name, schema version, layer và schema contract.
- `lake_commits`: snapshot bất biến, parent commit, lane, manifest URI/hash, trạng thái.
- `lake_objects`: object URI/hash/size/rows/time range/schema, checksum xác minh từ remote.
- `lake_commit_objects`: delta ADD/REMOVE; file list được dựng qua parent chain.
- `lake_jobs`: lần chạy và lỗi đã rút gọn, hỗ trợ theo dõi timer.
- `lake_sealed_minutes`: các bucket đã retire khỏi raw DB, bảo vệ khỏi re-ingest làm sai aggregate.

Metadata từng ảnh nằm trong Bronze Parquet. Catalog quản lý manifest/shard thay vì bắt buộc
một row PostgreSQL cho mỗi JPEG trên HF. Dataset snapshot của minutes phải chọn revision lớn nhất
theo lane/camera/detector/minute; counts khử trùng event_id; forecasts giữ deployment/origin.

Catalog tách namespace `lake_` trong PostgreSQL hiện có. Không triển khai thêm Hive/Trino/Airflow.

## Quy trình ghi và công bố

1. Advisory lock một writer mỗi lake destination/lane; chọn tối đa một batch có giới hạn.
2. Chụp nguồn trong transaction PostgreSQL, ghi Parquet + JSON manifest xuống staging.
3. Ghi pending commit/object identities vào catalog. Không đánh dấu dữ liệu nguồn đã bền vững ở remote.
4. Upload tên content-addressed lên HF bằng SDK hiện có, không dùng sync delete.
5. Download lại bytes và tính SHA256/size. Sai checksum thì fail; snapshot chưa được public cho reader.
6. Upload và xác minh manifest snapshot; manifest gồm schema, objects và parent snapshot.
7. Transaction PG chuyển commit sang COMMITTED và ghi receipt vào đúng source rows/revisions.
8. Reader chỉ nhìn snapshot COMMITTED, không glob toàn bộ bucket để lấy dữ liệu đang upload.

Không có distributed transaction giữa HF và PostgreSQL. Retry bằng deterministic commit/object IDs;
upload xong nhưng PG chưa commit tạo orphan có thể đối soát, không tạo snapshot bị thiếu file.
File đã COMMITTED không ghi đè. Các sửa đổi phút sinh revision/snapshot mới.

## Nguồn incremental và dữ liệu đã archive trước đây

Thêm `lake_commit_id` vào source tables, độc lập cờ `archived` cũ. Vì vậy dữ liệu đã export local
vẫn được đẩy lên HF. Count/forecast immutable; sửa minute revision phải clear lake receipt của revision cũ.
Chỉ đánh dấu revision đúng lúc snapshot được commit, không đánh dấu phiên bản mới vô tình xuất hiện sau upload.

Snapshot mới tham chiếu objects cũ cộng batch mới. Reader chọn các phiên bản logic đúng theo dataset contract.
Gộp file nhỏ tạo snapshot mới; không xóa objects cũ đang thuộc snapshot được giữ lại.
First release hỗ trợ compact Parquet có giới hạn và reader dedup/latest-revision.

## Truy vấn và phục hồi

`lake-status`, `lake-files`, `lake-read` cho phép tìm snapshot và tải đúng các file cần thiết;
lọc ngày UTC trước khi tải, lọc camera sau khi đọc Parquet. Cùng file list có thể cấp cho Spark.
Không load toàn bộ lake vào RAM; batch write/read giới hạn, compaction có cap số rows/bytes.

Mỗi snapshot có manifest độc lập trên HF, gồm definitions và object checksums. `lake-restore`
đọc manifest đã xác minh để khôi phục catalog vào PostgreSQL trống; không cần suy diễn từ tên folder.
Mỗi cycle còn ghi checkpoint catalog gồm source registry và dataset heads lên HF.
`lake-restore-catalog --sha256` khôi phục các dataset từ checkpoint này.
Restore catalog không tự thay thế live counters, checkpoint hoặc forecast daemon.

## Retention

Không xóa dữ liệu HF trong first release. Retention trên VPS chỉ áp dụng sau remote verification.
File staging đã xác minh có thể dọn sau TTL, không dọn files chưa upload/commit hoặc forecast input đang cần archive.

Raw counts nóng giữ tối thiểu 48 giờ theo `created_at` (thời điểm hệ thống nhận), không theo timestamp
ảnh để tránh xóa ngay một đợt backfill vừa nạp. Đơn vị retire là toàn bucket camera/detector/phút:

- Tất cả count rows đã nằm trong commits COMMITTED có checksum remote.
- Minute feature revision hiện tại cũng đã commit; không có dirty minute.
- Không có raw row mới nhận trong retention window.
- Ghi seal và xóa raw rows/outbox đủ điều kiện trong cùng transaction; dùng cùng advisory lock như writer.

Sau khi seal, count đến trễ/replay vào bucket đó được lưu dead letter có mã RETIRED_MINUTE,
không aggregate một phần mới trên tập raw bị xóa. Phải rebuild từ lake bằng workflow riêng khi cần sửa lịch sử.
Metadata ảnh/outbox chỉ được dọn nếu đã gửi và bản metadata/count liên quan đã xác minh remote.
Giữ minute_features cho causal history/recovery và giữ forecast mới nhất mỗi deployment.
Forecast cũ chỉ retire khi cả result và tensor input đã có remote receipt.

Chế độ plan mặc định, apply explicit. Timer chỉ bật apply sau khi integration tests đã kiểm chứng;
batch prune giới hạn. Không tự xóa nguồn ảnh, model bundles, Spark checkpoint hoặc snapshot HF.
Catalog/seals cần backup cùng PG; source/outbox status không được coi là upload receipt nếu chưa verified.

## Vận hành

Một systemd oneshot/timer trên VPS chạy mỗi 15 phút: migrate (idempotent) → export/upload/verify/commit
cho live lane → backup catalog → retention bounded → summary metrics. Timeout và Docker RAM/CPU giới hạn.
Lỗi upload giữ pending state, lần timer sau retry; không đánh dấu success hoặc xóa dữ liệu.
Token ở file root-only ngoài Git và mount chỉ vào job lake, không truyền write token tới GPU worker.
Manual `lake-cycle` và status API/CLI dùng chung code với timer; không chạy daemon nặng thêm.

## Thứ tự triển khai

1. Commit tài liệu này.
2. Catalog migrations, HF/local object-store interface, transactional snapshot writer/reader.
3. Bronze source registration, remote receipts cho Silver/Gold và tensor inputs.
4. Catalog restore, bounded compaction và retention với seal.
5. CLI/API, systemd timer và runbook.
6. Unit/integration failure tests; deploy trên VPS; upload thật, readback, restore vào catalog test.
7. Bật timer sau khi các kiểm tra đạt, ghi bằng chứng vào data/validation.

## Tiêu chí nghiệm thu

- 28 và 144 camera cùng schema, không sửa code khi đổi danh sách camera.
- Thực sự có files private trên HF, checksum download khớp local.
- Reader không thấy pending/failed commits; retry không nhân đôi logical rows.
- Late correction phút chọn đúng revision; compaction không đổi nội dung logic.
- Upload lỗi/corrupt remote/crash trước PG commit không gây success giả hoặc xóa local.
- Restore catalog từ remote manifest trả đúng file list và đọc được dữ liệu.
- Retention không xóa unverified/dirty/fresh rows; seal chặn aggregate sai sau purge.
- Snapshot input và forecast có thể truy ngược; không commit credentials.
- VPS đang phục vụ giữ forecast/API hoạt động, timer có run thành công và còn đủ RAM/disk.

Không coi HF source registry hoặc data fixture là bằng chứng đã xử lý toàn bộ 2,3 triệu ảnh.
