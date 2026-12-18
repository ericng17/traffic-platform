# Trạng thái kiểm chứng

Cập nhật mới nhất ngày 17/12/2026: [tiến độ 28 camera](DATA_LAKE_PROGRESS.md) và
[baseline CPU/dashboard/coverage/DuckDB/restore](baselines/lake-completion-20261217.json).
98 tests passed; dashboard đã nghiệm thu bằng browser thật, DuckDB đọc HF từ cache trống,
Spark resume/replay sau restore giữ cùng query ID. GPU nguồn 28 chưa được cấp;
counts live vẫn 0, soak 24 giờ chưa PASS. Các số liệu bên dưới thuộc từng đợt được ghi ngày riêng.

Ngày kiểm tra: 2026-12-05. Đã triển khai trên VPS Ubuntu 24.04, 2 vCPU / 3,8 GiB RAM.
Không chạy Spark trên laptop.

| Hạng mục | Kết quả |
|---|---|
| Ruff, compile Python, shell scripts, Compose base/budget | Đạt |
| Model adapters STGCN/DCRNN/Graph WaveNet × 28/144 node | Đạt trên CPU với weights fixture |
| Golden preprocessing so với implementation train gốc | Đạt, gồm gap và restart state |
| Export trên dataset 28 camera thật, 39.650 phút | Đạt preprocessing parity |
| Local Kafka/PostgreSQL/forecast/API/archive integration | 19 passed, 1 Spark test skipped tại laptop |
| Spark mean counts, ảnh lỗi, quality flag trên VPS | Đạt bài tương đương test Spark bị skip ở laptop |
| Docker xuyên suốt: ảnh fixture → Kafka → YOLO fixture → Spark → forecast → API | Đạt, 288 ảnh / 144 camera / 144 camera-phút |
| Tuổi dữ liệu tại lần đọc forecast fixture | 96,14 giây tính từ minute end; không phải latency từ từng ảnh |
| STGCN thật 28 node, horizon 60 | Đạt; sai khác tối đa với tham chiếu local 0,000003815 |
| DCRNN thật 28 node, horizon 60 | Đạt; sai khác tối đa với tham chiếu local 0,000007630 |
| Counts lịch sử thật → Kafka → Spark → hai model | 140 observations, 56 camera-phút, hai forecasts, không dead letters |
| Restart Spark/forecast | Đạt; giữ nguyên hai forecasts, không nhân đôi counts |
| Parquet archive | Đạt; 198 records gồm 140 counts, 56 minutes và hai forecasts |
| API auth, chọn camera/horizon, health, stale | Đạt |
| Counts → Spark ở tải mô phỏng 144 camera / 10 giây | Đạt: 1.728 counts, 432 camera-phút, 0 dead letters/backlog; p95 vào raw inbox 34,94 giây |
| RAM toàn hệ thống khi phục vụ mẫu thật | Khoảng 1,6 GiB, còn khoảng 2,2 GiB khả dụng; không OOM |
| HF ảnh thật và GPU YOLO mới | Chưa nối vào deployment này |

Chứng cứ runtime nằm trong `data/validation/` (Git ignore):
`vps-smoke.json`, `real-models.json`, `real-models-after-restart.json`, `api.json`,
`demo-resources.txt`, `production-resources.txt`, `counts-load.json`, `load-resources.txt`, `spark-quality.json`.
Logs Spark quality nằm trên VPS tại `/opt/traffic-platform-deploy/spark-quality.log`.

STGCN đang phục vụ thường trực. DCRNN đã kiểm thử một lượt và có bundle sẵn để thay thế.
Mẫu thật có origin `2026-11-30T04:51:00Z`; API trả `stale=true` và quality `degraded=true`.
Đây là kiểm chứng triển khai và tính nhất quán, không phải kết quả realtime của ảnh hiện tại
hay đánh giá độ chính xác forecasting mới.

Profile 4 GB đã qua các lượt kiểm thử trên, chưa có bảo đảm throughput/SLA cho mọi nhịp ảnh
hoặc model 144 node đã train. Xem [runbook VPS](VPS_RUNBOOK.md) để vận hành.

Đợt đo counts kéo dài khoảng hai phút phát dữ liệu, tổng 146,38 giây đến khi drain xong.
RAM host khoảng 2,2 GiB khi có thêm query benchmark; các container benchmark đã dừng.
Đây là kiểm tra tầng metadata/counts, không đo download HF, YOLO GPU hoặc SLA dài hạn.

## Data lake đã triển khai — 2026-12-06

Tài liệu thiết kế được commit trước implementation (`f364fbf`).
Derived bucket private: `hf://buckets/ericng17/traffic-lake`.
Catalog và receipts ở PostgreSQL, Bronze/Silver/Gold ghi objects content-addressed trên HF.

Nghiệm thu thật lúc `2026-12-06T07:08:22Z`:

| Kiểm tra | Kết quả |
|---|---|
| Bronze metadata ảnh thật, HF Dataset URI pin revision | 140 ảnh, 28 camera |
| Silver counts đọc từ HF | 140 observations |
| Silver minute features đọc từ HF | 56 camera-phút |
| Gold forecasts và input tensors | 2 forecasts, input đã có remote receipt |
| Catalog recovery vào PostgreSQL/cache trống riêng | 5 datasets; download/xác minh SHA256 của 5 physical objects |
| So sánh logical data trước/sau recovery | Khớp cả bốn dataset Parquet |
| API ready, lake datasets/jobs, latest forecast | Đạt sau cập nhật |
| Timer systemd / retention | Active mỗi 15 phút, lần chạy đầu exit 0; retention apply đã bật |
| Chạy lại sau upload | Job 2 SUCCEEDED, 0 rows mới, không thêm snapshot trùng |
| Tài nguyên sau cập nhật | Host dùng ~1,6 GiB RAM, ~2,2 GiB khả dụng; SSD còn ~11 GiB |
| Source 144 camera | Đã đăng ký bucket; không nhận là inventory đầy đủ hoặc dữ liệu đã inference |

Hai forecast dùng chung một tensor archive có cùng bytes, nên 2 references chỉ cần 1 physical NPZ.
Catalog checkpoint phục hồi:
`catalog/live/de25be82cc314ccb56dd274594532a160483e86328bfdb5d96515e1b8f70d801.json`.

Kiểm thử PostgreSQL/Kafka local đạt 29 passed / 1 skipped trước bản sửa CLI; sau sửa CLI,
hai unit tests object-store/console exit đạt. Bộ lake integration bổ sung kiểm tra dirty/fresh retention đạt.
Các case gồm 28/144 camera cùng schema, retry không duplicate, outage mất cache, checksum lỗi,
manifest upload lỗi, revision/compaction, restore catalog, input retention và seal chặn late replay.
Spark test được skip trên laptop; không khởi chạy Spark local.

Bằng chứng: `data/validation/lake.json`, `lake-jobs.txt`, `lake-systemd.txt`, `lake-resources.txt`,
`lake-host-memory.txt`, `lake-disk.txt` trên VPS. Chạy lại bằng `scripts/verify_lake.py` theo
[runbook data lake](DATA_LAKE_RUNBOOK.md).

Số liệu này vẫn là dữ liệu lịch sử thật ngày 2026-11-30. Nguồn crawl mới và GPU YOLO chưa nối vào
deployment; kiểm chứng này không đại diện throughput end-to-end của 144 camera.

## Gold minute_series_v1 — kiểm chứng mã nguồn ngày 2026-12-08

Đã thêm dataset Gold/schema v1, writer dual publish, bảng `lake_receipts` PG schema v3,
reader theo cấu hình, backfill snapshot Silver đã pin và lệnh shadow verification.
Definition Silver legacy giữ nguyên. Reader mặc định vẫn là `minute_features`;
chưa thay đổi deployment hoặc cutover reader trên VPS trong đợt này.

Nghiệm thu local với PostgreSQL 17.4/Kafka 3.9 riêng: **56 passed, 1 skipped**.
Test Spark được skip theo quy tắc không chạy Spark trên laptop. Object-store backend là `file://`
riêng, thực sự ghi/đọc Parquet/NPZ và kiểm SHA256; kết quả này chưa đại diện upload Gold lên HF.
Ruff, Compose base/budget, YAML CI và `git diff --check` đạt.

Các case Gold gồm legacy receipts, readback/retry, mất cache và lỗi manifest, correction giữa upload,
isolation theo destination/lane, retention với receipt sai scope/revision, backfill từ snapshot khi
hot table/cache trống, restore catalog trước/sau migration, missing khác zero, compaction/conflict,
CLI verify/backfill và chuyển/rollback reader. Retention yêu cầu raw Silver và revision hiện tại
của minute Silver/Gold đều verified đúng destination/lane trước khi seal/purge.

JUnit: `data/validation/gold-minute-series-20261208/tests.xml`.
Bảng kết quả và hashes mã nguồn: [gold-minute-series-20261208.json](baselines/gold-minute-series-20261208.json).
Quy trình deploy/shadow/readback/restore/cutover: [runbook data lake](DATA_LAKE_RUNBOOK.md#migration-chuỗi-phút-từ-silver-sang-gold).

## Collector 28 camera — 2026-12-09 giờ Việt Nam

Đã có collector trong repo, config pin cohort/13 giây/60 giây, PostgreSQL spool và cursor,
verified upload trước ready/outbox, Kafka receipt atomic và báo cáo theo camera/time range.
Byte spool tối đa 128 MiB và 4.096 ảnh chưa ack; mọi lượt bị lỡ/lỗi/unchanged/backpressure
được ghi rõ. Lịch bắt đầu ở lần chạy đầu, không dùng ảnh hiện tại để lấp slot quá hạn.

Bộ kiểm thử toàn repo: **70 passed, 1 skipped**, gồm **14 collector cases**. PostgreSQL
17.4 và Kafka 3.9 thật trong project Docker riêng; storage `file://` tách biệt, đọc lại
đúng bytes/SHA256 từ metadata Kafka của 28 camera. Spark không chạy trên laptop.
Ruff, Compose profile collector và `git diff --check` đạt.

Đã kiểm tra restart sau commit capture, sau remote upload trước ready, rollback transaction
ready/outbox và sau broker ack trước receipt PG; retry lỗi storage/collision, cursor sau
downtime, spool bytes/metadata backpressure, ảnh không đổi, timeout, backfill giữ timestamp,
UTC minute boundaries và dedup count. Các ca crash dùng injected termination tại boundary
và mở adapter mới trên cùng DB; chưa phải power-loss test của VPS.

Probe endpoint thật một lượt từ `2026-12-08T16:57:21Z`: **21/28 camera trả JPEG hợp lệ**,
7 camera còn lại lỗi/timeout trong lượt đó. Đây là tính sẵn sàng tại thời điểm probe,
chưa xác nhận exposure time, chất lượng ROI hoặc cadence ổn định. Không upload/publish
ảnh thật trong probe. Baseline giữ kết quả từng camera, không đổi cohort để loại camera lỗi.

JUnit: `data/validation/collector-20261208/tests.xml`; kết quả probe gốc:
`data/validation/collector-20261208/source-probe.json`. Bản tóm tắt, source hashes và
probe từng camera được giữ trong [baseline collector](baselines/collector-20261208.json).
Hướng dẫn: [COLLECTOR_RUNBOOK.md](COLLECTOR_RUNBOOK.md).

Chưa deploy collector lên VPS, chưa nghiệm thu upload/readback HF thật ở cadence 13 giây,
chưa có coverage liên tục và GPU YOLO. **G2 còn mở** cho phần vận hành thật; reader Gold
và trạng thái deployment cũ chưa được đổi trong bước này.

## Acceptance harness — 2026-12-09

Đã thêm config và runner counts/ảnh-GPU riêng, lịch 13 giây từ config acceptance,
audit expected IDs theo run, SQL oracle cho aggregate, latency p50/p95/p99/số mẫu/missing,
coverage có denominator đầy đủ, backlog/tài nguyên time series và companion sampler host.
Threshold chưa chốt được ghi proposed/NOT_RUN; không dùng fixture PASS thay cho nghiệm thu live.

Kiểm thử cuối: **90 passed, 1 skipped**, gồm **20 acceptance cases**. Lượt kiểm tra cadence
28 camera trong 26 giây phát 56 counts qua Kafka/PostgreSQL thật, đủ 56 raw/feature
observations, không payload/aggregate mismatch và pending outbox/raw/dirty về 0.
Lượt này dùng **test reference aggregation, không chạy Spark trên laptop**, và có 124 mẫu
backlog/tài nguyên. RSS thuộc process pytest chứa cả các tests khác, không phải RAM VPS
hoặc footprint độc lập của CLI. Counts chưa archive vẫn được báo pending lake, không giấu backlog đó.

GPU readiness command ghi `NOT_RUN: GPU_NOT_AVAILABLE`; test double chỉ kiểm instrumentation
và việc giữ timestamp lịch sử. Đã thêm script counts/Spark 28/13s và step CI trên stack demo
riêng; chưa chạy script Spark này tại local hoặc VPS trong đợt này.

Chưa thực hiện benchmark 2 giờ, soak 24 giờ, CUDA thật, live E2E hoặc SLO chính thức.
VPS không được thay đổi. Ruff, shell syntax, Compose backfill config, CI YAML và
`git diff --check` đạt. Xem [runbook acceptance](ACCEPTANCE_RUNBOOK.md) và
[baseline/evidence hashes](baselines/acceptance-harness-20261209.json).

## Metadata ảnh và PostgreSQL image index — 2026-12-09

Đã đối soát frozen inference campaign 28 camera từ mười HF source revisions và hai runs:
**2.544.857 ảnh**, không trùng source image ID, không thiếu counts hoặc checksum.
Audit bổ sung không có duplicate camera/timestamp. Một observation có `IMAGE_DECODE_ERROR`;
giữ nguyên lỗi và counts NULL. Mười ảnh mẫu, mỗi source một ảnh, đã được tải từ revision pin,
kiểm SHA256 và decode JPEG. Không chạy lại inference hoặc kiểm decode toàn bộ 2,54 triệu ảnh.

Builder xuất 69 parts Bronze chuẩn hóa và lookup-cache, tổng 670.282.505 bytes. VPS đã có
`lake_image_index` đầy đủ 2.544.857 rows, inventory COMMITTED, cùng inventory/part receipts.
Readback toàn bộ PostgreSQL đối chiếu từng scalar và recompute record hash với Parquet
đã kiểm file checksum: **đạt**, 466,51 giây. Query qua lớp ứng dụng đủ 28 camera đạt,
p50 23,57 ms / p95 40,13 ms cho các lượt tuần tự, limit 20, giờ đầu mỗi camera;
đây không phải benchmark concurrent hoặc live SLO. SQL EXPLAIN dùng `lake_image_camera_time`.
Table và indexes dùng 3.195.764.736 bytes. Counts/minutes/forecasts cũ vẫn là 1.728/488/2.

HF private quota chặn managed publish sau sáu parts. Inventory hoàn tất bằng chế độ
`reference`: PostgreSQL giữ index; source manifests/counts pin revision và checksum trên HF
là nguồn khôi phục. Không tạo bucket public mới. Bản Bronze chuẩn hóa private chưa đầy đủ;
không nhận là full managed Bronze/Silver import. Commit staging PENDING của lần upload bị chặn
đã được bỏ với audit; các snapshots COMMITTED giữ nguyên. Timer được bật lại nhưng ghi vào
private bucket vẫn bị quota chặn. Dọn hai archive vận chuyển trùng, trả 1.332.549.726 bytes;
VPS còn khoảng 5,9 GiB trống. Giữ normalized parts, code/config và dump trước migration.

Kiểm thử cuối trên PostgreSQL/Kafka fixture sạch: **106 passed, 1 skipped**, gồm 16 inventory
cases về reconciliation, identity/locators, retry, immutable conflicts, query/auth và restore.
Một lượt dùng lại Kafka cũ nhận message chứa đường dẫn fixture đã dọn; sau khi tạo lại Kafka
fixture, toàn suite đạt. Fixture chứng minh rebuild từ source vào DB/cache trống và chuyển
managed pilot sang reference; chưa diễn tập restore toàn bộ 2,54 triệu rows vào DB trống.
Ruff và diff check đạt. Code HTTP `/lake/images` đã kiểm thử, chưa redeploy API trên VPS;
SQL/CLI của index đã dùng được. Index hiện bao phủ campaign lịch sử; chưa tự động index ảnh
crawler mới. Xem [runbook](IMAGE_INVENTORY_RUNBOOK.md) và
[baseline/bằng chứng](baselines/image-inventory-20261209.json).

## Silver counts và Gold trên VPS/HF — 2026-12-10 giờ Việt Nam

Đã công bố frozen campaign 28 camera vào public bucket `ericng17/traffic-lake-28-public`,
lane `backfill`: **2.544.857 counts, 729.716 camera-phút**. Giữ nguyên image/event identity,
detector/weights/ROI, một `IMAGE_DECODE_ERROR` với counts NULL và provenance về source
file/row đã pin. Không chạy lại YOLO và không import lịch sử vào working tables PG.

Managed snapshots gồm 69 Bronze parts, 69 Silver counts parts, 29 Silver phút legacy và
29 Gold parts; 69 sidecars provenance. Tổng 1.061.747.451 bytes, không gồm raw JPEG.
Publisher kiểm remote SHA256 trước COMMITTED, receipts cold riêng theo bucket/lane/part/hash.
Đã resume thực tế sau khi dừng publisher; các snapshots/receipts hoàn tất được tái sử dụng.

Restore bốn datasets và receipts vào **PostgreSQL/cache trống riêng** đạt. Sau restore,
verifier tải lại mọi object và provenance từ HF, kiểm từng count, event ID duy nhất,
đối chiếu với normalized source, rồi dựng oracle SUM/count riêng từ Silver để kiểm toàn bộ
Gold/legacy mean, revision, valid/error counts, span, eligibility và missing. **Đạt toàn bộ**;
restore + readback mất 3.022,63 giây. Database/cache thử nghiệm đã được dọn. Đây là cold
catalog/dataset restore; không phục hồi inbox/outbox, Spark checkpoint hoặc index ảnh PG.

Gold có 695.359 observed minutes eligible và một minute có lỗi. Không có observed bucket
chỉ chứa lỗi, nên `missing=0`; điều này không chứng minh timeline không có khoảng thiếu.
Gold giữ sparse observed buckets, không fill gaps và không resample lịch sử thành cadence 13 giây.
Root cùng mẫu Bronze/Silver/Gold đã kiểm tải được không cần token.

Snapshots live cũ 140 counts/56 minutes đã copy nguyên bytes sang destination mới; source
private snapshots và visibility giữ nguyên. Dual publish/shadow Gold live 56 minutes đạt;
readback/restore năm datasets, sáu physical objects, tensors và API đạt riêng.
Sau các gates, đã deploy core/Spark/forecast code mới, giữ volumes/checkpoints và đổi
`LAKE_MINUTE_DATASET=minute_series_v1`, primary bucket public; `IMAGE_INDEX_BUCKET_URI`
giữ scope private cũ để index tiếp tục dùng được. HTTP `/lake/images` mới trả được ảnh/counts.

Hậu kiểm: live lake reader 56 Gold rows, một ngày lịch sử 2.207 Gold rows và image API query
đạt. Global working rows vẫn là counts/minutes/forecasts **1.728/488/2**, index ảnh **2.544.857**.
Các working counts/minutes benchmark backfill không bị trộn vào frozen namespace trên HF.
Sáu services running, API/PG/Kafka healthy; Spark/forecast không restart loop hoặc lỗi khởi động.
Lake job mới nhất SUCCEEDED, timer active; oneshot service inactive giữa các lượt là bình thường.

Giữ `LAKE_RETENTION_APPLY=0`; forecast tiếp tục đọc hot PG, không đổi bundle/preprocessing.
Không nhận đợt này là nghiệm thu GPU, live E2E, benchmark 2 giờ/soak hoặc SLO.
Kiểm thử cuối **118 passed, 1 skipped** (Spark local); Ruff/diff check đạt. Backup operational
trước deploy loại trừ rows của index ảnh có thể rebuild; cấu hình/images cũ giữ để rollback.
Xem [baseline và evidence hashes](baselines/history-28-20261210.json).

## Crawler Bucket độc lập và incremental image index — 2026-12-10

Đã thay `crawler.py` bằng entrypoint cho module crawler có config cohort, spool SQLite WAL/FULL
và file JPEG fsync, scheduler monotonic 13 giây, fetch/upload workers hữu hạn, verified Bucket
upload và metadata sender độc lập. Bucket cấu hình: `ericng17/28node_hcm_traffic`.
Retry/backoff/jitter, Retry-After và cooldown toàn stage giữ qua restart; conflict/checksum
hoặc payload không hợp lệ bị quarantine, file không tự mất. Default spool 1 GiB/10.000 ảnh,
reserve 512 MiB, terminal metadata 7 ngày; pending/quarantine không bị cleanup.

Platform có `image_records`/`image_count_records`, ingress index+outbox cùng transaction,
identity validation, durable dedup sau hot retention, `GET /images` camera/time pagination
và Bronze/Silver commit pointers. Frozen historical inventory và `/lake/images` giữ contract riêng.
Crawler chỉ xóa JPEG local khi ACK có `indexed:true`; API cũ không đủ điều kiện giải phóng spool.

Kiểm thử cuối **147 passed, 1 skipped** (Spark local), PostgreSQL/Kafka thật cô lập, SQLite và
filesystem thật, backend object local. Bao gồm các điểm crash giữa file/ledger, upload/ACK,
API/ACK; network, collision, full disk reserve/spool, cooldown bền vững, unchanged, downtime,
clock rollback, duplicate runner, parallel uploads, repair/retry, API failover, transactional
index rollback, concurrent ingress, count/image identity và lineage sau hot cleanup.
Ruff/diff check đạt; CLI trực tiếp `--help` và `--status` offline hoạt động.

Có compose riêng và systemd template, [runbook vận hành](CRAWLER_RUNBOOK.md),
[baseline/evidence hashes](baselines/crawler-20261210.json). **Chưa deploy module này lên VPS,
chưa upload/readback HF thật, chưa nghiệm thu coverage cadence 13 giây, 144-camera sizing,
soak, GPU hoặc full operational restore.** Không đóng G2 bằng tests metadata/local object store.

Bổ sung kiểm tra ready của HF Bucket: **26 crawler tests passed** trong
`data/validation/crawler-20261210/bucket-ready-tests.xml`. Adapter `ObjectStore` chạy nhánh
HF với API giả lập: probe → upload → download/readback → metadata. Metadata chứa đúng URI
Bucket và SHA256; readback hỏng hoặc timeout giữ file local và không gửi metadata. Đây là
kiểm thử adapter, chưa phải bằng chứng upload vào HF thật.

## Deploy incremental image index lên VPS — 2026-12-10

Đã build core/Spark/forecast kế thừa image đang phục vụ để giữ dependencies, backup toàn bộ
PostgreSQL gồm 2.544.857 rows index lịch sử (dump 369.799.277 bytes, kiểm pg_restore list),
backup source/config/checkpoints, migrate schema v5 và recreate riêng API/dispatch/Spark/forecast.
Giữ image rollback, `.env`/compose/lockfiles/bundle/volumes và các cấu hình lake/retention.

Hai bảng `image_records`/`image_count_records` đã tồn tại trên production. HTTP GET `/images`
có auth, `/lake/images` cũ và model registry đạt. Trong database cô lập tạo trên cùng VPS,
chạy deployed image với metadata/counts lịch sử thật: POST ACK indexed, concurrent retry,
409 conflict, lookup counts, cleanup hot rows, rollback index/outbox và migrate lặp đều đạt.
Database thử nghiệm đã xóa; không đưa fixtures vào live hoặc frozen HF namespace.

Hậu kiểm sáu services running, API/PostgreSQL/Kafka healthy, restarts=0, không fatal startup
error; lake timer active, job SUCCEEDED. Production giữ nguyên counts/minutes/forecasts
1.728/488/2 và index lịch sử 2.544.857. Hai bảng incremental đang 0 rows vì crawler chưa bật.
Đây là nghiệm thu deploy index/API/writers, chưa phải nghiệm thu camera→HF→ingress liên tục,
GPU hoặc full operational restore. [Baseline và evidence](baselines/image-index-vps-20261210.json).

## Operational backup mã hóa HF public và restore — 2026-12-13

Đã tạo public Bucket `ericng17/traffic-platform-backups`, cài backup helper riêng trên VPS và
bật `traffic-backup.timer` nightly 03:30 Asia/Ho_Chi_Minh (jitter tối đa 5 phút). Dùng age v1.4.0
được pin release/SHA256, key giải mã tạo/lưu ở máy operator quyền 600; VPS chỉ nhận public recipient.
Snapshot cold dừng writers/Kafka, giữ SHARE locks trên public tables, dump full PostgreSQL/globals,
capture checkpoint/config/source/artifacts/spool hiện có và Kafka data; resume đúng trạng thái cũ.
Public upload chỉ gồm ciphertext và descriptor allowlist tối thiểu; secrets/filenames/row counts ở bên trong.

Backup `77104a3962ed462a9df1181edd9c731d`, 392.988.241 bytes, COMMITTED sau upload/readback SHA256.
Tải lại anonymous về máy operator, giải mã và xác minh mọi checksum của **607 files** đạt.
Restore globals và full dump vào PostgreSQL 17 mới, đối soát **27 bảng**, schema v1–v5,
**2.544.857 rows** image index, **14 lake heads**, outbox/counts/forecast state và API tra ảnh đạt.
Copy Kafka data vào broker test cùng version: cluster ID và **48 partition end offsets** giữ nguyên.
Các container/database/volume test đã dọn; production không nhận fixture hoặc dữ liệu restore.

Kiểm thử backup **23 passed** với age thật/filesystem thật: ciphertext-only public upload,
wrong key/tamper/corruption, retry lost ACK, unsafe archive, service resume khi capture/stop/start lỗi,
crash khi seal, local retention và disk reserve. Hồi quy unit **101 passed**, 42 skipped,
31 integration deselected; không gộp các tests bị skip thành nghiệm thu. Ruff/diff check đạt.
Sáu service VPS running, API/PG/Kafka healthy; lake timer vẫn active, crawler capture chưa bật.

Giới hạn: không chạy Spark query resume/forecast/GPU trong drill này; checkpoint/file bytes đã
khôi phục và broker offsets đã kiểm. Đây là nightly cold snapshot, không phải WAL/PITR/RPO=0;
spool nằm trên host khác cần backup riêng. Local giữ 2 ciphertext COMMITTED, remote auto-prune chưa bật.
Cold objects HF vẫn ở lake/source đã pin, không nằm trùng trong archive operational này.
[Runbook](BACKUP_RUNBOOK.md), [baseline/evidence hashes](baselines/backup-hf-20261213.json).
