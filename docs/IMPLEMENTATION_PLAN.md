# Kế hoạch hoàn thiện Traffic Platform

Ngày lập: **2026-12-07**. Repository chính: **`traffic-platform/`**.
Đây là kế hoạch triển khai và nghiệm thu; hạng mục chỉ được chuyển sang hoàn thành khi có bằng chứng.

## 1. Mục tiêu và phạm vi

Hoàn thiện luồng dữ liệu từ ảnh thật đến API dự báo gần realtime:

```text
Crawl → Bronze → Kafka images → YOLO/ROI → Silver
      → Kafka counts → Spark → Gold → Forecast → API
```

Silver/Gold là dữ liệu được lưu và quản lý trong lake. Trong luồng phục vụ gần realtime,
counts và minute features đi qua PostgreSQL để model sử dụng ngay; lake writer công bố
snapshot bền vững lên HF theo chu kỳ. Forecast không phải chờ một lần upload lake.
Thứ tự tính toán, định danh và phiên bản dữ liệu phải được truy ngược giữa hai luồng này.

Ba kết quả cần đạt:

| Mốc | Kết quả bắt buộc |
|---|---|
| M1 — Hệ thống lõi | Ảnh thật của tập 28 camera đã duyệt đi qua toàn bộ pipeline, tạo dự báo qua API và dữ liệu lake có thể đọc lại |
| M2 — Khả năng mở rộng | Cùng codebase/schema chạy workload tương ứng 144 camera; có benchmark, latency, tài nguyên và giới hạn đo được |
| M3 — Sản phẩm khóa luận | Demo tái hiện được, báo cáo có bằng chứng, số liệu, phạm vi và hạn chế rõ ràng |

**Dự báo thật cho đủ 144 camera là mốc mở rộng M144**, có điều kiện riêng về dữ liệu, graph,
ROI và model. M2 không được dùng thay cho bằng chứng M144.

Kiến trúc thống nhất ở [ARCHITECTURE.md](ARCHITECTURE.md).
Kế hoạch không yêu cầu đưa thêm Kubernetes, một hệ Kafka/Spark khác hoặc dịch vụ catalog mới.

## 2. Repository chính và tài sản kế thừa

`traffic-platform/` là nơi phát triển, chạy, triển khai, kiểm thử và lưu tài liệu của hệ thống.
`traffic_inference/` là nguồn tham khảo cho kết quả nghiên cứu, cấu hình và artifacts đã có;
production không import code hoặc dùng đường dẫn tuyệt đối phụ thuộc repo đó.

| Tài sản | Cách đưa vào hệ thống chính |
|---|---|
| Crawler hiện có | Adapter upload/ready notification trong repo chính; chuyển phần code cần vận hành nếu crawler vẫn phải chạy như một service |
| YOLO weights và chính sách đếm | Artifact có checksum/revision, cấu hình detector và ROI đã duyệt; tái sử dụng worker hiện có |
| Graph và camera mapping | Registry camera, node order, adjacency và graph hash được đóng gói/version hóa |
| STGCN/DCRNN/Graph WaveNet | Runtime model adapters/bundles trong repo chính; chuyển mã training cần dùng theo phiên bản có nguồn gốc rõ ràng, giữ license/notice |
| Dataset/checkpoints lớn | Giữ ở HF và cache ngoài Git; repo lưu manifest, schema và cách tái tạo |
| Báo cáo thực nghiệm cũ | Tham chiếu cùng provenance/hash; không đổi nhãn hoặc ghi đè kết quả lịch sử |

Cấu trúc cần hoàn thiện, phần đánh dấu `mới` là deliverable của kế hoạch:

```text
traffic-platform/
  src/traffic_platform/
    contracts.py, sources.py, bus.py, store.py
    worker.py, roi.py, streaming.py
    preprocessing.py, bundles.py, forecast.py, api.py
    lake_*.py
    camera_registry.py           # mới: camera/cohort/artifact contracts
    collector.py                 # 28cam/13s, durable spool và verified upload → outbox
    backfill.py, dataset_builder.py  # mới: đọc snapshot và tái xử lý/xuất dataset
    dashboard/                   # mới: demo HTML/JS nhẹ, dùng API
  training/                      # mới: entrypoints train/export và source manifest
  config/
    detector.example.json, ready-index.example.json
    cameras/                     # mới: registry mẫu, cấu hình/cohort không chứa secret
  scripts/
    verify_api.py, verify_lake.py, counts_load_check.py, vps_smoke.sh
    acceptance/                  # mới: E2E, failure, soak và scale harness
  infra/                         # Docker Compose, giới hạn tài nguyên, systemd
  tests/                         # unit, integration và parity
  docs/
    IMPLEMENTATION_PLAN.md, ARCHITECTURE.md
    DATA_LAKE_DESIGN.md, DATA_LAKE_RUNBOOK.md, VALIDATION.md
  artifacts/                     # cache/bundles local, Git ignore
  data/validation/<run_id>/       # bằng chứng runtime, Git ignore
```

Ưu tiên mở rộng module hiện có. Chỉ tách module mới khi cần trách nhiệm riêng;
không viết lại pipeline đã có chỉ để khớp tên thư mục.

## 3. Điểm xuất phát và khoảng trống

Theo [VALIDATION.md](VALIDATION.md), đã có bằng chứng cho counts lịch sử thật 28 camera
qua Kafka/Spark/model/API, fixture 144 camera, và upload/readback/restore lake.
Đây là bằng chứng các thành phần, chưa phải nghiệm thu liên tục từ crawler và GPU YOLO thật.

| Thành phần | Có thể kế thừa | Việc cần hoàn thiện |
|---|---|---|
| Source/ingress | Image API, manifest watcher, immutable source URI | Nối crawler thật, có upload acknowledgement, progress và reconciliation |
| YOLO | Worker, batching, ROI policy và detector identity | GPU deployment, kết nối mạng với VPS, artifact thật, golden parity |
| Kafka/Spark | Outbox, topics live/backfill, dedup và aggregate | Chạy ảnh thật xuyên suốt, stage timestamps, failure/soak/load tests |
| Forecast | Model adapters, causal preprocessing, bundle, API | Kiểm tra artifact hiện có, warm-up dữ liệu mới, freshness và traceability |
| Lake | Objects/catalog/receipts, snapshot, timer, restore, retention | Gold dataset/version, inventory incremental đầy đủ cho cohort, đọc lake cho backfill/train |
| Demo/quan sát | API, metrics và job history | Màn hình demo, báo cáo coverage/lag, cảnh báo và nghiệm thu một lệnh |

STGCN/DCRNN thật 28 node đã có kiểm chứng trong hồ sơ. Adapter Graph WaveNet đã có;
checkpoint thật và provenance của model này cần kiểm kê trước khi đưa vào so sánh/demo.
Trạng thái runtime phải được kiểm tra lại ở P0, không lấy số liệu cũ làm số liệu hiện tại.

## 4. Các quyết định kỹ thuật cần giữ nhất quán

### 4.1. Contracts cho camera, dữ liệu và artifacts

| Đối tượng | Thông tin bắt buộc hoặc liên kết truy ngược |
|---|---|
| Camera/cohort | `camera_id`, active status, nguồn ảnh, tọa độ khi dùng graph, ROI reference, cohort version |
| Ảnh | `image_id`, `camera_id`, `captured_at` UTC, immutable URI, checksum; row/column nếu embedded trong Parquet |
| Inference | Image identity, detector identity, counts theo class order, status/error, quality; liên kết weights/ROI policy |
| Chuỗi phút | Lane, camera, detector, `minute_end`, revision, counts, valid/error images, span và eligibility |
| Forecast | Deployment/model/graph IDs, origin, node/class order, horizon, input hash, quality và tensor reference |
| Lake snapshot | Dataset/schema version, bucket, lane, commit/parent, file hashes, source revisions và trạng thái công bố |

Giữ class order `two-wheel, bus, car, truck`; missing khác 0. Bucket phút là
`[minute_end-60, minute_end)`. Target hiện tại là mean số phương tiện hiện diện trong ROI
của các ảnh hợp lệ. Không báo thành số xe đi qua/phút nếu chưa có phép đo tracking/line crossing tương ứng.

Không dùng index của file làm camera identity. Tensor và adjacency phải căn theo camera ID/node order.
Graph tham chiếu 28 node là walking Gaussian kNN4; graph mở rộng hiện tìm được có 138 node.
P0 phải đối chiếu danh sách nguồn 144 camera với graph/ROI/registry, ghi rõ camera thiếu hoặc bị loại;
không tự coi graph 138 node là graph 144 node hoặc thêm node giả để đủ kích thước.

### 4.2. Chuyển chuỗi thời gian sang Gold bằng version mới

Mapping production:

| Lớp | Dataset |
|---|---|
| Bronze | Ảnh nguồn + `image_manifests` |
| Silver | `counts` chi tiết từng ảnh |
| Gold | Chuỗi phút đã aggregate/quality, model input tensors và forecasts |

Baseline đầu lưu `minute_features` ở Silver. Mã nguồn migration được kiểm thử local ngày
2026-12-08; ngày 2026-12-10 đã publish đầy đủ counts/Gold lịch sử lên HF, restore/readback
và chuyển lake reader trên VPS. Xem [biên bản thực thi](baselines/history-28-20261210.json).
Các hạng mục chưa có bằng chứng riêng, gồm GPU/live E2E và restore index ảnh PG đầy đủ,
vẫn để mở; không dùng cold counts acceptance thay cho các gates đó.
Hướng migration:

1. Giữ nguyên definitions/objects/snapshots cũ để tiếp tục đọc và restore.
2. Thêm dataset Gold mới, tên dự kiến **`minute_series_v1`**, schema v1; không đổi layer của
   một dataset đã commit. Schema giữ được observed counts, revision và quality/missing semantics.
3. Bổ sung receipt theo dataset, destination, lane, logical source key và revision. Receipt cũ
   của Silver không chứng minh row đã công bố vào Gold. Correction phải invalid receipt đúng revision.
4. Backfill Gold từ dữ liệu/snapshot đã đối soát; so sánh logical rows với nguồn. Chạy shadow publish
   trước khi chuyển cấu hình reader/exporter sang Gold mới.
5. Cập nhật retention để chỉ retire khi cả raw Silver và revision Gold cần thiết đã verified;
   kiểm tra đầy đủ dữ liệu receipt legacy trong giai đoạn chuyển tiếp.
6. Kiểm thử retry, correction giữa upload, restore snapshot cũ/mới và rollback reader/config.

Gold giữ observed values cùng quality flags. Việc fill gaps, scale và tạo tensor phụ thuộc
bundle, thực hiện causal; không chuẩn hóa bằng dữ liệu validation/test hoặc dùng tương lai để làm sạch.

### 4.3. Ingestion, idempotency và phục hồi

- Upload ảnh/manifest hoàn thành và có checksum trước khi enqueue metadata. Crawler có cursor/ledger
  bền vững cho trạng thái upload/publish; retry không tạo logical image mới.
- Kafka chỉ chở metadata/counts. Không quét lại toàn bộ bucket hàng triệu ảnh trong mỗi poll.
- At-least-once delivery, idempotent writes; không tuyên bố exactly-once xuyên HF/Kafka/PostgreSQL.
  Spark `foreachBatch` mặc định chỉ bảo đảm at-least-once cho thao tác ghi, nên phải tự kiểm soát dedup.
  [Tài liệu Spark](https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html#using-foreach-and-foreachbatch).
- HF Bucket API không có transaction bao trùm cả batch upload. Chỉ công bố snapshot sau khi objects
  và manifest đã verified; retry tiếp tục PENDING, không ack nguồn hoặc purge dữ liệu sớm.
  [Tài liệu HF Buckets](https://huggingface.co/docs/huggingface_hub/guides/buckets).
- Lỗi terminal có status/error hoặc `dead_letters` rõ ràng; lỗi mạng/GPU tạm thời được retry.
  Không biến ảnh không đọc được thành counts bằng 0.
- Live và backfill tách topics/checkpoint/state. Minute đã seal không được cộng dồn lại từ raw working set
  đã purge; rebuild lịch sử từ snapshot vào lane riêng, đối soát trước promotion.

### 4.4. Triển khai và nguồn lực

- Local: phát triển, unit/parity tests, Kafka/PostgreSQL integration nhẹ; không chạy Spark local.
- VPS CPU: Kafka, PostgreSQL, Spark, forecast, API và lake timer; giữ giới hạn tài nguyên theo profile budget.
- Máy GPU: YOLO và training khi cần. Chọn máy/provider dựa trên GPU đang có và benchmark;
  kế hoạch này không tự tạo tài nguyên trả phí hay cam kết một nhà cung cấp.
- Worker GPU cần kết nối cả Kafka và PostgreSQL outbox. Kiểm tra advertised listener, DNS và đường hầm/VPN
  từ môi trường worker thật; tên nội bộ Docker `kafka`/`postgres` không dùng nguyên ngoài VPS.
- Dùng kết nối riêng có kiểm soát, read token cho ảnh và write token riêng cho lake; không public DB/broker
  không xác thực, không commit credentials. API dùng auth và route truy cập phù hợp môi trường demo.
- Một VPS là cấu hình nghiệm thu ban đầu, không phải thiết kế HA. Tăng worker/CPU/storage theo số đo;
  chạy nhiều Spark node cần filesystem checkpoint dùng chung và executors truy cập được Kafka/JDBC.

## 5. Các giai đoạn triển khai và điều kiện hoàn thành

Mỗi giai đoạn kết thúc bằng một báo cáo JSON/Markdown có run ID, commit, cấu hình và kết quả.
Thời gian là timebox ước lượng; dependencies và acceptance gates quyết định được đi tiếp hay chưa.

### P0 — Chốt baseline, registry và phạm vi (D1–D2)

- [ ] Kiểm kê services, version, bundles, schemas, lake heads, nguồn ảnh và bằng chứng có sẵn.
- [ ] Chốt cohort 28 camera cho luồng thật; tạo manifest/hash đối chiếu model, dataset, adjacency và ROI.
- [ ] Đối soát 144 nguồn với graph 138 camera và ghi lại danh sách camera khả dụng/thiếu.
- [ ] Kiểm tra endpoint/network/credentials từ GPU worker tới HF, Kafka và PostgreSQL; đo thử một ảnh.
- [ ] Chốt cadence lấy ảnh, SLO dự kiến, hạn nộp thực tế và khung giờ/tài nguyên GPU có thể sử dụng.
- [ ] Định nghĩa stage timestamps và báo cáo kiểm thử; kiểm tra disk trước khi nạp thêm dữ liệu.
- [ ] Đưa entrypoints/cấu hình dùng cho production vào repo chính; tạo source manifest cho tài sản kế thừa.

**Gate G0:** từ một clone `traffic-platform` có thể xác định và kiểm tra đầy đủ artifacts/cohort,
không cần import hoặc hardcode đường dẫn repo cũ. Có baseline và capacity assumptions được ghi lại.

### P1 — Contracts, Bronze và Gold migration (D3–D5)

- [ ] Hoàn thiện camera/cohort registry và cấu hình versioned detector/ROI.
- [ ] Chuẩn hóa ready manifest, timestamp UTC, image identity và checksum; phân biệt bucket registration
  với inventory snapshot thực sự đã ghi nhận.
- [x] Thêm Gold dataset/version và receipts độc lập như mục 4.2; bảo toàn reader/restore của snapshots cũ.
- [ ] Kiểm tra schema, duplicate, sai camera, ảnh hỏng và timestamp không hợp lệ bằng mẫu thật có kiểm soát.
- [ ] Đối soát Bronze manifest với cohort và từng object; một sample chưa đại diện toàn bộ kho ảnh.
- [x] Tạm dừng timer khi deploy migration, backup PG/catalog, shadow publish rồi chuyển cấu hình.

**Gate G1:** mẫu Bronze kiểm chứng được; counts và minute series có đúng layer/schema/receipt;
readback, correction, retry và restore legacy/new snapshots đều đạt. Không mất dữ liệu khi rollback.

### P2 — Nối crawler vào ingestion (D6–D8)

Phạm vi hiện tại theo người dùng là inference bằng checkpoints STGCN/DCRNN/Graph WaveNet đã train.
Các deliverable export dataset/train smoke ở P5 là nhánh nghiên cứu tùy chọn, không yêu cầu train lại
để nghiệm thu data lake phục vụ inference. Không đổi cách chạy inference chỉ trong đợt backup.

- [x] Tạo adapter trong repo chính: verified upload → ready metadata → durable outbox → Kafka images.
- [x] Ghi cursor/ledger và kiểm tra resume khi dừng sau upload nhưng trước publish, và sau Kafka ack
  nhưng trước cập nhật trạng thái nguồn.
- [x] Đối soát số ảnh đã upload, đã publish, đang pending và lỗi theo camera/time range.
- [x] Chạy cohort 28 bằng nguồn fixture qua collector → local object store → Kafka thật;
  kiểm tra metadata trỏ đúng object/checksum, không chứa bytes ảnh.
- [x] Tách replay lịch sử vào backfill. Giữ nguyên `captured_at`; không sửa timestamp để giả dữ liệu mới.
- [ ] Triển khai collector lên VPS và nghiệm thu upload/readback HF thật ở cadence 13 giây,
  restart, coverage liên tục. Probe nguồn đơn lẻ chưa đủ đóng G2.

Bằng chứng và giới hạn: [baseline collector](baselines/collector-20261208.json),
[runbook](COLLECTOR_RUNBOOK.md). Ledger PG giữ spool tối đa 128 MiB/4.096 ảnh pending;
missed/fetch_error/unchanged/backpressure được báo cáo riêng, không dùng ảnh hiện tại lấp lịch sử.

**Gate G2:** restart adapter không bỏ sót hoặc nhân đôi logical images; ảnh chưa upload thành công
không được publish; camera/time coverage có thể báo cáo từ ledger và Bronze.

Bổ sung ngày 2026-12-10: crawler độc lập có spool SQLite/file, Bucket 28 node, verified upload,
API index/outbox atomic, durable retry/cooldown và config không cố định số camera.
Xem [runbook crawler](CRAWLER_RUNBOOK.md). Không đóng gate deploy/HF/coverage bằng tests local.

### P3 — Nối GPU YOLO/ROI thật (D9–D11)

- [ ] Đóng gói worker từ repo chính; pin weights, detector config, ROI và dependencies đã kiểm chứng.
- [ ] Chạy GPU smoke với ảnh thật và golden set đã chọn trước; so sánh counts với pipeline gốc.
- [ ] Giữ đúng resize, thresholds, class mapping, ROI inclusion và max-det policy của dữ liệu train.
- [ ] Chạy consumer group, batch inference và count outbox; commit offsets sau durable write.
- [ ] Xử lý ảnh lỗi/thiếu ROI/sai kích thước có status rõ ràng, không tự dựng ROI mới hoặc bỏ qua lỗi.
- [ ] Đo download/decode/inference/outbox latency, GPU memory và effective images/second.
- [ ] Kill/restart worker giữa batch, kiểm tra retry và logical dedup.

**Gate G3:** Bronze ảnh thật → GPU YOLO/ROI → count Kafka → Silver readback đạt parity;
một ảnh/detector chỉ có một logical result, payload xung đột cùng identity bị phát hiện.

### P4 — Spark, Gold và forecast gần realtime (D12–D14)

- [ ] Từ Kafka counts thật, Spark lưu observations, aggregate và công bố Gold qua writer.
- [ ] So sánh phép tính với bộ oracle cố định cho duplicate, missing, ảnh lỗi, bucket boundary và late events.
- [ ] Đối chiếu Gold rows với minute features dùng trong forecast; giữ revision và detector identity.
- [ ] Nạp bundle 28 node, kiểm tra camera order/graph/class order và preprocessing parity.
- [ ] Warm-up bằng dữ liệu mới đủ history window của bundle; model 60 phút cần được đánh giá rõ coverage
  cửa sổ 60 phút, không lấy forecast bootstrap lịch sử làm bằng chứng live.
- [ ] API trả dự báo, node IDs, origin, horizon, quality và freshness; stale/degraded có lý do rõ ràng.
- [ ] Truy ngược được ảnh/counts → minute revision → tensor hash → forecast và lake snapshot.

**Gate G4:** một origin dự báo thật có input trace đầy đủ, kết quả khớp tham chiếu trong tolerance
đã chốt theo model/runtime, API đọc được; Gold snapshot và tensor tải lại từ HF khớp checksum.
Một nhánh replay ảnh lịch sử phải được gắn nhãn stale/replay, tách khỏi bằng chứng live.

### P5 — Đọc lake cho backfill và tạo dataset (D15–D18)

- [ ] Thêm Spark Batch reader lấy đúng file list từ COMMITTED snapshot, prune theo thời gian/camera;
  không load toàn lake vào RAM trên VPS.
- [ ] Dùng ObjectStore hiện có để download/verify từng batch file vào staging có giới hạn, rồi cho Spark
  đọc Parquet từ filesystem phù hợp. Không giả định đã có Hadoop connector đọc trực tiếp `hf://`.
  Giữ lease/pin files đến khi Spark action hoàn thành; staging phải đọc được từ executors khi chạy nhiều node.
- [ ] Rebuild một khoảng lịch sử vào backfill từ Silver, so sánh counts và Gold logic với oracle.
- [ ] Tạo dataset từ Gold theo snapshot/cohort/node order/history/horizon và quality policy.
- [ ] Export tensors, masks, split thời gian, metadata, lineage và checksums; chạy train smoke từ repo chính.
- [ ] Pin train-only scaler/profile/filter, không dùng future anchors hoặc nhãn reconstructed để tính metric.
- [ ] Giữ ảnh/counts/lake/bundle versions để tái lập cùng dataset; test split không tham gia chọn checkpoint.

**Gate G5:** cùng snapshot và config tạo cùng logical dataset, provenance và masks;
backfill không ảnh hưởng live, legacy snapshots vẫn đọc được. Phải thực sự đọc bytes từ HF/cache trống
trong bài nghiệm thu, không chỉ đọc lại bảng PG đang có.

### P6 — Failure tests, độ bền và scale (D19–D24)

- [ ] Hoàn thiện stage metrics và failure matrix ở mục 7.
- [ ] Chạy soak live 28 camera ít nhất 24 giờ có GPU thật, sau warm-up; ghi rõ downtime nguồn nếu có.
- [ ] Chạy counts/metadata benchmark 144 camera ở cadence mục tiêu ít nhất 2 giờ, burst/recovery và restart.
- [ ] Chạy ảnh thật → GPU ở cadence mục tiêu với cohort có ROI đầy đủ; báo đúng số camera/ảnh độc lập đã dùng.
- [ ] Đo warm/cold cache, backlog, lake lag, latency percentile, CPU/RAM/disk/GPU và tốc độ tăng storage.
- [ ] Kiểm thử restore catalog và operational DB/checkpoint riêng; đo RPO/RTO thực tế.
- [ ] Tuning trong khung tài nguyên đã chốt; đổi cấu hình hoặc kiến trúc phải ghi lại benchmark tương ứng.

**Gate G6:** không có mất dữ liệu logic không giải thích được, conflict không bị bỏ qua, backlog
drain được trong cửa sổ đo và hệ thống phục hồi theo runbook. M2 phải báo rõ ranh giới của từng
benchmark; fixture/metadata load không thay cho kiểm chứng YOLO hoặc forecast model 144 node.

### P7 — Demo, vận hành và báo cáo (D25–D27)

- [ ] Demo HTML/JS nhẹ trong repo chính, phục vụ qua FastAPI: camera, actual/predicted, horizon,
  origin/freshness, quality/missing và trạng thái nguồn.
- [ ] Dữ liệu quan sát tương lai dùng để so sánh dự báo phải là ground truth đã đến đúng thời điểm;
  không trộn kết quả model với số liệu fill hoặc quảng bá forecast lịch sử như live.
- [ ] Hiển thị chỉ số pipeline/lake: outbox pending, camera coverage, Spark progress và last committed snapshot.
- [ ] Runbook cài mới, start/stop, model switch, source replay, backup/restore và xử lý disk/backlog.
- [ ] Tạo kịch bản demo live và replay dự phòng có nhãn rõ ràng, video/screenshot cùng artifact manifest.
- [ ] Hoàn thiện bảng/biểu đồ thực nghiệm, phương pháp đo, giới hạn và hướng mở rộng trong báo cáo.

**Gate G7:** từ một clone mới và artifacts được pin có thể dựng lại demo theo tài liệu;
người xem phân biệt được dự báo, quan sát, missing, live/replay và dataset/model version.

### P8 — Chốt bản nộp và dự phòng (D28–D30)

- [ ] Freeze code/config/artifacts đã nghiệm thu; sửa lỗi blocker, không đổi định nghĩa target/graph sát ngày nộp.
- [ ] Chạy acceptance một lượt trên bản freeze, kiểm tra link và checksum evidence.
- [ ] Chốt release manifest: commit, image/dependency versions, camera cohort, model/graph/detector IDs,
  lake heads, recovery checkpoint và benchmark/report references.
- [ ] Backup ngoài VPS, thử phục hồi theo runbook trong môi trường tách biệt và lưu video demo dự phòng.
- [ ] Rà soát báo cáo với số liệu thực; phân biệt kết quả có thật, mô phỏng, kế hoạch mở rộng và hạn chế.

**Gate G8:** có gói bàn giao và evidence đầy đủ, không còn hạng mục bắt buộc chỉ được đánh dấu đạt bằng lời mô tả.

## 6. Kế hoạch thời gian và thứ tự ưu tiên

D1–D30 là 30 ngày thực hiện tính từ khi bắt đầu kế hoạch, không tự suy ra ngày nộp chính thức.
P0 phải chốt hạn nộp thực tế; nếu ít ngày hơn thì giảm phần mở rộng, không bỏ nghiệm thu lõi.
Nguồn crawl tiếp tục thu thập và báo cáo được viết trong suốt quá trình, không đợi hết P6 mới bắt đầu.

| Khoảng ngày | Công việc chính | Đầu ra cần chốt |
|---|---|---|
| D1–D2 | P0: baseline, registry, artifacts, network và capacity | Baseline + cohort + contracts + scope |
| D3–D5 | P1: Bronze/Gold contracts và migration | Snapshot/version mới đọc/restore được |
| D6–D8 | P2: crawler → ingestion → Kafka | Upload/publish/reconcile có resume |
| D9–D11 | P3: GPU worker thật | Inference parity và retry đạt |
| D12–D14 | P4: Spark → Gold → forecast → API | Origin thật đầu tiên có trace đầy đủ |
| D15–D18 | P5: backfill, dataset export, train smoke | Lake thực sự là nguồn cho xử lý lịch sử/training |
| D19–D21 | P6: failure/recovery và soak 28 camera 24 giờ | Evidence tính đúng và vận hành |
| D22–D24 | P6: workload 144 camera và tuning | Capacity/latency report có ranh giới đo |
| D25–D27 | P7: demo/runbook, hoàn thiện báo cáo | Demo, video, biểu đồ, bản thảo hoàn chỉnh |
| D28–D30 | P8: freeze, acceptance cuối và dự phòng | Gói bàn giao tái hiện được |

Critical path: **G0 → G1 → G2 → G3 → G4 → G5 → G6 → G7 → G8**.
G5 là gate riêng để kết luận lake đã tích hợp cho backfill/training; không đánh dấu hoàn thiện lake
nếu chỉ archive được dữ liệu mà chưa đọc lại để tạo sản phẩm lịch sử.

Nếu chậm tiến độ, ưu tiên theo thứ tự:

1. Luồng 28 camera thật, tính đúng, artifact parity và API freshness.
2. Read/recovery lake, các failure tests thiết yếu và khả năng tái hiện.
3. Benchmark 144 camera ở ranh giới đã nêu rõ, demo nhẹ và báo cáo bằng chứng.
4. M144, so sánh nhiều model/seed hoặc giao diện nâng cao thực hiện sau các mốc bắt buộc.

Không bù thời gian bằng đổi nhãn fixture thành ảnh thật hoặc dùng counts replay để tuyên bố toàn bộ
crawler/HF/GPU đạt throughput đó. Nếu thiếu bằng chứng cho một gate, ghi rõ phần chưa đạt.

## 7. Chiến lược nghiệm thu

### 7.1. Các lớp kiểm thử

| Mã | Bài kiểm thử | Đầu vào | Điều kiện đạt |
|---|---|---|---|
| A01 | Contract/registry | Metadata đúng/sai, 28/138/144 camera lists | Camera/ROI/node order hợp lệ; lỗi không bị bỏ qua |
| A02 | Detector parity | Golden ảnh thật có checksum | Counts/quality khớp policy train trong tolerance được ghi lại |
| A03 | Streaming oracle | Duplicate, null, errors, late events và minute boundaries | Logical counts, revision, mean và masks đúng |
| A04 | Forecast parity | Bundle/tensor cố định | Output khớp tham chiếu theo model/runtime; đổi thứ tự node bị chặn |
| A05 | E2E replay ảnh thật | Ảnh lịch sử, giữ timestamp, lane backfill | Tải ảnh, inference, Gold, forecast/API và lake readback chạy thật; stale được gắn đúng |
| A06 | E2E live 28 | Ảnh mới của cohort đã chốt, sau warm-up | Origin mới, input trace đúng, có coverage/freshness/latency report |
| A07 | Lake history | Snapshot Bronze/Silver/Gold trên HF | Readback checksum, backfill và dataset export khớp logical data |
| A08 | Fault/recovery | Các tình huống ở bảng dưới | Pending được giữ, retry hội tụ, không mất/nhân đôi logical data |
| A09 | Soak | Luồng ảnh thật 28 camera ít nhất 24 giờ | Theo dõi SLO, memory/disk/backlog; mọi sự cố/thiếu coverage có giải thích |
| A10 | Scale counts 144 | Fixture 144 camera có nhịp phát và run ID | Đo CPU/Kafka/PG/Spark/lake, dedup và khả năng drain; không bao gồm YOLO |
| A11 | Scale ảnh/GPU | Cohort ảnh thật có ROI, cache cold/warm tách riêng | Báo effective throughput và số camera thực tế; chỉ công bố E2E 144 khi đủ 144 nguồn hợp lệ |
| A12 | Reproduce/demo | Clone mới, release manifest và pinned artifacts | Có thể dựng, chạy acceptance và phục hồi theo tài liệu |

Unit/parity tests chạy local. Spark và tải dài chạy VPS/CI/GPU đúng vai trò.
Không chạy hai stack đầy đủ trên VPS 4 GB khi chưa đủ headroom; dùng môi trường tách biệt hoặc
maintenance window cho fault tests. DB, topics/lane, checkpoints và output thử nghiệm phải tách
khỏi live; tên run/detector xác định rõ fixtures và replay.

### 7.2. Failure matrix

| Tình huống | Kỳ vọng và bằng chứng |
|---|---|
| Crawler dừng sau upload, trước publish | Reconciliation tìm lại ready image; một image ID được publish idempotently |
| Kafka lỗi hoặc ack tới nhưng process dừng trước cập nhật outbox | Outbox không mất; có thể giao lại nhưng logical result không tăng |
| GPU worker bị kill giữa batch | Offset chưa commit được nhận lại; committed count không tạo bản ghi logic thứ hai |
| Ảnh hỏng/URI thiếu/ROI sai | Terminal status hoặc `dead_letters`, truy được ảnh/camera/lý do; không đếm 0 giả |
| PostgreSQL tạm ngừng | Không commit offsets/checkpoint như thể xử lý đã xong; khôi phục rồi retry |
| Spark dừng giữa inbox, aggregate và checkpoint | Dirty minutes được drain lại; counts/mean/revision hội tụ về oracle |
| HF mất mạng hoặc upload được object nhưng chưa có manifest | Snapshot chưa visible; source receipts chưa ack; lần sau tiếp tục pending |
| Remote object sai checksum hoặc catalog commit lỗi | Không COMMITTED giả; không retire source rows; lỗi có thể đối soát |
| Late correction khi đang upload | Snapshot chứa revision đã chụp; revision mới vẫn pending và được công bố ở commit tiếp theo |
| Retention với dữ liệu mới/dirty/unverified | Không purge; chỉ retire whole bucket đủ điều kiện và ghi seal cùng transaction |
| Replay vào minute đã seal | Không aggregate trên working set thiếu; chuyển quy trình cold rebuild/backfill có audit |
| Mất catalog/checkpoint/host | Restore vào môi trường trống từ artifacts được pin, kiểm tra dữ liệu và API; không restore đè live |

Thử mất checkpoint bằng bản sao/namespace thử nghiệm. Nếu Kafka offsets đã ngoài retention,
job phải dừng với lỗi rõ ràng và dùng workflow replay từ lake; không tắt kiểm tra mất dữ liệu để vượt test.
Catalog restore và operational DB/checkpoint restore là hai bài khác nhau, đều cần bằng chứng.

## 8. Metrics và mục tiêu nghiệm thu

Các ngưỡng dưới là **mục tiêu ban đầu cần xác nhận ở P0**, không phải số đã đo hoặc SLA đã cam kết.
Chốt workload và ngưỡng trước nghiệm thu chính thức; tuning/chỉnh mục tiêu phải ghi version,
không sửa ngưỡng sau bài test chỉ để đổi kết quả fail thành pass.

### 8.1. Định nghĩa phép đo

| Nhóm | Timestamp / metric |
|---|---|
| Nguồn | `captured_at`, thời điểm crawler nhận, `object_ready_at`, upload failure và camera coverage |
| Queue | Image/count Kafka ack, outbox pending/oldest age và consumer lag |
| GPU | Queue wait, download, decode, inference, durable count time; effective images/s, VRAM |
| Spark/Gold | Counts accepted time, minute revision, feature commit time, batch duration và dirty backlog |
| Forecast/API | Origin/minute end, issued time, API observed time, input age, missing/eligible nodes và request latency |
| Lake | Source ready time, COMMITTED time, pending commit count, last success, bytes/files và cache/retention |
| Host | CPU, RSS/available RAM, OOM/restart, disk free/growth và network throughput |

Lưu instrumentation theo image/event ID, camera, lane, run ID và deployment, không thêm tùy ý fields
vào event schema đang `extra=forbid`. Thay đổi contract phải có schema version hoặc dùng bảng/log trace riêng.
Đồng hồ các máy phải được đồng bộ; phát hiện clock skew, không chặn latency âm về 0 để che sai lệch.

`capture_to_forecast` chỉ tính khi xác nhận minute revision tương ứng đã đi vào input window của
forecast; late event không được gán cho một forecast trước đó chưa sử dụng nó.
Với replay, giữ `captured_at` lịch sử, dùng enqueue time riêng để đo xử lý và báo freshness là stale.
Không dùng `API time - origin` để thay cho toàn bộ latency crawler/HF/YOLO.

### 8.2. Các ngưỡng khởi đầu

| Chỉ tiêu | Mục tiêu đề xuất cho workload đã chốt |
|---|---|
| Tính đúng | 0 logical duplicates/conflicts bị bỏ qua; mọi ready image nằm ở success, pending hoặc terminal error có định danh |
| Coverage live 28 | Ít nhất 95% camera-phút eligible trong cửa sổ nominal sau warm-up; denominator là cohort đã chốt trước test |
| Kafka counts ack → minute feature sẵn sàng | p95 ≤ 60 giây ở tải nominal |
| Minute end → forecast issued | p95 ≤ 180 giây, bao gồm finalize delay mặc định 90 giây |
| Ảnh được sử dụng → forecast hiện qua API | p95 ≤ 300 giây với source cadence/coverage đã chốt; báo p50/p95/p99 và số mẫu |
| Lake source ready → COMMITTED | p95 ≤ 30 phút khi nguồn/HF hoạt động bình thường, với timer mặc định 15 phút |
| API | p95 ≤ 1 giây ở 5 requests/s, ghi rõ camera/horizon, response size và thời gian đo |
| Độ bền | Soak 24 giờ không OOM hoặc restart không giải thích được; backlog không tăng đơn điệu ở tải nominal |
| Headroom | Giữ ít nhất 512 MiB RAM khả dụng và 20% disk trống trong profile nghiệm thu; điều chỉnh tải/tài nguyên nếu không đạt |
| Backup/recovery | Đo RPO/RTO thực tế theo backup/checkpoint và kiểm tra dữ liệu sau restore; không tự tuyên bố RPO=0 hoặc một RTO chưa đo |

Các bài injection lỗi báo riêng thời gian gián đoạn và thời gian drain. Không giấu downtime nguồn
trong cửa sổ nominal bằng cách loại camera sau khi xem kết quả. Thiếu mẫu hoặc thiếu timestamp
được ghi là chưa đủ bằng chứng, không tính là pass.

## 9. Chứng minh khả năng mở rộng lên 144 camera

### 9.1. Sizing bằng cadence thay vì chỉ đếm camera

Với `N` camera và một ảnh mỗi `Δ` giây:

```text
Ảnh/giây           = N / Δ
Ảnh/ngày           = N × 86400 / Δ
Ảnh mỗi 15 phút    = N × 900 / Δ
Dung lượng ảnh/ngày = ảnh/ngày × kích thước ảnh trung bình đã đo
```

Workload đã chốt cadence 13 giây (các số theo ngày/15 phút dưới đây là xấp xỉ):

| Cohort | Ảnh/counts mỗi giây | Ảnh/ngày | Ảnh mỗi 15 phút |
|---|---:|---:|---:|
| 28 camera | 2,15 | ~186.092 | ~1.938 |
| 144 camera | 11,08 | ~957.046 | ~9.969 |

Mục tiêu GPU nominal cần có khoảng trống, ví dụ ít nhất `1,3 × N/Δ` effective images/s,
tính cả download/decode/ROI/outbox; FPS model trên ảnh đã nằm trong GPU không thay thế phép đo này.
CPU/DB sizing phải gồm JSON payload, outbox, indexes, minute history, catalog và snapshots.
144 camera/13 giây với raw hot window 48 giờ tương ứng khoảng **1.914.092 raw events** trước
chi phí outbox/index; phải đo bytes/event và disk growth trước khi giữ toàn bộ lượng này trên VPS nhỏ.

Không tải toàn kho ảnh về VPS. Giới hạn cache, staging, batch và in-flight requests;
đặt backpressure khi GPU hoặc HF chậm thay vì tăng hàng đợi trong RAM vô hạn.

### 9.2. Thiết kế benchmark

| Bài | Workload | Kết luận được phép |
|---|---|---|
| B1 | Counts fixture 28 rồi 144 camera, cadence mặc định 13 giây; nominal 144 ít nhất 2 giờ | Năng lực outbox/Kafka/PG/Spark đối với counts; lake cần readback riêng, không có download/inference |
| B2 | Burst 3× nominal trong 10 phút, sau đó về 1× và quan sát ít nhất 20 phút | Backpressure, peak memory và khả năng drain sau burst |
| B3 | YOLO thật với ảnh/checksum/ROI của cohort hợp lệ; tách cold/warm cache | Năng lực download/decode/inference/count publish, chỉ cho số camera/ảnh thực tế đã chạy |
| B4 | Luồng ảnh thật toàn hệ thống ở workload đã chốt | Latency và độ bền E2E tại workload đó |
| B5 | Các bundle fixture N khác nhau và bundle thật đã có | Khả năng vận chuyển tensor/graph N, tách khỏi chất lượng model và khỏi dự báo thật 144 node |

Giữ cùng cấu hình giữa các lượt 28/144 khi muốn so sánh; nếu tăng CPU/GPU/partitions phải báo rõ.
Ghi workers, partitions, batch, trigger, HF region/network, avg image bytes, DB/cache/checkpoint state.
Counts fixture có detector/run identity riêng và output report `fixture=true`; không lẫn vào dataset train thật.

Nếu B2 không drain trong cửa sổ quan sát thì ghi fail và tuning, không kéo dài vô hạn rồi gọi là đạt.
Mỗi bài báo offered rate, achieved rate, pending/error/dead-letter counts và tất cả raw evidence.
Một lượt benchmark 2 phút trước đây không thay cho B1 dài hạn hoặc soak 24 giờ của kế hoạch này.

## 10. Nhánh mở rộng M144 — model dự báo nhiều camera

Nhánh này không chặn M1/M2/M3, trừ khi phạm vi khóa luận được chốt bắt buộc dự báo đủ 144 camera.
Không cần train lại model 28 node chỉ để hoàn thiện hạ tầng.

Điều kiện vào M144:

- Có cohort đúng số camera được công bố, ROI/tọa độ và node mapping được đối soát.
- Có lịch sử đủ coverage và thiết kế split thời gian hợp lệ; số ngày crawl được quyết định theo
  coverage/chu kỳ cần đánh giá, không lấy một số ngày tùy ý làm bảo đảm chất lượng.
- Graph/node order/adjacency khớp dataset; xác định rõ graph khoảng cách hay graph hướng xe chạy.
- Có đủ nguồn lực train/evaluate và thời gian viết/kiểm tra kết quả.

Các bước: inference lịch sử → Gold dataset snapshot → fit preprocessing trên train → train/validation
→ khóa checkpoint → test theo protocol → export bundle → parity → shadow forecast → promotion.
Nếu cohort thực tế là 138 camera thì đóng gói/báo cáo model 138 node, không gọi là model 144 node.

Chỉ nghiệm thu M144 khi bundle thật chạy với đúng node IDs và API phục vụ được toàn cohort;
adapter/weights fixture hoặc API lọc 28 camera không chứng minh một model đã train cho 144 camera.

## 11. Bằng chứng, demo và nội dung báo cáo

Mỗi lượt nghiệm thu lưu một thư mục `data/validation/<run_id>/` trong repo chính:

```text
run_manifest.json          # commit, versions, cohort, artifacts, lane, parameters, mode live/replay/fixture
correctness.json           # expected/actual identities, counts, revisions, parity và checksum
latency.json               # định nghĩa clock/stages, percentiles, sample counts, missing traces
coverage.json              # active cameras, eligible/error/missing camera-minutes
resources.csv              # CPU, RAM, disk, network, GPU theo thời gian
backlog.csv                # outbox, Kafka lag, dirty minutes và lake pending theo thời gian
failure_recovery.json      # injection, recovery timeline, RPO/RTO và reconciliation
lake_readback.json         # snapshot IDs, Gold/Silver heads, catalog checkpoint, verified objects
dataset_provenance.json    # file list, camera/node order, splits, hashes và source snapshots
summary.md                 # PASS/FAIL/NOT RUN, giới hạn và liên kết log/video
```

Tên file là đầu ra cần xây, không phải khẳng định đã tồn tại. Raw logs phải lọc secrets;
bằng chứng lớn giữ ngoài Git với URI/hash, còn bảng kết quả và cách tái tạo nằm trong docs/report.

Đã có `scripts/acceptance/benchmark.py`: counts và ảnh/GPU replay tách riêng, đọc config
28/13 giây; xuất coverage/latency/backlog/resources, correctness và summary theo run ID.
`sample_resources.py` lấy tài nguyên host bổ sung; `vps_counts.sh` chạy counts/Spark 13 giây
trên stack demo VPS/CI riêng. Xem [runbook acceptance](ACCEPTANCE_RUNBOOK.md).
`counts_load_check.py` là entrypoint tương thích, mặc định chỉ tạo plan cho tới khi có `--execute`.
Live E2E/fault/soak đầy đủ và Gold/HF readback vẫn là gate riêng, tái sử dụng
`verify_api.py`, `verify_lake.py`, `vps_smoke.sh`; không gộp counts PASS thành nghiệm thu GPU/live.

Báo cáo tối thiểu gồm:

1. Bài toán, định nghĩa đại lượng đếm/dự báo, cohort và phạm vi 28/144.
2. Kiến trúc production, trách nhiệm Kafka/Spark/GPU/PostgreSQL/lake, contracts và artifact versions.
3. Bronze/Silver/Gold, phương pháp build graph/ROI, xử lý thiếu, chất lượng và tránh leakage.
4. Tính đúng: oracle/parity, idempotency, late data, traceability và recovery.
5. Vận hành: stage latency, freshness, coverage, soak, backlog và tài nguyên.
6. Scale: workload/cadence, cấu hình, offered/achieved throughput, kết quả và bottlenecks.
7. Demo, tái hiện, giới hạn thực nghiệm, single-VPS/HA scope và hướng phát triển.

Kết quả forecasting 28 camera đã có được sử dụng với đúng snapshot/phương pháp; không suy ra
hạ tầng nhanh hơn đồng nghĩa model chính xác hơn. Nếu không train/evaluate lại, ghi rõ tái sử dụng
checkpoint và kiểm chứng triển khai/parity thay vì công bố một thực nghiệm chất lượng model mới.

## 12. Rủi ro, phụ thuộc và phương án xử lý

| Rủi ro / phụ thuộc | Xử lý | Ảnh hưởng phạm vi |
|---|---|---|
| Nguồn 144 khác graph 138/ROI chưa đủ | Chốt registry/cohort sớm, loại/giữ camera có audit; không tự sinh ROI hoặc graph giả | M1 theo 28 đã duyệt; M144 chờ cohort đúng |
| Crawler chỉ ghi ảnh, không có ready protocol | Adapter/ledger/reconciliation trong P2, giữ immutable manifest | Chặn G2 trước khi gọi luồng là tự động |
| GPU thiếu/network không tới Kafka/PG | P0 smoke và tunnel/VPN đúng môi trường worker; benchmark trước chọn batch | Có thể replay ảnh thật có nhãn, nhưng không thay thế nghiệm thu live |
| Policy inference lệch dataset train | Golden parity, detector identity đổi khi policy đổi, giữ artifacts cũ | Chặn G3/G4 thay vì tiếp tục dùng model không tương thích |
| Gold migration làm gãy snapshot/retention | Dataset version mới, receipts đúng destination/revision, shadow publish, backup/rollback | Chặn G1; không sửa metadata cũ để vượt kiểm tra |
| HF chậm/quota/network lỗi | Batch hữu hạn, retry pending, backpressure, đo storage/network | Báo lag thật; không ack/purge khi chưa verified |
| VPS RAM/disk không đủ | Đo bytes/event/growth, giữ ảnh ở HF, bounded workers/cache, scheduling/budget profile | Tăng nguồn lực hoặc thu hẹp workload, không bảo đảm 144 trên mọi cadence |
| Chạy backfill ảnh hưởng live | Lane/checkpoint riêng, quota và lịch chạy; đo trường hợp đồng thời riêng | Giữ live SLO, không trộn benchmark baseline và mixed workload |
| Dữ liệu mới quá ít để train 144 | Tiếp tục crawl ngay từ đầu; định nghĩa split/coverage trước khi train | Giữ M144 riêng; hoàn thành core 28 và scale infra |
| Hạn nộp hoặc ngân sách GPU ngắn hơn giả định | Chốt ở P0; freeze scope, ưu tiên critical path và bằng chứng | Cắt UI nâng cao/so sánh thêm model, không cắt tính đúng và ghi nhãn dữ liệu |

## 13. Quy tắc cập nhật tiến độ và Definition of Done

Mỗi task có trạng thái `TODO`, `IN PROGRESS`, `BLOCKED` hoặc `DONE`, cùng artifact/evidence link,
ngày cập nhật, cấu hình và nguyên nhân khi bị chặn. Checkbox chỉ đánh dấu sau khi gate liên quan đạt.
Các checkpoint chốt scope: D2 baseline, D5 lake contracts, D11 GPU, D14 E2E, D24 acceptance, D27 demo.

Thứ tự thực hiện ngay sau kế hoạch:

1. P0: tạo baseline/cohort manifests, kiểm tra source/GPU/network, chốt workload và thời gian thực tế.
2. P1: thực hiện Gold version/receipts và ready contracts có compatibility tests.
3. P2/P3: nối ảnh thật và GPU bằng các modules trong repo chính.
4. Tiếp tục lần lượt các gates, cập nhật [VALIDATION.md](VALIDATION.md) bằng kết quả mới.

Hệ thống được coi là hoàn thiện trong phạm vi khóa luận khi:

- [ ] `traffic-platform` là repo chính có thể clone, deploy và tái hiện mà không phụ thuộc path repo cũ.
- [ ] Cohort/artifacts/contracts được pin; Bronze → Silver → Gold và lineage đúng quy ước production.
- [ ] M1 đạt với ảnh thật, inference thật, Spark thật, bundle thật, API và readback HF.
- [ ] G5 chứng minh lake dùng được cho backfill/dataset, không chỉ là đầu ra archive.
- [ ] Failure/restore/soak và M2 có evidence; giới hạn của từng phép đo được ghi đúng.
- [ ] Demo/runbook/release manifest/bản backup và báo cáo hoàn chỉnh, không có secrets trong Git.
- [ ] M144 được ghi đạt hoặc chưa thuộc phạm vi nghiệm thu; không dùng synthetic load để thay cho model thật.

Tài liệu liên quan: [kiến trúc production](ARCHITECTURE.md), [thiết kế lake](DATA_LAKE_DESIGN.md),
[runbook lake](DATA_LAKE_RUNBOOK.md), [triển khai](DEPLOYMENT.md), [runbook VPS](VPS_RUNBOOK.md)
và [bằng chứng hiện có](VALIDATION.md).
