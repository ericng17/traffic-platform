# Kiến trúc Traffic Platform

Một pipeline xử lý dữ liệu giao thông dựa trên data lake, dùng chung schema cho 28, 144 hoặc N camera.
Bronze/Silver/Gold mô tả **dữ liệu được lưu**; validate, ROI, YOLO và aggregate là **các bước tính toán**.
Kafka vận chuyển sự kiện, PostgreSQL phục vụ dữ liệu nóng/catalog, HF lưu objects bền vững.

## Kiến trúc mục tiêu theo Bronze / Silver / Gold

Đây là thiết kế logic vừa thống nhất. `minute_features` ở Gold trong thiết kế này;
implementation đang chạy vẫn đặt dataset đó ở Silver, xem bảng đối chiếu bên dưới.
Các mũi tên biểu diễn quan hệ dữ liệu; việc xử lý gần realtime dùng PostgreSQL và Kafka,
không phải mỗi bước đều đợi file trên HF được công bố.

[Ảnh SVG](diagrams/medallion-overview.svg) · [Mã Mermaid](diagrams/medallion-overview.mmd)

```mermaid
flowchart LR
    subgraph bronzeLayer["BRONZE - dữ liệu gốc"]
        rawImages[("`Ảnh gốc trên HF Dataset / Bucket`")]
        imageManifest[("`Metadata ảnh: camera, timestamp, URI, checksum`")]
    end

    imageProcessing["`Validate ảnh, YOLO và áp dụng ROI trên GPU`"]

    subgraph silverLayer["SILVER - counts từng ảnh"]
        imageCounts[("`Counts từng ảnh, detector identity và quality`")]
    end

    timeProcessing["`Spark: deduplicate, kiểm tra chất lượng và aggregate theo phút`"]

    subgraph goldLayer["GOLD - dữ liệu sẵn sàng"]
        minuteSeries[("`Chuỗi phút theo camera, quality và missing flags`")]
        modelOutputs[("`Forecast và tensor đầu vào có phiên bản`")]
    end

    forecastService["`Forecast service: preprocessing causal và model bundle`"]
    servingApi["`Serving PostgreSQL và API`"]

    rawImages -->|"Ảnh theo URI"| imageProcessing
    imageManifest -->|"Định danh ảnh"| imageProcessing
    imageProcessing -->|"Kết quả từng ảnh"| imageCounts
    imageCounts --> timeProcessing
    timeProcessing --> minuteSeries
    minuteSeries --> forecastService
    forecastService --> modelOutputs
    modelOutputs --> servingApi

    classDef bronze fill:#fff3e0,stroke:#a86b28,color:#4d3217;
    classDef silver fill:#edf1f5,stroke:#64748b,color:#1e293b;
    classDef gold fill:#fff8c5,stroke:#a57900,color:#493600;
    classDef compute fill:#e8f2ff,stroke:#3268aa,color:#193c66;
    class rawImages,imageManifest bronze;
    class imageCounts silver;
    class minuteSeries,modelOutputs gold;
    class imageProcessing,timeProcessing,forecastService,servingApi compute;
```

| Tầng | Dữ liệu và mục đích | Bước tạo dữ liệu |
|---|---|---|
| Bronze | Ảnh gốc và manifest có camera ID, timestamp, URI, checksum; giữ nguồn để truy vết và xử lý lại | Crawl, upload và ghi nhận ảnh đã sẵn sàng |
| Silver | Counts từng ảnh, trạng thái lỗi/chất lượng, định danh ảnh và detector | Validate, YOLO, đếm trong ROI, chuẩn hóa và khử trùng |
| Gold | Chuỗi phút đã aggregate/kiểm tra chất lượng, features cho model, forecast và tensor đầu vào | Spark xử lý thời gian; forecast service preprocessing causal và chạy model |

ROI là cấu hình được duyệt cho camera; việc **áp dụng ROI khi đếm** nằm trong job inference.
Cần quản lý phiên bản cấu hình/model và truy ngược từ kết quả inference tới ảnh nguồn.
Trong implementation, `detector_id` xác định chính sách detector; không mặc định đã có một
catalog ROI/version độc lập đầy đủ cho mọi camera mới.

Gold vẫn giữ missing/quality flags. Scaler, seasonal profile và Kalman phụ thuộc model bundle;
không fill cả lịch sử bằng thông tin tương lai hoặc đổi null thành số 0 để gọi dữ liệu là sạch.
Counts theo phút hiện là **trung bình counts của ảnh hợp lệ**, không phải tổng counts của các ảnh.

Ảnh Bronze tiếp tục ở HF Dataset/Bucket hiện có; manifest tham chiếu URI/hash.
Không cần copy toàn bộ ảnh sang bucket derived chỉ để đổi tên tầng.

## Luồng đang triển khai và các kết nối còn thiếu

Sơ đồ ghi lại deployment theo [kết quả nghiệm thu đã lưu](VALIDATION.md).

[Ảnh SVG](diagrams/current-deployment.svg) · [Mã Mermaid](diagrams/current-deployment.mmd)

- Xanh: thành phần hoặc dữ liệu đã có; không đồng nghĩa mọi nguồn camera đã được nối.
- Cam: code/thành phần đã có hoặc chạy bên ngoài, cần nối nguồn crawl và GPU thật vào deployment.
- Xám: job hoặc ứng dụng cần bổ sung.
- Nét liền: luồng đã có/đã kiểm chứng hoặc ảnh đã được lưu ở nguồn.
- Nét đứt: kết nối cần hoàn thiện; không coi là luồng đã chạy trên VPS.

```mermaid
flowchart TB
    subgraph sourceLayer["Nguồn dữ liệu"]
        cameras["`28 / 144 / N camera`"]
        crawler["`Crawler: cần nối thông báo ảnh mới`"]
        historicalCounts["`Counts lịch sử thật của 28 camera`"]
    end

    subgraph hfStorage["HF: lưu trữ bền vững"]
        rawImages[("`Dataset / Bucket ảnh hiện có`")]
        lakeObjects[("`traffic-lake: Bronze / Silver / Gold`")]
    end

    subgraph gpuLayer["Máy GPU"]
        yoloWorker["`YOLO và ROI workers`"]
    end

    subgraph cpuLayer["VPS CPU / Docker Compose"]
        imageIngress["`Image API / manifest watcher`"]
        imageTopic["`Kafka: images`"]
        countTopic["`Kafka: counts`"]
        sparkStream["`Spark Structured Streaming: local 1 core`"]
        postgres[("`PostgreSQL: hot data và lake catalog`")]
        forecastService["`Forecast service: STGCN 28 node`"]
        inputArchive[("`Volume: tensors và checkpoints`")]
        lakeWriter["`Lake writer: mỗi 15 phút`"]
        servingApi["`API: forecast, quality và freshness`"]
    end

    subgraph consumers["Các phần cần bổ sung"]
        application["`Dashboard / ứng dụng`"]
        offlineJobs["`Spark backfill / tạo dataset train từ lake`"]
        modelBundle["`Bundle forecast cho graph 144 node`"]
    end

    cameras --> crawler
    crawler -->|"Upload ảnh hiện có"| rawImages
    crawler -.->|"Sau upload: ready metadata"| imageIngress
    imageIngress -.->|"Outbox và dispatcher"| imageTopic
    imageTopic -.->|"Metadata ảnh"| yoloWorker
    rawImages -.->|"Tải bytes theo URI"| yoloWorker
    yoloWorker -.->|"Outbox và dispatcher"| countTopic

    historicalCounts -->|"Import qua outbox"| countTopic
    countTopic --> sparkStream
    sparkStream -->|"Ghi counts và minute features"| postgres
    postgres <-->|"Đọc features và ghi forecast"| forecastService
    forecastService -->|"Lưu tensor đã dùng"| inputArchive
    sparkStream -->|"Ghi checkpoint"| inputArchive
    postgres -->|"Đọc forecast"| servingApi
    servingApi -.-> application

    postgres <-->|"Đọc records và ghi catalog"| lakeWriter
    inputArchive -->|"Chỉ đọc tensor NPZ"| lakeWriter
    lakeWriter -->|"Upload, đọc lại và xác minh checksum"| lakeObjects

    lakeObjects -.->|"Đọc snapshot đã commit"| offlineJobs
    offlineJobs -.->|"Xuất dataset, train và export"| modelBundle
    modelBundle -.->|"Nạp bundle đúng graph"| forecastService

    classDef ready fill:#e8f5e9,stroke:#2e7d32,color:#173c1d;
    classDef pending fill:#fff3e0,stroke:#d97706,color:#673800;
    classDef planned fill:#f1f3f5,stroke:#868e96,color:#343a40;
    class cameras,historicalCounts,rawImages,lakeObjects,imageTopic,countTopic,sparkStream,postgres,forecastService,inputArchive,lakeWriter,servingApi ready;
    class crawler,imageIngress,yoloWorker pending;
    class application,offlineJobs,modelBundle planned;
```

`Kafka images` và `Kafka counts` là hai topics của **cùng Kafka broker**.
Các cạnh ghi Kafka qua outbox đều có dispatcher chờ broker ack trước khi đánh dấu đã gửi.
Image API và API dự báo là hai chức năng của cùng ứng dụng FastAPI; manifest watcher là
một tiến trình riêng có thể dùng thay cho việc crawler gọi API.

PostgreSQL là **một instance** chứa outbox, `count_events`, `minute_features`, `forecasts`,
`forecast_state` và các bảng `lake_*`. Forecaster đọc chuỗi phút từ PostgreSQL;
API đọc forecast tại đây. Độ trễ dự báo không phụ thuộc chu kỳ upload HF 15 phút.

Lake writer đọc dữ liệu từ PostgreSQL và tensor NPZ trên volume, upload objects/manifest,
đọc lại để kiểm tra checksum, rồi ghi COMMITTED và source receipts trong catalog.
Spark checkpoints vẫn ở volume VPS; cạnh volume → lake writer chỉ áp dụng cho tensor inputs.

### Đối chiếu thiết kế mục tiêu với implementation

| Dữ liệu / kết nối | Đang chạy | Theo thiết kế mục tiêu |
|---|---|---|
| Ảnh gốc | HF Dataset/Bucket hiện có | Bronze, tiếp tục tham chiếu ảnh hiện có |
| `image_manifests` | Bronze | Bronze |
| `counts` từng ảnh | Silver | Silver |
| `minute_features` | Silver | Gold khi có hợp đồng dataset/version và migration tương ứng |
| `forecasts`, `forecast_inputs` | Gold | Gold |
| Nguồn mới → image Kafka → GPU YOLO | Chưa nối deployment | Ingestion tự động sau upload ảnh |
| Lake → Spark backfill / dataset train | Chưa có job tích hợp | Đọc snapshot lịch sử đã commit để tái xử lý và huấn luyện |

Đây là thay đổi **tài liệu và sơ đồ**. Chưa đổi `DEFINITIONS`, schema, receipts hay keys của
objects đã upload. Chuyển dataset sang tầng khác cần migration/version rõ ràng để giữ đọc được
các snapshot cũ; không chỉ đổi tên folder hoặc sửa layer của một dataset đã commit.

### Mở rộng camera và triển khai tính toán

- Cùng schema và topic/lane dùng cho N camera; `camera_id` là giá trị trong record.
- YOLO chạy trên máy GPU ngoài VPS; tăng workers cùng consumer group khi đủ Kafka partitions.
- Spark hiện dùng `local[1]` trên VPS 2 vCPU / 4 GB, chưa phải cluster nhiều máy.
- STGCN 28 node đang phục vụ; DCRNN 28 node đã kiểm chứng. Graph WaveNet có adapter,
  không đồng nghĩa cả ba model đang chạy hoặc đã có model 144 node.
- Bundle mới phải khớp graph, node order, scaler, detector identity và preprocessing.
  Tăng camera ở tầng dữ liệu không tự mở rộng graph của model 28 node.

Đã kiểm chứng counts lịch sử thật 28 camera → Kafka → Spark → forecast/API → HF lake.
Test fixture/load cho 144 camera là bằng chứng riêng, không phải ingestion YOLO thật của 144 camera.
Xem [VALIDATION.md](VALIDATION.md), [runbook VPS](VPS_RUNBOOK.md) và
[runbook data lake](DATA_LAKE_RUNBOOK.md) để đối chiếu bằng chứng và vận hành.

## Nguồn và định danh

`ImageEvent` chứa `image_id`, `camera_id`, `captured_at` có timezone, `image_uri`, optional
`image_sha256`, và `row_index`/`image_column` khi ảnh embedded trong Parquet.
Manifest cũ giữ `source_image_id` và ánh xạ `source_checksum` thành image SHA256.
Thứ tự class cố định: `2-wheel vehicles`, `bus`, `car`, `truck`.

Dataset: `hf://datasets/owner/repo@FULL_COMMIT_SHA/path`.
Bucket: `hf://buckets/owner/bucket/path`, checksum ảnh bắt buộc, path append-only.
Bucket không có versioning như Dataset; không ghi đè ảnh đã publish.
Nguồn phải cung cấp camera mapping và timestamp; pipeline không đoán theo thứ tự file.

Crawler hoàn tất upload ảnh/part rồi mới phát metadata. Có hai giao diện:

1. POST `/images` sau upload, với Bearer token; cùng image ID/payload có thể retry.
2. Ghi immutable ready manifest, sau đó thêm URI/hash vào một index nhỏ;
   `watch --index ...` chỉ publish các parts chưa hoàn thành.

Index luôn đọc mới; parts được cache. Không listing lại toàn bộ hàng triệu ảnh mỗi 20 giây.
Collector cần giữ tiến độ upload/publish và đối soát; repo không quản lý lịch crawl của nguồn bên ngoài.

## Semantics từng bước

- Images được commit vào PostgreSQL outbox trước khi trả HTTP 202.
- Dispatcher chờ Kafka ack rồi mới đánh dấu sent. Crash giữa ack/commit có thể giao lại.
- YOLO consumer chỉ commit Kafka offsets sau khi ghi counts vào outbox.
- `event_id = SHA256([image_id, detector_id])`. Payload khác cho cùng ID bị chặn.
- Spark lưu raw counts theo event ID; duplicate deliveries không tăng sample count.
- Kafka consumer group ID chứa lane và detector ID; đổi detector có thể replay ảnh theo Kafka retention.
  Replay ảnh cũ hơn retention dùng `publish --manifest ... --replay-id NEW_RUN_ID`;
  giữ nguyên image identity và đổi detector ID khi thay chính sách inference.

Đây là transport at-least-once với ghi kết quả idempotent, không tuyên bố transaction
exactly-once xuyên Kafka/PostgreSQL/object storage.

## Spark và chất lượng phút

Một Spark streaming query mỗi lane, micro-batch mặc định 20 giây. Executors validate JSON,
ghi raw observations và đánh dấu các bucket bị thay đổi trong một transaction mỗi partition.
Spark JDBC đọc tối đa 4096 dirty buckets mỗi lượt, aggregate phân tán và upsert features.
Chỉ clear dirty bucket khi cardinality raw hiện tại trùng snapshot đã aggregate.
Kafka checkpoint chỉ tiến sau khi drain xong các dirty buckets.

Bucket là `[minute_end-60, minute_end)`. Counts là mean các ảnh status `ok`.
Phút không có ảnh hợp lệ có counts null, không đổi thành 0. Quality đủ điều kiện khi:
ít nhất hai ảnh hợp lệ, span ít nhất 10 giây và không có ảnh lỗi.
Flag `max_det_reached` được giữ trong raw payload; không tự thay chính sách labels của bộ train.

Không dùng watermark để loại backfill hoặc dữ liệu trễ. Đổi lại, cần quản lý retention DB
và benchmark chi phí lưu raw counts khi tăng throughput. Kafka retention mặc định 7 ngày;
lake retention đã có plan/apply và đã bật timer trên VPS. Raw counts chỉ retire khi toàn bucket
đã remote-verified, không dirty và đủ tuổi; seal chặn late replay aggregate trên tập raw đã bị xóa.
Minute history và forecast mới nhất được giữ. Chính sách chi tiết ở [DATA_LAKE_RUNBOOK.md](DATA_LAKE_RUNBOOK.md).

## Forecast

Bundle ghim checkpoint, node order, adjacency, scaler và preprocessing parameters.
Các tham số dùng chung được giữ đúng model cũ; không đổi graph khi load checkpoint.
Bootstrap replay dữ liệu đến cutoff đã chọn để khôi phục filter state và history.
Export kiểm tra các bước cuối history khớp `dataset.npz` trong tolerance float32.

Scheduler chỉ dùng features có minute end không vượt `now-finalize_delay`.
Nó tiến state tuần tự, tạo cả bước thiếu theo profile/filter quá khứ.
Giữ input observed mean kể cả quality chưa đủ làm target, giống pipeline training.
Window tensor được lưu trước transaction kết quả DB. Forecast mặc định chỉ xuất origin mới nhất,
không tạo hàng nghìn dự báo lịch sử sau thời gian dừng; train/evaluation offline vẫn ở repo riêng.
Khi mọi node đều quá 30 phút không quan sát, không phát forecast mới; API cho biết dữ liệu cũ.

Dữ liệu trễ sửa các phút đã đi qua sẽ khiến filter/history được dựng lại từ bootstrap.
Forecast đã phát giữ nguyên; origin tiếp theo sử dụng state đã sửa.
Những phút nằm trong bootstrap là snapshot cố định: muốn sửa phải export bundle/bootstrap mới.
Mỗi deployment dùng advisory lock; có thể chạy nhiều model/deployment nhưng cùng deployment tiến tuần tự.

API lọc 28 camera từ model 144 vẫn suy luận trên đủ 144 inputs.
Model 28 chỉ phục vụ đúng 28 ID dù tầng dữ liệu nhận thêm camera.
Freshness API tính từ origin; quality missing/eligible được xuất riêng, không suy ra confidence interval.

## Data lake và phục hồi

Raw images ở HF hiện có. Implementation hiện tại công bố Bronze manifests, Silver counts/minutes
và Gold forecasts/tensors vào `ericng17/traffic-lake` qua `lake-cycle` mỗi 15 phút.
PostgreSQL catalog quản lý schema, objects, delta snapshots, jobs và remote receipts.
File chỉ được reader nhìn thấy khi snapshot COMMITTED sau khi xác minh bytes từ HF.
`lake-read` khử trùng theo logical key hoặc chọn revision minute lớn nhất; có giới hạn rows/bytes.
`lake-restore-catalog` phục hồi catalog từ checkpoint và manifest trên HF, không phục hồi toàn bộ
operational outbox, seals, Kafka offsets hoặc Spark checkpoint.

File Parquet có schema cố định, bao gồm kiểu counts ngay cả khi cả batch lỗi.
Quy ước đưa minute series sang Gold là thiết kế mục tiêu ở đầu tài liệu, chưa được migrate trên VPS.

Lệnh legacy `archive` đánh dấu cờ `archived` sau khi ghi file + fsync + atomic rename. Crash trước DB commit có thể
để lại file đã ghi; tên theo content identity cho phép retry. Archive flag chỉ chứng minh
file trên volume đã có, không chứng minh HF sync đã hoàn tất.

PostgreSQL và Spark checkpoint nằm trên persistent Docker volumes của VPS.
Không dùng HF Bucket làm Spark checkpoint mặc định khi chưa kiểm chứng filesystem semantics.
Backup dừng timer lake và Spark/forecast/dispatcher trước khi chụp DB + checkpoint/lake để có điểm nhất quán.
Khi mất checkpoint, cần giữ raw inbox/outbox hoặc khôi phục từ archive; replay có thể
tốn thời gian nhưng khóa idempotency giữ counts không bị nhân đôi.
`replay-counts --parquet ... --replay-id RESTORE_ID` tạo đợt delivery mới từ archive,
kể cả khi outbox cũ còn đánh dấu đã gửi; retry cùng replay ID vẫn idempotent.
Minute đã seal ở live lane sẽ chặn re-ingest; dùng lane backfill riêng hoặc workflow rebuild từ lake.

PostgreSQL là phần dùng chung có thể trở thành bottleneck; cấu hình này ưu tiên 144 camera
và khả năng chứng minh scale GPU workers. Không có cam kết throughput trước benchmark VPS.
