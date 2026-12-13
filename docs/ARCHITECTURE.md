# Kiến trúc Production - Traffic Platform

Kiến trúc production thống nhất cho hệ thống nhận ảnh từ 28, 144 hoặc N camera, tạo chuỗi thời gian
và phục vụ dự báo gần realtime. Bronze/Silver/Gold là các tầng dữ liệu; YOLO, Spark và
forecast service là các thành phần tính toán tạo ra dữ liệu giữa các tầng.

[Ảnh SVG](diagrams/production-architecture.svg) · [Mã Mermaid](diagrams/production-architecture.mmd)

[Sơ đồ tổng quan để trình bày (PNG)](diagrams/traffic-platform-overview.png) ·
[Bản vector (SVG)](diagrams/traffic-platform-overview.svg)

```mermaid
flowchart TB
    subgraph sourceLayer["Nguồn giao thông"]
        cameras["`28 / 144 / N camera`"]
        crawler["`Crawler: thu thập ảnh và metadata`"]
    end

    subgraph lakeStorage["Data lake trên Hugging Face"]
        bronzeData[("`BRONZE: ảnh gốc và manifest ảnh`")]
        silverData[("`SILVER: counts từng ảnh, detector identity và quality`")]
        goldData[("`GOLD: chuỗi phút, forecast và tensor đầu vào`")]
    end

    subgraph ingestionLayer["Ingestion và message broker"]
        imageIngress["`Image API / ready manifest watcher`"]
        imageTopic["`Kafka images: metadata và URI ảnh`"]
        countTopic["`Kafka counts: kết quả từng ảnh`"]
    end

    subgraph gpuLayer["GPU workers"]
        yoloWorkers["`Validate ảnh, YOLO và đếm trong ROI`"]
    end

    subgraph processingLayer["Xử lý và phục vụ gần realtime"]
        sparkStreaming["`Spark Streaming: deduplicate, quality và aggregate theo phút`"]
        postgres[("`PostgreSQL: dữ liệu nóng, outbox và lake catalog`")]
        forecastService["`Forecast service: STGCN / DCRNN / Graph WaveNet`"]
        persistentFiles[("`Persistent storage: checkpoint, staging và tensor NPZ`")]
        lakeWriter["`Lake writer: upload, verify và commit snapshot`"]
        forecastApi["`API: forecast, quality và freshness`"]
    end

    subgraph offlineLayer["Lịch sử và vòng đời model"]
        backfillJob["`Spark Batch: replay và tính lại lịch sử`"]
        trainingJob["`Tạo dataset theo snapshot và train offline`"]
        artifacts[("`Artifacts có phiên bản: weights, ROI, graph, scaler và preprocessing`")]
    end

    subgraph applicationLayer["Ứng dụng"]
        dashboard["`Dashboard / client`"]
    end

    cameras --> crawler
    crawler -->|"Upload ảnh và manifest"| bronzeData
    crawler -->|"Thông báo sau upload"| imageIngress
    imageIngress -->|"Outbox và dispatcher"| imageTopic
    imageTopic -->|"Consumer group"| yoloWorkers
    bronzeData -->|"Đọc ảnh theo URI và checksum"| yoloWorkers
    artifacts -->|"Weights và ROI"| yoloWorkers
    yoloWorkers -->|"Outbox và dispatcher"| countTopic
    countTopic --> sparkStreaming
    sparkStreaming -->|"Counts và minute features"| postgres
    postgres <-->|"Features và forecast"| forecastService
    artifacts -->|"Bundle đúng graph"| forecastService
    forecastService -->|"Tensor đã dùng"| persistentFiles
    sparkStreaming -->|"Checkpoint"| persistentFiles
    postgres -->|"Forecast mới nhất"| forecastApi
    forecastApi --> dashboard

    postgres <-->|"Records và catalog"| lakeWriter
    persistentFiles -->|"Staging và tensor NPZ"| lakeWriter
    lakeWriter -->|"Metadata ảnh"| bronzeData
    lakeWriter -->|"Counts chi tiết"| silverData
    lakeWriter -->|"Chuỗi phút và sản phẩm model"| goldData

    silverData -->|"Snapshot lịch sử"| backfillJob
    backfillJob -->|"Lane backfill"| postgres
    goldData -->|"Chuỗi thời gian đã công bố"| trainingJob
    trainingJob -->|"Export bundle có phiên bản"| artifacts

    classDef bronze fill:#fff3e0,stroke:#a86b28,color:#4d3217;
    classDef silver fill:#edf1f5,stroke:#64748b,color:#1e293b;
    classDef gold fill:#fff8c5,stroke:#a57900,color:#493600;
    classDef compute fill:#e8f2ff,stroke:#3268aa,color:#193c66;
    classDef messaging fill:#f3e8ff,stroke:#8051ad,color:#46256a;
    classDef storage fill:#e8f5e9,stroke:#2e7d32,color:#173c1d;
    class bronzeData bronze;
    class silverData silver;
    class goldData gold;
    class cameras,crawler,imageIngress,yoloWorkers,sparkStreaming,forecastService,lakeWriter,forecastApi,backfillJob,trainingJob,dashboard compute;
    class imageTopic,countTopic messaging;
    class postgres,persistentFiles,artifacts storage;
```

## Tổ chức data lake

| Tầng | Dữ liệu |
|---|---|
| Bronze | Ảnh gốc và manifest: camera ID, timestamp, URI, checksum, nguồn dữ liệu |
| Silver | Counts từng ảnh, trạng thái inference, quality và định danh detector/ROI |
| Gold | Chuỗi phút đã chuẩn hóa và aggregate, quality/missing flags, forecasts và tensor đầu vào |

HF Dataset/Bucket lưu objects bền vững; PostgreSQL lưu catalog: schema, file URI, checksum,
partition, snapshot, trạng thái commit và lịch sử job. Ảnh Bronze có thể ở bucket/dataset nguồn;
manifest tham chiếu URI và checksum, không cần sao chép ảnh để gom vào một bucket duy nhất.

ROI là cấu hình có phiên bản theo camera, được áp dụng trong job inference. `detector_id`
phải xác định đúng weights và chính sách đếm. Artifact forecast gồm weights, graph, node order,
scaler và preprocessing; các kết quả tham chiếu đúng artifact đã sử dụng.

## Luồng từ ảnh đến dự báo

1. Collector 28 camera chụp theo lịch 13 giây, giữ bytes chưa upload trong spool PostgreSQL,
   upload vào prefix Bronze riêng và readback SHA256. Sau đó commit ready metadata và trạng thái
   nguồn vào outbox cùng transaction. Image API/ready-manifest watcher vẫn nhận nguồn manifest khác.
2. Image ingress ghi PostgreSQL outbox; dispatcher chuyển metadata/URI vào topic Kafka images
   và chờ broker acknowledgement. Bytes ảnh ở HF.
   Collector giữ Kafka receipt trong ledger cùng transaction với outbox `sent_at`, phục vụ
   restart và đối soát kể cả khi hot outbox đã được retention. Xem [runbook collector](COLLECTOR_RUNBOOK.md).
3. GPU workers cùng consumer group tải ảnh theo URI, xác minh checksum, validate ảnh, chạy YOLO
   và đếm trong ROI. Kết quả từng ảnh được ghi outbox rồi phát vào topic Kafka counts.
4. Spark Structured Streaming nhận counts, validate/deduplicate, cập nhật observations và
   aggregate minute features vào PostgreSQL. Counts chi tiết là dữ liệu Silver; chuỗi phút
   đã chuẩn bị cho model là dữ liệu Gold.
5. Forecast service đọc cửa sổ lịch sử từ PostgreSQL, áp dụng preprocessing causal theo bundle,
   chạy model và ghi forecast. Tensor thực tế đã dùng được lưu để truy vết.
6. API đọc forecast mới nhất từ PostgreSQL và trả kết quả, quality và freshness cho ứng dụng.

Kafka images/counts là hai topics trong cùng hệ thống Kafka. Các cạnh có nhãn outbox trong sơ đồ
đều đi qua outbox PostgreSQL và dispatcher. Image API và API forecast có thể là hai nhóm endpoint
của cùng FastAPI application; watcher là tiến trình ingestion riêng.

PostgreSQL chứa dữ liệu nóng để phục vụ gần realtime và các bảng catalog `lake_*`.
Riêng ảnh lịch sử 28 camera có index bền vững `lake_image_index`: tra camera/thời gian,
URI/checksum/locator và counts gốc. Manifests HF đã pin là nguồn dựng lại index khi mất DB;
chế độ `reference` không yêu cầu thêm bản copy Bronze chuẩn hóa. Xem
[runbook metadata/index ảnh](IMAGE_INVENTORY_RUNBOOK.md).
Lake writer đọc records/tensor để ghi snapshot bền vững lên HF; chu kỳ archive mặc định 15 phút
không chặn luồng dự báo hoặc buộc API đợi HF upload.

## Ghi, đọc và tái xử lý lịch sử

- Lake writer ghi Parquet/NPZ có schema/version và tên theo content hash, upload objects cùng
  manifest, tải lại để xác minh checksum rồi mới chuyển snapshot sang COMMITTED trong catalog.
- Reader lấy file list từ snapshot đã commit; counts deduplicate theo logical key, minute series
  chọn revision phù hợp. Raw images và snapshot cho phép xử lý lại từ nguồn có định danh rõ ràng.
- Spark Batch đọc Silver snapshots để replay hoặc tính lại lịch sử. Lane backfill có topics,
  trạng thái và checkpoint riêng; kết quả được đối soát trước khi đưa vào dữ liệu phục vụ live.
- Job tạo dataset đọc Gold theo khoảng thời gian, camera và snapshot. Train offline tạo bundle
  có phiên bản, sau đó triển khai bundle khớp graph/node order và detector policy.

Scalers/profile/filter chỉ dùng thông tin được phép tại thời điểm dự báo. Missing observations
và quality flags được giữ rõ ràng. Mean counts theo phút được tính từ ảnh hợp lệ;
không cộng counts của nhiều ảnh thành số xe đi qua camera.

## Scale và vận hành

- `camera_id` là giá trị trong record; schema và pipeline dùng chung cho N camera. Kafka partition
  theo camera; tăng partitions và GPU workers theo throughput đo được.
- Spark xử lý streaming và batch trên hạ tầng CPU; tăng tài nguyên/executors theo tải. Checkpoints
  cần persistent filesystem dùng chung khi chạy nhiều node; không mặc định dùng HF làm checkpoint.
- Forecast service là thành phần riêng, nạp STGCN, DCRNN hoặc Graph WaveNet qua model bundle.
  Graph 28 node và graph 144 node dùng bundle tương ứng, không tự đổi số node của checkpoint.
- Catalog, broker state, checkpoint và staging có persistent storage. Retention chỉ dọn dữ liệu
  làm việc sau khi dữ liệu bền vững đã được xác minh và đủ retention window.
- Theo dõi Kafka/outbox backlog, tiến độ Spark, camera coverage, tuổi dữ liệu, chất lượng forecast,
  lake jobs, RAM và disk. Backup operational PostgreSQL/checkpoints và giữ recovery checkpoint
  của catalog ở ngoài máy chạy dịch vụ.

Chi tiết storage/catalog: [DATA_LAKE_DESIGN.md](DATA_LAKE_DESIGN.md).
Quy trình vận hành: [DATA_LAKE_RUNBOOK.md](DATA_LAKE_RUNBOOK.md).
