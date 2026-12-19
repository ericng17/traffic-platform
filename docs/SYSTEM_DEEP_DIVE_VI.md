# Hiểu sâu Traffic Platform — từ một ảnh camera đến một dự báo

Ngày biên soạn: **18/12/2026**. Tài liệu dựa trên code hiện có trong repository này.

Đọc kèm [phòng mô phỏng tương tác](diagrams/system-learning-lab.html). Trang đó chạy offline, dùng dữ liệu minh họa, không kết nối camera, VPS, GPU hoặc HF.

Đừng học bằng cách nhớ tên công nghệ. Với mỗi bước, hãy trả lời: **đầu vào là gì, đầu ra là gì, ai lưu nó, làm sao biết nó đúng, và chết giữa chừng thì tiếp tục thế nào?**

Các số liệu vận hành trong tài liệu là những mốc đã kiểm chứng, có thời điểm và phạm vi. Chúng không phải bộ đếm realtime. Dashboard cho luồng 138 là http://127.0.0.1:8791.

## Cách dùng cẩm nang

| Lượt đọc | Phần | Mục tiêu |
|---|---|---|
| 1 | 1–5 | Tự vẽ được hệ thống và định nghĩa đúng dữ liệu |
| 2 | 6–12 | Hiểu một ảnh đi qua hệ thống và được bảo vệ khỏi mất/trùng ra sao |
| 3 | 13–18 | Hiểu snapshot, truy vấn, preprocessing và model dự báo |
| 4 | 19–25 | Hiểu luồng 138, vận hành, nghiệm thu và cách đọc code |
| 5 | 26–28 | Tự làm bài tập, trả lời phản biện và kiểm tra các hiểu nhầm |

Nếu mới bắt đầu, dừng sau mỗi ví dụ và tự viết lại bằng lời của mình. Chưa cần chạy Docker hoặc inference để hiểu các hợp đồng dữ liệu.

## 1. Hệ thống đang giải bài toán gì?

Hệ thống nhận ảnh từ các camera giao thông, dùng YOLO đếm xe trong vùng quan tâm, tạo chuỗi quan sát theo phút, rồi dùng model không gian–thời gian dự báo các phút tiếp theo. Nó đồng thời lưu dữ liệu và bằng chứng để truy lại một kết quả.

Có hai bài toán machine learning khác nhau:

| Bài toán | Đầu vào | Đầu ra | Thành phần |
|---|---|---|---|
| Đếm xe | Ảnh hiện tại | Bốn số đếm tại thời điểm ảnh | YOLO + ROI |
| Dự báo | Chuỗi số đếm quá khứ của nhiều camera + graph | Số đếm dự kiến trong tương lai | STGCN, DCRNN, Graph WaveNet… |

YOLO không trực tiếp dự báo 60 phút tới. Graph WaveNet không trực tiếp nhận JPEG để tìm xe.

Một hệ thống dự báo hoàn chỉnh còn cần ingestion, lịch lấy mẫu, dữ liệu có identity, xử lý thiếu/lỗi, lưu trữ, truy vấn, API và phục hồi. Data lake cung cấp dữ liệu bền vững và khả năng truy vết cho các phần đó; bản thân việc có data lake chưa chứng minh model dự báo đang phục vụ dữ liệu mới.

### 1.1. “Counts/phút” có nghĩa chính xác là gì?

Một ảnh có thể cho kết quả:

```text
[20 xe hai bánh, 1 bus, 10 car, 2 truck]
```

Đó là các xe YOLO nhận diện và thỏa điều kiện ROI trong **ảnh đó**.

Nếu cùng một ô tô còn trong ROI ở ảnh sau, nó có thể được đếm lại trong ảnh sau. Hệ thống hiện dùng ảnh rời và aggregate mean, không có cơ chế tracking xuyên các ảnh để đếm một xe duy nhất qua vạch.

Vì vậy, target hiện tại nên được mô tả là **số xe trung bình quan sát trong ROI theo phút**, hoặc một đại lượng biểu diễn mức độ giao thông từ ảnh. Chưa đủ cơ sở để gọi nó là lưu lượng vật lý “xe duy nhất/phút”, tốc độ km/h hay mật độ xe/km.

Muốn có các đại lượng đó cần thêm định nghĩa đo, tracking/line crossing hoặc hiệu chuẩn hình học và thời gian thích hợp. Không thể chỉ đổi tên cột `counts` thành “flow” rồi xem như đã đo được flow.

### 1.2. Bốn lớp có thứ tự cố định

Hợp đồng toàn hệ thống là:

```text
index Python:  0                 1    2    3
class:         2-wheel vehicles bus  car  truck
```

YOLO đang có thứ tự class riêng `[car, motorcycle, bus, truck]`; policy ánh xạ bằng `[2, 0, 1, 3]`. Bỏ bước này sẽ cho tensor đúng shape nhưng sai ý nghĩa.

Trong PostgreSQL và DuckDB, truy cập array/list bằng chỉ số SQL thường bắt đầu từ **1**. `counts[1]` trong truy vấn SQL của guide là xe hai bánh, không phải bus.

Nguồn: [contracts.py](/home/eric/personal/traffic-platform/src/traffic_platform/contracts.py:10), [detector-28.json](/home/eric/personal/traffic-platform/config/detector-28.json).

## 2. Repo này có ba phạm vi cần tách rõ

### 2.1. Pipeline hệ thống 28 camera

```mermaid
flowchart LR
    C[28 camera] --> CR[Crawler 13 giây]
    CR --> HF[HF Bucket: ảnh]
    CR --> API[POST /images]
    API --> PG[(PostgreSQL: index + outbox)]
    PG --> D[Dispatcher]
    D --> KI[Kafka images]
    KI --> Y[GPU YOLO + ROI]
    HF --> Y
    Y --> CO[Count outbox trong PostgreSQL]
    CO --> D
    D --> KC[Kafka counts]
    KC --> SP[Spark aggregate]
    SP --> M[(minute_features trong PostgreSQL)]
    M --> F[Forecast service]
    F --> FP[(forecasts)]
    FP --> FA[API và dashboard dự báo]
    PG --> LW[Lake writer]
    M --> LW
    FP --> LW
    LW --> LAKE[HF: Bronze / Silver / Gold]
```

Đây là luồng chính của hệ thống phục vụ dự báo. Lịch sử đã có counts thì được import theo nguồn đã xác minh; không bắt buộc inference lại toàn bộ ảnh lịch sử.

### 2.2. Pipeline inference 138 camera

```mermaid
flowchart LR
    C[Luồng crawler riêng] --> B[Bucket 144node_hcm_traffic]
    B --> S[Scanner theo cohort 138]
    S --> Q[SQLite pending trên hai GPU]
    Q --> Y[YOLO + ROI 138]
    Y --> DB[Checkpoint SQLite]
    DB --> P[Counts Parquet + committed_outputs.json]
    P -. Sao lưu snapshot .-> H[HF Dataset counts]
```

Tên bucket chứa `144` không có nghĩa job inference chọn đủ 144 camera. Job hiện chọn roster 138 camera, chia hai shard, mỗi shard 69 camera.

Luồng này chưa tự đi vào Kafka/Spark/Silver/Gold live của nguồn 28. Việc nó đếm được hàng triệu ảnh không chứng minh `image_count_records` của platform 28 đã có dữ liệu.

Counts và checkpoint đang sinh nằm trên pod trong khi worker chạy. Snapshot đã publish và kiểm chứng trên HF là một bản sao theo thời điểm; nó không tự bao gồm mọi kết quả sinh sau đó.

### 2.3. Nhánh nghiên cứu model

Repo còn chứa MTGNN, DSTFGCN, kế hoạch encoder/graph learner và benchmark chuyển 28 → 138. Đó là mã/thực nghiệm nghiên cứu bổ sung.

Phải phân biệt:

```text
Một kiến trúc có code
→ checkpoint đã train
→ bundle hợp lệ
→ model đã deploy
→ đã chạy trên dữ liệu mới
→ đã đánh giá chất lượng và nghiệm thu
```

Mỗi mũi tên là một điều kiện riêng. File kế hoạch thí nghiệm không phải kết quả thực nghiệm. Inference YOLO trên 138 không đồng nghĩa đã có model forecast 138.

Đọc thêm: [INFERENCE_138_RUNBOOK.md](INFERENCE_138_RUNBOOK.md), [benchmark 28 → 138](experiments/CROSS_NETWORK_28_TO_138_BENCHMARK.md).

## 3. Thành phần nào chạy ở máy nào?

| Nơi chạy | Vai trò | Loại dữ liệu nên giữ |
|---|---|---|
| Máy cá nhân | Phát triển, đọc code, test nhỏ, dashboard giám sát 138 | Source, cấu hình, bằng chứng nhỏ; không mirror định kỳ toàn counts/checkpoint |
| VPS CPU | Crawler 28, API, PostgreSQL, Kafka, Spark, forecast, lake timer | Dữ liệu nóng, ledger/spool có giới hạn, checkpoint và staging cần thiết |
| GPU server/pod | YOLO; có thể chạy training hoặc inference model theo job cụ thể | Batch/cache phục vụ tính toán, checkpoint job; cần backup ra ngoài pod |
| HF Bucket nguồn | Ảnh gốc | JPEG và object metadata |
| HF Bucket lake | Dữ liệu dẫn xuất bền vững | Parquet, tensor NPZ, snapshot manifests |
| HF Bucket backup public | Operational backup đã mã hóa | Ciphertext và receipt tối thiểu |
| HF Dataset inference 138 | Snapshot kết quả job riêng | Counts, checkpoint, manifests, artifacts theo commit |

`/opt/traffic-platform` là đường dẫn checkout trên VPS. Máy cá nhân có thể dùng `/home/eric/personal/traffic-platform`. Hai đường dẫn này không cần giống nhau.

Trong container, `/data` là đường dẫn được mount từ volume hoặc host. Một đường dẫn trong container không tự chứng minh dữ liệu của nó sống sót khi xóa container/pod; phải kiểm tra mount thực tế.

### 3.1. Tên `localhost` phụ thuộc nơi đang đứng

- Trình duyệt trên laptop mở `127.0.0.1` là laptop.
- Shell trên VPS gọi `127.0.0.1` là VPS.
- Process trong container gọi `127.0.0.1` là chính container đó.

SSH tunnel nối một cổng ở laptop tới một cổng trên VPS. Nó không biến laptop thành VPS.

| Giao diện | URL khi đã có kết nối phù hợp |
|---|---|
| Dashboard inference 138 trên máy cá nhân | `http://127.0.0.1:8791` |
| API/forecast trên VPS, thường qua tunnel | `http://127.0.0.1:28000` |
| Dashboard forecast | `http://127.0.0.1:28000/dashboard` |
| Gallery crawler 28, thường qua tunnel | `http://127.0.0.1:28001` |

Ba dashboard/gallery này là ba chức năng khác nhau.

## 4. Công nghệ nào giải quyết việc gì?

| Thành phần | Công việc cụ thể trong repo | Nó không chứng minh điều gì? |
|---|---|---|
| Python crawler | Đến đúng lịch, lấy ảnh, validate, retry, vận chuyển | Không tự tạo dự báo |
| SQLite | Ledger vận chuyển crawler hoặc checkpoint job 138 | Không phải index truy vấn chính của platform 28 |
| HF Bucket | Giữ objects ảnh/lake/backup | Có file trên bucket chưa đồng nghĩa file thuộc snapshot COMMITTED |
| HF Dataset | Kho có revision Git cho snapshot/artifacts | Commit của Dataset khác lake commit trong catalog |
| PostgreSQL | Index ảnh, inbox/outbox, counts nóng, phút nóng, forecasts, catalog | Không lưu toàn bộ JPEG trong bảng chính |
| Kafka | Vận chuyển metadata/count events, offsets và replay hữu hạn | Không phải nơi lưu ảnh, cũng không phải backup lâu dài |
| YOLO/PyTorch | Inference ảnh và inference forecast ở các service tương ứng | Một GPU đang dùng VRAM chưa đủ chứng minh dữ liệu đang tiến |
| Spark Structured Streaming | Đọc count events, ingest, aggregate các phút dirty | Hiện không gọi YOLO hoặc forecast model bên trong Spark job |
| DuckDB | SQL trên đúng file list của một snapshot lake | Không thay cơ chế index/API nóng PostgreSQL |
| FastAPI | Ingress metadata và phục vụ kết quả, auth, metrics | Health OK chưa chứng minh forecast mới |
| Docker Compose | Khởi chạy các service trên host đã chọn | Không tự cung cấp HA hoặc storage bền vững |
| systemd timer/service | Lịch lake/backup/coverage/monitor và giám sát process | Timer active chưa chứng minh lần chạy gần nhất thành công |

NiFi, Flink, Airflow, Hudi, Hive, Trino, ClickHouse, MinIO, lakeFS không phải tất cả đều được triển khai chỉ vì xuất hiện trong một sơ đồ tham khảo. Khi thuyết trình, chỉ gọi một công nghệ là “đang dùng” nếu chỉ ra được code, cấu hình và bằng chứng runtime của nó.

Pipeline hiện tại có mức xử lý theo giây/phút và Spark micro-batch. Hiểu và nghiệm thu luồng hiện có là bước trước khi quyết định có cần thêm engine điều phối/xử lý khác.

## 5. Data lake là gì trong chính hệ thống này?

Có thể xem data lake ở đây gồm bốn phần:

1. **Objects:** bytes ảnh, Parquet, NPZ trên HF.
2. **Hợp đồng:** schema, class order, identity, timestamp và quality.
3. **Catalog/snapshots:** phiên bản dữ liệu nào đã công bố, gồm những file nào.
4. **Cơ chế tin cậy:** checksum, receipts, retry, restore, retention và bằng chứng kiểm tra.

Một bucket chứa nhiều file mà không biết file nào là bản đúng, bản retry hay bản đang upload chưa đáp ứng đầy đủ bốn phần này.

### 5.1. Bronze, Silver, Gold

| Dataset | Tầng | Một row đại diện cho gì? |
|---|---|---|
| `image_manifests` | Bronze | Metadata của một ảnh: ai, lúc nào, bytes ở đâu, checksum/locator |
| `counts` | Silver | Một kết quả xử lý ảnh theo một detector identity |
| `minute_features` | Silver legacy | Một camera–detector–phút theo mapping cũ |
| `minute_series_v1` | Gold | Quan sát mean theo phút, revision, quality, missing |
| `forecasts` | Gold | Một lần phát dự báo của một deployment tại một origin |
| `forecast_inputs` | Gold | Tensor thực tế đã đưa vào model cho lần dự báo đó |

`minute_features` còn ở Silver vì compatibility với snapshot cũ. Gold mới có tên dataset riêng `minute_series_v1`; writer có thể publish cùng nguồn phút sang cả hai, với receipts riêng. Không sửa định nghĩa snapshot cũ để đổi nhãn Silver thành Gold.

Gold quan sát không tự gap-fill mọi phút. Row có `counts=null` sẽ có `missing=true`; một phút hoàn toàn không có count event có thể **không có row**. Muốn tạo tensor đều từng phút cần dựng lịch và xử lý khoảng trống ở bước preprocessing.

Ba tầng không nhất thiết là ba database, ba máy hoặc ba service. Trong repo chúng là các hợp đồng và namespace dữ liệu trên cùng hạ tầng object storage.

### 5.2. Ba nghĩa khác nhau của từ “dataset”

- HF Dataset: một repository trên Hugging Face, có commit revision.
- Lake dataset: tên logic như `counts`, `minute_series_v1`, có các snapshot.
- Training dataset: tensors, masks, graph, scaler, split và metadata dùng để train/evaluate.

Metadata ảnh trên PostgreSQL thuộc bài toán tìm và truy vết từng ảnh. `metadata.json` của training dataset mô tả tensor/split/artifact. Chúng có liên quan qua provenance nhưng không thay thế nhau.

Nguồn mapping đang chạy: [lake_service.py](/home/eric/personal/traffic-platform/src/traffic_platform/lake_service.py:21).

## 6. Theo một ảnh xuyên suốt

Dùng một camera minh họa `CAM_A`, một lượt lấy mẫu và một ảnh nhận lúc `14:00:13.200Z`. Các số đếm dưới đây là ví dụ học tập, không phải kết quả camera thật.

| Chặng | Dữ liệu tạo ra | Nơi giữ tiến độ |
|---|---|---|
| Lập lịch | Camera, scheduled slot, image ID | Ledger crawler |
| Nhận và validate JPEG | Bytes, timestamp nhận, SHA256 | File spool + ledger |
| Upload/readback | Object key và URI đã xác minh | HF ảnh + ledger `uploaded` |
| Gửi `POST /images` | `ImageEvent` | Index PostgreSQL + image outbox cùng transaction |
| Kafka images | Metadata, không có toàn bộ JPEG | Broker log/offset |
| YOLO + ROI | `[24,1,12,2]`, detector ID | Count outbox PostgreSQL |
| Kafka counts → Spark | `CountEvent` hợp lệ, bucket phút bị dirty | Durable count index + raw rows |
| Aggregate | Mean của các ảnh hợp lệ trong phút | `minute_features`, revision |
| Publish lake | Counts/phút/manifest đã readback | COMMITTED snapshot + receipt |
| Forecast | Tensor theo graph/node order, rồi dự báo | Input NPZ + `forecasts` |
| API | Camera/horizon được chọn và freshness/quality | Đọc kết quả đã lưu |

Một ảnh không tự đủ để model dự báo 28 camera. Nó đóng góp vào một phút của một node; model cần lịch sử liên tiếp, thứ tự node và các tham số của bundle.

### 6.1. Hợp đồng `ImageEvent`

Ví dụ rút gọn, SHA được viết mô tả để dễ đọc, **không gửi payload này vào production**:

```json
{
  "schema_version": 1,
  "image_id": "identity-cua-luot-chup",
  "camera_id": "CAM_A",
  "captured_at": "2026-12-18T14:00:13.200000+00:00",
  "image_uri": "hf://buckets/ericng17/28node_hcm_traffic/traffic-platform/images/v1/...jpg",
  "image_sha256": "SHA256_64_KY_TU_HEX_CUA_BYTES_JPEG",
  "row_index": null,
  "image_column": null
}
```

Ảnh embedded trong Parquet sẽ có URI shard và cả `row_index`, `image_column`. `row_index` là vị trí row trong toàn shard, không phải chỉ số reset trong mỗi row group.

### 6.2. Hợp đồng `CountEvent`

```text
image_id       = ảnh nào
camera_id      = camera nào
captured_at    = thời gian quan sát
detector_id    = cấu hình/quy trình đếm nào
event_id       = SHA256(canonical JSON [image_id, detector_id])
status         = ok hoặc error
counts         = bốn số không âm nếu ok; null nếu error
error          = null nếu ok; lý do lỗi nếu error
max_det_reached = có chạm giới hạn số detection hay không
```

`[0,0,0,0]` là một phép quan sát hợp lệ không phát hiện xe. `null + error` là không có phép đếm hợp lệ. Trộn hai trường hợp này sẽ khiến model học rằng “camera hỏng nghĩa là đường trống”.

Nguồn: [ImageEvent và CountEvent](/home/eric/personal/traffic-platform/src/traffic_platform/contracts.py:38).

## 7. Identity: hệ thống biết “cùng dữ liệu” bằng cách nào?

| Identity | Nhận diện điều gì? | Vì sao cần? |
|---|---|---|
| `image_id` | Một ảnh/quan sát nguồn theo quy tắc của adapter | Retry không tạo ảnh logic mới |
| `image_sha256` | Bytes thực của ảnh | Phát hiện hỏng hoặc object bị đổi |
| `detector_id` | Policy/runtime/quy trình đếm | Không trộn các định nghĩa count khác nhau |
| `event_id` của count | Cặp ảnh và detector | Dedup kết quả xử lý |
| `cohort_id` | Roster và metadata cohort đã pin | Không vô tình đổi nguồn của một job |
| `graph_id` | Node order và adjacency | Model dùng đúng mạng camera |
| `dataset_id` | Dataset tensors/metadata đã kiểm chứng | Checkpoint gắn với dữ liệu đã train |
| `model_id` | Manifest bundle và các artifacts liên quan | Biết đúng model đang phục vụ |
| `deployment_id` | Lane + model ID + detector ID trong forecast service | Tách state và kết quả giữa deployments |
| lake `commit_id` | Manifest snapshot lake | Chọn đúng phiên bản dữ liệu logic |
| HF Dataset commit | Revision repository HF | Tải đúng bytes ở đúng version của repository |
| `inventory_id` | Một lần kiểm kê/nạp ảnh lịch sử | Truy vấn và restore đúng scope |

Không nên giả định image ID luôn bằng SHA256 ảnh. Crawler 28 tạo ID từ `[collector_id, camera_id, scheduled_slot]`; job bucket 138 tạo ID từ `[URI, source_xet_hash]`. Adapter lịch sử giữ source ID đã có.

SHA256 tính trên bytes; `digest()` trong repo tính trên JSON canonical: sort key, separator cố định, không cho NaN. Một hash phụ thuộc nội dung được hash; hash file `.npy` khác hash JSON của giá trị ma trận không có nghĩa graph sai.

### 7.1. Retry khác collision

```text
Cùng ID + cùng payload    → đã có, xử lý idempotent
Cùng ID + payload khác    → collision, phải báo lỗi
Khác detector ID          → một định nghĩa kết quả khác, không tự trộn vào chuỗi cũ
```

Ví dụ cùng image ID nhưng đổi camera hoặc timestamp phải bị chặn. Nếu chấp nhận ghi đè âm thầm, một forecast về sau sẽ không còn truy được đúng ảnh đã tạo nó.

SHA256 chứng minh integrity của bytes, không chứng minh YOLO đếm đúng. Một ảnh placeholder cũng có SHA256 hoàn toàn hợp lệ.

## 8. Crawler 28: nhịp 13 giây được thực hiện ra sao?

### 8.1. Cadence không phải window

- Cadence 13 giây: nhịp tạo lượt lấy ảnh cho mỗi camera.
- Window 60 giây: khoảng thời gian gom các count observations thành một điểm phút.

13 không chia hết 60. Một phút có thể có 4 hoặc 5 slot, phụ thuộc phase của lịch. Không đặt mẫu số coverage mặc định là đúng 5 ảnh/phút.

Lịch trong spool căn theo Unix time: `floor(now / 13) × 13`. Vòng chạy dùng monotonic clock để hẹn lần tiếp theo, còn timestamp dữ liệu dùng UTC. Khi process quay lại sau downtime, nó ghi khoảng thiếu và tiếp tục slot hiện tại; không lấy ảnh mới rồi gán cho slot quá khứ.

`captured_at` của crawler này thực chất là thời điểm **nhận ảnh UTC**. Endpoint không cung cấp exposure timestamp đáng tin cậy. Vì vậy không nên tuyên bố đây là thời điểm phơi sáng chính xác trên camera; xem chú thích trong `fetch_camera()`.

### 8.2. State machine của một lượt

```mermaid
stateDiagram-v2
    [*] --> planned
    planned --> writing: JPEG hợp lệ và còn dung lượng
    writing --> captured: fsync + rename + ledger commit
    captured --> uploaded: upload và readback SHA256 đạt
    uploaded --> accepted: API xác nhận index bền vững
    accepted --> [*]: xóa JPEG spool
    planned --> fetch_error: nguồn lỗi hoặc JPEG không hợp lệ
    planned --> unchanged: bytes giống lần trước
    planned --> missed: hết slot hoặc camera còn bận
    planned --> backpressure: chạm giới hạn spool
    writing --> quarantined: khôi phục thấy file không đầy đủ
    captured --> quarantined: lỗi vĩnh viễn/collision
    uploaded --> quarantined: API trả lỗi không thể tự retry
```

`captured` nghĩa là ảnh đã nằm an toàn trên disk spool, **chưa phải đã có trên HF**. `uploaded` nghĩa là HF đã readback đạt, **chưa phải platform đã ACK metadata**. `accepted` nghĩa là platform đã lưu index/queue bền vững, **chưa phải đã inference xong**.

### 8.3. Vì sao cần ledger lẫn file spool?

File JPEG là dữ liệu ảnh. Ledger SQLite là sổ tiến độ: ảnh nào đã chụp, checksum nào, bước nào chưa xong, retry lúc nào.

Crawler ghi `.partial`, flush/fsync, rename sang file chính, fsync directory rồi đánh dấu `captured`. Khi restart, nó kiểm các state đang dở và checksum file. Chỉ từ lúc file và ledger bền vững mới có cơ sở phục hồi ảnh đó.

Ảnh còn trên đường truyền hoặc chưa được ghi bền vững khi máy chết vẫn có thể mất. Coverage phải phản ánh khoảng thiếu này; không có cơ chế retry nào tái tạo được một ảnh quá khứ chưa từng nhận.

### 8.4. Các luồng chạy độc lập

Capture pool lấy ảnh nhiều camera; uploader chuyển batch lên HF; sender gửi metadata sau upload. Upload chậm không trực tiếp giữ toàn bộ vòng capture, nhưng backlog sẽ tăng và cuối cùng backpressure sẽ chặn nhận thêm.

Một camera còn bận sẽ được ghi `PREVIOUS_CAPTURE_BUSY` ở slot tiếp theo thay vì tạo thêm vô hạn request chồng lên nó. Có exclusive lease để tránh hai crawler dùng cùng spool.

### 8.5. Giới hạn hiện có trong cấu hình 28

| Tham số | Giá trị trong file config |
|---|---:|
| Capture workers | 16 |
| Upload workers | 2 |
| Timeout request | 8 giây |
| JPEG tối đa | 5 MiB |
| Pending tối đa | 10.000 ảnh |
| Pending bytes tối đa | 1 GiB |
| Dự phòng disk | 512 MiB |
| Upload batch | Tối đa 128 ảnh và 8 MiB |
| Lịch sử ledger | 7 ngày với các state terminal được phép dọn |

Đây là giá trị trong source config; deployment có thể dùng bản cấu hình đã pin riêng. Giới hạn spool không phải giới hạn tổng RAM của cả SDK, decoder và process. Container memory limit cũng có thể dẫn tới OOM kill; nó không phải bằng chứng “sẽ không bao giờ tràn RAM”.

`unchanged` được tách khỏi lỗi kết nối. Ảnh giống lần trước chưa đủ kết luận camera bị treo, nhưng hiện không tạo observation mới được ACK cho slot đó. Policy coverage đang dùng ACK/expected slots nên unchanged vẫn ảnh hưởng coverage.

Nguồn: [crawler.py](/home/eric/personal/traffic-platform/src/traffic_platform/crawler.py), [crawler_runtime.py](/home/eric/personal/traffic-platform/src/traffic_platform/crawler_runtime.py:21), [crawler_spool.py](/home/eric/personal/traffic-platform/src/traffic_platform/crawler_spool.py:89), [crawler-28.json](/home/eric/personal/traffic-platform/config/crawler-28.json), [fetch_camera](/home/eric/personal/traffic-platform/src/traffic_platform/collector.py:118).

## 9. Upload Bucket và công bố ready

Object key của crawler chứa camera, ngày, image ID và checksum. Mục tiêu là mỗi nội dung có một locator ổn định, không ghi đè ảnh khác vào cùng key.

Trình tự cần hiểu:

```text
Kiểm SHA local
→ kiểm object đã tồn tại chưa
→ nếu có: tải lại và so SHA; khác thì collision
→ nếu chưa có: upload
→ tải lại bytes và so SHA
→ mới chuyển state uploaded
→ mới gửi ImageEvent sang API
```

Nếu upload thành công nhưng mất response, lần retry kiểm cùng key và cùng checksum để nhận ra object đã có. Không tạo ảnh logic mới chỉ vì response bị mất.

Một batch upload không được coi là một receipt nguyên khối. SDK có thể chỉ upload một phần; kết quả verification được ghi riêng từng object.

HF Bucket không có cùng cơ chế pin Git commit của HF Dataset. Với Bucket, hệ thống dựa vào expected checksum, key bất biến theo quy ước và kiểm soát một owner cho namespace. Code còn ghi rõ SDK không cung cấp conditional-create primitive để tự bảo đảm chống mọi writer bên ngoài; không nên quảng cáo đây là object lock/WORM tuyệt đối.

Với HF Dataset, URI dạng `hf://datasets/owner/repo@<40-hex-commit>/path` pin một revision. Với nguồn embedded Parquet còn phải có locator row/column. Hai kiểu URI được validate khác nhau trong `ImageEvent`.

Nguồn: [lake_storage.py](/home/eric/personal/traffic-platform/src/traffic_platform/lake_storage.py:55), [crawler_transport.py](/home/eric/personal/traffic-platform/src/traffic_platform/crawler_transport.py:20).

## 10. Metadata PostgreSQL thực sự dùng để làm gì?

Metadata là thông tin nhận diện và định vị dữ liệu. B-tree index là cấu trúc hỗ trợ tìm metadata nhanh. Hai từ “metadata” và “index” có liên hệ nhưng không đồng nghĩa hoàn toàn.

### 10.1. Ảnh lịch sử

`lake_image_index` giữ image ID, camera, timestamp, URI, SHA, locator trong shard, count provenance, status và counts lịch sử. Nó được tổ chức theo `inventory_id`.

Index composite:

```sql
(inventory_id, camera_id, captured_at, image_id)
```

giúp truy vấn một camera trong khoảng thời gian và phân trang theo `(captured_at,image_id)`. Database tìm các row metadata; sau đó reader mới tải JPEG hoặc shard đúng vị trí từ HF.

Không cần quét mọi ảnh trên bucket hoặc đọc cả triệu row Parquet để tìm vài ảnh của một camera trong 10 phút.

### 10.2. Ảnh mới của pipeline 28

- `image_records`: durable identity/payload từng ảnh, khóa `(lane,image_id)`.
- `image_count_records`: durable index từng kết quả count, khóa `(lane,event_id)`.
- Tra counts theo image ID sẽ nối ảnh với các detector results và Silver pointer.

`image_count_records` không phải bản sao của SQLite `images` trên GPU 138. Chúng thuộc hai pipeline khác nhau.

### 10.3. Catalog lake

`lake_commits`, `lake_objects`, `lake_commit_objects` trả lời một câu hỏi khác: **snapshot này gồm các file nào?**

Một object Parquet có thể chứa hàng nghìn ảnh hoặc counts. Catalog quản lý file/snapshot, còn index ảnh giúp lookup từng ảnh. Cần hiểu cả hai cấp để không nhầm rằng có catalog file thì đã có index đầy đủ từng ảnh.

### 10.4. Vì sao index không chỉ để trên HF?

Index nóng PostgreSQL phục vụ lookup nhỏ, transaction và join nhanh. Manifest trên HF giữ metadata bền vững để audit/rebuild. Nếu mất PostgreSQL, phải có khả năng khôi phục index từ nguồn đã pin hoặc backup; nếu chỉ giữ duy nhất một index local thì cloud có JPEG nhưng hệ thống vẫn khó vận hành lại.

Historical inventory 28 có chế độ `reference`: dùng nguồn/manifests HF đã pin để phục hồi, không nhất thiết copy lại toàn bộ ảnh hoặc tạo thêm một bản Bronze chuẩn hóa cho mọi part. `COMMITTED + reference` cần được đọc đúng theo hợp đồng này.

Nguồn: [image_index.py](/home/eric/personal/traffic-platform/src/traffic_platform/image_index.py:18), [live_image_index.py](/home/eric/personal/traffic-platform/src/traffic_platform/live_image_index.py:8).

## 11. PostgreSQL outbox và Kafka: tại sao dùng cả hai?

### 11.1. Khoảng hở nếu ghi riêng lẻ

Giả sử API làm hai hành động không liên kết:

```text
Ghi ảnh vào PostgreSQL
→ process chết
→ chưa gửi Kafka
```

Ảnh tồn tại trong index nhưng worker không nhận sự kiện. Đảo thứ tự cũng có khoảng hở: Kafka nhận rồi, PostgreSQL chưa có index.

Trong repo, `record_image` và tạo image outbox xảy ra trong **cùng transaction PostgreSQL**. API ACK sau transaction đó. Dispatcher chịu trách nhiệm gửi phần pending sang Kafka.

```mermaid
sequenceDiagram
    participant C as Crawler
    participant A as API
    participant P as PostgreSQL
    participant D as Dispatcher
    participant K as Kafka
    C->>A: POST ImageEvent
    A->>P: BEGIN; ghi image_records và outbox
    P-->>A: COMMIT
    A-->>C: 202, indexed=true, queued=true/false
    D->>P: Lấy outbox pending
    D->>K: Produce metadata
    K-->>D: Delivery acknowledgement
    D->>P: Đánh dấu sent_at
```

ACK HTTP 202 ở đây không có nghĩa YOLO đã xong. `queued=false` với cùng payload có thể chỉ nghĩa ảnh đã được đăng ký trước đó; `indexed=true` vẫn là điều kiện ACK bền vững mà crawler kiểm.

### 11.2. Trùng vẫn có thể xảy ra ở đâu?

Nếu Kafka đã nhận nhưng process chết trước khi transaction `sent_at` commit, dispatcher sẽ gửi lại. Producer idempotence giúp trong phạm vi producer protocol; nó không biến PostgreSQL và Kafka thành một distributed transaction duy nhất.

Vì vậy nên mô tả hệ thống là **có thể giao lại sự kiện, downstream xử lý idempotent bằng identity và transaction**. Không tuyên bố “mọi tầng exactly-once tuyệt đối”.

Worker cũng ghi count outbox trước khi commit Kafka image offset. Chết sau count outbox nhưng trước offset commit sẽ replay ảnh. Lần sau worker tra identity đã có để tránh tính/ghi trùng ở các trạng thái được hỗ trợ.

### 11.3. Kafka mang gì?

```text
traffic.live.images.v1    → ImageEvent
traffic.live.counts.v1    → CountEvent
traffic.backfill.images.v1 / counts.v1 → lane lịch sử riêng
```

Khóa message là camera ID để các message cùng camera được route nhất quán theo partition. Kafka chỉ bảo đảm thứ tự trong từng partition, không bảo đảm thứ tự toàn bộ 28 camera.

`partition`, `Spark partition`, số GPU và số camera là bốn khái niệm khác nhau. Tăng partitions không tự sinh thêm GPU hoặc làm model tự hỗ trợ thêm node.

Topic hiện được tạo với retention 7 ngày và replication factor 1. Do đó đây không phải thiết kế broker HA, và Kafka không phải kho lịch sử vô hạn. Lag bằng 0 không chứng minh mọi ảnh lịch sử đã được xử lý nếu metadata cũ đã ra ngoài retention; cần đối soát index/Bronze và replay có kiểm soát.

Nguồn: [Store.enqueue_image](/home/eric/personal/traffic-platform/src/traffic_platform/store.py:109), [bus.py](/home/eric/personal/traffic-platform/src/traffic_platform/bus.py:11), [worker offset commit](/home/eric/personal/traffic-platform/src/traffic_platform/worker.py:269).

## 12. YOLO + ROI: từ pixels đến count event

Worker lấy ImageEvent, tải đúng ảnh, kiểm checksum/decode và aspect ratio ROI, rồi tạo batch cho YOLO. Ảnh không được đưa vào GPU chỉ vì tên file kết thúc bằng `.jpg`.

### 12.1. Vì sao phải có ROI?

Một ảnh có thể chứa nhiều nhánh đường, vỉa hè, bãi xe hoặc vùng không phục vụ nghiên cứu. ROI định nghĩa vùng cần đo. Cùng weights nhưng khác ROI có thể tạo target khác hẳn.

ROI phải approved, có đủ camera, polygon hợp lệ, reference size và count rule. Điểm polygon được chuẩn hóa về `[0,1]`; đổi kích thước cùng tỷ lệ có thể dùng lại, nhưng đổi aspect ratio quá ngưỡng sẽ bị chặn.

Code hỗ trợ:

- Bottom-center của bounding box nằm trong hoặc trên biên polygon union.
- Bounding box có diện tích giao dương với polygon union.
- Hybrid: bottom-center nằm trong, hoặc tỷ lệ overlap đạt threshold.

Không nói tất cả camera đều dùng cùng một rule nếu chưa đọc ROI artifact đã pin. Luồng 28 và ROI 138 có hash/policy riêng.

### 12.2. Một detection được giữ khi nào?

YOLO trả class, confidence, bounding box. Worker áp dụng class-specific thresholds, mapping sang class order chuẩn và ROI rule. Kết quả mỗi ảnh là tổng số detection được giữ ở từng lớp.

Policy hiện có `imgsz=640`, `nms_iou=0.7`, `max_det=300`, FP32. Chạm `max_det` tạo cờ saturation; cờ này không tự biến counts thành 0 hoặc tự chứng minh ảnh đã bị đếm đủ.

### 12.3. Detector ID không chỉ là tên weights

Runtime identity còn gắn policy, versions, precision và hashes của phần code đếm/decode/ROI. Đổi preprocessing hoặc ROI có thể đổi định nghĩa của observation dù vẫn dùng cùng file `.pt`.

CountEvent OK phải có bốn số finite, không âm; error phải có counts null và lý do. GPU/network failure ở những bước retryable phải giữ khả năng thử lại trước khi commit kết quả terminal.

Một count event đã commit là immutable theo image/detector identity. “Correction phút” thường là thêm một ảnh đến trễ, không phải âm thầm thay payload của count event cũ có cùng ID.

Nguồn: [YoloDetector](/home/eric/personal/traffic-platform/src/traffic_platform/worker.py:90), [ROI.counts](/home/eric/personal/traffic-platform/src/traffic_platform/roi.py:67).

## 13. Spark: từ nhiều ảnh thành một điểm phút

### 13.1. Event time và processing time

`captured_at` xác định ảnh thuộc phút nào. Thời điểm worker/Spark xử lý ảnh là processing time. Một ảnh chụp lúc 14:00:26 nhưng đến Spark lúc 14:03 vẫn thuộc phút quan sát cũ.

`minute_end()` trong code tính:

```python
minute_end = (floor(captured_at_epoch / 60) + 1) * 60
```

Bucket mang nhãn kết thúc `14:01:00Z` chứa ảnh trong `[14:00:00Z,14:01:00Z)`. Ảnh đúng `14:01:00Z` thuộc bucket kết thúc `14:02:00Z`.

### 13.2. Ví dụ tính đầy đủ

Chọn phase minh họa có 5 lần nhận ảnh trong cùng phút. Lịch production được căn theo epoch nên phase thực tế có thể khác.

| Giây trong phút | Xe hai bánh | Bus | Car | Truck |
|---:|---:|---:|---:|---:|
| 0 | 20 | 1 | 10 | 2 |
| 13 | 24 | 1 | 12 | 2 |
| 26 | 28 | 1 | 14 | 2 |
| 39 | 24 | 1 | 12 | 2 |
| 52 | 24 | 1 | 12 | 2 |

Mean theo lớp:

```text
two-wheel = (20 + 24 + 28 + 24 + 24) / 5 = 24
bus       = 1
car       = (10 + 12 + 14 + 12 + 12) / 5 = 12
truck     = 2
minute counts = [24,1,12,2]
```

Không cộng thành 120 xe hai bánh/phút. Những ảnh có thể quan sát lại cùng xe.

### 13.3. Quality trong aggregate

```text
valid_images = số count events status=ok
error_images = số count events status=error
span_seconds = timestamp valid cuối − timestamp valid đầu
eligible     = valid_images >= 2 AND span_seconds >= 10 AND error_images == 0
```

Mean chỉ dùng count events OK. Nếu có lỗi, mean của các ảnh tốt còn lại vẫn được giữ nhưng eligible có thể false. Nếu không có ảnh tốt thì counts null.

Cờ `max_det_reached` hiện không nằm trong công thức eligible này. Saturation được giữ để truy vết; muốn thay policy quality theo cờ đó cần thay đổi và kiểm chứng rõ, không tự suy rằng mọi phút chạm giới hạn đều đã bị loại.

Hai ảnh cách nhau 13 giây có thể đủ eligible dù nhiều slot khác bị mất. Lỗi capture trước lúc đăng ký ảnh không nhất thiết tạo CountEvent error. Do đó quality của minute **không thay thế coverage crawler**.

### 13.4. Dirty minutes và revision

Spark không chỉ lấy trung bình của micro-batch mới nhất. Nó ingest count events vào PostgreSQL; các bucket thay đổi được đánh dấu dirty. Sau đó Spark đọc **toàn bộ raw observations của các bucket dirty** qua JDBC và tính lại.

Ví dụ ảnh giây 26 chưa đến:

```text
4 ảnh OK → revision 4 → mean [23,1,11.5,2]
Ảnh giây 26 đến trễ → revision 5 → mean [24,1,12,2]
```

Revision được tính theo cardinality inputs của bucket trong truy vấn aggregate, không dựa vào một số đếm dirty có thể reset sau cleanup. Khi save, chỉ revision mới hơn thay row phút; bước xóa dirty kiểm lại cardinality để không làm mất update đồng thời.

Replay cùng count event không tạo observation mới nên không làm mean bị lệch. Một payload khác với cùng event ID phải bị chặn.

### 13.5. Vì sao không dùng watermark để bỏ ảnh cũ?

Pipeline hỗ trợ backfill và ảnh upload trễ. Code không dùng event-time watermark để tự bỏ lịch sử. Nó recompute các phút bị chạm trong phạm vi raw còn giữ.

Sau retention seal, quy tắc khác: raw của phút đã bị retire nên count đến trễ được dead-letter `RETIRED_MINUTE`, cần workflow rebuild từ lake. Không aggregate một phần mới trên raw đã bị xóa.

Nguồn: [aggregate_frame](/home/eric/personal/traffic-platform/src/traffic_platform/streaming.py:28), [Store.insert_count](/home/eric/personal/traffic-platform/src/traffic_platform/store.py:129), [dirty_query/save_minutes](/home/eric/personal/traffic-platform/src/traffic_platform/store.py:194).

## 14. Publish lake: khi nào mới được nói dữ liệu đã bền vững?

Luồng publish thực tế:

```text
Chọn batch từ PostgreSQL
→ tạo Parquet/NPZ và hashes
→ catalog ghi commit PENDING
→ upload từng object
→ readback kiểm bytes/checksum
→ upload và kiểm snapshot manifest
→ PostgreSQL atomically: COMMITTED + verified objects + receipts
```

HF và PostgreSQL không tham gia một distributed transaction. Code xử lý khoảng hở bằng trạng thái pending, deterministic identity, retry và chỉ cho reader thấy COMMITTED.

| Chết ở thời điểm | Hậu quả hợp lệ | Không được làm |
|---|---|---|
| Chưa upload xong | Pending, giữ nguồn để retry | Đánh dấu archived/COMMITTED |
| Object đã lên HF, manifest chưa xong | Object có thể là orphan | Reader glob thấy nó rồi coi là dữ liệu công bố |
| Manifest đã lên, PG chưa commit | Retry/reconcile pending | Tự suy diễn receipt từ việc “thấy file” |
| PG commit đã xong | Reader thấy snapshot nhất quán | Ghi đè object immutable |

### 14.1. Tên file theo nội dung

Ví dụ object logic:

```text
gold/minute_series_v1/lane=live/date=2026-12-18/<sha256>.parquet
```

Partition ngày UTC giúp loại các file ngoài phạm vi trước khi tải. Mỗi file có thể chứa nhiều camera; không có yêu cầu tạo một partition riêng cho từng camera.

### 14.2. Snapshot không chỉ là một thư mục

Manifest có dataset, lane, bucket, definition, parent, danh sách ADD/REMOVE và checksum. File membership của snapshot được dựng từ parent chain.

Compaction tạo các file lớn hơn và snapshot mới ADD file gộp, REMOVE file nhỏ khỏi **membership**. REMOVE ở đây không nhất thiết xóa bytes trên HF. Snapshot cũ còn cần các file cũ để tái lập.

### 14.3. Receipt dùng để cho phép bước sau

Receipt phải đúng destination, dataset, lane, logical key và revision. Receipt Silver legacy không tự chứng minh Gold đã publish. Receipt của phút revision 4 không đủ cho revision 5. File ở bucket A không đủ để cho phép xóa nguồn khi policy yêu cầu bucket B.

Đó là lý do retention không chỉ kiểm một cờ `archived=true` hoặc `lake_commit_id` cũ.

### 14.4. Gold trên HF và phút nóng PostgreSQL

Trong code hiện tại, forecast service đọc trực tiếp bảng `minute_features` PostgreSQL. Lake writer xuất dữ liệu phút đó thành snapshots Silver legacy/Gold; lake reader có lựa chọn dataset riêng.

`LAKE_MINUTE_DATASET=minute_series_v1` đổi đường đọc **lake minutes**; nó không sửa câu SQL của `forecast.py` thành tải HF mỗi phút.

Thiết kế này cho phép API/model đọc nóng với độ trễ thấp, trong khi bản lạnh được publish theo batch/timer. Một lake timer khoảng 15 phút không nhất thiết bắt forecast phải đợi 15 phút để chạy.

Nguồn: [Lake._finish/_publish](/home/eric/personal/traffic-platform/src/traffic_platform/lake_service.py:164), [lake_catalog.py](/home/eric/personal/traffic-platform/src/traffic_platform/lake_catalog.py:18), [forecast.run_once](/home/eric/personal/traffic-platform/src/traffic_platform/forecast.py:12).

## 15. Đọc dữ liệu lạnh bằng DuckDB

### 15.1. Tại sao không `SELECT` trực tiếp mọi Parquet trong bucket?

Một folder có thể chứa file của snapshot cũ, file đã được compact, revision phút cũ và orphan chưa công bố. Nếu đọc tất cả, cùng một phút có thể xuất hiện nhiều lần hoặc dữ liệu pending có thể lọt vào kết quả.

Luồng đúng trong `lake_query.py`:

```text
Chọn dataset + lane + destination + COMMITTED commit
→ dựng chính xác file membership
→ loại file ngoài khoảng thời gian
→ dùng cache hợp lệ hoặc tải file và kiểm SHA/size
→ nạp physical rows
→ kiểm logical conflicts, dedup, chọn latest minute revision
→ mới chạy SQL của người dùng
```

Không nên đặt SQL `GROUP BY` phía ngoài một tập physical rows còn trùng rồi kỳ vọng kết quả tự đúng.

### 15.2. Latest revision là gì?

Hai file có thể cùng chứa `(live,CAM_A,DETECTOR,14:01)`:

```text
file cũ: revision=4, counts=[23,1,11.5,2]
file mới: revision=5, counts=[24,1,12,2]
```

Reader logic chọn revision 5. Nếu cùng revision 5 nhưng hai payload quality/counts khác nhau, reader báo `CONFLICTING_MINUTE_REVISION`, không tự chọn một bản tùy thứ tự đọc.

Với immutable count events, cùng logical key mà payload khác là lỗi integrity; không áp dụng “lấy bản mới nhất” như minutes.

### 15.3. Ví dụ SQL đọc Gold

Ví dụ lệnh trên môi trường operator **đã có kết nối catalog và cấu hình lake**:

```bash
traffic-platform lake-query \
  --dataset minute_series_v1 \
  --commit-id COMMITTED_COMMIT_ID \
  --sql 'SELECT camera_id, count(*) AS minute_rows, avg(counts[1]) AS avg_two_wheel FROM minute_series_v1 WHERE eligible GROUP BY camera_id ORDER BY camera_id'
```

`COMMITTED_COMMIT_ID` phải được thay bằng ID thật trong đúng scope. Nên thêm time bounds cho truy vấn lớn. Nếu dùng biến môi trường, không đưa mật khẩu/token thật vào tài liệu hoặc lịch sử lệnh.

DuckDB ở đây là engine embedded cho truy vấn có giới hạn. Query path chỉ nhận một SELECT, nạp dữ liệu trước rồi tắt external access. Cấu hình hiện đặt memory limit 512 MiB, spill tối đa 2 GiB, scan mặc định tối đa 1 GiB và result cap. Cần cài extra `query`; API container không nhất thiết phải có DuckDB.

Parquet phù hợp với đọc một số cột trên nhiều rows và predicate filtering. JPEG phù hợp lưu bytes ảnh. NPZ phù hợp artifacts/tensors có shape cụ thể. Mỗi format giải quyết một kiểu dữ liệu.

Nguồn: [lake_query.py](/home/eric/personal/traffic-platform/src/traffic_platform/lake_query.py:123).

## 16. Từ Gold/chuỗi phút đến tensor model

### 16.1. Model nhìn thấy dữ liệu thế nào?

Với 28 camera, 60 phút lịch sử, bốn lớp:

```text
Chuỗi quan sát trước adapter: [history, nodes, classes] = [60,28,4]
Tensor đưa vào model:         [batch, channels, history, nodes] = [1,4,60,28]
Output model:                [batch, horizon, nodes, classes] = [1,60,28,4]
Output đã bỏ batch:          [60,28,4]
```

Nếu bundle dùng quality features, channels có thể bằng 6: bốn biến + observed flag + missing-age feature. Bundle Graph WaveNet 28 hiện có `quality_features=false`, `incoming=4`, history/horizon đều 60. Không được tự thêm hai channel vào checkpoint đã train với bốn channel.

### 16.2. Node order là một phần của dữ liệu

Giả sử thứ tự đúng là `[A,B,C]`. Một tensor `[10,20,30]` mang nghĩa A=10, B=20, C=30. Nếu đổi thành `[C,A,B]` nhưng giữ nguyên array/graph, model vẫn chạy số học nhưng gán các giá trị sang camera sai.

Node order phải nhất quán trong cohort, dataset, scaler, graph, preprocessing parameters, model bundle và cách gắn kết quả vào camera trên API. “Có đủ đúng 28 camera” chưa đủ; phải đúng **28 camera theo đúng thứ tự**.

### 16.3. Missing khác observation quality

Code preprocessing kiểm một node có đủ bốn giá trị finite hay không:

- Có đủ bốn giá trị: là observation cho input, kể cả minute eligible=false.
- Cả node thiếu: cần repair từ quá khứ/profile.
- Chỉ thiếu một vài class: bị chặn bằng `PARTIAL_CLASS_OBSERVATION`.

`eligible` còn dùng để biểu diễn chất lượng/target và degraded status. Không nên tự suy luận rằng mọi minute eligible=false đều đã bị xóa khỏi input; code giữ observed means dù quality thấp.

### 16.4. Seasonal profile + Kalman causal

Mỗi node/class có profile theo giờ trong ngày và loại ngày. Code dùng 96 bins 15 phút, phân weekday/weekend, nội suy theo midpoint của phút ở UTC+7.

Có thể đọc phép tính như sau:

```text
profile(t)         = mức nền theo giờ/ngày
residual           = phần lệch khỏi profile
residual dự đoán   = rho × residual trước
variance dự đoán   = rho² × variance trước + q
Kalman gain        = variance / (variance + r)
```

Nếu có observation, state được cập nhật bằng sai số quan sát; giá trị observation thật vẫn được dùng làm input. Nếu thiếu, repair dùng profile + residual dự đoán. Khi thiếu trên 30 phút, phần repair quay về seasonal profile. Giá trị repaired được chặn không âm.

Cuối cùng chuẩn hóa:

```text
z[t,node,class] = (repaired[t,node,class] - mean[node,class]) / std[node,class]
```

`rho/q/r`, bins và scaler được fit offline; online không fit lại từ dữ liệu mới. Causal nghĩa là ở thời điểm t không dùng observation tương lai để repair t.

Gold quan sát vẫn giữ missing/null. Giá trị repair tồn tại trong luồng tạo input/tensor; không được ghi ngược nó thành “quan sát thật” rồi đem chấm điểm như ground truth.

### 16.5. Bootstrap là gì?

Model cần một cửa sổ quá khứ và preprocessor cần filter state. `bootstrap.json` cung cấp cả hai ở một cutoff đã chọn. Service bắt đầu từ đó và tiến từng phút.

Nếu bootstrap lấy từ tương lai so với origin đang đánh giá, đó là leakage. `export_bundle()` kiểm online/offline preprocessing parity với dataset để phát hiện cách tiền xử lý khác nhau.

Nguồn: [CausalPreprocessor](/home/eric/personal/traffic-platform/src/traffic_platform/preprocessing.py:10), [Bundle.predict](/home/eric/personal/traffic-platform/src/traffic_platform/bundles.py:178).

## 17. Graph và ba model ban đầu

### 17.1. Graph nói rằng camera nào nên trao đổi thông tin

Một chuỗi thời gian độc lập chỉ nhìn lịch sử của chính camera A. Graph model còn nhận biểu diễn của các node liên quan, chẳng hạn camera gần A trên mạng đường đã chọn.

```text
A ∈ R^(N×N)
A[i,j] = trọng số quan hệ giữa node i và j theo quy ước của graph/model
```

Graph 28 được khôi phục trong repo là graph **walking**, dựng từ OpenStreetMap, không hướng; weight Gaussian theo khoảng cách và sparse bằng kNN4, đối xứng hóa bằng union. Metadata ghi:

```text
w(i,j) = exp(-(distance(i,j) / sigma)^2)
k = 4
28 nodes; 64 cạnh không hướng trong graph sparse; 1 connected component
```

Walking graph là một prior hình học. Nó không tự chứng minh có hướng di chuyển xe A→B hoặc quan hệ nhân quả giao thông. DCRNN có forward/reverse diffusion nhưng với graph đối xứng, hai hướng có thể trùng nhau.

Graph identity `A=I` là đối chứng hữu ích: các node không trao đổi qua off-diagonal edges. Nó giúp kiểm tra phần không gian có đem lại lợi ích so với cấu trúc chỉ theo thời gian hay không.

Metadata: [walking graph](/home/eric/personal/traffic-platform/artifacts/graphs/walking-28/metadata.json).

### 17.2. STGCN trong repo

Một block gồm:

```text
Temporal convolution + GLU
→ Chebyshev graph convolution
→ Temporal convolution + ReLU
→ normalization/dropout
```

Temporal convolution học pattern theo các phút liên tiếp. Graph convolution truyền thông tin qua các supports được tính từ adjacency. Trong code, supports được dựng bằng normalized Laplacian và Chebyshev recurrence.

Phần head xuất nhiều horizon trực tiếp. Đây là adaptation cho bốn lớp xe và multi-horizon; không nên mô tả mọi chi tiết như nguyên bản paper mà bỏ qua thay đổi của repo.

Nguồn: [STGCN](/home/eric/personal/traffic-platform/src/traffic_platform/models/stgcn.py:113).

### 17.3. DCRNN trong repo

Model dùng diffusion graph operations bên trong GRU cells, với encoder/decoder:

```text
Encoder đọc 60 bước lịch sử
→ hidden state
→ decoder dự báo bước 1
→ đưa prediction trước vào bước tiếp theo
→ tiếp tục đến horizon 60
```

Khi train có thể dùng scheduled teacher forcing với labels/mask phù hợp. Khi evaluate/inference, code chặn truyền future labels hoặc teacher forcing; decoder phải autoregressive.

GRU học state theo thời gian, còn diffusion đưa quan hệ graph vào phép tính gates/candidate. Vì vậy “DCRNN là RNN” đúng nhưng chưa giải thích phần không gian của nó.

Nguồn: [DCRNN](/home/eric/personal/traffic-platform/src/traffic_platform/models/dcrnn.py:70).

### 17.4. Graph WaveNet nằm ở đâu và làm gì?

Graph WaveNet có code tại [graphwavenet.py](/home/eric/personal/traffic-platform/src/traffic_platform/models/graphwavenet.py:44), được chọn qua `construct(kind='graphwavenet')`. Repo cũng có checkpoint/artifact recovery và bundle đã export.

Hai ý chính:

- Dilated temporal convolutions nhìn lịch sử ở nhiều khoảng cách mà không cần một recurrent step cho mỗi phút.
- Graph supports gồm fixed graph và có thể thêm adaptive graph học từ node embeddings.

Trong code:

```text
A_adaptive = softmax(ReLU(nodevec1 × nodevec2))
temporal gate = tanh(filter_conv(x)) × sigmoid(gate_conv(x))
```

Skip/residual paths gom các biểu diễn để head xuất toàn horizon. Bundle đang có dùng fixed supports và adaptive graph. Với cấu hình 4 blocks × 4 layers, kernel 2, receptive field là 61 bước; history 60 được left-pad theo code.

Adaptive graph học mức liên quan thống kê phục vụ dự báo, không mặc nhiên là bản đồ đường thật hoặc bằng chứng quan hệ nhân quả.

**Code/checkpoint/bundle có sẵn không có nghĩa Graph WaveNet đã có forecast live production.** Tài liệu nghiệm thu hiện chỉ ghi forecast lịch sử STGCN/DCRNN; Graph WaveNet đã preflight nhưng còn gate triển khai/live riêng.

### 17.5. Tại sao không thay 28 thành 138 trong config là xong?

Lake/events có schema theo N camera nên có thể mở rộng roster. Bundle production lại pin node IDs, graph, scaler và source hashes. Một số kiến trúc còn có node-specific embeddings hoặc shape checks.

Riêng STGCN có phần trọng số chia sẻ theo node và có thể được nghiên cứu transfer bằng cách thay supports; điều đó không bỏ qua vấn đề scaler, detector/ROI, graph và phân phối dữ liệu. Kiến trúc nhận được shape mới khác với việc bundle production đã được nghiệm thu cho cohort mới.

Nhánh cross-network 28 → 138 phải có quyền truy cập train/validation/test, normalization và đối chứng rõ ràng. Một pilot tốt hoặc một graph mới chưa chứng minh mô hình inductive đã hoàn thiện.

## 18. Bundle và forecast service

### 18.1. Checkpoint chưa phải deployment bundle

Một checkpoint `.pt` có trọng số nhưng còn thiếu nhiều điều kiện để phục vụ đúng. Bundle chứa:

| File | Ý nghĩa |
|---|---|
| `bundle.json` | Model kind/ID, node order, graph ID, detector ID, kwargs, file/source hashes |
| `model.pt` | Trọng số model |
| `arrays.npz` | Adjacency, mean, std |
| `parameters.json` | Các tham số preprocessing đã fit |
| `bootstrap.json` | History window, quality và filter state tại cutoff |

Loader kiểm hashes, graph, class order và model implementation trước khi chạy. Một file `.pt` đúng SHA nhưng gắn sai scaler vẫn có thể cho dự báo sai về hệ số hoặc mức nền.

Training dataset gốc đã kiểm kê có tensor shape `[39650,28,4]` và chronological splits `train=[0,27755)`, `validation=[27755,33702)`, `test=[33702,39650)`. Đây là shape của dataset đó, không phải số row Gold của mọi cửa sổ nguồn.

Khôi phục dataset/checkpoints từ nguồn đã pin phục vụ tái lập và export bundle. Nó không bắt buộc phải train lại ba model đã có.

### 18.2. Một vòng forecast làm gì?

1. Xác định deployment từ lane/model/detector và lấy lock để tiến state tuần tự.
2. Tính cutoff phút theo `now - FINALIZE_DELAY_SECONDS`.
3. Tìm phút mới nhất trong PostgreSQL có cùng detector và thuộc node set của bundle.
4. Dựng lại timeline từng phút; node thiếu có NaN rồi đi qua causal preprocessor.
5. Cập nhật cửa sổ history và input provenance chain.
6. Nếu đủ điều kiện và origin chưa được phát, chạy model, lưu tensor thật và forecast.
7. Commit forecast state để lần sau resume.

Code phát kết quả cho latest origin trong vòng xử lý; không nên suy rằng nó tự tạo một forecast cho mọi phút backlog đã đi qua.

### 18.3. Delay 90 giây không phải inference mất 90 giây

Đó là thời gian chờ dữ liệu đến muộn trước khi chọn origin. Với cutoff căn phút, riêng khoảng chờ này làm origin chậm hơn wall clock khoảng 90–149 giây, rồi còn ảnh hưởng của ingestion, Spark trigger và backlog.

Ví dụ bucket kết thúc 14:01:00 sớm nhất vượt delay vào khoảng 14:02:30. Các điều kiện còn lại vẫn phải đạt. Đây là quy tắc chọn dữ liệu, không phải cam kết end-to-end latency.

### 18.4. Điều kiện degraded phải đọc đúng code

Service hiện cho phép dự báo khi **ít nhất một node** có missing age không quá 30 phút (`age.min() <= 30`), không yêu cầu mọi node đều vừa có ảnh. Output gắn missing-node count, max gap và degraded flag.

Một forecast có thể tồn tại trong lúc một số camera dùng seasonal repair. Phải đọc quality; không lấy sự tồn tại của output làm chứng minh cả 28 nguồn đều khỏe.

### 18.5. Correction có viết lại forecast đã phát không?

Nếu dữ liệu quá khứ đã dùng bị correction, service có thể rebuild causal state từ bootstrap để các lần tiếp theo dùng state đúng. Nhưng forecast đã phát ở cùng deployment/origin được giữ immutable.

Điều này quan trọng khi đánh giá: không thay kết quả đã phát trong quá khứ bằng một forecast được tính lại sau khi đã nhận thêm dữ liệu tương lai.

Tensor NPZ và input hash giúp truy vết **đúng tensor đã dùng**. `input_chain_sha256` còn gắn chuỗi dữ liệu/revision được tiêu thụ. Hai cơ chế có vai trò bổ sung.

Nguồn: [bundles.py](/home/eric/personal/traffic-platform/src/traffic_platform/bundles.py:140), [forecast.py](/home/eric/personal/traffic-platform/src/traffic_platform/forecast.py:12).

## 19. API phục vụ cái gì? Có inference trong mỗi request không?

`GET /forecasts/latest` đọc forecast đã lưu trong PostgreSQL. Forecast service chạy model riêng, rồi ghi kết quả. Vì vậy mở dashboard nhiều lần không có nghĩa YOLO hoặc Graph WaveNet được chạy lại cho từng request.

| Endpoint | Câu hỏi được trả lời |
|---|---|
| `/health/live` | Process API còn trả lời không? |
| `/health/ready` | Kết nối DB/schema sẵn sàng không? |
| `POST /images` | Có thể đăng ký bền vững metadata ảnh và tạo outbox không? |
| `GET /images` | Ảnh live nào thuộc camera/time range, đã có counts nào? |
| `/lake/images` | Ảnh lịch sử nào thuộc inventory/camera/time range? |
| `/status` | Pending outbox/dirty minutes và origin gần nhất là gì? |
| `/models` | Deployment nào thực sự đã có forecast rows? |
| `/forecasts/latest` | Forecast mới nhất, có thể chọn camera và horizon |
| `/lake/datasets`, `/lake/commits`, `/lake/files` | Dataset/snapshot/file membership nào đã công bố? |
| `/metrics` | Các gauges cho backlog và tuổi dữ liệu |

`horizon=15` trong endpoint hiện chọn **điểm dự báo tại lead 15 phút**, không phải mặc định trả 15 điểm đầu. Khi giải thích UI/API cần phân biệt lead, tổng horizon và số điểm trả về.

API tính `data_age_seconds` từ forecast origin và đặt `stale=true` khi quá 180 giây. Một HTTP 200 vẫn có thể chứa forecast stale. `/health/ready=ok` cũng không chứng minh camera, YOLO, Gold và forecast đều đang mới.

### 19.1. Các secret khác nhau

| Tên/loại | Ai cấp/giữ | Dùng cho |
|---|---|---|
| `API_TOKEN` | Người vận hành tự đặt | Bearer auth của platform API |
| `CRAWLER_API_TOKEN` | Cấu hình UI crawler | Mã truy cập gallery crawler |
| `HF_TOKEN` | Hugging Face | Quyền đọc/ghi HF theo scope |
| PostgreSQL password/role | Quản trị DB | Kết nối database với quyền cụ thể |
| SSH key/password | Người vận hành server | Đăng nhập/tunnel tới máy |
| age identity | Chủ khóa backup | Giải mã operational backup |

Không có nơi “lấy API_TOKEN từ Hugging Face”: đây là hai credential khác nhau. Caller và API cần cùng giá trị API token tương ứng. Trong source, nếu `api_token` rỗng thì auth condition không được áp dụng; deployment cần cấu hình token riêng.

Nguồn: [api.py](/home/eric/personal/traffic-platform/src/traffic_platform/api.py:15), [CRAWLER_UI.md](CRAWLER_UI.md).

## 20. Hiểu sâu job riêng 138 camera

### 20.1. Hai chương trình crawler không cùng cơ chế durability

`src/traffic_platform/crawler.py` hiện là entrypoint mỏng gọi durable crawler 28/module cấu hình tổng quát.

`traffic_crawler_138.py` là crawler single-file riêng: ảnh mới được buffer trong RAM, uploader chạy nền, có giới hạn và recovery spool khi shutdown hợp lệ. Docstring nêu rõ crash, kill -9 hoặc mất điện có thể mất ảnh còn trong RAM. Không được lấy guarantee SQLite/file spool của crawler 28 áp cho mọi ảnh của crawler 138.

Đây là khác biệt implementation hiện hữu cần biết, không phải yêu cầu phải thay crawler đang chạy trong bài học này.

### 20.2. Scanner không chỉ đọc một danh sách tĩnh

Job 138 chọn camera theo cohort, đọc filenames theo Asia/Ho_Chi_Minh rồi chuyển UTC. Source descriptor có Xet hash; image ID gắn URI và Xet hash. Sau download còn tính SHA256 thật của JPEG. Xet hash không bị đổi nhãn thành image SHA256.

Scanner quét vùng hot gần đây và đối soát lịch sử theo từng phần. Queue pending bị giới hạn 100.000 ảnh/GPU; queue tạm trống không làm worker kết thúc vì crawler vẫn có thể thêm ảnh.

Nếu cùng object path đổi source identity, scanner ghi `SOURCE_OBJECT_CHANGED`. Timestamp không được dùng như cursor duy nhất để loại mọi late upload cũ.

### 20.3. Ledger và output commit

SQLite `images` giữ path, source identity, timestamp, trạng thái, retry, result và export batch. `outputs` giữ batch ID, path, SHA và rows của Parquet đã commit.

Export tạo `.partial`, fsync và rename Parquet, rồi ghi outputs/đánh dấu rows trong một transaction SQLite. Cuối cùng xuất `committed_outputs.json` theo outputs table.

Reader/downstream chỉ chọn parts được outputs manifest xác nhận. Không đọc mọi `counts/*.parquet`: crash giữa lúc viết file và commit ledger có thể để lại file orphan chưa thuộc selection.

Checkpoint còn có thể giữ kết quả đã inference nhưng chưa export; vì vậy backup chỉ các Parquet mà bỏ SQLite sẽ mất khả năng resume chính xác phần đó.

### 20.4. Batch vận chuyển khác batch GPU

Driver v3 trên hai RTX 2000 Ada tải/prefetch theo lô vận chuyển tối đa 128 ảnh, còn YOLO vẫn batch 16 FP32. Có hai reader/thread tải riêng; thread chính infer và commit.

```text
Tải lô 128 / prefetch lô tiếp
             ↘ GPU infer 16 ảnh mỗi batch
```

GPU utilization có thể thấp lúc chờ network, listing, decode hoặc export. Đọc screenshot một thời điểm không đủ kết luận worker chết; xem counts tăng qua nhiều mẫu, heartbeat, session và GPU process.

Đo ngắn driver v3 trong tài liệu từng thấy tổng khoảng 18,79 → 39,97 ảnh/s trước/sau. Đây không phải SLA dài hạn hoặc ETA chắc chắn. Ready/speculative cache bị giới hạn theo số ảnh; số MiB thực tế còn phụ thuộc kích thước JPEG/decoded image và SDK cache.

Nguồn: [bucket_inference.py](/home/eric/personal/traffic-platform/src/traffic_platform/bucket_inference.py:100), [INFERENCE_138_GPU_V3.md](INFERENCE_138_GPU_V3.md).

## 21. Dữ liệu nóng, cache, checkpoint và backup khác nhau thế nào?

| Loại | Ví dụ | Có tự tái tạo được không? |
|---|---|---|
| Dữ liệu nguồn | JPEG đã chụp | Thường không thể chụp lại đúng quá khứ |
| Dữ liệu dẫn xuất | Count observations, phút, forecasts | Có thể tính lại nếu còn đủ nguồn/code/artifacts; có thể rất tốn kém |
| Index/catalog | PostgreSQL image index và lake heads | Có thể rebuild từ nguồn/backup đã đủ metadata |
| Working state | Outbox, retry state, Spark offsets, filter state | Cần kế hoạch phục hồi; không phải luôn suy ra được từ một file Parquet |
| Checkpoint model | Trọng số `.pt` | Có thể train lại nhưng không bảo đảm cùng kết quả; nên lưu bản đã pin |
| Checkpoint job | SQLite/Spark/forecast state | Phục vụ resume tiến độ, khác trọng số model |
| Cache | Ảnh tải lại từ HF, package cache, readback cache | Có thể bỏ khi nguồn bền vững và identity/checksum còn đủ |
| Staging/spool pending | JPEG chưa ACK, objects chưa COMMITTED | Chưa thể coi là cache bỏ được |
| Backup | Snapshot state phục hồi đã xác minh | Cần đủ nguồn ngoài máy hỏng và có restore drill |

Từ “checkpoint” đặc biệt dễ gây nhầm: checkpoint train, checkpoint inference job, Spark checkpoint và preprocessing state không thay thế nhau.

### 21.1. Sự cố full disk vừa rồi nói lên điều gì?

Controller backup 138 cũ tải snapshot qua máy cá nhân rồi upload/readback HF. Các lần bị ngắt để lại staging/readback cache; cộng với mirror và các file tải dở làm disk local đầy.

Ngày 18/12 đã đối soát 3.302.656 counts, 5.284 file dữ liệu/checkpoint trên HF; archive thêm 511 file phụ/staging còn lại, readback và kiểm nội dung trước khi xóa mirror/staging. Tổng thu hồi khoảng 88 GiB. Bằng chứng ở [báo cáo offload](../data/validation/inference138-cloud-clean-20261218/REPORT.md).

Dashboard 138 chỉ lấy metadata trạng thái; mirror backup local vẫn tắt. Ngày 19/12 đã triển khai backup trực tiếp từ từng GPU lên HF Bucket public, mã hóa age, chu kỳ mỗi giờ. Hai shard đã có snapshot COMMITTED và readback checksum thành công; inference không bị restart. Receipt ghi riêng thời điểm chụp nguồn và thời điểm verify, vì kết quả sinh sau cutoff cần chờ lượt tiếp theo. Xem [runbook backup 138](INFERENCE_138_BACKUP.md) và [bằng chứng nghiệm thu](../data/validation/hf-direct-backup-20261219/REPORT.md).

### 21.2. Tắt pod có mất dữ liệu không?

Lần kiểm tra read-only ngày 18/12 cho thấy `/workspace` của hai pod nằm trên cùng filesystem root `overlay`, không có mount volume riêng tại đó. Mỗi pod có container disk 50 GiB.

Theo [Runpod storage documentation](https://docs.runpod.io/pods/storage/types), container disk không được giữ qua stop/restart; volume disk được giữ đến khi xóa pod; network/global volumes có lifetime độc lập. Tên thư mục `/workspace` không tự bảo đảm nó đang được mount đúng loại volume.

Với cấu hình đã quan sát, không nên stop/terminate trước khi có snapshot mới nhất được xác minh ngoài pod. HF đã có snapshot cũ không chứng minh phần vừa sinh trên GPU cũng đã có trên HF.

### 21.3. Backup 28 khác archive lake

Lake archive chủ yếu giữ datasets. Operational backup 28 còn cần PostgreSQL, index/outbox/catalog, checkpoints, source/config/artifacts và metadata Kafka offsets để phục hồi hệ thống.

Luồng backup có capture/quiesce có kiểm soát, tạo bundle mã hóa age, upload ciphertext, readback rồi mới tạo COMMITTED receipt. Public Bucket chỉ giữ ciphertext và metadata tối thiểu; secret không được publish plaintext. Khóa giải mã phải được giữ để có thể restore.

Restore catalog thành công chỉ chứng minh phục hồi metadata/file membership của lake. Full operational restore còn phải chứng minh DB/index/outbox/checkpoint/API/Spark resume tương thích. Repo đã có drill cho một backup cụ thể; điều đó không tự chứng minh mọi backup mới đều đã full-restore.

Nguồn: [BACKUP_RUNBOOK.md](BACKUP_RUNBOOK.md), [backup_bundle.py](/home/eric/personal/traffic-platform/src/traffic_platform/backup_bundle.py:75), [backup_capture.py](/home/eric/personal/traffic-platform/src/traffic_platform/backup_capture.py:174).

## 22. Retention: làm sao dọn VPS mà không làm sai dữ liệu?

Retention hiện hướng tới hot raw tối thiểu 48 giờ và cache 24 giờ theo config đã nghiệm thu. Không áp dụng TTL đơn giản cho mọi row/file.

Một bucket phút raw chỉ được retire khi:

1. Các count observations có receipts Silver đúng scope.
2. Revision phút hiện tại có receipt Silver legacy **và** Gold.
3. Không dirty, không raw mới nhận trong retention window.
4. Khi apply, remote manifests/objects liên quan được readback đạt.
5. Ghi seal và xóa working raw trong cùng transaction/lock phù hợp.

Tuổi raw xét theo lúc hệ thống **nhận** dữ liệu, không chỉ timestamp chụp. Nếu backfill một ảnh cũ vào hôm nay, không được xóa ngay nó chỉ vì `captured_at` là tháng trước.

Sau purge, durable image/count index và minute history còn giữ. Một late event cho phút đã sealed được chuyển dead letter và cần cold rebuild. Nếu cứ cộng vào một raw set chỉ còn các ảnh mới, mean sẽ sai.

Forecast cũ chỉ được dọn khi result và **tensor input** đều có receipt; forecast mới nhất được bảo vệ. Pending/unverified không bị xóa chỉ để lấy chỗ.

Nên phân biệt:

```text
retention working rows trên VPS
≠ xóa index bền vững
≠ xóa ảnh nguồn
≠ garbage-collect mọi object cũ trên HF
```

Nguồn: [lake_retention.py](/home/eric/personal/traffic-platform/src/traffic_platform/lake_retention.py:49), [LAKE_GAPS_RUNBOOK.md](LAKE_GAPS_RUNBOOK.md).

## 23. Đo độ khỏe và nghiệm thu

### 23.1. Arrival rate, throughput và backlog

Với N camera, mỗi camera một slot/13 giây:

```text
arrival rate danh nghĩa λ = N / 13 ảnh/giây
28 camera  → khoảng 2,15 ảnh/s
138 camera → khoảng 10,62 ảnh/s nếu nguồn cũng lấy đều 13 giây
```

Nếu throughput bền vững μ < arrival rate, backlog tăng. Nếu μ > λ thì có khả năng catch up, nhưng chỉ khi điều kiện network/GPU/nguồn ổn định và không có backlog discovery ẩn.

Queue cap 100.000 không đồng nghĩa chỉ còn đúng 100.000 ảnh chưa xử lý trong cả bucket. Scanner có thể còn ảnh chưa discover. Vì vậy không suy ETA toàn bộ từ cap queue và một cửa sổ đo ngắn.

### 23.2. Tính dung lượng để thấy vì sao cần cloud

Lấy ví dụ JPEG trung bình **50 KiB**, không phải số đo bảo đảm của mọi camera:

```text
28 camera × 86400/13 ≈ 186.092 ảnh/ngày → khoảng 8,9 GiB/ngày
138 camera × 86400/13 ≈ 917.169 ảnh/ngày → khoảng 43,7 GiB/ngày
```

VPS 50 GiB không thể giữ ảnh vô hạn. JPEG, decoded RGB image và tensor có kích thước khác nhau: JPEG nén nhỏ không có nghĩa RAM decode cũng nhỏ. Một ảnh RGB 512×288 cần khoảng 0,42 MiB cho pixels, chưa kể các bản copy/SDK/model.

### 23.3. Coverage có mẫu số gì?

Với cửa sổ `[start,stop)` tính bằng epoch giây và cadence d:

```text
slots mỗi camera = ceil(stop/d) - ceil(start/d)
expected_slots   = số slots × số camera
ACK coverage     = accepted_images / expected_slots
```

Mẫu số giữ toàn roster, downtime, missed và lỗi. Policy hiện của nguồn 28 yêu cầu đủ cửa sổ 24 giờ, tổng ACK ≥95%, từng camera ≥90%. Không loại camera 0% để làm tổng đẹp hơn.

Một phút eligible chưa chứng minh coverage đạt. Coverage cao cũng chưa chứng minh YOLO chính xác.

### 23.4. Cần theo dõi latency ở từng ranh giới

| Metric | Đo việc gì? |
|---|---|
| slot → received | Capture/scheduling và nguồn |
| slot → upload verified | Capture + backlog uploader + HF |
| slot → API ACK | Metadata đã được index/queue bền vững |
| Kafka image lag | Metadata đang chờ worker trong broker |
| ảnh → count committed | Đọc ảnh, decode, inference, durable output |
| pending dirty minutes | Aggregate có theo kịp count ingestion không? |
| origin age | Forecast có mới so với wall clock không? |
| pending lake receipts | Cold publish có theo kịp dữ liệu nóng không? |
| latest verified backup age | RPO thực tế của bản sao phục hồi |

P95 slot→ACK không phải P95 inference latency. Disk đủ không chứng minh backup đã có. GPU 0% trong một mẫu không chứng minh worker chết.

### 23.5. Các tầng test trả lời các câu hỏi khác nhau

| Kiểm chứng | Chứng minh được | Chưa chứng minh được |
|---|---|---|
| Unit test | Logic cụ thể đúng với cases đã chọn | Runtime HF/GPU/VPS thật |
| PostgreSQL/Kafka integration | Transactions, offsets, retries với services thật | Chất lượng YOLO và throughput GPU |
| Counts harness | Dòng count events, aggregate và tài nguyên | Tải JPEG/ROI/YOLO thật |
| Images/GPU acceptance | Ảnh thật qua detector/runtime đúng | Tự động PASS coverage nguồn dài hạn |
| HF readback | Bytes/snapshot khớp checksum | Model đếm chính xác |
| Restore drill | Một snapshot phục hồi theo scope đã kiểm | Mọi backup khác đều phục hồi được |
| Soak 24 giờ | Vận hành ổn định trong cửa sổ đó | Mọi ngày sau sẽ ổn định |
| Forecast metrics | Chất lượng trên tập/mask/protocol đã định | Dữ liệu production hôm nay tương thích hoàn toàn |

`NOT_RUN`, `COLLECTING`, `FAIL`, `PASS` là các trạng thái có ý nghĩa khác nhau. Một test skipped không được tính thành đã nghiệm thu.

Nguồn: [crawler_audit.py](/home/eric/personal/traffic-platform/src/traffic_platform/crawler_audit.py:15), [acceptance.py](/home/eric/personal/traffic-platform/src/traffic_platform/acceptance.py:51), [ACCEPTANCE_RUNBOOK.md](ACCEPTANCE_RUNBOOK.md).

## 24. Trạng thái thực tế: đâu đã có bằng chứng, đâu còn gate?

Đây là bản đồ **mốc bằng chứng**, không phải audit realtime mới cho toàn hệ thống. Cột 28 dựa trên postflight 15:22 ngày 18/12; cột 138 dựa trên offload và lần khôi phục dashboard cùng ngày.

| Phạm vi | Đã có bằng chứng | Chưa được phép suy ra |
|---|---|---|
| Ảnh lịch sử 28 | Inventory/index 2.544.857 ảnh; giữ identity/checksum/error | Mọi ảnh đều decode tốt: có error record được giữ |
| Silver/Gold lịch sử 28 | 2.544.857 observations, 729.716 camera-phút, readback/restore/oracle | Đã xử lý xong ảnh mới |
| Crawler/index mới 28 | Cadence 13s, upload verify, ACK/index/outbox; đã deploy | Counts live đã chạy: postflight vẫn ghi 0 |
| Coverage 28 | Policy 95%/90%, tự đo và cảnh báo | PASS: mốc 24h 93,43% và một camera 0% vẫn FAIL |
| Forecast 28 | STGCN/DCRNN lịch sử; dashboard/API; Graph WaveNet preflight | Forecast live hoặc chất lượng model mới đã nghiệm thu |
| Infra 28 | Disk 50 GiB, backup mới COMMITTED, retention đã bật | Mọi backup đã full restore; soak sau sửa đã PASS |
| Inference 138 | Hai worker tiếp tục tăng counts, RTX 2000 Ada; dashboard đã phục hồi | Đã nối tự động vào lake live 28 |
| HF snapshot 138 | 3.302.656 counts của mirror local đã verify/offload | Mọi kết quả mới trên GPU đều đã có backup xác minh |
| Backup tự động 138, cập nhật 19/12 | Hai supervisor mỗi giờ; snapshot mã hóa trực tiếp GPU → HF Bucket đã COMMITTED/readback | Counts sinh sau cutoff đã được backup; đã diễn tập restore toàn bộ pod production |
| Máy cá nhân | Mirror/staging đã xóa sau kiểm chứng, thu hồi khoảng 88 GiB | Xóa được mọi file của mọi pipeline khác mà không audit |

Đọc [DATA_LAKE_PROGRESS.md](DATA_LAKE_PROGRESS.md) trước các runbook cũ nếu muốn biết trạng thái 28 gần nhất được ghi nhận. `DATA_LAKE_DESIGN.md` có các đoạn là kế hoạch lúc viết; không lấy mọi câu “sẽ/ban đầu” trong đó làm kết luận deployment hiện tại.

### 24.1. Đọc tiến độ theo một chuỗi bằng chứng

```text
Có code
→ test local đạt
→ deploy đúng source/image/config
→ có dữ liệu thật đi qua
→ đối soát identity/counts/revisions
→ publish/readback/restore
→ coverage/latency/soak đạt
```

Muốn nói “data lake hoàn thiện”, phải chốt phạm vi: lớp lưu trữ lịch sử, infra vận hành, hay toàn bộ hệ thống live từ ảnh đến forecast. Các phạm vi này có mức hoàn thành khác nhau.

## 25. Bản đồ đọc code, đúng thứ tự

Mỗi hàng là một buổi đọc. Chỉ chuyển hàng khi trả lời được cột cuối.

| Bước | File/nhóm file | Câu hỏi phải tự trả lời |
|---|---|---|
| 1 | [contracts.py](/home/eric/personal/traffic-platform/src/traffic_platform/contracts.py) | Một observation hợp lệ có những bất biến nào? |
| 2 | [crawler.py](/home/eric/personal/traffic-platform/src/traffic_platform/crawler.py), [crawler_config.py](/home/eric/personal/traffic-platform/src/traffic_platform/crawler_config.py) | Entry point và config nào đang chọn workload? |
| 3 | [crawler_runtime.py](/home/eric/personal/traffic-platform/src/traffic_platform/crawler_runtime.py), [crawler_spool.py](/home/eric/personal/traffic-platform/src/traffic_platform/crawler_spool.py) | Chết ở từng state thì file/ledger còn gì? |
| 4 | [crawler_upload.py](/home/eric/personal/traffic-platform/src/traffic_platform/crawler_upload.py), [crawler_transport.py](/home/eric/personal/traffic-platform/src/traffic_platform/crawler_transport.py) | Khi nào ảnh được phép gửi metadata và xóa spool? |
| 5 | [api.py](/home/eric/personal/traffic-platform/src/traffic_platform/api.py), [live_image_index.py](/home/eric/personal/traffic-platform/src/traffic_platform/live_image_index.py) | HTTP ACK bảo đảm đến đâu? |
| 6 | [store.py](/home/eric/personal/traffic-platform/src/traffic_platform/store.py), [bus.py](/home/eric/personal/traffic-platform/src/traffic_platform/bus.py) | Transaction boundary và cửa sổ duplicate nằm đâu? |
| 7 | [sources.py](/home/eric/personal/traffic-platform/src/traffic_platform/sources.py), [worker.py](/home/eric/personal/traffic-platform/src/traffic_platform/worker.py), [roi.py](/home/eric/personal/traffic-platform/src/traffic_platform/roi.py) | Đúng bytes, đúng pixels và đúng counting policy được kiểm ở đâu? |
| 8 | [streaming.py](/home/eric/personal/traffic-platform/src/traffic_platform/streaming.py), `Store.dirty_query/save_minutes` | Late event làm revision/mean thay đổi ra sao? |
| 9 | [lake_service.py](/home/eric/personal/traffic-platform/src/traffic_platform/lake_service.py), [lake_catalog.py](/home/eric/personal/traffic-platform/src/traffic_platform/lake_catalog.py), [lake_receipts.py](/home/eric/personal/traffic-platform/src/traffic_platform/lake_receipts.py) | PENDING khác COMMITTED và receipt dùng để làm gì? |
| 10 | [lake_storage.py](/home/eric/personal/traffic-platform/src/traffic_platform/lake_storage.py), [lake_query.py](/home/eric/personal/traffic-platform/src/traffic_platform/lake_query.py) | Reader có thể nhìn thấy orphan hoặc revision cũ không? |
| 11 | [image_inventory.py](/home/eric/personal/traffic-platform/src/traffic_platform/image_inventory.py), [image_index.py](/home/eric/personal/traffic-platform/src/traffic_platform/image_index.py), [historical_lake.py](/home/eric/personal/traffic-platform/src/traffic_platform/historical_lake.py) | Lịch sử đã có counts được import mà không inference lại ra sao? |
| 12 | [preprocessing.py](/home/eric/personal/traffic-platform/src/traffic_platform/preprocessing.py), [bundles.py](/home/eric/personal/traffic-platform/src/traffic_platform/bundles.py), [forecast.py](/home/eric/personal/traffic-platform/src/traffic_platform/forecast.py) | Node order, scaler, causal state và origin được giữ đúng thế nào? |
| 13 | `models/stgcn.py`, `models/dcrnn.py`, `models/graphwavenet.py` | Phần nào học thời gian, phần nào trộn thông tin graph? |
| 14 | [lake_retention.py](/home/eric/personal/traffic-platform/src/traffic_platform/lake_retention.py), `backup_*`, `scripts/ops/` | Khi nào có thể dọn và làm sao khôi phục? |
| 15 | [bucket_inference.py](/home/eric/personal/traffic-platform/src/traffic_platform/bucket_inference.py), `scripts/inference/` | Vì sao 138 là một pipeline riêng? |
| 16 | `tests/`, `infra/`, `config/` | Bằng chứng nào kiểm logic, deployment nào thực sự chạy? |

### 25.1. Cách đọc một hàm mà không lạc

Lấy `Store.enqueue_image()` làm mẫu. Viết ra:

```text
Inputs: conn, settings, ImageEvent, optional replay ID
Đọc/ghi: durable image index, seal lookup, outbox
Khóa/transaction: dùng conn của caller
Nếu lặp: cùng identity/payload được nhận idempotent
Nếu khác nội dung cùng ID: collision
Output: có tạo sự kiện mới hay không
Caller: API hoặc ingress adapters
Downstream: dispatcher → Kafka images
```

Sau đó làm cùng mẫu với `process_images()`, `aggregate_frame()`, `Lake._finish()`, `forecast.run_once()`. Mỗi lần chỉ theo một call path, không đọc alphabet toàn thư mục.

### 25.2. Code, Git, Docker và runtime là bốn lớp khác nhau

```text
Sửa file trên máy dev
→ commit/push lên remote Git
→ VPS checkout/pull đúng branch/commit
→ build/select image đúng
→ recreate/restart đúng service với config/artifacts đúng
```

`git pull` báo up to date có thể hoàn toàn đúng nếu thay đổi vẫn chỉ ở working tree máy dev hoặc đang ở branch khác. Pull source mới cũng không tự thay bytes đã được đóng vào image/container đang chạy.

`artifacts/` và `data/` thường không được commit; clone mới cần restore artifacts từ nguồn đã pin. “Repo clone được” khác “môi trường phục vụ có đủ model/dataset/keys để chạy”.

## 26. Tự điều tra khi một tầng không tiến

Đi từ nguồn tới output và dừng ở ranh giới đầu tiên không có bằng chứng. Không restart mọi service cùng lúc vì sẽ mất dấu nguyên nhân.

| Triệu chứng | Cần phân biệt/kiểm trước |
|---|---|
| Không có JPEG mới | Nguồn HTTP, camera placeholder, scheduler, free disk, spool backpressure |
| `captured` tăng, `uploaded` không tăng | Token/quyền HF, network, upload/readback, retry pause, cache/disk |
| `uploaded` tăng, `accepted` không tăng | API URL/token, payload 409/422, durable index ACK |
| Index có ảnh, worker chưa nhận | Outbox pending, dispatcher acknowledgement, Kafka topic/lane/retention/group |
| GPU process còn, counts không tăng | Pending source, download/decode, scanner error, retry, model exception, export |
| Counts có nhưng phút không tăng | Kafka counts, Spark checkpoint, dirty minutes, event validation/dead letters |
| Phút có nhưng forecast không tăng | Detector mismatch, bootstrap cutoff, node order, delay, saved state và origin |
| Forecast có nhưng dashboard stale | So origin với wall clock; phân biệt lịch sử với live |
| HF có file mà reader không thấy | Snapshot PENDING, sai lane/destination, file không thuộc membership |
| Gold query bị nhân đôi | Có đọc physical files qua glob thay vì logical snapshot/revision không? |
| Disk tăng dù JPEG spool đã dọn | HF cache, staging từ lần bị kill, model packages, checkpoint snapshots/WAL, Docker layers |
| Backup xanh nhưng còn lo mất dữ liệu | Scope/time của receipt có bao phủ output mới nhất không? Restore nào đã thực sự chạy? |

### 26.1. Truy vấn PostgreSQL chỉ đọc để hiểu pipeline 28

Thực hiện bằng connection/role phù hợp; các lệnh dưới không tự cung cấp credentials.

```sql
BEGIN READ ONLY;

SELECT lane, count(*) AS registered_images
FROM image_records GROUP BY lane;

SELECT lane, count(*) AS durable_count_results
FROM image_count_records GROUP BY lane;

SELECT lane, topic, count(*) AS pending
FROM outbox WHERE sent_at IS NULL GROUP BY lane, topic;

SELECT lane, count(*) AS dirty_buckets
FROM dirty_minutes GROUP BY lane;

SELECT dataset, lane, state, count(*) AS snapshots
FROM lake_commits GROUP BY dataset, lane, state;

SELECT camera_id, to_timestamp(minute_end) AS minute_end_utc,
       revision, counts, valid_images, error_images, span_seconds, eligible
FROM minute_features
WHERE lane='live' AND minute_end > extract(epoch FROM now() - interval '10 minutes')
ORDER BY minute_end DESC, camera_id LIMIT 50;

COMMIT;
```

Một bảng raw đã được retention dọn có thể ít row hơn durable index/lake. Không kết luận mất dữ liệu chỉ từ số row raw; phải đối chiếu seals/receipts/snapshot.

Không có bước nào trong buổi đọc này yêu cầu xóa ledger, reset Kafka offsets, reset Spark checkpoint hoặc đổi detector ID để “cho chạy qua”.

## 27. Hiểu cách đánh giá model và tránh kết luận sai

### 27.1. Train, validation, test chia theo thời gian

Chuỗi thời gian không nên được chia ngẫu nhiên các row rồi cho các cửa sổ gần như giống nhau rơi vào cả train và test. Code `training/data.py` tạo windows với toàn bộ target horizon nằm trong split tương ứng.

History của một origin ở đầu validation có thể chứa quá khứ trước validation; đó là dữ liệu đã tồn tại tại origin. Điều cấm là dùng tương lai target để fit scaler, chọn model hoặc điền input.

### 27.2. Mask đúng cho loss và metrics

`observed_mask`: có observation thật hay không. `target_mask`: có được phép dùng row đó làm target đánh giá hay không. Target mask không được trỏ vào giá trị chỉ do imputation tạo ra.

Một repaired input có thể cần thiết cho model nhưng không tự trở thành ground truth. Các số 0 quan sát thật vẫn phải tham gia MAE/RMSE/WAPE.

### 27.3. Metrics trả lời điều gì?

```text
MAE  = mean(abs(prediction - truth))
RMSE = sqrt(mean((prediction - truth)^2))
WAPE = sum(abs(error)) / sum(abs(truth)) × 100%
```

MAE dễ giải thích theo đơn vị target; RMSE phạt lỗi lớn mạnh hơn. WAPE có vấn đề khi tổng truth bằng 0, nên code trả null khi không có mẫu số phù hợp. MAPE chia cho từng truth nên repo ghi riêng MAPE trên targets dương, số mẫu dùng và số zero targets; không được bỏ zero khỏi mọi metric.

Code metrics đánh giá các lead 15/30/60 và từng lớp lẫn total. Metric tại lead 60 không tự đồng nghĩa average error của toàn bộ 60 bước. Khi báo cáo phải nói rõ cách gom theo horizon, camera, class và mask.

### 27.4. Các baseline cần hiểu để đọc kết quả

- Persistence: tương lai bằng observation gần nhất theo quy tắc đã định.
- Seasonal: dùng pattern tương ứng của thời gian trước theo protocol.
- Identity graph: kiểm vai trò trao đổi thông tin giữa các node.
- Fixed versus learned graph: kiểm graph prior/học thêm có ích không.

Một model phức tạp phải được so với baseline trong cùng dữ liệu, scaler, mask và quyền truy cập. Chuyển checkpoint 28 → 138 đồng thời đổi normalization sẽ trộn hai yếu tố; không quy toàn bộ thay đổi MAE cho encoder hoặc graph learner.

Không cần train lại ba model để nghiệm thu infrastructure đang thiếu GPU live 28. Training bổ sung chỉ phục vụ câu hỏi nghiên cứu hoặc một bundle mới được xác định rõ.

Nguồn: [training/data.py](/home/eric/personal/traffic-platform/src/traffic_platform/training/data.py:63), [training/metrics.py](/home/eric/personal/traffic-platform/src/traffic_platform/training/metrics.py:1), [benchmark cross-network](experiments/CROSS_NETWORK_28_TO_138_BENCHMARK.md).

## 28. Bài tập và câu hỏi tự kiểm tra

### 28.1. Bài tập một ảnh

Không nhìn sơ đồ, tự vẽ một ảnh từ camera tới API forecast. Với mỗi mũi tên, ghi payload đi qua là JPEG, ImageEvent, CountEvent, minute row hay tensor. Nếu đưa JPEG vào Kafka hoặc YOLO vào request `GET /forecasts/latest`, hãy đọc lại các chặng tương ứng.

### 28.2. Bài tập mean và late correction

Làm lại bảng ở phần 13 khi ảnh giây 26 đến muộn. Tính revision, mean, span và eligible trước/sau. Sau đó cho ảnh giây 52 thành error và giải thích vì sao mean có thể vẫn cùng giá trị nhưng eligible đổi.

Đáp án: trước late là 4 observations, mean `[23,1,11.5,2]`; sau là revision 5, mean `[24,1,12,2]`, span 52, eligible=true nếu tất cả OK. Khi một ảnh thành error trong một tập minh họa riêng gồm 5 observations, chỉ 4 ảnh OK đi vào mean, error_images=1 nên eligible=false. Không dùng thao tác sửa cùng CountEvent ID đã commit để mô phỏng correction production.

### 28.3. Bài tập crash

Với mỗi trường hợp, nói state/file nào phải giữ và lần retry làm gì:

1. Crash trước khi JPEG xuống spool.
2. Crash sau fsync file nhưng trước cập nhật `captured`.
3. HF đã upload nhưng response mất.
4. API đã commit nhưng response về crawler mất.
5. Kafka nhận event nhưng PostgreSQL chưa commit `sent_at`.
6. Count outbox commit nhưng Kafka image offset chưa commit.
7. Parquet lake đã upload nhưng snapshot còn PENDING.
8. Parquet 138 đã rename nhưng outputs table chưa commit.

Đáp án cốt lõi: (1) ảnh có thể mất, coverage ghi thiếu; (2) recover kiểm writing/file/SHA; (3) retry cùng key và readback; (4) gửi lại cùng ID/payload, ACK idempotent; (5) có thể duplicate, downstream dedup; (6) replay nhưng tra identity durable; (7) reader không được nhìn pending, giữ khả năng retry; (8) file là orphan chưa được downstream chọn.

### 28.4. 24 câu dùng để tự kiểm tra hoặc chuẩn bị phản biện

| Câu hỏi | Ý chính của câu trả lời đúng |
|---|---|
| Data lake có phải chỉ là Bucket không? | Objects + contracts + catalog/snapshots + cơ chế tin cậy |
| Metadata ảnh nằm ở đâu? | HF manifests và index PostgreSQL; ledger vận chuyển ở crawler |
| PostgreSQL có chứa JPEG không? | Schema chính giữ URI/checksum/locator và dữ liệu số, không toàn JPEG |
| `image_id` có phải luôn bằng image SHA không? | Không; tùy source adapter, hai khái niệm có vai trò khác |
| Cùng weights thì counts chắc cùng nghĩa? | Chưa: còn ROI, mapping, thresholds, decode/runtime policy |
| 13 giây có phải luôn 5 ảnh/phút? | Không, thường 4/5 theo phase và còn có missing |
| Đếm ảnh có phải đếm xe duy nhất đi qua? | Không, chưa tracking xuyên ảnh |
| HTTP 202 từ ingress chứng minh YOLO đã xong? | Không; chứng minh metadata được index/queue bền vững |
| Kafka có thể giao trùng không? | Có trong các failure windows; dùng identity/transaction để idempotent |
| Spark chỉ average micro-batch mới? | Không; recompute full raw set của các bucket dirty |
| Gold có tự điền mọi gap bằng 0? | Không; observed data giữ null/absence, repair thuộc preprocessing |
| eligible=true có chứng minh coverage 95%? | Không; hai gate có mẫu số/định nghĩa khác nhau |
| Có file trên HF là có snapshot hợp lệ? | Cần membership, COMMITTED và checksum đúng scope |
| Silver receipt đủ xóa raw nếu Gold chưa publish? | Không theo policy hiện tại |
| Tại sao có PostgreSQL lẫn DuckDB? | Nóng/transaction/index và phân tích snapshot lạnh là hai workload |
| Model forecast nhận format gì? | Tensor đúng history/node/class order, không phải JPEG |
| Thiếu camera có phải biến thành 0? | Không; giữ missing, causal repair/quality theo policy |
| Model 28 có tự phục vụ 138 node không? | Pipeline schema có thể N; bundle và model cần kiểm/đóng gói/nghiệm thu riêng |
| Forecast API chạy model mỗi request? | Không; đọc forecast do service đã tính và lưu |
| Health ready xanh có nghĩa forecast realtime? | Không; kiểm origin age và quality riêng |
| 138 đếm được nhiều ảnh thì live 28 đã PASS? | Không; hai scope tách biệt |
| `/workspace` có bảo đảm volume bền vững? | Phải kiểm mount/type, không dựa vào tên folder |
| Có backup receipt cũ là tắt pod được ngay? | Chỉ khi scope/cutoff đã bao phủ dữ liệu cần giữ và restore conditions phù hợp |
| Unit tests PASS có thay được nghiệm thu GPU? | Không; phải phân biệt bằng chứng theo từng tầng |

### 28.5. Lịch học thực tế bảy buổi

| Buổi | Việc làm | Sản phẩm bạn tự tạo |
|---|---|---|
| 1 | Đọc phần 1–7, tự vẽ sơ đồ | Một trang mô tả target, ba scope và nơi chạy |
| 2 | Đọc crawler/spool/upload; dùng lab thử các state | Bảng crash/retry cho một ảnh |
| 3 | Đọc index/outbox/bus/worker | Call path `POST /images → CountEvent` |
| 4 | Tính mean/late correction; đọc Spark/store | Ví dụ revision 4 → 5 và giải thích quality |
| 5 | Đọc lake writer/reader/DuckDB/retention | Giải thích được “COMMITTED snapshot nào, gồm file nào?” |
| 6 | Đọc preprocessing/bundle/ba model/forecast API | Vẽ tensor shapes và dự báo tại một origin |
| 7 | Đọc backup/138/acceptance và tự trả lời bảng câu hỏi | Một bài trình bày 10 phút có phạm vi bằng chứng rõ ràng |

Bạn đã hiểu hệ thống ở mức có thể bảo vệ khi tự lần theo được một forecast về model ID, tensor input, chuỗi phút/revision, detector identity và ảnh nguồn; đồng thời giải thích được các khoảng thiếu và failure windows còn lại.
