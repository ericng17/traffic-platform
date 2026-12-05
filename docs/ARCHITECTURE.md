# Thiết kế dữ liệu và phục hồi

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
PostgreSQL outbox/counts/forecasts hiện chưa tự xóa. Archive/HF sync và backup phải được vận hành.
Không bật cleanup trước khi kiểm chứng khả năng replay và nhu cầu báo cáo.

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

Raw images ở HF hiện có. Silver counts/minutes và Gold forecasts/tensors xuất xuống volume VPS;
`sync-lake` gửi bản sao sang HF Bucket khi được vận hành. File Parquet có schema cố định,
bao gồm kiểu counts ngay cả khi cả batch lỗi. Minute corrections có revision riêng.
Đọc nhiều file cần khử trùng theo event ID, hoặc chọn revision lớn nhất cho camera/detector/phút.

Archive đánh dấu DB sau khi ghi file + fsync + atomic rename. Crash trước DB commit có thể
để lại file đã ghi; tên theo content identity cho phép retry. Archive flag chỉ chứng minh
file trên volume đã có, không chứng minh HF sync đã hoàn tất.

PostgreSQL và Spark checkpoint nằm trên persistent Docker volumes của VPS.
Không dùng HF Bucket làm Spark checkpoint mặc định khi chưa kiểm chứng filesystem semantics.
Backup dừng Spark/forecast/dispatcher trước khi chụp DB + checkpoint/lake để có điểm nhất quán.
Khi mất checkpoint, cần giữ raw inbox/outbox hoặc khôi phục từ archive; replay có thể
tốn thời gian nhưng khóa idempotency giữ counts không bị nhân đôi.
`replay-counts --parquet ... --replay-id RESTORE_ID` tạo đợt delivery mới từ archive,
kể cả khi outbox cũ còn đánh dấu đã gửi; retry cùng replay ID vẫn idempotent.

PostgreSQL là phần dùng chung có thể trở thành bottleneck; cấu hình này ưu tiên 144 camera
và khả năng chứng minh scale GPU workers. Không có cam kết throughput trước benchmark VPS.
