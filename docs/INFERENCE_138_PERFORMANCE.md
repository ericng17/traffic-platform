# Tối ưu inference bucket 138 camera — 2026-12-17

> Cập nhật 18/12/2026: worker hiện dùng v3; xem [INFERENCE_138_GPU_V3.md](INFERENCE_138_GPU_V3.md). Nội dung dưới là triển khai v2 trước đó.

Đã triển khai driver bổ sung `scripts/inference/bucket_prefetch.py` trên hai pod.
Driver tải lô tối đa 128 ảnh, giải mã trước có giới hạn, và nạp trước trong khi
YOLO xử lý batch 16. Có backoff khi tải bị 429; Hub API bucket qua SDK được
pacing tối thiểu 1,2 giây/request, chừa quota cho token refresh của Xet.

## Nút thắt đã đo

A4000: tải/decode 16 ảnh mất 22,72 giây ở một lần đo, YOLO nóng mất 0,165–0,183
giây/batch. Query pending khoảng 0,094 giây; kiểm checksum gần 54 MB Parquet mất
0,377 giây. A4500 gặp 429 khi đo batch nhỏ. Log scanner A4000 xác nhận quota
anonymous 500 API requests/300 giây, từng bị dùng hết. Những số này là các mẫu
đo tại thời điểm đó, không phải tốc độ trung bình của toàn chiến dịch.

Transport-only 128 ảnh: A4500 16,77 ảnh/s; A4000 20,67 ảnh/s. Đo pipeline mới trên
SQLite thử riêng, 256 ảnh/GPU: A4500 14,45 ảnh/s; A4000 18,18 ảnh/s. Đã đối chiếu
16 ảnh mỗi GPU với luồng cũ: image SHA, pixel decode và counts khớp chính xác.
Phiên bản pacing bổ sung sau đó chỉ điều tiết API, không đổi detector hay số học.
Số chạy thật mới nhất và phạm vi thời gian nằm trong `summary.json` và
`live-shard-0.json` / `live-shard-1.json` tại thư mục validation này.

## Tính đúng và resume

Weights YOLOv8, ROI v2, FP32, GPU batch 16, thresholds và detector ID giữ nguyên.
Không dùng FP16, TensorRT hay thay kích thước ảnh trong thay đổi này. Source Xet
hash và SHA JPEG vẫn do reader gốc kiểm tra. Chỉ thread chính infer/commit;
speculative downloads không tự ghi kết quả. Khi speculative bulk lỗi, các row
được demand thực sự vẫn đi qua retry policy gốc. Ảnh upload muộn được xét bằng
pending query và demand fallback; không bị bỏ vì đã prefetch lô khác.

Ready queue có giới hạn và chỉ một lô speculative đang tải. Không tăng queue
SQLite vượt budget cũ. Scanner vẫn dùng cursor, quét lại ảnh mới và đối soát
lịch sử; pacing khiến các vòng quét có thể dài hơn nhưng không bỏ prefix.

Rollout dừng từng worker bằng SIGTERM, có SQLite backup trước khi đổi driver;
không force kill, không reset checkpoint hoặc xóa identity. File gốc của runner,
detector, decode và configs trên pod được kiểm theo deployment manifest trước
rollout và không sửa. Original job/detector identity vẫn kiểm tra như cũ vì đây
là thay đổi transport/scheduling; fingerprint của execution driver bổ sung
được ghi rõ vào `shard-XX/execution-driver.json`, không giả làm source runner gốc.

## Vận hành

Worker thật chạy file `/workspace/traffic-platform-138/incoming/bucket_prefetch.py`
với command `watch`, config và shard index cũ, thêm `--transport-batch 128`.
Environment giữ CUDA_VISIBLE_DEVICES=0, OMP_NUM_THREADS=2 và HF/cache settings
như script `run_bucket_worker.sh` gốc. Session vẫn là `traffic138-shard0` / 1.

Trên mỗi pod, `shard-XX/performance.json` cập nhật sau khoảng 30 giây xử lý,
gồm thời gian chờ dữ liệu, thời gian infer, prefetch hits, API pacing và throughput
từ lúc khởi động driver. Nếu một lệnh mạng đang chờ lâu, file này không cập nhật
cho đến khi batch trả về; xem thêm timestamp và log để tránh đọc số cũ như số mới.

Từ local có thể lấy báo cáo:

```bash
python3 scripts/inference/prefetch_ops.py live --shard 0
python3 scripts/inference/prefetch_ops.py live --shard 1
```

Helper dùng SSH multiplex để giảm handshake và chịu được vài lần timeout kết nối;
tuyến TCP trực tiếp đã rollout thành công. Để rollback: SIGTERM đúng worker,
chờ lease giải phóng rồi chạy lại
`run_bucket_worker.sh` gốc với shard/workdir cũ. Checkpoint/output vẫn tương thích.
Không mở hai owner cho cùng shard. Script gốc vẫn khởi chạy chế độ tải cũ.

Metadata của execution driver và summary cần đi cùng checkpoint khi phục hồi;
source driver được backup riêng trên HF. Bản sao counts/checkpoint định kỳ vẫn
do controller hiện có quản lý; thay đổi này không xử lý timeout của luồng backup.

## Kiểm tra

18 kiểm thử CPU đạt, gồm luồng gốc và các case prefetch: exactly-once commit,
speculative transfer failure, ảnh cũ tới muộn, dừng/resume không commit ảnh chưa
infer, và API pacing không chặn request ngoài bucket API. XML nằm tại `tests.xml`.

Mạng HF và quota vẫn là giới hạn; GPU không nhất thiết đạt 100% utilization sau
tối ưu. Không suy từ benchmark ngắn thành cam kết throughput hoặc ETA cả bucket.
