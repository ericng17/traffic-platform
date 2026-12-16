# Tiến độ data lake — kiểm tra lại 15/12/2026

**Dung lượng, uploader/backlog và backup đã được phục hồi; toàn bộ data lake live chưa nghiệm thu xong.**
Số liệu dưới đây lấy trực tiếp từ VPS lúc khoảng **00:04 ngày 15/12 giờ Việt Nam**.

| Hạng mục | Kết quả |
|---|---|
| Dung lượng | Còn khoảng 2,7 GiB trống; không xóa database hoặc JPEG pending |
| Uploader | Batch + process/cache riêng từng lô; cache được dọn cả khi lỗi/timeout |
| Pending lúc kiểm tra | 50 ảnh (~2 MiB), không có pause retry; lịch crawler vẫn cập nhật |
| Quarantine | 0; 41 ảnh trước đó đã được xác minh và ACK, giữ nguyên checksum |
| Kiểm tra cache sau sửa | 3 mẫu liên tiếp: 38/52/53 pending; tmpfs dùng khoảng 0,1–0,5 MiB |
| Index ảnh mới | 85.718 ảnh; 84.900 đã có Bronze receipt, phần còn lại chờ chu kỳ lake writer |
| Lake/backup | Hai job đều success; hai timer active; backup mới nhất COMMITTED |
| Kiểm thử phạm vi sửa | 80 passed |
| Dữ liệu lịch sử | 2.544.857 ảnh/counts; 729.716 camera-phút Gold đã publish/readback/restore |

Lần kiểm tra lại phát hiện bản giới hạn cache tmpfs trước đó vẫn có thể đầy sau khi chạy lâu.
Đã sửa vòng đời cache bằng child process cho từng lô; partial download bị lỗi transport
được retry, không coi là bằng chứng ảnh remote hỏng. Một ảnh HTTP_422 được giữ riêng cho đến
khi upload/readback bằng cache sạch thành công rồi mới retry qua ledger/ACK.
Không bỏ qua checksum, đổi identity hoặc tự gán ảnh lỗi thành count bằng 0.

## Các khâu còn thiếu để chốt toàn bộ lake

1. **Counts ảnh mới → Silver → Gold:** `image_count_records` hiện vẫn 0. Cần nối/triển khai
   worker inference, đối soát counts ảnh mới và nghiệm thu Gold phút mới chạy xuyên suốt.
   Counts/Gold lịch sử đã hoàn thành không thay thế gate live này.
   Cập nhật 15/12: đã hoàn thiện worker retry/dedup/cache, compose/systemd cho GPU và CLI
   `live-counts-check` đối soát Bronze/counts/Spark/Silver/Gold từ cache trống.
   55 test passed, 1 Spark test skipped; chưa triển khai GPU và chưa PASS live.
   Kiểm tra VPS lúc 01:04: 93.154 ảnh mới, counts vẫn 0. Đang chờ cấp máy GPU.
   Xem [runbook counts live](LIVE_COUNTS_RUNBOOK.md).
2. **Retention:** `LAKE_RETENTION_APPLY=0`; còn nghiệm thu guards/receipts đúng revision
   trước khi bật dọn dữ liệu nóng. Không bật chỉ để giải phóng đĩa khi dữ liệu chưa verified.
3. **DuckDB:** code và kiểm thử local có; chưa nghiệm thu query snapshot HF/catalog thật
   từ cache trống. Extra query chưa có trong API container hiện tại; có thể chạy trên máy phân tích,
   không bắt buộc biến API thành SQL server.
4. **Vận hành/DR:** còn soak 24 giờ, coverage/latency/backlog khi lỗi mạng và Spark thực sự
   tiếp tục query từ checkpoint sau restore. Backup PostgreSQL/Kafka trước đây đã diễn tập restore;
   snapshot mới được upload/readback, chưa chạy thêm một full restore drill trong đợt này.
5. **Đồng bộ source:** code sửa đang ở working tree local/VPS; chưa tự commit/push GitHub.

Không cần train lại các model đã có để hoàn thành các bước trên. Không dùng counts test/fixture
hoặc container đang running thay cho bằng chứng inference ảnh/GPU.

Bằng chứng: [sửa cache](baselines/crawler-cache-20261214.json),
[vận hành/backup](baselines/lake-operations-20261214.json),
[dữ liệu lịch sử](baselines/history-28-20261210.json).
