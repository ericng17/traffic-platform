# Khởi động lại nguồn 28 camera và đo bottleneck — 21/12/2026

Luồng realtime đã chạy lại bằng GPU thuê mới. Crawler, dispatcher, Kafka, Spark,
forecast CPU, API, Grafana, Prometheus và các trang log đều hoạt động khi kiểm tra.
Ba model STGCN, DCRNN và Graph WaveNet đã đọc phút mới; không dùng lại mốc dự báo
lịch sử để báo thành công. Các worker 138 camera không được khởi động.

Bằng chứng có thể đọc bằng máy: [baseline](baselines/gpu28-restart-20261221.json).
Ảnh không được tải về máy cá nhân trong quá trình chẩn đoán; probe ảnh chạy trên GPU.

## Phạm vi khởi động và dữ liệu

- Worker: `gpu-03`, RunPod `vh262zvqxmaj7`, RTX 2000 Ada 16 GiB.
- Endpoint SSH: `213.173.108.102:18490`.
- Runtime và weights/ROI được kiểm checksum; detector ID khớp bundle đã triển khai:
  `f7e1e0140270c78c5a364b119915cd516a61609bc8305d6d2bc2f02bd03652f9`.
- Forecast tiếp tục chạy trên CPU VPS, giữ nguyên ba checkpoint và preprocessing.
- Luồng live v3 lấy ảnh từ **18:32:48 ngày 21/12/2026, giờ Việt Nam**.
  Consumer group cũ và ảnh/index cũ được giữ lại cho backfill. Đây là quyết định
  ưu tiên realtime sau gián đoạn dài; không phải bằng chứng backlog v2 đã xử lý xong.
  Đổi GPU lần tiếp theo phải tiếp tục offset v3; không tạo cutoff mới theo thói quen.
- Service forecast được bật lại lúc 18:33:19. Các service đã chạy được giữ nguyên
  image/config, tránh khởi động lại toàn bộ không cần thiết.

## Kết quả trên dữ liệu mới

API lúc **18:54:53** trả `state=available`, `stale=false`, origin **18:53:00**.
Cả ba model có origin này, phát hành khoảng **18:54:34**. Độ tuổi origin tại lúc đọc
API là **113,7 giây**. Cấu hình `FINALIZE_DELAY_SECONDS=90` cố ý đợi dữ liệu đến muộn
trước khi forecast; đây là near realtime theo phút, không phải dự báo ngay từng ảnh.

Kafka images có tổng lag tại ba lần đo:

| Giờ Việt Nam | Tổng lag, 12 partition |
|---|---:|
| 18:40:18 | 0 |
| 18:46:04 | 28 |
| 18:55:06 | 17 |

Lag dao động trong cỡ một batch, chưa có bằng chứng tích lũy liên tục trong cửa sổ này.
Hai mốc cuối cũng có 32 rồi 9 counts đang ở outbox, đều vừa được tạo. Mẫu
`pg_stat_activity` không có PID chặn worker. Snapshot cuối thấy `DataFileRead` khoảng
8 ms; snapshot trước là chờ client. Không có cơ sở quy lỗi độ trễ hiện tại cho Kafka
hoặc lock PostgreSQL kéo dài.

## Thời gian trong worker

Quan sát GPU khoảng **19 phút**, hoàn tất **119 batch / 1.873 ảnh**, supervisor
không restart. Số lượng ảnh mỗi batch thay đổi theo dữ liệu đến, tối đa cấu hình 32.

| Công đoạn | P50 giây/batch | P95 giây/batch |
|---|---:|---:|
| Đọc dedup PostgreSQL | 0,871 | 1,527 |
| Tải ảnh, checksum và decode | 1,916 | 3,774 |
| YOLO | 0,152 | 0,310 |
| Ghi counts vào outbox PostgreSQL | 1,326 | 2,289 |
| Kafka commit | 0,222 | 0,472 |
| Tổng sau khi consume trả batch | 4,891 | 7,582 |

`consume_seconds` thường 2 giây; thời gian này nằm ngoài `seconds` của batch.
Các chu kỳ consume rỗng có thể tạo khoảng cách dài giữa hai batch. Log tiến độ mới
phân biệt đang chờ message với đang tải ảnh, inference, ghi outbox hoặc commit.
Không cộng các P95 trong bảng để suy ra P95 tổng.

Trong cửa sổ này, chi phí xử lý chủ yếu nằm ở I/O tải ảnh và giao dịch PostgreSQL.
YOLO không phải công đoạn chiếm nhiều thời gian. Chưa có bằng chứng cần thêm GPU
cho tải thực tế đang đến; chưa nghiệm thu năng lực ở tải tối đa liên tục 28/13 ảnh/s.

## Độ trễ trước và sau GPU

Cửa sổ ảnh gần nhất, truy vấn theo camera/thời gian và kiểm count theo image ID:

| Chỉ số | Mẫu | P50 giây | P95 giây |
|---|---:|---:|---:|
| Ảnh chụp → index PostgreSQL | 545 | 18,38 | 29,11 |
| Ảnh chụp → count được Spark ghi nhận | 474 | 49,45 | 65,11 |
| Slot crawler → upload được xác minh | 569 | 24,57 | 39,63 |
| Slot crawler → API ack | 569 | 26,28 | 41,45 |

Đây là các tập mẫu và gốc thời gian khác nhau. Không trừ trực tiếp các percentile
để gán thời gian cho một stage. Counts chưa hoàn tất tại lúc đọc không nằm trong
phân phối latency counts. Timestamp PostgreSQL là timestamp transaction, không phải
phép đo chính xác thời điểm commit; snapshot các camera cũng không đồng thời tuyệt đối.

Đường capture/upload/ack tạo ra hàng chục giây độ trễ trước khi inference bắt đầu.
Crawler còn 24 ảnh pending, khoảng 1,13 MiB, tuổi slot cũ nhất khoảng 25,5 giây,
không có pause tại lúc đọc. Chưa thấy backlog upload lớn tại mốc này.

## Chi phí thừa đã xác minh trong đường đọc HF

Probe độc lập đọc 8 ảnh ở 4 camera, không publish counts hoặc sửa worker production.
Mỗi cách đều kiểm SHA256 và decode JPEG thành công:

| Cách đọc | Tổng thời gian 8 ảnh | Lượt API liệt kê thư mục |
|---|---:|---:|
| `SourceCache.image`, cache ban đầu trống | 7,05 giây | 11 |
| Đọc lại từ cache ảnh | 0,025 giây | 0 |
| GET object URL trực tiếp, bỏ tra thư mục | 3,38 giây | 0 |

Với Hub 1.33.0, `HfFileSystemStreamFile` vẫn gọi `fs.url()` khi mở kết nối;
`url()` kiểm `isdir()`, dẫn đến đọc metadata/thư mục bucket. Vì vậy `block_size=0`
không loại bỏ hoàn toàn việc liệt kê thư mục. Comment hiện có trong `sources.py`
không đủ để bảo đảm hành vi đó. Cache thư mục làm chi phí này giảm ở các lần đọc sau.

Đây là overhead đã tái hiện, chưa đủ chứng minh là nguyên nhân duy nhất của độ trễ
hàng chục phút ở GPU cũ. Probe nhỏ, đọc tuần tự, direct GET dùng HTTP client khác,
và worker thật có 8 download threads; không suy ra hệ số tăng tốc production từ bảng.
Đường transport production **chưa được thay đổi** trong task chẩn đoán này.

## Chất lượng dữ liệu còn hạn chế

Camera `58747923b807da0011e33cf5` không có ảnh hợp lệ, báo
`SOURCE_IMAGE_UNAVAILABLE`. Phút origin mới có **27 node eligible**, một node thiếu;
dự báo vẫn gắn `degraded=true`. Không thay count thiếu bằng số 0.

Cửa sổ crawler 18:48:56–18:53:56 có **569/644 slot accepted = 88,35%** cho đủ 28
camera: 22 fetch errors ở camera trên, 11 lượt missed, 14 unchanged, và 28 slot
không có bản ghi riêng nhưng có gap ledger dài 13 giây. `DOWNTIME` là tên lý do
trong ledger, chưa chứng minh VPS đã reboot. Coverage 5 phút này chưa phải nghiệm thu
SLO 24 giờ; không loại camera lỗi khỏi mẫu số để làm đẹp kết quả.

Sau gián đoạn qua đêm, cửa sổ input 60 phút mới có observed fraction **33,75%**
tại lần đọc cuối. Một camera thiếu lâu làm `max_gap_minutes` rất lớn; số này là tuổi
thiếu dữ liệu của node, không phải thời gian worker đang kẹt. Cần phân biệt dự báo
còn mới với dự báo có đủ quan sát chất lượng tốt. `warmup=false` phản ánh binding
đã qua mốc khởi tạo cũ, không khẳng định lịch sử sau restart đã đầy đủ.

## Đã triển khai trong task này

- Provision GPU mới từ dependency lock và artifacts đã pin; kết nối forwarding
  Kafka/PostgreSQL, bật count worker và forecast CPU.
- Thêm log trước từng stage, thời gian consume/commit và khoảng timestamp ảnh;
  timeout tải ảnh vẫn giữ offset pending, không công bố counts giả.
- Supervisor và trang log GPU hiển thị bước hiện tại; log reader trên VPS đã trỏ
  sang `gpu-03`, cập nhật qua timer.
- Xác minh route/auth trên domain, Prometheus target API `up=1`.
- Kiểm thử: **31 passed, 1 skipped**; Ruff và JavaScript syntax pass. Test bị skip
  cần PostgreSQL integration riêng, không được tính là đã chạy.

URL:

- [Forecast](https://hcmtraffic.duckdns.org/dashboard)
- [Tổng quan vận hành](https://hcmtraffic.duckdns.org/ops/)
- [Log GPU](https://hcmtraffic.duckdns.org/ops/gpu/)
- [Log Docker](https://hcmtraffic.duckdns.org/logs/)
- [Grafana](https://hcmtraffic.duckdns.org/grafana/)
- [Prometheus](https://hcmtraffic.duckdns.org/prometheus/)
- [Crawler](https://hcmtraffic.duckdns.org/crawler/)

Ưu tiên tối ưu tiếp theo là đường HF object/download và thời gian capture/upload/ack,
sau đó giao dịch PostgreSQL qua mạng. Giữ checksum, size bound, retry, dedup và thứ tự
outbox trước Kafka commit. Tiếp tục quan sát cả lag lẫn coverage; lần khởi động này
chưa tái hiện được stall nhiều phút của GPU cũ và chưa chứng minh tải 144 camera.
