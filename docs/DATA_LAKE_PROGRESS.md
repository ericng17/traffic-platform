# Tiến độ data lake 28 camera — 18/12/2026

**Đã giải quyết disk/backup và triển khai retention. Coverage đã có policy, lịch đo và cảnh báo;
chưa PASS vì một camera nguồn không có ảnh và tổng coverage dưới ngưỡng.**
Luồng counts ảnh mới → Silver → Gold vẫn chờ GPU riêng cho nguồn 28. Không truy cập hai GPU nguồn 138.

Postflight: **15:22 ngày 18/12/2026 giờ Việt Nam**.

| Hạng mục | Trạng thái đã kiểm chứng |
|---|---|
| Disk | Ổ boot đã nhận **50 GiB** sau restart; filesystem còn **22.11 GiB trống** |
| Dự phòng backup | PASS; cần 3.65 GiB, dư 18.47 GiB so với guard |
| Backup HF mới | **COMMITTED**: `b259c0b4a71b4d47a8d399505bfcb67b`, 829,514,175 bytes; upload/readback đạt |
| Retention | **Đã bật `LAKE_RETENTION_APPLY=1`**, hot 48 giờ/cache 24 giờ; readback trước purge raw/forecast cũ |
| Nghiệm thu retention | 6 files Silver/Gold lịch sử readback từ HF thật; cycle đầu dọn **2.224 cache files**; timer đã tự chạy thêm job **1035**, apply=true, SUCCEEDED |
| Index ảnh lịch sử | Vẫn đủ **2.544.857 ảnh**, không bị retention xóa |
| Index ảnh mới | **715,382 ảnh**, 715,288 có Bronze pointer; pending outbox 10 |
| Crawler | Đủ roster 28, cadence 13 giây; pending 36 ảnh; lịch vẫn tiến |
| Coverage 24 giờ | **93.43% ACK**, p95 slot→ACK 32.889 giây; policy đã chốt **≥95% tổng / ≥90% từng camera** |
| Gate coverage | **FAIL**; camera `58747923b807da0011e33cf5` đạt 0%, nguồn trả IMAGE NOT AVAILABLE |
| Counts mới → Silver → Gold | **Counts live = 0**; chờ GPU riêng và nghiệm thu inference |
| DuckDB, Silver/Gold lịch sử | Đã nghiệm thu đợt trước: 2.544.857 counts, 729.716 camera-phút; không quét lại toàn bộ trong đợt này |
| Forecast/dashboard | Đã triển khai, hiện là forecast lịch sử; chưa có forecast từ phút mới |

## Ba gap vừa triển khai

**1. Disk/backup:** VPS đã nhận 50 GiB; backup thật đã thành công sau tăng disk.
Service có preflight dùng chung phép tính với monitor, chỉ thu hồi build cache Docker không dùng
trên 24 giờ khi thiếu dự phòng. Giữ nguyên guards và mã hóa; không tự xóa data lake hoặc backup HF.
Snapshot mới là bản trước khi bật retention để rollback; chưa diễn tập full restore snapshot mới này.

**2. Retention:** đã kiểm thử và bật trên VPS. Trước purge, cần đúng receipts/revision/destination/lane,
không dirty/new event, readback đúng manifest/objects HF, rồi seal và xóa trong một transaction.
Remote lỗi/hỏng thì rollback. Giữ durable image/count index, minute history, pending staging và
forecast mới nhất. Counts live hiện 0 nên raw minute đủ điều kiện trên production vẫn 0;
không dùng dữ liệu giả để tuyên bố purge raw live đạt. Đã kiểm chứng corruption/retry/correction,
replay sau seal, catalog restore và đọc cold bytes bằng tests; source guards API/Spark khớp bản kiểm thử.

**3. Coverage:** người vận hành đã chốt ngưỡng 95%/90%. Timer đo 24 giờ mỗi 15 phút,
spool read-only, đủ 28 camera và downtime trong mẫu số; metric dùng ảnh đã upload và API ACK.
Cảnh báo SLO/source xuất hiện trong monitor. Camera lỗi trả PNG placeholder 284×177, 2.638 bytes,
đã xem và xác nhận dòng IMAGE NOT AVAILABLE. Crawler mới ghi `SOURCE_IMAGE_UNAVAILABLE`,
không upload placeholder, không điền count 0 hoặc đổi roster. Mã lỗi mới đã xuất hiện trong ledger.

**Phần coverage còn chặn:** cần khôi phục ảnh thật tại nguồn camera rồi có cửa sổ 24 giờ đạt
ngưỡng đã chốt. Code xử lý và kiểm tra tự động đã xong; gate chất lượng dữ liệu hiện vẫn FAIL.

## Vận hành và kiểm thử

Lake timer đã sửa `OnActiveSec=1min` để tự có lịch khi bật lại sau stop/start/reboot;
đã quan sát một cycle tự chạy thành công. Backup/lake/coverage/monitor timers đều active.
Monitor hiện có: `WARN_CAMERA_COVERAGE_SLO_FAILED`, `WARN_CAMERA_SOURCE_UNAVAILABLE`.

Rolling soak 24 giờ hiện **FAIL**, có 125 mẫu critical từ giai đoạn
backup thiếu đĩa trước sửa. Đợt trước từng PASS; không reset lịch sử lỗi để tạo PASS mới.
Hệ thống tiếp tục thu thập cửa sổ sạch sau sửa; cảnh báo hiện tại xem riêng ở dòng monitor trên.

**133 tests passed, 1 Kafka test skipped** vì không dựng broker test trong đợt này;
lint file sửa đạt. Không train model, không chạy inference GPU, không sửa luồng 138, chưa commit/push.

## Còn thiếu để hoàn tất hệ thống live

1. Khôi phục ảnh nguồn camera lỗi và nghiệm thu lại coverage 24 giờ.
2. Cấp GPU riêng cho nguồn 28; chạy/đối soát ảnh→counts→Spark→Silver→Gold, sau đó kiểm detector/bundle
   parity và forecast từ phút mới.
3. Theo dõi cửa sổ soak sạch sau sửa, dung lượng dài hạn và tiếp tục full restore định kỳ.

[Hướng dẫn backup/retention/coverage](LAKE_GAPS_RUNBOOK.md) ·
[Baseline triển khai và bằng chứng](baselines/lake-gaps-20261218.json) ·
[Chuẩn bị GPU nguồn 28](LIVE_COUNTS_RUNBOOK.md).
