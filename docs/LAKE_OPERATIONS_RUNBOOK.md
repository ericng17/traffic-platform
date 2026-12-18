# Dung lượng, uploader và backup

Cập nhật 18/12: [disk 50 GiB, backup mới, retention và coverage](LAKE_GAPS_RUNBOOK.md).

**Cập nhật kiểm tra lại đêm 14–15/12:** phát hiện cache Xet dùng chung làm đầy tmpfs sau
khi chạy lâu. Đã chuyển sang process/cache riêng cho từng lô, có deadline và cleanup khi
thành công/lỗi/timeout; đọc dở do lỗi transport không còn bị phân loại thành checksum conflict.
41 ảnh quarantine đã được xác minh lại và nhận ACK, giữ nguyên ID/checksum. Xem
[bằng chứng mới](baselines/crawler-cache-20261214.json) và [tiến độ hiện tại](DATA_LAKE_PROGRESS.md).
Kết quả nghiệm thu ngắn bên dưới là biên bản trước lần sửa vòng đời cache này.

Áp dụng cho VPS `/opt/traffic-platform`, cohort 28 camera, cadence 13 giây.
Bằng chứng: [baseline](baselines/lake-operations-20261214.json),
`data/validation/lake-operations-20261214/`.

## Kết quả nghiệm thu 14/12/2026

| Hạng mục | Kết quả |
|---|---|
| Dung lượng trống | Khoảng 1,03 → 2,90 GiB sau dọn cache, drain và backup mới |
| Backlog cũ | Đã xử lý hết; cửa sổ đo 995,4 giây: 6.416 → 46 pending, watermark cũ còn 0 |
| Tốc độ ACK đo được | Trung bình 8,367 ảnh/giây trong cửa sổ drain; backpressure không tăng |
| Sau backup | 30 ảnh đang xử lý ở snapshot kiểm tra, toàn bộ service trở lại running |
| Kiểm thử | 75 passed; partial upload, retry, checksum, cleanup và backup failure |
| Backup pending | `e29cff1b9cfc46bab4046d951d531044`, 802.551.036 bytes, COMMITTED |
| Backup mới | `d59ba11aa5644092b91db95fb038e02c`, 422.748.040 bytes, COMMITTED |
| Đọc ảnh sau cleanup | UI tải từ HF khi JPEG local đã xóa, khớp SHA256 |

Backup mới capture lúc **18:31:19 ngày 14/12 giờ Việt Nam**, service `Result=success`,
cả lake/backup timer active. Khoảng database bị fence để capture đo được khoảng **122,7 giây**;
tổng downtime còn gồm quiesce/startup, không tính khoảng này là coverage live thành công.
Index lịch sử vẫn 2.544.857 ảnh; retention vẫn dry-run, incremental counts vẫn 0.
Đây là nghiệm thu ngắn theo phạm vi bên dưới, không phải bảo đảm capacity dài hạn.

## Thay đổi

- 2 uploader, mỗi lô tối đa **128 ảnh / 8 MiB**. Gộp metadata/upload/readback HF theo lô,
  vẫn kiểm SHA256 từng ảnh. Batch không phải transaction: chỉ từng ảnh readback thành công
  mới được gửi metadata. Partial failure/mất ACK retry nguyên ID/key; conflict/hỏng giữ quarantine.
- Log `upload_batch images=... verified=... seconds=...` để đo tốc độ thật.
  Lỗi HTTP 401 bị hf_xet bọc được chuẩn hóa thành `HTTP_401`, retry tối thiểu 5 phút,
  không đưa URL ký/token vào log hoặc ledger.
- Cache Xet nằm trong thư mục riêng từng lô dưới `/tmp`, chung tmpfs **256 MiB** với file readback tạm.
  Shard cache 64 MiB là soft limit; tmpfs là giới hạn dung lượng cứng cho `/tmp`.
  Tmpfs dùng RAM, tính trong giới hạn 1 GiB của crawler. Cần theo dõi RAM/ENOSPC;
  không tuyên bố không thể OOM. JPEG pending và ledger vẫn ở volume bền vững `/data/spool`.

  Bản hiện tại không tái sử dụng thư mục cache toàn cục giữa các lô: child process nhận
  `HF_HOME`/`HF_XET_CACHE`/`TMPDIR` riêng và kết thúc sau mỗi lô, thư mục được dọn sau khi
  process đã thoát. Deadline mặc định 180 giây; quá hạn giữ ảnh pending và retry.
- Backup retry bundle đã seal giữ nguyên ciphertext/key. Sau remote readback, ghi receipt
  COMMITTED rồi kết thúc lượt phục hồi; không lập tức pause writers để capture một snapshot thứ hai.
- Trước capture mới, kiểm free ít nhất `max(min_free_bytes, 3 × bytes_backup_trước + 512 MiB)`.
  Đây là ước lượng; các guard khi dump/copy/seal/readback vẫn giữ nguyên.
- Timeout upload backup 30 phút. Khi quá hạn chỉ dừng container upload riêng của lượt đó;
  giữ bundle để retry. Cập nhật 17/12: giữ một bản local COMMITTED; không auto-prune remote backup.

Không đổi token, cohort, destination, PostgreSQL schema, hot retention hoặc inference.
JPEG local vẫn chỉ xóa sau verified upload và API ACK index + outbox.

## Kiểm tra trên VPS

```bash
cd /opt/traffic-platform
df -h /
docker stats --no-stream
docker compose -f infra/compose.crawler.yaml logs --since=10m crawler
docker compose -f infra/compose.crawler.yaml exec -T crawler \
  traffic-platform crawl --spool /data/spool --status
systemctl show traffic-backup.service -p ActiveState -p Result -p ExecMainStatus
```

Pending nhỏ có thể là ảnh đang xử lý. Pending/backpressure tăng dài hạn nghĩa là throughput
hoặc dung lượng chưa đáp ứng workload. Không tính camera lỗi thành count bằng 0.

## Dọn riêng cache HF cũ

Xem trước, không thay đổi service hoặc dữ liệu:

```bash
python3 scripts/ops/lake_storage_maintenance.py
```

Thu hồi cache có thể tái tạo:

```bash
python3 scripts/ops/lake_storage_maintenance.py --clear-hf-cache --apply
```

Lệnh xác minh đúng container/mount, dừng crawler, xóa riêng `/data/hf/xet`, checkpoint WAL
rồi bật lại trạng thái chạy trước đó cả khi cleanup lỗi. Khoảng dừng tính vào coverage.
Không xóa JPEG pending, database, lake objects, backup hoặc Docker image rollback.
Không dùng `down -v`, `docker volume prune` hay `git clean -fdx` để xử lý backlog.
Không có cron tự xóa image/volume trong thay đổi này.

## Chạy lại backup

```bash
systemctl start --no-block traffic-backup.service
journalctl -u traffic-backup.service -f
```

Chỉ tính thành công khi service có `Result=success` và `/var/lib/traffic-backup/latest.json`
trỏ receipt COMMITTED sau remote readback. Timer active không đủ chứng minh backup thành công.
Retry bundle cũ giữ thời điểm snapshot cũ; không biến thành snapshot tại thời điểm retry.
Khóa age tiếp tục giữ ngoài VPS. Không hạ guard dung lượng để ép backup chạy.

## Triển khai và rollback

Source/biên bản trên VPS: `/opt/traffic-platform-deploy/lake-operations-20261214/`.
Image trước thay đổi: `traffic-platform-crawler:pre-lake-ops-20261214` và
`traffic-platform-backup:pre-lake-ops-20261214`. Source trước sửa: `before.tar.gz`.

Với image mới đã có trên VPS:

```bash
docker compose -f infra/compose.crawler.yaml up -d --no-build
```

Khi rollback: tránh lúc backup đang capture, dừng crawler/UI, khôi phục file từ `before.tar.gz`;
riêng `crawler_transport.py` lấy từ `before-final.tar.gz`, `backup_capture.py` lấy từ
`backup_capture-before.py`. Retag image trước thay đổi rồi recreate. Giữ nguyên volume.
Khi cài từ clone mới, build bằng
Dockerfile chuẩn trong repo. Phần sửa hiện ở working tree local/VPS, chưa tự commit/push GitHub.

Kiểm thử: `data/validation/lake-operations-20261214/tests.xml`.
Đợt này không đóng nghiệm thu GPU → Silver → Gold, Spark resume sau restore, soak 24 giờ hoặc 144 camera.
