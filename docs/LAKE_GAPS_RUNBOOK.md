# Backup, retention và coverage 28 camera — 18/12/2026

**Backup và bật retention đã được triển khai/nghiệm thu trên VPS. Coverage đã có policy và lịch
kiểm tra tự động, nhưng kết quả hiện FAIL vì nguồn camera chưa có ảnh và tổng coverage dưới ngưỡng.**
Không đổi roster, không thay ảnh thiếu bằng 0, không truy cập hai GPU đang inference nguồn 138.
Số liệu cuối đợt và receipt: [baseline](baselines/lake-gaps-20261218.json).

## Backup và dung lượng

VPS đã nhận ổ **50 GiB** sau lần restart của người vận hành; filesystem cũng đã mở rộng.
Trước đó đã thu hồi **2,311 GB Docker build cache** cũ, không xóa image có tag, volume,
database, JPEG pending hoặc checkpoint. Kết quả `docker builder prune` là số bytes/cache Docker
báo thu hồi; mức tăng free thực tế còn phụ thuộc shared layers và dữ liệu đang phát sinh.

Backup mới `b259c0b4a71b4d47a8d399505bfcb67b` đã upload/readback lên
`hf://buckets/ericng17/traffic-platform-backups`, receipt **COMMITTED**, ciphertext
**829.514.175 bytes**. Đây là snapshot trước khi bật retention, phục vụ rollback;
không phải tuyên bố đã full-restore snapshot mới này. Khóa age private vẫn ở máy operator.

Service backup có `ExecStartPre` gọi [backup_capacity.py](../scripts/ops/backup_capacity.py):

- Dùng chung phép tính dung lượng với preflight thật, gồm cả source bytes đã đo.
- Khi dự phòng thấp, chỉ prune build cache không còn dùng trên 24 giờ, giữ khoảng 1 GB cache.
- Nếu vẫn thiếu đĩa, trả `BLOCKED_CAPACITY`; chưa dừng writers hoặc tạo snapshot mới.
- Giữ nguyên guards trong dump/copy/seal/readback; không tự xóa backup HF hoặc dữ liệu lake.

Trên VPS, kiểm tra không dọn cache:

```bash
cd /opt/traffic-platform
PYTHONPATH=src python3 scripts/ops/backup_capacity.py
systemctl show traffic-backup.service -p ActiveState -p Result
journalctl -u traffic-backup.service -n 15 --no-pager
```

Thêm `--reclaim-build-cache` nếu muốn chạy đúng preflight có cleanup như service.
Giữ một ciphertext COMMITTED local; các phiên bản HF không bị tự prune.
Disk lớn hơn giải quyết headroom hiện tại; tiếp tục theo dõi tăng trưởng hằng ngày.

## Retention đang bật

`LAKE_RETENTION_APPLY=1` trên VPS, hot window **48 giờ**, cache window **24 giờ**.
Lake dùng image `traffic-platform-lake:retention-20261218` qua `infra/compose.retention.yaml`.
Default trong source vẫn là tắt cho môi trường mới chưa được nghiệm thu.

Raw counts chỉ được retire khi cả bucket camera/detector/phút đủ điều kiện:

1. Đã quá hot window theo thời điểm nhận event, không còn dirty minute/event mới.
2. Revision phút đúng tổng số observations; có receipt counts, minute Silver và Gold đúng
   bucket/lane/revision, cùng commit COMMITTED.
3. **Tải lại và kiểm checksum manifest/objects HF theo snapshot receipt**, không dùng warm cache
   để thay readback. Tensors đã dedup được kiểm theo object ID của receipt.
4. Seal phút rồi mới xóa raw/outbox đã ACK, trong cùng transaction PostgreSQL.

Nếu readback lỗi/hỏng, transaction rollback; raw rows và seal chưa được commit.
Replay/late count vào phút đã seal thành `RETIRED_MINUTE`; sửa lịch sử cần rebuild từ lake.
CLI thủ công mặc định tối đa 100 camera-phút, tham số cho phép 1–1.000.
Job tự động dùng 1.000 camera-phút/cycle để đủ xử lý 756 camera-phút phát sinh trong
27 phút (12 phút job tối đa + 15 phút nghỉ) ở workload 28 camera; budget 100 không theo kịp. Object readback trên 128 MiB
bị chặn để xử lý riêng; không bỏ qua guard.

Giữ nguyên `image_records`, `image_count_records`, index ảnh lịch sử, minute history và
forecast mới nhất theo deployment/lane. Forecast cũ cần cả receipt output/input và readback.
Cache chỉ dọn objects đã verified, quá hạn và không thuộc pending commit; pending staging được giữ.

Nghiệm thu đã chạy:

- Đối chiếu hashes Store/streaming/live index/receipts/catalog trong API và Spark với source kiểm thử.
- Readback HF thật 6 files của counts, minute Silver và Gold từ source 28 camera lịch sử.
- Dry-run trước apply; cycle apply thành công, dọn **2.224 cache files**.
- Index lịch sử vẫn **2.544.857 ảnh**; index live tăng bình thường, không bị xóa.
- Counts live hiện **0**, nên chưa có raw minute live đủ điều kiện để purge thật trên production.
  Không tạo counts giả để đóng gate này; tests đã kiểm corruption/rollback/replay và cold restore.

Lake timer có `OnActiveSec=1min`, sau đó chạy lại 15 phút sau khi service kết thúc.
Đã sửa trường hợp timer active nhưng `NEXT=-` sau stop/start hoặc reboot.

```bash
systemctl list-timers --all traffic-lake.timer
systemctl show traffic-lake.service -p ActiveState -p Result
journalctl -u traffic-lake.service -n 10 --no-pager
```

Khi dùng Compose thủ công, thêm `-f infra/compose.retention.yaml` sau base/budget;
giữ overlays operations/dashboard khi recreate API/dispatch.
Rollback: đặt apply về 0 trước khi quay lại image lake cũ. Giữ catalog, receipts,
index và `lake_sealed_minutes`; không xóa seal hoặc dùng binary cũ với apply=1.
Đổi `.env` cần recreate container có sử dụng giá trị đó; API đã được recreate trong đợt này.

## Coverage đã chốt

Người vận hành đã chấp thuận [coverage-28.json](../config/coverage-28.json):

- Cửa sổ **24 giờ**, cadence **13 giây**, đủ **28 camera** cố định.
- **≥95% tổng thể, ≥90% từng camera**.
- Metric nghiệm thu: ảnh đã upload và được API ACK / toàn bộ slot dự kiến.
- Kết thúc cửa sổ lùi 60 giây để dành thời gian upload/ACK; vẫn tính toàn bộ downtime và camera lỗi.
- Thiếu lịch sử đủ cửa sổ thì `NOT_EVALUATED`, không tự PASS.

`traffic-camera-coverage.timer` chạy sau khi bật 1 phút và lặp lại mỗi 15 phút sau lần kết thúc.
Helper chạy container riêng, không network, mount spool read-only, RAM 256 MiB/0,5 CPU;
không fetch camera hoặc đổi ledger. Policy SHA256 được ghi cùng báo cáo, giữ summaries khoảng 8 ngày.

```bash
systemctl status traffic-camera-coverage.timer --no-pager
cat /var/lib/traffic-camera-coverage/latest.json
journalctl -u traffic-camera-coverage.service -n 5 --no-pager
```

Một kết quả SLO FAIL được lưu và cảnh báo; service vẫn success vì việc đo đã hoàn tất đúng.
Monitor có `WARN_CAMERA_COVERAGE_SLO_FAILED`, `WARN_CAMERA_SOURCE_UNAVAILABLE`;
báo cáo quá cũ có `CRITICAL_COVERAGE_REPORT_STALE`.

## Camera không có ảnh hợp lệ

Camera `58747923b807da0011e33cf5` trả HTTP 200 nhưng payload là PNG **284×177**, 2.638 bytes,
hiển thị **IMAGE NOT AVAILABLE**. SHA256:
`1ef51d905a2e9d42678f4a37d5d54ecf9407dfd683ef39607782ddd64ab1aed5`.
Camera đối chứng cùng endpoint trả JPEG 512×288 hợp lệ.

Crawler mới nhận diện fingerprint này và ghi `SOURCE_IMAGE_UNAVAILABLE`, vẫn thử lại theo cadence.
Không upload placeholder thành ảnh thật, không gửi ready metadata, không sinh count bằng 0,
không đổi camera ID hoặc thay camera khác vào graph. Những lỗi cũ vẫn được giữ đúng lịch sử.
Đã quan sát mã lỗi mới trong ledger sau deploy.

**Phần còn phụ thuộc bên ngoài:** khôi phục ảnh tại nguồn camera hoặc có quyết định thay camera
và migration graph/ROI/cohort riêng. Chỉ thêm code không thể tạo ra ảnh giao thông nguồn đang thiếu.
Sau khi nguồn phục hồi, cần một cửa sổ 24 giờ đạt policy đã chốt; chưa được coi coverage đã PASS.

## Kiểm chứng và giới hạn

133 tests passed, 1 Kafka test skipped vì không dựng broker test trong đợt này; lint file sửa đạt.
Tests gồm readback hỏng dù có warm cache, sai receipts/revision/destination, retry/sealed minute,
catalog restore và đọc cold bytes, index không mất, coverage không che camera 0% bằng tổng thể tốt,
validator placeholder và crawler/UI. TestClient cần chạy với quyền socket ngoài sandbox ở máy operator.

Backup/retention/coverage đã triển khai trên nguồn 28. Luồng YOLO ảnh mới → Silver → Gold → forecast
vẫn chờ GPU riêng. Soak hạ tầng cũ được giữ nguyên, kể cả lỗi backup trước khi tăng disk;
rolling soak có thể FAIL cho đến khi có đủ cửa sổ sạch sau sửa. Không reset lịch sử để đổi kết quả.

Nguồn trước sửa nằm ở `/opt/traffic-platform-deploy/lake-gaps-20261218/before/`,
units cũ ở `before-systemd/`, timer trước sửa lịch ở `before-timer-fix/`.
Chưa tự commit/push repo; không sửa cấu hình cohort đang gắn với ledger.
