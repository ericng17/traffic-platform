# Collector 28 camera

Nếu crawler chạy độc lập trên server, dùng [crawler SQLite + API](CRAWLER_RUNBOOK.md)
với bucket `ericng17/28node_hcm_traffic`. Collector bên dưới là adapter ghi trực tiếp PG;
không bật cả hai cho cùng cohort.

Collector trong repo chính chụp cohort cố định ở `config/cameras/cohort-28.json`, theo
`config/collector-28.json`: lịch mỗi **13 giây**, bucket hiện có
`hf://buckets/ericng17/144node_hcm_traffic`, prefix riêng `traffic-platform/28cam/v1`.
Tên bucket không thay đổi phạm vi nghiệm thu: collector chỉ dùng 28 camera đã chốt.
Đổi destination, cohort hoặc cấu hình của một ledger đang tồn tại phải dùng `collector_id` mới.

Luồng ready dùng adapter ghi trực tiếp vào PostgreSQL trên cùng VPS:

1. Ghi slot dự kiến và cursor trong cùng transaction.
2. Đọc endpoint HTTPS, kiểm tra JPEG/kích thước/placeholder; commit bytes vào spool PostgreSQL.
3. Upload key bất biến, tải lại và kiểm tra SHA256; ghi `object_ready_at`, giải phóng bytes spool.
4. Commit metadata `ImageEvent` vào outbox và trạng thái `enqueued` trong cùng transaction.
5. Dispatcher gửi Kafka, commit `sent_at` và `kafka_ack_at` của ledger cùng transaction.

Không cần phát thêm ready index để watcher quét bucket. Kafka chỉ chứa metadata và SHA256.
Bronze `image_manifests` tiếp tục được lake writer lấy từ outbox như trước.
Nếu chết sau broker ack nhưng trước PG commit, Kafka có thể nhận lại cùng `image_id`;
worker/count inbox xử lý idempotent. Đây là at-least-once transport.

## Lịch và thời gian

Slot căn theo epoch UTC chia 13; không dùng `sleep(13)` cộng thêm thời gian HTTP/upload.
Upload chạy ở thread riêng, nên lỗi storage không chặn lịch chụp. Tám fetch workers giới hạn
đồng thời; slot đã hết hạn trước khi worker bắt đầu được ghi `missed`, không gọi bù rồi
gán ảnh hiện tại cho lịch cũ. Khi restart lâu, cursor catch-up tối đa 256 lượt/transaction,
ghi đầy đủ lượt bị lỡ trước khi quay lại ảnh hiện tại.

Endpoint không cung cấp exposure timestamp đáng tin cậy. `captured_at` của ảnh live là
thời điểm nhận xong HTTP theo UTC, cũng là `received_at`; đây là observation time, chưa đo
được tuổi ảnh tại camera. JPEG giống SHA của ảnh đã nhận thành công trước đó trên cùng
camera được ghi `unchanged`, không tạo count mới. Cơ chế này chưa phát hiện được mọi dạng
ảnh stale có overlay thay đổi. Lỗi camera không biến thành counts bằng 0.

Aggregation dùng `minute_end(captured_at)` hiện có: cửa sổ UTC `[end-60,end)`, mean counts
trên ảnh hợp lệ. Cadence 13 giây cho khoảng 4–5 lượt/phút, không ép mỗi phút phải có 5 ảnh.
Timestamp thực tế có thể sang phút kế tiếp khi HTTP chậm. Finalize delay vẫn 90 giây;
late observations/corrections đi theo cơ chế revision hiện có.

## Vận hành

Đọc [trạng thái kiểm chứng](VALIDATION.md) và hoàn tất bước triển khai/shadow Gold trong
[runbook lake](DATA_LAKE_RUNBOOK.md) trước khi coi deployment hiện tại đã dùng bản mới.
Collector cần CPU, PostgreSQL, Kafka và quyền ghi bucket; không cần GPU để chụp/upload.

Probe nguồn một lượt, không dùng DB, không upload/publish:

```bash
uv run --frozen traffic-platform collector-probe \
  --output data/validation/collector-source-probe.json
```

Tạo `.secrets/hf-collector.env` chứa `HF_TOKEN` có quyền ghi bucket đích, đặt mode 600;
không đưa write token vào `.env` dùng chung. Core image đã đóng gói config/cohort.
Sau khi backup PostgreSQL và triển khai code mới:

```bash
docker compose --env-file .env -f infra/compose.yaml --profile collector \
  up -d --build collector dispatch
docker compose --env-file .env -f infra/compose.yaml logs --tail=100 collector dispatch
docker compose --env-file .env -f infra/compose.yaml exec -T collector \
  traffic-platform collector-status \
  --start 2026-12-09T00:00:00Z --end 2026-12-09T01:00:00Z
```

Thay khoảng thời gian bằng khoảng vận hành thực tế. Chỉ chạy một collector cho mỗi ID;
session advisory lock từ chối runner trùng. `collect --once` thực hiện một lượt chụp và
drain tối đa 28 ảnh đang chờ; service thường trực tiếp tục retry đến khi xong.
Không bật watcher khác trên cùng ảnh/prefix như một nguồn độc lập.

`collector-status` nhóm theo camera, **slot dự kiến UTC**, state và error; trả danh sách
đủ 28 camera, cursor `next_slot`, tổng uploaded/enqueued/published và pending ở từng bước.
`published` nghĩa là broker đã ack và receipt đã commit PG, chưa chứng minh GPU đã xử lý.
`slots` là các lượt đã được ledger lập lịch trong khoảng yêu cầu; lịch bắt đầu khi chạy
lần đầu. Cursor chậm hơn thời điểm hiện tại cho biết vẫn đang catch-up, chưa đủ denominator.
`received` gồm cả ảnh hợp lệ bị từ chối do unchanged/backpressure; không đồng nghĩa ảnh
đã được spool chấp nhận. Đối soát healthy: pending giảm về 0 và uploaded=enqueued=published
cho các ảnh đã chấp nhận; báo cáo riêng missed/fetch_error/unchanged/backpressure.

## Retry, giới hạn và phục hồi

Spool tối đa 128 MiB JPEG và 4.096 ảnh chưa có Kafka receipt cho mỗi collector.
Khi đầy, lượt mới ghi `backpressure`; các ảnh đã commit spool vẫn được giữ để retry.
Ảnh chỉ được coi đã chấp nhận sau transaction lưu bytes thành công. Không thể khôi phục
ảnh của slot chưa chụp, ảnh từ chối do đầy spool hoặc HTTP response chưa commit trước khi
process/máy chết. Các khoảng thiếu phải xuất hiện trong báo cáo coverage.

Upload/ready retry mỗi 15 giây, không overwrite object có nội dung khác. Mã lỗi hằng và
HTTP status được lưu an toàn; không ghi token/URL lỗi vào ledger. `IMMUTABLE_REMOTE_OBJECT_COLLISION`
cần đối soát key/checksum; không xóa đè object để vượt kiểm tra. Minute đã seal sẽ chặn
live enqueue với `IMAGE_MINUTE_RETIRED_USE_EXPLICIT_REPLAY_OR_COLD_REBUILD`; phục hồi lịch sử
qua backfill/cold rebuild theo runbook lake, không đổi thời gian ảnh thành hiện tại.

Restart service giữ cùng `collector_id`, config và PostgreSQL volume. Ảnh còn `captured`
retry upload idempotent; `uploaded` tiếp tục enqueue; `enqueued` do dispatcher đảm nhiệm.
Kafka receipt nằm trong ledger nên outbox đã retention không làm nguồn publish lại.
Ledger metadata hiện giữ nguyên để audit; chưa tự purge. Theo dõi dung lượng PostgreSQL
và không xóa ledger/cursor để giải phóng spool. PostgreSQL autovacuum xử lý các BLOB đã
được giải phóng sau upload; giới hạn spool không phải giới hạn tổng dung lượng DB/WAL.

Backup PostgreSQL phải gồm `collector_runs`, `collector_slots`, outbox và dữ liệu platform.
Catalog checkpoint của lake **không thay cho backup spool/ledger**; ảnh chưa upload chỉ
còn trong PostgreSQL. Restore cùng operational DB rồi restart; không ghép cursor mới với
outbox cũ hoặc dùng ledger rỗng để kết luận nguồn không có gap.

Replay manifest lịch sử giữ nguyên captured_at, dùng lane và replay ID riêng:

```bash
LANE=backfill uv run --frozen traffic-platform publish \
  --manifest /path/to/pinned-ready.jsonl --sha256 SHA256 --replay-id history-28-01
```

## Bằng chứng và phần còn lại

Baseline [collector-20261208.json](baselines/collector-20261208.json) ghi kiểm thử ledger,
Kafka thật, checksum readback và source probe. Test storage dùng `file://` tách biệt,
chưa thay cho chạy upload HF thật ở cadence 13 giây. Bản này chưa được triển khai trên VPS.
Nghiệm thu G2 còn cần chạy trên VPS, kiểm tra upload HF/readback, restart và báo cáo coverage
liên tục của cohort. Probe chỉ xác nhận một HTTP response mỗi camera tại một thời điểm.
