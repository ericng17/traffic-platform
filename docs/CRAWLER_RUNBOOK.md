# Crawler độc lập: 28 camera → HF Bucket → PostgreSQL index

`crawler.py` hiện là entrypoint cho crawler bền vững; không còn upload vào HF Dataset.
Ảnh mới dùng `hf://buckets/ericng17/28node_hcm_traffic`, prefix
`traffic-platform/images/v1`. Ảnh lịch sử trong Dataset vẫn giữ nguyên và đọc bằng revision đã pin.
Không cần Airflow, Celery hoặc Prefect: service giữ lịch/tiến độ local, systemd hoặc Docker
restart process, Kafka xử lý transport phía platform. Không chạy đồng thời crawler này,
script Dataset cũ hoặc profile `collector` cho cùng cohort.

## Contract và giới hạn

- Config `config/crawler-28.json`: 28 camera đã pin, cadence 13 giây, aggregate UTC 60 giây.
  Roster được kiểm hash, không hardcode số node; cohort 144 cần manifest/config riêng đã duyệt.
- `captured_at` là thời điểm nhận xong ảnh UTC, không phải exposure time của camera.
  Không lấy thời gian trong tên file hay Last-Modified làm timestamp. Mean counts/phút theo
  `[end-60,end)` vẫn được tính ở platform, không tính tại crawler.
- JPEG được kiểm decode, bounds và heuristic placeholder. `unchanged` chỉ nghĩa SHA giống lần
  được spool chấp nhận gần nhất trên cùng camera; không chứng minh camera bị đơ. Không sinh count=0.
- SQLite WAL/FULL giữ ledger; JPEG ghi file tạm, fsync, rename, fsync directory. Sau khi cả file
  và ledger commit mới coi ảnh được chấp nhận. SQLite không thay index truy vấn PostgreSQL.
- `planned → writing → captured → uploaded → accepted`; `uploaded` chỉ sau remote readback SHA256.
  `accepted` nghĩa platform đã commit index và outbox, chưa chứng minh Kafka/GPU/counts/Gold hoàn tất.
  File local chỉ được xóa sau ACK này. Platform API cũ thiếu `indexed:true` không được chấp nhận.
- Retry giữ image ID, object key, timestamp và checksum. Object key chứa ID và SHA256; không đổi
  nội dung ảnh dưới cùng key. HTTP 429/5xx/network backoff+jitter; Retry-After tối đa 24 giờ.
  HTTP 401/403/404 retry ít nhất 5 phút. Conflict/invalid payload/checksum vào `quarantined`, giữ ảnh.
  Cooldown lưu SQLite và áp dụng toàn bộ stage upload hoặc gửi metadata, kể cả sau restart;
  không để hàng nghìn pending images lần lượt gọi endpoint đang rate-limit/hết quyền.
- Capture/upload/sender chạy độc lập. Số fetch workers, upload workers và pending ảnh/bytes đều hữu hạn.
  Default 16 fetch workers, 2 upload workers, mỗi lô tối đa 128 ảnh/8 MiB;
  spool 1 GiB/10.000 ảnh, reserve disk 512 MiB.
  Spool đầy ghi `backpressure`, không tự xóa pending hoặc giả vờ đã chụp được ảnh của khoảng thiếu.
- Lịch dựa monotonic; slot là epoch UTC chia cadence, cursor bền vững. Camera bận hoặc lượt đã hết
  hạn được ghi missed. Downtime dài lưu range gap, không dựng hàng triệu job để chụp bù ảnh quá khứ.
  Khi UTC lùi, chờ cursor thay vì tạo slot trùng. Đồng hồ VPS cần được đồng bộ NTP.
- File lock ngăn hai process trên **cùng spool**. Mỗi collector chỉ có một owner/spool; không chạy
  cùng collector ID với hai thư mục hay hai máy. SQLite cần local filesystem, không dùng NFS.
- Không thể khôi phục ảnh chưa ghi bền vững khi crash, hoặc chụp lại thời điểm đã lỡ. Không tuyên bố
  exactly-once transport hoặc mọi camera luôn có ảnh mỗi 13 giây. Nguồn chậm phải hiện trong coverage.

## Chuẩn bị platform trước khi chạy crawler

Platform index/API/writers đã deploy schema v5 trên VPS ngày 2026-12-10;
xem [bằng chứng](baselines/image-index-vps-20261210.json). Crawler capture vẫn chưa bật.
Các bước dưới đây dành cho cài mới hoặc nâng cấp deployment khác.

Deploy code mới cho API và các count writers/worker/Spark, chạy migration additive bằng `Store.migrate()`
trước khi khởi động API mới. Với compose chính, build image rồi chạy service `init` hiện có
để migrate schema và bảo đảm topics đã tồn tại. Không chỉ thay binary crawler trong deployment cũ.

Hai bảng incremental `image_records` và `image_count_records` độc lập với frozen inventory
`lake_image_index`. Ingress ghi image index và outbox cùng transaction; retry payload khác cùng ID
bị 409. Sau khi hot outbox/counts bị retire, index còn lại vẫn phục vụ idempotency và tra ảnh/counts.
Counts có thể đến trước metadata; camera/timestamp phải khớp khi hai nhánh gặp nhau.
Lake writer bổ sung `bronze_commit_id`/`silver_commit_id` khi publication COMMITTED; các pointers này
không mất theo hot receipt cleanup. Metadata ảnh vào Bronze `image_manifests` qua lake writer hiện có.

API mới, cùng Bearer token với các routes hiện có:

```text
POST /images
→ HTTP 202 {"image_id":"...","queued":true|false,"indexed":true}

GET /images?camera_id=...&start=2026-12-10T00:00:00Z&stop=2026-12-10T01:00:00Z&limit=100
→ {"items":[image metadata + bronze_commit_id + counts[]],"next":null|{after_time,after_image_id}}
```

Time range `[start,stop)` tối đa 31 ngày; limit tối đa 1.000; chuyển cả hai cursor của `next` sang
request tiếp theo. `/lake/images?inventory_id=...` vẫn dành cho inventory lịch sử. Counts chưa có
trả `counts:[]`; không gán lỗi inference hay count=0. API tin ready producer; bản thân POST không
download ảnh từ HF để verify lại. Không cấp token ghi API cho producer không được tin cậy.

## Chạy trực tiếp

Chạy từ repo đã `uv sync --frozen`. Crawler dùng core dependencies, không cần GPU, PostgreSQL client
credentials hay Kafka connectivity. Không còn tự load `.env` hoặc gửi Discord webhook.
Thiết lập `HF_TOKEN` có quyền ghi bucket và `CRAWLER_API_TOKEN` khớp `API_TOKEN` phía platform
qua environment file quyền 600; không ghi token trong config JSON hoặc Git.

```bash
uv run --frozen python -m traffic_platform.crawler --config config/crawler-28.json --spool data/crawler-28
```

`python src/traffic_platform/crawler.py` và `traffic-platform crawl` cũng dùng cùng module.
`--once` chụp một lượt và drain hữu hạn; còn pending/lỗi vẫn nằm trong ledger, cần xem status.
Khi service chạy máy khác, đặt `api_url` HTTPS hoặc dùng SSH tunnel tới API loopback VPS.
Không mở PostgreSQL ra mạng chỉ để crawler gửi metadata.

## Docker hoặc systemd

Docker trên Linux: tạo `.secrets/crawler.env` quyền 600 với **chỉ** `HF_TOKEN` và
`CRAWLER_API_TOKEN`. Compose riêng dùng host network để truy cập `127.0.0.1:28000` hoặc SSH tunnel.
Không inherit file `.env` chứa password PostgreSQL của platform.

```bash
docker compose -f infra/compose.crawler.yaml up -d --build
docker compose -f infra/compose.crawler.yaml logs --tail=100 crawler
docker compose -f infra/compose.crawler.yaml exec -T crawler traffic-platform crawl --spool /data/spool --status
```

Volume `crawler-data` phải giữ qua restart/redeploy. Không dùng `down -v` khi còn dữ liệu pending.
Compose không tự tạo bucket, thay đổi visibility, deploy API, migrate production hoặc khởi chạy GPU.

Systemd là lựa chọn thay Docker: template `infra/systemd/traffic-crawler.service` dùng user
`traffic-crawler`, checkout/venv đọc được ở `/opt/traffic-platform`, env `/etc/traffic-crawler.env`
quyền 600 và spool `/var/lib/traffic-crawler/spool` do StateDirectory tạo. Tạo service user trước,
cài unit, daemon-reload rồi enable/start. Chỉ chọn **một** supervisor cho cùng collector.

## UI xem ảnh đã crawl

Compose crawler có thêm service `crawler-ui`, mở **loopback VPS** `127.0.0.1:28001`.
Service đọc cùng volume `crawler-data` ở chế độ read-only; không tạo job, upload, retry hay
thay đổi ledger. UI xem được ảnh đang pending trong spool, kể cả khi HF_TOKEN hết hiệu lực.
Ảnh `accepted` đã được dọn local được tải lại từ Bucket và kiểm SHA256 trước khi hiển thị.
Không có ảnh mẫu hoặc ảnh gọi trực tiếp từ camera để giả làm kết quả crawler.

Sau khi source mới đã có trên VPS:

```bash
cd /opt/traffic-platform
docker compose -f infra/compose.crawler.yaml up -d --build
```

Từ máy local, giữ terminal SSH tunnel này chạy:

```bash
ssh -N -p 6418 -L 28001:127.0.0.1:28001 root@103.238.234.214
```

Mở **http://127.0.0.1:28001** trong trình duyệt local. Nhập giá trị `CRAWLER_API_TOKEN`
từ `/opt/traffic-platform/.secrets/crawler.env` trên VPS. Token chỉ giữ trong bộ nhớ tab,
không đưa vào URL, localStorage hoặc gửi đến Hugging Face từ trình duyệt. HF_TOKEN chỉ dùng server-side
khi cần đọc ảnh đã upload. Không mở port 28001 ra Internet; truy cập từ xa dùng SSH tunnel hoặc
reverse proxy HTTPS có cấu hình xác thực phù hợp.

UI tự refresh 15 giây, lọc camera theo ID/trạng thái, mở lịch sử phân trang và hiển thị:

- Ảnh gần nhất đã được ghi bền vững, thời điểm chụp theo `Asia/Ho_Chi_Minh`, trạng thái upload/ACK.
- Lượt chụp mới nhất riêng biệt: lỗi mới không che ảnh cũ; tuổi ảnh luôn hiển thị.
- Tổng đã lưu/đã ACK trong 60 phút ledger còn giữ; backlog pending toàn bộ lịch sử,
  dung lượng pending và tuổi ảnh chờ lâu nhất. Số camera có ảnh không phải số camera online.
- Cảnh báo lịch chụp không cập nhật, cooldown retry, camera chưa có ảnh; lỗi đọc hoặc checksum
  được hiển thị rõ thay vì dùng ảnh khác thay thế.

`accepted` chỉ xác nhận upload readback + index/outbox ACK, chưa nghiệm thu GPU/counts/Gold.
Lịch sử UI giới hạn bởi retention ledger (mặc định 7 ngày), không phải giao diện toàn bộ lake.
Preview cache chỉ nằm trong RAM, tối đa 64 ảnh/16 MiB; download Bucket đồng thời tối đa 2.

Nếu chạy ngoài Docker, export hai biến trong env file rồi chạy:

```bash
uv run --frozen traffic-platform crawl-ui --spool data/crawler-28 --port 28001
```

UI dùng dependencies core đã có, không thêm Node, Streamlit hoặc cơ sở dữ liệu mới.

## Đối soát và sửa lỗi

```bash
uv run --frozen traffic-platform crawl --spool data/crawler-28 --status
uv run --frozen traffic-platform crawl --spool data/crawler-28 --export-manifest /tmp/ready-images.jsonl
```

Status là snapshot offline: state/error theo camera, downtime range, oldest pending age,
stage cooldown, slot→upload/ACK mean/max, disk free, CPU time và peak RSS. Theo dõi log supervisor, số restarts,
pending tăng liên tục, tuổi pending, camera thiếu/unchanged và dung lượng ledger. Export chỉ gồm
ảnh đã verified upload trong lịch sử local còn giữ, dùng làm đầu vào publish/recovery đã kiểm hash;
không phải bản backup đầy đủ của PostgreSQL hay toàn bộ kho ảnh.
CPU time/peak RSS thuộc process tạo report: lấy từ log service để đo crawler; gọi `--status`
riêng chỉ đo process CLI đọc ledger, không đo tài nguyên của service đang chạy.

Dừng crawler, sửa nguyên nhân conflict/schema/token hoặc phục hồi file local đúng checksum;
sau đó retry một ảnh cách ly, giữ nguyên identity:

```bash
uv run --frozen traffic-platform crawl --spool data/crawler-28 --retry-image IMAGE_ID
```

Lệnh từ chối file thiếu/sai checksum khi chưa có verified upload. Conflict remote vẫn sẽ bị chặn
khi upload lại; không xóa/overwrite remote object để vượt kiểm tra. Nếu không thể phục hồi ảnh,
giữ quarantine để audit, không đổi timestamp hay biến thành count hợp lệ.

Local terminal slot metadata giữ 7 ngày mặc định; pending/quarantine và camera dedup state không
bị purge. SQLite/WAL và index PostgreSQL vẫn cần theo dõi dung lượng; spool JPEG 1 GiB không phải
giới hạn tổng DB/disk. Không xóa bucket ảnh bằng policy cleanup spool này.

Backup spool khi service dừng, gồm `ledger.sqlite3`, WAL/SHM nếu có và thư mục `images` cùng config.
Backup PostgreSQL phải có hai bảng incremental mới và operational outbox/counts/checkpoints.
Restore catalog lake không thay cho operational restore. Full index restore từ remote Bronze/Silver
và diễn tập mất máy vẫn là nghiệm thu riêng, chưa được đóng bởi kiểm thử restart local.

## Nghiệm thu

Vận hành dung lượng, batch upload và phục hồi backup ngày 2026-12-14:
xem [LAKE_OPERATIONS_RUNBOOK.md](LAKE_OPERATIONS_RUNBOOK.md).

Tests dùng SQLite thật/filesystem thật, backend object local và PostgreSQL cô lập:
crash ở file/ledger, upload mất ACK, API mất ACK, unchanged, đầy spool/reserve, conflict, concurrency,
clock rollback/downtime, index/outbox atomic rollback, pagination và lineage sau hot retention.
Không chạy camera/Discord/upload HF trong unit tests.

Trước production cần chạy HF thật với 28 camera: đo offered/achieved rate, coverage theo slot và
camera-phút, backlog, latency, disk/CPU/RAM; thử restart/mất mạng, dọn hết pending và đối chiếu
Bucket → PostgreSQL → Bronze. Sau đó mới mở 144 bằng cohort/config riêng và benchmark tài nguyên.
Nghiệm thu GPU/counts/Gold liên tục cần worker/GPU thật; không tính test metadata là GPU pass.
