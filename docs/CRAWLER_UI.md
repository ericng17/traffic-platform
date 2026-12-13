# Xem ảnh crawler 28 camera

UI chạy trên cùng VPS với crawler, tại **127.0.0.1:28001**. Không cần cài thêm frontend
hoặc chạy crawler trên máy local.

Đã triển khai và kiểm tra trên VPS ngày **13/12/2026**: gallery đủ 28 camera, 27 camera
có ảnh thật trong ledger; đã kiểm tra đăng nhập, JPEG khớp SHA256, lịch sử, tìm kiếm và giao diện mobile.
Ảnh chụp giao diện: [desktop](../data/validation/crawler-ui/desktop.png),
[mobile](../data/validation/crawler-ui/mobile.png), [lịch sử](../data/validation/crawler-ui/history.png).

## Mở từ máy của bạn

Mở một terminal **local**, chạy và giữ kết nối này:

```bash
ssh -N -p 6418 -L 28001:127.0.0.1:28001 root@103.238.234.214
```

Sau đó mở trình duyệt local tại **http://127.0.0.1:28001**.

Nhập **giá trị `CRAWLER_API_TOKEN`** trong file trên VPS:

```text
/opt/traffic-platform/.secrets/crawler.env
```

Đây là mã truy cập hệ thống, không phải HF_TOKEN. Không nhập cả tên biến hoặc tiền tố `Bearer`.
Mã chỉ giữ trong bộ nhớ tab; đóng tab hoặc bấm **Thoát** sẽ yêu cầu đăng nhập lại.

## Đọc giao diện

- **Camera có ảnh:** camera có ít nhất một ảnh trong lịch sử ledger còn giữ, không có nghĩa
  tất cả các camera này đang online.
- **Đã lưu ảnh:** ảnh crawler đã ghi bền vững trong 60 phút gần nhất.
- **Đã vào hệ thống:** ảnh được upload và xác minh trên Bucket, sau đó metadata được API xác nhận
  đã lưu index PostgreSQL + outbox. Chưa chứng minh inference/counts/Gold hoàn tất.
- **Đang chờ xử lý:** toàn bộ backlog chưa hoàn tất, kèm dung lượng spool và tuổi ảnh lâu nhất.

Mỗi thẻ camera hiển thị **ảnh thật đã crawl**, thời gian chụp theo giờ Việt Nam, tuổi ảnh,
trạng thái chuyển ảnh và trạng thái lượt chụp mới nhất. Bấm ảnh hoặc **Lịch sử** để xem các ảnh trước.
Lọc theo ID, camera có ảnh, camera đang lỗi hoặc ảnh đang pending. Trang tự cập nhật mỗi 15 giây.

| Trạng thái ảnh | Ý nghĩa |
|---|---|
| Chờ upload | Đã có JPEG trong spool; HF có thể đang mất mạng hoặc token lỗi |
| Chờ metadata | Bucket đã được đọc lại và xác minh SHA256; chờ API nhận metadata |
| Đã vào hệ thống | API đã commit index + outbox; JPEG local có thể đã được dọn |
| Cần kiểm tra | Ảnh đang quarantine, xem lỗi trước khi retry |

Ảnh pending được đọc trực tiếp từ spool nên vẫn xem được khi HF_TOKEN không hợp lệ.
Ảnh đã dọn local được tải từ Bucket. Cả hai trường hợp đều được đối chiếu SHA256 với ledger;
lỗi đọc hoặc checksum được hiển thị rõ, không thay bằng ảnh mẫu hoặc ảnh lấy trực tiếp từ camera.

**Ảnh cũ vẫn có thể hiển thị khi lượt chụp mới bị lỗi.** Luôn xem tuổi ảnh và dòng “Lượt mới”.
Lịch sử mặc định giữ 7 ngày theo crawler; đây không phải trình duyệt toàn bộ ảnh lịch sử trong lake.

## Khởi động và xem log trên VPS

Sau khi source UI đã có trên VPS:

```bash
cd /opt/traffic-platform
docker compose -f infra/compose.crawler.yaml up -d --build
docker compose -f infra/compose.crawler.yaml ps
docker compose -f infra/compose.crawler.yaml logs --tail=50 crawler-ui
```

Service `crawler-ui` đọc volume spool ở chế độ read-only, chỉ bind loopback và dùng tối đa
256 MiB RAM. Không xóa volume `crawler-data` hoặc chạy `down -v`.
Không mở cổng 28001 trực tiếp ra Internet; dùng SSH tunnel như trên.

## Hai lỗi cấu hình còn tồn tại ở lần kiểm tra triển khai

Tại **23:35 ngày 13/12/2026**, HF_TOKEN của crawler không hợp lệ; request dùng
CRAWLER_API_TOKEN tới platform API cũng trả **401**. Có 5.255 ảnh (~214 MiB) đang pending,
chưa có ảnh `accepted` trong cửa sổ 60 phút. Các con số này là snapshot lúc kiểm tra, không phải số live.
UI vẫn xem được ảnh local, nhưng chưa nghiệm thu luồng upload → index PostgreSQL.

Trên VPS, sửa `/opt/traffic-platform/.secrets/crawler.env`:

- `HF_TOKEN`: token Hugging Face hợp lệ, có quyền ghi Bucket `ericng17/28node_hcm_traffic`.
- `CRAWLER_API_TOKEN`: phải khớp `API_TOKEN` mà container platform API đang sử dụng.
  File cấu hình platform thường là `/opt/traffic-platform/.env`; nếu đã sửa file đó nhưng
  chưa recreate API thì container có thể vẫn dùng giá trị cũ. Không dùng giá trị mẫu
  `change_this_before_deployment`.

Sau khi sửa, nạp lại env cho cả crawler và UI, không xóa volume:

```bash
cd /opt/traffic-platform
docker compose -f infra/compose.crawler.yaml up -d --no-build --force-recreate crawler crawler-ui
```

Đăng nhập lại UI bằng mã mới. Pending chỉ giảm khi cả upload lẫn API ACK thành công.
Không gửi token vào chat, Git hoặc ảnh chụp màn hình.

## Phạm vi kiểm chứng

35 kiểm thử crawler/UI pass. Kiểm tra Chromium trên deployment thật: 28 thẻ camera,
25 JPEG đã tải tại thời điểm chụp desktop, lịch sử 12 ảnh và phân trang, tìm theo ID trả đúng 1 camera,
màn hình 390 px không tràn ngang, logout xóa ảnh khỏi trang, không có lỗi JavaScript.
JPEG live được hash độc lập và khớp ledger; volume spool/root filesystem UI đều read-only.
Đọc lại ảnh từ Bucket sau khi dọn spool được kiểm thử bằng backend local; chưa có ảnh accepted
trên deployment này để nghiệm thu nhánh đó với HF thật. Không bao gồm GPU/counts/Gold hoặc soak test.

Deployment này đồng bộ source từ working tree local; chưa tạo commit/push GitHub cho UI.
Trước khi dùng `reset --hard origin/main` rồi rebuild trên VPS, cần commit/push phần UI hoặc
khôi phục source từ `/opt/traffic-platform-deploy/crawler-ui-20261213/source.tar.gz`.
Bản source trước khi thay nằm trong `before.tar.gz` cùng thư mục.

Chi tiết vận hành: [CRAWLER_RUNBOOK.md](CRAWLER_RUNBOOK.md#ui-xem-ảnh-đã-crawl).
