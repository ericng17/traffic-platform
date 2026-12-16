> **Đã có [bản nới ROI v2](ROI_138_EXPANDED_REVIEW.md).** Tài liệu dưới đây mô tả bản v1; trang duyệt và JSON v1 vẫn được giữ để đối chiếu.

# Duyệt ROI đầy đủ 138 camera

Ngày tạo: **2026-12-15**. Đã vẽ cho **138/138 camera**, tổng **192 vùng**,
theo đúng camera ID và thứ tự graph. Cả **276 ảnh ngày/đêm** đã được xem để
đối chiếu; **30 camera có cờ cần kiểm tra kỹ**. Toàn bộ vẫn là **draft**.

## Mở và duyệt

- [Trang duyệt đầy đủ](../data/roi-review/138cam-v1/review.html).
- [Cấu hình dự thảo v1 lưu trữ](../data/roi-review/138cam-v1/roi.draft.json).
- [Danh mục 138 camera và ghi chú](../data/roi-review/138cam-v1/camera-review-index.csv).
- [Bản mẫu 6 camera trước đó](ROI_138_REVIEW.md).

Trang HTML tự chứa ảnh, chạy offline bằng trình duyệt và không cần GPU.
Tổng quan có 12 trang, mỗi trang tối đa 12 camera; có thể chuyển ảnh ngày/đêm.
Tìm theo số, tên có/không dấu hoặc camera ID. Bộ lọc **Cần kiểm tra kỹ** hiện
các trường hợp khác góc nhìn, khác tên địa điểm, bị che hoặc ảnh khó quan sát.

1. Chọn camera, xem ảnh ngày và đêm, đọc ghi chú bên dưới ảnh.
2. Kéo đỉnh để chỉnh; Shift + bấm để xóa đỉnh. Có thể thêm đỉnh, vẽ thêm vùng,
   xóa vùng, hoàn tác hoặc khôi phục camera.
3. Bấm **Duyệt camera này** khi đã đồng ý. Chỉnh sửa tiếp sẽ trả camera về draft.
4. **Xuất JSON đã chỉnh / duyệt** để lưu `roi-138.reviewed.json`. Có thể mở lại
   bằng **Mở JSON đã lưu**. Trình duyệt lưu tạm; JSON là bản lưu để chuyển tiếp.

Root JSON chỉ thành `approved` khi cả 138 camera đã được duyệt; editor không
ghi đè config trên đĩa hay kích hoạt inference. Những camera có đổi góc chĩa
không thể dùng một ROI cố định cho mọi view; cần xác nhận view trước khi duyệt.

## Phạm vi hình học

ROI bám lòng đường có thể quan sát, tách vùng hoặc khoét quanh đảo cây, vỉa hè,
trụ cầu và dải phân cách. Một số camera nhiều tầng chỉ chọn mặt cầu hoặc đường
mặt đất; phạm vi cụ thể có trong ghi chú. Màu không biểu diễn hướng xe/hướng cạnh
graph. Các camera có thay đổi view dùng ROI dựa trên ảnh ngày để người dùng duyệt.

Ảnh nguồn lấy ngày 02/12/2026: ảnh ngày khoảng 12 giờ, ảnh đêm khoảng 00 giờ
hoặc 20 giờ tùy camera. URI chính xác và SHA-256 có trong manifest. JPEG giữ
nguyên byte; lớp polygon là SVG riêng. Camera 27 giữ đúng ảnh 512×423;
các ảnh 800×450 cũng giữ nguyên kích thước.

Giữ policy YOLOv8 hiện có: đếm nếu điểm giữa đáy bbox nằm trong hợp các vùng,
hoặc diện tích giao bbox–ROI chiếm ít nhất 10% bbox. Một bbox chỉ đếm một lần
cho camera, kể cả camera có nhiều vùng. Artifact 28 camera chưa bị thay thế.

## Các camera cần kiểm tra kỹ

| Số | Camera | Ghi chú |
|---:|---|---|
| 005 | Nguyễn Tri Phương - Trần Hưng Đạo | Tách hai phần đường theo dải phân cách, rồi lấy hợp để ra một node. Ảnh ngày/đêm có dấu hiệu khác khung nhìn ở lề phải: ROI này vẽ theo ảnh ngày, cần duyệt lại khi chuyển sang ảnh đêm. |
| 016 | Trần Hưng Đạo - Nguyễn Thái Học 1 | Hai phần đường phân cách bằng cọc; tránh phần vỉa hè trước nhà và lề phải. Cần đối chiếu vị trí dải phân cách giữa hai ảnh. |
| 018 | Nút giao Ngã Sáu Nguyễn Tri Phương 2 | Mặt đường rộng trước nút giao; loại phần công trình, vỉa hè và đảo phía trên. Watermark ảnh ghi Nguyễn Tri Phương 1, khác tên 2 trong roster: cần đối chiếu tên theo camera ID. |
| 019 | Nút giao Ngã Sáu Nguyễn Tri Phương 1 | Tách hai vùng quanh đảo tượng đài, loại toàn bộ bồn cây trung tâm. Watermark ghi Nguyễn Tri Phương 2 trong khi roster ghi 1; cần đối chiếu tên theo ID. |
| 035 | Nguyễn Tất Thành - Tôn Đản | Phần mặt giao cắt nhìn thấy; cụm camera và tay đỡ che một phần giữa-phải, cần lưu ý khi kiểm tra bbox. |
| 040 | Ung Văn Khiêm - Nguyễn Gia Trí | Mặt giao cắt theo mép đường; ảnh mờ và tương phản thấp, cần kiểm tra lại ở ảnh khác nếu điều chỉnh chi tiết. |
| 045 | Võ Văn Kiệt - Cầu Chà Và 2 | Đường mặt đất ngang ảnh và phần đường trũng quan sát được; loại lan can, dải phân cách và đường ven kênh xa. Cần duyệt phạm vi hai cao độ. |
| 048 | Cách Mạng Tháng Tám - Nguyễn Thị Minh Khai | Chỉ lòng đường đang lưu thông quanh rào công trường; loại công trường bên trái. Vùng thi công có thể thay đổi nên cần kiểm tra lại khi chạy dữ liệu khác ngày. |
| 055 | Nút Giao Công Trường Dân Chủ 1 | Phần giao lộ lớn, khoét theo đảo cây bên phải. Watermark ghi Công Trường Dân Chủ 2 trong khi roster ghi 1, cần đối chiếu tên theo ID. |
| 056 | Nút Giao Công Trường Dân Chủ 2 | Đường quanh công trường, tránh đảo cây trái và rào thi công ở góc gần. Watermark ghi Dân Chủ 1 trong khi roster ghi 2. |
| 072 | Nguyễn Công Trứ - Calmette 1 | Giao lộ và đường Calmette, loại vỉa hè hai bên. Watermark ghi Calmette 2 trong khi roster ghi 1. |
| 073 | Lê Lợi - Phan Bội Châu | Đường gần trước chợ và đoạn đường nhìn thấy bên phải công viên; loại quảng trường/công viên Quách Thị Trang và khu chợ. Cần đối chiếu tên Lê Lợi–Phan Bội Châu với watermark nút giao Quách Thị Trang 2. |
| 079 | Hàm Nghi - Phó Đức Chính | Lòng đường Hàm Nghi phía gần camera, loại quảng trường/công viên, đảo cây và vỉa hè phải. Watermark ghi nút giao Quách Thị Trang 1, cần đối chiếu với tên roster. |
| 083 | Lê Lai - Phan Chu Trinh | Giao cắt và lòng đường Phan Chu Trinh; loại xe đỗ, khu chợ, vỉa hè và tán cây. Ảnh đêm có tán lá che thêm góc phải. |
| 086 | Hùng Vương - Ngô Gia Tự | Mặt giao cắt quanh đảo cột tín hiệu; loại mặt đảo nhỏ giữa ảnh và vỉa hè gần-trái. |
| 087 | Hồng Bàng - Ngô Quyền 2 | Giao cắt Hồng Bàng–Ngô Quyền, loại đảo cây gần-trái, công viên giữa các nhánh và vỉa hè. |
| 091 | Trần Hưng Đạo - Calmette | Hai phía hàng rào phân cách; loại vỉa hè công trường và mặt đảo. Watermark nút giao Quách Thị Trang 3 khác tên Trần Hưng Đạo–Calmette, cần kiểm tra tên theo ID. |
| 097 | Nguyễn Du - Công xã Paris | ROI theo ảnh ngày của đường giữa công viên và bưu điện. Góc nhìn ảnh đêm khác rõ rệt, không dùng chung ROI này cho mọi khung hình trước khi xác nhận camera cố định. |
| 102 | Nguyễn Hữu Cảnh - Ung Văn Khiêm | Mặt giao cắt và nhánh đường phải, loại công viên trái và dải cỏ phải. Cần đối chiếu sai lệch góc nhìn nhẹ giữa ảnh ngày/đêm. |
| 106 | Khánh Hội - Vĩnh Hội | Hai chiều quanh hàng rào, loại công viên và vỉa hè cửa hàng. Kiểm tra góc nhìn ngày/đêm trước khi duyệt. |
| 108 | Cầu Sài Gòn 1 (dạ cầu Bình Thạnh) | Nhánh đường dưới dạ cầu Sài Gòn, tránh vỉa hè trái và đảo rào bên phải; ảnh đêm rất tối cần kiểm tra khả năng quan sát. |
| 110 | Trần Hưng Đạo - Nguyễn Biểu | Giao cắt Trần Hưng Đạo–Nguyễn Biểu theo ảnh ngày. Ảnh đêm khác độ zoom/góc chĩa nên cần xác nhận ROI theo từng view trước khi áp dụng. |
| 111 | Pasteur - Lê Duẩn | Ảnh thực tế ghi QL1–Liên Khu 4-5, khác hẳn tên Pasteur–Lê Duẩn trong roster. Vẽ theo ảnh của camera ID, bắt buộc đối chiếu mapping địa lý trước khi duyệt. |
| 112 | Tôn Đức Thắng - Hàm Nghi | Hai phía hàng rào trên Tôn Đức Thắng; ảnh đêm khác góc nhẹ và xe buýt che gần camera, cần đối chiếu. |
| 116 | Nguyễn Thị Nghĩa - Lê Lai | Giao cắt quanh mũi đảo phân cách và các bồn cây; loại khu đỗ xe/vỉa hè hai bên. Cần kiểm tra đường biên sát xe đỗ bên phải. |
| 121 | Nguyễn Văn Cừ - Trần Hưng Đạo 2 | Hai phía đảo/hàng rào theo ảnh ngày. Ảnh đêm chuyển sang góc nhìn dọc trục đường hoàn toàn khác; phải xác nhận view hoặc tạo ROI theo view trước khi chạy chung. |
| 126 | Nam Kỳ Khởi Nghĩa -Nguyễn Thị Minh Khai 2 | Đường giữa hai hàng cây theo ảnh gốc 800×450; ảnh mờ và đêm lóa mạnh, cần duyệt chất lượng quan sát. |
| 128 | Hưng Phú - Chánh Hưng 1 | Hai phía hàng rào tại đầu cầu/đường cong; loại vỉa hè cong bên phải và góc nhà trái. Watermark ghi Phạm Hùng–Hưng Phú 1, cần đối chiếu tên Chánh Hưng trong roster. |
| 130 | Nguyễn Thị Minh Khai - Nguyễn Thiện Thuật | Hai phía hàng rào ngăn giữa đường, loại vỉa hè và đảo cây phía xa. Watermark ghi Ngã 6 Cộng Hòa 2, khác tên Nguyễn Thị Minh Khai–Nguyễn Thiện Thuật trong roster. |
| 138 | Cách Mạng Tháng Tám - Bùi Thị Xuân | Chỉ đoạn đường đang lưu thông phía sau rào công trường; loại vùng thi công và mặt đường bị chắn gần camera. Cần kiểm tra lại phạm vi khi công trường thay đổi. |

Camera **111** đặc biệt cần đối chiếu: roster ghi Pasteur–Lê Duẩn nhưng ảnh của
camera ID ghi QL1–Liên Khu 4-5. Camera **97 và 121** có thay đổi góc nhìn lớn
giữa hai ảnh tham chiếu. Danh sách và graph được giữ nguyên để người dùng xem
sai lệch; bước vẽ ROI không tự sửa tên, vị trí hoặc thứ tự node.

## Tái tạo trang

Chạy từ root `traffic-platform`:

```bash
.venv/bin/python scripts/roi/build_review.py \
  --config data/roi-review/138cam-v1/roi.draft.json \
  --output data/roi-review/138cam-v1/review.html
```

Builder kiểm checksum, kích thước ảnh, IDs và polygon trước khi tạo HTML.
Vùng của sáu camera mẫu được giữ nguyên; `missing_cameras` của bản đầy đủ rỗng.

## Bằng chứng kiểm tra

- [Hình học và 276 checksum](../data/roi-review/138cam-v1/geometry-check.json):
  192 polygon hợp lệ, không có vùng chồng diện tích, thứ tự/IDs đúng roster.
- [Editor Chromium](../data/roi-review/138cam-v1/browser-check.json): phân trang
  đủ 138 IDs, tìm/lọc, ảnh ngày/đêm, tỷ lệ gốc, kéo đỉnh, thêm/xóa vùng, hoàn tác,
  thu hồi duyệt khi chỉnh, lưu trình duyệt, nhập/xuất JSON; không lỗi JavaScript.
- [Tích hợp ROI loader](../data/roi-review/138cam-v1/integration-check.json):
  loader từ chối draft; kiểm tương thích 138 camera bằng bản sao trong RAM,
  đếm bbox trên mặt đường, bất biến khi scale ảnh và loại các đảo mẫu.
- [Manifest ảnh gốc](../data/roi-review/138cam-v1/source-manifest.json).

Các kiểm tra này xác nhận artifact và editor hoạt động; độ chính xác phạm vi
đếm cuối cùng do người dùng duyệt trên ảnh. Chưa chạy YOLO trên cohort mới.

## Ảnh tổng quan đã vẽ

- [Trang 1: camera 001–012](../data/roi-review/138cam-v1/overview-page-01.png).
- [Trang 2: camera 013–024](../data/roi-review/138cam-v1/overview-page-02.png).
- [Trang 3: camera 025–036](../data/roi-review/138cam-v1/overview-page-03.png).
- [Trang 4: camera 037–048](../data/roi-review/138cam-v1/overview-page-04.png).
- [Trang 5: camera 049–060](../data/roi-review/138cam-v1/overview-page-05.png).
- [Trang 6: camera 061–072](../data/roi-review/138cam-v1/overview-page-06.png).
- [Trang 7: camera 073–084](../data/roi-review/138cam-v1/overview-page-07.png).
- [Trang 8: camera 085–096](../data/roi-review/138cam-v1/overview-page-08.png).
- [Trang 9: camera 097–108](../data/roi-review/138cam-v1/overview-page-09.png).
- [Trang 10: camera 109–120](../data/roi-review/138cam-v1/overview-page-10.png).
- [Trang 11: camera 121–132](../data/roi-review/138cam-v1/overview-page-11.png).
- [Trang 12: camera 133–138](../data/roi-review/138cam-v1/overview-page-12.png).
