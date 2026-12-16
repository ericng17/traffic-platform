# ROI 138 camera — bản nới v2

[Mở trang duyệt v2](../data/roi-review/138cam-v2/review.html).
[Trang v1 để so sánh](../data/roi-review/138cam-v1/review.html).

Đã nới ROI cho **138/138 camera**. Diện tích tăng trung bình **3,56%** trên
từng camera, trung vị **3,21%**, từ **0,62% đến 8,00%**. Bản mới có **188 vùng**;
một số mảnh kề nhau được hợp lại. Màu vùng vẫn không biểu diễn hướng giao thông.

## Duyệt bản mới

Bấm **So với ROI cũ** để bật đường viền nét đứt màu cam. Vùng màu tô là ROI
mới; đường cam là biên v1. Có thể dùng trong tổng quan và từng camera, cả ảnh
ngày lẫn đêm. Mỗi camera có tỷ lệ tăng diện tích riêng trong chú thích.

Các chức năng chỉnh đỉnh, thêm vùng, hoàn tác, duyệt từng camera, nhập/xuất JSON
vẫn dùng như trước. File xuất có tên `roi-138-v2.reviewed.json`. Bản v2 có
review ID riêng nên không tự lấy các chỉnh sửa v1 trong localStorage. Tất cả
camera của v2 vẫn là draft; cần duyệt sau khi thay đổi hình học.

## Cách nới và giới hạn

Nới nhẹ từ hình học v1, không tự suy ra các nhánh đường mới hoặc góc camera mới.
Ở thang ảnh rộng 512 px, tham số nới cạnh tối đa là 5 px ngang và 3 px dọc, giảm riêng
cho camera có tăng diện tích vượt 8%. Ảnh kích thước khác dùng tỷ lệ tương ứng.
Góc nhọn được giới hạn miter ở 1,4 lần bán kính nới. Các lỗ đảo cây, khoảng hở
giữa vùng và những vùng loại trừ quanh vật cản đã
đối chiếu được khóa lại. Vì vậy một số mép cạnh đảo được giữ nguyên trong khi
mép đường khác được nới. Đây là điều chỉnh hình học có giới hạn, không phải
mặt nạ phân đoạn mặt đường tự động; mép nhỏ có thể còn cần người dùng tinh chỉnh.

30 cờ cần kiểm tra từ v1 được giữ lại, gồm khác góc nhìn, khác tên địa điểm và
ảnh bị che/mờ. Việc nới ROI không giải quyết các khác biệt góc camera đó.

## Artifact và kiểm tra

- [JSON v2 hiện tại](../config/cameras/roi-138.draft.json).
- [JSON v1 lưu nguyên vẹn](../data/roi-review/138cam-v1/roi.draft.json).
- [Mức tăng của từng camera](../data/roi-review/138cam-v2/camera-expansion.csv).
- [Kiểm tra diện tích và vùng khóa](../data/roi-review/138cam-v2/expansion-check.json).
- [Kiểm tra editor trong Chromium](../data/roi-review/138cam-v2/browser-check.json).
- [Kiểm tra tích hợp](../data/roi-review/138cam-v2/integration-check.json).

Đã kiểm: cả 138 ROI tăng diện tích, giữ phần đường cũ trong sai số làm tròn,
polygon hợp lệ và không chồng diện tích; IDs/thứ tự node/276 ảnh tham chiếu giữ
nguyên. Editor kiểm tra phân trang đủ 138 ID, lớp so sánh, ảnh ngày/đêm, chỉnh
đỉnh, thu hồi duyệt khi chỉnh, hoàn tác và nhập/xuất JSON. Loader production
vẫn từ chối bản draft. Chưa kích hoạt inference bằng ROI v2.

Tái tạo HTML từ repository root:

```bash
.venv/bin/python scripts/roi/build_review.py \
  --config config/cameras/roi-138.draft.json \
  --output data/roi-review/138cam-v2/review.html
```
