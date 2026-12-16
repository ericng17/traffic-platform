# Duyệt ROI cho cohort 138 camera — lô thử 01

Ngày tạo: **2026-12-15**. Phạm vi: **6 camera đầu trong roster 138**, tổng 9 vùng.
Tất cả ROI là dự thảo, được vẽ bằng polygon sau khi xem ảnh thật từ bucket
`hf://buckets/ericng17/144node_hcm_traffic`.

## Mở và duyệt

- [Trang duyệt offline](../data/roi-review/138cam-sample-v1/review.html).
- [Ảnh tổng quan 6 camera](../data/roi-review/138cam-sample-v1/overview.png).
- [ROI dự thảo JSON](../config/cameras/roi-138-sample.draft.json).

Trang HTML tự chứa ảnh và mã editor; mở trực tiếp bằng trình duyệt, không cần
GPU, server hay kết nối mạng. Ảnh gốc được giữ nguyên byte; các vùng màu được
vẽ bằng SVG ở lớp riêng.

1. Chọn một camera từ tổng quan hoặc danh sách bên trái.
2. Đối chiếu **Ảnh ngày / Ảnh đêm**, ẩn/hiện polygon khi cần xem rõ mép đường.
3. Kéo đỉnh để chỉnh; Shift + bấm đỉnh để xóa. Có nút thêm đỉnh, vẽ thêm vùng,
   xóa vùng, hoàn tác và khôi phục.
4. Bấm **Duyệt camera này** khi đồng ý phạm vi. Chỉnh sửa tiếp sẽ đưa camera
   đó trở lại dự thảo.
5. Bấm **Xuất JSON đã chỉnh / duyệt** để lưu `roi-138-sample.reviewed.json`.
   Có thể mở lại file bằng nút **Mở JSON đã lưu** để tiếp tục.

Chỉnh sửa được lưu tạm trong trình duyệt nếu localStorage khả dụng; file JSON
đã xuất mới là artifact dùng để chuyển tiếp. Editor không tự sửa config trên đĩa.

## Sáu camera trong lô thử

| Số | Camera | Vùng đề xuất | Điểm cần duyệt |
|---|---|---:|---|
| 01 | Nút Giao Ngã Bảy Lý Thái Tổ 2 | 1 | Mặt đường gần; bám mép đảo cây phía trên-phải |
| 02 | Nút giao Cây Gõ 1 | 1 | Chỉ mặt cầu giữa ảnh; đường dưới cầu/cầu trái đang để ngoài |
| 03 | Nút giao Cây Gõ 3 | 2 | Mặt giao lộ trước camera và nhánh trái; tránh chân trụ/bồn cây |
| 04 | Pasteur – Lê Thánh Tôn | 1 | Bám bó vỉa và nhánh đường phía xa |
| 05 | Nguyễn Tri Phương – Trần Hưng Đạo | 2 | Hai phía dải phân cách; đối chiếu khác biệt khung nhìn ngày/đêm |
| 06 | Võ Văn Kiệt – Ký Con | 2 | Đường chính/giao cắt và nhánh phụ phải; phần xa bên trái để ngoài |

Ảnh tham chiếu lấy từ ngày **02/12/2026**, gồm một ảnh khoảng giữa trưa và một
ảnh khoảng sau nửa đêm cho mỗi camera. Camera 05 có dấu hiệu khác khung nhìn ở
lề phải giữa hai ảnh; polygon hiện dựa trên ảnh ngày. Việc duyệt hình học ở
camera này cần xem cả hai ảnh, có thể cần phân phiên bản ROI theo góc camera.

## Policy đếm và phạm vi duyệt

Giữ policy hiện có của bộ YOLOv8: đếm khi điểm giữa cạnh dưới bounding box nằm
trong hợp ROI hoặc tỷ lệ diện tích giao box–ROI đạt ít nhất 0,1. Nhiều vùng trong
một camera được lấy hợp; màu vùng không xác định hướng xe hoặc hướng cạnh graph.

Trong JSON còn **132 camera chưa vẽ** ở `missing_cameras`. Duyệt đủ 6 mẫu không
chuyển toàn cohort 138 sang approved. Root export vẫn là `partial_or_draft`,
còn từng camera được duyệt có trạng thái riêng. Job inference đầy đủ cần tập
ROI được hoàn thiện và cấu hình đúng cohort trước khi áp dụng.

## Tái tạo trang từ config

Từ repository root:

```bash
.venv/bin/python scripts/roi/build_review.py
```

Builder kiểm checksum 12 ảnh tham chiếu, kích thước, camera IDs và polygon trước
khi tạo trang. Không tái nén, resize hoặc vẽ trực tiếp vào ảnh gốc.

Bằng chứng kiểm tra:

- [Kiểm tra hình học và ảnh gốc](../data/roi-review/138cam-sample-v1/geometry-check.json).
- [Kiểm tra editor trong Chromium](../data/roi-review/138cam-sample-v1/browser-check.json).
- [Manifest nguồn 12 ảnh](../data/roi-review/138cam-sample-v1/source-manifest.json).

Kiểm tra đã qua: 9 polygon hợp lệ, điểm mẫu mặt đường/vùng loại trừ, checksum
ảnh gốc, từ chối draft trong production ROI loader; editor có 11 kiểm tra gồm
ngày/đêm, thêm vùng/đỉnh, hoàn tác, trạng thái duyệt và xuất JSON. Không có lỗi
JavaScript trong lượt kiểm tra. Không có inference YOLO hoặc thay đổi deployment
trong bước chuẩn bị ROI này.
