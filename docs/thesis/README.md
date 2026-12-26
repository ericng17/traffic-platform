# Hướng dẫn sử dụng mục báo cáo

Nội dung đã sắp xếp đúng bảy đề mục theo yêu cầu: kiến trúc, Orchestrator, GPU Workers, Kafka, PostgreSQL, phục hồi/tiếp tục xử lý và lưu trữ Parquet. Mục tiêu được lồng trong phần kiến trúc; kết quả hai bộ dữ liệu nằm trong phần Parquet; tài liệu tham khảo không tạo thêm đề mục nội dung được đánh số.

- `DISTRIBUTED_GPU_INFERENCE.md`: bản nội dung đầy đủ để đọc, sửa hoặc chuyển sang Word.
- `DISTRIBUTED_GPU_INFERENCE.tex`: fragment để chèn vào khóa luận bằng input; không có documentclass. Số mục sẽ theo tài liệu chính.
- `distributed_gpu_inference_architecture.tex`: hình TikZ được fragment gọi.
- `distributed_gpu_inference.bib`: bốn nguồn tài liệu kỹ thuật chính thức. Gộp các entry vào bibliography chung của khóa luận.
- `DISTRIBUTED_GPU_INFERENCE_PREVIEW.tex`: tài liệu độc lập để biên dịch xem trước.
- `DISTRIBUTED_GPU_INFERENCE.pdf`: bản xem trước A4 đã biên dịch và kiểm tra.

Fragment cần amsmath, amssymb, array, booktabs, longtable, tikz với arrows.meta; tài liệu UTF-8. Bản preview dùng XeLaTeX và Liberation Serif. Khi chèn vào template khác, giữ font/margin/cách đánh số của template, đồng thời điều chỉnh đường input của hình theo thư mục main.tex.

Biên dịch preview từ thư mục chứa các file:

```bash
xelatex DISTRIBUTED_GPU_INFERENCE_PREVIEW.tex
bibtex DISTRIBUTED_GPU_INFERENCE_PREVIEW
xelatex DISTRIBUTED_GPU_INFERENCE_PREVIEW.tex
xelatex DISTRIBUTED_GPU_INFERENCE_PREVIEW.tex
```

Hai điểm phạm vi được giữ trong nội dung học thuật: (1) luồng lịch sử 28 camera dùng Kafka/PostgreSQL/coordinator, đợt bucket 138 camera dùng sharding + SQLite/WAL và chưa đi qua cùng Kafka/PostgreSQL; (2) 28 camera có tensor một phút hoàn chỉnh, 138 camera có nguồn quan sát theo ảnh và đối soát lưới thời gian, chưa xác nhận tensor train đầy đủ tại mốc audit. Không thay các điều này thành tuyên bố đã tích hợp hoặc đã xuất dataset khi chưa có artifact nghiệm thu mới.

## Dẫn chứng triển khai dùng để soạn

Các đường dẫn dưới tương đối với repository traffic_inference, trừ phần ghi rõ traffic-platform:

| Nội dung | Dẫn chứng |
|---|---|
| Coordinator, executor backend | src/traffic_pipeline/inference/coordinator.py |
| PostgreSQL schema, lease, commit | src/traffic_pipeline/control/migrations/001_initial.sql; src/traffic_pipeline/control/state.py |
| Kafka inbox/outbox | src/traffic_pipeline/control/kafka_ingestor.py; src/traffic_pipeline/control/outbox.py |
| Schema và xác minh Parquet | src/traffic_pipeline/core/manifest.py; src/traffic_pipeline/outputs/finalize.py |
| Bộ 28 camera | data/inference/yolov8/traffic-yolov8-through-snap10-20261201/metadata.json; data/forecasting/yolov8-28cam-1min-v1/metadata.json |
| Bucket worker 138 | traffic-platform: src/traffic_platform/bucket_inference.py; scripts/inference/bucket_prefetch_v3.py; docs/INFERENCE_138_RUNBOOK.md |
| Số đo throughput | traffic-platform: data/validation/inference-138-gpu-v3-20261218/summary.json; reports/inference_138_gpu_v3_20261218/README.md |
| Độ phủ 137/138, 4.537 phút | reports/stgcn_138_readiness_20261219/summary.json |
| Mốc 5.935.840 ảnh và snapshot cuối | reports/inference_138_final_stop_20261219/summary.json |

`DISTRIBUTED_GPU_INFERENCE_VERIFICATION.json` ghi các số liệu đối chiếu và checksum artifact. Đây là ghi chú biên tập, không phải phần nội dung cần chèn vào khóa luận.

## Báo cáo tiền xử lý và điền khuyết chuỗi thời gian

- `TIMESERIES_MISSING_DATA.md`: nội dung học thuật đầy đủ, có công thức và số liệu trích từ artifact.
- `TIMESERIES_MISSING_DATA.tex`: fragment chèn vào khóa luận; cần amsmath, amssymb, array, booktabs, longtable và hyperref.
- `TIMESERIES_MISSING_DATA.pdf`: bản xem trước A4, 8 trang.
- `TIMESERIES_MISSING_DATA_PREVIEW.tex` và `timeseries_missing_data.bib`: wrapper XeLaTeX và thư mục tài liệu tham khảo.
- `TIMESERIES_MISSING_DATA_VERIFICATION.json`: nguồn đối chiếu, checksum và thống kê mã phương pháp; ghi chú biên tập, không cần chèn vào khóa luận.

Nội dung phân biệt ba phạm vi: native YOLOv8 28 camera dùng Linear/Kalman bridge hồi cứu; tensor một phút thực sự dùng train mô hình sử dụng Kalman nhân quả tới 30 phút rồi profile train; pilot 138 camera dùng LOCF khởi tạo từ trung bình train nguồn. PCHIP được đánh giá nhưng không được chọn trong bản native. Không diễn giải toàn bộ dữ liệu 138 camera là đã chạy Seasonal Kalman.

Để biên dịch preview, chạy XeLaTeX, BibTeX, XeLaTeX hai lần với tên `TIMESERIES_MISSING_DATA_PREVIEW`. Khi tích hợp, dùng fragment và gộp ba entry bibliography vào tài liệu tham khảo chung.

## Mục báo cáo riêng về điền khuyết bộ 28 camera

- `TIMESERIES_28CAM_IMPUTATION.md`: bản mở rộng chỉ cho tensor YOLOv8 một phút của 28 camera; gồm dữ liệu, profile, ước lượng tham số, Kalman, chính sách theo tuổi gap, ví dụ, chuẩn hóa, kết quả và giới hạn.
- `TIMESERIES_28CAM_IMPUTATION.tex`: fragment để chèn vào thesis; cần amsmath, amssymb, array, booktabs, longtable và hyperref.
- `TIMESERIES_28CAM_IMPUTATION.pdf`: bản A4 9 trang, đã biên dịch và kiểm tra.
- `TIMESERIES_28CAM_IMPUTATION_PREVIEW.tex` và `timeseries_28cam_imputation.bib`: wrapper XeLaTeX và bibliography; dùng XeLaTeX, BibTeX, rồi XeLaTeX hai lần để biên dịch preview.
- `TIMESERIES_28CAM_IMPUTATION_VERIFICATION.json`: checksum nguồn, số lượng camera–phút theo phương pháp và các kiểm tra artifact; dùng đối chiếu biên tập.

Nội dung mô tả đúng tham số heuristic của phiên bản đã chạy, không suy diễn ngưỡng 30 phút là tối ưu và không dùng số vị trí đã điền như thước đo độ chính xác tái dựng. Các báo cáo trước được giữ nguyên.
