# Model and counting implementations

Các file `src/traffic_platform/models/{stgcn,dcrnn,graphwavenet}.py` được sao chép nguyên trạng
từ repo khóa luận `traffic_inference`, commit `1cc0f34`, để giữ cấu trúc checkpoint.
`roi.py` dùng cùng bộ quy tắc ROI, chỉ thay exception import để repo chạy độc lập.

- STGCN: Yu et al., IJCAI 2018, https://arxiv.org/abs/1709.04875.
- DCRNN: Li et al., ICLR 2018, https://arxiv.org/abs/1707.01926.
- Graph WaveNet: Wu et al., IJCAI 2019, https://arxiv.org/abs/1906.00121.
  Attribution/license được giữ ở `src/traffic_platform/models/GRAPHWAVENET_LICENSE.txt`.

Không kèm trained weights hay bộ ROI được tự tạo. Quyền sử dụng Ultralytics và các model artifacts
tuân theo license của dependencies và nguồn tương ứng.
