# MTGNN trên time series 28 camera

## Trạng thái

Chuẩn bị model, train/resume, đánh giá, diagnostics, export bundle và gói GPU.
Cập nhật 2026-12-14: CUDA preflight/GPU smoke đã qua trên RTX A4000; full train
đang chạy, epoch 1 đã backup và xác minh trên HF. Chưa có kết quả test cuối cùng.
Xem [MTGNN_RUNPOD.md](MTGNN_RUNPOD.md) để theo dõi và đọc recovery pointer.
Hướng dẫn thao tác: [training/mtgnn/README.md](../../training/mtgnn/README.md).

## Nguồn và kiến trúc

Wu et al., [Connecting the Dots: Multivariate Time Series Forecasting with Graph
Neural Networks](https://arxiv.org/abs/2005.11650), KDD 2020.
[Repo tác giả](https://github.com/nnzhan/MTGNN), commit
`f811746fa7022ebf336f9ecd2434af5f365ecbf6`.
`net.py`/`layer.py` được giữ trong `models/mtgnn_vendor` với license MIT; chỉ đổi
import sang relative và thêm dòng attribution/lint. Wrapper platform không sửa
thuật toán mix-hop propagation hoặc dilated inception của backbone.
Provenance: [upstream.json](../../training/mtgnn/upstream.json).

Các thành phần chính:

- Hai node embeddings và phép tích antisymmetric tạo graph có hướng, qua
  `ReLU(tanh(alpha * (V1 V2ᵀ - V2 V1ᵀ)))`, rồi sparsify top-k theo từng row.
- Hai nhánh mix-hop propagation dùng `A` và `Aᵀ`, thêm self-loop và chuẩn hóa row.
- Gated temporal inception với kernels `[2,3,6,7]`, residual, skip, node-indexed
  LayerNorm và head dự báo trực tiếp.

Graph học được là **tham số dùng chung cho các sample sau train**, không phải
graph mới sinh theo nội dung từng ảnh/cửa sổ như nhánh spatial của DSTFGCN.
Learned edges biểu diễn phụ thuộc thống kê; không suy ra hướng lưu thông thật.
Model gắn với camera embeddings và thứ tự 28 node; thêm camera cần train lại.

## Hai cấu hình và cách hiểu walking graph

| Cấu hình | Graph dùng khi convolution | Vai trò graph walking |
|---|---|---|
| `mtgnn-28.yaml` — chính | Learned directed adjacency | Reference/cohort provenance, không dùng weights walking |
| `mtgnn-28-fixed.yaml` — đối chiếu | Gaussian walking kNN4 cố định | Prior dùng trực tiếp qua hai nhánh propagation |

`graph: knn4` trong config pin graph nguồn của dataset. `learned_graph` mới quyết
định graph active. Bundle/run metadata ghi rõ sự khác biệt; graph ID của prior
không được gọi là hash của learned adjacency. Learned graph gắn với checkpoint
hash và được xuất riêng trong diagnostics. Không trộn hai chế độ trong một run.

Walking graph có 28 node, 64 cạnh vô hướng, đối xứng; là lân cận khoảng cách
walking tạm thời, không phải road graph có hướng cho xe chạy.

## Dataset và đánh giá

Giữ nguyên dataset `yolov8-28cam-1min-v1`, shape `[39650,28,4]`, bước thời gian
**một phút**. History 60 điểm một phút; output 60 điểm một phút tiếp theo cho
4 nhóm xe. Không aggregate thành một điểm 60 phút.

Dataset ID: `3ff01b6a916b9243ece0cff19eb44fac5b47626fa442a846bc3e8bf23cd0a081`.
Reference graph ID: `f673bb1b47cea4d870599cb0239cfdefde19ddaa6445d21507004b838b00204f`.
Không chạy lại YOLO, fill, fit scaler hoặc sửa original labels.
Target là **mean vehicle presence trong ROI**, không phải crossing flow.

| Split | Khoảng phút [start,stop) | Cửa sổ 60→60 |
|---|---|---:|
| Train | [0,27755) | 24.616 |
| Validation | [27755,33702) | 4.528 |
| Test | [33702,39650) | 4.143 |

Toàn bộ target horizon nằm trong split; history validation/test có thể lấy quá
khứ của split trước. Missing labels được mask, không fill để chấm điểm. Zeros
thật vẫn được giữ trong loss/MAE/RMSE/WAPE; MAPE chỉ trên nhãn >0, kèm sample count.

Loss masked MAE trên standardized labels. Chọn checkpoint bằng trung bình MAE
tổng 4 nhóm xe ở lead15/30/60 trên validation, như các model trước. Test chỉ chạy
sau full train/early stopping với best frozen; kết quả cache gắn SHA checkpoint.
Sử dụng lại data loader, metrics và checkpoint helpers đã kiểm tra của platform.
MTGNN không dùng calendar slot mà shared loader trả về; chỉ dùng 4 biến counts.

## Hyperparameters và điều chỉnh so với mã gốc

- Main defaults theo backbone multi-step: gcn_depth2, top-k20, node_dim40,
  dilation_exponential1, conv/residual32, skip64, end128, layers3, dropout0.3,
  propagation_alpha0.05, tanh_alpha3, LayerNorm affine.
- **749.248 tham số** gồm cả tham số được khai báo trong backbone gốc nhưng
  không hoạt động ở nhánh cấu hình hiện tại. Giữ để map state và đối chiếu tác giả.
- Temporal convolution receptive field19 với ba lớp dilation1. Các skip/head
  convolution span toàn bộ cửa sổ60 nên input vẫn là 60 phút, không bị cắt còn19.
- Head từ 12 output channels/1 biến sang 60×4=240 channels; reshape sang
  `[batch,60,28,4]`. Chỉ nhận history đã biết tại origin.
- Batch32, seed42, Adam LR0.001, eps1e-8, weight decay1e-4, clip5,
  StepLR mỗi10 epoch/gamma0.7, max100 epoch, patience15, FP32 mặc định.
  Đây là protocol so sánh của dataset khóa luận, không phải toàn bộ defaults PeMS.
- Không curriculum learning trong run chính: tất cả60 lead cùng tham gia loss.
  Không random node splitting vì chỉ28 camera. Khác mặc định curriculum của tác giả.
- Giữ noise0.01 cho training top-k. **Eval dùng top-k không noise**, stable ties
  theo node index, để inference/validation lặp lại được. Bản gốc vẫn thêm noise
  ở eval. Không dùng nhãn0 làm null value như metric code gốc.
- Đăng ký graph/index buffers để `.to(cuda)` mang chúng theo model. Backbone
  upstream giữ một số tensors dưới dạng attribute thường trên device khởi tạo.

Đây là MTGNN thích nghi với bài toán khóa luận; không tuyên bố tái lập điểm số
paper trên METR-LA/PEMS-BAY hoặc mặc định tốt hơn các model hiện có.

## Chuẩn bị, CPU kiểm chứng và gói GPU

Từ root `traffic-platform`:

```bash
.venv/bin/python scripts/train_mtgnn.py prepare \
  --graph artifacts/graphs/walking-28/weights_gaussian_knn4.npy \
  --output artifacts/training/mtgnn-28
.venv/bin/python scripts/train_mtgnn.py preflight --device cpu --batch-size 2 \
  --output data/validation/mtgnn-28-cpu-preflight.json
.venv/bin/python scripts/train_mtgnn.py train --device cpu --smoke \
  --output data/validation/mtgnn-28-cpu-smoke
.venv/bin/python scripts/train_mtgnn.py package \
  --prepared artifacts/training/mtgnn-28 \
  --output artifacts/packages/mtgnn-28-gpu-ready.zip
```

Gói include shared training modules và DSTFGCN module như dependency của các
helper đóng băng; không gọi DSTFGCN trainer trong lượt MTGNN. Code MTGNN ở
subpackage `experiments/mtgnn` để không làm thay đổi fingerprint các checkpoint
DSTFGCN đã train. File source cũ của STGCN/DCRNN/GraphWaveNet giữ nguyên.

Sau khi giải nén lên GPU, kiểm checksum và làm theo README của MTGNN. Luồng HF
supervised có sẵn nhưng chỉ chạy khi người dùng cung cấp GPU/repo/token/Pod ID;
không có compute hay external upload nào được tạo trong bước chuẩn bị này.

## Checkpoint, diagnostics và export

`best.pt`/`last.pt` lưu model, optimizer, scheduler, scaler, RNG, committed history,
config, code fingerprint và epoch kế tiếp. Resume giữ nguyên config/source/data;
có thể chạy lại epoch đang dở. `--stop-after-epochs` cho phép checkpoint chủ động
mà không thay ngân sách epoch. Không overwrite output khác experiment.

`validation_graphs.npz` chứa active adjacency, forward/reverse supports, graph
reference, node order, dataset ID và best checkpoint hash. MTGNN learned graph
là static sau train, diagnostics không cần test input. `graph_diagnostics.json`
ghi active mode và receptive field. Dùng `node_ids` để gắn camera lên đồ thị.

Sau full train, export bundle để review:

```bash
.venv/bin/python -m traffic_platform.cli export-bundle \
  --dataset artifacts/datasets/yolov8-28cam-1min-v1 \
  --checkpoint data/training/mtgnn-28-seed42/best.pt --kind mtgnn \
  --detector-id YOUR_EXISTING_DETECTOR_ID --output artifacts/mtgnn-28
```

Chưa tự activate deployment hay thay model đang phục vụ. Runtime kiểm cả wrapper
và các file Python vendored trong bundle manifest; thay backbone phải re-export.
Không cần forecast origin cho MTGNN vì cấu hình này không có calendar features.

## Bằng chứng kiểm tra

[mtgnn-reference-parity.json](mtgnn-reference-parity.json) đối chiếu cùng weights/RNG
với source tác giả đã pin: output và input gradient max error **0.0** ở cả fixed
và learned modes trên CPU, với kích thước12 bước/2 inputs/1 target. Kiểm tra này
không đo chất lượng dự báo và không thay việc kiểm tra eval determinism riêng.

```bash
.venv/bin/python scripts/verify_mtgnn_reference.py \
  --reference /path/to/pinned-MTGNN --output data/validation/mtgnn-reference-parity.json
```

Readiness report sau kiểm chứng nằm ở `docs/experiments/mtgnn-readiness.json` trong
repo chính; logs/smoke artifacts ở `data/validation/mtgnn-*`. Không dùng smoke
scores làm kết quả thực nghiệm. CUDA preflight, VRAM và full-training metrics sẽ
được đo khi nhận GPU thực tế.
