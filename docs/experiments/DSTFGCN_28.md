# Thực nghiệm DSTFGCN trên time series 28 camera

## Trạng thái và nguồn kiến trúc

Đã dựng model, kiểm tra dữ liệu, train/resume, đánh giá, export bundle và bộ đóng
gói GPU. Cập nhật 2026-12-14: full training đã bắt đầu trên GPU người dùng cung cấp;
preflight CUDA batch32 đã qua. Chưa có kết quả test cuối cùng. Xem
[DSTFGCN_RUNPOD.md](DSTFGCN_RUNPOD.md) để theo dõi checkpoint và tự động Stop.
CPU smoke được ghi nhãn riêng và bị chặn khi export production hoặc đánh giá test.

Tham chiếu: Pan et al., “DSTFGCN: A dynamic spatial-temporal fusion graph
convolution network for traffic flow forecasting”, Neural Networks 201 (2026),
108989, DOI [10.1016/j.neunet.2026.108989](https://doi.org/10.1016/j.neunet.2026.108989).
[Repo tác giả](https://github.com/SYLan2019/DSTFGCN), commit cố định
`85d8659ad04782611356a1a959dcbca07025a3b1`.
SHA-256 các file model tham chiếu: [dstfgcn_upstream.json](../../training/dstfgcn_upstream.json).
Triển khai trong platform được viết độc lập; không phân phối source tác giả.

Đây là thực nghiệm DSTFGCN điều chỉnh cho dataset khóa luận, không tuyên bố tái
lập điểm số PeMS của paper. [Kết quả đối chiếu forward/backward](dstfgcn-reference-parity.json)
kiểm tra cùng trọng số, graph 28 nút và cấu hình gốc 12 bước/1 biến trên CPU;
không phải kết quả forecasting.

## Model và các điều chỉnh

Input có dạng `B × 4 × 60 × 28`; output `B × 60 × 28 × 4`.
Mỗi lớp kết hợp một ST block dùng chung giữa các lớp và một ST block riêng.
Mỗi ST block gồm nhánh tuyến tính, spatial diffusion qua graph cố định rồi graph
không gian phụ thuộc input, và gated temporal convolution rồi graph thời gian
học được theo camera/lịch. Fusion 1×1, residual, BatchNorm và skip nối tới head.

Giữ hidden=48, 6 lớp, embedding=10, Tucker dims=[10,10,4,4], skip=384,
dropout=0.2 như config PeMS08 tham chiếu. Model hiện có **1.714.062 tham số**.
Graph cố định dùng `row_normalize(A + I)`, giữ chiều nhân graph như mã tác giả.
Graph không gian động dense, thay đổi theo từng input/batch. Graph thời gian
dense là kết quả Tucker factors của camera, lịch và vị trí trong cửa sổ.

Các khác biệt cần ghi trong báo cáo:

- Từ 12 bước đầu vào/12 bước một biến sang 60 phút đầu vào/60 phút bốn nhóm xe.
  Head trực tiếp có 240 output channels; không decoder autoregressive.
- Minute-of-week lấy từ timestamp thực, UTC+7, Monday=0, 10.080 slot.
  Dùng midpoint của phút quan sát cuối: `origin_utc + 7h - 30s`.
  Không dùng chỉ số thứ tự sample làm lịch như code gốc (2.016 slot/5 phút).
- TCN kernel 2, causal left padding, dilation 1 theo **mã tác giả**.
  Temporal graph được phép trộn toàn bộ lịch sử đã quan sát; không nhìn tương lai
  sau origin và không tuyên bố mọi vị trí trung gian đều causal.
- Bỏ `residual_convs` được khai báo nhưng không dùng trong forward của tác giả.
- Loss masked MAE trên nhãn chuẩn hóa để thống nhất protocol hiện có;
  không dùng Huber của config PeMS08. Giữ nhãn 0 thật; nhãn thiếu không fill.
- Adam LR=0.001, eps=1e-8, weight_decay=1e-4, clip=5; StepLR mỗi 10 epoch,
  gamma=0.7; batch=32, tối đa 100 epoch, patience=15, seed=42, FP32 mặc định.
  Schedule, seed, early stopping khác config PeMS08 (300 epoch/patience60/seed1).

`graph: identity` chỉ ablate graph cố định; hai nhánh graph học được vẫn tồn tại.
Model có camera embedding nên checkpoint gắn với graph và thứ tự 28 camera;
thêm node cần cấu hình/dataset và train lại, không đổi kích thước checkpoint.

## Dữ liệu và protocol so sánh

Dataset: `artifacts/datasets/yolov8-28cam-1min-v1`, shape `[39650,28,4]`.
Dataset ID: `3ff01b6a916b9243ece0cff19eb44fac5b47626fa442a846bc3e8bf23cd0a081`.
Graph ID: `f673bb1b47cea4d870599cb0239cfdefde19ddaa6445d21507004b838b00204f`.
Graph: `artifacts/graphs/walking-28/weights_gaussian_knn4.npy`, 64 cạnh vô hướng,
đối xứng, Gaussian kNN4 theo khoảng cách walking. Đây là graph lân cận khoảng
cách tạm thời; không phải đồ thị đường xe chạy có hướng.

| Split | Khoảng index phút [start,stop) | Cửa sổ 60→60 |
|---|---|---:|
| Train | [0,27755) | 24.616 |
| Validation | [27755,33702) | 4.528 |
| Test | [33702,39650) | 4.143 |

Targets của toàn bộ horizon phải thuộc split. Lịch sử validation/test được phép
lấy quá khứ ở split trước, như protocol STGCN/DCRNN/GraphWaveNet đã có.
Loại cửa sổ không có bất kỳ nhãn hợp lệ nào. Không build lại dataset, không
chạy YOLO, không fit lại scaler hoặc phương pháp fill. Inputs giữ nguyên causal
repair; targets lấy original eligible observations với mask.

Bốn biến: count_2wheel, count_bus, count_car, count_truck. Target là **mean
vehicle presence trong ROI mỗi phút**, không phải số xe vượt vạch/phút.
Kiểm tra metadata fingerprint, file checksums, node order, graph, class order,
clock phút liên tục, scaler và masks trước train. Graph ngoài được kiểm SHA
và so sánh đúng adjacency trong dataset.

Chọn `best.pt` theo trung bình MAE **tổng bốn nhóm xe** tại lead 15/30/60 trên
validation, giống các experiment cũ. Metrics ở đơn vị gốc, clip prediction ≥0:
MAE, RMSE, WAPE; MAPE chỉ trên ground truth >0 và báo `mape_n`.
Giữ zeros trong MAE/RMSE/WAPE; missing labels không được dùng chấm điểm.
Test chỉ được gọi rõ ràng sau full training hoàn tất/early stopping;
kết quả lưu theo hash best checkpoint và được tái dùng nếu gọi lại.

## Chuẩn bị và kiểm tra trên máy hiện tại

Chạy từ root `traffic-platform`:

```bash
.venv/bin/python scripts/train_dstfgcn.py prepare \
  --graph artifacts/graphs/walking-28/weights_gaussian_knn4.npy \
  --output artifacts/training/dstfgcn-28
.venv/bin/python scripts/train_dstfgcn.py preflight --device cpu --batch-size 2 \
  --output data/validation/dstfgcn-28-cpu-preflight.json
.venv/bin/python scripts/train_dstfgcn.py train --device cpu --smoke \
  --output data/validation/dstfgcn-28-cpu-smoke
.venv/bin/python scripts/train_dstfgcn.py package \
  --prepared artifacts/training/dstfgcn-28 \
  --output artifacts/packages/dstfgcn-28-gpu-ready.zip
```

Prepare không sửa source dataset. Mỗi output train phải mới hoặc resume đúng
run. Smoke chỉ 2 train batches và 1 validation batch; validation smoke chọn
origin có nhãn ở các reporting horizons. Full validation không bị subsample.
`preflight` dùng train split, forward/backward/Adam thực, ghi thời gian, shape,
loss hữu hạn và VRAM nếu CUDA; không lưu model deploy.

## Khi có GPU

Theo [training/README.md](../../training/README.md) để kiểm checksum, giải nén,
cài hai dependency nhỏ và chạy `bash training/run_dstfgcn_gpu.sh`.
Không cần chạy cả hệ thống hạ tầng trên GPU. Gói độc lập không import repo cũ.
Giữ môi trường PyTorch CUDA của nhà cung cấp; không cài torch CPU của extra
`forecast`. Nếu thay batch size do VRAM, ghi nhận khác biệt trong báo cáo.

Train lưu `run.json`, `history.csv`, `status.json`, `best.pt`, `last.pt`, metrics
validation từng epoch và `validation_graphs.npz`. Đồ thị diagnostics chỉ gồm
shared block ở đầu layer đầu, lấy một validation input; không coi learned edges
là đường giao thông thật. Không dùng test input để tạo visualization này.

Checkpoint lưu model/optimizer/scheduler/AMP scaler/RNG/history và epoch kế tiếp.
`--resume` khôi phục ở ranh giới epoch, có thể lặp epoch đang dở; không hứa resume
giữa batch. Config, dataset, graph và source fingerprint phải trùng. Dùng
`--stop-after-epochs 1` để chủ động checkpoint mà không thay đổi ngân sách epoch.
`--backup-dir` sao chép checkpoint + metadata mỗi epoch tới volume được chỉ định.
Giữ **cả best.pt lẫn last.pt**. Có thể resume backup sang output mới:

```bash
python scripts/train_dstfgcn.py train --device cuda \
  --output /persistent/dstfgcn-resumed \
  --resume /persistent/dstfgcn-backups/EXPERIMENT_ID/last.pt
```

Không sửa config giữa run; nếu bị từ chối resume do source/config khác hãy dùng
đúng package cũ. `previous-best.pt` giữ best trước đó để phục hồi trường hợp mất
máy giữa hai lần ghi best và last; trainer kiểm checksum và chọn bản phù hợp.
Backup volume là tùy chọn, không tự đồng bộ Hugging Face và không tự dừng GPU.

## Đánh giá và đưa vào pipeline sau train

```bash
python scripts/train_dstfgcn.py evaluate --device cuda \
  --run data/training/dstfgcn-28-seed42
```

Mang thư mục run về platform, rồi export để review (chưa activate deployment):

```bash
.venv/bin/python -m traffic_platform.cli export-bundle \
  --dataset artifacts/datasets/yolov8-28cam-1min-v1 \
  --checkpoint data/training/dstfgcn-28-seed42/best.pt \
  --kind dstfgcn --detector-id YOUR_EXISTING_DETECTOR_ID \
  --output artifacts/dstfgcn-28
```

Detector ID phải là deployment ID YOLO đã tạo counts này. API dùng cùng
preprocessor và truyền forecast origin vào model để lịch train/inference trùng.
Không tự activate bundle hoặc thay model đang phục vụ.

## Đối chiếu mã tác giả

Tải riêng ba file `model/DSTFGCN.py`, `model/spatial_block.py`,
`model/temporal_block.py` từ commit đã pin vào một thư mục checkout ngoài repo,
giữ cây `model/`. Script kiểm hash trước khi import source tham chiếu:

```bash
.venv/bin/python scripts/verify_dstfgcn_reference.py \
  --reference /path/to/pinned-DSTFGCN \
  --output data/validation/dstfgcn-reference-parity.json
```

Các test của platform kiểm shape 28 nút, gradients, normalization của learned
graphs, calendar semantics, chronological windows, missing labels, resume và
package tampering. Full forecasting metrics và throughput CUDA chỉ được ghi
sau khi chạy GPU thực tế.

## Biên bản kiểm chứng trước GPU

- Đối chiếu kiến trúc gốc: forward max error 2.98e-8; input gradient max error
  5.59e-9 trên torch 2.6.0 CPU.
- Dataset thật: preflight batch 2, hai bước Adam; smoke train hai batches;
  fixture bundle inference có shape `[60,28,4]`, nhãn smoke được giữ và export
  production bị từ chối.
- Gói giải nén chạy được độc lập: verify checksums và CPU smoke.
- Test suite không cần dịch vụ: 100 passed, 91 skipped. Các test DB/Kafka/Spark
  chưa chạy ở lượt này. Loại riêng 9 test crawler UI khỏi lượt kiểm tra mở rộng
  vì TestClient bị treo trong môi trường hiện tại; không chỉnh code crawler UI.
- Ruff, compile và shell syntax checks đã qua. Report máy đọc:
  `docs/experiments/dstfgcn-readiness.json` trong repo chính; logs chi tiết ở
  `data/validation/dstfgcn-*` trên máy local, không đóng gói checkpoint smoke.

Các con số smoke chỉ chứng minh luồng chạy, không chứng minh chất lượng dự báo.
