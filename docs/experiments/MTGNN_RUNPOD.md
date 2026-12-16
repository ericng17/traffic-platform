# MTGNN — lượt train GPU RunPod 2026-12-14

Pod người dùng cung cấp: `zucwejcrn9p8h9`, tên `jittery_magenta_platypus`.
GPU: NVIDIA RTX A4000; Python3.12.3, PyTorch2.8.0+cu129, CUDA12.9.
Direct SSH: `45.143.122.41:13770`; gateway:
`zucwejcrn9p8h9-644117bd@ssh.runpod.io`.

Remote root: `/workspace/traffic_mtgnn`.
Run name: `mtgnn-learned-seed42-v1`.
Full train đã bắt đầu, epoch 1 hoàn tất và checkpoint đã được xác minh trên HF.
Epoch đầu mất khoảng49 giây; test chưa được đánh giá.
Artifact repo: [ericng17/traffic-mtgnn-28cam](https://huggingface.co/ericng17/traffic-mtgnn-28cam).

## Model/protocol

Dùng [cấu hình chính](../../config/experiments/mtgnn-28.yaml): learned directed
graph, 28 camera, bốn nhóm xe; bước1 phút, history60 → 60 điểm dự báo, báo cáo
15/30/60 phút. Graph walking chỉ ghi reference; không dùng weights walking cho
convolution trong lượt này. Giữ source/config/data từ gói MTGNN đã kiểm chứng.

Seed42, batch32, FP32, Adam, max100 epoch, patience15. Model749.248 tham số.
Chọn best bằng validation mean total-vehicle MAE tại15/30/60, rồi đánh giá test
frozen-best một lần. Dataset có 24.616 train / 4.528 validation / 4.143 test windows.
Targets là mean vehicle presence trong ROI, không phải crossing flow.

## Kiểm tra trước train

Gói ZIP14.098.767 byte, SHA-256:
`464f623fbf5d161c2e03c66da51e4de4f66a6432d2e7084d1d3d09b3f6848c1e`.
Do truyền file SSH trực tiếp chậm/timeout, gói được upload và kiểm checksum trên
HF, sau đó GPU tải HTTPS theo pinned commit và kiểm SHA trước giải nén.
Tạo virtualenv `--system-site-packages`, giữ CUDA torch sẵn có; cài numpy2.1.3,
PyYAML6.0.2, HF hub2.4.0. Không ghi đè Python hệ thống.

Preflight CUDA batch32: output `[32,60,28,4]`, hai bước Adam, loss/gradients hữu hạn;
peak allocated GPU memory357.643.264 byte (~341 MiB), không gồm toàn bộ CUDA
context/reserved memory. Dataset/graph/source checksums khớp bản chuẩn bị.
Đã kiểm token HF đúng account/repo và quyền Stop đúng Pod qua API.

## Workflow và lưu artifact

Chạy `training/mtgnn/gpu_workflow.py` bằng Python của virtualenv, với:

```bash
python training/mtgnn/gpu_workflow.py \
  --repo ericng17/traffic-mtgnn-28cam \
  --token-file /workspace/traffic_mtgnn/secrets/hf.token \
  --expected-pod zucwejcrn9p8h9 --stop-after-backup
```

Tiến trình detach khỏi SSH. Thứ tự: checksum package → CUDA preflight → GPU
smoke + HF backup xác minh → lưu prepared source/data/config → full train dưới
supervisor → evaluate frozen best → final backup/verify → Stop đúng Pod khi
không còn GPU job khác. Không terminate/delete Pod. Lỗi train/backup thì giữ Pod
để phục hồi; không báo backup thành công nếu hash chưa khớp.

Token lưu mode600 ngoài run/source; không đưa giá trị vào argv, model package,
snapshot, logs hoặc final archive. Trainer không nhận HF/RunPod token qua env.

| Artifact | Đường dẫn trên HF |
|---|---|
| Gói ZIP đã xác minh | `prepared/mtgnn-28-gpu-ready.zip` |
| Source/data/config + GPU preflight | `prepared/mtgnn-learned-seed42-v1/` |
| Smoke, không dùng cho báo cáo | `runs/mtgnn-learned-seed42-v1-gpu-smoke/` |
| Recovery pointer | `runs/mtgnn-learned-seed42-v1/latest.json` |
| Checkpoint từng recovery point | `runs/mtgnn-learned-seed42-v1/checkpoints/epoch-XXXX/` |
| Final weights tải riêng, metrics, graphs, archive | `runs/mtgnn-learned-seed42-v1/final/` |

`best.pt`/`last.pt` có state model, optimizer, scheduler, scaler, RNG và history.
Snapshot JSON ghi file SHA-256; `latest.json` chỉ cập nhật sau đối chiếu Hub hash.
Final gồm train log, config/runtime, history, test metrics, graph diagnostics,
weights và archive hoàn chỉnh. Graph learned là static sau train, gắn node IDs
và checkpoint hash; không diễn giải thành hướng xe chạy thật.

## Theo dõi và phục hồi

Từ root `traffic-platform` ở local:

```bash
python3 scripts/ops/mtgnn_runpod.py status
python3 scripts/ops/mtgnn_runpod.py fetch
```

Client mặc định dùng gateway của đúng Pod này sau lỗi transfer trực tiếp. Fetch
chỉ lấy JSON/CSV/log, không đọc secret hoặc checkpoint binary. Metadata local ở
`data/deploy/mtgnn-runpod-20261214/`. `workflow.json` là trạng thái toàn luồng;
`supervisor.json` chỉ phản ánh training/checkpoint backup.

Sau khi Pod Stop, đọc recovery/final receipt trên HF. Restore package đã pin và
snapshot theo `checkpoint_revision`; kiểm từng SHA, giữ best/last/validation và
config/source ban đầu rồi chạy trainer với `--resume`. Không tự đổi config hoặc
active deployment sau train. Chi tiết kiến trúc: [MTGNN_28.md](MTGNN_28.md).
