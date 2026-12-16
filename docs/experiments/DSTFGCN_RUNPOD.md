# DSTFGCN — lượt GPU RunPod 2026-12-14

GPU được người dùng cung cấp: Pod `5ocylhvff718gx`, RTX 2000 Ada 16 GB,
SSH trực tiếp `213.173.99.23:28933`, gateway
`5ocylhvff718gx-644118b1@ssh.runpod.io`.
Remote root: `/workspace/traffic_dstfgcn`.
Run name: `dstfgcn-knn4-seed42-v1`.

Full train đã bắt đầu; epoch 1 hoàn tất và checkpoint đã được upload, kiểm hash
trên HF. Epoch đầu mất khoảng 165,5 giây; chưa có kết quả test cuối cùng.
Sau cài đặt vào repo chính, 26 test model/training/operations/preprocessing đã qua.

Repo artifact: [ericng17/traffic-dstfgcn-28cam](https://huggingface.co/ericng17/traffic-dstfgcn-28cam).
Model/protocol: [DSTFGCN_28.md](DSTFGCN_28.md).

## Môi trường đã kiểm tra

Python 3.12.3, PyTorch 2.8.0+cu129, CUDA runtime 12.9. Tạo virtualenv với
`--system-site-packages` để giữ torch CUDA sẵn có, cài NumPy 2.1.3, PyYAML 6.0.2,
huggingface_hub 2.4.0 vào virtualenv. Không ghi đè Python hệ thống.

Full-batch preflight: batch32, hai bước forward/backward/Adam trên train split,
output `[32,60,28,4]`, peak allocated GPU memory 2.100.257.792 byte (~1,96 GiB).
Dataset/graph/implementation hashes khớp package đã chuẩn bị. Không đổi batch,
hyperparameters, thời gian aggregate, history/horizon hoặc protocol đánh giá.

## Luồng chạy và backup

`training/ops/launch.py` chạy nền độc lập SSH bằng `start_new_session=True`:

1. Kiểm checksum package, CUDA, quyền ghi HF và quyền Stop đúng Pod.
2. Chạy smoke GPU vào thư mục riêng; upload và xác minh checkpoint smoke.
3. Lưu gói source + dataset + graph + config + GPU preflight lên `prepared/`.
4. Train full dưới supervisor, seed42, batch32, FP32, max100 epoch, patience15.
5. Mỗi recovery point có best/last checkpoint, config/code hashes, history,
   validation, status và snapshot checksums. Xác minh size/LFS SHA256 hoặc Git
   blob hash trên Hub trước khi cập nhật `latest.json`.
6. Train xong/early stopping: đánh giá frozen best trên test đúng protocol.
7. Lưu final archive, metrics, runtime/config, history và graph diagnostics;
   xác minh archive và các artifact liên quan trên HF.
8. Theo yêu cầu người dùng: **Stop Pod** sau backup, có kiểm lại Pod ID và GPU
   không còn job khác. Không terminate/delete Pod.

`supervisor.json` báo trạng thái riêng của training/checkpoint backup;
`workflow.json` mới là trạng thái toàn luồng gồm evaluation, final backup và Stop.
Nếu train/backup thất bại, workflow ghi lỗi và giữ Pod để có thể phục hồi.

## Đường dẫn artifact

| Artifact | Đường dẫn |
|---|---|
| Gói tái lập, config, GPU preflight | `prepared/yolov8-28cam-1min-v1/` trên HF |
| Smoke, không phải kết quả nghiên cứu | `runs/dstfgcn-knn4-seed42-v1-gpu-smoke/` trên HF |
| Recovery pointer mới nhất | `runs/dstfgcn-knn4-seed42-v1/latest.json` trên HF |
| Epoch recovery | `runs/dstfgcn-knn4-seed42-v1/checkpoints/epoch-XXXX/` trên HF |
| Final archive và test metrics | `runs/dstfgcn-knn4-seed42-v1/final/` trên HF |
| Trọng số train trên Pod | `/workspace/traffic_dstfgcn/runs/dstfgcn-knn4-seed42-v1/{best,last}.pt` |
| Log train | `/workspace/traffic_dstfgcn/backup/dstfgcn-knn4-seed42-v1/train.log`; bản cuối được đưa vào final archive |
| Workflow/backup/launch | `/workspace/traffic_dstfgcn/backup/dstfgcn-knn4-seed42-v1/` |
| Bản ghi triển khai local | `data/deploy/dstfgcn-runpod-20261214/` |

Final archive chứa source của operations, train log, validation history,
checkpoints, test metrics và `validation_graphs.npz`. Graph diagnostics là graph
shared block ở đầu layer đầu từ một validation input; không phải road graph.
Thứ tự camera và class order lấy từ dataset/config được pin trong run metadata.
Không có ảnh gốc, `.env`, token hoặc RunPod API key trong package/snapshots/archive.

## Xem tiến độ từ local

Chạy từ root `traffic-platform`:

```bash
python3 scripts/ops/dstfgcn_runpod.py status
python3 scripts/ops/dstfgcn_runpod.py fetch
```

Status dùng gateway khi cổng SSH trực tiếp không ổn định. Terminal echo/history
được tắt trước khi gửi payload; payload không đưa vào command argv. Fetch chỉ lấy
JSON/CSV/log theo danh sách thư mục cho phép, không đọc secret hoặc checkpoint
binary. Sau khi Pod Stop, đọc `latest.json`/final receipt trên HF để kiểm tra.

## Khôi phục

Tải prepared ZIP, giải nén, kiểm manifest. Đọc `latest.json`, tải snapshot theo
`checkpoint_revision` và kiểm SHA theo `snapshot.json`. Giữ best.pt, last.pt,
run metadata cùng config/source ban đầu. Train lại với
`--resume /path/to/last.pt --output /new/run` theo hướng dẫn chính.
Không thay config/source giữa run; epoch đang dở có thể được chạy lại.

Supervisor được điều chỉnh từ bộ STGCN/DCRNN/GraphWaveNet hiện có. Bảy test
operations đã qua: snapshot checkpoint thật, từ chối best/last không khớp,
chặn Stop sai Pod, log supervisor không làm bẩn output trainer, loại upload token khỏi environment trainer,
final archive giữ đủ trọng số/metrics/graphs và loại credentials, chặn final backup
trước khi test hoàn tất.
