# MTGNN — GPU handoff cho 28 camera

Hướng dẫn và các khác biệt so với paper: [MTGNN_28.md](../../docs/experiments/MTGNN_28.md).

Gói `artifacts/packages/mtgnn-28-gpu-ready.zip` có source, license MIT, dataset
time series, graph walking, hai cấu hình và manifest SHA-256. Chạy độc lập;
không cần YOLO, Spark, Kafka, PostgreSQL hay repo `traffic_inference`.
Không có ảnh gốc, token, `.env` hoặc checkpoint smoke trong gói.

## Môi trường

Dùng Python 3.12, PyTorch CUDA >=2.6 do GPU provider cung cấp. Trước khi train:

```bash
sha256sum -c mtgnn-28-gpu-ready.zip.sha256
unzip mtgnn-28-gpu-ready.zip -d mtgnn-28
cd mtgnn-28
python -m venv --system-site-packages .venv
source .venv/bin/activate
python -m pip install -r training/requirements-gpu.txt
python scripts/train_mtgnn.py verify-package
```

Virtualenv giữ torch CUDA sẵn có, không ghi vào Python hệ thống. Không chạy
`uv sync --extra forecast` trên GPU vì extra đó chọn torch CPU.
Đã kiểm tra CUDA batch32 trên RTX A4000; full train đang chạy.
Xem [MTGNN_RUNPOD.md](../../docs/experiments/MTGNN_RUNPOD.md) cho lượt GPU thực tế.

## Train và resume trên persistent volume

```bash
bash training/mtgnn/run_gpu.sh --backup-dir /persistent/mtgnn-backups

# Cùng config/epochs/seed/source; giữ best.pt và last.pt cạnh nhau:
bash training/mtgnn/run_gpu.sh \
  --resume data/training/mtgnn-28-seed42/last.pt \
  --backup-dir /persistent/mtgnn-backups

# Test chỉ được đánh giá sau full train/early stopping:
python scripts/train_mtgnn.py evaluate --device cuda \
  --run data/training/mtgnn-28-seed42
```

Đổi `/persistent` theo volume thực tế. Baseline chính học graph có hướng;
walking graph được lưu làm reference. Chạy biến thể fixed graph:

```bash
MTGNN_CONFIG=config/experiments/mtgnn-28-fixed.yaml \
  bash training/mtgnn/run_gpu.sh --output data/training/mtgnn-28-fixed-seed42
```

Script đo preflight batch32 trước train. Nếu không đủ VRAM, đổi cấu hình trước
khi bắt đầu run và đóng gói lại; dùng output mới, ghi nhận batch size trong báo cáo.
Không sửa source/config giữa run. Smoke `--smoke --device cpu` chỉ kiểm tra luồng,
không phải kết quả nghiên cứu và không được export production/score test.

## Chạy nền, HF backup và tự Stop Pod sau khi có GPU

Bộ supervised đã khởi chạy trên GPU; repo HF là `ericng17/traffic-mtgnn-28cam`.
Tạo repo model public để lưu artifact giống các lượt trước, đặt token write trong
file mode600 ngoài thư mục source/run. Không đưa token vào command argv.

```bash
python -m pip install -r training/mtgnn/requirements-backup.txt
python training/mtgnn/gpu_workflow.py \
  --repo ericng17/traffic-mtgnn-28cam \
  --token-file /secure/hf.token \
  --expected-pod YOUR_SUPPLIED_POD_ID --stop-after-backup
```

Workflow tự detach khỏi SSH: CUDA preflight → GPU smoke + xác minh HF backup →
lưu prepared source/data/config → full train dưới supervisor → frozen-best test →
final backup với `best.pt`, `last.pt`, logs, metrics và graph → xác minh → Stop
đúng Pod. Không terminate/delete Pod. Có lỗi train/backup thì giữ Pod để phục hồi.
Không có `--stop-after-backup` thì giữ GPU chạy sau khi hoàn tất.

Chọn fixed graph bằng cả `--config config/experiments/mtgnn-28-fixed.yaml` và
`--run-name mtgnn-fixed-seed42-v1`. Không dùng chung output/run name giữa hai chế độ.

Theo dõi `backup/RUN_NAME/{workflow,supervisor}.json` và `backup/RUN_NAME/train.log`.
Supervisor ghi log ngoài output trainer, tránh lỗi output không rỗng đã gặp ở
lượt DSTFGCN. Recovery pointer là `runs/RUN_NAME/latest.json` trên HF;
final artifact nằm trong `runs/RUN_NAME/final/`, có weights tải riêng và archive.
