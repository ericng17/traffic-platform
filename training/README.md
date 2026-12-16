# GPU handoff — DSTFGCN / 28 camera

Hướng dẫn đầy đủ: [DSTFGCN_28.md](../docs/experiments/DSTFGCN_28.md).

Gói `artifacts/packages/dstfgcn-28-gpu-ready.zip` chứa model, trainer độc lập,
dataset time series, graph, cấu hình và manifest SHA-256. Không cần Kafka, Spark,
PostgreSQL, YOLO hay repo cũ trên máy train. Không có ảnh, token hoặc `.env`.

Giải nén vào ổ đĩa persistent; dùng Python 3.12 và môi trường PyTorch CUDA >=2.6
do nhà cung cấp GPU cài sẵn. Phiên bản đã kiểm tra trên CPU: torch 2.6.0.
Chưa kiểm chứng CUDA/VRAM; preflight sẽ đo trước khi train. Không chạy `uv sync
--extra forecast` trên GPU vì extra này chọn torch CPU.

```bash
sha256sum -c dstfgcn-28-gpu-ready.zip.sha256
unzip dstfgcn-28-gpu-ready.zip -d dstfgcn-28
cd dstfgcn-28
python -m pip install -r training/requirements-gpu.txt
python scripts/train_dstfgcn.py verify-package
bash training/run_dstfgcn_gpu.sh --backup-dir /persistent/dstfgcn-backups
```

`/persistent` là ví dụ: đổi thành volume thực tế của GPU. Nếu thư mục chạy đã nằm
trên persistent volume thì backup là tùy chọn. Wrapper chạy preflight batch 32 rồi
train; không tự thuê/dừng GPU. Train không tự đánh giá test.

```bash
# Resume cùng config, seed, epochs, code; giữ cả best.pt và last.pt.
bash training/run_dstfgcn_gpu.sh \
  --resume data/training/dstfgcn-28-seed42/last.pt \
  --backup-dir /persistent/dstfgcn-backups

# Sau khi full train kết thúc hoặc early stopping:
python scripts/train_dstfgcn.py evaluate --device cuda \
  --run data/training/dstfgcn-28-seed42
```

Nếu GPU hết VRAM ở preflight: sửa `batch_size` trong YAML trước khi bắt đầu run,
chạy lại preflight và dùng thư mục output mới. Không sửa config/code giữa một run.
CPU smoke, checkpoint và validation của smoke chỉ kiểm chứng luồng kỹ thuật;
không dùng làm kết quả thực nghiệm khóa luận.
