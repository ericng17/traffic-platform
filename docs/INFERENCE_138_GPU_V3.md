# Cấp ảnh cho GPU: adaptive bulk + hai lượt tải trước

Triển khai trên hai RTX 2000 Ada ngày 18/12/2026 (Asia/Ho_Chi_Minh).

## Thay đổi

Driver v3 gom cả các lần tải bổ sung sau khi scanner thay đổi thứ tự pending
thành lô tối đa 128 ảnh, thay vì chỉ tải những ảnh thiếu của batch GPU 16.
Có hai reader speculative riêng biệt và hai thread tải, mỗi reader có thư mục
cache riêng để tránh đụng file/lease. Giữ lại các ảnh pending sớm hơn khi cần
giới hạn cache. Ready cache tối đa 256 ảnh; tối đa hai batch đang tải. Tổng
bộ đệm có giới hạn theo số ảnh: ready + kết quả tương lai có thể tới 512 ảnh,
cộng batch đang infer và các tham chiếu tạm trong lúc chuyển giao. Không phải
cam kết một mức MiB cố định vì kích thước ảnh khác nhau.

Nếu object phụ trong một lô bulk bị lỗi, driver thử lại riêng phần được demand,
để một object speculative không làm tiêu hao retry hoặc tạo error row cho
các ảnh hợp lệ khác. Chỉ thread chính gọi detector và commit kết quả.

Giữ nguyên weights, ROI, kích thước ảnh, thresholds, FP32, batch GPU 16, Xet
hash/checksum, thứ tự pending gốc và retry/commit/export của runner. Không sửa
source runner gốc hoặc reset checkpoint. Job/detector/runtime ID được kiểm
như cũ. SHA driver v3: `9201b8aa0eb34d543a1acff67ece475a1aec97e546aa3c083a9bfdf62bc42fcf`.

## Đo và nghiệm thu

Đối chiếu 256 ảnh mỗi GPU: SHA ảnh, pixel decode, cả bốn count và saturation
khớp luồng reader gốc. Dùng ledger tạm riêng, không ghi vào checkpoint sản xuất.
21 kiểm thử CPU đạt, bao gồm late arrivals, exactly-once commit, retry khi
speculative fail, lỗi object phụ, stop/resume, disjoint plans và giới hạn cache.

Trước rollout, đo hai shard trong khoảng hai phút mỗi shard. Sau đó đổi shard 0,
đo canary trong khi shard 1 giữ driver cũ làm đối chiếu. Sau khi có cải thiện,
đổi shard 1 và đo lại cả hai. Các cửa sổ không phải phép thử ngẫu nhiên có kiểm
soát; arrival và đường truyền HF vẫn thay đổi. Không dùng benchmark ledger tạm
để thay cho throughput sản xuất.

| Shard | Trước (ảnh/s) | Sau (ảnh/s) | GPU util trước (mẫu %) | GPU util sau (mẫu %) |
|---|---:|---:|---:|---:|
| 0 | 8.66 | 21.32 | 3.23 | 7.55 |
| 1 | 10.13 | 18.65 | 5.78 | 7.95 |

Canary shard 0: 21.85 ảnh/s; shard 1 giữ bản cũ cùng
giai đoạn: 6.40 ảnh/s. Tổng trước/sau trong các
cửa sổ đo: 18.79 → 39.97 ảnh/s.
Đây là quan sát ngắn, chưa chứng minh throughput dài hạn hoặc ETA cho cả bucket.
GPU utilization lấy mẫu ba giây/lần; ảnh chụp RunPod có thể đúng lúc GPU chờ I/O.

Bằng chứng trong `data/validation/inference-138-gpu-v3-20261218/`: before, canary,
control, after, parity, rollout và `summary.json`.

## Vận hành và rollback

File worker trên pod: `/workspace/traffic-platform-138/incoming/bucket_prefetch_v3.py`,
`watch --config config/inference-138.json --shard-index N
--workdir /workspace/traffic-138-results --transport-batch 128 --download-workers 2`.
Session vẫn `traffic138-shardN`; Dashboard và backup controller dùng endpoint cũ.
`execution-driver.json` ghi rõ phiên bản, tham số và SHA, còn `performance.json`
cập nhật sau khoảng 30 giây khi batch trả về.

```bash
python3 scripts/inference/gpu_prefetch_ops.py live --shard 0
python3 scripts/inference/gpu_prefetch_ops.py live --shard 1
python3 scripts/inference/gpu_prefetch_ops.py sample --shard 0 --label followup --seconds 120
python3 scripts/inference/gpu_prefetch_ops.py rollback --shard 0
```

Helper rollback dừng mềm đúng owner, chờ lease/tmux giải phóng, sao lưu SQLite
rồi chạy lại driver v2 đã giữ riêng. Không force kill hoặc chạy hai owner.
Các file `before-v3-rollout.sqlite` trên pod là điểm khôi phục bổ sung; không
thay thế backup off-pod. Driver v2 và source archive gốc vẫn được giữ nguyên.

GPU có thể tiếp tục chờ dữ liệu từ HF. Thay đổi này giảm tải lẻ và tăng chồng
lấp truyền ảnh; không cam kết GPU luôn đạt 100%. Luồng sao lưu counts/checkpoint
vẫn do controller hiện có quản lý; timeout đọc lại HF là vấn đề riêng.
