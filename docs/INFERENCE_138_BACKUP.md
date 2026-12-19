# Backup trực tiếp từ hai GPU lên HF

Cập nhật **19/12/2026**, chỉ áp dụng job inference 138 camera. Không thay đổi
pipeline live 28 hoặc các tiến trình YOLO đang chạy.

## Đích lưu và chu kỳ

- Bucket public hiện có: `hf://buckets/ericng17/traffic-platform-backups`.
- Namespace riêng: `inference138/v1/shard-00/` và `inference138/v1/shard-01/`.
- Payload được mã hóa **age** trước khi rời pod. Public chỉ có ciphertext,
  descriptor và receipt tối thiểu; không có checkpoint/counts plaintext.
- Người vận hành đã chọn **mỗi giờ**, `interval_seconds=3600`, tính giữa các
  thời điểm bắt đầu cycle. Không chạy chồng; khi lỗi, retry snapshot đang dở
  trước khi chụp snapshot tiếp theo.
- Hai supervisor chạy độc lập trong tmux `traffic138-hf-backup0/1`; không cần
  máy cá nhân hoạt động. Dashboard local chỉ lấy metadata trạng thái.

HF Dataset riêng tư `ericng17/traffic-yolov8-138cam-inference` đã hết quota
private. Các snapshot cũ tại đó được giữ nguyên; visibility của repository
không bị thay đổi. Snapshot backup mới nhất ở **Bucket mã hóa**, không phải
mọi counts mới đều đã được publish plaintext vào Dataset cũ.

## Một cycle thực hiện những gì?

1. Lấy lease riêng của backup, kiểm tài khoản/đích và dự phòng disk.
2. Chụp SQLite bằng backup API một bước trên nguồn WAL read-only. Không dừng
   inference, không lấy worker lease và không sửa database nguồn.
3. Lấy parts từ outputs table của **checkpoint đã chụp**, không glob folder.
   Kiểm SHA từng part và hard-link các file immutable vào stage riêng.
4. Tạo selection/status từ checkpoint; thêm detector runtime, code/config/ROI,
   source manifest, driver prefetch và weights reference đã pin.
5. Kiểm SQLite integrity, identities và checksums. Tar/gzip được pipe trực tiếp
   vào age; không tạo thêm một tar plaintext toàn bộ snapshot.
6. Upload ciphertext, tải lại kiểm SHA/size; công bố descriptor và kiểm lại.
7. Ghi discovery pointer `latest.json`, readback nó rồi mới ghi last-success.
8. Dọn **stage, ciphertext và readback cache của backup**. Không xóa counts,
   checkpoint, cache ảnh hoặc snapshots rollback của inference.

Nếu chết giữa chừng, stage/sealed cố định được giữ để resume; không tạo vô hạn
temporary directories. Upload mất response được retry cùng ciphertext/key.
Sai checksum không được tạo success receipt. Supervisor timeout 1.800 giây
chỉ dừng subprocess backup mà chính nó tạo, không signal worker inference.

Disk guard trước capture yêu cầu khoảng `2 × checkpoint size + 2 GiB`; seal
còn kiểm tổng source bytes, metadata overhead và dự phòng. Readback kiểm thêm
free disk cho ciphertext và dự phòng 2 GiB. Các guards là giới hạn fail-safe,
không phải bảo đảm mọi mức tăng trưởng đều vừa disk.

## Bố trí trên mỗi pod

```text
/workspace/traffic-platform-138/incoming/
    hf_direct_backup_138.py       # standalone publisher + supervisor
    backup_bundle_138.py          # cùng crypto/restore format của backup platform

/root/.config/traffic138-backup/  # root-only
    hf-token                     # token ghi HF, không đưa vào env inference
    recipients.txt               # CHỈ public recipient
    age                          # binary đã kiểm checksum
    shard-00.json hoặc shard-01.json

/workspace/traffic-138-results/.hf-backup/shard-XX/
    supervisor.json              # PID, heartbeat, lịch cycle
    status.json                  # capture/encrypt/upload/readback/error/idle
    last-success.json            # receipt đầy đủ gần nhất
    stage/ sealed/ bucket-readback/ native-cache/  # pending, có giới hạn
```

Không có private age identity trên pod. Public recipient triển khai đã được
đối chiếu với identity người vận hành bằng `age-keygen -y` trên máy operator;
chỉ fingerprint được ghi trong bằng chứng.

## Kiểm tra trạng thái

Trên máy operator có SSH key/known_hosts đã cấu hình:

```bash
.venv/bin/python scripts/inference/deploy_hf_backup_138.py status
```

Lệnh chỉ trả metadata/PIDs/counters; không fetch checkpoint hoặc Parquet về
máy operator. Không dùng lại `runpod_138_ops.py mirror` hay bật service mirror
local `traffic138-backup.service`.

Dashboard: **http://127.0.0.1:8791**. Nó đọc heartbeat/PID của supervisor,
phase của cycle và last-success trên pod. Có hai mốc riêng:

- **Snapshot dữ liệu tại:** cutoff của dữ liệu được chụp.
- **Đã xác minh checksum:** lúc upload/readback hoàn tất.

Hai mốc có thể cách nhau đáng kể khi resume một snapshot pending. Dòng “kết
quả mới chưa có backup kiểm chứng” là chênh lệch với output GPU hiện tại; không
được bỏ dòng đó chỉ để làm UI xanh. Snapshot từ lượt trước vẫn hợp lệ nếu lượt
mới đang chụp hoặc retry.

Sau khi cả hai shard có receipt mã hóa đúng scope và supervisor heartbeat
hợp lệ, dashboard mới xác nhận backup đang chạy. Lỗi, thiếu kết nối hoặc receipt
khác shard/bucket không được biến thành success.

## Tìm receipt trên HF khi pod không còn

Discovery pointers:

```text
hf://buckets/ericng17/traffic-platform-backups/inference138/v1/shard-00/latest.json
hf://buckets/ericng17/traffic-platform-backups/inference138/v1/shard-01/latest.json
```

Pointer chứa descriptor key/hash và ciphertext hash/size. Descriptor được lưu
bất biến theo hash; payload tương ứng cũng có checksum trong object key. Chỉ
`latest.json` là pointer mutable, có một backup owner cho mỗi shard.

## Khôi phục

Chạy trên **máy recovery được cấp đủ disk và quyền đọc khóa**, không tự tạo
mirror trở lại máy cá nhân. Không tạo worker thứ hai cùng shard khi worker cũ
vẫn còn chạy.

1. Tải `latest.json` hoặc chọn receipt bất biến của snapshot cần khôi phục.
   Có thể dùng HF SDK; file này chỉ là metadata nhỏ.
2. Fetch descriptor và ciphertext, kiểm checksum:

```bash
traffic-platform backup fetch \
  --bucket hf://buckets/ericng17/traffic-platform-backups \
  --receipt /RECOVERY/receipt-shard-00.json \
  --bundle /RECOVERY/encrypted-shard-00
```

3. Giải mã và kiểm mọi member/size/hash vào **thư mục mới**:

```bash
traffic-platform backup extract \
  --bundle /RECOVERY/encrypted-shard-00 \
  --identity /SECURE/identity.txt \
  --age /PATH/TO/age \
  --output /RECOVERY/restored-shard-00
```

`/SECURE/identity.txt` là khóa riêng do operator giữ. Không upload file này lên
Bucket public; không xóa nó khi clean máy trước khi có bản lưu khóa an toàn.

4. Đối chiếu `snapshot-manifest.json`, `committed_outputs.json` và outputs table;
   chạy SQLite quick_check. Giữ cả checkpoint vì nó còn chứa kết quả chưa export.
5. Khôi phục source archive/config/approved ROI và đúng weights theo reference
   đã pin; kiểm hash từng file trong source manifest.
6. Khôi phục đúng workdir/shard và driver theo
   [INFERENCE_138_RUNBOOK.md](INFERENCE_138_RUNBOOK.md). Không reset identity hoặc
   sửa detector ID để bỏ qua mismatch. Job mới phải được cấp secret riêng trước
   khi bật backup lại; secret không nằm trong source archive.

Tests đã thực sự seal → publish/readback → fetch → decrypt/extract → mở SQLite
và kiểm counts trên fixture riêng. Production đã kiểm nguồn SQLite/parts,
readback ciphertext/descriptor/head và đối chiếu public recipient với khóa
operator. **Chưa có diễn tập thay pod toàn bộ bằng payload production trong
đợt này.** Không gọi fixture restore là production disaster-recovery drill.

## Dung lượng và các giới hạn còn lại

Hai payload đầu khoảng **1,56 GiB/cặp**. Với mỗi giờ, kích thước hiện tại tương
đương khoảng 38 GiB/ngày nếu chạy đủ 24 cặp; payload sẽ thay đổi theo dataset.
Đây là full snapshots đã nén/mã hóa, không phải incremental database backup.

Đã giới hạn và dọn cache/staging trên pod; **chưa tự xóa snapshots trên HF**.
Cần theo dõi dung lượng cloud và chốt chính sách giữ version phù hợp. Mỗi bản
hiện tại giữ toàn bộ dữ liệu đến cutoff, không có nghĩa storage cloud vô hạn.

Tmux giữ supervisor qua các lần mất kết nối SSH hoặc tắt laptop. Nó không tự
bảo đảm sống qua reboot/recreate pod. Đường `/workspace` ở hai pod đã đo nằm
trên root overlay; phải backup mới nhất và chốt dữ liệu cần giữ trước khi stop/
terminate. Inference tiếp tục sinh dữ liệu sau cutoff sẽ thuộc snapshot sau.

## Code và bằng chứng

- [inference_backup.py](../src/traffic_platform/inference_backup.py)
- [deployer](../scripts/inference/deploy_hf_backup_138.py)
- [tests backup](../tests/test_inference_backup.py),
  [tests dashboard](../tests/test_inference_backup_dashboard.py)
- [bằng chứng vận hành](../data/validation/hf-direct-backup-20261219/REPORT.md)

Không đổi visibility của private Dataset, không xóa dữ liệu HF cũ, không khởi
động lại YOLO và không chuyển bytes counts/checkpoint qua máy cá nhân.
