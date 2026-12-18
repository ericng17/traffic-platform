# Backup operational mã hóa lên HF Bucket public

Cập nhật 18/12: [disk 50 GiB, backup mới, retention và coverage](LAKE_GAPS_RUNBOOK.md).

Cập nhật vận hành 2026-12-14: [dung lượng, retry bundle và preflight](LAKE_OPERATIONS_RUNBOOK.md).
Cập nhật 2026-12-17: [cache có giới hạn, preflight theo source và Spark restore drill](LAKE_COMPLETION_RUNBOOK.md).
Lượt retry một bundle sealed kết thúc sau COMMITTED, không capture thêm snapshot trong cùng lượt.

Bucket riêng: `hf://buckets/ericng17/traffic-platform-backups`.
Bucket chỉ chứa `*.tar.gz.age` và descriptor JSON tối thiểu (ID, kích thước, checksum ciphertext,
fingerprint recipient). Danh sách file, PostgreSQL globals/password hashes, `.env`, HF tokens,
checkpoints, metadata và row counts đều nằm **bên trong ciphertext**.

## Khóa và tools

`config/backup-tools.json` pin age v1.4.0 Linux amd64 và SHA256 của release chính thức.
Không đổi format bằng thuật toán tự viết. Cài binary và tạo khóa **trên máy người vận hành**:

```bash
python3 scripts/install_backup_tools.py
uv run --frozen python -m traffic_platform.backup_cli keygen \
  --directory .secrets/backup-age --age-keygen .tools/age-v1.4.0/age/age-keygen
```

`identity.txt` là khóa giải mã, mode 600, không đưa lên VPS/Git/HF. Giữ thêm trên ổ cứng/offline
hoặc password manager có file attachment. Mất tất cả bản khóa thì không giải mã được backup.
VPS chỉ nhận `recipients.txt`; recipient phải là native age public key. Public key không giải mã
được dữ liệu. Bộ đóng gói từ chối file identity age nếu vô tình chọn vào snapshot.

Tạo bucket public bằng HF CLI/SDK; upload token lưu riêng `.secrets/hf-backup.env` quyền 600,
chỉ có `HF_TOKEN`. Ưu tiên token giới hạn bucket backup khi có. Không ghi token vào config JSON.
Private quota không được tăng khi tạo bucket public; public storage vẫn chịu chính sách/quota HF.

## Cấu trúc và tính nhất quán

`config/backup-hf.json` là cấu hình host. Helper image build bằng `infra/Dockerfile.backup`,
kế thừa core image đã pin dependencies; host chỉ cần Python stdlib, Docker và binary age.

Một lượt `run`:

1. Khóa job, kiểm recipients/binary/token/bucket; retry ciphertext sealed còn pending.
2. Ghi lại các container/unit/timer đang chạy. Dừng lake timer, chờ job lake hiện có kết thúc.
3. Dừng local writers/crawler, ghi Kafka end offsets rồi dừng Kafka. PostgreSQL vẫn chạy.
4. Helper giữ SHARE locks trên tất cả public tables để chặn external DB writers trong lúc capture.
5. Dump toàn bộ DB `pg_dump -Fc` và globals; kiểm `pg_restore --list`. Capture Spark checkpoints,
   lake pointers, pending staging objects/local inputs, cấu hình/source/artifacts và Kafka data lạnh.
   Crawler spool được lấy nếu có trên cùng host/volume. Không sao chép toàn bộ cache/ảnh HF về VPS.
6. Giải phóng DB fence; khởi động lại đúng các container/unit/timer đã chạy, kể cả khi lỗi capture.
7. Tar/gzip stream vào age, tạo ciphertext và xóa snapshot plaintext tạm sau seal.
8. Upload ciphertext bằng immutable key, download/readback SHA256. Descriptor COMMITTED được upload
   sau cùng và cũng readback. Lỗi upload giữ ciphertext để retry, không cần pause/capture lại.

Đây là **cold operational backup**: có khoảng dừng service/capture mỗi lần chụp snapshot.
Lượt camera bị lỡ phải xuất hiện trong coverage. Crawler ở máy khác cần backup/coordinated stop riêng;
backup VPS này không bao phủ spool chưa upload trên một host khác. Không đồng thời deploy/migrate
trong lúc backup. Helper fence chỉ đọc/khóa DB, không thay đổi working data.

## Cài trên VPS và chạy

Đặt public recipients ở `/etc/traffic-backup/recipients.txt`, binary age ở
`/usr/local/lib/traffic-backup/age`; giữ private key ngoài VPS. Build helper:

```bash
docker build -f infra/Dockerfile.backup -t traffic-platform-backup:0.1.0 .
```

Cài `infra/systemd/traffic-backup.service` và `.timer`, chạy daemon-reload. Chạy một lượt trước:

```bash
systemctl start traffic-backup.service
systemctl status traffic-backup.service
journalctl -u traffic-backup.service --no-pager -n 30
```

`scripts/backup.sh` cũng gọi cùng job; cần `HF_TOKEN` trong environment trước khi chạy trực tiếp.
Lịch đề xuất: `03:30 Asia/Ho_Chi_Minh`, randomized 5 phút, Persistent. Chỉ enable timer sau
nghiệm thu khóa/restore. Backup daily có thể mất khoảng một ngày thay đổi nếu hỏng VPS;
không tuyên bố RPO=0. Nếu cần PITR phải triển khai base backup/WAL riêng.

Workdir `/var/lib/traffic-backup` quyền 700. `latest.json` chứa receipt cần giữ ngoài VPS để pin
descriptor SHA256. `sealed-*` chỉ giữ ciphertext/descriptor/receipt. Local cleanup giữ một bản
COMMITTED; không xóa pending. Backup chưa COMMITTED không được tính là một bản ngoài VPS hợp lệ.
Không bật remote delete/prune tự động trong bản đầu; cần chốt retention HF theo quota và giữ
các recovery roots đã nghiệm thu. Không dùng `sync --delete` lên bucket backup.

## Download và restore vào môi trường trống

Giữ receipt và khóa trên máy operator. Có thể download ciphertext công khai; giải mã cần identity:

```bash
uv run --frozen python -m traffic_platform.backup_cli fetch \
  --bucket hf://buckets/ericng17/traffic-platform-backups \
  --receipt /path/to/receipt.json --bundle /path/to/new-download
uv run --frozen python -m traffic_platform.backup_cli extract \
  --bundle /path/to/new-download --output /path/to/new-restored \
  --identity .secrets/backup-age/identity.txt --age .tools/age-v1.4.0/age/age
```

Fetch kiểm checksum descriptor/ciphertext theo receipt. Extract xác minh age authentication,
manifest, checksum/kích thước mọi file; chặn path traversal, duplicate members, symlinks và archive
vượt giới hạn. Output phải là thư mục mới, không overwrite live. File secrets được bảo vệ bởi
thư mục restore private; cần khôi phục owner/permissions phù hợp khi copy vào Docker volumes.
Đặt dữ liệu giải mã trong `data/recovery` hoặc thư mục private ngoài repo; không đặt dưới
`data/validation` vì CI có thể upload validation artifacts. Chỉ reports không chứa secrets vào validation.

Trong PostgreSQL **17 cùng hoặc mới hơn minor gốc**, khởi tạo cluster test riêng; phục hồi
`postgres/globals.sql` rồi `postgres/database.dump` bằng `pg_restore --exit-on-error`. Không chạy
globals/restore trên cluster production hoặc DB chứa dữ liệu. Role admin ban đầu của cluster test
phải khác các role trong globals dump để tránh conflict CREATE ROLE.

Đối soát table counts/schema/lake heads và API với snapshot đã giải mã:

```bash
BACKUP_RESTORE_DATABASE_URL=postgresql://.../traffic_restore_test \
  uv run --frozen python -m traffic_platform.backup_verify \
  --directory /path/to/new-restored --output /path/to/restore-proof.json
```

Sau đó kiểm Kafka: dùng bản copy `kafka-data` trong broker cô lập cùng version/cluster ID,
chown data cho UID broker, kiểm topics/end offsets so với `snapshot.json`. Restore Kafka data và
Spark checkpoint từ **cùng backup**; checkpoint cũ không được dùng với broker rỗng/topic IDs khác.
Khôi phục project/config/artifacts và platform-data, chỉnh mount/network của môi trường test;
chỉ resume writers khi DB/broker/API/lineage đã đạt. Tải cold objects đã COMMITTED từ HF theo
catalog, không coi cache local là nguồn chuẩn.

HF là bản ngoài VPS nhưng vẫn cùng nhà cung cấp/tài khoản với lake. Nên giữ thêm receipt,
khóa và một ciphertext đã nghiệm thu trên thiết bị người vận hành để giảm phụ thuộc tài khoản HF.
