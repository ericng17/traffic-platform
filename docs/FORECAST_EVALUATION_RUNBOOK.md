# Đánh giá forecast 28 camera

Phạm vi: checkpoint STGCN, DCRNN và Graph WaveNet đã train; graph 28 camera. Không train lại, không dùng GPU, không đụng luồng 138 camera. Kết quả đo ngày 20/12/2026 nằm ở `data/validation/forecast-assessment-20261220/REPORT.md`; bản tóm tắt kiểm chứng ở `docs/baselines/forecast-assessment-20261220.json`.

## Độ chính xác

```bash
.venv/bin/python -m traffic_platform.forecast_evaluation \
  --dataset artifacts/datasets/yolov8-28cam-1min-v1 \
  --bundles artifacts/live-28-20261220 \
  --artifact-manifest config/artifacts-28.json \
  --output data/validation/forecast-assessment-20261220 \
  --batch-size 8 --threads 2
```

Trước khi chấm, kiểm tra checksum/fingerprint dataset, train scaler, class/node order, checkpoint full và từng tensor model trong deployment bundle. Evaluation gọi model trực tiếp trên input test nhân quả; không dùng trạng thái bootstrap live trong tương lai để dự đoán ngược tập test.

Test split `[33702,39650)`, history/horizon 60/60. Nhãn tương lai nằm trọn trong test; past history có thể dùng phần đã xảy ra ở validation. Chấm mọi cửa sổ có ít nhất một nhãn tương lai đủ chất lượng; không lọc cửa sổ vì model dự đoán kém. Missing/imputed labels không được chấm. Nhãn 0 thật được giữ. MAE/RMSE/WAPE tính cả 0; MAPE chỉ nhãn dương và ghi mẫu số. Counts là mean số xe hiện diện trong ROI từ YOLO, không phải nhãn thủ công hay lưu lượng xe đi qua.

Kết quả có 60 horizon, từng class, tổng bốn class và từng camera; headline 15/30/60 phút. Persistence lấy input cuối đã repair nhân quả; seasonal dùng profile train đã đóng băng. Cùng origin và mask cho mọi phương pháp. Không chọn checkpoint/tune bằng test, không dùng cửa sổ chồng lấn như các mẫu độc lập để tính confidence interval ngây thơ.

## Benchmark VPS và online audit

```bash
python3 scripts/ops/run_forecast_assessment.py \
  --output data/validation/forecast-assessment-20261220
```

Script hỏi mật khẩu SSH qua `getpass`, dùng host key đã biết. Không in token/password. Trước khi chạy, VPS phải có ít nhất 550 MiB RAM khả dụng và 1 GiB đĩa trống. Script dùng image forecast đang deploy, giới hạn 1 CPU/640 MiB/128 PID, không cấp device GPU. Chạy các bước tuần tự:

1. Snapshot production **read only, repeatable read**: forecast bất biến và nhãn minute đủ điều kiện, chỉ nguồn detector của bundle 28 camera, tối đa sáu giờ. Chỉ chấm target đã tới hạn; tách forecast phát hành trước/sau target. Giữ missing labels và deadline denominator riêng.
2. Mỗi bundle: checksum validation/load riêng; prediction đầu tiên riêng; 10 warmup; 100 lần `Bundle.predict` trên graph 28 node × 60 horizon, batch 1, một thread CPU. Đầu vào là bootstrap đã checksummed, không phải tensor ngẫu nhiên.
3. Replay service: snapshot minute rows thật, tạo database tên ngẫu nhiên `forecast_bench_<24 hex>_test` do chính lần chạy sở hữu. Dùng đúng `forecast.run_once`, input archive và PostgreSQL thật. Sáu origin đầu là cold + warmup; 50 origin tiếp theo/model phải tạo forecast mới. Đo ngoài context transaction để bao gồm commit. Database test được xóa trong `finally`; xác nhận `owned_test_database_removed=true`. Không reset state/consumer group hoặc ghi vào database production.
4. API loopback: GET có auth, một camera/h15 và toàn graph/h60; concurrency 1/4/8; 120 mẫu/kịch bản, offered rate tối đa 20 RPS. API chỉ đọc forecast đã lưu.

Host log mỗi khoảng 5–7 giây: load, RAM/đĩa, Docker CPU/RAM. Toàn bộ production tiếp tục chạy, nên đây là đo trong tải nền thực tế, không phải benchmark máy trống hoặc đo throughput tối đa. `service-source-snapshot.jsonl.gz` và `live-evaluation-snapshot.jsonl.gz` chỉ ở VPS; kết quả nhỏ được tải về thư mục `vps/` local.

Đọc `origin_to_issued_seconds` và lead thực tế `origin + horizon*60 - issued_at` cùng accuracy. `issued_at` là thời điểm bắt đầu transaction, có thể sớm hơn commit; `minute_features.updated_at` là revision mới nhất, không phải lần publish đầu. Không lấy HTTP latency làm inference latency hoặc làm độ tươi dữ liệu.

## API public

```bash
.venv/bin/python scripts/ops/benchmark_forecast_api.py \
  --base https://hcmtraffic.duckdns.org \
  --output data/validation/forecast-assessment-20261220
```

Đo từ máy operator, xác minh TLS, HTTP/1.1 keepalive; concurrency 1/4, tối đa 10 offered RPS, 120 mẫu/kịch bản. Token được lấy qua SSH và chỉ giữ trong bộ nhớ. Không chạy benchmark này đồng thời với bài tải khác nếu muốn so sánh các lần đo có cùng điều kiện.

Raw CSV giữ HTTP latency, thời gian chờ client, `end_to_end_ms`, status, payload bytes và lỗi. Nếu completed RPS thấp hơn offered RPS, client queue sẽ tăng; request cuối cùng trả 200 không có nghĩa tải đó đáp ứng latency SLO. P99 với 50 hoặc 120 mẫu chỉ là phân vị thực nghiệm, chưa đủ để cam kết tail latency dài hạn.

## Báo cáo, biểu đồ, kiểm thử và lưu cloud

Renderer dùng Matplotlib 3.10.1 ở môi trường riêng, không thay môi trường forecast. Lưu phiên bản dependency plotting trong `plotting-environment.txt`.

```bash
uv --cache-dir /tmp/traffic-forecast-uv-cache pip install \
  --python .venv/bin/python --target /tmp/traffic-forecast-plots matplotlib==3.10.1
PYTHONPATH=/tmp/traffic-forecast-plots MPLCONFIGDIR=/tmp/traffic-forecast-mpl \
  .venv/bin/python scripts/ops/render_forecast_assessment.py \
  --output data/validation/forecast-assessment-20261220
.venv/bin/pytest -q tests/test_forecast_evaluation.py tests/test_forecast_benchmark.py tests/test_preprocessing.py
```

Biểu đồ PNG/SVG/PDF; CSV toàn bộ metric và raw latency; JSON có input/model/source hashes, runtime, mask coverage và snapshot timestamp. Không tải tensor dự báo lịch sử dung lượng lớn về máy cá nhân.

```bash
python3 scripts/ops/publish_forecast_assessment.py \
  --output data/validation/forecast-assessment-20261220
```

Publish gom báo cáo local nhỏ, snapshots và input archives đã tạo trên VPS, exact source đã chạy, bundle manifests và cấu hình dataset. Dùng recipients age và quy trình upload/checksum readback sẵn có. HF public bucket `ericng17/traffic-platform-backups` chỉ nhận ciphertext và receipt; không upload raw live labels ra public. Đây là backup artifact nhỏ, **không chạy full operational backup hoặc tạm dừng production**. Chỉ coi sao lưu hoàn tất khi `cloud-receipt.json` có `state=COMMITTED`.

Để phục hồi, dùng `backup fetch`/`backup restore` hiện có và age identity giữ ngoài VPS theo `docs/BACKUP_RUNBOOK.md`; verify receipt/checksum trước khi giải mã. Snapshot SQL của service ở dạng JSONL gzip giữ đúng counts, eligibility, revision và updated_at. Dùng bản source/manifest đã lưu cùng snapshot khi tái lập; không thay bằng revision dữ liệu hoặc code mới mà vẫn coi là cùng phép đo.
