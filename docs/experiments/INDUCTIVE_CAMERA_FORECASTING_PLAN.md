# Kế hoạch nghiên cứu dự báo cho camera chưa tham gia training

> **Cập nhật phạm vi 2026-12-17:** mục tiêu chính hiện là chuyển giữa hai mạng
> độc lập **28 nguồn → 138 đích**, không yêu cầu camera nguồn xuất hiện lúc infer.
> Dùng [protocol chuyển mạng](CROSS_NETWORK_28_TO_138_BENCHMARK.md) và
> [cấu hình mới](../../config/experiments/cross-network-28-to-138.yaml) cho scope
> này. Phần split 20→28 bên dưới là thiết kế cũ/tham khảo, không phải final test
> của nghiên cứu chuyển mạng.


Ngày lập: **2026-12-15**. Repository chính: **`traffic-platform/`**.

Bản chi tiết bổ sung: [Encoder, graph learner và biến thể LLM](ENCODER_GRAPH_LEARNER_PLAN.md).
Khi triển khai scope này, dùng kiến trúc và ngân sách thực nghiệm trong bản chi tiết;
node/time split và mục tiêu 20→28 của plan tổng vẫn áp dụng.

**Trạng thái: kế hoạch trước triển khai.** Tài liệu này chốt bài toán, thiết kế mô hình,
protocol đánh giá và các sản phẩm cần làm; chưa xác nhận có code, checkpoint hoặc
kết quả thực nghiệm cho mô hình đề xuất.

## 1. Mục tiêu nghiên cứu

Xây dựng một mô hình dùng chung cho các camera, có thể tiếp nhận camera mới và
dự báo bằng cùng trọng số đã học, phục vụ hướng mở rộng từ 28 lên 144 camera.

Tên hướng nghiên cứu trong báo cáo:

> **Dự báo giao thông trên mạng camera mở rộng bằng mô hình đồ thị có khả năng
> tổng quát hóa đến camera chưa tham gia huấn luyện.**

Tên làm việc trong code: **`InductiveTrafficNet`**. Đây là tên để quản lý thí nghiệm,
chưa phải tuyên bố một thuật toán mới đã được chứng minh.

Ba câu hỏi cần trả lời:

1. Khi trọng số chỉ được fit trên một nhóm camera, mô hình có dự báo tốt trên
   camera khác bằng lịch sử gần nhất của camera đó không?
2. Graph learner dùng chung có giúp camera mới tốt hơn một mô hình temporal dùng
   chung và một mô hình graph với trọng số cạnh cố định không?
3. Cùng checkpoint có chạy được với số camera khác nhau, và chi phí inference
   thay đổi ra sao khi chuyển từ 20/28 sang 144 camera?

## 2. Định nghĩa chính xác bài toán

**Camera mới vẫn có dữ liệu đầu vào gần nhất.** Tại thời điểm dự báo `t`, mỗi camera
cung cấp chuỗi 60 điểm một phút. Mô hình trả về 60 điểm một phút tiếp theo cho
4 nhóm xe: `count_2wheel`, `count_bus`, `count_car`, `count_truck`.

```text
Input:  X[t-59:t], shape [batch, 60, N, 4]
Output: Y[t+1:t+60], shape [batch, 60, N, 4]
```

`N` được xác định lúc chạy. Camera mới không có embedding được học riêng và
không cần cập nhật trọng số để xuất dự báo. “Zero-shot camera” ở đây nghĩa là
camera đó chưa tham gia fit trọng số; không có nghĩa là dự báo khi không có lịch sử.

Chu kỳ dữ liệu vẫn là **một phút**. Giữ 60→60 để tương thích thí nghiệm hiện tại;
đánh giá riêng tại lead 15, 30 và 60 phút. Đây là 60 dự báo liên tiếp, không phải
aggregate toàn bộ một giờ thành một điểm.

Trong protocol chính, lúc đánh giá được phép sử dụng lịch sử đến `t` của toàn bộ
camera đang hoạt động, gồm camera mới và các camera lân cận. Không dùng dữ liệu
sau `t` để xây graph, chuẩn hóa đầu vào hoặc sinh dự báo.

Phạm vi đầu tiên là dự báo nhiều camera mới được thêm vào cùng mạng hiện có.
Khả năng chuyển sang một khu vực hoàn toàn khác cần thí nghiệm không gian riêng.

## 3. Tài sản hiện có và điểm cần thay đổi

| Thành phần | Cách sử dụng |
|---|---|
| Dataset `yolov8-28cam-1min-v1` | Dùng bản hiện có; shape `[39650,28,4]`; đóng băng nội dung nguồn |
| Graph `walking-28` | Dùng làm prior lân cận hình học; 28 node, 64 cạnh vô hướng |
| STGCN, DCRNN, GraphWaveNet, DSTFGCN, MTGNN | Giữ kết quả hiện có làm bối cảnh so sánh trên camera đã thấy |
| Training/checkpoint/metrics helpers | Tái sử dụng phần phù hợp sau khi kiểm tra giả định về node |
| Luồng Gold → Forecast → API | Là đích tích hợp sau khi có bằng chứng nghiên cứu |
| Hugging Face | Lưu checkpoint, manifest, cấu hình và kết quả sau thực nghiệm |

Dataset ID:
`3ff01b6a916b9243ece0cff19eb44fac5b47626fa442a846bc3e8bf23cd0a081`.

Graph ID:
`f673bb1b47cea4d870599cb0239cfdefde19ddaa6445d21507004b838b00204f`.

Prior walking là graph khoảng cách lân cận; không diễn giải nó thành hướng xe chạy.

Qua kiểm tra code hiện tại, MTGNN có các ràng buộc cần xử lý:

- `nn.Embedding(nnodes, dim)` trong graph constructor: tham số riêng theo node.
- `LayerNorm` có affine tensor chứa chiều `num_nodes`.
- Wrapper cố định `self.nodes`, kiểm tra shape theo số node và lưu node-index buffers.
- Scaler hiện tại có shape `[N,4]`; protocol mới cần scaler dùng chung giữa camera.

Vì vậy, thay riêng node embeddings chưa đủ. Mô hình mới cần cả encoder, graph
learner, normalization, decoder và giao diện runtime không gắn tham số với `N`.
Không suy luận rằng mọi STGCN/DCRNN đều cố định số node chỉ từ tên kiến trúc;
khả năng chuyển camera còn phụ thuộc implementation và dữ liệu đầu vào.

## 4. Tách camera và tách thời gian

### 4.1. Nhóm camera

Để cuối cùng train 20 camera và test 8 camera mà không chọn cấu hình theo 8 camera
test, tách 28 camera thành ba nhóm cố định:

| Nhóm | Số camera | Vai trò trong giai đoạn chọn cấu hình |
|---|---:|---|
| `C_fit` | 16 | Fit trọng số và scaler |
| `C_dev` | 4 | Camera chưa thấy dùng cho validation và chọn cấu hình |
| `C_test` | 8 | Camera chưa thấy dành cho kiểm thử cuối |

Lưu ID cụ thể, thứ tự, seed chia nhóm và hash trong `node_split.json` trước khi
train. Chia ngẫu nhiên bằng seed cố định, kiểm tra vị trí/phân bố kết nối bằng
metadata tĩnh; không chọn lại nhóm vì kết quả test xấu.

Một split chính là mức bắt buộc. Hai split bổ sung với seed định trước là phần
mở rộng để đo độ nhạy với cách chọn camera. Ba random seed training trên cùng
split không thay thế được ba cách chia camera.

### 4.2. Trục thời gian

Giữ nguyên ranh giới thời gian của dataset:

| Split | Chỉ số phút `[start, stop)` |
|---|---|
| Train | `[0, 27755)` |
| Validation | `[27755, 33702)` |
| Test | `[33702, 39650)` |

Toàn bộ 60 thời điểm cần dự báo phải thuộc split đang đánh giá. Input được phép
lấy các phút trước ranh giới split vì đó là quá khứ đã biết tại thời điểm dự báo.
Không shuffle các mốc thời gian trước khi chia train/validation/test.

### 4.3. Hai giai đoạn thực nghiệm

**Giai đoạn A — phát triển phương pháp:**

1. Chỉ fit trên `C_fit × train_time`; graph training chỉ gồm 16 camera này.
2. Validation chạy trên graph 20 camera `C_fit ∪ C_dev`, ở `validation_time`.
3. Dùng kết quả của 4 camera `C_dev` để chọn checkpoint/cấu hình; ghi riêng kết
   quả 16 camera đã thấy. Validation không cập nhật trọng số hoặc scaler.
4. Chốt kiến trúc, hyperparameters và số epoch tốt nhất `E` theo từng model/seed.
   Không đọc kết quả của `C_test` trong bước này.

**Giai đoạn B — thí nghiệm chính 20→28:**

1. Khởi tạo lại model và fit trên `(C_fit ∪ C_dev) × train_time`.
2. Fit scaler mới bằng đúng nhóm 20 camera và khoảng train; train đúng `E` epoch
   đã chọn ở A. Không dùng 8 camera test để early stopping.
3. Đóng băng checkpoint rồi inference trên graph 28 camera ở `test_time`.
4. Chấm riêng 8 camera chưa tham gia training và 20 camera đã tham gia training.
5. Mọi model so sánh dùng cùng node split, time split, input horizon và test origins.

Nếu thay đổi thiết kế sau khi xem kết quả test, phải ghi đó là phân tích tiếp nối;
không trình bày test cũ như một tập kiểm thử độc lập cho phiên bản đã chỉnh.

## 5. Chuẩn hóa và hợp đồng dữ liệu

Mặc định sử dụng **một mean/std cho mỗi nhóm xe**, shape `[4]`, tính bằng dữ liệu
train của camera tham gia fit. Cùng scaler áp dụng cho camera đã thấy và camera mới.
Đặt ngưỡng dưới cho std và lưu cách tính trong manifest.

Không lấy thống kê toàn chuỗi của 8 camera test để tạo scaler riêng cho chúng.
Trong giai đoạn A cũng không fit scaler trên 4 camera validation.

Dataset hiện lưu `inputs` đã standardized theo mean/std `[N,4]`. Adapter nghiên
cứu cần khôi phục đơn vị gốc bằng phép nghịch đảo đã xác nhận từ source:

```text
x_original_units = inputs * original_std + original_mean
x_model = (x_original_units - shared_train_mean) / shared_train_std
```

Kiểm tra round-trip và sai số floating point trước khi train. Mean/std cũ chỉ
dùng để giải mã định dạng nguồn; không được truyền vào model như thuộc tính
camera hoặc dùng làm scaler riêng lúc inference.

Đóng băng dataset nguồn và hợp đồng dữ liệu hiện có. Phần nghiên cứu chỉ thêm
adapter chia camera, scaler dùng chung và manifest; không ghi đè artifact nguồn.
Phạm vi tuyên bố zero-shot là **fit mô hình dự báo và scaler mới** trên các chuỗi
đầu vào đã được cung cấp; không tuyên bố mọi bước upstream chưa từng có cấu hình
theo camera. Artifact truy vết phải ghi rõ ranh giới này.

Metadata camera chỉ đưa vào model nếu có sẵn bằng cùng một quy trình cho cả
camera cũ và camera mới. Phiên bản đầu dùng prior adjacency đã có; đặc trưng làn
đường, loại đường và embedding vị trí phức tạp nằm ngoài phạm vi bắt buộc.

## 6. Kiến trúc đề xuất

Ưu tiên một kiến trúc đủ nhỏ để thực nghiệm và phân tích được:

```mermaid
flowchart LR
    X["60 phút lịch sử / camera"] --> S["Scaler dùng chung theo nhóm xe"]
    S --> T["Temporal encoder dùng chung"]
    T --> Z["Biểu diễn z_i"]
    P["Prior lân cận từ graph hiện có"] --> G["Graph learner dùng chung"]
    Z --> G
    Z --> M["Residual message passing"]
    G --> M
    M --> D["Decoder dùng chung"]
    Z --> D
    D --> Y["60 bước dự báo × 4 nhóm xe / camera"]
```

### 6.1. Temporal encoder

Mỗi camera sử dụng cùng một gated TCN/residual encoder:

`z_i = f_theta(X_i[t-59:t])`.

Tham khảo temporal convolution của MTGNN nhưng triển khai module riêng, không
sửa source vendored đang dùng cho checkpoint hiện có. Các kernel và trọng số
được chia sẻ giữa tất cả camera. Không đưa camera ID vào embedding table.

Normalization thực hiện theo feature ở từng camera, với affine parameters dùng
chung. Không dùng affine tensor chứa chiều số node hoặc chuẩn hóa gộp theo toàn
mạng làm thay đổi biểu diễn chỉ vì thêm một camera không liên quan.

### 6.2. Graph learner

Với camera `i`, tập ứng viên `N(i)` lấy từ các cạnh prior của graph đang chạy,
kèm self-loop. Khi train chỉ dùng graph con cảm sinh trên camera được phép fit;
không cho lịch sử của camera giữ lại đi qua message passing trong training.

Một scorer dùng chung cho mọi cặp camera:

```text
e_ij = g_phi(concat(z_i, z_j, abs(z_i-z_j), w_prior_ij))
a_ij = softmax(e_ij over j in N(i))
```

`w_prior_ij` là trọng số hình học có sẵn. `a_ij` biểu diễn độ hữu ích của camera
lân cận đối với dự báo, không suy ra hướng giao thông vật lý. Scorer chỉ dùng
input history tại origin, nên graph có thể thay đổi theo cửa sổ.

Nếu giới hạn số ứng viên, chọn bằng prior tĩnh và chính sách tie-break xác định
theo định danh metadata; không dùng dữ liệu tương lai hoặc bảng tham số theo ID.
Camera không có hàng xóm vẫn đi qua nhánh temporal và self-loop.

### 6.3. Message passing và decoder

```text
m_i = sum_j a_ij * W * z_j
h_i = residual_update(z_i, m_i)
Y_hat_i = decoder_psi(h_i, z_i)
```

Khởi đầu với 2 lớp message passing; decoder trực tiếp 60×4 đầu ra và dùng chung
cho mọi camera. Bắt đầu bằng model nhỏ, width 32 hoặc 64; không thêm meta-learning,
Transformer lớn hoặc nhiều nhánh mới trong phiên bản đầu.

Toàn bộ tham số học được độc lập với `N`. Adjacency, edge index, node order là
input/runtime context; chúng được thay đổi khi mở rộng mạng mà không đổi weights.

Tính thưa phải thể hiện trong implementation nếu muốn tuyên bố chi phí gần
`O(N*k)`: scorer và aggregation chạy trên edge list ứng viên. Tạo ma trận dense
`N×N` rồi mask top-k vẫn có chi phí bậc hai và phải báo cáo đúng thực tế đo được.

## 7. Các mô hình so sánh và ablation

| Mã | Mô hình | Mục đích |
|---|---|---|
| B0 | Persistence: lặp lại giá trị phút cuối cho mọi lead | Mốc đơn giản, không cần training |
| B1 | Shared temporal TCN, không message passing | Đo hiệu quả chỉ từ lịch sử camera mới |
| B2 | Cùng TCN + message passing trọng số prior cố định | Đo phần đóng góp của graph learner |
| P | Cùng TCN + shared adaptive graph learner | Phương pháp đề xuất |
| R, tùy chọn | MTGNN hoặc model hiện có được train trên đủ 28 camera | Tham chiếu khi camera test đã tham gia fit |

B1, B2 và P dùng cùng encoder/head, scaler, lịch sử, target, seed và ngân sách
chọn cấu hình. B2 giữ cùng họ residual graph block với P và thay attention bằng
trọng số prior chuẩn hóa, để so sánh có thể giải thích được.

R có quyền truy cập camera khác với B1/B2/P nên phải nằm ở nhóm tham chiếu riêng.
Kết quả all-camera cũ cũng không được đưa thẳng vào bảng held-out như một run
zero-shot. Checkpoint chỉ được so sánh trên cùng tập camera và thời điểm chấm.

Ablation bắt buộc được bao phủ bởi B1/B2/P. Nếu còn thời gian, thêm đúng một
ablation: graph learner chỉ dùng nội dung lịch sử, bỏ `w_prior_ij` trong scorer.
Không mở nhiều hướng trước khi hoàn thành thí nghiệm chính.

## 8. Training, chọn model và ngân sách

Cấu hình khởi đầu, chưa phải cấu hình tối ưu:

- Adam, learning rate `1e-3`, weight decay `1e-4`, gradient clip `5`.
- Batch size `32` nếu GPU đáp ứng; smoke test quyết định điều chỉnh cho mọi model.
- Tối đa `100` epoch; patience `15` trong giai đoạn A; giai đoạn B train đúng `E`.
- Loss MAE trên 4 output đã chuẩn hóa dùng chung.
- Training seeds cố định: `42`, `43`, `44`; node-split seed được lưu riêng.
- Chọn checkpoint bằng MAE của tổng 4 nhóm xe, macro-average theo camera `C_dev`
  và trung bình ba lead 15/30/60; mọi model dùng cùng quy tắc.

Tổng tối thiểu cho một cấu hình đã chốt: 3 model có training × 3 seeds × 2 giai
đoạn = **18 run**. B0 không cần training. Các lần tìm cấu hình phát sinh phải
ghi riêng; bắt đầu từ defaults, chỉ mở một lưới nhỏ width `{32,64}` nếu cần.
Nếu mở lưới cho P thì cho B1/B2 ngân sách chọn cấu hình tương đương.

Trước khi cấp GPU, hoàn thành CPU preflight và gói training tái lập được. Sau
GPU smoke, đo thời gian/epoch và peak VRAM rồi mới ước lượng tổng giờ thuê.
Không chốt thời lượng hoặc chi phí GPU khi chưa đo.

Lưu `best.pt`/`last.pt`, optimizer, scheduler nếu có, RNG, epoch, config, source
fingerprint và split/scaler manifests để resume. Dùng luồng backup/verify HF đã
có sau khi kiểm tra tương thích; GPU chỉ dừng sau khi eval và backup đã xác minh.

## 9. Đánh giá và tiêu chí kết luận

### 9.1. Chất lượng dự báo

Bảng chính gồm MAE và RMSE tại 15/30/60 phút, chia rõ:

- 8 camera chưa thấy so với 20 camera đã thấy.
- Từng nhóm xe và tổng 4 nhóm xe.
- Macro-average theo camera để camera lớn không chi phối toàn bộ kết luận.
- Từng seed, trung bình và độ lệch chuẩn; lưu cả từng camera để phân tích.

Tổng 4 nhóm xe phải được cộng trước khi tính sai số tổng. Báo cáo lead chính xác
và lỗi trung bình toàn horizon riêng, không dùng lẫn hai định nghĩa.

Đầu ra của mọi baseline phải được căn cùng `(camera_id, origin, lead, class)`.
Chốt test origins từ split trước khi chạy model; không chọn cửa sổ riêng có lợi
cho từng model. Nếu có nhiều node split, trình bày riêng độ biến thiên giữa split
và độ biến thiên giữa training seed.

Các cửa sổ dự báo chồng lấn theo thời gian không phải mẫu độc lập. Nếu tính khoảng
tin cậy, dùng paired block bootstrap theo block thời gian đủ dài và ghi giả định;
không bootstrap từng điểm/phút độc lập. Khoảng test chỉ vài ngày nên không diễn
giải khoảng tin cậy hẹp thành bằng chứng tổng quát dài hạn.

### 9.2. Khả năng thay đổi số node

Chạy cùng checkpoint lần lượt với số camera 8, 16, 20, 28; sau đó benchmark 144.
Kiểm chứng:

1. Không tạo thêm tham số hoặc fit lại scaler khi đổi `N`.
2. Hoán vị node và edge mapping tương ứng thì output hoán vị tương ứng trong
   sai số số học; không phụ thuộc thứ tự ID trong batch.
3. Model ở eval cho kết quả lặp lại được trên cùng input.
4. Hash trọng số trước/sau inference bằng nhau; node-order mapping được lưu.
5. Camera cô lập vẫn sinh đầu ra hữu hạn qua nhánh temporal.

Đầu ra của một camera có thể đổi khi thêm hàng xóm có liên quan: đó là tác động
của graph mới. Không đặt yêu cầu output bất biến khi thay đổi tập hàng xóm.

### 9.3. Độ trễ và quy mô

Đo batch 1 ở 28 và 144 camera: p50/p95 latency, RAM/VRAM đỉnh, thời gian xây graph
và tổng thời gian model inference. Ghi hardware, precision, thread count, warm-up
và số lần lặp; CUDA phải synchronize khi đo. Tách thời gian đọc Gold/API khỏi
thời gian tính model. Mục tiêu vận hành là hoàn thành trong chu kỳ dự báo một phút.

Nếu chưa có dữ liệu thật đủ cho 144 camera, dữ liệu mô phỏng chỉ chứng minh khả
năng thực thi/chi phí tài nguyên. Không dùng nó để kết luận chất lượng dự báo cho
144 camera. Khi có dữ liệu mới, chạy inference và đánh giá bằng weights đã đóng
băng; ghi rõ camera nào thực sự chưa tham gia training.

### 9.4. Điều kiện chấp nhận kết quả

Mức hoàn thành kỹ thuật: chạy được 20→28 bằng cùng weights; đúng node/time split;
không có tham số theo ID/N; có artifacts và bảng kết quả tái lập được.

Giả thuyết nghiên cứu được hỗ trợ nếu P cải thiện trên 8 camera mới so với B1/B2
một cách nhất quán qua seed và, nếu đã chạy, qua node split. Báo cả độ lớn cải
thiện lẫn chi phí. Không đặt trước một tỷ lệ cải thiện như thể đó là kết quả.

Nếu P không tốt hơn B1/B2, vẫn báo cáo đầy đủ: khi đó phần graph learner chưa
được bằng chứng ủng hộ. Model hỗ trợ biến đổi `N` không tự bảo đảm dự báo tốt ở
camera mới; 20→28 cũng chưa chứng minh được chất lượng 28→144.

## 10. Các giai đoạn triển khai và deliverables

Các mốc là ước lượng công việc, cần cập nhật sau preflight; không phải cam kết
GPU wall time. Tổng mức cơ bản khoảng **10–14 ngày làm việc**, có thể viết báo
cáo song song khi đã chốt protocol.

| Mốc | Công việc | Đầu ra | Ước lượng |
|---|---|---|---|
| P0 | Đối chiếu FRIGATE/GraphSAGE/MTGNN, chốt bài toán và protocol | Research notes, node/time split manifests, bảng baseline | 1–2 ngày |
| P1 | Adapter dữ liệu, shared scaler, graph-constrained loaders | Manifest và kiểm tra fit boundaries/round-trip | 1–2 ngày |
| P2 | B1/B2/P và CPU preflight | Model chạy N thay đổi, kiểm tra permutation/checkpoint | 2–3 ngày |
| P3 | GPU smoke, chọn cấu hình A, refit B, evaluate | Checkpoints, logs, per-camera metrics, HF receipts | 2–3 ngày + thời gian GPU đo thực tế |
| P4 | Benchmark, đồ thị kết quả và viết phần nghiên cứu | Report tables/figures, giới hạn và hướng giải thích | 2 ngày |
| P5 | Bundle và tích hợp phục vụ, nếu kết quả phù hợp | Runtime adapter, API smoke, demo thêm camera | 1–2 ngày |

Thứ tự ưu tiên: hoàn thành P0–P4 trên 28 camera trước. Tích hợp production và
đánh giá thực địa 144 camera là bước sau; không để việc chờ dataset 144 làm nghẽn
thực nghiệm held-out camera.

## 11. Bố trí trong repository và artifacts

Cấu trúc dự kiến, **chưa được tạo bởi bản plan này**:

```text
traffic-platform/
  docs/experiments/INDUCTIVE_CAMERA_FORECASTING_PLAN.md
  docs/experiments/INDUCTIVE_CAMERA_FORECASTING_RESULTS.md
  config/experiments/inductive-28.yaml
  src/traffic_platform/models/inductive.py
  src/traffic_platform/experiments/inductive/
    data.py, graph.py, train.py, evaluate.py, packaging.py
  scripts/train_inductive.py
  tests/test_inductive.py
  training/inductive/README.md
  artifacts/training/inductive-28/<split_id>/
    node_split.json, time_split.json, scaler.json, manifest.json
  data/training/inductive/<experiment_id>/
    config.yaml, source_manifest.json, status.json
    best.pt, last.pt, history.jsonl
    validation_metrics.json, test_metrics.json
    predictions.*, node_metrics.*, benchmark.json
```

Manifest phải gắn dataset ID, graph ID, source commit/fingerprint, node split,
time split, scaler, feature/class order, seed, train stage A/B và checkpoint hash.
Predictions cần mapping đầy đủ camera/origin/lead/class để tính lại metrics.

HF artifact layout giữ cách tổ chức đã dùng cho các model trước: weights,
cấu hình, lịch sử training, metrics, diagnostics và manifest xác minh. Tên repo
HF được chốt khi triển khai; bản kế hoạch này không tạo repo hoặc upload.

Tách experiment mới khỏi source và checkpoint của các model hiện có. Chỉ dùng
lại helper sau khi kiểm tra không mang giả định scaler/node count của thí nghiệm cũ.

## 12. Tích hợp với hệ thống sau thực nghiệm

Luồng vận hành mục tiêu:

```text
Gold minute series + camera registry + runtime graph
    → lấy 60 phút gần nhất theo camera_id
    → shared scaler + InductiveTrafficNet checkpoint
    → output 60 bước theo camera_id
    → PostgreSQL/API hiện có
```

Khi thêm camera: đăng ký metadata, nối dữ liệu một phút, cập nhật graph context,
chờ đủ lịch sử đầu vào rồi inference bằng cùng checkpoint. Bundle phân biệt rõ
training camera cohort với inference cohort; graph/node-order của runtime có
version riêng, không giả mạo graph hash của training.

Inference model thực hiện trong forecast worker PyTorch phù hợp tài nguyên.
Kafka/Spark tiếp tục phục vụ vận chuyển/aggregate dữ liệu; số node thay đổi
không tự tạo yêu cầu phải chạy GNN inference phân tán trên Spark.

Chỉ đưa adapter mới vào deployment sau khi benchmark và compatibility checks
đạt yêu cầu. Kết quả nghiên cứu và kết quả tích hợp production được lưu riêng.

## 13. Đóng góp dự kiến và giới hạn tuyên bố

Đóng góp có thể bảo vệ trong khóa luận:

1. Formulation và protocol đánh giá camera chưa tham gia fit trên mạng camera
   thực tế, đồng thời giữ thời gian train/validation/test tuần tự.
2. Thiết kế shared temporal encoder + shared geometry-conditioned graph learner,
   không dùng tham số học riêng theo camera hoặc kích thước mạng.
3. Thực nghiệm phân rã temporal / fixed graph / adaptive graph, đánh giá cả
   chất lượng ở camera mới lẫn chi phí khi tăng số node.
4. Cách đóng gói và nối model vào hệ thống dự báo hiện có khi cohort thay đổi.

Inductive GNN và inductive traffic forecasting đã có nghiên cứu trước. Không
tuyên bố ý tưởng “không cần embedding ID” là mới trên toàn bộ lĩnh vực. Sau P0,
cần bảng đối chiếu cụ thể với prior work trước khi quyết định có thể tuyên bố
đóng góp phương pháp nào ngoài thiết kế ứng dụng và thực nghiệm hệ thống.

Không gộp thêm meta-learning/few-shot adaptation hoặc bài toán không có lịch sử
camera vào kết luận của protocol này. Mỗi bài toán đó cần dữ liệu và đối chứng riêng.

## 14. Tài liệu tham khảo và cách sử dụng

1. Gupta, Kodamana, Ranu, **FRIGATE: Frugal Spatio-temporal Forecasting on Road
   Networks**, KDD 2023. Tham khảo cách kết hợp thông tin vị trí, topology và thời
   gian để tạo biểu diễn node inductive. Kiến trúc tác giả dùng gated Lipschitz
   embeddings và LSTM; model TCN đề xuất trong plan không được gọi là bản tái lập
   FRIGATE. [Paper](https://arxiv.org/abs/2306.08277),
   [official code](https://github.com/frigategnn/Frigate).
2. Hamilton, Ying, Leskovec, **Inductive Representation Learning on Large
   Graphs**, NeurIPS 2017. Cơ sở cho việc học hàm sinh biểu diễn từ thuộc tính và
   hàng xóm thay vì một embedding riêng cho từng node. GraphSAGE gốc không phải
   forecaster giao thông; temporal baseline trong plan cần được mô tả riêng.
   [Paper](https://arxiv.org/abs/1706.02216).
3. Wu et al., **Connecting the Dots: Multivariate Time Series Forecasting with
   Graph Neural Networks**, KDD 2020. Tham khảo temporal convolution, graph
   learning và propagation của MTGNN; đối chiếu với implementation hiện có để
   xác định những thành phần gắn với camera.
   [Paper](https://arxiv.org/abs/2005.11650),
   [official code](https://github.com/nnzhan/MTGNN).

Đọc paper và đối chiếu protocol trước khi đưa một phương pháp vào bảng baseline.
FRIGATE là nguồn tham khảo bắt buộc cho thiết kế; tái lập full FRIGATE không nằm
trong gói việc tối thiểu. Nếu không chạy FRIGATE, không tuyên bố P vượt FRIGATE.

## 15. Checklist hoàn thành

- [ ] Chốt node split 16/4/8 và time split, lưu hash trước training.
- [ ] Chốt scope zero-shot có 60 phút lịch sử và quyền dùng input hàng xóm.
- [ ] Shared scaler đúng fit cohort, không dùng camera test để chọn cấu hình.
- [ ] B1/B2/P chạy được N thay đổi và permutation test.
- [ ] Giai đoạn A chọn cấu hình/số epoch, giai đoạn B refit 20 camera.
- [ ] Eval cuối trên 8 camera mới, có 3 training seeds và từng-camera metrics.
- [ ] Ablation graph và benchmark 28/144 tách khỏi đánh giá chất lượng 144.
- [ ] Checkpoint, predictions, manifest và backup đọc lại được.
- [ ] Báo cáo có đóng góp, đối chứng, kết quả bất lợi nếu có và giới hạn rõ ràng.
- [ ] Sau thực nghiệm mới quyết định tích hợp bundle/worker production.
