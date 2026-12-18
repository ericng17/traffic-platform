# Plan encoder và graph learner cho camera chưa tham gia training

> **Cập nhật phạm vi 2026-12-17:** mục tiêu chính hiện là chuyển giữa hai mạng
> độc lập **28 nguồn → 138 đích**, không yêu cầu camera nguồn xuất hiện lúc infer.
> Dùng [protocol chuyển mạng](CROSS_NETWORK_28_TO_138_BENCHMARK.md) và
> [cấu hình mới](../../config/experiments/cross-network-28-to-138.yaml) cho scope
> này. Phần split 20→28 bên dưới là thiết kế cũ/tham khảo, không phải final test
> của nghiên cứu chuyển mạng.


Ngày lập: **2026-12-15**. Repository chính: **`traffic-platform/`**.

**Trạng thái: thiết kế nghiên cứu, chưa triển khai hoặc train.** Đây là bản chi tiết
cho [plan inductive forecasting](INDUCTIVE_CAMERA_FORECASTING_PLAN.md), bổ sung
encoder, graph learner và biến thể LLM. Giữ nguyên dữ liệu nguồn và các model đã có.

## 1. Quyết định thiết kế

Mục tiêu chính: camera mới có **60 phút lịch sử**, mô hình dự báo 60 bước một phút
cho 4 nhóm xe bằng **trọng số đã đóng băng**. Số node được quyết định lúc chạy.

Plan gồm ba câu hỏi có thể kiểm chứng độc lập:

1. **Encoder:** tách hình dạng biến động khỏi mức đếm có giúp chuyển sang camera
   mới tốt hơn encoder dùng chung thông thường không?
2. **Graph learner:** gate theo từng cạnh và ngữ cảnh cục bộ có giúp camera mới,
   đồng thời hạn chế ảnh hưởng không cần thiết khi mở rộng mạng không?
3. **LLM:** thay temporal encoder nhỏ bằng một pretrained LLM được căn chỉnh với
   time series có tạo thêm lợi ích ở camera mới, tương xứng chi phí không?

Không mặc định LLM sẽ thắng, hoặc tổ hợp đề xuất là mới trên toàn lĩnh vực.
Mỗi câu hỏi có ablation riêng và điều kiện dừng khi bằng chứng không ủng hộ.

## 2. Ý tưởng SC-SAMG và ranh giới kế thừa

SC-SAMG dùng support encoder gồm thống kê và GRU; MLP sinh embedding; query–key,
tương quan có độ trễ và prior khoảng cách tạo graph. Backbone kiểu AGCRN dự báo.
FO-MAML cập nhật encoder, graph learner và forecaster bằng 1–7 ngày hỗ trợ, tái
tạo graph mỗi bước. Đây là few-shot có cập nhật trọng số. Gate prior dùng ngữ
cảnh toàn task; affinity dense có chi phí bậc hai. Xem [paper, mục 4](https://www.mdpi.com/1424-8220/26/15/4995).

Tại thời điểm lập plan, chưa xác minh được repository code chính thức. Nếu tự
cài đặt từ mô tả, phải ghi “paper-based implementation”; bản rút gọn trong
protocol của mình phải ghi “SC-inspired”, không gọi là tái lập kết quả paper.

Những thành phần không được coi là mới: sinh embedding từ chuỗi đầu vào,
query–key attention, lagged correlation, kết hợp prior bằng gate, hoặc few-shot
adaptation nói chung. Bản thiết kế dưới đây là phương án nghiên cứu của dự án;
các khác biệt được kiểm chứng bằng ablation, không phải kết luận có sẵn.

## 3. Hai chế độ phải tách biệt

| Chế độ | Thông tin camera mới | Cập nhật trọng số lúc triển khai | Vai trò |
|---|---|---|---|
| ZS-60, chính | 60 phút tại mỗi forecast origin và graph context hiện có | Không | Mục tiêu vận hành của khóa luận |
| FS, mở rộng | Một đoạn dữ liệu hỗ trợ dài hơn và lịch sử tại origin | Có, số bước được chốt trước | Đối chiếu adaptation nếu còn thời gian |

Trong ZS-60, “support” chỉ là ngữ cảnh đầu vào. Graph và embedding có thể thay
đổi theo cửa sổ, trong khi checkpoint và scaler dùng chung không thay đổi.
Không gọi phép tính lại embedding là một bước gradient adaptation.

Không so trực tiếp một model được cập nhật bằng nhiều ngày dữ liệu camera mới
với model chỉ có 60 phút đầu vào rồi quy toàn bộ chênh lệch cho kiến trúc.

Nếu làm FS: chọn 6 giờ hoặc 24 giờ đầu của test làm support, đóng băng sau adaptation,
rồi chấm mọi phương pháp trên cùng phần test còn lại. Cấu hình/learning rate/số
bước phải chọn trước bằng camera development, không bằng kết quả test.
Để có một cửa sổ supervised 60→60 hoàn toàn nằm trong quá khứ cần tối thiểu
120 phút dữ liệu, nên riêng 60 phút đầu vào không đủ cho bước fine-tune đó.

## 4. Hợp đồng dữ liệu và chia nhóm

Kế thừa dataset `yolov8-28cam-1min-v1`, shape `[39650,28,4]`; các file nguồn giữ
nguyên. Features và outputs: `count_2wheel`, `count_bus`, `count_car`, `count_truck`.

```text
Input:  X [B, N, 60, 4]
Output: Y [B, N, 60, 4]
Node IDs: dùng mapping/manifest, không dùng làm embedding học riêng.
```

Chia camera `16 fit / 4 development / 8 final test`; chia thời gian:

| Split | Khoảng phút `[start, stop)` |
|---|---|
| Train | `[0, 27755)` |
| Validation | `[27755, 33702)` |
| Test | `[33702, 39650)` |

Giai đoạn A fit 16 camera trên train time, chọn cấu hình/checkpoint bằng 4 camera
development trên validation time. Giai đoạn B khởi tạo lại, fit 20 camera trên
train time đúng số epoch đã chọn, rồi đánh giá 8 camera mới trên test time.
Target horizon thuộc trọn split; input chỉ chứa quá khứ đã biết tại origin.

Scaler toàn cục có shape `[4]`, fit trên train time và camera được phép fit ở
từng giai đoạn; giữ nguyên lúc evaluation. Thống kê cửa sổ 60 phút bên dưới là
đặc trưng đầu vào tính tại origin, không phải thống kê fit trên toàn camera test.

Adapter đọc chuỗi ở đơn vị gốc từ định dạng nguồn theo quy tắc trong plan tổng.
Ranh giới nghiên cứu là encoder/forecaster/scaler mới trên các chuỗi được cung
cấp; không mở rộng tuyên bố zero-shot sang toàn bộ cấu hình upstream theo camera.

Prior `walking-28` có 64 cạnh vô hướng. Nó biểu diễn khoảng cách lân cận, không
phải road graph có hướng. Graph học được biểu diễn phụ thuộc dự báo, không phải
bằng chứng dòng xe di chuyển theo cạnh.

## 5. Kiến trúc tổng thể

```mermaid
flowchart TD
    X["60 phút × 4 nhóm xe / camera"] --> S["Shared global scaler"]
    S --> V["Thống kê mức đếm tại origin"]
    S --> U["Chuỗi hình dạng đã chuẩn hóa trong cửa sổ"]
    U --> E["Encoder dùng chung: TCN hoặc pretrained LLM"]
    V --> F["Fusion mức đếm và hình dạng"]
    E --> F
    E --> Q["Query-key scorer trên candidate edges"]
    V --> G["Gate theo từng cạnh"]
    E --> G
    P["Prior lân cận runtime"] --> C["Candidate graph"]
    C --> Q
    C --> G
    Q --> A["Chuẩn hóa trọng số cạnh"]
    G --> A
    F --> M["Residual graph blocks dùng chung"]
    A --> M
    M --> D["Head dự báo 60 × 4"]
    F --> D
```

Đổi số camera chỉ thay data và graph context. Không tạo parameter có shape chứa
`N`; không cần load embedding mới theo ID. Giữ output mapping bằng camera ID để
không phụ thuộc thứ tự node trong batch.

## 6. Encoder: baseline E0 và cải tiến E1

### 6.1. Ý tưởng và giả thuyết

Hai camera có thể có hình dạng tăng/giảm tương tự nhưng mức đếm khác nhau.
Encoder dùng trực tiếp mức đếm có thể khó chuyển giao giữa hai camera này.
Giả thuyết E1: dùng nhánh hình dạng để học quan hệ, đồng thời giữ nhánh mức đếm
cho decoder, có thể cải thiện dự báo camera mới mà không bỏ thông tin biên độ.
Đây là giả thuyết cần đo, không phải kết luận về nguyên nhân lỗi của model hiện có.

Chuẩn hóa theo từng cửa sổ đã có tiền lệ, ví dụ [RevIN, ICLR 2022](https://github.com/ts-kim/RevIN).
Không gọi phép chuẩn hóa này là mới. E1 dưới đây là encoder tách đặc trưng;
không tự nhận là bản cài đặt chính xác RevIN.

### 6.2. Định nghĩa đầu vào

Gọi `Xg` là chuỗi đã qua shared global scaler. Với mỗi camera và mỗi nhóm xe:

```text
m_i = mean_time(Xg_i)                           # [4]
s_i = max(std_time(Xg_i), epsilon)              # [4]
U_i = (Xg_i - m_i) / s_i                        # [60,4]
v_i = concat(m_i, log(s_i), slope(Xg_i), Xg_i[-1])  # [16]
```

`epsilon` cố định trong config; khởi đầu `1e-3` trong đơn vị đã chuẩn hóa.
Slope là hồi quy tuyến tính trên 60 mốc đã biết, chuẩn hóa trục thời gian về
`[0,1]`. Với chuỗi hằng, shape bằng 0 hữu hạn; vẫn giữ mức cuối qua `v_i`.

### 6.3. Hai encoder để đối chiếu

```text
E0: z_shape_i = TemporalEncoder(Xg_i)
E1: z_shape_i = TemporalEncoder(U_i)

Cả hai:
    z_level_i = MLP_level(v_i)
    z_forecast_i = MLP_fuse(concat(z_shape_i, z_level_i))
```

Dùng cùng temporal architecture, width và descriptor branch trong E0/E1 để
cô lập tác động của phép tách hình dạng. Đây là baseline có kiểm soát, không phải
so sánh một encoder nhiều nhánh với một encoder nhỏ hơn mà không công bố.

Graph scorer sử dụng `z_shape`; graph gate được xem thêm `v_i, v_j`. Decoder
sử dụng `z_forecast`, nên vẫn nhận mức đếm tuyệt đối. Output head dự báo trong
đơn vị shared scaler rồi inverse về đơn vị gốc; không cần đảo `m_i,s_i` như RevIN.

### 6.4. Kiến trúc TCN khởi đầu

- Hidden width `64`, nhánh level width `32`; output fusion width `64`.
- Bốn residual blocks, dilation `1,2,4,8`, kernel `3`, hai causal convolution/block.
  Receptive field là `61`, bao trùm lịch sử 60 bước.
- Lấy hidden state cuối; normalization theo feature tại từng camera/thời điểm.
- Cùng weights cho mọi camera, không dùng node-indexed affine hoặc pooling toàn
  mạng trong encoder. Có thể thêm calendar features sau như một ablation riêng.

Kiểm chứng encoder trước khi train: shape khác `N`, finite với chuỗi hằng,
permutation equivariance, và thống kê chỉ phụ thuộc input tại origin.

## 7. Encoder LLM: E2 và đối chứng bắt buộc

### 7.1. LLM phục vụ camera mới như thế nào?

LLM thay `TemporalEncoder` dùng chung: mọi camera, kể cả camera mới, đi qua cùng
hàm mã hóa. Tham khảo cách căn chỉnh numerical patches với frozen language
backbone trong [Time-LLM, ICLR 2024](https://arxiv.org/abs/2310.01728).
Đây là thiết kế LLM-conditioned encoder của dự án, không gọi là tái lập Time-LLM.

```text
U [B,N,60,4]
    → reshape [B*N,60,4]
    → 12 patches, mỗi patch 5 phút × 4 nhóm xe
    → reprogramming adapter
    → frozen pretrained language backbone
    → pool patch hidden states + projection về D=64
    → z_shape
```

Nhánh `v_i → z_level → z_forecast` giữ giống E1. Graph learner và head cũng giữ
giống đối chứng; không đồng thời đổi backbone, graph và decoder rồi quy kết cho LLM.

Phiên bản đầu thử adapter căn chỉnh patches với một tập text prototypes được
chiếu từ embedding space của backbone, thay vì mặc định linear projection bất kỳ
sẽ phù hợp với pretrained LLM. Pin tokenizer, model revision, template và adapter.
Prefix nếu dùng là một mô tả tác vụ chung, không chứa camera ID hoặc dữ liệu tương lai.

Mỗi camera là một sequence trong batch, không nối toàn bộ 144 camera thành một
prompt dài. LLM encoder không phải tra cứu tên camera, không cần tự suy đoán đặc
tính đường, và prediction head xuất tensor số thay vì sinh văn bản dự báo.

### 7.2. Những gì được train

Ở training cameras: học numerical adapter, projection, level/fusion branch,
graph learner và head. Khởi đầu đóng băng backbone LLM; LoRA là bước sau nếu
validation và ngân sách cho thấy cần thiết. Chốt cấu hình LoRA trước final test.

Ở unseen cameras: không cập nhật bất kỳ trọng số nào trong chế độ ZS-60.
“Frozen backbone” không có nghĩa là toàn bộ pipeline không cần training.

Nếu adapter nằm trước frozen LLM, vẫn cần autograd xuyên qua backbone để cập
nhật adapter. Không bọc toàn bộ LLM bằng `no_grad()` trong trường hợp đó. Chỉ
cache hidden states khi phần tạo input embedding đã được cố định và cache key
gắn đúng input window, model revision và encoder version.

### 7.3. Vai trò trong graph learner

Query, key và gate nhận biểu diễn E2, nên LLM cũng hỗ trợ việc học quan hệ giữa
camera. Vẫn tính adjacency bằng các module số ở mục 8. Không gọi LLM riêng cho
từng cặp camera hoặc yêu cầu nó sinh một ma trận adjacency dạng JSON.

### 7.4. Đối chứng để phân biệt lợi ích

| Encoder | Mục đích |
|---|---|
| E1-TCN | Encoder nhỏ, cùng shape/level inputs |
| E-attention | Cùng patching, thông tin đầu vào và output D; backbone attention nhỏ |
| E2-pretrained | Đo giá trị của backbone LLM trong toàn hệ |
| E2-random, nếu tuyên bố lợi ích pretraining | Cùng architecture nhưng backbone khởi tạo ngẫu nhiên và đóng băng; train cùng adapter |

E-attention phải nhận cùng thông tin prefix dưới dạng phù hợp nếu prefix có
calendar/task features, tránh đưa thêm ngữ cảnh chỉ cho E2. Ghi tổng/trainable
parameters, thời gian/epoch, latency và bộ nhớ cho từng encoder.

Một phân tích tại [NeurIPS 2024](https://proceedings.neurips.cc/paper_files/paper/2024/hash/6ed5bf446f59e2c6646d23058c86424b-Abstract-Conference.html)
cho thấy bỏ LLM không làm giảm chất lượng ở nhiều setting họ khảo sát. Vì vậy,
LLM phải được kiểm chứng bằng đối chứng; không suy từ kích thước hoặc tên model.

### 7.5. Điều kiện chọn checkpoint LLM

Chọn một backbone có weights, license và revision xác minh được; khởi đầu khảo
sát model cỡ nhỏ khoảng 0.5–1.5B parameters. Đây là phạm vi khảo sát, chưa chốt
tên model hoặc cam kết vừa GPU. Không train language backbone từ đầu.

GPU smoke quyết định precision, activation checkpointing, graph batch size và
node microbatch. Ghép các node embedding phải giữ gradient trước graph loss;
chia node microbatch không tự giải phóng mọi activation đang được giữ lại.
Freezing/LoRA cũng không loại bỏ chi phí forward và activation.

## 8. Graph learner: baseline G0 và đề xuất G1

### 8.1. Candidate edges chung cho mọi biến thể

Với 28 camera, lấy graph con cảm sinh của prior walking trên cohort đang được
phép dùng; thêm self-loop. Candidate set `C(i)` là các hàng xóm trong prior và
chính `i`. Nếu cap degree, chốt cùng policy/cap cho G0/G1 bằng development data.
Không dùng camera development/test trong graph training của giai đoạn A.

Một prior weights file chỉ có các cạnh đã chọn không đủ để tự sinh quan hệ với
116 camera mới. Mốc 144 cần registry và graph context mới được tạo bằng quy trình
khoảng cách đã chốt; pin nguồn topology và node order. Không tự thêm cạnh ngẫu nhiên.

### 8.2. Scorer dùng chung

Gọi `i` là camera nhận thông tin, `j` là camera cung cấp thông tin:

```text
q_i = Wq * z_shape_i
k_j = Wk * z_shape_j
score_ij = dot(q_i,k_j) / sqrt(D)
B_ij = softmax_j(score_ij), j in C(i)
P_ij = normalized_prior_ij, j in C(i)
```

`Wq`, `Wk` dùng chung cho mọi node. Chuẩn hóa P trên candidate set, self-loop có
trọng số dương cấu hình trước. Do đó camera cô lập luôn có một cạnh hữu hạn.
Scorer có thể bất đối xứng dù prior đối xứng; không diễn giải cạnh thành quan hệ nhân quả.

### 8.3. G0: gate toàn cohort, baseline có kiểm soát

```text
gamma = sigmoid(MLP_global(mean_i(z_forecast_i)))
A_ij = gamma * B_ij + (1-gamma) * P_ij
```

G0 dùng cùng candidate set, encoder và graph block với G1. Đây là control do dự
án thiết kế lấy cảm hứng từ global fusion; không phải full SC-SAMG.

### 8.4. G1: gate theo từng cạnh từ shape/level context

```text
g_ij = sigmoid(MLP_edge(concat(
    z_shape_i, z_shape_j, abs(z_shape_i-z_shape_j),
    v_i, v_j, prior_weight_ij
)))
w_ij = g_ij * B_ij + (1-g_ij) * P_ij
A_ij = w_ij / sum_{r in C(i)} w_ir
```

Gate không dùng pooling toàn mạng; một cạnh được quyết định từ hai camera và
prior cục bộ. Khi mọi `g_ij` bằng cùng một hằng số, G1 thu về dạng trộn của G0.
Vì gate khác nhau theo cạnh, phải normalize lại sau khi trộn; không giả định
tổng hàng tự bằng 1. Giữ floor nhỏ để tránh underflow và xác minh row sum.

**Giả thuyết nghiên cứu:** mức đếm khác nhau không nên tự động ngăn hai camera
có hình dạng biến động liên quan trao đổi thông tin. Đồng thời, quyết định trộn
prior/learned edge ở camera này không nên chỉ đổi vì thêm một camera ngoài ngữ
cảnh của nó. Đo tác dụng của E1 và G1 độc lập trước khi kết hợp.

G1 không bảo đảm mọi cạnh được học đều hữu ích hoặc mọi camera mới được dự báo
tốt. Locality là thuộc tính có thể kiểm tra; lợi ích dự báo cần kết quả thực nghiệm.

### 8.5. Graph blocks và độ phức tạp

Hai residual message-passing blocks, width 64; head dùng `z_forecast` và graph
output để dự báo trực tiếp 60×4. Cùng block/head cho G0/G1. Phiên bản đầu có một
graph chung cho 4 nhóm xe; graph riêng từng nhóm là ablation mở rộng, không bắt buộc.

Scorer và aggregation phải chạy trên edge list để có chi phí theo `|E|`; tạo
ma trận dense rồi mask không chứng minh được khả năng tính thưa. Encoder có chi
phí theo N; graph scorer khoảng `O(|E|*D)`, gate còn phụ thuộc width MLP. Với cap
k cố định, `|E| <= N*(k+1)` cho graph có hướng gồm self-loop.

Xây candidate graph có thể tốn `O(N^2)` nếu dùng khoảng cách toàn cặp. Báo riêng
chi phí đó, tần suất rebuild và latency model; không bỏ nó khỏi tổng vận hành.

## 9. Tính mới: điều đã biết và giả thuyết cần xác minh

| Thành phần | Tình trạng | Cách trình bày trong báo cáo |
|---|---|---|
| Encoder/aggregator không phụ thuộc ID camera | Có tiền lệ như [GraphSAGE](https://arxiv.org/abs/1706.02216), [FRIGATE](https://arxiv.org/abs/2306.08277) | Nền tảng kế thừa |
| Chuẩn hóa trong cửa sổ | Có tiền lệ như RevIN | Không tuyên bố mới riêng phép chuẩn hóa |
| Adaptive adjacency, query–key, gate | Có nhiều tiền lệ | Thành phần xây dựng mô hình |
| Quan hệ có độ trễ | Đã có trong nguồn ở mục 2 và các hướng cross-time như [CDGNet](https://arxiv.org/abs/2112.02736) | Không dùng làm tuyên bố mới chung chung |
| LLM nhận numerical patches qua adapter | Có tiền lệ như Time-LLM | Phương pháp căn chỉnh được kế thừa |
| Shape/level tách riêng cho graph scoring và forecasting tại unseen cameras | Ứng viên cần rà soát sâu hơn | Giả thuyết thiết kế E1 |
| Edge gate cục bộ + đánh giá ảnh hưởng khi thêm node | Ứng viên cần rà soát sâu hơn | Giả thuyết thiết kế G1 và protocol expansion |
| LLM encoder trong cùng factorial E/G, kiểm soát cost và camera holdout | Chưa xác minh khác biệt đầy đủ với prior work | Câu hỏi thực nghiệm, chưa tuyên bố thuật toán mới |

Trước full training, làm bảng related-work với các cột: input history của node
mới, có cập nhật weights không, cách tạo embedding, gate global/node/edge,
normalization, giới hạn candidate edges, kiểm thử thêm node và code công khai.
Đọc thêm các hướng graph-gated và evolving-network; việc không thấy một ý tưởng
trong vài paper không phải chứng cứ rằng chưa ai làm.

Nếu tìm được phương pháp trùng E1/G1, dùng nó làm baseline hoặc đổi câu hỏi nghiên
cứu; không đổi tên module để nhận tính mới. Nếu chỉ còn cải tiến implementation
và thực nghiệm trên camera thực, ghi đóng góp ở mức đó.

Tên đề tài phương pháp chỉ chốt sau đối chiếu. Tên làm việc:

> **Support-conditioned encoder và graph learner cục bộ cho dự báo camera mới,
> với đánh giá vai trò của pretrained language representations.**

Khả năng dùng với camera mới đến từ hợp đồng kiến trúc và training protocol.
Lợi ích từ pretrained language knowledge là giả thuyết riêng, không đồng nhất
với việc encoder nhận được shape có N khác nhau.

## 10. Ma trận thực nghiệm và ngân sách

### 10.1. Core encoder/graph: factorial 2×2

| Run family | Encoder | Graph | Câu hỏi |
|---|---|---|---|
| C00 | E0 | G0 | Control |
| C10 | E1 | G0 | Tác động của shape/level encoder |
| C01 | E0 | G1 | Tác động của edge-local gate |
| C11 | E1 | G1 | Tương tác hai cải tiến |

Giữ kiến trúc TCN/head, width, loss, split, candidate graph và ngân sách chọn
cấu hình giống nhau. Lưu số parameters thực tế vì G1 có MLP khác G0. Nếu mức
tăng lớn, thêm baseline tăng width có parameters gần tương đương trước khi quy
cải thiện cho cơ chế graph.

### 10.2. Vai trò LLM trên graph đã cố định

So sánh `C11` với `L-attention = E-attention+G1` và `L-pretrained = E2+G1`.
Mọi model dùng shape/level decomposition, graph rule và forecast head như nhau.
Đây là đối chứng lợi ích thực tế của encoder LLM; không cần mở toàn bộ lưới
LLM×mọi graph ngay từ đầu.

Thêm `L-random = E2-random+G1` nếu muốn kết luận pretraining có đóng góp. Giữ
cùng architecture, precision, adapter, freezing policy và training budget với
L-pretrained. Nếu không chạy, chỉ kết luận về pipeline dùng pretrained backbone
so với các đối chứng đã đo, không tách riêng hiệu quả của pretraining.

Persistence và temporal-only từ plan tổng là mốc bổ trợ. Full SC-SAMG/FO-MAML
là nhánh FS riêng khi có thời gian tái lập; không thay thế control ZS-60 bằng
một run có quyền dùng dữ liệu hỗ trợ dài hơn.

### 10.3. Ngân sách theo mốc quyết định

1. **Preflight:** CPU kiểm tra E0/E1, graph và contract; GPU smoke E2 sau khi có
   GPU. Đo giờ/epoch, VRAM và inference batch 1 trước khi thuê chạy dài.
2. **Exploration trên development:** một seed để phát hiện lỗi và chọn phạm vi
   cấu hình. Không mở final test. Lưới ban đầu nhỏ: width `{32,64}` cho model
   nhỏ; E2 khởi đầu một backbone/revision và một adapter configuration.
3. **Confirmation:** seeds `42,43,44`, cùng node split chính, giai đoạn A và B
   cho mỗi run family đã chốt.

Core 4 families × 3 seeds × 2 stages = **24 run**. Bổ sung L-attention và
L-pretrained là 12 run, thành **36 run**. Thêm L-random là 6 run, thành **42 run**.
Exploration, baseline bổ trợ và node splits bổ sung phải tính riêng. Số run
không phải số lần train lại mọi model cũ.

Ngân sách này thay thế con số 18 run của plan tổng khi chọn scope chi tiết ở
đây. Chỉ chạy mức mở rộng đã đủ preflight và nằm trong thời gian/GPU thực đo.
Nếu chỉ đủ ngân sách cho một phần, khóa subset và giới hạn kết luận trước test.

## 11. Training và cách chọn cấu hình

Trong ZS-60, tối ưu trực tiếp loss dự báo trên camera được phép fit; không cần
inner-loop MAML ở phiên bản đầu. Có thể lấy graph con với N thay đổi trong tập
fit để model quen với cohort thay đổi. Mọi camera trong các graph con đó vẫn
là training camera; không gọi chúng là final unseen cameras.

Điều kiện nhất quán cho mọi family:

- Loss/metric và quy tắc chấm giữ theo hợp đồng hiện có của dataset.
- Checkpoint selection: macro-camera MAE của tổng 4 nhóm xe, trung bình lead
  15/30/60 trên 4 development cameras, không dùng 8 test cameras.
- Khởi đầu Adam `1e-3`, weight decay `1e-4`, clip `5`, max 100 epochs, patience
  15 cho model nhỏ ở A; B fit đúng epoch E đã chọn ở A.
- Adapter/LoRA learning rate được chọn bằng development với ngân sách ghi rõ;
  không buộc LLM dùng learning rate của TCN nếu điều đó làm baseline không hợp lý.
- Scaler refit đúng 20 camera/train time ở B; tất cả families dùng cùng scaler
  của stage, cùng camera order contract và cùng tập forecast origins.
- Nếu batch size/accumulation khác nhau do VRAM, ghi effective graph batch size,
  optimizer-step count, precision và scheduler theo đúng đơn vị đã dùng.

Sau khi chốt cấu hình, đóng băng manifest của mọi family trước evaluation cuối.
Không chọn family hoặc seed thắng dựa trên test rồi trình bày đó là lựa chọn từ
validation. Báo đủ các seed và kết quả bất lợi, không chỉ checkpoint tốt nhất.

Không hứa model mới nạp trực tiếp checkpoint MTGNN 28 node. Có thể tái sử dụng
công cụ training/bundle; việc chuyển shared weights nếu có là thí nghiệm riêng
và phải công bố, không thay thế việc train encoder/graph learner theo split mới.

## 12. Chất lượng dự báo, locality và thí nghiệm mở rộng

### 12.1. Dự báo camera mới

Bảng chính MAE/RMSE tại 15/30/60: 8 camera mới và 20 camera đã thấy; từng nhóm xe,
tổng 4 nhóm xe và macro-camera. Tổng được cộng trước khi tính sai số. Lưu từng
camera và từng origin/lead để tính lại, cùng mean/std giữa training seeds.

Trong phạm vi thời gian cho phép, bổ sung hai node partitions với split seeds
được lưu trước. Không lấy ba training seeds làm bằng chứng thay cho ba cách
chia camera. Test time chỉ vài ngày; giới hạn kết luận về sự ổn định dài hạn.

### 12.2. Kiểm tra locality có kiểm soát

Ở cùng forecast origin, cùng trọng số và input của các camera cũ:

1. Chạy graph G chỉ có camera cũ.
2. Chạy G+ sau khi thêm camera; tách trường hợp camera mới có cạnh kết nối và
   camera mới nằm ngoài receptive field của camera cần kiểm tra.
3. Căn output theo ID, đo độ đổi adjacency trên cạnh chung, độ đổi forecast và
   sai số dự báo trên cùng tập camera cũ; chấm riêng camera mới.

Với hai graph blocks, một node ngoài **2-hop receptive field** không được ảnh
hưởng output nếu candidate edges cũ được giữ nguyên, không có normalization
hoặc pooling toàn N và model ở eval. Đây là kiểm tra cấu trúc, không phải chỉ
thấy hai node không có cạnh trực tiếp là đủ. G0 có global gate nên không có
bảo đảm locality đó; đo sự khác biệt nhưng không mặc định G0 sẽ sai dự báo hơn.

Khi node mới kết nối vào receptive field, thay đổi output có thể hữu ích. Không
phạt mọi thay đổi forecast bằng một consistency loss cứng. Nếu mở rộng bằng
regularization, chỉ làm sau khi xác định rõ trường hợp thay đổi là không cần
thiết và có ablation riêng; chưa đưa vào version đầu.

### 12.3. Đo chi phí scale

Benchmark N=`8,16,20,28,144` bằng cùng checkpoint; đo encoder, graph construction,
aggregation/head và tổng model latency riêng. Với LLM, báo microbatch/chunking
để không so pipeline tối ưu với baseline chưa warm-up.

Chạy batch 1, ít nhất 20 warm-up và 200 lần lặp nếu thiết bị cho phép; p50/p95,
RAM/VRAM đỉnh và thông tin CPU/GPU/precision/thread count. Synchronize CUDA khi
đo. Mục tiêu vận hành: tổng thời gian thực tế phù hợp chu kỳ dự báo một phút.

144-camera fixture chỉ chứng minh shape và tài nguyên. Chất lượng dự báo ở
144 camera cần time series và graph thật; không lặp lại 28 chuỗi rồi gọi đó là
bằng chứng tổng quát hóa dự báo.

### 12.4. Kiểm tra encoder/graph trước full training

- Hoán vị camera và edge mapping → output hoán vị tương ứng trong sai số số học.
- Thay đổi N không thay parameter shapes/count hoặc hash weights khi inference.
- Cửa sổ hằng/độ biến thiên thấp → embeddings, gate, adjacency và forecast hữu hạn.
- Shape branch có hành vi affine-invariant như thiết kế khi std không chạm floor;
  không yêu cầu full forecast bất biến theo mức đếm.
- Adjacency row sums đúng, self-loop luôn hợp lệ, graph cô lập không sinh NaN.
- Sparse implementation khớp một dense reference nhỏ về forward/gradient.
- Encoder không đọc thời điểm sau origin; scaler không fit camera/time giữ lại.
- Adapter trước frozen LLM nhận gradient khác 0; backbone frozen không đổi.
- Checkpoint save/load/resume giữ config, split, RNG và model outputs phù hợp.

## 13. Triển khai trong traffic-platform

Cấu trúc **dự kiến**, bản plan chưa tạo các module này:

```text
src/traffic_platform/experiments/inductive/
  data.py                 # node/time split adapter và shared scaler
  encoders.py             # E0/E1, E-attention và E2 adapter
  graph.py                # candidate edge contract, G0/G1
  model.py                # common graph blocks/head
  train.py, evaluate.py
  diagnostics.py          # expansion/locality, graph/encoder diagnostics
  packaging.py
config/experiments/inductive/
  c00.yaml, c10.yaml, c01.yaml, c11.yaml
  llm.yaml, attention-control.yaml
scripts/train_inductive.py
tests/test_inductive.py
training/inductive/README.md
```

Tách dependency LLM thành optional extra; model nhỏ và production worker hiện
có không phải cài language backbone chỉ để đọc bundle khác. Không sửa source
vendored của MTGNN hoặc fingerprint của các thí nghiệm hiện có.

Artifact mỗi run gồm: config, dataset/graph IDs, node/time split manifests,
shared scaler, source hashes, model/tokenizer revisions nếu có, best/last
checkpoint, optimizer/RNG, history, metrics, predictions và benchmark.

Diagnostics thêm: shape/level feature norms, gate distributions, row entropy,
edge overlap và mức đổi forecast khi mở rộng. Đây là mô tả hành vi mô hình,
không tự coi attention/gate là giải thích nhân quả.

HF lưu weights và artifacts theo layout tương tự các model trước; pin revision
của frozen backbone thay vì chép lại weights lớn khi license/layout cho phép.
Xác minh tải lại được trước khi tự dừng GPU theo workflow đã có. Bản plan không
tạo repo HF, thuê GPU, thay deployment hoặc chạy training.

## 14. Mốc thực hiện và tiêu chí ra quyết định

| Mốc | Đầu ra cần có | Điều kiện đi tiếp |
|---|---|---|
| P0: related work và scope | Bảng so sánh E/G, code provenance, protocol ZS/FS | Không còn tuyên bố mới dựa trên thành phần đã biết |
| P1: dữ liệu và controls | Split/scaler manifests, C00 contract | Không lẫn camera/time dành riêng cho evaluation |
| P2: encoder/graph nhỏ | C00/C10/C01/C11, locality và sparse reference checks | Tests có ý nghĩa qua, CPU smoke có thể resume |
| P3: LLM preflight | Pin backbone, adapter gradient check, đo VRAM/latency | Đủ tài nguyên và có attention control chạy được |
| P4: development exploration | Cấu hình và epoch E chốt theo từng family | Mọi quyết định chọn model có bằng chứng từ development |
| P5: confirmation/eval | 3 seeds, refit20→test8, artifacts/HF verify | Cùng protocol và báo đủ kết quả |
| P6: báo cáo/tích hợp | Tables/figures, cost-quality tradeoff, bundle | Chỉ triển khai biến thể đáp ứng vận hành |

Ước lượng phần engineering cơ bản: khoảng 5–8 ngày làm việc sau khi scope chốt;
LLM có thể cần thêm 2–4 ngày tích hợp. Full training/confirmation chưa ước lượng
giờ GPU trước smoke; viết related work/protocol song song từ P0. Thời gian này
cần cập nhật theo tiến độ thực tế và thời hạn báo cáo.

Quy tắc kết luận:

- Nếu E1 không hơn E0, không nhận đóng góp cải thiện forecasting từ encoder đó.
- Nếu G1 chỉ cải thiện locality hoặc chi phí, báo đúng đóng góp đó; không nói
  accuracy tốt hơn khi bảng kết quả không hỗ trợ.
- Nếu LLM không hơn TCN/attention hoặc chi phí không phù hợp, giữ nó như một
  kết quả nghiên cứu và chọn model nhỏ để phục vụ hệ thống.
- Nếu LLM thắng nhưng chưa có random-backbone control, không quy riêng cho
  pretraining; nếu chỉ một node split, chưa kết luận ổn định giữa mọi camera.
- Không suy từ 20→28 sang chất lượng 28→144 khi chưa có đánh giá thật ở quy mô đó.

## 15. Các nguồn cần đọc/đối chiếu

1. [SC-SAMG, Sensors 2026](https://www.mdpi.com/1424-8220/26/15/4995): ý tưởng
   được tóm tắt ở mục 2; đánh dấu riêng ZS-60 và FS trong bảng đối chiếu.
2. [GraphSAGE, NeurIPS 2017](https://arxiv.org/abs/1706.02216): shared inductive
   representation functions; không phải forecasting baseline nguyên bản.
3. [FRIGATE, KDD 2023](https://arxiv.org/abs/2306.08277): biểu diễn inductive
   kết hợp thông tin vị trí/topology/thời gian; nguồn cho related work.
4. [RevIN, ICLR 2022, official code](https://github.com/ts-kim/RevIN): đối chiếu
   feature normalization với input/output reversible normalization nguyên bản.
5. [Time-LLM, ICLR 2024](https://arxiv.org/abs/2310.01728): numerical patch
   reprogramming và frozen language backbone; không tự suy ra unseen-node accuracy.
6. [UrbanGPT, KDD 2024](https://arxiv.org/html/2403.00813v3): spatio-temporal
   instruction tuning và đánh giá vùng chưa thấy; khác graph-camera protocol.
7. [Strada-LLM](https://arxiv.org/html/2410.20856v3): kết hợp thông tin hàng xóm
   vào forecasting LLM; kiểm tra các module/topology assumptions trước tái sử dụng.
8. [CDGNet](https://arxiv.org/abs/2112.02736): tiền lệ cross-time graph và gating.
9. [Are Language Models Actually Useful for Time Series Forecasting?, NeurIPS 2024](https://proceedings.neurips.cc/paper_files/paper/2024/hash/6ed5bf446f59e2c6646d23058c86424b-Abstract-Conference.html):
   cơ sở thiết kế ablation kiểm chứng vai trò LLM.

Các paper đều có protocol riêng. Không chuyển nguyên số liệu benchmark của họ
thành baseline accuracy trên dataset camera của dự án. Bảng trên chưa phải một
systematic review đầy đủ; kết luận tính mới phải chờ P0 hoàn thành.
