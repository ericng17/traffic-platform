# Danh mục kiến thức cho dự báo tại camera chưa tham gia training

Ngày lập: **2026-12-15**. Repository chính: **`traffic-platform/`**.

Tài liệu tập hợp đầy đủ danh mục kiến thức, mức hiểu cần đạt, thứ tự học và câu
hỏi tự kiểm tra cho hướng inductive traffic forecasting, encoder, graph learner
và biến thể encoder LLM.

Tài liệu thiết kế liên quan:

- [Plan nghiên cứu tổng thể](experiments/INDUCTIVE_CAMERA_FORECASTING_PLAN.md).
- [Plan Encoder & Graph Learner](experiments/ENCODER_GRAPH_LEARNER_PLAN.md).

Ba lớp kiến thức cần nắm là: nền tảng toán–deep learning, thiết kế mô hình
inductive, và phương pháp thực nghiệm để chứng minh kết quả.

Quy ước mức độ:

- **Cốt lõi:** cần cho cả phiên bản TCN và LLM.
- **Nhánh LLM:** cần khi thực nghiệm encoder LLM.
- **Mở rộng:** cần để hiểu sâu SC-SAMG hoặc triển khai few-shot.

## 1. Định nghĩa chính xác bài toán — Cốt lõi

Cần phân biệt:

- **Sampling interval:** mỗi điểm dữ liệu cách nhau bao lâu; hiện là một phút.
- **History length / lookback:** số bước quá khứ đưa vào mô hình; hiện là 60.
- **Forecast horizon:** số bước tương lai cần dự báo; hiện là 60.
- **Forecast origin:** thời điểm mô hình bắt đầu đưa ra dự báo.
- **Forecast lead:** khoảng cách từ origin đến một điểm dự báo, ví dụ 15 phút.
- **Multivariate forecasting:** mỗi camera có bốn biến đầu vào.
- **Multi-node forecasting:** đồng thời dự báo nhiều camera.
- **Direct multi-step forecasting:** xuất toàn bộ horizon trong một lần.
- **Autoregressive forecasting:** dự báo từng bước rồi đưa kết quả trở lại làm
  đầu vào.

Biểu diễn toán học:

$$
X_t\in\mathbb{R}^{N\times L\times C},
\qquad
\widehat{Y}_t\in\mathbb{R}^{N\times H\times C}.
$$

Trong hệ thống hiện tại:

$$
L=60,\quad H=60,\quad C=4.
$$

Một phút là độ phân giải thời gian; 60 phút là độ dài lịch sử hoặc horizon.
Hai khái niệm này độc lập.

**Mức cần đạt:** nhìn một cấu hình training và giải thích được chính xác model
đang nhận dữ liệu nào, dự báo những thời điểm nào.

## 2. Transductive, inductive, zero-shot và few-shot — Cốt lõi

Đây là nhóm khái niệm quan trọng nhất của đề tài.

- **Transductive:** mô hình gắn với tập node đã biết trong quá trình training.
- **Inductive:** học một hàm có thể áp dụng cho node hoặc graph mới.
- **Zero-shot đối với camera:** camera chưa tham gia fit trọng số, nhưng vẫn
  được cung cấp lịch sử đầu vào khi inference.
- **Few-shot adaptation:** dùng một lượng dữ liệu hỗ trợ của camera mới để
  cập nhật mô hình.
- **Domain generalization:** tổng quát hóa sang phân phối chưa dùng để fit.
- **Domain adaptation:** thích nghi với phân phối đích bằng một cơ chế cập nhật
  hoặc điều chỉnh.
- **Cross-region / cross-city:** chuyển sang khu vực hoặc thành phố khác.
- **Unseen node:** node chưa xuất hiện trong training.
- **Unobserved location:** vị trí không có quan sát riêng; đây là điều kiện khác
  với camera mới vẫn có lịch sử.

Cần hiểu hai việc khác nhau:

> Một model chạy được với N=144 chưa chứng minh rằng nó dự báo tốt trên
> 116 camera mới.

Khả năng nhận shape mới là thuộc tính kiến trúc. Chất lượng dự báo ở camera mới
là kết quả thực nghiệm.

**Mức cần đạt:** phát biểu rõ bài toán hiện tại: camera mới có 60 phút lịch sử,
dùng cùng trọng số và scaler đã đóng băng.

## 3. Đại số tuyến tính và tensor — Cốt lõi

Cần nắm:

- Vector, ma trận và tensor nhiều chiều.
- Shape và ý nghĩa từng trục.
- Phép nhân ma trận, tích vô hướng.
- Transpose, reshape, concatenate.
- Broadcasting.
- Chuẩn vector: L1, L2.
- Cosine similarity.
- Ma trận đơn vị.
- Ma trận thưa.
- Phép tổng có trọng số.

Các shape cần đọc được ngay:

| Tensor | Shape minh họa | Ý nghĩa |
|---|---|---|
| Input | `[B,N,60,4]` | Batch, camera, thời gian, nhóm xe |
| Node embeddings | `[B,N,D]` | Biểu diễn của mỗi camera |
| Prior adjacency | `[N,N]` | Graph prior của cohort |
| Learned adjacency | `[B,N,N]` | Graph có thể khác giữa các cửa sổ |
| Edge index | `[2,E]` | Danh sách cạnh |
| Predictions | `[B,N,60,4]` | Kết quả dự báo |

Ví dụ quan trọng:

$$
Z=XW.
$$

Nếu X có shape `[N,4]` và W có shape `[4,64]`, thì cùng W có thể áp dụng cho
20, 28 hoặc 144 camera.

Ngược lại, bảng embedding `[N,64]` chứa tham số riêng theo từng camera sẽ cần
xử lý đặc biệt khi thêm node.

**Mức cần đạt:** tự kiểm tra shape của mọi phép toán từ input đến output.

## 4. Thống kê và đặc tính chuỗi thời gian — Cốt lõi

Cần hiểu:

- Mean, variance, standard deviation.
- Covariance.
- Pearson correlation.
- Autocorrelation.
- Cross-correlation.
- Lag.
- Trend.
- Seasonality.
- Stationarity và non-stationarity ở mức khái niệm.
- Distribution shift.
- Heterogeneity giữa các camera.

Ví dụ:

- Hai camera có cùng xu hướng tăng nhưng mức đếm khác nhau.
- Một camera biến động mạnh, camera khác tương đối ổn định.
- Quan hệ giữa hai camera có thể khác nhau giữa các cửa sổ.
- Tương quan mạnh không tự chứng minh có quan hệ nhân quả.

Với lag, cần phân biệt **số bước** và **số phút**. Một lag bằng 3 tương ứng ba
phút nếu sampling một phút, nhưng tương ứng 15 phút nếu sampling năm phút.

Cũng cần biết cách tính slope của một cửa sổ bằng hồi quy tuyến tính:

$$
x_\tau\approx a+b\tau.
$$

Ở đây b mô tả xu hướng tăng hoặc giảm trong lịch sử hiện có.

**Mức cần đạt:** giải thích được vì sao khoảng cách gần chưa chắc tương quan
mạnh, và tương quan mạnh chưa chắc giúp dự báo.

## 5. Chuẩn hóa dữ liệu và phạm vi fit — Cốt lõi

Cần hiểu rõ ít nhất bốn loại:

- Global standardization.
- Standardization riêng từng camera.
- Window normalization.
- Feature normalization bên trong mạng, như LayerNorm.

Global standardization:

$$
x^g_{i,t,c}=\frac{x_{i,t,c}-\mu_c}{\sigma_c}.
$$

Trong plan, mean và std này được fit bằng camera và thời gian được phép dùng
để training.

Window normalization:

$$
m_{i,c}=\operatorname{mean}_{t}(x^g_{i,t,c}),
$$

$$
s_{i,c}=\max\left(\operatorname{std}_{t}(x^g_{i,t,c}),\epsilon\right),
$$

$$
u_{i,t,c}=\frac{x^g_{i,t,c}-m_{i,c}}{s_{i,c}}.
$$

Cần hiểu:

- Thống kê fit toàn cục khác với thống kê tính từ input tại origin.
- Vì sao thống kê toàn chuỗi camera test có thể làm sai điều kiện đánh giá.
- Vì sao cần epsilon.
- Chuỗi hằng sẽ được xử lý thế nào.
- Chuẩn hóa có thể làm mất thông tin mức đếm.
- Cách giữ lại mức đếm ở một nhánh đặc trưng riêng.
- Inverse transform khi xuất dự báo.

Đọc thêm **RevIN** để phân biệt phép chuẩn hóa đầu vào với một phương pháp
chuẩn hóa–khôi phục đầu ra hoàn chỉnh.

**Mức cần đạt:** chỉ ra chính xác mỗi mean/std trong pipeline được tính từ dữ
liệu nào và sử dụng ở đâu.

## 6. Neural network, tham số dùng chung và encoder–decoder — Cốt lõi

Các thành phần cần hiểu:

- Linear layer.
- MLP.
- Activation: ReLU, GELU, sigmoid, tanh.
- Encoder.
- Latent representation / embedding.
- Decoder / prediction head.
- Residual connection.
- Dropout.
- LayerNorm.
- Parameter sharing.

Đặc biệt cần phân biệt:

- **Learned parameters:** trọng số được optimizer cập nhật.
- **Runtime inputs:** dữ liệu và graph của lần inference.
- **Buffers:** trạng thái được lưu cùng module nhưng không nhất thiết được học.

Adjacency có shape `[N,N]` không tự làm mô hình mất tính inductive. Vấn đề là
adjacency đó được tạo và sử dụng thế nào, và có tham số riêng gắn với từng node
hay không.

Cần kiểm tra những chỗ có thể cố định N:

- Embedding table theo ID.
- Linear layer flatten toàn bộ camera.
- Affine weights của normalization chứa chiều node.
- Prediction head riêng cho từng camera.
- Kiểm tra shape cứng trong wrapper.

**Mức cần đạt:** nhìn một module và xác định được nó có nhận số camera thay đổi
hay không.

## 7. Gradient, backpropagation và tối ưu hóa — Cốt lõi

Cần nắm:

- Loss function.
- Gradient.
- Chain rule.
- Backpropagation.
- Computational graph.
- Gradient descent.
- Adam.
- Learning rate.
- Weight decay.
- Gradient clipping.
- Batch size.
- Gradient accumulation.
- Learning-rate scheduler.
- Early stopping.
- Overfitting và underfitting.

Phải phân biệt:

- Training loss giảm.
- Validation performance tốt hơn.
- Khả năng tổng quát hóa sang camera mới tốt hơn.

Ba điều này không đồng nghĩa.

Cũng cần hiểu tác dụng của:

- `train()` và `eval()`.
- Freezing parameters.
- Tắt theo dõi gradient.
- Khôi phục optimizer và RNG khi resume.

**Mức cần đạt:** xác định được loss đang cập nhật module nào và tại sao một
module không nhận gradient.

## 8. Temporal encoder: GRU và TCN — Cốt lõi

Để hiểu SC-SAMG, cần nắm GRU:

- Hidden state.
- Update gate.
- Reset gate.
- Cách tóm tắt một chuỗi thành vector.
- Hạn chế tính tuần tự của recurrent computation.

Để triển khai E0/E1, cần nắm TCN:

- Convolution một chiều.
- Causal convolution.
- Dilation.
- Padding.
- Residual block.
- Receptive field.
- Lấy hidden state cuối hoặc pooling.

Với cấu hình trong plan:

- Kernel size k=3.
- Dilation 1, 2, 4, 8.
- Hai convolution mỗi block.

Receptive field:

$$
R=1+2(k-1)(1+2+4+8)=61.
$$

Cần biết tự suy ra con số này, vì nó giải thích được encoder có nhìn đủ lịch
sử 60 phút hay không.

**Mức cần đạt:** vẽ được các mốc input ảnh hưởng đến hidden state cuối của TCN.

## 9. Lý thuyết đồ thị và biểu diễn graph — Cốt lõi

Cần nắm:

- Node, edge.
- Directed / undirected graph.
- Weighted graph.
- Adjacency matrix.
- Edge list.
- Degree.
- Self-loop.
- Connected component.
- Isolated node.
- Path.
- k-hop neighborhood.
- Induced subgraph.
- k-nearest-neighbor graph.

Ba khái niệm trong hệ thống phải phân biệt:

- **Prior graph:** quan hệ có sẵn, ví dụ khoảng cách.
- **Candidate graph:** những cặp camera được phép tính quan hệ.
- **Learned graph:** trọng số phụ thuộc dự báo do model tạo ra.

Ví dụ: nếu candidate graph chỉ có camera lân cận, scorer không thể tự tạo cạnh
đến một camera nằm ngoài tập ứng viên đó.

Cần hiểu thêm:

- Cắt graph xuống 20 camera khác với xây lại kNN trên 20 camera.
- Thêm camera có thể làm thay đổi tập hàng xóm nếu xây lại graph.
- Thứ tự camera trong tensor phải khớp với adjacency.
- Cạnh có hướng trong learned graph không tự mang nghĩa hướng xe chạy.

**Mức cần đạt:** tự xây một graph nhỏ, lấy graph con và cập nhật mapping khi thêm
node.

## 10. Graph Neural Network và message passing — Cốt lõi

Công thức cơ bản:

$$
m_i=\sum_{j\in\mathcal N(i)}a_{ij}Wz_j,
$$

$$
h_i=\operatorname{Update}(z_i,m_i).
$$

Cần hiểu:

- Message là gì.
- Aggregation là gì.
- Update là gì.
- Vì sao cùng W có thể dùng cho nhiều camera.
- Sum, mean và weighted aggregation khác nhau thế nào.
- Self-loop giữ thông tin camera hiện tại ra sao.
- Residual connection trong graph block.
- Oversmoothing ở mức khái niệm.

Hai tính chất đặc biệt quan trọng:

**Permutation equivariance:** đổi thứ tự camera và graph tương ứng thì output
phải đổi theo cùng thứ tự.

$$
f(PX,PAP^\top)=Pf(X,A).
$$

Trong công thức này P là ma trận hoán vị.

**Locality:** mô hình chỉ trao đổi thông tin trong một phạm vi graph xác định
nếu không có thành phần toàn cục phá vỡ tính chất đó.

Hai graph layers không tự bảo đảm locality hai hop nếu còn có global pooling
hoặc dense attention trên toàn mạng.

**Mức cần đạt:** giải thích được camera mới nào có thể ảnh hưởng đến dự báo của
một camera cũ.

## 11. Attention và graph learner — Cốt lõi

Cần hiểu:

- Query, key, value.
- Dot-product similarity.
- Scaling theo căn bậc hai của D.
- Softmax.
- Attention mask.
- Row normalization.
- Attention temperature.
- Asymmetric affinity.

Scorer trong plan:

$$
q_i=W_qz_i,\qquad k_j=W_kz_j,
$$

$$
s_{ij}=\frac{q_i^\top k_j}{\sqrt D},
$$

$$
B_{ij}=\operatorname{softmax}_{j\in\mathcal C(i)}(s_{ij}).
$$

Cần biết:

- Vì sao B_ij có thể khác B_ji.
- Softmax được thực hiện trên chiều nào.
- Tập candidate thay đổi thì trọng số có thể thay đổi ra sao.
- Vì sao attention weight không phải bằng chứng nhân quả.
- Sự khác biệt giữa graph tĩnh sau training và graph tính lại theo từng cửa sổ.

**Mức cần đạt:** tự tính adjacency cho một ví dụ ba camera và giải thích từng
hàng.

## 12. Gate, fusion và chuẩn hóa lại cạnh — Cốt lõi

Plan có hai cơ chế cần hiểu.

G0 dùng gate toàn cohort:

$$
A_{ij}=\gamma B_{ij}+(1-\gamma)P_{ij}.
$$

Nếu B, P đều có tổng hàng bằng 1 và cùng một gamma dùng cho toàn hàng, tổng
hàng của A vẫn bằng 1. P ở mục này là prior adjacency đã chuẩn hóa.

G1 dùng gate riêng từng cạnh:

$$
w_{ij}=g_{ij}B_{ij}+(1-g_{ij})P_{ij},
$$

$$
A_{ij}=\frac{w_{ij}}{\sum_r w_{ir}}.
$$

Lúc này phải chuẩn hóa lại.

Ví dụ:

$$
P=(0.8,0.2),\quad B=(0.3,0.7),\quad g=(0.9,0.1).
$$

Kết quả trước chuẩn hóa:

$$
w=(0.35,0.25),
$$

có tổng bằng 0.6, không phải 1.

Cần nắm:

- Sigmoid gate.
- Convex combination.
- Global gate, node gate và edge gate.
- Numerical stability.
- Trường hợp self-loop là cạnh duy nhất.
- Tác động của global pooling khi thêm camera.

**Mức cần đạt:** tự suy ra vì sao G0 và G1 có tính chất chuẩn hóa khác nhau.

## 13. Encoder tách shape và level — Cốt lõi

Đây là phần thiết kế E0/E1 của dự án.

Cần hiểu hai nhóm thông tin:

- **Shape:** hình dạng tăng, giảm, dao động của chuỗi.
- **Level/scale:** mức đếm và độ lớn biến động.

Trong plan:

$$
z_i^{shape}=f(U_i),
$$

$$
z_i^{level}=\operatorname{MLP}(v_i),
$$

$$
z_i^{forecast}=\operatorname{Fusion}(z_i^{shape},z_i^{level}).
$$

Các vấn đề cần suy nghĩ:

- Vì sao graph scorer ưu tiên shape.
- Vì sao decoder vẫn cần level.
- Vì sao gate được xem cả hai.
- Những camera có shape giống nhau nhưng scale khác nhau có nên trao đổi thông
  tin không.
- Những camera có level giống nhau nhưng shape khác nhau có thực sự liên quan
  không.
- Chuẩn hóa có thể loại bỏ tín hiệu dự báo hữu ích trong trường hợp nào.

Cần hiểu **affine invariance**: khi nào chuẩn hóa làm chuỗi x và ax+b có cùng
hình dạng; điều kiện a>0, std không chạm floor, và sai số số học.

**Mức cần đạt:** giải thích được E1 có thể tốt hơn E0 ở đâu, và có thể kém hơn
ở đâu.

## 14. SC-SAMG và meta-learning — Kiến trúc cốt lõi, triển khai mở rộng

Để đọc SC-SAMG, cần theo được luồng:

> Dữ liệu hỗ trợ → support encoder → biểu diễn camera → graph learner →
> forecaster → adaptation.

Paper sử dụng thống kê và GRU cho encoder, sinh embedding thay cho lookup theo
ID, rồi dùng FO-MAML để thích nghi các thành phần. Đây là chế độ có cập nhật
trọng số. [SC-SAMG](https://www.mdpi.com/1424-8220/26/15/4995).

Các kiến thức meta-learning cần học thêm:

- Task distribution.
- Episode.
- Support set.
- Query set.
- Inner loop.
- Outer loop.
- Meta-initialization.
- MAML.
- First-order approximation.

Inner update:

$$
\theta'=\theta-\alpha\nabla_\theta\mathcal L_{support}(\theta).
$$

Outer objective:

$$
\min_\theta\mathcal L_{query}(\theta').
$$

Cần hiểu:

- Inner loop học gì.
- Outer loop học gì.
- Vì sao task có thể được tạo từ các nhóm camera.
- Support phải có trước query theo thời gian.
- Vì sao support có 60 phút input chưa đủ để tạo một cửa sổ supervised 60→60
  nằm hoàn toàn trong quá khứ.
- Vì sao zero-shot của dự án không cần inner-loop adaptation.

**Mức cần đạt:** phân biệt được mô hình tính lại graph bằng input mới với mô
hình cập nhật trọng số bằng dữ liệu hỗ trợ.

## 15. Transformer trước khi học encoder LLM — Nhánh LLM

Cần nắm:

- Token.
- Token embedding.
- Positional information.
- Self-attention.
- Multi-head attention.
- Feed-forward network.
- Residual connection.
- Normalization.
- Causal attention mask.
- Hidden states.
- Context length.
- Pooling.

Phải phân biệt:

- Mô hình ngôn ngữ sinh token văn bản.
- Backbone Transformer tạo hidden states.
- Prediction head dùng hidden states để dự báo số.

Trong thiết kế của dự án, output cuối không cần là văn bản. Nó là tensor dự báo.

Cũng cần hiểu rằng:

- Token embedding của backbone LLM là một thành phần pretrained hợp lệ.
- Camera-ID embedding học riêng là một vấn đề khác.
- Không dùng camera-ID embedding không có nghĩa là cấm mọi embedding trong mạng.

**Mức cần đạt:** mô tả được đường đi từ một dãy embeddings qua Transformer đến
một vector biểu diễn.

## 16. Căn chỉnh time series với LLM — Nhánh LLM

Đây là phần khó nhất của encoder E2.

Cần học:

- Numerical patching.
- Patch embedding.
- Input projection.
- Reprogramming adapter.
- Cross-attention.
- Text prototypes.
- Modality alignment.
- Prefix / prompt embedding.
- Projection về latent dimension của forecaster.

Luồng shape:

```text
[B,N,60,4]
→ [B*N,60,4]
→ [B*N,12,20]
→ [B*N,12,D_llm]
→ LLM hidden states
→ [B,N,64]
```

Ở đây mỗi patch chứa:

$$
5\text{ phút}\times4\text{ nhóm xe}=20\text{ giá trị}.
$$

Cần trả lời được:

- Vì sao không mặc định numerical vector sau một linear layer sẽ phù hợp với
  pretrained LLM.
- Adapter học nhiệm vụ gì.
- Text prototypes có vai trò gì.
- Vì sao mỗi camera là một sequence độc lập trong batch.
- Quan hệ giữa camera được đưa vào ở bước nào.
- LLM có thực sự nhận thông tin khác TCN hay chỉ khác backbone.

[Time-LLM](https://arxiv.org/abs/2310.01728) là tài liệu để hiểu numerical
reprogramming, nhưng thiết kế của dự án vẫn cần đánh giá riêng trên camera
chưa thấy.

**Mức cần đạt:** tự vẽ được kiến trúc E2 với đầy đủ shape và module được train.

## 17. Frozen backbone, adapter và LoRA — Nhánh LLM

Cần phân biệt:

- Full fine-tuning.
- Frozen backbone.
- Adapter training.
- LoRA.
- Total parameters.
- Trainable parameters.

LoRA biểu diễn cập nhật trọng số bằng hai ma trận hạng thấp:

$$
W'=W+\Delta W,\qquad\Delta W=BA.
$$

Cần hiểu rank ảnh hưởng thế nào đến số tham số học được.

Điểm đặc biệt quan trọng với adapter trước LLM:

$$
z=F_\theta(A_\phi(x)).
$$

Dù theta đóng băng, muốn học phi vẫn cần gradient đi xuyên qua backbone:

$$
\frac{\partial\mathcal L}{\partial\phi}
=\frac{\partial\mathcal L}{\partial z}
\frac{\partial F_\theta}{\partial A_\phi}
\frac{\partial A_\phi}{\partial\phi}.
$$

Vì vậy, đóng băng backbone và tắt toàn bộ autograd là hai thao tác khác nhau.

Cần nắm thêm:

- Activation memory.
- Mixed precision.
- Gradient checkpointing.
- Microbatching.
- Gradient accumulation.
- Điều kiện được cache embeddings.
- Vì sao LoRA không loại bỏ chi phí forward của backbone.

**Mức cần đạt:** kiểm chứng adapter có gradient, backbone không đổi, và giải
thích được bộ nhớ đang dùng cho phần nào.

## 18. Thiết kế thực nghiệm và chống rò rỉ thông tin — Cốt lõi

Đây là phần quyết định kết quả có đáng tin hay không.

Cần hiểu:

- Training set.
- Development/validation set.
- Final test set.
- Chronological split.
- Camera holdout.
- Hyperparameter selection.
- Checkpoint selection.
- Data leakage.
- Fair comparison.

Protocol hai chiều của dự án:

| Chiều | Điều cần giữ |
|---|---|
| Camera | Camera kiểm thử không tham gia fit trọng số/scaler |
| Thời gian | Training trước validation trước test |
| Input tại origin | Chỉ dùng quá khứ đã biết |
| Lựa chọn mô hình | Không dựa trên kết quả final test |

Phải giải thích được cách chia:

- 16 camera để fit.
- 4 camera mới để chọn cấu hình.
- 8 camera mới để kiểm thử cuối.
- Sau khi chốt cấu hình, train lại trên 20 camera.

Cần hiểu vì sao:

- Shuffle cửa sổ trước khi chia thời gian có thể sai.
- Scaler cũng là thành phần cần kiểm soát phạm vi fit.
- Tuning nhiều lần theo test làm mất tính độc lập của test.
- Baseline và model đề xuất phải được chấm cùng camera, origin và horizon.

**Mức cần đạt:** tự lập một manifest mô tả quyền truy cập dữ liệu của từng
giai đoạn.

## 19. Ablation, đối chứng và tính mới — Cốt lõi

Cần hiểu thiết kế factorial 2×2:

| | G0 | G1 |
|---|---|---|
| E0 | Control | Tác động graph learner |
| E1 | Tác động encoder | Tác động kết hợp |

Cần phân biệt:

- Cải thiện do encoder.
- Cải thiện do graph learner.
- Cải thiện do hai thành phần tương tác.
- Cải thiện do tăng số tham số.
- Cải thiện do thêm thông tin đầu vào.
- Cải thiện do ngân sách tuning lớn hơn.

Với LLM, cần hiểu vai trò của từng đối chứng:

- TCN: model temporal nhỏ.
- Attention nhỏ: kiểm tra lợi ích của attention/patching.
- Pretrained LLM: pipeline đang đề xuất.
- Random backbone cùng kiến trúc: giúp kiểm tra phần đóng góp của pretraining.

Về nghiên cứu, cần phân biệt:

- Bài toán mới.
- Phương pháp mới.
- Tổ hợp thành phần.
- Tối ưu implementation.
- Protocol đánh giá.
- Kết quả thực nghiệm trên dữ liệu mới.

**Mức cần đạt:** với mỗi tuyên bố trong báo cáo, chỉ ra được thí nghiệm nào
hỗ trợ tuyên bố đó.

## 20. Metrics và thống kê kết quả — Cốt lõi

Cần nắm:

$$
MAE=\frac1M\sum_{r=1}^{M}|y_r-\hat y_r|,
$$

$$
RMSE=\sqrt{\frac1M\sum_{r=1}^{M}(y_r-\hat y_r)^2}.
$$

Phải biết:

- MAE diễn giải thế nào trong đơn vị dữ liệu.
- RMSE nhạy với lỗi lớn hơn MAE ra sao.
- Exact-lead metric khác mean-horizon metric.
- Macro-average theo camera khác gộp mọi điểm rồi tính metric.
- Sai số từng nhóm xe khác sai số tổng các nhóm.
- Mean/std giữa seeds có ý nghĩa gì.
- Training seed khác node-split seed.
- Statistical significance khác practical improvement.

Một điểm cần tự chứng minh:

$$
\left|\sum_c e_c\right|\le\sum_c|e_c|.
$$

Do đó, cộng MAE từng nhóm xe không cho ra MAE của tổng xe nói chung; hai đại
lượng có thể bằng nhau trong trường hợp đặc biệt.

Về độ tin cậy:

- Các cửa sổ chồng lấn có phụ thuộc thời gian.
- Không coi mọi điểm dự báo là mẫu độc lập.
- Hiểu ý tưởng paired comparison và block bootstrap.
- Không diễn giải kết quả vài ngày thành bảo đảm dài hạn.

**Mức cần đạt:** tự tính lại bảng metrics từ prediction artifacts.

## 21. Độ phức tạp, benchmark và kiểm chứng implementation — Cốt lõi

Nhánh LLM cần hiểu nhóm này sâu hơn.

Cần phân biệt:

- Độ phức tạp lý thuyết.
- Thời gian chạy thực tế.
- Bộ nhớ.
- Throughput.
- Latency.
- p50 và p95.
- Warm-up.
- CPU/GPU synchronization.

Với graph dense, số cặp tăng theo N². Với candidate graph thưa và degree được
giới hạn, số cạnh có thể tăng theo Nk.

Từ 28 lên 144 camera:

- Số node tăng khoảng 5.14 lần.
- Số cặp dense tăng khoảng 26.45 lần, tính theo N².

Đây là tỷ lệ số lượng phép tương tác, không phải dự báo chính xác tốc độ chạy.

Cần hiểu:

- Dense adjacency rồi mask vẫn có thể giữ chi phí bậc hai.
- Sparse edge scoring phải tránh tính mọi cặp ngay từ đầu.
- Chi phí xây candidate graph phải được tính riêng.
- Chia camera thành batch trong encoder khác với chia graph thành các phần
  độc lập.
- Cắt graph thành từng phần có thể làm mất quan hệ cần thiết.

Các kiểm tra implementation nên hiểu và tự viết được:

- Permutation equivariance.
- Input với số camera khác nhau.
- Camera cô lập.
- Chuỗi hằng.
- Tổng hàng adjacency.
- Sparse/dense reference parity.
- Gradient tới adapter.
- Save/load checkpoint.
- Hash trọng số trước/sau inference.
- Đúng mapping camera trong output.

**Mức cần đạt:** phân biệt một lỗi implementation với một giả thuyết mô hình
không hiệu quả.

## 22. Tái lập thực nghiệm và đưa model vào hệ thống — Cốt lõi ở mức vận hành

Cần biết mỗi checkpoint phụ thuộc vào:

- Dataset version.
- Node split.
- Time split.
- Feature/class order.
- Scaler.
- Graph context.
- Model configuration.
- Code version.
- Random seed.
- Backbone/tokenizer revision nếu có LLM.

Cần phân biệt:

- Training cohort.
- Inference cohort.
- Training graph.
- Runtime graph.
- Model weights.
- Runtime node mapping.

Khi thêm camera, cần giải thích được:

1. Dữ liệu camera mới được đưa vào tensor thế nào.
2. Graph context được cập nhật thế nào.
3. Module nào tính embedding mới.
4. Có thay trọng số không.
5. Output được gắn lại camera ID thế nào.
6. Chi phí inference tăng ở đâu.

Trong hệ thống hiện tại, cũng cần hiểu ranh giới trách nhiệm:

- Kafka vận chuyển sự kiện.
- Spark xử lý/aggregate dữ liệu.
- Forecast worker chạy mô hình.
- API cung cấp dự báo.
- Artifact storage giữ phiên bản và bằng chứng thực nghiệm.

**Mức cần đạt:** tái hiện được một run và giải thích được cách cùng checkpoint
phục vụ cohort mới.

## 23. Thứ tự học theo các mốc năng lực

| Mốc | Nhóm kiến thức | Sản phẩm để tự kiểm tra |
|---|---|---|
| 1. Phát biểu đúng bài toán | 1–2 | Viết một trang định nghĩa input, output, camera mới và quyền dùng dữ liệu |
| 2. Đọc được mọi công thức | 3–7 | Tính tay normalization và kiểm tra tensor shapes |
| 3. Hiểu bản inductive nhỏ | 8–13 | Vẽ TCN → embeddings → graph learner → forecast |
| 4. Thiết kế thực nghiệm đúng | 18–20 | Lập protocol 16/4/8 và bảng ablation |
| 5. Hiểu SC-SAMG | 14 | Vẽ support/query và inner/outer loop |
| 6. Thực nghiệm LLM | 15–17 | Vẽ E2, đánh dấu module frozen/trainable và đường gradient |
| 7. Hoàn thiện bằng chứng | 21–22 | Benchmark và tái hiện kết quả từ artifacts |

Với mục tiêu hiện tại, nên nắm chắc bản inductive TCN và protocol đánh giá
trước, rồi mới đưa LLM vào cùng khung đối chứng. Như vậy, khi kết quả thay đổi,
có cơ sở xác định nguyên nhân.

## 24. Câu hỏi tự kiểm tra trước khi bảo vệ

1. Vì sao model nhận được số camera thay đổi?
2. Vì sao điều đó chưa bảo đảm dự báo tốt ở camera mới?
3. Camera chưa tham gia training được phép cung cấp dữ liệu gì?
4. Embedding của camera mới được tạo ra bằng cách nào?
5. Graph learner đang học quan hệ vật lý hay quan hệ hữu ích cho dự báo?
6. Tại sao encoder cần giữ riêng shape và level?
7. Tại sao edge gate phải chuẩn hóa lại?
8. Thêm một camera có thể ảnh hưởng đến camera cũ qua những đường nào?
9. LLM học thêm điều gì so với TCN hoặc attention nhỏ?
10. Frozen LLM vẫn cần gradient xuyên qua trong trường hợp nào?
11. SC-SAMG khác chế độ zero-shot của dự án ở đâu?
12. Vì sao phải tách camera development khỏi camera test?
13. Thí nghiệm nào chứng minh tác dụng riêng của encoder và graph learner?
14. Nếu LLM không tốt hơn model nhỏ, kết luận nghiên cứu là gì?
15. Kết quả 20→28 cho phép khẳng định điều gì, và chưa cho phép khẳng định
    điều gì về 144 camera?
