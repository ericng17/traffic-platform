# Benchmark chuyển giữa hai mạng camera độc lập: 28 nguồn → 138 đích

Ngày thiết kế: 2026-12-17. Cấu hình: [cross-network-28-to-138.yaml](../../config/experiments/cross-network-28-to-138.yaml).
Trạng thái: **thiết kế cấu hình; chưa có runner hoặc kết quả cho các model mới**.
Chưa train lại STGCN, encoder hoặc graph learner trong bước này.

Tài liệu này thay thế phạm vi thí nghiệm chính 20→28 trong các plan encoder/inductive
trước đây. Chia camera nguồn 20/8 chỉ còn là bước development để lựa chọn cấu hình.
Thí nghiệm cuối dùng toàn bộ 28 camera nguồn để train và toàn bộ graph 138 camera
đích để inference. Không trộn lịch sử hoặc nối cạnh giữa hai mạng.

## 1. Điều cần chứng minh và những điều chưa biết

Giả thuyết cần kiểm tra: một encoder và bộ tính quan hệ dùng chung, chỉ học từ
mạng nguồn, có giảm sai số trên mạng đích so với các mô hình được hưởng cùng dữ
liệu huấn luyện, chuẩn hóa và thông tin graph hay không?

Các kết quả pilot đã xem tạo động lực thực nghiệm, không định trước kết luận:

| Pilot 482.784 ảnh, horizon 60 | MAE |
|---|---:|
| Persistence | 4,928 |
| Checkpoint STGCN cũ + pooled scaler nguồn + graph 138 | 5,718 |
| Cùng checkpoint + scaler từ 1 giờ lịch sử đích + graph 138 | 3,685 |
| Cùng checkpoint + scaler đích + identity graph | 4,077 |

Pilot cho thấy có khoảng cách khi chuyển checkpoint, nhưng chưa xác định nguyên
nhân. Việc đổi scaler đã cải thiện lớn, nên không thể quy sai số của cấu hình đầu
cho việc thiếu encoder mới hoặc graph learner. STGCN hiện có đã nhận được số node
khác bằng cách thay supports; hỗ trợ shape linh hoạt tự nó không phải đóng góp mới.

Hai cohort không trùng camera ID. Tuy nhiên cả hai đều ở TP.HCM và cùng dùng count
từ quy trình YOLO. Điều đã xác lập là **chuyển giữa hai graph camera riêng biệt
trong cùng hệ thống dữ liệu**. Muốn tuyên bố chuyển sang khu vực khác hẳn hoặc
thành phố khác phải có audit vị trí và một cặp mạng/dataset phù hợp.

## 2. Quyền truy cập dữ liệu

| Thời điểm | Dữ liệu được dùng |
|---|---|
| Fit trọng số | Chỉ camera nguồn, thời gian train nguồn |
| Chọn cấu hình/checkpoint | Chỉ development nguồn |
| Fit shared scaler | Chỉ camera đang được fit, thời gian train nguồn |
| Dự báo trên graph đích | 60 phút quá khứ của node đích và metadata graph đích theo track đã định |
| Chấm điểm | Tương lai đích, chỉ để tính metric |

Lúc chạy trên D/E/F/G chỉ tồn tại graph D/E/F/G. Không cần A/B/C hoạt động, không
đưa A/B/C vào message passing, không chuyển ma trận cạnh nguồn thành cạnh nối
sang đích. Encoder tính biểu diễn từ input của mỗi node; graph learner áp dụng
hàm tính cạnh đã học cho các cặp node trong graph đích.

Static graph đích chỉ được đưa vào bước inference, theo cùng quyền truy cập cho
mọi model graph-aware. Không dùng target histories, target graph hoặc metric
target để lựa chọn kiến trúc. Các thống kê tính từ đúng cửa sổ input là phép tính
lúc inference; phải khai báo và cho các đối chứng tương ứng cùng quyền sử dụng.

## 3. Hai tầng so sánh

### Tầng vận hành: tái sử dụng checkpoint đang có

Giữ checkpoint STGCN best epoch 66, hai cách scaling source-pooled và calibration
đích 60 phút, kèm persistence. Tầng này nối trực tiếp với pilot. Không dùng riêng
tầng này để kết luận encoder mới tốt hơn kiến trúc STGCN vì normalization lúc
training của checkpoint cũ là per-node, còn khi transfer dùng pooled source.

### Tầng kiểm soát: mọi model học từ cùng nguồn

| ID | Mô hình | Câu hỏi |
|---|---|---|
| STGCN-shared | Train lại STGCN với scaler nguồn dùng chung | Loại bỏ mismatch scaler của checkpoint cũ có giải quyết vấn đề chưa? |
| STGCN-window | Cùng STGCN, normalization từ 60 phút input, dùng từ train đến test | Chỉ đổi normalization có đạt lợi ích tương tự encoder đề xuất không? |
| Temporal-only | Encoder E0, graph identity, cùng họ decoder | Chỉ cần quy luật thời gian từng camera đã đủ chưa? |
| E0–G0 | Encoder TCN thông thường + graph cố định | Mốc của phép ablation |
| E1–G0 | Encoder đề xuất + graph cố định | Đổi encoder giúp bao nhiêu khi graph không đổi? |
| E0–G1 | Encoder thông thường + graph learner | Đổi graph giúp bao nhiêu khi encoder không đổi? |
| E1–G1 | Encoder đề xuất + graph learner | Hai thành phần kết hợp hoạt động ra sao? |

E0 vẫn là một encoder; không gọi cấu hình đó là “không có encoder”. Bốn model
E/G dùng cùng họ backbone, decoder, số chiều biểu diễn, loss, dữ liệu và ngân sách
lựa chọn. E1 tách nhánh shape và level từ 60 phút input; G1 tính quan hệ bằng
scorer dùng chung, không có bảng embedding theo ID hay parameter chứa số node.

STGCN-shared dùng implementation STGCN hiện có nhưng được train lại bằng input
đã chuẩn hóa toàn cục. STGCN-window là đối chứng normalization, không phải sửa
scaler tùy tiện cho checkpoint cũ sau khi train.

G1 xét các cặp trong graph runtime, lấy top-k=4 và self-loop, rồi kết hợp prior
cố định bằng gate dùng chung. Vì vậy có thể tạo cạnh ngoài prior; một model chỉ
gate trọng số trên cạnh prior phải được mô tả là reweighting, không phải discovery
cạnh mới. Cạnh học được là quan hệ hữu ích cho forecast, không chứng minh xe đi
từ camera này sang camera kia hoặc quan hệ nhân quả giao thông.

Nếu E1/G1 làm tăng nhiều tham số, bổ sung E0–G0 rộng hơn ở ngân sách tương đương.
Không quy lợi ích của model lớn hơn hoàn toàn cho thiết kế module.

## 4. Kiểm soát normalization và graph recipe

Track chính dùng shared scaler shape `[4]` fit trên source train, std tối thiểu
1 trong đơn vị count. Cùng scaler được áp dụng cho source và target. Rebuild input
nhân quả bằng LOCF từ chuỗi đơn vị gốc để các model được train lại có cùng pipeline;
giữ nguyên labels và masks nguồn. Không mang các thống kê per-node của nguồn
sang làm đặc trưng nhận dạng node mới.

Track window normalization tính mean/std riêng trên chính 60 phút input tại mỗi
origin, dùng cùng quy tắc lúc train và infer, rồi inverse prediction bằng đúng
thống kê của input đó. Nó không fit tham số bằng tương lai. Các model được so ở
track này phải có cùng quyền truy cập thống kê cửa sổ.

Track calibration 60 phút cố định là sensitivity về triển khai, chấm riêng.
Calibration xảy ra trước toàn bộ target test; giữ scaler cố định sau đó. Không
gộp kết quả calibration với track không fit thống kê trên target.

Các graph nguồn và đích có thể khác topology tự nhiên. Tuy nhiên cần cố định
cách xây prior để tránh thay cả recipe khi đổi mạng: kNN4 trên walking distances,
symmetrize union, Gaussian sigma=852.2374593838192 m từ metadata hình học nguồn,
không distance cap. Rebuild riêng cho tập fit, dev, source đầy đủ và target. Pin
graph hash trước khi chạy. Graph connected 358 cạnh cũ của target dành cho tái lập
legacy/sensitivity; không âm thầm gọi nó là graph có cùng recipe nguồn.

Mỗi model graph-aware được cấp cùng prior trong cùng phép so sánh. Learned graph
phải được sinh bằng cùng trọng số trên source và target; không tối ưu top-k,
sigma hoặc gate bằng metric đích. Với Chebyshev backbone cần chốt đối xứng và
normalization phù hợp trước khi dựng supports; với message passing cần ghi rõ
chiều và normalization, không đổi cách này giữa các cell của ablation.

## 5. Chọn cấu hình hoàn toàn trên nguồn

Development: pin 20 fit / 8 dev bằng PCG64 seed 20261217; ID cụ thể nằm trong
node manifest. Fit 20 camera trên `[0,27755)`. Validate trên graph riêng của 8
camera ở `[27755,33702)`, không kèm lịch sử của 20 camera fit. Đây là mô phỏng
chuyển sang graph khác ở bên trong source, chưa phải test đích.

Chọn cấu hình và epoch bằng macro MAE tổng xe, trung bình các horizon 15/30/60,
chỉ trên source dev. Ngân sách tối đa 4 cấu hình/variant, 100 epoch, patience 15.
Training seed development 42. Không dùng đích để tìm cấu hình thắng.

Final fit: khởi tạo lại và train trên toàn bộ 28 camera, chỉ khoảng train nguồn,
với số epoch E đã chốt cho variant từ development. Lặp seeds 17,42,2026; báo mọi
seed và mean/std. Fit lại shared scaler chỉ bằng source train 28 camera. Source
test `[33702,39650)` là mốc tham khảo trong domain, không tham gia chọn lại model.

## 6. Pilot đã xem và tập xác nhận mới

Snapshot 482.784 ảnh và hai block đã chấm là **exploratory/pilot đã xem**. Sau khi
thấy các kết quả đó rồi thiết kế module, không thể gọi lại chúng là test độc lập.
Có thể dùng để kiểm tra luồng inference, tái lập số cũ và phân tích thăm dò; mọi
thay đổi dựa trên pilot phải được ghi lại.

Cấu hình đặt trước một khoảng dự kiến cho đánh giá mới: target minute-end từ
`2026-12-17T00:00Z` đến trước `2026-12-20T00:00Z`, calibration `23:00–23:59Z`
ngày 16/12. Khoảng này **chỉ hợp lệ nếu chưa được xem kết quả để phát triển/chọn
model**. Nếu đã xem ở một luồng công việc khác, phải chốt một khoảng mới trước
khi đọc kết quả. Đây là thiết kế đang chờ dữ liệu và audit, không phải xác nhận
đã có một test sạch.

Origin cách 5 phút, tương lai 60 phút phải nằm trọn trong khoảng test. Mỗi phút
input/future phải đạt độ phủ tối thiểu 90% graph nodes theo mask tương ứng. Chọn
origin theo availability, không theo sai số hoặc lưu lượng thuận lợi. Mọi model
dùng cùng origin list; không ghép hai block gián đoạn thành một cửa sổ giả liên tục.
Pin snapshot, manifest parts và origin list để count mới không thay test giữa run.

Nếu chưa đủ dữ liệu, báo chưa đủ hoặc exploratory. Không dịch khoảng test sau
khi xem score để làm mô hình đẹp hơn. Mức dữ liệu cho kết quả ban đầu là tối thiểu
24 giờ có thể chấm; ba ngày vẫn còn ngắn cho khẳng định mạnh. Đánh giá xác nhận
với uncertainty yêu cầu ít nhất bảy ngày độc lập theo ngày trong cấu hình.

## 7. Metric và tiêu chí phản biện

Endpoint chính: macro MAE tổng 4 nhóm xe tại horizon 60 trong đơn vị gốc. Báo thêm
15/30 phút, per-class MAE, pooled MAE, RMSE, WAPE, tỷ lệ dự báo thành công, mỗi
camera, mỗi ngày/block, và skill `1 - MAE_model / MAE_persistence`. Không so raw
MAE giữa ngày/cohort khác nhau rồi quy chênh lệch hoàn toàn cho model.

Cửa sổ dự báo chồng lấn và các camera tương quan. Khi đủ số ngày, bootstrap theo
khối ngày, giữ toàn bộ camera/origins và cặp dự báo giữa phương pháp cùng nhau.
Không coi hàng chục nghìn camera-phút là hàng chục nghìn mẫu độc lập. Khi chỉ
có vài ngày, báo chênh lệch theo block và giới hạn, không tuyên bố ý nghĩa thống kê.

Mốc giảm MAE 5% được chọn trước làm tiêu chí lợi ích thực tế để quyết định có
tiếp tục module hay không; đây không phải ngưỡng ý nghĩa thống kê và chưa phải
kết quả đạt được. Các diễn giải có thể bác bỏ đề xuất:

| Kết quả có thể xảy ra | Điều được phép kết luận |
|---|---|
| STGCN-shared xóa phần lớn khoảng cách | Mismatch preprocessing giải thích được lỗi cũ; động lực thêm module yếu đi |
| STGCN-window ngang E1–G1 | Chưa chứng minh cần encoder phức tạp; ưu tiên normalization đơn giản |
| Temporal-only ngang graph models | Chưa có bằng chứng cần message passing cho test này |
| E1–G1 không hơn E1–G0 | Chưa chứng minh graph learner tạo lợi ích |
| E1–G1 không hơn E0–G1 | Chưa chứng minh encoder đề xuất tạo lợi ích |
| E1–G1 chỉ thắng ở một seed/block | Kết quả chưa ổn định, không chọn riêng seed/block thắng |
| E1–G1 tốt hơn tất cả controls, ổn định, chi phí hợp lý | Có bằng chứng cho phương án trên cặp source-target đã đánh giá |

Full model tốt hơn từng thành phần không tự chứng minh hai thành phần có synergy.
Nếu cần phân tích tương tác, tính paired factorial contrast trên MAE:
`M11 - M10 - M01 + M00`, kèm uncertainty phù hợp và giới hạn ngân sách model.
Đừng suy ra “độ chính xác tốt hơn nghĩa là graph học đúng quan hệ vật lý”.

## 8. Độ tổng quát và động lực nghiên cứu

Protocol đủ cụ thể để kiểm tra giả thuyết chuyển mạng và phân tách một số nguồn
cải thiện. Nó không đảm bảo module có ích, không tự chứng minh tính mới, và một
cặp graph chưa chứng minh tổng quát trên nhiều địa điểm.

Mở rộng thuyết phục nhất là một cặp mạng độc lập thứ hai, ưu tiên vùng địa lý hoặc
đặc tính giao thông khác. Nếu chỉ có cặp 28→138, giới hạn tuyên bố đúng phạm vi
đó. Mô hình không thể suy ra quan hệ dự báo ở một nơi hoàn toàn khác nếu lịch sử
60 phút và metadata được cung cấp không chứa đủ thông tin hữu ích.

Thành công nghiên cứu gồm cả kết quả âm: có thể phát hiện normalization đơn giản
đã đủ, hoặc graph learner không ổn định. Benchmark được thiết kế để các khả năng
này có cơ hội xuất hiện, thay vì tạo một bài test chắc chắn làm module mới thắng.

## 9. Artifact và thứ tự triển khai

1. Hoàn tất audit phạm vi địa lý, pin node IDs, graph recipe và target snapshot.
2. Làm adapter input/masks/scaler dùng chung; chốt origins trước metric.
3. Train source-only STGCN-shared và STGCN-window, cùng persistence/temporal-only.
4. Triển khai E0/E1 và G0/G1 trên cùng backbone/head; chạy factorial.
5. Khóa cấu hình bằng source development, final-fit ba seeds, chấm target đã giữ.
6. Lưu predictions theo origin/node/class, metrics/masks, latency/VRAM, seed logs,
   checkpoint, code/config/scaler/graph hashes và digest learned tensors trước/sau.

Cấu hình là hợp đồng nghiên cứu cho runner sẽ xây; chưa có lệnh train mới có thể
thực thi chỉ bằng file YAML này. Không phát sinh job GPU hoặc thay deployment
inference khi tạo tài liệu và cấu hình.
