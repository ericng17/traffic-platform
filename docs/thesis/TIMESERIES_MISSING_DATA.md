# Tiền xử lý và điền khuyết dữ liệu chuỗi thời gian giao thông

## Phạm vi dữ liệu và các phiên bản xử lý

Dữ liệu đếm phương tiện từ ảnh được thu thập theo từng camera và dấu thời gian chụp ảnh. Chuỗi quan sát có thể không liên tục do quá trình thu thập, khả năng truy xuất ảnh hoặc trạng thái xử lý. Để hình thành đầu vào phù hợp cho mô hình dự báo, hệ thống thực hiện nhận diện các khoảng thời gian chưa có quan sát và tái dựng giá trị theo một chính sách được xác định trước. Các giá trị quan sát được giữ lại; phương pháp tạo giá trị bổ sung và trạng thái quan sát được lưu trong metadata.

Trong quá trình thực nghiệm, hai sản phẩm tiền xử lý khác nhau được xây dựng từ dữ liệu YOLOv8 của mạng 28 camera. Sản phẩm thứ nhất là bản tái dựng hồi cứu trên trục thời gian gần nhịp thu thập gốc. Sản phẩm thứ hai là bộ dữ liệu một phút dùng cho huấn luyện STGCN, DCRNN và GraphWaveNet. Hai sản phẩm không sử dụng cùng một cơ chế điền khuyết: bản hồi cứu có thể sử dụng quan sát ở hai phía của khoảng trống, còn bộ đầu vào dự báo được xử lý theo thứ tự thời gian và không dùng quan sát tương lai để cập nhật trạng thái tại thời điểm đang xét.

Đối với mạng mở rộng 138 camera, benchmark chuyển giao đã thực hiện trên một lát dữ liệu sử dụng Last Observation Carried Forward (LOCF) để hoàn thiện input. Các kết quả suy luận của toàn bộ snapshot 138 camera không được mặc định coi là đã qua cùng quy trình Seasonal Kalman của bộ 28 camera.

| Sản phẩm | Trục thời gian | Phương pháp đã sử dụng | Mục đích |
|---|---|---|---|
| YOLOv8, 28 camera, native-gapfill | Timestamp gốc và các mốc chèn theo nhịp camera | Linear; Seasonal Kalman bridge; profile ở cột bổ sung cho gap dài | Phân tích và tái dựng hồi cứu |
| YOLOv8, 28 camera, dataset dự báo một phút | Lưới một phút đồng bộ | Seasonal Kalman nhân quả tới 30 phút; profile chu kỳ sau ngưỡng này | Input thực sự dùng khi train mô hình dự báo |
| Pilot chuyển giao 138 camera | Lát dữ liệu một phút đã chọn | LOCF; khởi tạo bằng trung bình gộp từ train nguồn | Benchmark STGCN frozen trên mạng đích |

## Bảo toàn quan sát và xác định vị trí cần điền

Kết quả YOLOv8 của mạng 28 camera gồm 2.544.857 bản ghi theo ảnh, trong đó có 2.544.856 bản ghi hợp lệ và một bản ghi lỗi. Mỗi bản ghi hợp lệ chứa số lượng phương tiện thuộc bốn nhóm: xe hai bánh, xe buýt, ô tô và xe tải. Một bản ghi không hợp lệ được phân biệt với một ảnh hợp lệ có số phương tiện bằng không; giá trị không quan sát được không được tự động diễn giải thành lưu lượng bằng không.

Ở mức thời gian gốc, các quan sát được sắp theo camera và timestamp. Nhịp thường gặp của nguồn này xấp xỉ 13 giây. Nếu khoảng cách giữa hai mốc liên tiếp lớn hơn 1,5 lần nhịp trung vị của camera, hệ thống chèn các mốc theo nhịp đó để biểu diễn phần chuỗi cần tái dựng. Các mốc chèn không phải ảnh mới và không chứng minh chính xác số lần camera bỏ lỡ một lượt chụp. Bản hồi cứu không tạo điểm ngoài khoảng quan sát đầu và cuối của từng camera.

Ở mức một phút, ký hiệu \(y_{i,t,k}\) là trung bình số phương tiện nhóm \(k\) trong các ảnh hợp lệ của camera \(i\) thuộc khoảng \([t-60,t)\), với \(t\) là mốc cuối phút theo UTC. Khi phút có quan sát hữu hạn cho cả bốn nhóm, vector quan sát đó được giữ nguyên trong quá trình hoàn thiện input. Khi không có vector quan sát hợp lệ, vị trí tương ứng được xử lý bằng bộ lọc hoặc giá trị dự phòng. Việc phân biệt giữa quan sát gốc và giá trị bổ sung được giữ độc lập với bước chuẩn hóa dữ liệu.

## Tái dựng hồi cứu trên trục thời gian gốc

### Chính sách theo độ dài khoảng trống

Gọi \(t_a\) và \(t_b\) là hai thời điểm có quan sát hợp lệ bao quanh vị trí cần điền. Độ dài dùng để chọn phương pháp trong bản hồi cứu là \(\Delta=t_b-t_a\), không phải số mốc đã chèn và không phải tuổi thiếu dữ liệu biết được tại một thời điểm vận hành trực tuyến.

| Khoảng cách giữa hai quan sát bao quanh | Chính sách |
|---|---|
| Không quá 60 giây | Nội suy tuyến tính |
| Trên 60 đến 300 giây | Chọn giữa Linear, PCHIP và Seasonal Kalman bằng validation; kết quả đã chọn Kalman cho cả bốn nhóm |
| Trên 300 đến 1.800 giây | Seasonal Kalman bridge |
| Trên 1.800 giây | Counts chính giữ trạng thái thiếu; profile chu kỳ được lưu ở cột bổ sung riêng |

### Nội suy tuyến tính

Đối với khoảng ngắn, giá trị tại \(t\in[t_a,t_b]\) được ước lượng bởi:

\[
\widehat y(t)=y(t_a)+\frac{t-t_a}{t_b-t_a}\bigl[y(t_b)-y(t_a)\bigr].
\]

Phương pháp giả định biến động giữa hai quan sát gần nhau có thể được xấp xỉ bằng một đoạn thẳng. Việc sử dụng được giới hạn ở khoảng ngắn theo chính sách nêu trên. Kết quả được giữ ở dạng số thực, không làm tròn trước bước tổng hợp. Vì cần biết quan sát tại \(t_b\), giá trị này chỉ khả dụng khi quan sát bên phải đã xuất hiện.

### Ứng viên PCHIP và lựa chọn bằng validation

PCHIP là nội suy Hermite bậc ba từng đoạn có cơ chế lựa chọn đạo hàm để bảo toàn hình dạng của các điểm neo, hạn chế vượt quá hình dạng dữ liệu đơn điệu. [1](https://docs.scipy.org/doc/scipy/reference/generated/scipy.interpolate.PchipInterpolator.html) Trong mã xử lý, đạo hàm ở nút trong bằng không khi hai hệ số góc lân cận đổi dấu; khi cùng dấu, đạo hàm được xác định bằng trung bình điều hòa có trọng số. PCHIP có thể cần thêm các quan sát ngoài hai đầu trực tiếp của gap, nên thời điểm đủ thông tin được lưu theo các điểm neo thực sự được dùng.

Các ứng viên được kiểm tra bằng cách che những block có quan sát thật trong validation, sau đó khôi phục và so với các giá trị đã che. Các giá trị bị che không được đưa trở lại bước cập nhật Kalman. Với nhóm gap 1–5 phút, block 180 giây được dùng làm trường hợp đại diện. Sai số MAE được chuẩn hóa bằng trung bình train của từng camera và nhóm phương tiện trước khi tổng hợp các block. Chỉ đổi khỏi Linear khi mức cải thiện tương đối của ứng viên ít nhất 1%; đây là quy tắc lựa chọn kỹ thuật, không phải kiểm định ý nghĩa thống kê.

| Nhóm xe | nMAE Linear | nMAE PCHIP | nMAE Seasonal Kalman | Kalman giảm so với Linear |
|---|---|---|---|---|
| Xe hai bánh | 0,2870 | 0,2983 | 0,2392 | 16,64% |
| Xe buýt | 0,3218 | 0,3213 | 0,2523 | 21,60% |
| Ô tô | 0,3705 | 0,3856 | 0,3261 | 11,98% |
| Xe tải | 0,3235 | 0,3270 | 0,2284 | 29,38% |

Do đó, Seasonal Kalman được chọn cho cả bốn nhóm trong khoảng 60–300 giây. PCHIP được triển khai và đánh giá, nhưng không được chọn cho các giá trị điền của lượt xử lý này. Các mức giảm trong bảng là kết quả che block trên validation, không phải sai số đã biết tại những outage thực sự không có quan sát.

### Profile chu kỳ và Seasonal Kalman bridge

Thành phần chu kỳ được xác định theo camera và nhóm phương tiện. Trong mỗi ngày, thời gian được chia thành 96 ô, mỗi ô 15 phút, theo múi giờ Việt Nam. Ngày thường và cuối tuần được tách riêng. Giá trị đại diện của một ô là trung vị các quan sát train thuộc ô đó. Nếu một ô không có dữ liệu trong nhóm ngày tương ứng, hệ thống sử dụng dữ liệu train cùng ô giờ của cả hai nhóm ngày; các ô vẫn chưa xác định được được nội suy tuần hoàn. Cách chia ô này dùng để ước lượng profile, không biến tập dữ liệu đầu ra thành chuỗi có bước 15 phút.

Gọi \(\mu(t)\) là profile đã fit và \(e(t)=y(t)-\mu(t)\) là phần dư. Mô hình phần dư trong bản native sử dụng hệ số chuyển trạng thái theo thời gian không đều:

\[
a(\delta)=\exp(-\delta/\tau),\qquad
 e(t+\delta)=a(\delta)e(t)+\eta_{\delta},
\]

\[
\operatorname{Var}(\eta_{\delta})=V\bigl[1-a(\delta)^2\bigr].
\]

Ở đây, \(\tau\) mô tả mức suy giảm phụ thuộc theo thời gian, \(V\) là phương sai dừng của phần dư và phương sai nhiễu đo được ký hiệu \(R\). Các tham số được thiết lập từ thống kê moment của các quan sát train và có giới hạn dương; chúng không phải nghiệm tối ưu cực đại hóa hàm hợp lý.

Cấu trúc dự báo và hiệu chỉnh tuân theo nguyên lý lọc Kalman. [2](https://doi.org/10.1115/1.3662552) Bộ lọc cập nhật trạng thái trên các quan sát gốc. Với một mốc bên trong khoảng trống, bridge sử dụng trạng thái đã lọc sau quan sát trái và quan sát phải đầu tiên để hiệu chỉnh ước lượng trong gap. Kết quả được chặn dưới ở không. Các giá trị đã điền không được đưa ngược vào bộ lọc như thể đó là phép đo thật. Cột độ lệch chuẩn có điều kiện phản ánh bất định trong mô hình đã giả định, chưa bao gồm đầy đủ sai số YOLO hoặc bất định của tham số.

Do sử dụng điểm neo phải, đây là tái dựng hồi cứu. Các trường `available_at` và `uses_future_information` ghi thời điểm có đủ thông tin và sự phụ thuộc vào quan sát sau thời điểm được tái dựng. Bản này không được mặc định dùng làm input của một benchmark dự báo nhân quả.

### Kết quả bản native đã lưu

| Đại lượng | Số dòng/mốc |
|---|---:|
| Quan sát gốc hợp lệ được giữ lại | 2.544.856 |
| Giá trị điền bằng Linear | 618.625 |
| Giá trị điền bằng Seasonal Kalman | 1.132.795 |
| Tổng số mốc đã được điền | 1.751.420 |
| Mốc còn thiếu ở counts chính | 818.397 |
| Tổng số dòng của chuỗi native | 5.114.673 |

Tổng số dòng sau tái dựng bao gồm 2.569.816 mốc được chèn, không phải số ảnh mới. Với gap trên 30 phút, profile được lưu trong các cột `optional_fallback_*`, không ghi đè vào counts chính của bản native. Các sản phẩm đi kèm gồm audit gap, tham số đã fit, kết quả validation và các cờ truy xuất quá trình xử lý. Biên bản kiểm tra ghi nhận 28 camera được đối chiếu và 47 điều kiện kiểm tra đạt.

## Điền khuyết nhân quả trong bộ dữ liệu dùng train STGCN

### Tổng hợp về lưới một phút và chia thời gian

Bộ dùng để train mô hình dự báo được dựng trực tiếp từ kết quả YOLOv8 gốc, không đọc chuỗi native đã điền hồi cứu làm đầu vào trung gian. Quan sát được tổng hợp theo camera và phút; bốn nhóm xe được giữ theo thứ tự cố định. Kích thước tensor là \(39\,650\times28\times4\), tương ứng với 39.650 bước một phút, 28 camera và bốn nhóm phương tiện.

Trục thời gian được chia tuần tự thành 70% train, 15% validation và 15% test. Cụ thể, train gồm 27.755 phút đầu, validation gồm 5.947 phút tiếp theo và test gồm 5.948 phút cuối. Profile chu kỳ, tham số lọc và thống kê chuẩn hóa được fit từ tập train rồi giữ cố định khi xử lý validation/test. Việc chỉ học các phép biến đổi từ train giúp tránh đưa thông tin của tập đánh giá vào bước xây dựng mô hình. [3](https://scikit-learn.org/stable/common_pitfalls.html#data-leakage)

### Xây dựng Seasonal Profile từ dữ liệu train

Với camera \(i\), nhóm xe \(k\), nhóm ngày \(d\) và ô giờ \(s\), profile được ước lượng bởi:

\[
\mu_{i,k}(d,s)=\operatorname{median}
\{y_{i,t,k}:t\in\mathcal{T}_{\mathrm{train}},\ d(t)=d,\ s(t)=s,\ M_{i,t}=1\}.
\]

Trong đó \(M_{i,t}\) là điều kiện chất lượng phút được quy định trước trong builder. Các mốc cuối phút được quy về thời điểm giữa phút khi xác định ô giờ địa phương. Profile giữa các tâm ô 15 phút được nội suy tuần hoàn. Ngưỡng đủ quan sát trong train được kiểm tra trước khi fit, thay vì tạo tham số từ các giá trị đã điền.

Profile được fit riêng cho từng camera và nhóm xe, phản ánh khác biệt về mức đếm và nhịp biến thiên theo giờ. Đây là thành phần thống kê theo chu kỳ; nó không mang thông tin về sự kiện giao thông bất thường trong một khoảng không có ảnh.

### Bộ lọc Kalman trên phần dư

Với từng cặp camera–nhóm xe, chuỗi được biểu diễn bằng mô hình trạng thái tuyến tính:

\[
z_t=\rho z_{t-1}+w_t,\qquad
 y_t=\mu_t+z_t+v_t,
\]

trong đó \(z_t\) là trạng thái phần dư, \(w_t\) và \(v_t\) là nhiễu quá trình và nhiễu đo, lần lượt có phương sai \(Q\) và \(R\). Bộ lọc sử dụng hai bước dự báo và hiệu chỉnh theo cấu trúc Kalman. [2](https://doi.org/10.1115/1.3662552)

Ở bước dự báo:

\[
\widehat z_{t|t-1}=\rho\widehat z_{t-1|t-1},\qquad
 P_{t|t-1}=\rho^2P_{t-1|t-1}+Q.
\]

Khi phút \(t\) có quan sát hữu hạn cho cả bốn nhóm xe, bộ lọc thực hiện cập nhật:

\[
K_t=\frac{P_{t|t-1}}{P_{t|t-1}+R},
\]

\[
\widehat z_{t|t}=\widehat z_{t|t-1}
 +K_t\bigl(y_t-\mu_t-\widehat z_{t|t-1}\bigr),\qquad
 P_{t|t}=(1-K_t)P_{t|t-1}.
\]

Giá trị input tại phút có quan sát vẫn là \(y_t\), không bị thay bằng giá trị làm trơn. Nếu không có quan sát, bộ lọc chỉ thực hiện bước dự báo trạng thái; không cập nhật bằng một phép đo giả. Giá trị được điền là ước lượng profile cộng phần dư đã dự báo, sau đó chặn dưới ở không.

Hệ số \(\rho\) được ước lượng từ các cặp phần dư của những phút train liền nhau đủ điều kiện và giới hạn trong đoạn từ 0 đến 0,999. Các phương sai được thiết lập từ thống kê phần dư, có chặn dương và được lưu trong `preprocessing_parameters.json`. Mã xử lý sử dụng quy tắc moment/heuristic, không tối ưu hàm hợp lý; vì vậy không diễn giải các tham số đã lưu như kết quả nhận dạng mô hình thống kê tối ưu.

### Quy tắc điền theo tuổi khoảng trống

Gọi \(g_t\) là số phút liên tiếp chưa có quan sát tính tới thời điểm \(t\). Việc chọn phương pháp chỉ sử dụng tuổi khoảng trống đã xảy ra, không dùng độ dài toàn bộ gap được biết sau khi ảnh tiếp theo xuất hiện:

\[
\widetilde y_t=
\begin{cases}
y_t, & \text{nếu phút hiện tại có quan sát},\\
\max(0,\mu_t+\widehat z_{t|t-1}), & \text{nếu thiếu quan sát và }g_t\leq30,\\
\max(0,\mu_t), & \text{nếu thiếu quan sát và }g_t>30.
\end{cases}
\]

Trước khi camera xuất hiện quan sát đầu tiên trên lưới, input sử dụng profile train làm giá trị dự phòng. Trong gap dài hơn 30 phút, profile vẫn tạo đầu vào hữu hạn cho mô hình, nhưng không được mô tả là số phương tiện thật đã quan sát tại thời điểm đó. Với một gap kéo dài hai giờ, 30 phút đầu được xử lý bằng dự báo trạng thái Seasonal Kalman; phần sau sử dụng profile theo từng thời điểm. Không có thao tác kéo một đường thẳng từ trước gap tới ảnh sau hai giờ.

Tính nhân quả ở đây được hiểu khi các tham số học từ train đã được cố định. Mỗi bước cập nhật trạng thái chỉ sử dụng các quan sát không muộn hơn phút đang xét. Đây không phải mô phỏng một hệ thống bắt đầu từ ngày đầu tiên mà chưa từng có dữ liệu train để ước lượng profile.

### Metadata và phạm vi sử dụng các giá trị điền

Mỗi camera–phút lưu mã `input_method`: 0 là quan sát gốc, 1 là Seasonal Kalman nhân quả và 2 là Seasonal Profile dự phòng. Bộ dữ liệu còn lưu `observed_mask`, `target_mask`, `original_image_count`, `original_span_seconds` và `missing_age_minutes`. Các trường này phục vụ truy xuất nguồn gốc và các thực nghiệm có sử dụng đặc trưng chất lượng; không mặc định mọi mô hình đều nhận chúng như các kênh input.

Giá trị điền được sử dụng để hoàn thiện input. Tensor target và mask phục vụ loss/metric được lưu riêng; các vị trí ước lượng không tự trở thành quan sát kiểm chứng. Cách tổ chức này cho phép mô hình nhận lịch sử có hình dạng đầy đủ, đồng thời tính sai số trên các quan sát gốc thỏa điều kiện của thực nghiệm. Quy tắc này mô tả cách sử dụng dữ liệu đã triển khai, không làm thay đổi các kết quả inference hoặc các sản phẩm tiền xử lý trước đó.

## Kết quả điền khuyết trong bộ train một phút

Đối chiếu trực tiếp file `dataset.npz` đã lưu cho kết quả sau. Đơn vị đếm là camera–phút; mỗi vị trí tương ứng đồng thời với vector bốn nhóm xe, không nhân thêm bốn khi báo số vị trí đã điền.

| Split | Tổng camera–phút | Quan sát gốc | Seasonal Kalman | Profile dự phòng |
|---|---:|---:|---:|---:|
| Train | 777.140 | 540.201 | 159.914 | 77.025 |
| Validation | 166.516 | 97.314 | 29.526 | 39.676 |
| Test | 166.544 | 92.201 | 24.505 | 49.838 |
| Tổng | 1.110.200 | 729.716 | 213.945 | 166.539 |

Như vậy, 380.484 camera–phút được hoàn thiện input, gồm 213.945 vị trí bằng Seasonal Kalman và 166.539 vị trí bằng profile chu kỳ. Con số này khác 1.751.420 mốc điền trong bản native vì hai sản phẩm có trục thời gian và mục đích sử dụng khác nhau. Các input của bộ một phút đều hữu hạn; toàn bộ vị trí có `observed_mask=true` giữ mã phương pháp 0. Checksum của tensor được đối chiếu với metadata trước khi trích xuất các thống kê trong bảng.

## Điền input trong benchmark chuyển giao 138 camera

Benchmark pilot STGCN 28 → 138 camera sử dụng một chính sách riêng, được thực hiện trong `locf_features`. Ký hiệu \(x_{i,t,k}\) là input sau xử lý và \(\bar y_{\mathrm{source},k}\) là trung bình gộp của nhóm xe \(k\), tính từ tập train 28 camera. Quy tắc là:

\[
x_{i,t,k}=
\begin{cases}
y_{i,t,k}, & \text{nếu camera có quan sát tại }t,\\
x_{i,t-1,k}, & \text{nếu chưa có quan sát mới},
\end{cases}
\qquad x_{i,\mathrm{init},k}=\bar y_{\mathrm{source},k}.
\]

LOCF mang giá trị quan sát gần nhất về phía trước. Trước khi có quan sát đầu tiên, mọi camera đích được khởi tạo bằng cùng vector trung bình nguồn của bốn nhóm xe. Quy trình này không dùng điểm neo ở tương lai và không cập nhật trọng số của checkpoint STGCN. Mã xử lý pilot không đặt ngưỡng tuổi tối đa cho thao tác giữ giá trị; đó là một giới hạn cần được nêu khi diễn giải các khoảng trống dài.

Sau bước này, benchmark áp dụng scaler nguồn hoặc scaler hiệu chỉnh từ lịch sử đích theo từng track đã công bố. Điền khuyết và chuẩn hóa là hai bước riêng. Thống kê dùng khởi tạo LOCF luôn đến từ train nguồn; việc chọn scaler không làm biến LOCF thành Seasonal Kalman.

Các profile và tham số Kalman của bộ 28 camera được fit riêng theo camera. Chúng không được ánh xạ trực tiếp sang 138 camera bằng thứ tự cột. Bản benchmark pilot có preprocessing khác bộ train nguồn; khi thiết kế so sánh kiến trúc có kiểm soát, cần quy định rõ preprocessing và cung cấp cùng chính sách cho các mô hình được so sánh. Không có bằng chứng trong các artifact đã kiểm tra rằng toàn bộ snapshot 5.935.840 quan sát 138 camera đã được điền bằng pipeline Seasonal Kalman một phút của bộ 28 camera.

## Tái lập và giới hạn của kết quả

Các phương pháp được áp dụng theo camera và nhóm phương tiện, giữ nguyên dữ liệu gốc và ghi provenance cho các giá trị bổ sung. Profile, các hệ số lọc, cutoff thời gian, checksum nguồn và mã phương pháp được lưu để có thể tái lập. Việc kiểm tra tính hữu hạn, tính không âm hoặc giữ nguyên quan sát xác nhận tính nhất quán của quá trình tiền xử lý, không tự chứng minh các ước lượng trùng với diễn biến thực trong mọi khoảng không có ảnh.

Với bản native, phép kiểm tra che block đánh giá tại những quan sát thật đã chủ động được ẩn. Các block 45, 180 và 900 giây đều có 168 trường hợp đạt điều kiện; block một giờ có 56 trường hợp. Không có block 7 giờ hoặc 24 giờ đạt điều kiện của phép thử này. Vì vậy, không báo một mức sai số đã được kiểm chứng cho profile tại outage 7 giờ hoặc một ngày. Đối với bộ train một phút, số lượng vị trí theo mã phương pháp là thống kê artifact đã chạy; nó không thay thế một thí nghiệm so sánh chất lượng điền khuyết riêng cho mọi độ dài gap.

Một nhánh xử lý khác trước đó được thực hiện riêng cho dữ liệu YOLO11: tổng hợp một phút bằng tích phân các đoạn ngắn có hỗ trợ dữ liệu, sau đó lựa chọn giữa Seasonal Profile và Seasonal Kalman. Trong nhánh đó, profile được chọn trên validation. Đây không phải quy trình tạo tensor YOLOv8 39.650 × 28 × 4 đã dùng train STGCN, nên không gộp số lượng hoặc kết luận lựa chọn phương pháp của hai nhánh.

**Tài liệu tham khảo**

[1] SciPy. *PchipInterpolator*. https://docs.scipy.org/doc/scipy/reference/generated/scipy.interpolate.PchipInterpolator.html . Truy cập ngày 21/12/2026.

[2] R. E. Kalman. *A New Approach to Linear Filtering and Prediction Problems*. Journal of Basic Engineering, 82(1), 35–45, 1960. https://doi.org/10.1115/1.3662552 .

[3] Scikit-learn. *Common pitfalls and recommended practices — Data leakage*. https://scikit-learn.org/stable/common_pitfalls.html#data-leakage . Truy cập ngày 21/12/2026.
