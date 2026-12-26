# Xử lý dữ liệu khuyết trong chuỗi thời gian của mạng 28 camera

## Mục tiêu và phạm vi xử lý

Kết quả suy luận từ ảnh giao thông được tổ chức thành các chuỗi số lượng phương tiện theo camera và thời gian. Trong điều kiện thu thập thực tế, chuỗi quan sát có thể bị gián đoạn do ảnh chưa được thu thập, lỗi truy xuất hoặc trạng thái xử lý ảnh. Những gián đoạn này tạo ra các vị trí chưa có dữ liệu trên trục thời gian của từng camera. Để hình thành đầu vào đồng bộ cho các mô hình dự báo không gian–thời gian, nghiên cứu xây dựng quy trình điền khuyết kết hợp profile chu kỳ với bộ lọc Kalman trên phần dư.

Phần này mô tả bộ dữ liệu YOLOv8 của 28 camera ở độ phân giải một phút, đã được sử dụng trong luồng huấn luyện STGCN, DCRNN và GraphWaveNet. Nguồn đầu vào gồm 2.544.857 bản ghi suy luận theo ảnh, trong đó có 2.544.856 bản ghi hợp lệ. Bốn nhóm phương tiện được giữ theo thứ tự: xe hai bánh, xe buýt, ô tô và xe tải. Đại lượng được tổng hợp là số phương tiện hiện diện trong vùng quan tâm của ảnh; giá trị một phút là trung bình các số đếm trên ảnh thuộc phút đó.

Quy trình hướng tới ba yêu cầu: duy trì các quan sát gốc, tạo đầu vào hữu hạn trên lưới thời gian đồng bộ và kiểm soát nguồn thông tin sử dụng trong giai đoạn đánh giá. Mỗi giá trị bổ sung được lưu cùng mã phương pháp và trạng thái quan sát để phục vụ truy xuất quá trình tiền xử lý.

## Biểu diễn dữ liệu và xác định vị trí khuyết

Gọi \(i\in\{1,\ldots,N\}\) là camera, \(k\in\{1,\ldots,C\}\) là nhóm phương tiện và \(t\in\{1,\ldots,T\}\) là chỉ số thời gian. Trong thực nghiệm, \(N=28\), \(C=4\) và \(T=39\,650\). Các camera được sắp theo thứ tự node đã lưu để bảo đảm nhất quán giữa tensor và cấu trúc đồ thị của mô hình dự báo.

Gọi \(\tau_t\) là timestamp cuối phút theo UTC và \(\mathcal I_{i,t}\) là tập ảnh hợp lệ của camera \(i\) có thời gian thuộc khoảng \([\tau_t-60,\tau_t)\). Với \(c_{j,k}\) là số phương tiện nhóm \(k\) phát hiện trong ảnh \(j\), giá trị tổng hợp được tính bởi:

\[
y_{i,t,k}=\frac{1}{|\mathcal I_{i,t}|}
\sum_{j\in\mathcal I_{i,t}}c_{j,k},
\qquad |\mathcal I_{i,t}|>0.
\]

Mỗi ảnh hợp lệ có trọng số bằng nhau trong phép tính trung bình. Số phương tiện đếm được trên từng ảnh là số nguyên, nhưng giá trị trung bình theo phút có thể là số thực. Quy trình giữ giá trị thực để bảo toàn kết quả tổng hợp và phục vụ chuẩn hóa sau đó.

Trạng thái quan sát của camera–phút được ký hiệu \(O_{i,t}\):

\[
O_{i,t}=\begin{cases}
1, & \text{khi vector bốn nhóm phương tiện có quan sát hữu hạn},\\
0, & \text{khi chưa có vector quan sát hợp lệ}.
\end{cases}
\]

Một ảnh hợp lệ chứa không phương tiện tạo ra số đếm bằng không và vẫn là một quan sát. Trong khi đó, vị trí chưa có dữ liệu được biểu diễn bằng trạng thái thiếu trước bước điền. Việc phân biệt hai trường hợp này tránh biến một gián đoạn quan sát thành tín hiệu giao thông thấp.

Tensor sau tổ chức có kích thước \(39\,650\times28\times4\). Mốc cuối phút đầu tiên là 16:02 UTC ngày 02/11/2026 và mốc cuối phút cuối cùng là 04:51 UTC ngày 30/11/2026. Timestamp được lưu bằng UTC; việc xây dựng đặc trưng theo giờ trong ngày sử dụng múi giờ Việt Nam, UTC+7.

## Phân chia thời gian và phạm vi học tham số

Trục thời gian được chia theo thứ tự thành train, validation và test với tỷ lệ xấp xỉ 70%, 15% và 15%. Đơn vị chia là bước một phút trên trục thời gian chung của tất cả camera.

| Phân hoạch | Số bước một phút | Số camera–phút |
|---|---:|---:|
| Train | 27.755 | 777.140 |
| Validation | 5.947 | 166.516 |
| Test | 5.948 | 166.544 |
| Tổng | 39.650 | 1.110.200 |

Profile chu kỳ, các hệ số lọc và thống kê chuẩn hóa được ước lượng từ train, sau đó giữ cố định trong validation và test. Nguyên tắc chỉ học phép biến đổi từ train giúp hạn chế việc đưa thông tin của tập đánh giá vào quá trình xây dựng mô hình. [1](https://scikit-learn.org/stable/common_pitfalls.html#data-leakage)

Để học các thống kê này, bộ tiền xử lý sử dụng một tập phút train thỏa điều kiện chất lượng đã quy định: có ít nhất hai ảnh hợp lệ, khoảng thời gian giữa ảnh hợp lệ đầu và cuối trong phút đạt ngưỡng 10 giây theo giá trị span đã lưu, đồng thời không có bản ghi ảnh lỗi trong phút. Ký hiệu điều kiện này là \(A_{i,t}=1\).

Điều kiện dùng fit tham số và điều kiện có quan sát được sử dụng ở hai bước khác nhau. Khi một phút có vector quan sát hữu hạn, giá trị đó vẫn được giữ lại và được dùng cập nhật trạng thái bộ lọc. Việc chọn tập phút đủ điều kiện để fit profile không làm thay thế các quan sát còn lại bằng giá trị ước lượng.

## Xây dựng profile chu kỳ theo camera

Profile chu kỳ mô tả mức đếm phương tiện thường gặp của từng camera tại từng thời điểm trong ngày. Với mỗi camera và nhóm phương tiện, profile được phân theo hai nhóm ngày: ngày thường từ thứ Hai đến thứ Sáu và cuối tuần gồm thứ Bảy, Chủ nhật. Một ngày được chia thành 96 ô, mỗi ô dài 15 phút.

Việc xác định ô thời gian sử dụng thời điểm giữa phút: timestamp cuối phút được chuyển sang UTC+7 rồi trừ 30 giây. Cách quy chiếu này gắn giá trị trung bình của một phút với khoảng thời gian mà nó đại diện.

Gọi \(d(t)\in\{0,1\}\) là nhóm ngày và \(s(t)\in\{0,\ldots,95\}\) là ô giờ. Giá trị đại diện được ước lượng bởi:

\[
b_{i,k,d,s}=\operatorname{median}\left\{
y_{i,t,k}:t\in\mathcal T_{\mathrm{train}},\ A_{i,t}=1,
\ d(t)=d,\ s(t)=s\right\}.
\]

Trung vị được sử dụng nhằm giảm ảnh hưởng của những quan sát cực đoan đối với đường đặc trưng. Nếu một ô không có quan sát train trong nhóm ngày đang xét, hệ thống sử dụng các quan sát đủ điều kiện ở cùng ô giờ của cả hai nhóm ngày. Những ô vẫn chưa xác định được được bổ sung bằng nội suy tuyến tính tuần hoàn theo thời gian trong ngày. Nếu không tồn tại ô hữu hạn để nội suy cho một thành phần, giá trị dự phòng là trung vị tổng thể của thành phần đó trên tập train đủ điều kiện.

Từ các giá trị tại tâm ô, hệ thống nội suy tuần hoàn để có profile tại từng phút, ký hiệu \(\mu_{i,t,k}\). Nội suy tuần hoàn bảo đảm xử lý nhất quán vùng chuyển tiếp giữa cuối ngày và đầu ngày. Bước 15 phút là độ phân giải của bảng thống kê profile; chuỗi đầu ra vẫn giữ bước một phút.

Profile được học riêng theo camera và nhóm phương tiện. Do đó, một vị trí có lưu lượng xe hai bánh cao vào buổi sáng có thể có đường đặc trưng khác với một vị trí ít phương tiện hoặc với chuỗi xe buýt tại cùng camera. Việc tách ngày thường và cuối tuần chỉ là phân nhóm lịch trong triển khai hiện tại; ngày lễ không được nhận diện thành một nhóm riêng.

## Mô hình trạng thái cho phần dư

Profile biểu diễn thành phần chu kỳ nhưng chưa phản ánh đầy đủ trạng thái giao thông gần nhất. Vì vậy, nghiên cứu kết hợp profile với mô hình phần dư tự hồi quy bậc một. Với từng cặp camera–nhóm phương tiện, mô hình được viết dưới dạng:

\[
z_t=\rho z_{t-1}+w_t,\qquad
y_t=\mu_t+z_t+v_t.
\]

Ở đây, chỉ số camera và nhóm phương tiện được lược bỏ để đơn giản ký hiệu; \(z_t\) là trạng thái phần dư, \(\rho\) là hệ số chuyển trạng thái, \(w_t\) là nhiễu quá trình có phương sai \(Q\) và \(v_t\) là nhiễu quan sát có phương sai \(R\). Bộ lọc sử dụng cấu trúc dự báo–hiệu chỉnh của Kalman để cập nhật ước lượng trạng thái khi có quan sát. [2](https://doi.org/10.1115/1.3662552)

Đối với các phút train đủ điều kiện, phần dư quan sát được tính bằng \(e_t=y_t-\mu_t\). Gọi \(\mathcal P\) là tập cặp phút liền nhau đều thuộc train và đều đủ điều kiện fit. Hệ số chuyển trạng thái được ước lượng như sau:

\[
\widehat\rho=\operatorname{clip}\left(
\frac{\sum_{t\in\mathcal P}e_{t-1}e_t}
{\sum_{t\in\mathcal P}e_{t-1}^2},\ 0,\ 0{,}999\right).
\]

Hàm \(\operatorname{clip}(x,a,b)\) giới hạn \(x\) trong đoạn \([a,b]\). Khi mẫu số không vượt \(10^{-8}\), mã xử lý sử dụng giá trị khởi tạo 0,5 trước bước giới hạn. Cận trên nhỏ hơn một làm cho ảnh hưởng của phần dư gần nhất suy giảm khi dự báo nhiều bước liên tiếp mà không có quan sát mới. Cận dưới bằng không loại bỏ hệ số phần dư tự hồi quy âm trong phiên bản này.

Các phương sai trong mã xử lý được thiết lập bằng quy tắc thống kê thực nghiệm. Gọi \(V\) là phương sai phần dư train có chặn dưới và \(D\) là phương sai sai phân phần dư trên các cặp \(\mathcal P\):

\[
V=\max\{\operatorname{Var}(e_t),\ 0{,}1\},\qquad
D=\operatorname{Var}(e_t-e_{t-1}),\quad t\in\mathcal P.
\]

Phương sai nhiễu quan sát và nhiễu quá trình được lưu theo đúng quy tắc đã triển khai:

\[
R=\operatorname{clip}(0{,}25D,\ 0{,}01,\ 0{,}95V),
\]

\[
Q=\max\left\{(1-\rho R)\max(V-R,\ 0{,}01),\ 0{,}001\right\}.
\]

Đây là các quy tắc heuristic của phiên bản tiền xử lý thực nghiệm, được nêu để tái lập chính xác cấu hình đã sử dụng. Các biểu thức này không được diễn giải như kết quả ước lượng cực đại hóa hàm hợp lý hoặc một công thức xác định phương sai tối ưu đã được chứng minh. Các ngưỡng dương giúp duy trì phương sai hữu hạn và tránh mẫu số bằng không trong bước tính hệ số Kalman.

Trước khi fit, mã xử lý kiểm tra mỗi camera có ít nhất 100 phút train đủ điều kiện và ít nhất 20 cặp phút train liền nhau đủ điều kiện. Các tham số được tính riêng cho bốn nhóm phương tiện và lưu trong `preprocessing_parameters.json` theo camera ID.

## Dự báo và hiệu chỉnh trạng thái Kalman

Sau khi học tham số, chuỗi của từng camera được xử lý theo thứ tự thời gian. Trạng thái phần dư được khởi tạo bằng không và phương sai khởi tạo bằng \(V\). Trạng thái dự báo tại phút \(t\) là:

\[
\widehat z_{t|t-1}=\rho\widehat z_{t-1|t-1},
\]

\[
P_{t|t-1}=\rho^2P_{t-1|t-1}+Q.
\]

Khi phút hiện tại có quan sát, hệ số hiệu chỉnh được tính bởi:

\[
K_t=\frac{P_{t|t-1}}{P_{t|t-1}+R}.
\]

Ước lượng trạng thái và phương sai sau cập nhật là:

\[
\widehat z_{t|t}=\widehat z_{t|t-1}
+K_t\left(y_t-\mu_t-\widehat z_{t|t-1}\right),
\]

\[
P_{t|t}=(1-K_t)P_{t|t-1}.
\]

Sai lệch giữa quan sát thực tế và dự báo được sử dụng để điều chỉnh trạng thái phần dư cho những phút tiếp theo. Phép cập nhật này không thay giá trị quan sát đang có bằng giá trị làm trơn; đầu vào tại phút có quan sát vẫn giữ nguyên \(y_t\).

Khi không có quan sát, hệ thống chỉ giữ kết quả dự báo trạng thái:

\[
\widehat z_{t|t}=\widehat z_{t|t-1},\qquad
P_{t|t}=P_{t|t-1}.
\]

Giá trị được điền không được đưa trở lại bộ lọc như một phép đo mới. Điều này tránh làm giảm phương sai thông qua việc bộ lọc tự xác nhận dự báo của chính nó. Khi camera có quan sát trở lại, trạng thái tiếp tục được cập nhật từ quan sát mới.

## Chính sách kết hợp theo tuổi khoảng trống

Tuổi khoảng trống của camera \(i\) được xác định từ các phút liên tiếp chưa có quan sát:

\[
g_{i,t}=\begin{cases}
0, & O_{i,t}=1,\\
g_{i,t-1}+1, & O_{i,t}=0.
\end{cases}
\]

Trước quan sát đầu tiên, camera được xem là chưa có trạng thái gần nhất đủ điều kiện cho nhánh điền ngắn hạn và sử dụng profile train. Sau một quan sát, tuổi khoảng trống được đặt lại bằng không. Quy tắc này dựa trên số phút đã thiếu tại thời điểm xử lý, nên có thể áp dụng khi chưa biết bao giờ camera có quan sát tiếp theo.

Đầu vào hoàn thiện được tính bởi:

\[
\widetilde y_{i,t,k}=\begin{cases}
y_{i,t,k}, & O_{i,t}=1,\\
\max(0,\mu_{i,t,k}+\widehat z_{i,t,k|t-1}),
& O_{i,t}=0,\ 1\leq g_{i,t}\leq30,\\
\max(0,\mu_{i,t,k}), & O_{i,t}=0,\ g_{i,t}>30.
\end{cases}
\]

Trong 30 phút đầu của một khoảng trống, hệ thống kết hợp xu hướng chu kỳ với phần dư phản ánh tình trạng giao thông trước khi mất quan sát. Khi không có cập nhật mới, phần dư dự báo sau \(h\) phút có dạng \(\rho^h\widehat z_{t_0|t_0}\), với \(t_0\) là phút có quan sát gần nhất. Do đó, ảnh hưởng của trạng thái trước khoảng trống giảm dần theo thời gian, phụ thuộc hệ số đã fit.

Từ phút thứ 31, hệ thống dùng profile chu kỳ để tạo đầu vào hữu hạn. Sự chuyển đổi này giảm mức phụ thuộc vào một trạng thái giao thông đã cũ khi gián đoạn kéo dài. Trong mã xử lý, trạng thái Kalman vẫn được truyền theo thời gian và sẽ được hiệu chỉnh khi có quan sát trở lại; việc chuyển sang profile áp dụng cho giá trị xuất ra tại các phút thiếu.

Ngưỡng 30 phút là cấu hình của lượt tiền xử lý đã chạy. Tương tự, ô profile 15 phút là một lựa chọn cấu hình. Các artifact hiện có chưa xác lập rằng hai giá trị này là nghiệm tối ưu so với mọi ngưỡng hoặc độ rộng ô khác.

Kết quả được chặn dưới ở không trước bước chuẩn hóa. Không thực hiện làm tròn vì dữ liệu đã tổng hợp và các ước lượng đều có thể mang giá trị thực. Sau chuẩn hóa, giá trị âm có thể xuất hiện bình thường do phép trừ trung bình.

## Ví dụ diễn giải và trình tự thuật toán

Giả sử camera có quan sát cuối cùng tại 08:00, các phút tiếp theo chưa có ảnh hợp lệ và quan sát trở lại tại 10:01. Trong các phút 08:01–08:30, hệ thống điền bằng profile theo thời điểm cộng phần dư Kalman dự báo. Từ 08:31 đến 10:00, hệ thống dùng profile tại từng phút. Tại 10:01, giá trị quan sát mới được giữ lại, đồng thời cập nhật trạng thái phần dư và đặt tuổi khoảng trống về không. Nếu camera tiếp tục thiếu ở 10:02, nhánh điền ngắn hạn được áp dụng từ trạng thái mới cập nhật.

| Bước | Nội dung xử lý |
|---|---|
| 1 | Đọc kết quả suy luận gốc; cố định thứ tự 28 camera và bốn nhóm phương tiện. |
| 2 | Tổng hợp trung bình theo phút; dựng lưới UTC một phút và trạng thái quan sát. |
| 3 | Chia thời gian thành train, validation và test; xác định tập train đủ điều kiện fit. |
| 4 | Fit profile theo camera, nhóm xe, ngày thường/cuối tuần và ô giờ. |
| 5 | Tính phần dư train; fit hệ số chuyển trạng thái và các phương sai. |
| 6 | Khởi tạo trạng thái; duyệt tuần tự các phút và thực hiện bước dự báo Kalman. |
| 7 | Nếu có quan sát: cập nhật trạng thái, giữ giá trị quan sát và đặt tuổi gap bằng không. |
| 8 | Nếu thiếu: tăng tuổi gap; xuất profile cộng phần dư tới 30 phút, sau đó xuất profile. |
| 9 | Lưu mã phương pháp và tuổi gap; chuẩn hóa bằng thống kê train; kiểm tra và xuất artifact. |

Các bộ lọc của 28 camera và bốn nhóm phương tiện được xử lý độc lập. Quy trình điền hiện tại không lấy giá trị từ camera lân cận và không sử dụng ma trận kề để ước lượng một vị trí khuyết. Thông tin đồ thị được đưa vào mô hình dự báo ở bước sau.

## Chuẩn hóa đầu vào sau điền khuyết

Sau khi hoàn thiện chuỗi, giá trị được chuẩn hóa riêng cho từng camera và nhóm phương tiện. Gọi \(m_{i,k}\) và \(s_{i,k}\) lần lượt là trung bình và độ lệch chuẩn trên các quan sát train đủ điều kiện. Độ lệch chuẩn được chặn dưới ở một đơn vị đếm:

\[
s_{i,k}=\max\left(\sqrt{\operatorname{Var}_{\mathrm{train}}(y_{i,t,k})},\ 1\right).
\]

Đầu vào chuẩn hóa là:

\[
x_{i,t,k}=\frac{\widetilde y_{i,t,k}-m_{i,k}}{s_{i,k}}.
\]

Các giá trị bổ sung không được dùng để tính lại thống kê chuẩn hóa. Trung bình và độ lệch chuẩn sau khi fit được giữ cố định trên validation và test. Trong ký hiệu của phần này, \(\mu_{i,t,k}\) là profile thay đổi theo thời điểm; \(m_{i,k}\) là trung bình cố định dùng cho scaler. Hai đại lượng có vai trò khác nhau trong pipeline.

## Tính nhân quả và khả năng tái lập

Tính nhân quả được xét sau khi tham số học từ train đã được cố định. Tại một phút thuộc validation hoặc test, trạng thái chỉ được cập nhật bằng các quan sát đã xuất hiện không muộn hơn phút đó. Quan sát ở cuối một khoảng trống không được dùng để sửa ngược những giá trị đã xuất trong khoảng trống trước đó.

Profile và hệ số lọc được fit một lần từ toàn bộ train. Vì vậy, đây là quy trình tiền xử lý dựa trên một giai đoạn huấn luyện có sẵn, không phải phép mô phỏng bắt đầu từ quan sát đầu tiên mà chưa có lịch sử để học tham số. Trạng thái được truyền liên tục khi đi qua ranh giới train–validation–test; các quan sát quá khứ dùng cập nhật trạng thái trong giai đoạn đánh giá không làm thay đổi profile, hệ số lọc hoặc scaler đã fit.

Các artifact được lưu gồm tensor, tham số, thứ tự node và metadata. Timestamp, số ảnh gốc và độ phủ thời gian trong phút được giữ để hỗ trợ đối chiếu. Mã phương pháp được ghi tại từng camera–phút:

| Mã | Tên phương pháp | Ý nghĩa |
|---|---|---|
| 0 | Observed | Giữ quan sát gốc tại phút đang xét. |
| 1 | Causal Seasonal Kalman | Dùng profile cộng trạng thái phần dư dự báo trong tối đa 30 phút. |
| 2 | Seasonal input fallback | Dùng profile khi tuổi gap lớn hơn 30 phút hoặc trước quan sát đầu tiên. |

Tuổi gap được lưu trong `missing_age_minutes` với giá trị tối đa 1.440 phút. Giới hạn này áp dụng cho trường metadata được xuất; biến đếm nội bộ vẫn tiếp tục tăng khi gap dài hơn một ngày. `input_method` cho biết phương pháp, còn `observed_mask` cho biết sự hiện diện của quan sát. Các trường này được lưu để audit và phục vụ cấu hình mô hình có sử dụng đặc trưng chất lượng khi được bật.

## Kết quả xử lý trên bộ 28 camera

Thống kê được trích trực tiếp từ mã phương pháp trong `dataset.npz` đã lưu. Đơn vị đếm là camera–phút, mỗi vị trí chứa đồng thời bốn nhóm phương tiện.

| Phân hoạch | Tổng camera–phút | Quan sát gốc | Seasonal Kalman | Profile dự phòng |
|---|---:|---:|---:|---:|
| Train | 777.140 | 540.201 | 159.914 | 77.025 |
| Validation | 166.516 | 97.314 | 29.526 | 39.676 |
| Test | 166.544 | 92.201 | 24.505 | 49.838 |
| Tổng | 1.110.200 | 729.716 | 213.945 | 166.539 |

Trong toàn bộ lưới, quan sát gốc chiếm 65,73%; các vị trí điền bằng Seasonal Kalman chiếm 19,27%; các vị trí dùng profile dự phòng chiếm 15,00%. Tổng cộng 380.484 camera–phút, tương ứng 34,27%, đã được hoàn thiện đầu vào.

Quá trình kiểm tra artifact xác nhận tensor đầu vào có kích thước đúng và toàn bộ phần tử hữu hạn. Các vị trí có quan sát đều mang mã phương pháp 0. Hàm dựng dữ liệu có điều kiện kiểm tra bảo toàn các giá trị quan sát trước chuẩn hóa. Checksum tensor, file tham số và mã tiền xử lý được lưu cùng metadata để đối chiếu phiên bản.

Các thống kê này mô tả mức độ hoàn thiện và tính nhất quán của dữ liệu. Chúng chưa phải thước đo sai số điền tại những thời điểm thực sự không có ảnh. Việc xác lập độ chính xác của giá trị điền cần một phép thử riêng, chẳng hạn chủ động che các đoạn có quan sát rồi đối chiếu kết quả khôi phục. Phần kết quả trên chỉ báo cáo các kiểm tra đã có của bộ một phút.

## Chi phí tính toán và giới hạn phương pháp

Với \(N\) camera, \(C\) nhóm phương tiện và \(T\) bước thời gian, bước lọc tuần tự có độ phức tạp \(O(TNC)\). Các camera có thể xử lý độc lập sau khi đã cố định thứ tự node. Trạng thái lọc tại mỗi thời điểm chỉ cần lưu ước lượng phần dư và phương sai cho từng cặp camera–nhóm xe; lưu toàn bộ tensor đầu ra cần bộ nhớ theo \(O(TNC)\). Chi phí này chưa bao gồm đọc, tổng hợp dữ liệu ảnh và tính các thống kê trung vị khi fit profile.

Đối với 28 camera và bốn nhóm phương tiện, có 112 chuỗi phần dư độc lập. Bảng profile gồm \(28\times4\times2\times96=21\,504\) giá trị, bên cạnh các hệ số lọc. Quy trình tiền xử lý này không yêu cầu GPU.

Phương pháp kết hợp thông tin chu kỳ với trạng thái gần nhất và tạo đầu vào ổn định khi gián đoạn kéo dài. Tuy nhiên, profile thể hiện xu hướng thống kê đã học; khi xảy ra sự kiện bất thường trong thời gian thiếu ảnh, hệ thống không có quan sát mới để nhận diện sự kiện đó. Các hệ số được giữ cố định nên không tự học lại một thay đổi phân phối kéo dài. Việc xử lý độc lập theo camera cũng chưa khai thác khả năng hỗ trợ từ các vị trí lân cận.

Ngoài ra, các khoảng khuyết do vận hành có thể liên quan tới thời điểm hoặc trạng thái của nguồn thu thập. Do đó, quy trình không giả định rằng dữ liệu thiếu hoàn toàn ngẫu nhiên hoặc rằng các giá trị điền phục hồi chính xác mọi diễn biến đã mất. Trong phạm vi triển khai, mục đích là tạo lịch sử đầu vào đồng bộ, giữ được nguồn gốc quan sát và bảo đảm chính sách xử lý nhất quán cho các mô hình dự báo.

**Tài liệu tham khảo**

[1] Scikit-learn. *Common pitfalls and recommended practices — Data leakage*. https://scikit-learn.org/stable/common_pitfalls.html#data-leakage . Truy cập ngày 22/12/2026.

[2] R. E. Kalman. *A New Approach to Linear Filtering and Prediction Problems*. Journal of Basic Engineering, 82(1), 35–45, 1960. https://doi.org/10.1115/1.3662552 .
