# Xây dựng pipeline suy luận phân tán

## Kiến trúc hệ thống Distributed GPU Inference.

Dữ liệu ảnh giao thông thu thập từ nhiều camera có quy mô lớn, phân bố theo các thời điểm khác nhau và tiếp tục gia tăng trong quá trình vận hành. Để chuyển đổi nguồn dữ liệu này thành các quan sát định lượng phục vụ dự báo, khóa luận xây dựng pipeline suy luận phân tán trên GPU. Pipeline thực hiện truy xuất ảnh, suy luận bằng mô hình YOLO đã tinh chỉnh, lọc đối tượng theo vùng quan tâm của từng camera và ghi nhận số lượng phương tiện theo bốn nhóm: xe hai bánh, xe buýt, ô tô và xe tải.

Yêu cầu của hệ thống không chỉ là tăng số ảnh xử lý trong một đơn vị thời gian mà còn bảo đảm khả năng truy xuất nguồn gốc, kiểm soát kết quả trùng lặp và tiếp tục xử lý sau gián đoạn. Do đó, quá trình tính toán được tách khỏi quá trình điều phối và lưu trữ trạng thái. Ảnh và tệp kết quả được đặt tại lớp lưu trữ đối tượng; thông tin tác vụ được quản lý bằng cơ sở dữ liệu và các thông điệp có kích thước nhỏ. Cách phân tách này cho phép bổ sung tài nguyên GPU mà không phải thay đổi quy tắc định danh ảnh hoặc cấu trúc dữ liệu đầu ra.

Kết quả của pipeline được tổ chức thành hai bộ dữ liệu quan sát theo camera và thời gian, tương ứng với mạng 28 camera và mạng mở rộng 138 camera. Bộ dữ liệu 28 camera đã được tổng hợp thành chuỗi một phút dùng cho huấn luyện mô hình dự báo. Đối với mạng 138 camera, kết quả suy luận theo từng ảnh được lưu như nguồn chuỗi thời gian để tổng hợp, đánh giá độ phủ và xây dựng các tập thực nghiệm chuyển giao. Cần phân biệt số dòng kết quả theo ảnh với số bước thời gian sau tổng hợp: nhiều ảnh trong cùng một phút được quy về một quan sát thời gian của camera đó.

Kiến trúc gồm hai nhóm chức năng: lớp điều khiển và lớp xử lý dữ liệu. Lớp điều khiển chịu trách nhiệm lập kế hoạch, phân công tài nguyên, quản lý trạng thái và xác nhận kết quả. Lớp xử lý dữ liệu thực hiện truy xuất ảnh, tiền xử lý, suy luận GPU và tạo tệp kết quả. Bộ điều phối không vận chuyển toàn bộ nội dung ảnh qua hàng đợi sự kiện; thay vào đó, GPU Worker truy xuất dữ liệu trực tiếp từ URI nguồn đã được xác định trong manifest.

Trong quá trình thực nghiệm, hệ thống sử dụng hai cấu hình triển khai phù hợp với đặc điểm của từng nguồn dữ liệu. Đối với dữ liệu lịch sử 28 camera, các tác vụ được lập từ manifest và quản lý tập trung bằng PostgreSQL, Apache Kafka cùng bộ điều phối. Lớp thực thi hỗ trợ nhiều backend; các phiên xử lý thực tế sử dụng các GPU từ xa thông qua Modal hoặc SSH, trong khi Ray được cung cấp như một backend của bộ điều phối. Vì vậy, cơ chế phân tán không phụ thuộc vào một nhà cung cấp GPU duy nhất.

Đối với đợt suy luận mở rộng 138 camera, nguồn ảnh nằm trong Hugging Face Bucket và tiếp tục được bổ sung. Hệ thống triển khai hai shard độc lập trên hai GPU, mỗi shard phụ trách 69 camera. Danh sách camera được cố định theo thứ tự đã định nghĩa trong cohort; shard thứ nhất và thứ hai lần lượt nhận các phần tử ở hai vị trí xen kẽ của danh sách. Mỗi shard có bộ quét nguồn, hàng đợi SQLite và bộ ghi Parquet riêng. Cấu hình này cho phép xử lý đồng thời hai tập camera không giao nhau, đồng thời giảm phụ thuộc kết nối tới lớp điều khiển tập trung trong quá trình xử lý ảnh.

```mermaid
flowchart TB
    subgraph A[Luồng dữ liệu lịch sử 28 camera]
        H28[Ảnh và manifest trên HF] --> O28[Orchestrator]
        K28[Kafka và Inbox / Outbox] <--> O28
        P28[(PostgreSQL: task, lease, output)] <--> O28
        O28 --> W28[GPU Workers: Modal / SSH / Ray backend]
        H28 --> W28
        W28 --> V28[Kiểm tra kết quả và xác nhận commit]
        V28 --> P28
        V28 --> R28[Parquet và committed manifest]
    end
    subgraph B[Luồng suy luận bucket 138 camera]
        H138[HF Bucket được cập nhật liên tục] --> S138[Scanner và phân chia camera]
        S138 --> W0[GPU Worker: shard 0, 69 camera]
        S138 --> W1[GPU Worker: shard 1, 69 camera]
        W0 --> D0[(SQLite checkpoint shard 0)]
        W1 --> D1[(SQLite checkpoint shard 1)]
        D0 --> R138[Parquet và committed manifest theo shard]
        D1 --> R138
    end
    R28 --> T[Chuỗi thời gian camera: bốn nhóm xe]
    R138 --> T
```

**Hình: Hai cấu hình triển khai của pipeline suy luận phân tán.** Các thành phần Kafka và PostgreSQL biểu diễn cấu hình điều phối tập trung của luồng 28 camera; chúng không nằm trên đường xử lý trực tiếp của đợt suy luận bucket 138 camera được trình bày ở đây. Việc nhập kết quả 138 camera vào luồng Kafka/Spark của hệ thống trực tuyến là một bước tích hợp riêng, không phải điều kiện để các shard thực hiện suy luận và ghi nhận kết quả.

## Bộ điều phối tác vụ (Orchestrator).

Bộ điều phối tác vụ, hay Orchestrator, quản lý vòng đời xử lý từ khi một tập ảnh được đưa vào kế hoạch đến khi kết quả được chấp nhận. Trước khi cấp tác vụ cho GPU, hệ thống thực hiện discovery để xác định nguồn dữ liệu, phiên bản nguồn, danh sách camera, dấu thời gian và các tham chiếu đến đối tượng ảnh. Thông tin này được ghi vào manifest. Trong trường hợp nguồn là một repository có phiên bản, revision của repository được cố định; với bucket, descriptor của ảnh gắn với phiên bản nội dung nguồn thông qua Xet hash. Nhờ đó, một lần xử lý có thể được đối chiếu lại với chính dữ liệu đã dùng thay vì đọc nhầm nội dung mới tại một đường dẫn có thể thay đổi.

Ba cấp định danh được sử dụng gồm lần chạy, tác vụ và lần thực thi. Lần chạy, được nhận diện bởi `run_id`, gắn với tập dữ liệu cùng cấu hình suy luận. Tác vụ, được nhận diện bởi `task_id`, tương ứng với một phần công việc được lập từ manifest. Một tác vụ có thể được thực hiện nhiều lần khi có lỗi; mỗi lần được cấp một `attempt_id` riêng. Việc tách tác vụ khỏi lần thực thi cho phép hệ thống ghi lại lịch sử thử lại mà không tạo thêm một kết quả chính thức cho cùng tác vụ.

Đơn vị phân phối tác vụ được phân biệt với batch suy luận. Một tác vụ có thể bao gồm nhiều ảnh và được chia thành nhiều batch để đưa qua GPU. Kích thước tác vụ quyết định mức độ phân công và phạm vi xử lý lại, còn kích thước batch ảnh hưởng trực tiếp đến bộ nhớ và hiệu quả tính toán trên GPU. Việc thay đổi số worker vì thế không đòi hỏi thay đổi định nghĩa của một quan sát hoặc định dạng đầu ra.

Trong cấu hình điều phối tập trung, Orchestrator chỉ cấp việc cho worker đang sẵn sàng. Khi tác vụ được nhận, hệ thống tạo lease có thời hạn và gắn với định danh lần thực thi. Trong suốt quá trình xử lý, heartbeat gia hạn lease theo chính sách đã định. Nếu worker mất kết nối hoặc quá thời hạn, bộ điều phối thu hồi quyền xử lý và đưa tác vụ vào cơ chế thử lại. Kết quả gửi về từ một lần thực thi đã mất lease không được chấp nhận để thay thế kết quả hiện hành.

Trong cấu hình 138 camera, chức năng discovery và cấp việc được phân bố vào từng shard. Scanner vừa quét các khoảng thời gian gần nhất, vừa thực hiện đối soát lịch sử theo từng phần. Ảnh mới được đăng ký vào hàng đợi có giới hạn thay vì chỉ lập một danh sách đầu vào duy nhất tại thời điểm khởi chạy. Mỗi shard chỉ có một tiến trình sở hữu quyền suy luận trên checkpoint của mình; các tiến trình đọc trạng thái và sao lưu không thay thế quyền sở hữu này.

## GPU Workers.

GPU Worker là đơn vị trực tiếp thực hiện mô hình nhận diện. Mỗi worker khởi tạo mô hình YOLO một lần và giữ mô hình trong bộ nhớ GPU qua nhiều batch. Quá trình nạp mô hình đồng thời kiểm tra trọng số, ánh xạ lớp phương tiện, cấu hình ROI và các tham số suy luận. Trong các thí nghiệm YOLOv8 tạo hai bộ dữ liệu được sử dụng ở phần này, trọng số mô hình được cố định bằng SHA-256. ROI được cấu hình riêng cho từng camera và được kiểm tra với kích thước ảnh thực tế.

Một batch xử lý đi qua các bước: truy xuất ảnh theo descriptor; kiểm tra kích thước và mã kiểm tra nội dung; giải mã ảnh; chuẩn bị đầu vào cho mô hình; suy luận và hậu xử lý phát hiện; áp dụng điều kiện thuộc ROI; cuối cùng chuyển các phát hiện hợp lệ thành vector số lượng phương tiện. Dấu thời gian đầu ra được giữ theo thời điểm chụp ảnh và chuẩn hóa về UTC, không thay bằng thời điểm worker hoàn tất suy luận.

Để giảm thời gian GPU chờ dữ liệu, việc tải ảnh và suy luận được tổ chức chồng lấp. Ở cấu hình 138 camera sau tối ưu, lớp vận chuyển tải trước tối đa 128 ảnh mỗi lô và sử dụng hai luồng tải; GPU vẫn suy luận với batch 16 và độ chính xác FP32. Bộ đệm ảnh sẵn sàng được giới hạn về số lượng, đồng thời giới hạn số lượt tải đang chờ. Ảnh được tải trước chỉ trở thành kết quả chính thức khi thread xử lý chính đã thực hiện suy luận và ghi nhận thành công. Điều này tránh việc nhầm lẫn giữa ảnh đã tải xuống và ảnh đã được xử lý.

Khi scanner bổ sung các ảnh có thời điểm cũ hơn, thứ tự ưu tiên của hàng đợi có thể thay đổi. Worker kiểm tra phần dữ liệu chưa có trong bộ đệm và gom yêu cầu bổ sung thành lô vận chuyển lớn hơn, thay vì liên tục phát sinh các yêu cầu tải nhỏ. Việc giới hạn tốc độ truy cập API và áp dụng backoff khi gặp giới hạn dịch vụ giúp giảm lỗi tạm thời từ nguồn lưu trữ.

Hiệu quả của phương án này được đánh giá bằng thông lượng toàn pipeline, thay vì chỉ quan sát mức sử dụng GPU tại một thời điểm. Trong các cửa sổ đo hai phút của đợt 138 camera, tổng thông lượng hai shard tăng từ khoảng 18,79 lên 39,97 ảnh/giây sau thay đổi lớp vận chuyển. Đây là kết quả quan sát ngắn trên dữ liệu và điều kiện mạng thay đổi. Lần kiểm tra muộn hơn cho thấy thông lượng vẫn dao động; vì vậy các số liệu trên không được xem là cam kết thông lượng duy trì hoặc bằng chứng rằng hệ thống đã đạt trạng thái gần thời gian thực.

## Cơ chế truyền tải sự kiện bằng Apache Kafka.

Trong cấu hình điều phối tập trung, Apache Kafka được sử dụng để truyền yêu cầu xử lý và các sự kiện vòng đời tác vụ. Nội dung thông điệp bao gồm các định danh, tham chiếu manifest, thông tin phiên bản cấu hình và các trường điều khiển cần thiết. Nội dung nhị phân của ảnh không được đưa trực tiếp vào Kafka. Cách tổ chức này giảm kích thước thông điệp và cho phép các worker đọc ảnh trực tiếp từ lớp lưu trữ đối tượng.

Các nhóm topic của pipeline batch được tổ chức như sau:

| Topic | Vai trò |
|---|---|
| `traffic.inference.tasks.v1` | Thông báo tác vụ đã được lập và sẵn sàng tiếp nhận |
| `traffic.inference.events.v1` | Ghi nhận sự kiện thay đổi trạng thái tác vụ |
| `traffic.inference.results.v1` | Thông báo kết quả đã được xác nhận commit |
| `traffic.inference.dlq.v1` | Lưu sự kiện lỗi không hợp lệ hoặc tác vụ thất bại cần kiểm tra |

Khóa thông điệp gắn với tác vụ giúp các sự kiện liên quan đến cùng tác vụ được phân vùng nhất quán. Tuy nhiên, hệ thống không giả định có thứ tự toàn cục giữa mọi partition. Thứ tự thời gian của dữ liệu phục vụ dự báo được xác định từ `observed_at`, thay vì thứ tự một worker nhận hoặc hoàn thành thông điệp.

Việc truyền thông điệp được thiết kế theo hướng có thể giao lại khi xảy ra lỗi. Consumer chỉ commit offset sau khi giao dịch tiếp nhận thông điệp trong cơ sở dữ liệu đã thành công. Nếu tiến trình dừng giữa thời điểm giao dịch hoàn tất và thời điểm commit offset, thông điệp có thể được nhận lại; bảng inbox và định danh sự kiện được dùng để nhận diện trường hợp này. Producer bật idempotence và yêu cầu xác nhận ghi, nhưng cơ chế đó không tự tạo một giao dịch nguyên tử bao trùm Kafka, PostgreSQL và tệp Parquet. Tài liệu Kafka cũng phân biệt bảo đảm trong nội bộ Kafka với việc phối hợp cùng hệ thống lưu trữ bên ngoài. [1](https://kafka.apache.org/41/design/design/)

Transactional outbox được sử dụng để gắn việc cập nhật trạng thái với việc tạo sự kiện cần phát. Trong một giao dịch PostgreSQL, hệ thống đồng thời thay đổi trạng thái tác vụ và ghi bản ghi outbox. Một tiến trình publisher đọc các sự kiện chưa được xác nhận, gửi chúng tới Kafka và cập nhật dấu xác nhận sau khi nhận phản hồi. Nếu publisher dừng sau khi Kafka đã nhận nhưng trước khi cơ sở dữ liệu cập nhật, sự kiện có thể được phát lại; phía nhận vẫn phải xử lý idempotent. Do đó, bảo đảm phù hợp của pipeline là giao nhận có thể lặp kết hợp với xác nhận kết quả chống trùng, không phải mỗi phép suy luận vật lý chỉ được thực hiện duy nhất một lần trong mọi tình huống.

## Quản lý trạng thái xử lý bằng PostgreSQL.

PostgreSQL lưu trạng thái chuẩn của các tác vụ trong cấu hình tập trung. Thay vì sử dụng trạng thái trong bộ nhớ của coordinator làm căn cứ hoàn thành công việc, hệ thống lưu riêng thông tin lần chạy, tác vụ, lần thực thi và đầu ra đã được chấp nhận. Các quan hệ chính gồm:

| Quan hệ | Thông tin quản lý |
|---|---|
| `runs` | Cấu hình lần chạy, dấu nhận diện đặc tả và quy mô dữ liệu dự kiến |
| `tasks` | Manifest, trạng thái hiện hành, thời điểm có thể chạy và lease |
| `task_attempts` | Worker, lần thực thi, môi trường, thời gian và lỗi |
| `inbox_messages` | Thông điệp đã tiếp nhận và định danh chống xử lý trùng |
| `outbox_events` | Sự kiện cần phát và trạng thái xác nhận gửi |
| `committed_outputs` | URI, checksum, số dòng và lần thực thi của đầu ra chính thức |

Khi nhiều coordinator cùng tìm tác vụ, truy vấn chọn việc sử dụng khóa hàng kết hợp `FOR UPDATE SKIP LOCKED`. Các hàng đã được giao dịch khác giữ khóa sẽ được bỏ qua, cho phép những tác vụ còn lại được phân công mà không phải chờ trên cùng một hàng. PostgreSQL xác định đây là một trường hợp sử dụng thích hợp của `SKIP LOCKED` đối với bảng có vai trò hàng đợi, thay vì một cơ chế đọc nhất quán cho mọi loại truy vấn. [2](https://www.postgresql.org/docs/current/sql-select.html#SQL-FOR-UPDATE-SHARE)

Vòng đời tác vụ được biểu diễn bởi các trạng thái `PLANNED`, `QUEUED`, `RUNNING`, `RETRY_WAIT`, `SUCCEEDED` và `FAILED`. Một tác vụ bắt đầu ở trạng thái đã lập kế hoạch, được đưa vào hàng đợi sau khi tiếp nhận yêu cầu, rồi chuyển sang trạng thái đang chạy khi được cấp lease. Tác vụ thành công chỉ sau khi đầu ra đã được kiểm tra và ghi vào danh mục kết quả được commit. Lỗi có thể phục hồi dẫn tới trạng thái chờ thử lại; lỗi vĩnh viễn hoặc vượt giới hạn số lần thực thi dẫn tới trạng thái thất bại.

Trong quá trình xác nhận kết quả, hệ thống khóa bản ghi tác vụ và kiểm tra đồng thời `attempt_id`, `lease_token`, trạng thái hiện hành và thời hạn lease. Khóa chính trên cặp lần chạy và tác vụ trong `committed_outputs` ngăn hai lần thực thi cùng được chọn làm đầu ra chính thức. Cơ chế này tạo hàng rào đối với worker trả kết quả muộn, đồng thời duy trì tính nhất quán của các phép thống kê tiến độ.

Đối với cấu hình 138 camera, trạng thái được lưu bằng SQLite riêng cho từng shard, gồm các quan hệ định danh, trạng thái điều khiển, ảnh, cảnh báo nguồn và đầu ra đã xuất. SQLite sử dụng chế độ WAL để hỗ trợ các giao dịch đọc giám sát và sao lưu trong khi worker ghi kết quả. Tuy nhiên, WAL không thay thế cơ sở dữ liệu điều phối nhiều máy: việc ghi và đọc WAL phụ thuộc cơ chế chia sẻ trên cùng máy, và mỗi shard vẫn phải có quyền sở hữu ghi rõ ràng. [3](https://sqlite.org/wal.html) Vì vậy, PostgreSQL tập trung và SQLite tại shard là hai cách tổ chức trạng thái theo hai cấu hình triển khai, không phải hai nguồn trạng thái đồng thời cho cùng một tác vụ.

## Cơ chế phục hồi lỗi và tiếp tục xử lý.

Cơ chế phục hồi được thiết kế ở mức thông điệp, tác vụ và kết quả. Lỗi mạng hoặc lỗi tạm thời từ nguồn ảnh được xử lý bằng thử lại có khoảng nghỉ. Các tác vụ bị gián đoạn do mất worker được thu hồi sau khi lease hết hạn. Lần thực thi mới tạo định danh riêng và chỉ được phép xác nhận đầu ra nếu đang giữ lease hợp lệ. Ảnh không thể giải mã hoặc vi phạm điều kiện dữ liệu được ghi nhận bằng trạng thái lỗi cùng mã lỗi; trường hợp này được phân biệt với một ảnh hợp lệ có số phương tiện bằng không.

Đầu ra của một lần thực thi được tạo như một tệp ứng viên trước khi được công bố chính thức. Nếu worker dừng sau khi ghi tệp nhưng trước khi commit vào cơ sở dữ liệu, tệp đó chưa thuộc tập dữ liệu chính thức. Ngược lại, nếu sự kiện thông báo thành công chưa được gửi sau khi cơ sở dữ liệu đã commit, outbox cho phép phát lại sự kiện mà không yêu cầu chọn lại một đầu ra khác. Đọc dữ liệu theo danh mục đầu ra được commit, thay vì quét toàn bộ thư mục, là điều kiện quan trọng để loại các tệp ứng viên hoặc tệp không còn được tham chiếu khỏi dữ liệu phân tích.

Trong luồng 138 camera, kết quả được ghi theo giao dịch vào SQLite trước khi xuất thành các part Parquet. Bộ ghi tạo tệp tạm, hoàn tất ghi và đồng bộ dữ liệu, sau đó đổi tên sang tên tệp cuối và đăng ký part trong bảng `outputs`. Danh sách này được công bố qua `committed_outputs.json`. Khi tiến trình khởi động lại, các ảnh đã được ghi nhận hoàn tất không bị đưa vào hàng đợi suy luận thông thường. Một batch bị ngắt trước khi giao dịch kết quả hoàn tất có thể được tính lại; bản ghi đã commit vẫn được nhận diện bằng định danh nguồn.

Quá trình tiếp tục xử lý còn kiểm tra tính tương thích của mô hình và quy tắc đếm. Các giá trị nhận diện được xây dựng từ cấu hình công việc, trọng số, ROI, mã thực thi liên quan và môi trường suy luận. Việc thay đổi các thành phần này không được âm thầm dùng chung checkpoint với kết quả cũ. Khi chuyển GPU, cần khôi phục cả checkpoint và các part đã được tham chiếu, thay vì chỉ khôi phục danh sách ảnh đang chờ.

Để giảm rủi ro mất dữ liệu khi máy GPU ngừng hoạt động, snapshot của luồng 138 camera được sao lưu trực tiếp lên Hugging Face Bucket. Snapshot gồm SQLite nhất quán, các part được chọn từ bảng đầu ra, manifest và metadata phục hồi. Payload được mã hóa trước khi upload; hệ thống kiểm tra nội dung nguồn, tải lại payload đã mã hóa để đối chiếu checksum và công bố receipt sau khi xác minh. Snapshot có thời điểm chốt dữ liệu xác định; một receipt cũ không chứng minh các kết quả phát sinh sau thời điểm đó đã được sao lưu. Đối với lần dừng hai pod ngày 19/12/2026, worker được dừng mềm, xuất hết kết quả, xác minh snapshot cuối rồi mới gọi thao tác stop tại nhà cung cấp.

Các cơ chế trên hỗ trợ phục hồi lỗi và tiếp tục công việc, nhưng không đồng nghĩa toàn bộ hệ thống đã có tính sẵn sàng cao. Cấu hình batch sử dụng một bản sao dữ liệu Kafka không bảo đảm chịu mất toàn bộ broker hoặc volume; đồng thời checkpoint trên disk tạm vẫn cần bản sao ngoài máy. Khả năng bảo toàn trạng thái phụ thuộc cả giao thức commit lẫn độ bền của nơi lưu trữ.

## Lưu trữ kết quả suy luận dưới dạng Parquet.

Apache Parquet được lựa chọn để lưu kết quả suy luận do tổ chức lưu trữ theo cột và hỗ trợ các cơ chế mã hóa, nén dữ liệu. Cấu trúc này phù hợp với các phép đọc chọn cột, lọc theo thời gian, nhóm theo camera và tổng hợp dữ liệu phục vụ dự báo. [4](https://parquet.apache.org/docs/overview/) Mỗi tệp chứa nhiều quan sát, thay vì tạo một tệp riêng cho từng ảnh, nhằm giảm số lượng đối tượng nhỏ cần quản lý.

Lược đồ kết quả có thể khác nhau ở các trường điều phối giữa hai cấu hình, nhưng cùng bảo toàn các trường nghiệp vụ sau:

| Nhóm trường | Nội dung |
|---|---|
| Định danh nguồn | `source_image_id`, tham chiếu repository/bucket, revision hoặc Xet hash |
| Camera và thời gian | `camera_id`, `observed_at` theo UTC |
| Kết quả đếm | `count_2wheel`, `count_bus`, `count_car`, `count_truck` |
| Chất lượng xử lý | `status`, `error_code`, cờ đạt giới hạn số phát hiện |
| Truy xuất nguồn gốc | Checksum ảnh và định danh mô hình/chính sách suy luận |
| Điều phối theo cấu hình | Run, task và attempt trong luồng tập trung; shard và ledger trong luồng bucket |

Trước khi chấp nhận tệp, hệ thống kiểm tra lược đồ, số dòng dự kiến, tính duy nhất của định danh nguồn và sự khớp giữa ảnh đầu vào với camera, dấu thời gian tương ứng. Các số đếm của quan sát thành công phải không âm; nếu có trường tổng số xe, giá trị đó phải bằng tổng bốn nhóm. Checksum được sử dụng để kiểm chứng nội dung tệp trong quá trình truyền, lưu trữ và phục hồi.

Gọi \(\mathcal{I}_{i,t}\) là tập ảnh hợp lệ của camera \(i\) trong cửa sổ một phút \([t-60,t)\), và \(c_{j,k}\) là số phương tiện thuộc nhóm \(k\) được đếm trong ROI của ảnh \(j\). Giá trị chuỗi thời gian được tổng hợp theo:

\[
x_{i,t,k}=\frac{1}{|\mathcal{I}_{i,t}|}\sum_{j\in\mathcal{I}_{i,t}}c_{j,k},\qquad k\in\{1,2,3,4\},\quad |\mathcal{I}_{i,t}|>0.
\]

Dữ liệu sau tổng hợp được căn chỉnh theo thứ tự camera cố định để tạo biểu diễn \(\mathbf{X}\in\mathbb{R}^{T\times N\times 4}\), trong đó \(T\) là số bước một phút và \(N\) là số node của graph. Metadata đi kèm ghi nhận số ảnh và khoảng thời gian quan sát trong từng cửa sổ, giúp các thực nghiệm sau đó đánh giá độ phủ theo cùng một chính sách. Dữ liệu được sắp theo thời điểm chụp ảnh, không theo thời điểm kết quả tới bộ điều phối.

Về ý nghĩa đo lường, đại lượng trên là trung bình số phương tiện hiện diện trong ROI qua các ảnh của một phút. Pipeline không theo dõi danh tính phương tiện xuyên khung hình để đếm số lượt đi qua một mặt cắt đường. Do đó, các giá trị này được sử dụng như chuỗi quan sát mức hiện diện phương tiện phục vụ bài toán dự báo, không đồng nhất trực tiếp với lưu lượng vật lý tính bằng số phương tiện duy nhất đi qua trong một phút.

Đối với mạng 28 camera, kết quả YOLOv8 được hợp nhất từ hai lần chạy đã xác định nguồn, tạo bộ dữ liệu gồm 2.544.857 quan sát đầu ra theo ảnh, trong đó metadata ghi nhận một quan sát lỗi. Trên cơ sở các quan sát này, bộ chuỗi thời gian một phút đã được xây dựng với kích thước \(39\,650\times28\times4\). Khoảng thời gian được ghi trong metadata là từ 02/11/2026 lúc 16:02 đến 30/11/2026 lúc 04:51 theo UTC. Bộ dữ liệu này cung cấp đầu vào cho các thí nghiệm dự báo trên mạng camera nguồn.

Đối với mạng mở rộng, hai shard tạo tổng cộng 5.935.840 kết quả suy luận thành công trước lần dừng được kiểm chứng ngày 19/12/2026. Trong đó, shard 0 lưu 2.994.384 kết quả và shard 1 lưu 2.941.456 kết quả. Toàn bộ kết quả hoàn tất đã được xuất và đưa vào snapshot cuối; không còn kết quả hoàn tất đang chờ export tại thời điểm chốt. Checkpoint đồng thời bảo toàn trạng thái của hàng đợi chưa xử lý để có thể tiếp tục công việc khi cấp lại GPU.

Cohort mở rộng được cấu hình cho 138 camera, nhưng phép đối soát dữ liệu đã xuất ghi nhận 137 camera có quan sát. Tên nguồn thu thập 144 camera không được sử dụng để suy ra rằng thực nghiệm đã bao phủ đủ 144 camera. Trong snapshot đối soát 5.855.776 quan sát trước mốc dừng cuối, đoạn từ 16/12/2026 lúc 03:01 đến 19/12/2026 lúc 06:37 UTC có độ phủ tốt phần lớn graph và tương ứng với lưới 4.537 bước một phút. Đây là số bước của khoảng thời gian được kiểm tra độ phủ, không phải bằng chứng rằng tensor huấn luyện đầy đủ 138 node đã được xuất trong lần đối soát đó.

| Đặc điểm | Bộ dữ liệu 28 camera | Bộ dữ liệu mở rộng 138 camera |
|---|---|---|
| Phạm vi cấu hình | 28 camera | 138 camera; 137 camera có quan sát trong đối soát |
| Số quan sát theo ảnh được ghi nhận | 2.544.857; gồm một quan sát lỗi | 5.935.840 kết quả thành công tại snapshot cuối |
| Nhóm phương tiện | Xe hai bánh, xe buýt, ô tô, xe tải | Cùng bốn nhóm phương tiện |
| Cấu hình suy luận | Điều phối tác vụ tập trung, GPU từ xa | Hai shard, mỗi shard phụ trách 69 camera |
| Lưu trạng thái trong đợt xử lý | PostgreSQL, inbox/outbox và lease | SQLite/WAL tại từng shard |
| Dạng kết quả bền vững | Parquet cùng metadata đầu ra | Parquet cùng checkpoint và committed manifest |
| Trạng thái chuỗi một phút | Đã có tensor 39.650 × 28 × 4 | Đã có nguồn quan sát; đối soát đoạn 4.537 phút trước snapshot cuối |
| Vai trò thực nghiệm | Dữ liệu nguồn cho mô hình dự báo | Dữ liệu mạng mở rộng để đánh giá chuyển giao và quy mô |

Như vậy, pipeline tạo ra hai bộ dữ liệu quan sát chuỗi thời gian có cấu trúc thống nhất về camera, dấu thời gian và bốn nhóm phương tiện, đồng thời duy trì metadata để tái lập quá trình xử lý. Sự khác biệt về phạm vi camera và cấu hình triển khai cho phép kiểm chứng khả năng mở rộng của hạ tầng, nhưng không tự chứng minh mô hình dự báo đã tổng quát tốt sang mạng mới. Đánh giá độ chính xác của mô hình dự báo trên hai bộ dữ liệu được thực hiện ở phần thực nghiệm tương ứng.

**Tài liệu tham khảo**

[1] Apache Software Foundation. *Apache Kafka: Design — Message Delivery Semantics*. https://kafka.apache.org/41/design/design/ . Truy cập ngày 21/12/2026.

[2] PostgreSQL Global Development Group. *SELECT — The Locking Clause*. https://www.postgresql.org/docs/current/sql-select.html#SQL-FOR-UPDATE-SHARE . Truy cập ngày 21/12/2026.

[3] SQLite. *Write-Ahead Logging*. https://sqlite.org/wal.html . Truy cập ngày 21/12/2026.

[4] Apache Software Foundation. *Apache Parquet: Overview*. https://parquet.apache.org/docs/overview/ . Truy cập ngày 21/12/2026.
