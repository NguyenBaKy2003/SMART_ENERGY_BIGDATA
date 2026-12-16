# ĐÁNH GIÁ HIỆU NĂNG XỬ LÝ BIG DATA VÀ TỐI ƯU APACHE SPARK

## 1. Mục tiêu thực nghiệm

Thực nghiệm được tiến hành nhằm đánh giá khả năng xử lý dữ liệu điện năng trên nhiều quy mô và xác định hiệu quả của kỹ thuật Broadcast Hash Join trong Apache Spark.

Hai chiến lược được so sánh là Sort Merge Join (Baseline) và Broadcast Hash Join (Optimized).

## 2. Thiết kế thực nghiệm

Dữ liệu được sinh bằng Generator V2.0.0 với seed 42, chu kỳ quan trắc 30 phút trong 60 ngày. Ba quy mô SMALL, MEDIUM và LARGE lần lượt gồm 576.000, 2.880.000 và 5.760.000 bản ghi, tương ứng 10%, 50% và 100% quy mô LARGE.

Toàn bộ dữ liệu đầu vào được lưu trữ trên Hadoop HDFS 3.3.4. Apache Spark 3.5.3 thực hiện truy vấn trực tiếp trên HDFS.

Mỗi cấu hình được thực hiện một lần warm-up và ba lần đo chính thức. Tổng cộng có 18 lần đo và 6 lần warm-up.

Các điều kiện được giữ cố định gồm Spark local[4], driver memory 2 GB, 16 shuffle partitions, định dạng dữ liệu, truy vấn nghiệp vụ và dữ liệu đầu vào. Adaptive Query Execution và Auto Broadcast Join được tắt để kiểm soát chiến lược Join.

Thời gian khởi tạo Spark và thời gian chuẩn bị truy vấn được đo riêng. Chỉ số hiệu năng chính sử dụng trung vị thời gian thực hiện truy vấn.

## 3. Kết quả thực nghiệm

| Quy mô | Số bản ghi | Baseline (s) | Optimized (s) | Speedup | Giảm runtime |
|---|---:|---:|---:|---:|---:|
| SMALL | 576.000 | 1,556162 | 0,958852 | 1,6229x | 38,38% |
| MEDIUM | 2.880.000 | 2,057245 | 1,371121 | 1,5004x | 33,35% |
| LARGE | 5.760.000 | 3,087755 | 2,517916 | 1,2263x | 18,45% |

Kết quả cho thấy Broadcast Hash Join có thời gian xử lý trung vị thấp hơn Sort Merge Join ở cả ba quy mô.

Ở quy mô LARGE, tốc độ xử lý trung vị của truy vấn tối ưu đạt khoảng 2,288 triệu bản ghi/giây, trong khi Baseline đạt khoảng 1,865 triệu bản ghi/giây.

## 4. Kiểm định tính đúng đắn

Execution Plan của các truy vấn xác nhận chiến lược Baseline sử dụng SortMergeJoin và chiến lược Optimized sử dụng BroadcastHashJoin.

Toàn bộ 18 lần đo chính thức đều đạt điều kiện tương đương kết quả. Các trường dữ liệu định danh và số nguyên được so sánh chính xác; các trường số thực được đối chiếu với sai số tuyệt đối 10⁻⁶ và sai số tương đối 10⁻⁹.

Như vậy, việc thay đổi chiến lược Join không làm thay đổi kết quả nghiệp vụ trong phạm vi sai số kiểm định.

## 5. Nhận xét

Broadcast Hash Join phù hợp với trường hợp bảng Meter Reference có kích thước nhỏ hơn đáng kể so với bảng Reading. Kỹ thuật này giúp tránh việc shuffle bảng Reading tại phép Join.

Mức giảm runtime lớn nhất được ghi nhận ở SMALL với 38,38%. Đối với LARGE, mức giảm runtime đạt 18,45%.

Một lần chạy Optimized tại MEDIUM có thời gian cao hơn lần chạy Baseline tương ứng. Điều này cho thấy hiệu năng có thể chịu ảnh hưởng của trạng thái bộ nhớ đệm, JVM, tài nguyên hệ thống và các yếu tố môi trường.

Việc sử dụng trung vị giúp hạn chế ảnh hưởng của biến động giữa các lần thực thi.

## 6. Giới hạn của thực nghiệm

Hệ thống sử dụng Spark local mode và HDFS một DataNode với replication factor bằng 1. Kết quả không đại diện cho hiệu năng của một cluster phân tán nhiều máy và không chứng minh khả năng chịu lỗi của hệ thống phân tán.

Benchmark được thực hiện sau warm-up, không xóa toàn bộ cache hệ điều hành giữa các lượt đo.

Mỗi cấu hình chỉ có ba lần đo chính thức. Vì vậy, kết quả phù hợp cho đánh giá thực nghiệm trong phạm vi đồ án, nhưng chưa đủ để đưa ra kết luận thống kê tổng quát.

Throughput được công bố là throughput của truy vấn Join và Aggregation cụ thể, không phải throughput của toàn bộ pipeline ETL.

## 7. Kết luận

Thực nghiệm xác nhận hệ thống có khả năng thực hiện truy vấn phân tích trực tiếp trên HDFS với quy mô đến 5,76 triệu bản ghi.

Trong điều kiện thực nghiệm đã thiết lập, Broadcast Hash Join cải thiện thời gian xử lý trung vị từ 18,45% đến 38,38% so với Sort Merge Join, đồng thời duy trì tính tương đương của kết quả truy vấn.

Kết quả cung cấp minh chứng thực nghiệm cho việc lựa chọn và áp dụng kỹ thuật tối ưu truy vấn trong Apache Spark.