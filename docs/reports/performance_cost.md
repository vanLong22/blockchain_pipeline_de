# Báo cáo hiệu năng và chi phí

## Benchmark bố cục Delta cục bộ

Lệnh: `python experiments/partitioning/benchmark.py --rows 20000 --query-runs 3`.

Đây là benchmark **tổng hợp cục bộ**, không dùng sample Parquet, Databricks hay AWS. Dataset cố định có 20.000 dòng, 30 ngày (`target_date = 2026-01-15`); truy vấn đếm một ngày (667 dòng). Query time là trung vị của 3 lượt sau một lượt warm-up. Kích thước là tổng `sizeInBytes` của các file dữ liệu Delta, không gồm transaction log; kích thước trung bình/file = kích thước dữ liệu / số file dữ liệu.

| Bố cục | Kích thước dữ liệu (byte) | Số file | Kích thước TB/file (byte) | Query ngày (ms, median) | Ghi (s) | Optimize (s) |
|---|---:|---:|---:|---:|---:|---:|
| Không phân vùng (`no_partitioning`) | 96.065 | 2 | 48.032,50 | 822,452 | 14,048 | — |
| Phân vùng `date` (`partition_by_date`) | 167.087 | 60 | 2.784,78 | 721,889 | 2,440 | — |
| Liquid cluster theo `date` (`liquid_cluster_by_date`) | 89.559 | 1 | 89.559,00 | 614,340 | 3,587 | 5,971 |

Thời gian chi tiết 3 lượt truy vấn đo được (ms):

* **Không phân vùng:** `858,492`; `822,452`; `775,940`.
* **Phân vùng `date`:** `721,889`; `698,601`; `753,945`.
* **Liquid cluster theo `date`:** `614,340`; `636,233`; `586,562`.

Môi trường: PySpark 3.5.6, Delta Lake 3.3.2, chạy local trên Windows. Benchmark hoàn tất và xuất đủ JSON; Spark chỉ phát sinh cảnh báo không xóa được file JAR tạm khi dừng JVM sau khi đã in kết quả. Không phát sinh chi phí AWS.

Nhận xét: với dataset nhỏ này, lọc ngày ở hai bố cục tổ chức theo `date` đều nhanh hơn bố cục không phân vùng; `liquid_cluster_by_date` đạt trung vị truy vấn thấp nhất (`614,340 ms`) và gom gọn thành 1 file (`89.559 byte`), nhưng tốn thêm `5,971 s` chạy `OPTIMIZE`. `partition_by_date` tạo 60 file rất nhỏ (`2.784,78 byte/file`), khiến tổng dung lượng tăng lên `167.087 byte` do lặp metadata Parquet. Không dùng kết quả này để chốt bố cục production vì quy mô và phân bố dữ liệu tổng hợp không đại diện dữ liệu blockchain thật.

Thời gian ghi được đo theo thứ tự cố định; bố cục đầu tiên chịu chi phí khởi động/cache Spark nên các số thời gian ghi chỉ mang tính quan sát, không phải so sánh công bằng giữa ba lựa chọn.
