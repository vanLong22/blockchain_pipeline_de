# Định nghĩa chỉ số (lớp ngữ nghĩa)

Mọi chỉ số báo cáo phải theo định nghĩa ở đây.

| Chỉ số | Công thức | Lọc | Đơn vị |
|---|---|---|---|
| fee_rate | fee / virtual_size | is_coinbase = false, fee không null, virtual_size > 0 | BTC/vB |
| median_fee_rate_daily | trung vị xấp xỉ fee_rate theo date | như trên | BTC/vB |
| p25/p75_fee_rate_daily | phân vị xấp xỉ 25/75 của fee_rate theo date | như trên | BTC/vB |
| avg_fee_rate_daily | trung bình fee_rate theo date | như trên | BTC/vB |
| tx_count_daily | đếm txid | có thể tách coinbase | giao dịch |
| avg_virtual_size | trung bình virtual_size | | vB |
| avg_input_count | trung bình input_count | is_coinbase = false | đầu vào/giao dịch |
| coinbase_share | 100 * số coinbase / tổng giao dịch | | % (0-100) |
| fee_rate_by_hour | trung bình fee_rate theo giờ UTC của block_timestamp | như fee_rate | BTC/vB |
| fee_rate_by_script_type | trung bình fee_rate theo outputs.type, mỗi giao dịch chỉ tính một lần cho mỗi loại script | như fee_rate | BTC/vB |

## Quy tắc
- Múi giờ chuẩn: UTC.
- Không thay giá trị null bằng 0. `fee_rate` là null cho coinbase, `fee` null hoặc `virtual_size` null/không dương; các hàm trung bình/phân vị bỏ qua giá trị null.
- Các phân vị dùng `percentile_approx` với `accuracy=10000`; kết quả là xấp xỉ.
- `coinbase_share` dùng tổng số dòng giao dịch làm mẫu số; `is_coinbase` null không được tính là coinbase.
- `avg_virtual_size` tính trên mọi giao dịch và bỏ qua virtual_size null. `avg_input_count` chỉ tính giao dịch không phải coinbase và bỏ qua input_count null.
- Bảng theo `outputs.type` được tạo riêng: trước khi nối với fact, khử trùng cặp `(date, txid, script_type)`. Một giao dịch có thể được tính một lần ở nhiều loại script khác nhau.
- Sau explode outputs/inputs, kiểm tra tổng không bị nhân đôi trước khi tính chỉ số cấp giao dịch.

## Grain và kiểu dữ liệu Gold

| Bảng | Grain | Ghi chú |
|---|---|---|
| `gold.fact_transactions` | `(date, txid)` | Một dòng cho mỗi giao dịch Silver; giữ coinbase, nhưng `fee_rate` của coinbase là null |
| `gold.dim_date` | `date` | Một dòng cho mỗi ngày có giao dịch |
| `gold.metrics_daily` | `date` | Đếm giao dịch gồm coinbase; các metric phí loại coinbase |
| `gold.metrics_hourly` | `(date, hour_utc)` | `hour_utc` từ 0 đến 23; đếm giao dịch gồm coinbase, metric phí chỉ dùng giao dịch đủ điều kiện |
| `gold.fee_rate_by_script_type` | `(date, script_type)` | Một giao dịch chỉ đóng góp một lần cho mỗi loại output script trong cùng ngày |

Các giá trị phí và `fee_rate` được lưu bằng decimal (`fee` theo `decimal(20,8)` BTC; `fee_rate` theo `decimal(28,16)` BTC/vB). `coinbase_share` là phần trăm từ 0 đến 100, lưu bằng `decimal(9,4)`. Trung bình kích thước và số inputs lưu bằng `decimal(20,4)`.
