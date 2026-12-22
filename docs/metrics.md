# Định nghĩa chỉ số (lớp ngữ nghĩa)

Mọi chỉ số báo cáo phải theo định nghĩa ở đây.

| Chỉ số | Công thức | Lọc | Đơn vị |
|---|---|---|---|
| fee_rate | fee / virtual_size | is_coinbase = false, virtual_size > 0 | theo nguồn (cần xác nhận) |
| median_fee_rate_daily | trung vị fee_rate theo date | như trên | |
| p25/p75_fee_rate_daily | phân vị 25/75 | như trên | |
| tx_count_daily | đếm txid | có thể tách coinbase | giao dịch |
| avg_virtual_size | trung bình virtual_size | | |
| avg_input_count | trung bình input_count | is_coinbase = false | |
| coinbase_share | số coinbase / tổng giao dịch | | % |
| fee_rate_by_hour | trung bình fee_rate theo giờ UTC của block_timestamp | như trên | |
| fee_rate_by_script_type | trung bình fee_rate theo outputs.type (tách riêng, tránh nhân dòng) | như trên | |

## Quy tắc
- Múi giờ chuẩn: UTC.
- Giá trị rỗng: không thay bằng 0 mặc định; ghi rõ quy tắc xử lý.
- Sau explode outputs/inputs: kiểm tra tổng không bị nhân đôi trước khi tính chỉ số cấp giao dịch.
