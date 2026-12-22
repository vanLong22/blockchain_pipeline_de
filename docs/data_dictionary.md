# Từ điển dữ liệu - bảng transactions (nguồn)

> Ý nghĩa và đơn vị đã được đối chiếu với mẫu Parquet cục bộ. Các thông tin không thể suy ra chỉ từ mẫu đều được ghi rõ là cần xác nhận thêm với tài liệu nguồn.

| Cột | Kiểu | Mô tả | Ghi chú |
|---|---|---|---|
| txid | string | Mã giao dịch | Khóa dự kiến |
| hash | string | Mã băm giao dịch | Có thể khác txid đối với giao dịch witness; cần xác nhận bằng tài liệu nguồn |
| version | int64 | Phiên bản giao dịch | |
| size | int64 | Kích thước thô | Byte |
| virtual_size | int64 | Kích thước quy đổi tính phí | Byte; dùng để tính phí theo đơn vị kích thước |
| lock_time | int64 | Tham số khóa thời gian | |
| block_hash | string | Mã khối chứa giao dịch | |
| block_number | int64 | Số khối | |
| index | int64 | Thứ tự giao dịch trong khối | |
| block_timestamp | timestamp[ns] | Thời điểm khối | UTC theo quy ước repository; schema Parquet không chứa thông tin múi giờ |
| input_count | int64 | Số đầu vào | Không null trong mẫu; khớp len(inputs) trên các dòng có thể kiểm tra |
| output_count | int64 | Số đầu ra | Không null; khớp len(outputs) trên toàn bộ mẫu |
| input_value | double | Tổng giá trị đầu vào | Nguồn: BTC; Silver: decimal(20,8) BTC; null ở 133 giao dịch coinbase trong mẫu |
| output_value | double | Tổng giá trị đầu ra | Nguồn: BTC; Silver: decimal(20,8) BTC; giá trị 0 xuất hiện 346 dòng |
| fee | double | Phí giao dịch | Nguồn: BTC; Silver: decimal(20,8) BTC; null ở 133 giao dịch coinbase trong mẫu |
| is_coinbase | bool | Giao dịch thưởng cho thợ đào | Loại khỏi phân tích phí |
| inputs | list<struct> | Danh sách đầu vào | address, index, required_signatures, script_asm, script_hex, sequence, spent_output_index, spent_transaction_hash, txinwitness, type, value; null ở 133 giao dịch coinbase |
| outputs | list<struct> | Danh sách đầu ra | address, index, required_signatures, script_asm, script_hex, type, value |
| date | string | Ngày phân vùng của nguồn | Khớp ngày UTC của block_timestamp trên toàn bộ mẫu; ép sang kiểu date ở silver |
| last_modified | timestamp[ns] | Thời điểm file được ghi | Dùng đối chiếu lần nạp |

## Quy tắc kiểu dữ liệu ở Silver

- Chuyển `fee`, `input_value`, `output_value` và trường `value` lồng trong `inputs`/`outputs` sang `decimal(20,8)` theo đơn vị BTC. Độ chính xác 8 chữ số thập phân biểu diễn được 1 satoshi (0,00000001 BTC).
- Chuyển `date` từ chuỗi sang `DateType`.
- Loại bỏ `script_hex` và `script_asm` khỏi `inputs`/`outputs`, cùng `txinwitness` khỏi `inputs`. Mảng `inputs`/`outputs` sau khi bỏ các trường nặng vẫn được giữ trong `silver.transactions` để kiểm tra số phần tử, đồng thời bung thành `silver.tx_inputs` và `silver.tx_outputs`.
