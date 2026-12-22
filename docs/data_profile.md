# Hồ sơ dữ liệu - Mẫu Parquet

## Phạm vi

- Nguồn: `sample_data/transactions/date=2026-12-19/part-00000-80e33b13-c50e-4a52-bc50-a92b570300f8-c000.snappy.parquet`
- Công cụ: PyArrow
- Số dòng: 537.238
- Phạm vi: chỉ đọc và phân tích một file mẫu cục bộ. Không truy cập AWS hoặc viết pipeline code.

## Tỷ lệ null ở cấp bảng

| Cột | Số giá trị null | Tỷ lệ null |
|---|---:|---:|
| txid | 0 | 0.000000% |
| hash | 0 | 0.000000% |
| version | 0 | 0.000000% |
| size | 0 | 0.000000% |
| block_hash | 0 | 0.000000% |
| block_number | 0 | 0.000000% |
| index | 0 | 0.000000% |
| virtual_size | 0 | 0.000000% |
| lock_time | 0 | 0.000000% |
| input_count | 0 | 0.000000% |
| output_count | 0 | 0.000000% |
| is_coinbase | 0 | 0.000000% |
| output_value | 0 | 0.000000% |
| outputs | 0 | 0.000000% |
| block_timestamp | 0 | 0.000000% |
| date | 0 | 0.000000% |
| last_modified | 0 | 0.000000% |
| fee | 133 | 0.024756% |
| input_value | 133 | 0.024756% |
| inputs | 133 | 0.024756% |

## Khoảng giá trị yêu cầu

| Cột | Giá trị nhỏ nhất | Giá trị lớn nhất | Số bằng 0 | Số âm |
|---|---:|---:|---:|---:|
| fee | 0.0 | 0.24993796 | 27 | 0 |
| input_value | 0.00000002 | 21681.52261792 | 0 | 0 |
| output_value | 0.0 | 21681.52259982 | 346 | 0 |
| virtual_size | 67 | 99430 | 0 | 0 |

Thang đo quan sát và quy ước Bitcoin cho thấy `fee`, `input_value` và `output_value` được biểu diễn bằng BTC trong mẫu này. `size` và `virtual_size` được biểu diễn bằng byte.

## Phí coinbase và hành vi giá trị null

- Số giao dịch coinbase: 133
- Giao dịch coinbase có `fee` null: 133 (100%)
- Giao dịch coinbase có `fee` bằng 0: 0
- Khoảng `fee` của coinbase: không xác định vì mọi giá trị fee quan sát đều là null
- `input_value` cũng là null ở cả 133 giao dịch coinbase
- `inputs` là null ở cả 133 giao dịch coinbase

Không quan sát thấy giá trị fee âm.

## Tính nhất quán giữa date và timestamp

- `date` khớp với ngày UTC của `block_timestamp` trên toàn bộ 537.238 dòng.
- Số dòng khớp: 537.238
- Số dòng không khớp: 0
- Số cặp giá trị null: 0
- Ngày phân vùng của mẫu là `2026-12-19`.

`block_timestamp` được lưu dưới kiểu `timestamp[ns]` mà không có thông tin múi giờ trong schema Parquet. Phân tích này áp dụng quy ước UTC của toàn repository.

## Tính nhất quán của input_count

- Số dòng với `input_count == len(inputs)`: 537.105
- Số dòng không khớp: 0
- Số dòng không thể kiểm tra: 133

## Đề xuất sửa `docs/data_dictionary.md`

1. Xác nhận và thay thế các dấu hỏi về đơn vị:
   - `size`: byte.
   - `virtual_size`: byte.
   - `input_value`: BTC, lưu bằng kiểu `double` của nguồn.
   - `output_value`: BTC, lưu bằng kiểu `double` của nguồn.
   - `fee`: BTC, lưu bằng kiểu `double` của nguồn.
2. Cập nhật khả năng null:
   - `fee`: cho phép null; null ở mọi giao dịch coinbase quan sát được.
   - `input_value`: cho phép null; null ở mọi giao dịch coinbase quan sát được.
   - `inputs`: cho phép null; null ở mọi giao dịch coinbase quan sát được.
   - `txid`, `hash`, `version`, `size`, `block_hash`, `block_number`, `index`, `virtual_size`, `lock_time`, `input_count`, `output_count`, `is_coinbase`, `output_value`, `outputs`, `block_timestamp`, `date` và `last_modified`: không null trong mẫu này.
3. Làm rõ `block_timestamp`:
   - Kiểu: `timestamp[ns]`.
   - Cách hiểu: UTC theo quy ước chỉ số của repository.
4. Làm rõ `date`:
   - Kiểu phân vùng của nguồn là chuỗi, ví dụ `2026-12-19`.
   - Trong mẫu này, giá trị này bằng ngày UTC của `block_timestamp`.
5. Làm rõ các cột mảng và giá trị:
   - `input_count` không null ở mọi dòng, nhưng 133 dòng coinbase không thể so sánh vì `inputs` null.
   - `output_count` khớp `len(outputs)` trên mọi dòng quan sát.
6. Bổ sung hướng dẫn tầng silver:
   - Chuyển `fee`, `input_value` và `output_value` sang kiểu decimal tường minh ở silver/gold theo quy ước của repository.
