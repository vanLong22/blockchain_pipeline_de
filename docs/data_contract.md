# Hợp đồng dữ liệu (nguồn -> bronze)

## Nguồn
- Bucket: s3://aws-public-blockchain/v1.0/btc/transactions/
- Vùng: us-east-2. Đường dẫn: date={YYYY-MM-DD}/*.snappy.parquet
- Quyền: chỉ đọc, không ký hiệu `--no-sign-request` nếu cần quyền khác (cần kiểm chứng)

## Cam kết mong đợi (cần kiểm chứng bằng dữ liệu thật)
| Quy tắc | Mô tả |
|---|---|
| txid không null | Mỗi giao dịch có mã |
| txid không trùng trong cùng date | Khóa duy nhất theo ngày |
| input_count = số phần tử của inputs | Nhất quán dữ liệu |
| output_count = số phần tử của outputs | Nhất quán dữ liệu |
| fee >= 0 với is_coinbase = false | Phí không âm |
| date khớp ngày của block_timestamp | Nhất quán thời gian |

## Thay đổi schema
- Thêm cột mới: cho phép ở bronze, cần xem xét ở silver.
- Đổi tên/kiểu cột hoặc bỏ cột: chặn, cảnh báo và ghi vào runbook.

## Ghi dữ liệu Bronze

`bronze.transactions` được MERGE theo khóa `(date, txid)`: nạp lại cùng batch không tạo thêm dòng cho cùng khóa; dữ liệu đến muộn cập nhật dòng trùng khóa và thêm khóa mới. Trong batch, các dòng cùng `(date, txid)` chỉ được gộp nếu payload giao dịch giống nhau. Các trường vị trí block (`block_hash`, `block_number`, `index`, `block_timestamp`) và metadata nạp (`last_modified`, `source_file`, `ingested_at`) không tham gia fingerprint payload. Khi nhiều vị trí có cùng payload, giữ dòng có `last_modified` mới nhất; nếu thời điểm bằng nhau, dùng các trường vị trí và `source_file` làm tie-breaker xác định. Nếu cùng khóa nhưng payload giao dịch khác nhau, batch bị từ chối trước khi ghi. Theo ngữ nghĩa upsert-only, dòng đã có nhưng không xuất hiện trong batch mới vẫn được giữ lại.

## Quy tắc Silver và quarantine

Mỗi lần chạy Silver xử lý một ngày. `silver.transactions` có grain `(date, txid)`, `silver.tx_inputs` và `silver.tx_outputs` có grain `(txid, index)`. Chạy lại cùng ngày phải thay thế partition của ngày đó trong cả ba bảng và `silver.quarantine`.

Các dòng bị loại khỏi bảng Silver chính phải được ghi vào `silver.quarantine` với `txid`, `date`, `source_table`, `reason` và `ingested_at`. Áp dụng chính xác các quy tắc sau:

- `txid` là null hoặc chuỗi rỗng.
- `block_timestamp` là null.
- `fee` âm đối với giao dịch không phải coinbase.
- `input_count` khác `size(inputs)` hoặc `output_count` khác `size(outputs)`; mảng null được xem là không khớp.
- `txid` trùng trong cùng ngày: giữ một dòng, đưa các dòng trùng còn lại vào quarantine.

Các lý do vi phạm đồng thời được ghép trong cùng một dòng quarantine. Không tự sửa giá trị nghiệp vụ hoặc loại dòng mà không ghi quarantine.

## Giới hạn
- Nguồn được mô tả là thử nghiệm, không cam kết SLA.
- Giấy phép dữ liệu cần xác nhận trước khi dùng ngoài mục đích học tập.
