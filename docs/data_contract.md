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

## Giới hạn
- Nguồn được mô tả là thử nghiệm, không cam kết SLA.
- Giấy phép dữ liệu cần xác nhận trước khi dùng ngoài mục đích học tập.
