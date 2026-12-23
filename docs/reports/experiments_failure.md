# Báo cáo thí nghiệm idempotency và backfill

Các kiểm thử dùng Spark/Delta cục bộ và một tập con nhỏ từ `sample_data/`. Không truy cập AWS, không ghi dữ liệu cloud.

## Thay đổi được kiểm tra

`bronze.transactions` được ghi bằng MERGE theo `(date, txid)`. Khi khóa khớp, MERGE cập nhật toàn bộ cột; khóa mới được thêm. Đây là ngữ nghĩa **upsert-only**: khóa cũ không có trong batch mới không bị xóa. `ingested_at` được tạo lại ở mỗi lần nạp, vì vậy so sánh idempotency tập trung vào dữ liệu và khóa, không đòi hỏi timestamp vận hành phải giống nhau.

## Kịch bản và kết quả

| Kịch bản | Cách kiểm tra | Kết quả |
|---|---|---|
| Nạp lại cùng ngày | Nạp cùng partition hai lần; so sánh các dòng sau khi bỏ `ingested_at`, kiểm tra số dòng và tính duy nhất `(date, txid)` | Đạt: dữ liệu ổn định, không tạo dòng trùng |
| Backfill nhiều ngày | Gọi cùng `load_transactions` như chạy hàng ngày cho từng ngày 2026-12-18 đến 2026-12-20; chạy lại toàn khoảng ngày | Đạt: số dòng từng ngày không đổi, các khóa theo ngày không bị nhân đôi |
| File đến muộn | Nạp dữ liệu ban đầu, sau đó MERGE một batch có một `txid` được sửa và một `txid` mới; batch không chứa một khóa cũ khác | Đạt: dòng trùng khóa được cập nhật, khóa mới được thêm, khóa cũ vắng khỏi batch vẫn được giữ lại theo upsert-only |
| Khóa trùng trong batch | Gửi hai dòng có cùng `(date, txid)` đến loader | Đạt: báo `ValueError` trước khi tạo Delta table; không âm thầm loại dòng |
| Partition rỗng | Chạy test Bronze hiện có với đầu vào rỗng | Đạt: ném `ValueError`, không ghi partition |

## Lệnh xác nhận

- `python -m pytest tests/unit/test_load_transactions.py tests/idempotency tests/backfill -q` — **6 passed**.
- `python -m py_compile pipelines/common/io.py tests/idempotency/test_bronze_idempotency.py` — **đạt**.

Pytest phát một cảnh báo dependency `PytestRemovedIn10Warning`; không ảnh hưởng kết quả. Các test chưa xác nhận quyền truy cập hay hành vi ghi trên Databricks/S3.
