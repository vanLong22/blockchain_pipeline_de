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

## Failure injection cục bộ

Các thí nghiệm bên dưới dùng DataFrame nhỏ được tạo theo schema hiện có; không sửa production logic, không đọc/ghi AWS. Thay đổi kiểu được bơm ở ranh giới Silver DataFrame, không phải thay physical Parquet schema.

| Trường hợp | Kỳ vọng | Hành vi thực tế | Check phát hiện | Cách khắc phục đề xuất |
|---|---|---|---|---|
| Thêm cột | Bronze có thể nhận cột mới; Silver cần xem xét schema trước khi xuất | `transform_bronze_partition` chấp nhận và giữ cột lạ trong `silver.transactions` | Không có check schema lạ | Chiếu theo allowlist/schema Silver tường minh và cảnh báo khi nguồn thêm cột |
| Đổi tên `txid` | Dừng rõ ràng trước khi ghi Silver | Ném `ValueError` vì thiếu cột bắt buộc `txid` | `_require_source_columns` trong Silver | Khôi phục tên nguồn hoặc cập nhật mapping/schema có kiểm soát |
| Đổi kiểu `fee` thành chuỗi số | Sai kiểu nên bị phát hiện trước khi cast âm thầm | Ở ranh giới Silver DataFrame, chuỗi số được cast thành `decimal(20,8)`; test không thấy cảnh báo schema | Không có check kiểu đầu vào; DQ chỉ kiểm tra fee âm, không kiểm tra schema | So sánh schema đầu vào với hợp đồng trước khi cast; thống nhất cách xử lý nếu cast tạo null |
| `txid` null | Dòng không hợp lệ không vào Silver chính và phải được cách ly | Một dòng được đưa vào quarantine, không xuất hiện trong `silver.transactions` | Quy tắc quarantine `txid is null or empty` | Không cần sửa cho trường hợp này; theo dõi số dòng quarantine và nguồn |
| Dòng trùng | Không được ghi trùng khóa; dòng vi phạm cần có xử lý rõ ràng | Bronze MERGE từ chối batch có khóa trùng; nếu trùng đã tồn tại ở Silver input, Silver giữ một dòng và quarantine dòng còn lại | `merge_delta_by_keys` kiểm tra `(date, txid)`; Silver xếp hạng trùng theo `(date, txid)` | Giải quyết nguyên nhân trùng ở nguồn; không tự loại trùng ở Bronze |
| Dòng đến muộn | Cập nhật giao dịch cũ/thêm giao dịch mới, sau đó làm mới các tầng phụ thuộc cùng ngày | MERGE cập nhật fee của `tx-1`, thêm `tx-2`; MERGE không kích hoạt Silver/Gold tự chạy | Khóa MERGE `(date, txid)` áp dụng upsert; không có check điều phối downstream | Lập lịch rerun Silver rồi Gold cho ngày bị ảnh hưởng |
| Nhiều file nhỏ | Có thể đọc đúng nhưng cần đo và có cơ chế phát hiện/compact | Spark đọc được 24 file Parquet; pipeline hiện không đặt ngưỡng hay tự compact số file nhỏ | Không có check số file/kích thước file | Theo dõi số file/kích thước trung bình; cân nhắc compaction hoặc liquid clustering sau benchmark thực tế |

Lệnh xác nhận: `python -m pytest experiments/failure_injection/test_failure_injection.py -q` — **7 passed**. Các kết quả về schema thêm/đổi tên/đổi kiểu phản ánh ranh giới DataFrame Silver; physical Parquet schema evolution chưa được benchmark end-to-end.
