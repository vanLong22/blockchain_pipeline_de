# AGENTS.md - Hướng dẫn cho AI coding agent

## Đọc trước khi làm
1. docs/business_problem.md (mục tiêu kinh doanh - mọi thay đổi phải phục vụ mục tiêu này)
2. docs/metrics.md (định nghĩa chỉ số), docs/data_contract.md, docs/data_dictionary.md

## Ràng buộc bắt buộc
- Không commit khóa AWS, token hoặc file `.env`. Chỉ sửa `.env.example`.
- Nguồn dữ liệu (bucket công khai) chỉ được đọc. Không ghi, không xóa.
- Không chạy lệnh tốn phí, chẳng hạn tạo tài nguyên AWS, sao chép dữ liệu lớn hoặc chạy job lớn, khi chưa được người dùng đồng ý.
- Mỗi bước ghi dữ liệu phải idempotent: chạy lại cùng batch không tạo bản ghi trùng.
- Khai báo grain rõ ràng cho mỗi bảng. Sau explode phải kiểm tra không nhân đôi dòng.
- Không xóa file hoặc dữ liệu khi chưa được yêu cầu.
- Không tự deploy hoặc tự merge. Người dùng phải review và quyết định.

## Quy ước
- Python 3.x, PySpark. Schema phải khai báo tường minh, không dùng inferSchema ở tầng silver/gold.
- Mọi thay đổi logic cần test trong thư mục tests/. Quyết định kiến trúc ghi trong docs/adr/.
- Giá trị tiền: dùng kiểu decimal ở silver/gold, không dùng double.
- Tên bảng: bronze.*, silver.*, gold.*, ops.*.

## Lệnh (cập nhật khi có)
- Test: (chưa có)
- Chạy mẫu cục bộ: (chưa có)
