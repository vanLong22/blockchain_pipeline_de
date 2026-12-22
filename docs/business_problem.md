# Bài toán kinh doanh

> Bối cảnh là **kịch bản giả định** để định hướng phân tích. 

## 1. Bối cảnh
Một đơn vị thanh toán hoặc ví điện tử xử lý nhiều giao dịch rút Bitcoin cho khách hàng mỗi ngày.
Mỗi giao dịch phải trả phí mạng. Phí thay đổi theo ngày, giờ và cách xây dựng giao dịch.
Phí là một khoản chi phí biến đổi đáng kể, nhưng hiện chưa có cơ sở dữ liệu để quyết định khi nào và cách nào gửi giao dịch rẻ hơn.

## 2. Quyết định cần hỗ trợ
| # | Quyết định |
|---|---|
| D1 | Đặt mức phí mặc định cho giao dịch rút tiền |
| D2 | Có nên gom lệnh rút vào khung giờ phí thấp không |
| D3 | Có nên gộp (consolidate) các đầu vào nhỏ khi phí thấp không |
| D4 | Loại script/địa chỉ nào tiết kiệm chi phí hơn |

## 3. Câu hỏi chính
> Trong lịch sử đã chọn, phí trên mỗi đơn vị kích thước giao dịch thay đổi thế nào theo ngày, giờ và loại giao dịch, và nên tối ưu chi phí ở đâu?

## 4. Câu hỏi phụ và dữ liệu cần dùng
| Câu hỏi | Cột dữ liệu | Quyết định liên quan |
|---|---|---|
| Phí trung vị/ngày biến động thế nào? | fee, virtual_size, date | D1 |
| Khung giờ UTC nào thường rẻ/đắt hơn? | block_timestamp, fee, virtual_size | D2 |
| Số đầu vào (input_count) ảnh hưởng kích thước và chi phí thế nào? | input_count, virtual_size, fee | D3 |
| Loại script đầu ra nào có chi phí/giao dịch thấp hơn? | outputs.type, virtual_size, fee | D4 |
| Tỷ lệ giao dịch coinbase là bao nhiêu và có cần loại khỏi phân tích phí? | is_coinbase | Làm sạch |

## 5. Thước đo thành công
- Có báo cáo trả lời D1-D4 bằng số liệu từ dữ liệu.
- Có ước tính tiết kiệm, ví dụ chi phí khi gửi ở khung rẻ so với mức trung bình, kèm giả định rõ ràng.
- Mọi con số truy được về định nghĩa trong docs/metrics.md.

## 6. Phạm vi và giới hạn
- Dữ liệu không có thời điểm phát giao dịch (mempool), nên **không đo được thời gian chờ xác nhận**.
- Không có giá USD, không kết luận về giá thị trường.
- Dữ liệu on-chain không chứa thông tin khách hàng hay doanh thu của đơn vị này.

## 7. Đầu ra
- Dashboard.
- Bảng gold chỉ số theo ngày/giờ.
