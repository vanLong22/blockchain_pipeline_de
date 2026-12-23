# BTC Lakehouse - Tối ưu chi phí giao dịch Bitcoin

## 1. Bối cảnh vấn đề kinh doanh

Một đơn vị thanh toán hoặc ví điện tử xử lý nhiều giao dịch rút Bitcoin cho khách hàng mỗi ngày. Mỗi giao dịch phải trả phí mạng, trong khi phí này thay đổi theo ngày, giờ và cách xây dựng giao dịch.

Hiện chưa có cơ sở dữ liệu thống nhất để quyết định **khi nào** nên gửi giao dịch và **cách xây dựng giao dịch** nào có chi phí thấp hơn. Bối cảnh của dự án là kịch bản giả định để định hướng phân tích, không đại diện cho khách hàng hoặc hoạt động tài chính thật.

## 2. Mục tiêu bài toán

Bài toán cần trả lời câu hỏi:

> Trong lịch sử đã chọn, phí trên mỗi đơn vị kích thước giao dịch thay đổi thế nào theo ngày, giờ và loại giao dịch, và nên tối ưu chi phí ở đâu?

Phân tích hỗ trợ các quyết định sau:

| Mã | Quyết định cần hỗ trợ |
|---|---|
| D1 | Đặt mức phí mặc định cho giao dịch rút tiền |
| D2 | Có nên gom lệnh rút vào khung giờ phí thấp không |
| D3 | Có nên gộp các đầu vào nhỏ khi phí thấp không |
| D4 | Loại script hoặc địa chỉ nào tiết kiệm chi phí hơn |

Các câu hỏi dữ liệu tương ứng:

- Phí trung vị theo ngày biến động thế nào, dựa trên fee, virtual_size và date?
- Khung giờ UTC nào thường có phí rẻ hoặc đắt hơn, dựa trên block_timestamp, fee và virtual_size?
- Số đầu vào ảnh hưởng đến kích thước và chi phí như thế nào, dựa trên input_count, virtual_size và fee?
- Loại script đầu ra nào có chi phí trên mỗi giao dịch thấp hơn, dựa trên outputs.type, virtual_size và fee?
- Tỷ lệ giao dịch coinbase là bao nhiêu và có cần loại khỏi phân tích phí hay không, dựa trên is_coinbase?

Dự án thành công khi có báo cáo trả lời D1-D4 bằng số liệu truy xuất được, kèm ước tính tiết kiệm, ví dụ chi phí gửi giao dịch ở khung rẻ so với mức trung bình. Mọi chỉ số phải bám theo định nghĩa trung vị, phân vị, trung bình, tỷ lệ coinbase và phí theo giờ.

## 3. Kiến trúc tổng thể

Hệ thống được tổ chức theo mô hình lakehouse nhiều tầng:

```mermaid
flowchart LR
    A[Nguồn blockchain công khai<br/>chỉ đọc] -->|Nạp vào landing| B[(Lưu trữ landing<br/>bản sao thô)]
    B --> C[Bronze<br/>giữ dữ liệu nguồn và metadata nạp]
    C --> D[Silver<br/>làm sạch, chuẩn hóa, tách đầu vào và đầu ra]
    D --> E[Gold<br/>bảng fact, dimension và chỉ số]
    D --> Q[(Quarantine<br/>bản ghi không đạt chất lượng)]
    E --> F[Dashboard và báo cáo]
    G[Lakeflow Jobs hoặc Airflow] -.Điều phối.-> C
    G -.Điều phối.-> D
    G -.Điều phối.-> E
    G --> O[(Tầng vận hành<br/>lịch sử chạy và kết quả chất lượng)]
    O --> H[Agent chẩn đoán<br/>chỉ đọc, đề xuất sửa]
```

Luồng xử lý được chia thành ba lớp dữ liệu chính:

| Tầng | Nhiệm vụ | Grain |
|---|---|---|
| Bronze | Giữ dữ liệu nguyên bản cùng tên file và thời điểm nạp | Một dòng trên mỗi txid/ngày; MERGE theo `(date, txid)` |
| Silver | Chuẩn hóa kiểu dữ liệu, làm sạch giao dịch và tách inputs/outputs | transactions theo txid; tx_inputs và tx_outputs theo txid cộng index |
| Gold | Cung cấp fact, dimension và các chỉ số phục vụ phân tích | fact theo `(date, txid)`; dimension theo `date`; metric theo ngày, giờ UTC hoặc `(date, script_type)` |

Tầng vận hành lưu pipeline_runs và dq_results để theo dõi lần chạy, dữ liệu lỗi và kết quả kiểm tra chất lượng. Agent chỉ được phép đọc log và dữ liệu vận hành để đề xuất chẩn đoán, không trực tiếp thay đổi dữ liệu nguồn.

## 4. Kiến trúc hệ thống

Hệ thống gồm năm nhóm thành phần:

- **Nguồn dữ liệu:** nguồn blockchain công khai chứa dữ liệu giao dịch theo phân vùng ngày. Nguồn chỉ được đọc; mọi quy trình không được ghi hoặc xóa dữ liệu nguồn.
- **Nền tảng lưu trữ:** data lakehouse lưu landing, Bronze, Silver và Gold. Bronze giữ dữ liệu thô; Silver chuẩn hóa schema và tách danh sách đầu vào/đầu ra; Gold cung cấp mô hình phân tích.
- **Công cụ xử lý:** PySpark là công cụ chính, còn Spark và DuckDB có thể được chọn cho từng phần dựa trên thí nghiệm.
- **Điều phối và vận hành:** Airflow hoặc Lakeflow Jobs điều phối pipeline. Tầng ops và cảnh báo theo dõi trạng thái, chất lượng và lỗi.
- **Đầu ra phân tích:** dashboard hoặc báo cáo ngắn với ba đến năm kết luận có số liệu. Bảng Gold cung cấp chỉ số theo ngày và giờ.

Các nguyên tắc kiến trúc bắt buộc:

- Mỗi bước ghi dữ liệu phải idempotent: chạy lại cùng batch không tạo bản ghi trùng.
- Schema ở Silver và Gold phải được khai báo tường minh, không suy luận schema.
- Giá trị tiền ở Silver và Gold phải dùng kiểu decimal, không dùng double.
- Sau khi explode inputs hoặc outputs, phải kiểm tra không nhân đôi dòng giao dịch trước khi tính chỉ số.
- Tên bảng phải thuộc không gian bronze, silver, gold hoặc ops.
- Mọi thay đổi logic phải có test; quyết định kiến trúc phải có tài liệu ghi nhận.

## 5. Data lineage

Dòng dữ liệu được định nghĩa như sau:

```text
Giao dịch blockchain theo ngày
  -> Landing: sao chép dữ liệu thô, chỉ đọc từ nguồn
  -> Bronze: giữ nguyên schema nguồn, tên file và thời điểm nạp
  -> Silver: chuẩn hóa kiểu, làm sạch, ép date sang kiểu date
      -> transactions: grain một giao dịch
      -> tx_inputs: grain txid cộng index của đầu vào
      -> tx_outputs: grain txid cộng index của đầu ra
  -> Gold:
      -> fact_transactions: grain một giao dịch
      -> dim_date: grain một ngày
      -> metrics_daily: grain một ngày
      -> metrics_hourly: grain (ngày, giờ UTC)
      -> fee_rate_by_script_type: grain (ngày, loại script)
  -> Dashboard hoặc báo cáo
```

Các quy tắc lineage quan trọng:

- `txid` là khóa nghiệp vụ dự kiến; một giao dịch không trùng trong cùng ngày.
- `input_count` phải bằng số phần tử của `inputs`, trừ trường coinbase có `inputs` null trong mẫu.
- `output_count` phải bằng số phần tử của `outputs`.
- `fee` phải không âm đối với giao dịch không phải coinbase.
- `date` phải khớp ngày UTC của `block_timestamp`.
- Giao dịch coinbase được loại khỏi các chỉ số phí theo quy tắc fee_rate; tỷ lệ coinbase được giữ riêng bằng chỉ số coinbase_share.

Các giá trị null không được thay bằng 0 mặc định. Trong mẫu đã xác minh, giao dịch coinbase có fee và input_value null, trong khi không quan sát thấy fee âm.

## 6. Các chỉ số chính

Các chỉ số dùng chung cho báo cáo:

| Chỉ số | Công thức hoặc ý nghĩa |
|---|---|
| fee_rate | fee chia cho virtual_size; đơn vị BTC/vB; chỉ tính khi không phải coinbase và virtual_size lớn hơn 0 |
| median_fee_rate_daily | Trung vị fee_rate theo date |
| p25/p75_fee_rate_daily | Phân vị 25 và 75 của fee_rate theo date |
| tx_count_daily | Số txid theo ngày; có thể tách coinbase |
| avg_virtual_size | Trung bình virtual_size |
| avg_input_count | Trung bình input_count cho giao dịch không phải coinbase |
| coinbase_share | 100 nhân số coinbase chia cho tổng số giao dịch |
| fee_rate_by_hour | Trung bình fee_rate theo giờ UTC của block_timestamp |
| fee_rate_by_script_type | Trung bình fee_rate theo loại trong outputs.type, tách riêng để tránh nhân dòng |

Múi giờ chuẩn là UTC. Null không được thay bằng 0. Các phân vị là xấp xỉ (`percentile_approx`, accuracy 10000). Bảng theo loại script khử trùng cặp `(date, txid, script_type)` trước khi nối fact để mỗi giao dịch chỉ đóng góp một lần cho mỗi loại.

## 7. Nạp một partition ngày vào Bronze

Chạy lệnh sau từ thư mục gốc repository, với `S3_BUCKET` và `AWS_REGION` đã cấu hình trong `.env`:

```powershell
python -m pipelines.bronze.load_transactions --date 2026-12-19
```

Pipeline đọc `s3a://<S3_BUCKET>/v1.0/btc/transactions/date=<YYYY-MM-DD>/` bằng `TRANSACTIONS_SCHEMA`, giữ nguyên các giá trị nghiệp vụ và chỉ bổ sung `source_file` cùng `ingested_at`. Kết quả được ghi vào bảng `bronze.transactions`, tại `s3a://<S3_BUCKET>/bronze/transactions`, phân vùng theo `date`. MERGE theo `(date, txid)` cập nhật khóa trùng và thêm khóa mới; dòng không có trong batch mới được giữ lại.

Môi trường chạy cần có phiên bản PySpark tương thích với Delta Lake, cùng Hadoop S3A và thông tin xác thực AWS được cấu hình bên ngoài mã nguồn.

## 8. Tạo các bảng Gold cho một ngày

```powershell
python -m pipelines.gold.build_gold --date 2026-12-19
```

Pipeline đọc `silver.transactions` và `silver.tx_outputs`, sau đó ghi `gold.fact_transactions`, `gold.dim_date`, `gold.metrics_daily`, `gold.metrics_hourly` và `gold.fee_rate_by_script_type` vào các đường dẫn tương ứng dưới `s3a://<S3_BUCKET>/gold/`. Khi chạy lại, pipeline thay partition của ngày đó ở từng bảng Gold.

## 9. Kiểm tra chất lượng Gold

Sau khi tạo các bảng Gold, chạy kiểm tra cho khoảng ngày cần xác nhận:

```powershell
python -m pipelines.quality.gold_checks --start-date 2026-12-19 --end-date 2026-12-19
```

Các kết quả được ghi vào `ops.quality_results`. Trước lần chạy đầu, tạo bảng vận hành bằng `ops/sql/create_ops_tables.sql`. Lỗi severity `error` làm task thất bại; biến động ngày qua ngày vượt ngưỡng chỉ được ghi log với severity `warn`. Có thể cấu hình `--max-fee-rate` (BTC/vB, mặc định `0.00001`) và `--deviation-threshold-percent` (mặc định `50`). Khi cần retry idempotent cùng một lần chạy, truyền lại cùng `--run-id`.

## 10. Phạm vi và giới hạn

- Dữ liệu không có thời điểm phát giao dịch vào mempool, nên không đo được thời gian chờ xác nhận.
- Dữ liệu không có giá USD nên không kết luận về giá thị trường.
- Dữ liệu on-chain không chứa thông tin khách hàng hay doanh thu của đơn vị thanh toán.
- Nguồn dữ liệu được mô tả là thử nghiệm, không cam kết SLA và không dùng cho quyết định tài chính thật.
- Phần định dạng bảng, cách phân vùng và lựa chọn Spark/DuckDB vẫn là quyết định kiến trúc chờ hoàn thiện bằng thí nghiệm.