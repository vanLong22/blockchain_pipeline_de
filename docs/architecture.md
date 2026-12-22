# Kiến trúc hệ thống

```text
Bucket công khai (chỉ đọc) -> S3 của bạn (landing/bronze thô)
  -> Bronze (Delta/Iceberg) -> Silver (làm sạch, explode inputs/outputs)
  -> Gold (fact + dim + chỉ số) -> Báo cáo/dashboard
Điều phối: Airflow hoặc Lakeflow Jobs | Vận hành: bảng ops + cảnh báo | Agent: đọc log/ops, đề xuất sửa
```

## Quyết định chờ
- Bảng định dạng: Delta hay Iceberg (adr/001)
- Cách phân vùng (adr/002)
- Spark hay DuckDB cho phần nào (adr/003)
- Nơi chạy: cục bộ (mẫu), cloud (lần chạy lớn)

## Tầng dữ liệu
| Tầng | Nội dung | Grain |
|---|---|---|
| Bronze | Dữ liệu nguyên bản + tên file + thời điểm nạp | 1 dòng/txid/ngày; nạp lại sẽ thay thế partition ngày đó |
| Silver | transactions, tx_inputs, tx_outputs đã ép kiểu | txid (transactions); txid+index (inputs/outputs) |
| Gold | fact_transactions, dim_date, dim_script_type, metrics_daily, metrics_hourly | xem metrics.md |
