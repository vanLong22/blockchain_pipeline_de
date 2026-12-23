-- D1: Theo dõi trung vị và khoảng phân vị của fee rate theo ngày.
SELECT
    date,
    fee_metric_tx_count,
    p25_fee_rate_daily,
    median_fee_rate_daily,
    p75_fee_rate_daily
FROM gold.metrics_daily
ORDER BY date;

-- D2: Xếp hạng giờ UTC theo fee rate trung bình có trọng số giao dịch.
SELECT
    hour_utc,
    SUM(fee_rate_by_hour * fee_metric_tx_count)
        / SUM(fee_metric_tx_count) AS weighted_avg_fee_rate_btc_per_vbyte,
    SUM(fee_metric_tx_count) AS eligible_transaction_count
FROM gold.metrics_hourly
WHERE fee_metric_tx_count > 0
GROUP BY hour_utc
ORDER BY weighted_avg_fee_rate_btc_per_vbyte;

-- D2: Ước tính mức giảm fee rate ở giờ rẻ nhất so với toàn bộ lịch sử.
-- Đây chỉ là ước tính nếu kích thước giao dịch không đổi; dữ liệu không có
-- thời điểm phát giao dịch nên không chứng minh quan hệ nhân quả.
WITH by_hour AS (
    SELECT
        hour_utc,
        SUM(fee_rate_by_hour * fee_metric_tx_count)
            / SUM(fee_metric_tx_count) AS weighted_avg_fee_rate
    FROM gold.metrics_hourly
    WHERE fee_metric_tx_count > 0
    GROUP BY hour_utc
),
ranked_hours AS (
    SELECT
        hour_utc,
        weighted_avg_fee_rate,
        ROW_NUMBER() OVER (ORDER BY weighted_avg_fee_rate) AS rank_num
    FROM by_hour
),
overall_rate AS (
    SELECT
        SUM(fee_rate_by_hour * fee_metric_tx_count)
            / SUM(fee_metric_tx_count) AS weighted_avg_fee_rate
    FROM gold.metrics_hourly
    WHERE fee_metric_tx_count > 0
)
SELECT
    best.hour_utc AS lowest_fee_hour_utc,
    best.weighted_avg_fee_rate AS lowest_hour_fee_rate,
    overall.weighted_avg_fee_rate AS overall_fee_rate,
    CASE
        WHEN overall.weighted_avg_fee_rate > 0 THEN
            100 * (
                overall.weighted_avg_fee_rate - best.weighted_avg_fee_rate
            ) / overall.weighted_avg_fee_rate
        ELSE NULL
    END AS estimated_fee_rate_savings_percent
FROM ranked_hours AS best
CROSS JOIN overall_rate AS overall
WHERE best.rank_num = 1;

-- D3: So sánh kích thước và fee rate theo số inputs của giao dịch.
SELECT
    input_count,
    COUNT(*) AS transaction_count,
    AVG(virtual_size) AS avg_virtual_size,
    AVG(fee_rate) AS avg_fee_rate_btc_per_vbyte
FROM gold.fact_transactions
WHERE is_coinbase = FALSE
  AND fee_rate IS NOT NULL
GROUP BY input_count
ORDER BY input_count;

-- D4: So sánh fee rate theo loại output script, trọng số theo số giao dịch.
SELECT
    script_type,
    SUM(avg_fee_rate_by_script_type * fee_metric_tx_count)
        / SUM(fee_metric_tx_count) AS weighted_avg_fee_rate_btc_per_vbyte,
    SUM(fee_metric_tx_count) AS transaction_type_pair_count
FROM gold.fee_rate_by_script_type
WHERE script_type IS NOT NULL
GROUP BY script_type
ORDER BY weighted_avg_fee_rate_btc_per_vbyte;
