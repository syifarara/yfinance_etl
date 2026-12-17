
-- Cek stok records
SELECT *
FROM yahoo_finance.stock_price
ORDER BY date ASC;

-- Cek total records dan date range
SELECT
    symbol,
    COUNT(*) AS total_records,
    MIN(date) AS first_date,
    MAX(date) AS last_date
FROM yahoo_finance.stock_price
GROUP BY symbol;
