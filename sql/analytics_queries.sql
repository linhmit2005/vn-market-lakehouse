-- 1. Tổng quan danh mục hiện tại & lãi/lỗ (PnL) từng mã
SELECT *
FROM vw_latest_portfolio_snapshot
ORDER BY unrealized_pnl DESC;

-- 2. Hiệu suất tổng hợp theo chiến lược danh mục
SELECT *
FROM vw_portfolio_summary;

-- 3. Top 5 phiên biến động mạnh nhất (theo trị tuyệt đối % tăng/giảm)
SELECT
    trade_date,
    symbol,
    close,
    prev_close,
    daily_return_pct,
    volume,
    news_mention_count
FROM fact_asset_daily
WHERE daily_return_pct IS NOT NULL
ORDER BY ABS(daily_return_pct) DESC
LIMIT 5;

-- 4. Kiểm tra tín hiệu Golden Cross / Giá vượt MA7 & MA30
SELECT
    trade_date,
    symbol,
    close,
    ma_7d,
    ma_30d,
    CASE
        WHEN close > ma_7d AND ma_7d > ma_30d THEN 'Strong Uptrend'
        WHEN close < ma_7d AND ma_7d < ma_30d THEN 'Strong Downtrend'
        ELSE 'Mixed / Sideway'
    END AS trend_status
FROM fact_asset_daily
WHERE ma_30d IS NOT NULL
ORDER BY trade_date DESC, symbol;

-- 5. Tương quan giữa số lượng tin tức và biên độ biến động giá theo ngành
-- 5. Tương quan giữa số lượng tin tức và biên độ biến động giá theo ngành
SELECT
    a.sector,
    SUM(f.news_mention_count) AS total_news,
    ROUND(AVG(ABS(f.daily_return_pct)), 2) AS avg_volatility_pct,
    SUM(f.volume) AS total_volume
FROM fact_asset_daily f
JOIN dim_asset a
    ON f.symbol = a.symbol
   AND a.is_current = true
GROUP BY a.sector
ORDER BY total_news DESC;


-- 6. Thống kê phân bố tín hiệu tăng/giảm theo từng mã cổ phiếu
SELECT *
FROM vw_signal_distribution;

-- 7. Theo dõi lịch sử thay đổi thuộc tính cổ phiếu (SCD Type 2)
SELECT
    symbol,
    exchange,
    sector,
    portfolio_name,
    effective_from,
    effective_to,
    is_current
FROM dim_asset
ORDER BY symbol, effective_from DESC;
