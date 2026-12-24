-- Input of the nqlake_ohlcv adapter:
--   nqlake mmap -y --sql-file plugins/adapters/nqlake_ohlcv/mmap.sql
-- Rows come in time order, then symbol order, so a cross sees every instrument of each hour.
SELECT *
FROM market.us_equity_ohlcv
ORDER BY ts_event, symbol
