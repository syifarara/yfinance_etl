
CREATE SCHEMA IF NOT EXISTS yahoo_finance;

CREATE TABLE IF NOT EXISTS yahoo_finance.stock_price (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(20) NOT NULL,
    date DATE NOT NULL,
    open DOUBLE PRECISION,
    high DOUBLE PRECISION,
    low DOUBLE PRECISION,
    close DOUBLE PRECISION,
    volume BIGINT,
    "return" DOUBLE PRECISION,
    volatility_20d DOUBLE PRECISION,
    CONSTRAINT unique_symbol_date UNIQUE (symbol, date)
);
