CREATE DATABASE IF NOT EXISTS stock_db;
USE stock_db;

CREATE TABLE IF NOT EXISTS nifty100_full (
    Date DATE,
    Open DOUBLE,
    High DOUBLE,
    Low DOUBLE,
    Close DOUBLE,
    Adj_Close DOUBLE,
    Volume BIGINT,
    Ticker VARCHAR(20),
    LongName VARCHAR(255),
    PRIMARY KEY (Date, Ticker)
);
