CREATE DATABASE IF NOT EXISTS stock_db;
USE stock_db;

CREATE TABLE IF NOT EXISTS news_table (
    id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    Ticker VARCHAR(20),
    CompanyName VARCHAR(255),
    Title TEXT,
    Summary TEXT,
    Link TEXT,
    Publisher VARCHAR(255),
    Thumbnail_URL TEXT,
    Published_At DATETIME,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

