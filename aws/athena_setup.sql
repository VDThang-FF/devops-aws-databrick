-- =====================================================================
-- Chạy trong Amazon Athena > Query editor (Bước 12).
-- Athena chạy TỪNG câu lệnh một: bôi đen 1 câu -> Run.
-- Thay 123456789012 bằng AWS Account ID của bạn.
-- =====================================================================

-- (1)
CREATE DATABASE IF NOT EXISTS retail_devops_serving;

-- (2)
CREATE EXTERNAL TABLE IF NOT EXISTS retail_devops_serving.gold_daily_sales_staging (
  order_date DATE,
  orders     BIGINT,
  revenue    DECIMAL(18,2)
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
LOCATION 's3://retail-devops-serving-123456789012/staging/gold_daily_sales/current/'
TBLPROPERTIES ('skip.header.line.count'='1');

-- (3)
CREATE EXTERNAL TABLE IF NOT EXISTS retail_devops_serving.gold_daily_sales_prod (
  order_date DATE,
  orders     BIGINT,
  revenue    DECIMAL(18,2)
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
LOCATION 's3://retail-devops-serving-123456789012/prod/gold_daily_sales/current/'
TBLPROPERTIES ('skip.header.line.count'='1');

-- (4) Kiểm tra
SELECT * FROM retail_devops_serving.gold_daily_sales_staging ORDER BY order_date;
