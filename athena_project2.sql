-- ═══════════════════════════════════════
-- Project 2: Athena Queries
-- Serverless Lambda + S3 Events Pipeline
-- Author: Barathwaj K G
-- ═══════════════════════════════════════

-- Drop old table
DROP TABLE IF EXISTS employees_clean;

-- Create table on clean CSV output
CREATE EXTERNAL TABLE IF NOT EXISTS employees_clean (
    id      STRING,
    name    STRING,
    email   STRING,
    phone   STRING,
    dob     STRING,
    salary  INT
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
LINES TERMINATED BY '\n'
LOCATION 's3://your-target-bucket/clean_output/'
TBLPROPERTIES ('skip.header.line.count'='1');

-- View clean records
SELECT * FROM employees_clean LIMIT 20;

-- Total clean record count
SELECT COUNT(*) AS total_clean_records FROM employees_clean;

-- Salary distribution
SELECT
    AVG(salary) AS avg_salary,
    MAX(salary) AS max_salary,
    MIN(salary) AS min_salary
FROM employees_clean;

-- Records with salary above average
SELECT name, email, salary
FROM employees_clean
WHERE salary > (SELECT AVG(salary) FROM employees_clean)
ORDER BY salary DESC;
