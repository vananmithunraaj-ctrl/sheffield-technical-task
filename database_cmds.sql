-- Core customer table
CREATE TABLE customers (
    customer_id   INT PRIMARY KEY,
    firstname     VARCHAR(100)  NOT NULL,
    surname       VARCHAR(100)  NOT NULL,
    email         VARCHAR(255)  NOT NULL,
    address       VARCHAR(255)  NOT NULL,
    zip_code      VARCHAR(50)   NOT NULL,
    region        VARCHAR(100)  NOT NULL,
    status        VARCHAR(20)   NOT NULL,  -- e.g. 'active' / 'archived'
    INDEX idx_customers_status (status)
);

-- Core order table
CREATE TABLE orders (
    order_id     INT PRIMARY KEY,
    date         DATE          NOT NULL,
    customer_id  INT           NOT NULL,
    amount       DECIMAL(10,2) NOT NULL,
    CONSTRAINT fk_orders_customer
        FOREIGN KEY (customer_id) REFERENCES customers(customer_id)
        ON DELETE RESTRICT
        ON UPDATE CASCADE,
    INDEX idx_orders_customer (customer_id),
    INDEX idx_orders_date (date)
);


-- Staging for raw import customers CSV
CREATE TABLE staging_customers (
    id               INT AUTO_INCREMENT PRIMARY KEY,
    raw_customer_id  VARCHAR(50)   NOT NULL,
    firstname        VARCHAR(100),
    surname          VARCHAR(100),
    email            VARCHAR(255),
    address          VARCHAR(255),
    zip_code         VARCHAR(50),
    region           VARCHAR(100),
    status           VARCHAR(20),
    loaded_at        DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Staging for raw import orders CSV
CREATE TABLE staging_orders (
    id               INT AUTO_INCREMENT PRIMARY KEY,
    raw_order_id     VARCHAR(50)   NOT NULL,
    raw_date         VARCHAR(50)   NOT NULL,
    raw_customer_id  VARCHAR(50)   NOT NULL,
    raw_amount       VARCHAR(50)   NOT NULL,
    loaded_at        DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Sample Sql report queries
-- All active customers with total order value:
SELECT
    c.customer_id,
    c.firstname,
    c.surname,
    c.status,
    COUNT(o.order_id)       AS order_count,
    COALESCE(SUM(o.amount), 0) AS total_spent
FROM customers c
LEFT JOIN orders o
    ON c.customer_id = o.customer_id
WHERE c.status = 'active'
GROUP BY
    c.customer_id, c.firstname, c.surname, c.status
ORDER BY c.customer_id;


-- Orders for last 30 days
SELECT
    o.order_id,
    o.date,
    o.customer_id,
    o.amount
FROM orders o
WHERE o.date >= CURRENT_DATE - INTERVAL 30 DAY
ORDER BY o.date DESC;
