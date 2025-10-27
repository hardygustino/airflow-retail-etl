CREATE TABLE dim_customers (
    customer_id INT PRIMARY KEY,
    first_name VARCHAR(50),
    last_name VARCHAR(50),
    email VARCHAR(100),
    phone VARCHAR(20),
    state VARCHAR(10),
    updated_at DATETIME
);

CREATE TABLE dim_products (
    product_id INT PRIMARY KEY,
    product_name VARCHAR(100),
    category VARCHAR(50),
    supplier_name VARCHAR(100),
    price DECIMAL(10,2),
    cost DECIMAL(10,2),
    margin_pct DECIMAL(10,2),
    updated_at DATETIME
);

CREATE TABLE fact_orders (
    order_id INT PRIMARY KEY,
    customer_id INT,
    order_date DATE,
    status VARCHAR(20),
    total_amount DECIMAL(10,2),
    updated_at DATETIME
);
