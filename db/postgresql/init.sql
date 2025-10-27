CREATE SCHEMA IF NOT EXISTS raw_data;

CREATE TABLE raw_data.customers (
    customer_id SERIAL PRIMARY KEY,
    first_name VARCHAR(50),
    last_name VARCHAR(50),
    email VARCHAR(100),
    phone VARCHAR(20),
    state VARCHAR(10),
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE raw_data.suppliers (
    supplier_id SERIAL PRIMARY KEY,
    supplier_name VARCHAR(100),
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE raw_data.products (
    product_id SERIAL PRIMARY KEY,
    product_name VARCHAR(100),
    category VARCHAR(50),
    price NUMERIC(10,2),
    cost NUMERIC(10,2),
    supplier_id INT REFERENCES raw_data.suppliers(supplier_id),
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE raw_data.orders (
    order_id SERIAL PRIMARY KEY,
    customer_id INT REFERENCES raw_data.customers(customer_id),
    order_date DATE,
    status VARCHAR(20),
    total_amount NUMERIC(10,2),
    updated_at TIMESTAMP DEFAULT NOW()
);
