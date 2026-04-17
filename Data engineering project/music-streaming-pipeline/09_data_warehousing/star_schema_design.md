# Star Schema Design for E-commerce Analytics

## Overview
A star schema is a denormalized database design used in data warehouses for analytical queries. It consists of a central fact table surrounded by dimension tables.

## E-commerce Star Schema

### Fact Table: Sales Fact
The central table containing quantitative data and foreign keys to dimensions.

```sql
CREATE TABLE sales_fact (
    sales_key SERIAL PRIMARY KEY,
    date_key INTEGER NOT NULL,
    customer_key INTEGER NOT NULL,
    product_key INTEGER NOT NULL,
    payment_method_key INTEGER NOT NULL,
    shipping_method_key INTEGER NOT NULL,
    order_quantity INTEGER NOT NULL,
    unit_price DECIMAL(10,2) NOT NULL,
    discount_amount DECIMAL(10,2) DEFAULT 0,
    tax_amount DECIMAL(10,2) DEFAULT 0,
    shipping_cost DECIMAL(10,2) DEFAULT 0,
    total_amount DECIMAL(10,2) NOT NULL,
    order_status VARCHAR(20),
    FOREIGN KEY (date_key) REFERENCES date_dimension(date_key),
    FOREIGN KEY (customer_key) REFERENCES customer_dimension(customer_key),
    FOREIGN KEY (product_key) REFERENCES product_dimension(product_key),
    FOREIGN KEY (payment_method_key) REFERENCES payment_method_dimension(payment_method_key),
    FOREIGN KEY (shipping_method_key) REFERENCES shipping_method_dimension(shipping_method_key)
);
```

### Dimension Tables

#### 1. Date Dimension
Contains all possible dates and their attributes for time-based analysis.

```sql
CREATE TABLE date_dimension (
    date_key SERIAL PRIMARY KEY,
    date DATE NOT NULL UNIQUE,
    day_of_month INTEGER NOT NULL,
    month INTEGER NOT NULL,
    month_name VARCHAR(10) NOT NULL,
    quarter INTEGER NOT NULL,
    year INTEGER NOT NULL,
    day_of_week INTEGER NOT NULL,
    day_name VARCHAR(10) NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    is_holiday BOOLEAN DEFAULT FALSE,
    holiday_name VARCHAR(50),
    fiscal_year INTEGER,
    fiscal_quarter INTEGER
);
```

#### 2. Customer Dimension
Contains customer information and demographics.

```sql
CREATE TABLE customer_dimension (
    customer_key SERIAL PRIMARY KEY,
    customer_id INTEGER NOT NULL, -- Natural key
    first_name VARCHAR(50),
    last_name VARCHAR(50),
    email VARCHAR(100),
    phone VARCHAR(20),
    date_of_birth DATE,
    age INTEGER,
    gender VARCHAR(10),
    address_line1 VARCHAR(100),
    address_line2 VARCHAR(100),
    city VARCHAR(50),
    state VARCHAR(50),
    zip_code VARCHAR(10),
    country VARCHAR(50),
    registration_date DATE,
    customer_segment VARCHAR(20), -- e.g., 'New', 'Regular', 'VIP'
    lifetime_value DECIMAL(10,2),
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

#### 3. Product Dimension
Contains product information and categorization.

```sql
CREATE TABLE product_dimension (
    product_key SERIAL PRIMARY KEY,
    product_id INTEGER NOT NULL, -- Natural key
    product_name VARCHAR(100) NOT NULL,
    description TEXT,
    sku VARCHAR(50) UNIQUE,
    brand VARCHAR(50),
    category VARCHAR(50),
    subcategory VARCHAR(50),
    price DECIMAL(10,2),
    cost DECIMAL(10,2),
    weight DECIMAL(8,2),
    dimensions VARCHAR(50), -- e.g., '10x10x5 inches'
    color VARCHAR(30),
    size VARCHAR(20),
    material VARCHAR(50),
    supplier_id INTEGER,
    supplier_name VARCHAR(100),
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

#### 4. Payment Method Dimension
Contains payment method information.

```sql
CREATE TABLE payment_method_dimension (
    payment_method_key SERIAL PRIMARY KEY,
    payment_method_id INTEGER NOT NULL, -- Natural key
    payment_type VARCHAR(20) NOT NULL, -- e.g., 'Credit Card', 'PayPal', 'Bank Transfer'
    provider VARCHAR(50), -- e.g., 'Visa', 'MasterCard', 'PayPal'
    is_digital BOOLEAN DEFAULT FALSE,
    processing_fee DECIMAL(5,2) DEFAULT 0,
    is_active BOOLEAN DEFAULT TRUE
);
```

#### 5. Shipping Method Dimension
Contains shipping method information.

```sql
CREATE TABLE shipping_method_dimension (
    shipping_method_key SERIAL PRIMARY KEY,
    shipping_method_id INTEGER NOT NULL, -- Natural key
    method_name VARCHAR(50) NOT NULL, -- e.g., 'Standard', 'Express', 'Overnight'
    carrier VARCHAR(50), -- e.g., 'UPS', 'FedEx', 'USPS'
    estimated_delivery_days INTEGER,
    base_cost DECIMAL(8,2),
    cost_per_pound DECIMAL(8,2),
    is_international BOOLEAN DEFAULT FALSE,
    is_active BOOLEAN DEFAULT TRUE
);
```

## Sample Queries

### Total Sales by Month
```sql
SELECT
    d.year,
    d.month_name,
    SUM(sf.total_amount) as total_sales,
    COUNT(DISTINCT sf.customer_key) as unique_customers,
    COUNT(sf.sales_key) as total_orders
FROM sales_fact sf
JOIN date_dimension d ON sf.date_key = d.date_key
GROUP BY d.year, d.month, d.month_name
ORDER BY d.year, d.month;
```

### Top Products by Revenue
```sql
SELECT
    p.product_name,
    p.category,
    p.brand,
    SUM(sf.total_amount) as total_revenue,
    SUM(sf.order_quantity) as total_quantity_sold,
    COUNT(DISTINCT sf.customer_key) as unique_buyers
FROM sales_fact sf
JOIN product_dimension p ON sf.product_key = p.product_key
GROUP BY p.product_key, p.product_name, p.category, p.brand
ORDER BY total_revenue DESC
LIMIT 10;
```

### Customer Segmentation Analysis
```sql
SELECT
    c.customer_segment,
    COUNT(DISTINCT c.customer_key) as customer_count,
    SUM(sf.total_amount) as total_revenue,
    AVG(sf.total_amount) as avg_order_value,
    COUNT(sf.sales_key) as total_orders
FROM sales_fact sf
JOIN customer_dimension c ON sf.customer_key = c.customer_key
GROUP BY c.customer_segment
ORDER BY total_revenue DESC;
```

## Benefits of Star Schema

1. **Simplified Queries**: Direct joins between fact and dimension tables
2. **Fast Query Performance**: Denormalized structure reduces join complexity
3. **Easy to Understand**: Intuitive structure for business users
4. **Optimized for Aggregation**: Designed for OLAP operations
5. **Flexible Reporting**: Easy to add new dimensions or measures

## ETL Considerations

- **Slowly Changing Dimensions**: Handle changes in dimension data (Type 1, 2, or 3)
- **Surrogate Keys**: Use auto-generated keys for dimensions
- **Data Quality**: Validate data during ETL process
- **Incremental Loading**: Only load changed data to improve performance