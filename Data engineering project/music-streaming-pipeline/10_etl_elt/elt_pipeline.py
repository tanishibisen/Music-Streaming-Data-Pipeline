"""
ELT Pipeline: Extract, Load, Transform
Data is loaded into the target system first, then transformed using SQL.
"""

import pandas as pd
import sqlite3
import time

def extract_and_load_data(source_files, db_path):
    """Extract data and load into staging tables"""
    conn = sqlite3.connect(db_path)

    for name, file_path in source_files.items():
        df = pd.read_csv(file_path)
        df.to_sql(f'staging_{name}', conn, if_exists='replace', index=False)

    conn.close()

def transform_in_database(db_path, target_table):
    """Transform data using SQL queries in the database"""
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    # Create transformed table
    cursor.execute(f"""
        CREATE TABLE IF NOT EXISTS {target_table} AS
        SELECT
            c.customer_id,
            c.name,
            c.city,
            SUM(o.amount) as total_amount,
            COUNT(o.order_id) as order_count,
            AVG(o.amount) as avg_amount,
            MAX(o.order_date) as last_order_date
        FROM staging_customers c
        LEFT JOIN staging_orders o ON c.customer_id = o.customer_id
        GROUP BY c.customer_id, c.name, c.city
    """)

    conn.commit()
    conn.close()

def elt_pipeline(source_files, db_path, target_table):
    """Complete ELT pipeline"""
    start_time = time.time()

    # Extract and Load
    extract_and_load_data(source_files, db_path)

    # Transform
    transform_in_database(db_path, target_table)

    end_time = time.time()
    return end_time - start_time

if __name__ == "__main__":
    source_files = {
        'customers': 'customers.csv',
        'orders': 'orders.csv'
    }
    db_path = 'elt_warehouse.db'
    target_table = 'customer_summary'

    execution_time = elt_pipeline(source_files, db_path, target_table)
    print(f"ELT pipeline completed in {execution_time:.2f} seconds")