"""
ETL Pipeline: Extract, Transform, Load
Data is transformed before loading into the target system.
"""

import pandas as pd
import sqlite3
import time

def extract_data(source_files):
    """Extract data from source files"""
    dataframes = {}
    for name, file_path in source_files.items():
        dataframes[name] = pd.read_csv(file_path)
    return dataframes

def transform_data(dataframes):
    """Transform data: clean, normalize, aggregate"""
    # Clean customers data
    customers = dataframes['customers'].copy()
    customers['age'] = customers['age'].fillna(customers['age'].median())
    customers['city'] = customers['city'].fillna('Unknown')

    # Clean orders data
    orders = dataframes['orders'].copy()
    orders['amount'] = orders['amount'].fillna(0)
    orders['order_date'] = pd.to_datetime(orders['order_date'])

    # Merge and aggregate
    merged = pd.merge(orders, customers, on='customer_id', how='left')
    transformed = merged.groupby(['customer_id', 'name', 'city']).agg({
        'amount': ['sum', 'count', 'mean'],
        'order_date': 'max'
    }).reset_index()

    # Flatten column names
    transformed.columns = ['customer_id', 'name', 'city', 'total_amount', 'order_count', 'avg_amount', 'last_order_date']

    return transformed

def load_data(df, db_path, table_name):
    """Load transformed data into database"""
    conn = sqlite3.connect(db_path)
    df.to_sql(table_name, conn, if_exists='replace', index=False)
    conn.close()

def etl_pipeline(source_files, db_path, table_name):
    """Complete ETL pipeline"""
    start_time = time.time()

    # Extract
    raw_data = extract_data(source_files)

    # Transform
    transformed_data = transform_data(raw_data)

    # Load
    load_data(transformed_data, db_path, table_name)

    end_time = time.time()
    return end_time - start_time

if __name__ == "__main__":
    source_files = {
        'customers': 'customers.csv',
        'orders': 'orders.csv'
    }
    db_path = 'etl_warehouse.db'
    table_name = 'customer_summary'

    execution_time = etl_pipeline(source_files, db_path, table_name)
    print(f"ETL pipeline completed in {execution_time:.2f} seconds")