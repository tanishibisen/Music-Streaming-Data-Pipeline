"""
Compare ETL vs ELT performance
"""

import time
import os
import pandas as pd
import sqlite3
from etl_pipeline import etl_pipeline
from elt_pipeline import elt_pipeline

def generate_sample_data():
    """Generate sample CSV files for testing"""
    # Customers data
    customers = pd.DataFrame({
        'customer_id': range(1, 10001),
        'name': [f'Customer_{i}' for i in range(1, 10001)],
        'age': [20 + (i % 50) for i in range(1, 10001)],
        'city': ['City_' + str(i % 10) for i in range(1, 10001)]
    })
    customers.to_csv('customers.csv', index=False)

    # Orders data
    orders = pd.DataFrame({
        'order_id': range(1, 50001),
        'customer_id': [i % 10000 + 1 for i in range(1, 50001)],
        'amount': [10 + (i % 100) for i in range(1, 50001)],
        'order_date': pd.date_range('2023-01-01', periods=50000, freq='1min')
    })
    orders.to_csv('orders.csv', index=False)

def compare_performance():
    """Compare ETL and ELT performance"""
    source_files = {
        'customers': 'customers.csv',
        'orders': 'orders.csv'
    }

    # ETL Pipeline
    print("Running ETL Pipeline...")
    etl_time = etl_pipeline(source_files, 'etl_warehouse.db', 'customer_summary_etl')

    # ELT Pipeline
    print("Running ELT Pipeline...")
    elt_time = elt_pipeline(source_files, 'elt_warehouse.db', 'customer_summary_elt')

    # Compare results
    print("\nPerformance Comparison:")
    print(f"ETL Time: {etl_time:.2f} seconds")
    print(f"ELT Time: {elt_time:.2f} seconds")

    if etl_time < elt_time:
        print(f"ETL is {((elt_time - etl_time) / elt_time * 100):.1f}% faster")
    else:
        print(f"ELT is {((etl_time - elt_time) / etl_time * 100):.1f}% faster")

    # Verify results are the same
    conn_etl = sqlite3.connect('etl_warehouse.db')
    conn_elt = sqlite3.connect('elt_warehouse.db')

    df_etl = pd.read_sql_query("SELECT * FROM customer_summary_etl ORDER BY customer_id", conn_etl)
    df_elt = pd.read_sql_query("SELECT * FROM customer_summary_elt ORDER BY customer_id", conn_elt)

    print(f"\nETL results: {len(df_etl)} rows")
    print(f"ELT results: {len(df_elt)} rows")

    # Check if results match (approximately, due to floating point)
    results_match = len(df_etl) == len(df_elt) and \
                   abs(df_etl['total_amount'].sum() - df_elt['total_amount'].sum()) < 0.01

    print(f"Results match: {results_match}")

    conn_etl.close()
    conn_elt.close()

def cleanup():
    """Clean up generated files"""
    files_to_remove = ['customers.csv', 'orders.csv', 'etl_warehouse.db', 'elt_warehouse.db']
    for file in files_to_remove:
        if os.path.exists(file):
            os.remove(file)

if __name__ == "__main__":
    print("Generating sample data...")
    generate_sample_data()

    compare_performance()

    print("\nETL vs ELT Comparison Summary:")
    print("ETL (Extract, Transform, Load):")
    print("- Data transformed before loading")
    print("- Better for data quality and consistency")
    print("- May be slower for large datasets")
    print("- Requires more memory during transformation")

    print("\nELT (Extract, Load, Transform):")
    print("- Data loaded first, transformed later")
    print("- Leverages database processing power")
    print("- Faster for large datasets")
    print("- Better for cloud data warehouses")

    cleanup()